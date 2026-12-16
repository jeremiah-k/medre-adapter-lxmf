"""Own native initialization, normalization and submission inside a private process."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import logging
import os
import sys
from dataclasses import asdict, replace
from typing import Any, BinaryIO, Literal, cast

from medre.core.observability.sanitization import sanitize_error

from medre.adapters.lxmf.errors import (
    LxmfHandoffUnknownError,
    LxmfSendCancelled,
    LxmfSendError,
)
from medre.adapters.lxmf.worker_protocol import (
    Cancel,
    DeliveryUpdate,
    Failed,
    GetStatus,
    Inbound,
    Message,
    Ready,
    Start,
    Status,
    Stop,
    Stopped,
    Submit,
    SubmitFailed,
    Submitted,
    WorkerProtocolError,
    _decode,
    encode,
    read_sync,
)
from medre.adapters.lxmf.worker_state import (
    SubmissionRecord,
    WorkerProfile,
    payload_digest,
)
from medre.config.adapters.lxmf import LxmfConfig


def _write(stream: BinaryIO, message: Message) -> None:
    """Publish a complete frame independently of SDK stdout logging."""
    stream.write(encode(message))
    stream.flush()


def _retain_profile(config: LxmfConfig, *, message_plane: bool) -> WorkerProfile | None:
    """Keep native identity and queue ownership through SDK exit callbacks.

    Real control probes also initialize LXMRouter and its ratchets, so they
    need the same endpoint leases as message workers. Register cleanup before
    SDK construction: later native atexit callbacks persist their state first.
    The process owns this profile until exit, independently of session stop.
    """
    if not message_plane and config.connection_type == "fake":
        return None
    profile = WorkerProfile(config)
    try:
        profile.retain_until_process_exit()
    except BaseException:
        profile.close()
        raise
    atexit.register(profile.close)
    return profile


def _open_protocol_stdin() -> BinaryIO:
    """Read protocol frames from a dup of file descriptor 0, never from ``sys.stdin``.

    The SDK forks worker subprocesses (LXMF stamp generation). Every fork
    child inherits the ``sys.stdin`` buffer lock whenever a protocol reader
    thread is parked inside ``read()``, and multiprocessing's
    ``_close_stdin`` then deadlocks in the child before its job runs. A
    dup'd raw descriptor consumes the same protocol stream while leaving
    ``sys.stdin`` and its locks free for the fork children to close.
    """
    try:
        return open(os.dup(0), "rb", buffering=0)
    except OSError:
        return sys.stdin.buffer


async def _run(stream: BinaryIO) -> None:
    """Serve closed native commands while retaining SDK and queue ownership."""
    from medre.adapters.lxmf.session import (
        LxmfDeliveryState,
        LxmfSession,
        LxmfSessionDiagnostics,
    )

    protocol_stdin = _open_protocol_stdin()
    first = await asyncio.to_thread(read_sync, protocol_stdin)
    if not isinstance(first, Start):
        raise RuntimeError("Native worker requires a start frame")
    first.config.validate()
    profile = _retain_profile(first.config, message_plane=first.message_plane)
    config = profile.config if profile is not None else first.config
    session = LxmfSession(
        config, config.adapter_id, reticulum_config_dir=first.reticulum_config_dir
    )
    output: asyncio.Queue[Message] = asyncio.Queue(maxsize=128)
    overflow = asyncio.Event()
    writer: asyncio.Task[None] | None = None

    def enqueue(message: Message) -> None:
        """Snapshot plain values before bounded output admission."""
        # Encoding here snapshots mutable SDK-normalized values before yielding.
        # The writer serializes a detached decoded frame, never an SDK object.
        try:
            frame = encode(message)
            snapshot_message = _decode(frame[4:])
        except WorkerProtocolError:
            if isinstance(message, Inbound):
                # SDK-normalized fields can contain untrusted remote values.
                # Losing that packet must not take down unrelated attempts.
                logging.getLogger(__name__).warning(
                    "Dropped inbound LXMF packet outside the native wire contract"
                )
                return
            overflow.set()
            return
        except Exception:
            overflow.set()
            return
        try:
            output.put_nowait(snapshot_message)
        except asyncio.QueueFull:
            overflow.set()

    def inbound(packet: dict[str, Any]) -> None:
        """Resolve local announce labels before forwarding normalized packets."""
        enriched = dict(packet)
        source = enriched.get("source_hash")
        if not enriched.get("source_name") and isinstance(source, str):
            name = session.resolve_display_name(source)
            if name:
                enriched["source_name"] = name
        enqueue(Inbound(enriched))

    def terminal(native_id: str, state: str, operation_id: object) -> None:
        """Forward only mapped native facts with their opaque operation identity."""
        if isinstance(operation_id, str) and state in {
            "delivered",
            "failed",
            "rejected",
            "cancelled",
        }:
            enqueue(
                DeliveryUpdate(
                    operation_id,
                    native_id,
                    cast(
                        Literal["delivered", "failed", "rejected", "cancelled"], state
                    ),
                )
            )

    def snapshot() -> LxmfSessionDiagnostics:
        """Copy safe native scalars with sanitized error descriptions."""
        diag = session.diagnostics()
        return replace(
            diag,
            last_error=sanitize_error(diag.last_error) if diag.last_error else None,
            last_announce_error=(
                sanitize_error(diag.last_announce_error)
                if diag.last_announce_error
                else None
            ),
        )

    async def write_frames() -> None:
        """Serialize output without blocking native callback dispatch."""
        while True:
            message = await output.get()
            try:
                await asyncio.to_thread(_write, stream, message)
            finally:
                output.task_done()

    async def submit(
        command: Submit, cancel_event: asyncio.Event | None = None
    ) -> None:
        """Commit exact-attempt fences before acknowledging native acceptance."""
        assert profile is not None
        try:
            digest = payload_digest(
                (
                    command.destination_hash,
                    command.content,
                    command.title,
                    command.delivery_method,
                    command.fields,
                )
            )
            record = profile.begin(command.operation_id, digest)
            cancelled = False
            if record is None:
                try:
                    native_id, state = await session.send_text(
                        command.destination_hash,
                        command.content,
                        title=command.title,
                        delivery_method=command.delivery_method,
                        fields=command.fields,
                        delivery_context=command.operation_id,
                        cancel_event=cancel_event,
                    )
                    record = SubmissionRecord("accepted", native_id, state.value, None)
                except LxmfSendCancelled:
                    # Aborted strictly before message construction: nothing
                    # reached the router. Settle the fence retryable so no
                    # later attempt is suppressed, and answer distinctly.
                    cancelled = True
                    record = SubmissionRecord(
                        "retryable",
                        None,
                        "unmapped",
                        "cancelled before native handoff",
                    )
                except LxmfHandoffUnknownError:
                    record = SubmissionRecord("unknown", None, "unmapped", None)
                except LxmfSendError as exc:
                    record = SubmissionRecord(
                        "retryable" if exc.transient else "rejected",
                        None,
                        "unmapped",
                        sanitize_error(str(exc)),
                    )
                # If this commit fails after SDK acceptance the dispatch fence
                # remains uncertain. Never send an acceptance that was not saved.
                profile.finish(command.operation_id, record)
            if record.status == "accepted":
                enqueue(
                    Submitted(
                        command.request_id,
                        record.native_id,
                        LxmfDeliveryState(record.state),
                    )
                )
            else:
                if cancelled:
                    category: Literal[
                        "transient", "permanent", "unknown", "cancelled"
                    ] = "cancelled"
                else:
                    category = (
                        "unknown"
                        if record.status == "unknown"
                        else (
                            "transient" if record.status == "retryable" else "permanent"
                        )
                    )
                error = (
                    record.error
                    or f"LXMF handoff outcome unknown (operation {command.operation_id}); automatic retry suppressed"
                )
                enqueue(SubmitFailed(command.request_id, category, error))
        except LxmfSendError as exc:
            enqueue(
                SubmitFailed(
                    command.request_id,
                    "transient" if exc.transient else "permanent",
                    sanitize_error(str(exc)),
                )
            )
        except Exception:
            # Any storage/control failure may follow a native side effect.
            enqueue(
                SubmitFailed(
                    command.request_id,
                    "unknown",
                    f"LXMF handoff outcome unknown (operation {command.operation_id}); reconcile the native journal",
                )
            )

    read_task: asyncio.Task[Message | None] | None = None
    overflow_task: asyncio.Task[bool] | None = None
    # One Submit runs as a task so Cancel commands are serviced while its
    # discovery wait is in flight; the durable fence settles in every path.
    submit_task: asyncio.Task[None] | None = None
    cancel_event: asyncio.Event | None = None
    in_flight_request: str | None = None

    async def settle_in_flight() -> None:
        """Abort-or-finish the in-flight submit before stop, EOF or exit."""
        nonlocal submit_task
        if cancel_event is not None:
            cancel_event.set()
        if submit_task is not None:
            try:
                await submit_task
            except asyncio.CancelledError:
                pass
        submit_task = None

    try:
        await session.start(message_callback=inbound if first.message_plane else None)
        if first.message_plane:
            session.set_delivery_state_callback(terminal)
        _write(
            stream,
            Ready(
                os.getpid(),
                session.connected,
                session.router_running,
                session._delivery_destination_hash,
                asdict(snapshot()),
            ),
        )
        writer = asyncio.create_task(write_frames(), name="lxmf-native-writer")
        overflow_task = asyncio.create_task(overflow.wait())
        while True:
            # A read that completes while the Submit is settling still owns
            # a frame; only a consumed read may be replaced.
            if read_task is None:
                read_task = asyncio.create_task(
                    asyncio.to_thread(read_sync, protocol_stdin)
                )
            wait_set = {read_task, writer, overflow_task}
            if submit_task is not None:
                wait_set.add(submit_task)
            done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
            if overflow_task in done or writer in done:
                # Hard termination is owned by the parent. Exiting directly
                # prevents a blocked pipe writer/default executor from hanging.
                os._exit(3)
            if submit_task is not None and submit_task in done:
                submit_task = None
                cancel_event = None
                in_flight_request = None
                if read_task not in done:
                    continue
            command = read_task.result()
            read_task = None
            if command is None:
                await settle_in_flight()
                return
            if isinstance(command, Stop):
                if not 0 <= command.timeout_seconds <= 3600:
                    raise RuntimeError("Native stop deadline is invalid")
                # A cancellation observed after handoff cannot undo it; the fence
                # records that truth before the session stops.
                await settle_in_flight()
                await session.stop(timeout=command.timeout_seconds)
                await output.join()
                _write(stream, Stopped())
                return
            if not first.message_plane:
                raise RuntimeError("Native worker requires a stop frame")
            if isinstance(command, Submit):
                if submit_task is not None:
                    raise RuntimeError("Concurrent native submission")
                cancel_event = asyncio.Event()
                in_flight_request = command.request_id
                submit_task = asyncio.create_task(
                    submit(command, cancel_event),
                    name=f"lxmf-native-submit-{command.request_id}",
                )
            elif isinstance(command, Cancel):
                if submit_task is not None and command.request_id == in_flight_request:
                    # The event is created with the submit task and retired
                    # with it, so an in-flight request always owns one.
                    assert cancel_event is not None
                    cancel_event.set()
                # A stale or unknown Cancel needs no reply: its parent has
                # already abandoned the request and swallows any late frame.
            elif isinstance(command, GetStatus):
                enqueue(Status(command.request_id, snapshot()))
            else:
                raise RuntimeError("Unexpected native command direction")
    finally:
        # A malformed or unexpected command can leave a Submit active.
        # Signal cancellation before yielding to any teardown, and settle
        # its journal before retiring the SDK state it still owns.
        if cancel_event is not None:
            cancel_event.set()
        for task in (read_task, writer, overflow_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (read_task, writer, overflow_task) if task is not None),
            return_exceptions=True,
        )
        try:
            await settle_in_flight()
        finally:
            await session.stop()


def main() -> None:
    """Separate native stdout from protocol output before any SDK import."""
    with os.fdopen(os.dup(sys.stdout.fileno()), "wb") as protocol:
        os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
        sys.stdout = sys.stderr
        logging.basicConfig(stream=sys.stderr, level=logging.WARNING)
        try:
            asyncio.run(_run(protocol))
        except Exception as exc:
            with contextlib.suppress(BrokenPipeError):
                _write(protocol, Failed(sanitize_error(str(exc))))
            raise SystemExit(1) from None


if __name__ == "__main__":
    main()
