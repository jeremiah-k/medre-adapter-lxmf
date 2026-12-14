"""SDK-free parent session for native LXMF messages and exact-attempt feedback."""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

import msgspec

from medre.adapters.lxmf import session as _lxmf_session
from medre.adapters.lxmf.errors import (
    LxmfConnectionError,
    LxmfHandoffUnknownError,
    LxmfSendError,
)
from medre.adapters.lxmf.native_process import NativeWorker
from medre.adapters.lxmf.session import (
    DeliveryStateCallback,
    LxmfDeliveryState,
    LxmfSessionDiagnostics,
    MessageCallback,
)
from medre.adapters.lxmf.session_context import LxmfDeliveryContext
from medre.adapters.lxmf.worker_protocol import (
    GetStatus,
    Response,
    Status,
    Submit,
    SubmitFailed,
    Submitted,
    WorkerProtocolError,
)
from medre.adapters.lxmf.worker_state import payload_digest
from medre.config.adapters.lxmf import LxmfConfig

_FEEDBACK_RETENTION_SECONDS = 900.0


@dataclass
class _ObservationContext:
    """Retain the exact parent object while its native result remains pending."""

    context: object | None
    digest: bytes
    native_id: str | None = None
    created_at: float = field(default_factory=time.monotonic)


# Parent-side Submit exchange deadline derivation. The child resolves the
# destination path before handoff (stamped cold discovery observed at
# 84-135s) and then paces and hands off; the deadline must exceed that
# worst-case pre-handoff duration so an exchange timeout can only mean a
# genuinely stalled child — mapped to LxmfHandoffUnknownError, never to a
# retryable failure that could duplicate the handoff.
_SUBMIT_EXCHANGE_MIN_TIMEOUT: float = 30.0
_SUBMIT_EXCHANGE_MARGIN: float = 30.0


def _submit_exchange_timeout(delay_seconds: float) -> float:
    """Bound one Submit exchange above the child's pre-handoff worst case."""
    return max(
        _SUBMIT_EXCHANGE_MIN_TIMEOUT,
        delay_seconds
        + _lxmf_session._DESTINATION_DISCOVERY_TIMEOUT
        + _SUBMIT_EXCHANGE_MARGIN,
    )


class WorkerSession:
    """Expose normalized session operations without importing or exposing SDK state."""

    def __init__(
        self,
        config: LxmfConfig,
        *,
        reticulum_config_dir: str | None = None,
        _command: tuple[str, ...] | None = None,
    ) -> None:
        self._config = config
        self._reticulum_config_dir = reticulum_config_dir
        self._command = _command
        self._worker: NativeWorker | None = None
        self._started = False
        self._closing = False
        self._message_callback: MessageCallback | None = None
        self._delivery_callback: DeliveryStateCallback | None = None
        self._contexts: dict[str, _ObservationContext] = {}
        self._submit_lock = asyncio.Lock()
        self._names: OrderedDict[str, str] = OrderedDict()
        self._consumers: list[asyncio.Task[None]] = []
        self._stopping: asyncio.Task[None] | None = None
        self._diag: LxmfSessionDiagnostics | None = None
        self._delivery_destination_hash: bytes | None = None
        self._last_error: str | None = None
        self._status_delayed = False
        self._health_callback: Callable[[], None] | None = None
        self._health_epoch = 0
        self._logger = logging.getLogger(f"medre.adapters.{config.adapter_id}")

    @property
    def connected(self) -> bool:
        """Describe live local worker state; remote reachability remains unknown."""
        worker = self._worker
        return bool(
            self._started
            and not self._closing
            and worker
            and worker.channel
            and worker.channel.connected
            and self._diag
            and self._diag.connected
        )

    @property
    def router_running(self) -> bool:
        """Require the latest SDK router fact and a live parent channel."""
        return bool(self.connected and self._diag and self._diag.router_running)

    @property
    def status_delayed(self) -> bool:
        """Report a bounded status-probe timeout without killing active sends."""
        return self._status_delayed

    @property
    def delivery_destination_hash(self) -> bytes | None:
        """Held hash of the worker's registered delivery destination.

        ``None`` until the worker reports a ready state carrying one.
        A single atomic attribute read — worker threads see either the
        previous or the new value, never a torn one.
        """
        return self._delivery_destination_hash

    def set_health_callback(self, callback: Callable[[], None] | None) -> None:
        """Observe local worker/router facts without sending native status requests."""
        self._health_callback = callback

    def _notify_health_change(self, epoch: int) -> None:
        """Ignore retired generations and isolate optional diagnostic consumers."""
        if (
            epoch != self._health_epoch
            or not self._started
            or self._closing
            or self._health_callback is None
        ):
            return
        try:
            self._health_callback()
        except Exception as exc:
            self._logger.warning(
                "LXMF session health observer failed (%s)", type(exc).__name__
            )

    async def start(self, message_callback: MessageCallback | None = None) -> None:
        """Start a fresh generation and establish callbacks before consuming data."""
        if self._started:
            return
        if any(not task.done() for task in self._consumers):
            raise LxmfConnectionError("Previous native callbacks have not stopped")
        self._health_epoch += 1
        epoch = self._health_epoch
        self._stopping = None
        self._contexts.clear()
        self._names.clear()
        self._closing = False
        self._last_error = None
        self._status_delayed = False
        self._message_callback = message_callback
        self._worker = NativeWorker(
            self._config,
            reticulum_config_dir=self._reticulum_config_dir,
            message_plane=True,
            on_failure=lambda: self._notify_health_change(epoch),
            _command=self._command,
        )
        ready = await self._worker.start()
        try:
            self._diag = msgspec.convert(ready.diagnostics, type=LxmfSessionDiagnostics)
        except Exception:
            await self._worker.stop()
            raise LxmfConnectionError(
                "Native readiness diagnostics are invalid"
            ) from None
        self._delivery_destination_hash = ready.destination_hash
        self._started = True
        self._consumers = [
            asyncio.create_task(self._inbound(), name="lxmf-worker-inbound"),
            asyncio.create_task(self._feedback(), name="lxmf-worker-feedback"),
        ]

    def set_delivery_state_callback(
        self, callback: DeliveryStateCallback | None
    ) -> None:
        """Register an in-process callback that retains core attempt authority."""
        self._delivery_callback = callback

    async def _inbound(self) -> None:
        """Apply bounded inbound backpressure separately from terminal observations."""
        assert self._worker and self._worker.channel
        queue = self._worker.channel.inbound
        while True:
            message = await queue.get()
            try:
                if message is None:
                    return
                source = message.packet.get("source_hash")
                name = message.packet.get("source_name")
                if isinstance(source, str) and isinstance(name, str) and name:
                    self._names[source] = name
                    self._names.move_to_end(source)
                    if len(self._names) > 1024:
                        self._names.popitem(last=False)
                if self._message_callback is not None:
                    result = self._message_callback(message.packet)
                    if inspect.isawaitable(result):
                        await result
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.exception("LXMF normalized inbound admission failed")
            finally:
                queue.task_done()
            if self._worker.channel.failure and queue.empty():
                return

    async def _feedback(self) -> None:
        """Echo provider facts only through the captured parent attempt context."""
        assert self._worker and self._worker.channel
        queue = self._worker.channel.updates
        while True:
            update = await queue.get()
            try:
                if update is None:
                    return
                context = self._contexts.get(update.operation_id)
                if context is None:
                    self._logger.debug("Ignored unmatched LXMF native delivery update")
                    if self._worker.channel.failure and queue.empty():
                        return
                    continue
                if (
                    context.native_id is not None
                    and context.native_id != update.native_message_id
                ):
                    self._worker.channel._fail("Contradictory native message identity")
                    return
                context.native_id = update.native_message_id
                try:
                    if self._delivery_callback is not None:
                        result = self._delivery_callback(
                            update.native_message_id, update.state, context.context
                        )
                        if inspect.isawaitable(result):
                            await result
                finally:
                    # A terminal native fact cannot be replayed by the worker.
                    # A failing host observer must not pin its attempt forever.
                    if self._contexts.get(update.operation_id) is context:
                        self._contexts.pop(update.operation_id, None)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.exception("LXMF native delivery observation failed")
            finally:
                queue.task_done()
            if self._worker.channel.failure and queue.empty():
                return

    def _expire_feedback_contexts(self) -> None:
        """Bound retained exact-attempt objects when no terminal fact arrives.

        A later terminal update is still accepted while its context exists.
        After expiry it is intentionally unmatched, never attributed to a
        different attempt. Core owns the durable delivery decision.
        """
        cutoff = time.monotonic() - _FEEDBACK_RETENTION_SECONDS
        for operation_id, record in tuple(self._contexts.items()):
            if record.created_at <= cutoff:
                del self._contexts[operation_id]

    async def send_text(
        self,
        destination_hash: str,
        content: str,
        *,
        title: str = "",
        delivery_method: str | None = None,
        fields: dict[int, Any] | None = None,
        delivery_context: object | None = None,
    ) -> tuple[str | None, LxmfDeliveryState]:
        """Return only acknowledged SDK handoff; uncertain outcomes never auto-retry."""
        worker = self._worker
        if not self.connected or worker is None or worker.channel is None:
            raise LxmfSendError(
                "Native worker is unavailable before submission", transient=True
            )
        operation_id = (
            payload_digest(
                msgspec.to_builtins(delivery_context.attempt_provenance)
            ).hex()
            if isinstance(delivery_context, LxmfDeliveryContext)
            else uuid.uuid4().hex
        )
        try:
            digest = payload_digest(
                (destination_hash, content, title, delivery_method, fields)
            )
        except (TypeError, ValueError, RecursionError):
            raise LxmfSendError(
                "Native payload violates the plain-data wire contract", transient=False
            ) from None
        record: _ObservationContext | None = None
        owns_context = False
        entered_exchange = False
        request_id = uuid.uuid4().hex
        lock_held = False
        try:
            # The child processes Submits serially. Keep queueing outside
            # the exchange deadline so ordinary fan-out cannot kill the worker.
            await self._submit_lock.acquire()
            lock_held = True
            if worker is not self._worker or not self.connected:
                raise LxmfSendError(
                    "Native worker retired before submission", transient=True
                )
            self._expire_feedback_contexts()
            record = self._contexts.get(operation_id)
            owns_context = record is None
            if record is None:
                if len(self._contexts) >= 1000:
                    raise LxmfSendError(
                        "Native feedback capacity is full before submission",
                        transient=True,
                    )
                record = _ObservationContext(delivery_context, digest)
                self._contexts[operation_id] = record
            elif record.digest != digest:
                raise LxmfSendError(
                    "Attempt payload conflicts with its native handoff fence",
                    transient=False,
                )
            entered_exchange = True
            response = await worker.channel.exchange(
                Submit(
                    request_id,
                    operation_id,
                    destination_hash,
                    content,
                    title,
                    delivery_method,
                    fields,
                ),
                timeout=_submit_exchange_timeout(self._config.message_delay_seconds),
            )
            if isinstance(response, SubmitFailed):
                if response.category == "unknown":
                    raise LxmfHandoffUnknownError(response.error)
                self._contexts.pop(operation_id, None)
                raise LxmfSendError(
                    response.error,
                    transient=response.category in ("transient", "cancelled"),
                )
            if not isinstance(response, Submitted):
                worker.channel._fail(
                    "Native submission returned the wrong response type"
                )
                raise LxmfHandoffUnknownError()
            if record.native_id is not None and response.native_message_id not in (
                None,
                record.native_id,
            ):
                worker.channel._fail("Contradictory native handoff identity")
                raise LxmfHandoffUnknownError()
            if response.native_message_id is not None:
                record.native_id = response.native_message_id
            return response.native_message_id, response.state
        except asyncio.CancelledError:
            abandoned = (
                worker.channel.take_abandoned(request_id)
                if entered_exchange and lock_held
                else None
            )
            if abandoned is not None:
                # Transfer the original deadline and reply, not just the lock.
                self._hand_off_cancelled_exchange(
                    worker, request_id, operation_id, abandoned
                )
                lock_held = False
            elif owns_context and self._contexts.get(operation_id) is record:
                self._contexts.pop(operation_id, None)
            raise
        except WorkerProtocolError:
            if owns_context and self._contexts.get(operation_id) is record:
                self._contexts.pop(operation_id, None)
            raise LxmfSendError(
                "Native payload violates the plain-data wire contract", transient=False
            ) from None
        except LxmfHandoffUnknownError as exc:
            self._last_error = str(exc)
            raise
        except LxmfSendError:
            if owns_context and self._contexts.get(operation_id) is record:
                self._contexts.pop(operation_id, None)
            raise
        finally:
            if lock_held:
                self._submit_lock.release()

    def _hand_off_cancelled_exchange(
        self,
        worker: NativeWorker,
        request_id: str,
        operation_id: str,
        abandoned: tuple[asyncio.Future[Response], float],
    ) -> None:
        """Coordinate one abandoned exchange without blocking its caller.

        A detached settlement task writes the best-effort Cancel, awaits the
        child's late reply (cancelled or — when the cancellation landed past
        discovery — an honest Submitted fact), records the native identity
        for exact-attempt correlation, and only then releases the submit
        fence. It never surfaces a return value: the caller was cancelled.
        """
        task = asyncio.create_task(
            self._settle_cancelled_exchange(
                worker, request_id, operation_id, abandoned
            ),
            name=f"lxmf-submit-settlement-{request_id}",
        )
        self._consumers.append(task)
        task.add_done_callback(
            lambda finished: self._on_settlement_done(worker, finished)
        )

    def _on_settlement_done(
        self, worker: NativeWorker, task: asyncio.Task[None]
    ) -> None:
        """Retire the transferred fence even if the task never began."""
        try:
            if task in self._consumers:
                self._consumers.remove(task)
            if task.cancelled() or task.exception() is not None:
                channel = worker.channel
                if channel is not None:
                    channel._fail("Abandoned native handoff settlement interrupted")
        finally:
            self._submit_lock.release()

    async def _settle_cancelled_exchange(
        self,
        worker: NativeWorker,
        request_id: str,
        operation_id: str,
        abandoned: tuple[asyncio.Future[Response], float],
    ) -> None:
        channel = worker.channel
        assert channel is not None
        future, deadline = abandoned
        try:
            async with asyncio.timeout_at(deadline):
                if not future.done():
                    await channel.send_cancel(request_id)
                reply = await asyncio.shield(future)
                if isinstance(reply, Submitted):
                    record = self._contexts.get(operation_id)
                    if record is not None:
                        if (
                            record.native_id is not None
                            and reply.native_message_id not in (None, record.native_id)
                        ):
                            channel._fail("Contradictory native handoff identity")
                        elif reply.native_message_id is not None:
                            record.native_id = reply.native_message_id
                elif isinstance(reply, SubmitFailed):
                    if reply.category != "unknown":
                        self._contexts.pop(operation_id, None)
                else:
                    channel._fail("Native submission returned the wrong response type")
        except TimeoutError:
            # _fail closes admission synchronously and schedules owned worker
            # cleanup. The next waiter cannot submit to this generation.
            channel._fail("Abandoned native handoff reply deadline expired")
        except (ConnectionError, OSError):
            channel._fail("Native cancellation pipe failed")
        except LxmfHandoffUnknownError:
            pass  # Channel failure already established uncertainty.

    async def refresh(self) -> None:
        """Refresh local diagnostics only when explicitly requested by a caller."""
        worker = self._worker
        epoch = self._health_epoch
        if not self.connected or worker is None or worker.channel is None:
            return
        try:
            reply = await worker.channel.exchange(
                GetStatus(uuid.uuid4().hex), timeout=2
            )
            if (
                epoch != self._health_epoch
                or worker is not self._worker
                or self._closing
            ):
                return
            if not isinstance(reply, Status):
                worker.channel._fail("Native status returned the wrong response type")
                return
            self._diag = reply.diagnostics
            self._status_delayed = False
        except (LxmfSendError, LxmfConnectionError):
            if (
                epoch != self._health_epoch
                or worker is not self._worker
                or self._closing
            ):
                return
            self._status_delayed = True
        self._notify_health_change(epoch)

    def diagnostics(self) -> LxmfSessionDiagnostics:
        """Return cached native scalars without importing an SDK or probing peers."""
        diag = self._diag or LxmfSessionDiagnostics(
            False,
            False,
            False,
            0,
            None,
            0,
            0,
            None,
            None,
            None,
            0,
            self._config.connection_type,
            0,
            0,
            None,
        )
        self._expire_feedback_contexts()
        failure = (
            self._worker.channel.failure
            if self._worker and self._worker.channel
            else None
        )
        return replace(
            diag,
            connected=self.connected,
            router_running=self.router_running,
            pending_delivery_count=len(self._contexts),
            destination_stamp_state=(
                diag.destination_stamp_state
                if self.connected and not self._status_delayed
                else "unknown"
            ),
            last_error=self._last_error or failure or diag.last_error,
        )

    def resolve_display_name(self, source_hash: str) -> str | None:
        """Use only names resolved by the child's native announce cache."""
        return self._names.get(source_hash)

    async def stop(self, timeout: float = 5.0) -> None:
        """Retain native and callback cleanup through repeated caller cancellation."""
        self._closing = True
        if self._stopping is None:
            self._stopping = asyncio.create_task(
                self._stop_owned(timeout), name="lxmf-session-stop"
            )
        cancelled: asyncio.CancelledError | None = None
        try:
            while not self._stopping.done():
                try:
                    await asyncio.shield(self._stopping)
                except asyncio.CancelledError as exc:
                    cancelled = exc
            self._stopping.result()
        except BaseException as cleanup_error:
            if cancelled is not None:
                raise cancelled from cleanup_error
            raise
        if cancelled is not None:
            raise cancelled

    async def _stop_owned(self, timeout: float) -> None:
        """Reap one generation and boundedly finish its forwarded callbacks."""
        try:
            if self._worker is not None:
                await self._worker.stop(timeout=max(0, timeout * 0.75))
        finally:
            tasks = set(self._consumers)
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=max(0, timeout * 0.125))
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.wait(pending, timeout=max(0, timeout * 0.125))
                for task in tasks:
                    if task.done() and not task.cancelled():
                        task.exception()
            self._consumers = [task for task in tasks if not task.done()]
            for task in self._consumers:
                task.add_done_callback(
                    lambda finished: (
                        None if finished.cancelled() else finished.exception()
                    )
                )
            self._started = False
            self._message_callback = None
            self._delivery_callback = None
