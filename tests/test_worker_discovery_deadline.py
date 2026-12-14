"""Submit-exchange deadline alignment for cold stamped discovery.

The parent's Submit exchange deadline must cover the child's worst-case
pre-handoff duration (pacing delay + destination discovery budget + retry
loop margin), so an exchange timeout can only mean a genuinely stalled child
(``LxmfHandoffUnknownError``, never a silent duplicate-retry window).

Deterministic fast simulations run the production child worker
(``native_worker.main``) with real OS pipes and a scripted session, scaling
every constant down; no SDK and no networking is involved.
"""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import time
from contextlib import closing
from typing import Any
from unittest.mock import AsyncMock

import pytest
from medre_lxmf_tests.helpers.async_utils import wait_until

from medre.adapters.lxmf import session as session_module
from medre.adapters.lxmf import worker_session
from medre.adapters.lxmf.errors import LxmfHandoffUnknownError, LxmfSendError
from medre.adapters.lxmf.session_context import LxmfDeliveryContext
from medre.adapters.lxmf.worker_protocol import (
    Cancel,
    Submit,
    SubmitFailed,
    encode,
    read_sync,
)
from medre.adapters.lxmf.worker_session import WorkerSession
from medre.config.adapters.lxmf import LxmfConfig

# Scaled simulation constants (production values are far larger).
_BUDGET = 1.5  # child discovery budget (production: 150.0)
_MIN_TIMEOUT = 2.0  # exchange floor (production: 30.0)
_MARGIN = 1.0  # exchange margin (production: 30.0)

# Production child loop with a scripted session. Modes:
# - "cancelable": sleeps `delay` for "aa…"-prefixed destinations (0.2s
#   otherwise) while racing the discovery cancellation event — a cancellation
#   aborts with LxmfSendCancelled exactly like real discovery; anything past
#   that point hands off.
# - "ignorecancel": sleeps `delay` ignoring the event, then hands off —
#   simulating a cancellation that lands at/after the synchronous handoff.
_CHILD = """
import asyncio, sys
import medre.adapters.lxmf.session as session_module
from medre.adapters.lxmf.errors import LxmfSendCancelled
from medre.adapters.lxmf.session import LxmfSession
session_module._DESTINATION_DISCOVERY_TIMEOUT = float(sys.argv[3])
original = LxmfSession.send_text
mode = sys.argv[1]
delay = float(sys.argv[2])
teardown_started = asyncio.Event()
submit_finished = asyncio.Event()
async def send(self, destination_hash, content, **kwargs):
    long = destination_hash.startswith("aa")
    wait_for = delay if long else 0.2
    if mode == "protocol-error":
        try:
            ev = kwargs["cancel_event"]
            while not teardown_started.is_set():
                if ev.is_set():
                    raise LxmfSendCancelled()
                await asyncio.sleep(0.01)
            if ev.is_set():
                raise LxmfSendCancelled()
            return await original(self, destination_hash, content, **kwargs)
        finally:
            submit_finished.set()
    if mode == "cancelable":
        ev = kwargs.get("cancel_event")
        if ev is not None:
            sleeper = asyncio.ensure_future(asyncio.sleep(wait_for))
            waiter = asyncio.ensure_future(ev.wait())
            done, _ = await asyncio.wait(
                {sleeper, waiter}, return_when=asyncio.FIRST_COMPLETED
            )
            waiter.cancel()
            if ev.is_set():
                raise LxmfSendCancelled()
    else:
        await asyncio.sleep(wait_for)
    native_id, state = await original(self, destination_hash, content, **kwargs)
    if mode != "quiet" and kwargs.get("delivery_context") is not None:
        self._delivery_state_callback(
            native_id, "delivered", kwargs["delivery_context"]
        )
    return native_id, state
LxmfSession.send_text = send
if mode == "protocol-error":
    original_stop = LxmfSession.stop
    async def stop(self, *args, **kwargs):
        teardown_started.set()
        await asyncio.wait_for(submit_finished.wait(), timeout=3)
        await original_stop(self, *args, **kwargs)
    LxmfSession.stop = stop
from medre.adapters.lxmf.native_worker import main
main()
"""


def _session(delay: float, mode: str = "cancelable", **config: Any) -> WorkerSession:
    """WorkerSession against the production child with a scripted send delay."""
    return WorkerSession(
        LxmfConfig("lxmf-discovery", message_delay_seconds=0, **config),
        _command=(sys.executable, "-c", _CHILD, mode, str(delay), str(_BUDGET)),
    )


def _delivery_context(attempt: str, channel: str) -> LxmfDeliveryContext:
    """A parent-side exact-attempt provenance like the adapter's own."""
    from test_lxmf_delivery_observations import _rendering_result

    result = _rendering_result(
        event_id=f"event-{attempt}",
        channel=channel,
        plan_id="plan",
        outbox_id=f"outbox-{attempt}",
    )
    return LxmfDeliveryContext(result.attempt_provenance, result.target_channel)


@pytest.fixture()
def scaled_constants(monkeypatch):
    """Scale parent-side deadline constants to the simulation values."""
    monkeypatch.setattr(session_module, "_DESTINATION_DISCOVERY_TIMEOUT", _BUDGET)
    monkeypatch.setattr(worker_session, "_SUBMIT_EXCHANGE_MIN_TIMEOUT", _MIN_TIMEOUT)
    monkeypatch.setattr(worker_session, "_SUBMIT_EXCHANGE_MARGIN", _MARGIN)


class TestProtocolFrames:
    """The cancellation vocabulary survives the private pipe unchanged."""

    def test_cancel_frame_roundtrips(self) -> None:
        frame = encode(Cancel("request-1"))
        import io

        assert read_sync(io.BytesIO(frame)) == Cancel("request-1")

    def test_cancelled_category_roundtrips(self) -> None:
        failed = SubmitFailed("request-1", "cancelled", "pre-handoff")
        import io

        decoded = read_sync(io.BytesIO(encode(failed)))
        assert decoded == failed
        assert decoded.category == "cancelled"


class TestSubmitExchangeTimeoutFormula:
    """The deadline derivation itself, without spawning a worker."""

    def test_covers_delay_discovery_and_margin(self, monkeypatch) -> None:
        monkeypatch.setattr(session_module, "_DESTINATION_DISCOVERY_TIMEOUT", 150.0)
        # delay 0.5 + discovery 150 + margin 30, above the 30s floor.
        assert worker_session._submit_exchange_timeout(0.5) == pytest.approx(180.5)

    def test_keeps_floor_for_small_totals(self, monkeypatch) -> None:
        monkeypatch.setattr(session_module, "_DESTINATION_DISCOVERY_TIMEOUT", 10.0)
        # 0s delay + 10s budget + 30s margin = 40s, above the 30s floor.
        assert worker_session._submit_exchange_timeout(0.0) == pytest.approx(40.0)
        monkeypatch.setattr(worker_session, "_SUBMIT_EXCHANGE_MIN_TIMEOUT", 90.0)
        assert worker_session._submit_exchange_timeout(0.0) == pytest.approx(90.0)

    def test_never_below_legacy_deadline(self, monkeypatch) -> None:
        """Every delay yields at least the legacy max(30, delay+30) deadline."""
        monkeypatch.setattr(session_module, "_DESTINATION_DISCOVERY_TIMEOUT", 150.0)
        for delay in (0.0, 0.5, 2.2, 30.0, 120.0):
            assert worker_session._submit_exchange_timeout(delay) >= max(
                30.0, delay + 30.0
            )


class TestAlignedDeadlineWorkerPath:
    """Real pipes, real protocol, real child loop; scripted timing only."""

    async def test_late_success_beyond_floor_arrives(self, scaled_constants) -> None:
        """A reply after the floor but inside the aligned deadline succeeds."""
        session = _session(delay=2.2)  # > _MIN_TIMEOUT, < budget+margin
        await session.start()
        try:
            native_id, state = await session.send_text("aa" * 16, "late hello")
            assert native_id is not None
            assert state is not None
        finally:
            await session.stop(timeout=5.0)

    async def test_deadline_expiry_is_unknown_without_false_success(
        self, scaled_constants, tmp_path
    ) -> None:
        """Expiry past the aligned deadline reports handoff uncertainty."""
        session = _session(delay=6.0, storage_path=str(tmp_path))  # > deadline 2.5
        await session.start()
        try:
            started = time.monotonic()
            with pytest.raises(LxmfHandoffUnknownError):
                await session.send_text("aa" * 16, "never answers in time")
            assert time.monotonic() - started < 10.0
        finally:
            await session.stop(timeout=5.0)

    async def test_stop_bounds_inflight_submit(self, scaled_constants) -> None:
        """Stop stays bounded while a long pre-handoff submit is in flight."""
        session = _session(delay=6.0)  # child busy well past the stop horizon
        await session.start()
        send_task = asyncio.ensure_future(session.send_text("aa" * 16, "in flight"))
        await asyncio.sleep(0.4)  # let the frame cross into the child
        started = time.monotonic()
        await session.stop(timeout=2.0)
        assert time.monotonic() - started < 15.0
        # The abandoned send resolves with the specified uncertainty/failure —
        # handoff-unknown for a stalled child, cancelled/transient for a
        # pre-handoff abort, never a successful return.
        with pytest.raises(
            (LxmfHandoffUnknownError, asyncio.CancelledError, LxmfSendError)
        ):
            await asyncio.wait_for(asyncio.shield(send_task), timeout=5.0)
        assert send_task.done()
        # Reject a successful return: an abandoned attempt always ends in an
        # exception (handoff-unknown, cancellation or a pre-handoff failure).
        if not send_task.cancelled():
            assert send_task.exception() is not None

    async def test_cancel_aborts_child_and_next_submit_is_not_poisoned(
        self, scaled_constants, tmp_path
    ) -> None:
        """A cancelled cold submit frees the worker without poisoning the next.

        Regression: cancelling A used to leave the child occupied for its full
        discovery window while B started its own exchange deadline — B then
        surfaced a false handoff-unknown (permanent) through adapter.deliver.
        """
        session = _session(delay=30.0, storage_path=str(tmp_path))
        await session.start()
        try:
            slow = asyncio.ensure_future(session.send_text("aa" * 16, "slow A"))
            await asyncio.sleep(0.4)  # frame crosses; child begins discovery
            slow.cancel()
            with pytest.raises(asyncio.CancelledError):
                await slow
            # The next submit starts only after A settled: fast reply, no
            # false handoff-unknown, no duplicate of A.
            started = time.monotonic()
            native_id, _state = await session.send_text("bb" * 16, "fast B")
            assert native_id is not None
            assert time.monotonic() - started < 5.0
            # The pre-handoff cancel settled the durable fence retryable:
            # no accepted row for A, nothing suppresses a later attempt.
            await asyncio.sleep(0.2)
            db = sqlite3.connect(str(tmp_path / ".medre-handoffs.sqlite"))
            try:
                rows = db.execute("SELECT status, error FROM handoffs").fetchall()
            finally:
                db.close()
            # A's fence settled retryable with the distinct pre-handoff cancel
            # fact; B's accepted row proves nothing suppressed the next attempt.
            cancelled_rows = [
                status
                for status, error in rows
                if error and "cancelled before native handoff" in error
            ]
            assert cancelled_rows
            assert all(status == "retryable" for status in cancelled_rows)
            assert any(status == "accepted" for status, _error in rows)
        finally:
            await session.stop(timeout=5.0)

    async def test_late_success_after_cancel_preserves_channel(
        self, scaled_constants, tmp_path
    ) -> None:
        """A cancel landing at/after handoff never surfaces false success.

        The child ignores the cancellation event past discovery and hands off;
        the parent swallows the late reply, keeps the channel healthy, still
        correlates the native fact, and the next submit proceeds.
        """
        session = _session(delay=0.5, mode="ignorecancel", storage_path=str(tmp_path))
        feedback = AsyncMock()
        session.set_delivery_state_callback(feedback)
        await session.start()
        try:
            slow = asyncio.ensure_future(
                session.send_text(
                    "aa" * 16,
                    "uncertain A",
                    delivery_context=_delivery_context("attempt-a", "channel-a"),
                )
            )
            await asyncio.sleep(0.1)
            slow.cancel()
            with pytest.raises(asyncio.CancelledError):
                await slow
            # The late Submitted reply is consumed silently; the channel stays
            # usable and the next submit is neither suppressed nor duplicated.
            native_id, _state = await session.send_text("bb" * 16, "fast B")
            assert native_id is not None
            assert await wait_until(lambda: feedback.await_count >= 1, timeout=3)
        finally:
            await session.stop(timeout=5.0)

    async def test_abandoned_submit_keeps_original_deadline(self, scaled_constants):
        """A live but unresponsive child cannot hold later sends indefinitely."""
        session = _session(delay=30.0, mode="ignorecancel")
        await session.start()
        try:
            first = asyncio.create_task(session.send_text("aa" * 16, "abandoned"))
            await asyncio.sleep(0.4)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            with pytest.raises(LxmfSendError) as refused:
                await asyncio.wait_for(session.send_text("bb" * 16, "next"), 4)
            assert refused.value.transient
            assert not session.connected
            assert session._worker.channel.failure == (
                "Abandoned native handoff reply deadline expired"
            )
            assert not session._submit_lock.locked()
        finally:
            await session.stop(timeout=5)

    async def test_reply_resolved_before_cancel_is_retained(self, scaled_constants):
        """Cancellation between reply resolution and resumption keeps the fact."""
        from medre.adapters.lxmf.worker_protocol import Submitted

        session = _session(delay=0.2, mode="quiet")
        await session.start()
        try:
            channel = session._worker.channel
            original = channel._observe
            caller = None

            def cancel_on_reply(future):
                original(future)
                if not future.cancelled() and isinstance(future.result(), Submitted):
                    caller.cancel()

            channel._observe = cancel_on_reply
            caller = asyncio.create_task(session.send_text("aa" * 16, "late"))
            with pytest.raises(asyncio.CancelledError):
                await caller
            channel._observe = original
            await asyncio.wait_for(session._submit_lock.acquire(), 3)
            session._submit_lock.release()
            assert not channel._abandoned
            assert next(iter(session._contexts.values())).native_id is not None
            assert session.connected
            assert (await session.send_text("bb" * 16, "next"))[0]
        finally:
            await session.stop(timeout=5)

    async def test_completed_command_read_is_not_discarded(self, scaled_constants):
        """Consume a read that finishes just after the Submit wait snapshot."""
        child = _CHILD.replace(
            "from medre.adapters.lxmf.native_worker import main",
            """
from medre.adapters.lxmf.native_worker import main
original_wait = asyncio.wait
async def race_wait(tasks, **kwargs):
    done, pending = await original_wait(tasks, **kwargs)
    if any(t.get_name().startswith('lxmf-native-submit-') for t in done):
        readers = [t for t in pending if t.get_coro().__name__ == 'to_thread']
        if readers:
            await asyncio.wait_for(asyncio.shield(readers[0]), 3)
    return done, pending
asyncio.wait = race_wait
""",
        )
        session = WorkerSession(
            LxmfConfig("lxmf-discovery", message_delay_seconds=0),
            _command=(sys.executable, "-c", child, "quiet", "0.05", str(_BUDGET)),
        )
        await session.start()
        try:
            assert (await session.send_text("aa" * 16, "first"))[0]
            await session.refresh()
            assert session.connected
            assert not session.status_delayed
        finally:
            await session.stop(timeout=5)


async def test_invalid_command_aborts_submit_before_session_teardown(tmp_path):
    """A protocol fault must retire pre-handoff work before stopping its SDK."""
    session = _session(delay=0.5, mode="protocol-error", storage_path=str(tmp_path))
    await session.start()
    journal = tmp_path / ".medre-handoffs.sqlite"

    def rows():
        with closing(sqlite3.connect(journal)) as db:
            return db.execute("SELECT status, error FROM handoffs").fetchall()

    send = asyncio.create_task(session.send_text("aa" * 16, "pending"))
    try:
        assert await wait_until(lambda: rows() == [("dispatching", None)], timeout=3)
        # A second Submit is forbidden while the first owns the native fence.
        # Bypass the parent admission gate to exercise the worker's fatal path.
        process = session._worker._process
        process.stdin.write(encode(Submit("invalid", "invalid", "bb" * 16, "bad")))
        await process.stdin.drain()
        with pytest.raises(LxmfHandoffUnknownError):
            await asyncio.wait_for(send, timeout=5)
        assert rows() == [("retryable", "cancelled before native handoff")]
    finally:
        await session.stop(timeout=5)
        await asyncio.gather(send, return_exceptions=True)
