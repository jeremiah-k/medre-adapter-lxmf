"""Cold-destination discovery budget before native handoff.

Covers the pre-handoff destination discovery seam of ``LxmfSession._send_real``
with a stubbed SDK: late path resolution inside the budget, budget expiry with
zero handoff, the cached-identity fast path, and cancellation mid-discovery.
No real Reticulum/LXMF dependency is required.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from test_lxmf_session import _make_config, _make_session

from medre.adapters.lxmf.errors import LxmfSendCancelled, LxmfSendError

_DISCOVERY_ATTR = "medre.adapters.lxmf.session._DESTINATION_DISCOVERY_TIMEOUT"


class _FakeLXMessage:
    OUTBOUND = 1

    def __init__(self, dest, source, content, **kwargs: Any) -> None:
        self.state = self.OUTBOUND
        self.hash = b"\xab" * 16
        self.fields = kwargs.get("fields")

    def register_delivery_callback(self, cb) -> None:
        return None


class _RecallSchedule:
    """Stub ``RNS.Identity.recall`` policy: None for the first N calls."""

    def __init__(self, calls_before_identity: int | None) -> None:
        self._remaining = calls_before_identity
        self.identity = object()
        self.calls = 0

    def __call__(self, destination: bytes) -> object | None:
        self.calls += 1
        if self._remaining is None:
            return None
        if self._remaining > 0:
            self._remaining -= 1
            return None
        return self.identity


async def _send_once(
    monkeypatch,
    *,
    recall_schedule,
    budget: float,
    cancel_event=None,
    delay: float = 0.0,
):
    """Drive one real-mode ``_send_real`` and return (session, mocks, exc, result)."""
    monkeypatch.setattr(_DISCOVERY_ATTR, budget)
    session = _make_session(connection_type="fake")
    await session.start()
    session._config = _make_config(
        connection_type="reticulum", message_delay_seconds=delay
    )
    session._diag.connected = True
    session._delivery_destination = MagicMock()

    mock_rns = MagicMock()
    mock_rns.Identity.recall = recall_schedule
    mock_rns.Transport.request_path = MagicMock()
    mock_lxmf = MagicMock()
    mock_lxmf.LXMessage = _FakeLXMessage
    mock_router = MagicMock()
    session._router = mock_router

    exc: BaseException | None = None
    result: tuple[Any, Any] | None = None
    started = time.monotonic()
    with patch(
        "medre.adapters.lxmf.session._require_lxmf",
        return_value=(mock_rns, mock_lxmf),
    ):
        try:
            result = await session._send_real(
                destination_hash="ab" * 16,
                content="cold path message",
                cancel_event=cancel_event,
            )
        except BaseException as raised:
            exc = raised
    elapsed = time.monotonic() - started
    await session.stop()
    return session, mock_rns, mock_router, exc, result, elapsed


class TestProductionDefaults:
    """The shipped envelope covers the stamped cold-discovery window."""

    def test_default_discovery_budget_covers_stamped_cold_discovery(self) -> None:
        """150s budget covers the observed 84-135s stamped cold discovery."""
        import medre.adapters.lxmf.session as session_module

        assert session_module._DESTINATION_DISCOVERY_TIMEOUT == 150.0

    def test_default_submit_exchange_deadline_covers_budget(self, monkeypatch) -> None:
        """Parent deadline = max(30s floor, delay + budget + 30s margin)."""
        import medre.adapters.lxmf.session as session_module
        import medre.adapters.lxmf.worker_session as worker_session_module

        assert worker_session_module._SUBMIT_EXCHANGE_MIN_TIMEOUT == 30.0
        assert worker_session_module._SUBMIT_EXCHANGE_MARGIN == 30.0
        monkeypatch.setattr(session_module, "_DESTINATION_DISCOVERY_TIMEOUT", 150.0)
        assert worker_session_module._submit_exchange_timeout(0.0) == pytest.approx(
            180.0
        )
        assert worker_session_module._submit_exchange_timeout(2.2) == pytest.approx(
            182.2
        )


class TestColdDiscoveryBudget:
    """The pre-handoff discovery wait honours the configured budget."""

    async def test_late_resolution_inside_budget_delivers_exactly_once(
        self, monkeypatch
    ) -> None:
        """A path that appears near the end of the budget still hands off once."""
        # Budget 1.0s, poll cadence 0.05s: identity appears after ~0.45s of polls.
        schedule = _RecallSchedule(calls_before_identity=9)
        session, mock_rns, mock_router, exc, result, elapsed = await _send_once(
            monkeypatch, recall_schedule=schedule, budget=1.0
        )
        assert exc is None
        native_id, state = result  # type: ignore[misc]
        assert native_id is not None
        # The path was requested exactly once and answered late, not instantly.
        mock_rns.Transport.request_path.assert_called_once()
        assert elapsed >= 0.3
        assert elapsed < 1.0
        # Exactly one LXMessage reached the router — no duplicate handoff.
        assert mock_router.handle_outbound.call_count == 1

    async def test_budget_expiry_is_transient_with_zero_handoff(
        self, monkeypatch
    ) -> None:
        """Expiry raises a retryable error before any message is constructed."""
        schedule = _RecallSchedule(calls_before_identity=None)  # never resolves
        session, mock_rns, mock_router, exc, result, elapsed = await _send_once(
            monkeypatch, recall_schedule=schedule, budget=0.3
        )
        assert isinstance(exc, LxmfSendError)
        assert exc.transient is True
        assert "discovery is pending" in str(exc)
        # Zero handoff: nothing was constructed, queued or tracked.
        mock_rns.Transport.request_path.assert_called_once()
        mock_router.handle_outbound.assert_not_called()
        assert session._outbound_deliveries == {}
        assert session._diag.transient_delivery_failures == 1
        assert elapsed >= 0.25

    async def test_cached_identity_skips_discovery(self, monkeypatch) -> None:
        """A recalled identity never requests a path or waits."""
        schedule = _RecallSchedule(calls_before_identity=0)  # immediate identity
        session, mock_rns, mock_router, exc, result, elapsed = await _send_once(
            monkeypatch, recall_schedule=schedule, budget=5.0
        )
        assert exc is None
        native_id, _state = result  # type: ignore[misc]
        assert native_id is not None
        mock_rns.Transport.request_path.assert_not_called()
        assert elapsed < 1.0
        assert mock_router.handle_outbound.call_count == 1

    async def test_cancellation_during_discovery_propagates(self, monkeypatch) -> None:
        """Cancelling the send mid-discovery propagates and never hands off."""
        monkeypatch.setattr(_DISCOVERY_ATTR, 30.0)
        schedule = _RecallSchedule(calls_before_identity=None)  # never resolves
        session = _make_session(connection_type="fake")
        await session.start()
        session._config = _make_config(
            connection_type="reticulum", message_delay_seconds=0
        )
        session._diag.connected = True
        session._delivery_destination = MagicMock()

        mock_rns = MagicMock()
        mock_rns.Identity.recall = schedule
        mock_rns.Transport.request_path = MagicMock()
        mock_lxmf = MagicMock()
        mock_lxmf.LXMessage = _FakeLXMessage
        mock_router = MagicMock()
        session._router = mock_router

        with patch(
            "medre.adapters.lxmf.session._require_lxmf",
            return_value=(mock_rns, mock_lxmf),
        ):
            task = asyncio.ensure_future(
                session._send_real(
                    destination_hash="ab" * 16,
                    content="cancel me",
                )
            )
            await asyncio.sleep(0.15)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        mock_rns.Transport.request_path.assert_called_once()
        mock_router.handle_outbound.assert_not_called()
        assert session._outbound_deliveries == {}
        await session.stop()

    async def test_cancel_event_aborts_discovery_without_handoff(
        self, monkeypatch
    ) -> None:
        """A cancellation event aborts only the discovery wait, never a handoff."""
        schedule = _RecallSchedule(calls_before_identity=None)  # never resolves
        cancel_event = asyncio.Event()
        asyncio.get_running_loop().call_later(0.15, cancel_event.set)
        session, mock_rns, mock_router, exc, result, elapsed = await _send_once(
            monkeypatch,
            recall_schedule=schedule,
            budget=5.0,
            cancel_event=cancel_event,
        )
        assert isinstance(exc, LxmfSendCancelled)
        assert exc.transient is True
        assert elapsed < 1.0
        mock_rns.Transport.request_path.assert_called_once()
        mock_router.handle_outbound.assert_not_called()
        assert session._outbound_deliveries == {}

    async def test_cancel_event_after_resolution_is_a_noop(self, monkeypatch) -> None:
        """A cancel landing after discovery resolved never aborts the handoff."""
        schedule = _RecallSchedule(calls_before_identity=0)  # immediate identity
        cancel_event = asyncio.Event()
        cancel_event.set()
        session, mock_rns, mock_router, exc, result, elapsed = await _send_once(
            monkeypatch,
            recall_schedule=schedule,
            budget=5.0,
            cancel_event=cancel_event,
        )
        assert exc is None
        native_id, _state = result  # type: ignore[misc]
        assert native_id is not None
        assert mock_router.handle_outbound.call_count == 1

    async def test_pacing_survives_a_preset_cancellation_event(
        self, monkeypatch
    ) -> None:
        """Cancellation aborts discovery only; the pacing delay runs in full."""
        schedule = _RecallSchedule(calls_before_identity=None)  # never resolves
        cancel_event = asyncio.Event()
        cancel_event.set()
        session, mock_rns, mock_router, exc, elapsed = (None,) * 5
        session, mock_rns, mock_router, exc, _result, elapsed = await _send_once(
            monkeypatch,
            recall_schedule=schedule,
            budget=5.0,
            cancel_event=cancel_event,
            delay=0.5,
        )
        assert isinstance(exc, LxmfSendCancelled)
        # The pacing sleep completed before the discovery abort.
        assert elapsed >= 0.45
        assert elapsed < 5.0
        mock_rns.Transport.request_path.assert_called_once()
        mock_router.handle_outbound.assert_not_called()
