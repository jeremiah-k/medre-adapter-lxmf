"""LXMF transport adapter for the MEDRE framework.

:class:`LxmfAdapter` connects to an LXMF router/node and bridges
inbound message payloads into the MEDRE canonical event stream and
outbound rendered payloads back to the mesh.

**Soft dependency**: all ``lxmf`` / ``RNS`` imports are guarded behind
:mod:`~medre.adapters.lxmf.compat`.  If the packages are not installed
the adapter raises :class:`~medre.adapters.lxmf.errors.LxmfConnectionError`
on :meth:`start` when using non-fake connection types.

Connection modes
----------------
The adapter supports connection types configured via
:class:`~medre.config.adapters.lxmf.LxmfConfig`:

``"fake"``
    No real client.  Used for testing without hardware.  Inbound
    simulation via :meth:`simulate_inbound`; outbound via :meth:`deliver`
    returns an :class:`AdapterHandoffResult` with honest
    ``outbound``/``pending`` delivery semantics.

``"reticulum"``
    Connects to a locally-running Reticulum instance via the ``RNS``
    and ``lxmf`` packages.  Requires ``lxmf`` optional dependency at
    runtime.  Lifecycle is owned by
    :class:`~medre.adapters.lxmf.session.LxmfSession`.

Lifecycle
---------
:meth:`start` and :meth:`stop` are idempotent — calling them multiple
times is safe.  The adapter tracks background :class:`asyncio.Task`
instances spawned by inbound packet callbacks and drains them on stop.

The adapter delegates all SDK interaction to its owned
:class:`~medre.adapters.lxmf.session.LxmfSession` instance.  The
session owns raw transport; the adapter owns semantic conversion.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from medre.core.events.canonical import CanonicalEvent

from medre.core.contracts.adapter import (
    AdapterCapabilities,
    AdapterContext,
    AdapterContract,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.contracts.delivery import (
    AdapterHandoffResult,
    PostHandoffObservation,
)
from medre.core.events.delivery import (
    DELIVERY_OBSERVATION_STATE_VALUES,
)
from medre.core.rendering.renderer import RenderingResult
from medre.core.supervision.diagnostic_contract import PENDING_DELIVERY_COUNT

from medre.adapters.lxmf.codec import LxmfCodec
from medre.adapters.lxmf.compat import HAS_LXMF
from medre.adapters.lxmf.errors import (
    LxmfConnectionError,
    LxmfSendError,
)
from medre.adapters.lxmf.event_shape import LXMF_NATIVE_SCHEMA_VERSION
from medre.adapters.lxmf.packet_classifier import LxmfPacketClassifier
from medre.adapters.lxmf.session import LxmfSession
from medre.adapters.lxmf.session_context import (
    LxmfDeliveryContext as _LxmfDeliveryObservationContext,
)
from medre.adapters.lxmf.startup_info import build_startup_info
from medre.adapters.lxmf.worker_session import WorkerSession
from medre.config.adapters.lxmf import LxmfConfig

# Capabilities for the LXMF transport adapter.
_LXMF_CAPABILITIES = AdapterCapabilities(
    text=True,
    title=True,
    replies="fallback",
    threads="fallback",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    attachments=False,
    metadata_fields=True,
    store_and_forward=True,
    direct_messages=True,
    channels=False,
    identity_encryption=True,
    mesh_routing=True,
    max_text_bytes=None,
    max_text_chars=16384,
)

# Maximum entries in the inbound dedup OrderedDict (LRU eviction).
_DEDUP_MAX_SIZE = 1024


class LxmfAdapter(AdapterContract):
    """Transport adapter for LXMF routers/nodes.

    Connects to an LXMF router, receives message payloads, and publishes
    them as canonical events.  Outbound rendered payloads are enqueued
    for paced delivery.

    All SDK interaction is delegated to the owned
    :class:`~medre.adapters.lxmf.session.LxmfSession` instance.

    Parameters
    ----------
    config:
        Validated :class:`~medre.config.adapters.lxmf.LxmfConfig`.
    reticulum_config_dir:
        Optional explicit Reticulum configuration directory for embedded/local
        isolation. ``None`` preserves the SDK's normal discovery behavior.
    """

    adapter_id: str
    platform: str = "lxmf"
    role: AdapterRole = AdapterRole.TRANSPORT

    def __init__(
        self,
        config: LxmfConfig,
        *,
        reticulum_config_dir: str | None = None,
    ) -> None:
        super().__init__()
        config.validate()
        self._config = config
        self.adapter_id = config.adapter_id
        self._capabilities = _LXMF_CAPABILITIES
        # Explicit constructor injection wins over the config field so
        # programmatic callers can override; runtime-built adapters pass
        # only the config, whose ``reticulum_config_dir`` field then
        # selects the isolated Reticulum configuration directory.
        self._reticulum_config_dir: str | None = (
            reticulum_config_dir
            if reticulum_config_dir is not None
            else config.reticulum_config_dir
        )
        self._session: LxmfSession | WorkerSession | None = self._new_session()
        self._codec = LxmfCodec(config.adapter_id, config)
        self._classifier = LxmfPacketClassifier(config)
        self.ctx: AdapterContext | None = None
        self._started: bool = False
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._observation_tasks: set[asyncio.Task[Any]] = set()

        # Cached local health from an explicit probe or native observation.
        self._last_health: str | None = None
        self._health_epoch = 0
        self._reported_health: str | None = None

        # Inbound evidence counters.  LXMF does not expose packet classes
        # like Meshtastic, so these count normalized message decisions.
        self._classifier_messages_seen: int = 0
        self._classifier_messages_relayed: int = 0
        self._classifier_messages_ignored: int = 0
        self._classifier_messages_ack_ignored: int = 0
        self._classifier_messages_non_text_ignored: int = 0
        self._inbound_duplicates_suppressed: int = 0
        self._inbound_published: int = 0

        # Inbound dedup: keyed by (message_id, content).
        # Prevents duplicate events from Reticulum redelivery.
        # Including content ensures distinct payloads sharing the same
        # message_id are both processed, while exact replays are suppressed.
        # Bounded OrderedDict — least-recently-seen entries evicted when full.
        # Cleared on stop/start boundaries.
        self._inbound_dedup: OrderedDict[tuple[str, str], None] = OrderedDict()

    # -- Lifecycle ----------------------------------------------------------

    def _new_session(self) -> LxmfSession | WorkerSession:
        """Keep fake sessions local and every real SDK constructor in its worker."""
        if self._config.connection_type == "fake":
            return LxmfSession(
                self._config,
                self.adapter_id,
                reticulum_config_dir=self._reticulum_config_dir,
            )
        return WorkerSession(
            self._config, reticulum_config_dir=self._reticulum_config_dir
        )

    def _reset_inbound_evidence(self) -> None:
        """Reset per-session inbound counters and dedup state."""
        self._classifier_messages_seen = 0
        self._classifier_messages_relayed = 0
        self._classifier_messages_ignored = 0
        self._classifier_messages_ack_ignored = 0
        self._classifier_messages_non_text_ignored = 0
        self._inbound_duplicates_suppressed = 0
        self._inbound_published = 0
        self._inbound_dedup.clear()

    def _classification_allows_relay(self, classification: dict[str, Any]) -> bool:
        """Record a classifier decision and return whether it should relay."""
        self._classifier_messages_seen += 1
        if classification["category"] != "text":
            self._classifier_messages_ignored += 1
            self._classifier_messages_non_text_ignored += 1
            return False
        if classification["is_ack"]:
            self._classifier_messages_ignored += 1
            self._classifier_messages_ack_ignored += 1
            return False
        return True

    def _record_duplicate_suppressed(self) -> None:
        """Record an inbound duplicate suppressed before publish."""
        self._classifier_messages_ignored += 1
        self._inbound_duplicates_suppressed += 1

    def _resolve_display_name(self, source_hash: str | None) -> str | None:
        """Resolve a display name from the session's local announce cache.

        Delegates to :meth:`LxmfSession.resolve_display_name`, which
        performs a synchronous local lookup against the SDK's known
        destinations.  Returns ``None`` when the session is unavailable
        (fake mode or not started) or the sender is not in the announce
        cache.  Never raises.

        Mirrors :meth:`MeshCoreAdapter._resolve_contact_label`.

        Parameters
        ----------
        source_hash:
            Hex-encoded LXMF source hash from the packet.  May be
            ``None`` or empty; both yield ``None``.
        """
        if self._session is None or not source_hash:
            return None
        try:
            return self._session.resolve_display_name(source_hash)
        except Exception:
            return None

    def _enrich_with_display_name(self, packet: dict[str, Any]) -> None:
        """Inject announce-resolved display name when the packet lacks one.

        Precedence: message-carried ``source_name`` > announce-resolved
        display name > ``None``.  Only fills in when the packet's
        ``source_name`` is empty/missing, so a message-carried name
        always wins.  Mutates the packet dict in place; never raises.
        Failures resolve to no injection (``source_name`` stays empty),
        so enrichment is best-effort and never blocks ingestion.

        The injected value is picked up by :meth:`LxmfCodec.decode`, which
        projects it into ``metadata.native.data["lxmf"]["display_name"]``.
        """
        try:
            existing = packet.get("source_name")
            if isinstance(existing, str) and existing.strip():
                return  # message-carried name wins
            source_hash = packet.get("source_hash")
            if not isinstance(source_hash, str) or not source_hash.strip():
                return
            resolved = self._resolve_display_name(source_hash)
            if resolved:
                packet["source_name"] = resolved
        except Exception as exc:
            if self.ctx is not None:
                self.ctx.logger.debug(
                    "LxmfAdapter %s: display-name enrichment skipped: %s",
                    self.adapter_id,
                    exc,
                )

    async def start(self, ctx: AdapterContext) -> None:
        """Connect to the LXMF router/node and begin receiving events.

        Idempotent: calling start on an already-started adapter is a no-op.

        Parameters
        ----------
        ctx:
            Runtime context supplied by the framework.

        Raises
        ------
        LxmfConnectionError
            If ``lxmf`` / ``RNS`` are not installed and connection_type
            is not ``"fake"``, or if the session cannot connect.
        """
        if self._started:
            return

        # Clear cached health at lifecycle boundary so diagnostics
        # never reports a stale health string from a previous session.
        self._last_health = None
        self._health_epoch += 1
        self._reported_health = None
        health_epoch = self._health_epoch

        self._reset_inbound_evidence()
        self.ctx = ctx
        # NOTE: _mark_started is deferred until after session.start succeeds.
        # Early call would leak _start_time past a failed startup.

        if self._config.connection_type != "fake":
            if not HAS_LXMF:
                self.ctx = None
                self._start_time = None
                raise LxmfConnectionError(
                    "lxmf/RNS not installed; pip install 'medre-adapter-lxmf'. "
                    f"connection_type={self._config.connection_type!r}"
                )

        if self._session is None:
            self._session = self._new_session()
        session = self._session
        if isinstance(session, WorkerSession):
            session.set_health_callback(
                lambda: self._report_native_health(health_epoch)
            )
        try:
            await session.start(
                message_callback=self._on_packet,
            )
        except asyncio.CancelledError:
            # Best-effort cleanup of partially-started session.
            try:
                await asyncio.shield(session.stop(timeout=2.0))
            except Exception:
                pass
            self._session = None
            self._started = False
            self._start_time = None
            self.ctx = None
            raise
        except LxmfConnectionError:
            # Best-effort cleanup of partially-started session.
            try:
                await session.stop(timeout=5.0)
            except Exception:
                pass
            self._started = False
            self._start_time = None
            self.ctx = None
            raise
        except Exception as exc:
            # Best-effort cleanup of partially-started session.
            try:
                await session.stop(timeout=5.0)
            except Exception:
                pass
            self._started = False
            self._start_time = None
            self.ctx = None
            raise LxmfConnectionError(f"LXMF session failed to start: {exc}") from exc

        # Wire delivery state callback for terminal state notifications.
        session.set_delivery_state_callback(self._on_delivery_state)

        self._mark_started(ctx)
        self._started = True
        self._report_native_health(health_epoch)
        ctx.logger.info(
            "LxmfAdapter %s started (mode=%s)",
            self.adapter_id,
            self._config.connection_type,
        )

    async def stop(self, timeout: float = 5.0) -> None:
        """Disconnect from the LXMF router/node.

        An already-stopped adapter only cleans up a lingering session.  Flushes
        already-started observation writes before cancelling ordinary background
        tasks and shutting down the session.

        The runtime stop helper grants this whole method one cooperative
        window of *timeout* seconds before it cancels the stop task, so the
        drains and the session shutdown share a single deadline: the
        observation drain is bounded to a quarter of the budget per phase
        (wait and post-cancellation cleanup), the background drain gets half
        of what remains, and the session teardown — which releases the
        LXMRouter, its atexit handler, and Reticulum destination
        registrations — keeps the rest so a blocked evidence write cannot
        starve SDK teardown.

        Parameters
        ----------
        timeout:
            Maximum seconds to wait for a clean shutdown.
        """
        self._health_epoch += 1
        self._reported_health = None
        if not self._started:
            # Still clean up any lingering session from a failed/cancelled start.
            if self._session is not None:
                await self._session.stop(timeout=timeout)
                self._session = None
            return

        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        worker_stop_error: BaseException | None = None
        if isinstance(self._session, WorkerSession):
            try:
                await self._session.stop(timeout=timeout * 0.75)
            except BaseException as exc:
                worker_stop_error = exc

        # Gate callbacks immediately — prevents race between drain completing
        # and session.stop() unsubscribing.  First let delivery-state updates
        # that SDK threads already bridged onto this loop run and spawn their
        # observation tasks; closing the gate before that pass would silently
        # drop terminal states that arrived just before stop was scheduled.
        await asyncio.sleep(0)
        self._started = False
        self._start_time = None

        # Clear cached health at lifecycle boundary.
        self._last_health = None

        # Post-handoff evidence that was already reported before the stop gate
        # gets a bounded chance to commit.  Ordinary background work keeps the
        # existing cancel-first shutdown behavior.
        await self._drain_observation_tasks(
            max(0.0, min(timeout * 0.25, (deadline - loop.time()) * 0.5))
        )
        await self._drain_background_tasks(max(0.0, (deadline - loop.time()) * 0.5))

        # Stop the session (which tears down SDK objects) with whatever
        # budget remains.
        if self._session is not None and not isinstance(self._session, WorkerSession):
            await self._session.stop(timeout=max(0.0, deadline - loop.time()))

        self._inbound_dedup.clear()
        if self.ctx is not None:
            self.ctx.logger.info("LxmfAdapter %s stopped", self.adapter_id)
        if worker_stop_error is not None:
            raise worker_stop_error

    async def health_check(self) -> AdapterInfo:
        """Return a snapshot of the adapter's current local health.

        The health string reflects **local** liveness only — the
        MEDRE-owned session and its LXMRouter lifecycle flags:

        - ``"healthy"`` — the adapter is started and the session
          reports its local router as connected and running.
        - ``"failed"`` — the adapter is started but the local
          session/router is missing or torn down (for example the
          session was stopped underneath a still-started adapter).
        - ``"unknown"`` — the adapter is not started; no claim is
          made.

        This is deliberately NOT a remote-transport health claim.
        The pinned LXMF/RNS SDKs expose no supported peer-liveness
        API, and MEDRE never sends probes merely to answer health,
        so peer reachability is unobservable here and is reported
        separately as ``"unknown"`` in :meth:`diagnostics`
        (``peer_reachability``).  Reticulum also exposes no
        transport-down event, so a silently lost transport is first
        noticed on the next outbound send — a documented limitation,
        not an invented failure.

        Returns
        -------
        AdapterInfo
            Metadata describing the adapter's state with a health
            string of ``"healthy"``, ``"unknown"``, or ``"failed"``.
        """
        if self._started and isinstance(self._session, WorkerSession):
            await self._session.refresh()
        return self._health_info()

    def _report_native_health(self, epoch: int) -> None:
        """Report local native-owner health without refreshing or probing peers."""
        if epoch != self._health_epoch or not self._started or self.ctx is None:
            return
        info = self._health_info()
        report = getattr(self.ctx, "report_health", None)
        if report is None or self._reported_health == info.health:
            return
        try:
            report(info)
            self._reported_health = info.health
        except Exception as exc:
            self.ctx.logger.warning(
                "LXMF health notification failed (%s)", type(exc).__name__
            )

    def _health_info(self) -> AdapterInfo:
        """Project cached local router/process facts; remote reachability stays unknown."""
        if not self._started:
            health = "unknown"
        elif (
            self._session is not None
            and self._session.router_running
            and self._session.connected
        ):
            health = (
                "degraded"
                if isinstance(self._session, WorkerSession)
                and self._session.status_delayed
                else "healthy"
            )
        else:
            health = "failed"
        self._last_health = health
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version="0.3.1",
            capabilities=self._capabilities,
            health=health,
        )

    # -- Diagnostics --------------------------------------------------------

    def diagnostics(self) -> dict[str, Any]:
        """Return adapter-level diagnostics composed from session state.

        No secrets, private keys, identity material, or raw RNS/LXMF
        objects are exposed.  All values are JSON-safe primitives
        (bool, int, str, None) by construction — session properties
        are scalar and the normalisation boundary guarantees no raw
        SDK objects leak.
        """
        base: dict[str, Any] = {
            "adapter_id": self.adapter_id,
            "platform": self.platform,
            "started": self._started,
            "mode": self._config.connection_type,
            "health": self._last_health,
            # Truthful health scope: the health string describes the
            # MEDRE-owned local session/router lifecycle only.  Peer
            # reachability is not observable without sending traffic
            # (the pinned SDK has no supported peer-liveness API and
            # MEDRE never probes merely to answer health), so it is
            # reported as an explicit ``"unknown"`` rather than folded
            # into the health string or fabricated as a success value.
            "health_scope": "local_session_and_router",
            "peer_reachability": "unknown",
            "classifier_messages_seen": self._classifier_messages_seen,
            "classifier_messages_relayed": self._classifier_messages_relayed,
            "classifier_messages_ignored": self._classifier_messages_ignored,
            "classifier_messages_ack_ignored": self._classifier_messages_ack_ignored,
            "classifier_messages_non_text_ignored": (
                self._classifier_messages_non_text_ignored
            ),
            "inbound_duplicates_suppressed": self._inbound_duplicates_suppressed,
            "inbound_published": self._inbound_published,
        }
        if self._session is not None:
            session_diag = self._session.diagnostics()
            base["session"] = {
                "connected": session_diag.connected,
                "router_running": session_diag.router_running,
                "reconnecting": session_diag.reconnecting,
                "reconnect_attempts": session_diag.reconnect_attempts,
                "last_message_time": session_diag.last_message_time,
                "transient_delivery_failures": session_diag.transient_delivery_failures,
                "permanent_delivery_failures": session_diag.permanent_delivery_failures,
                "last_error": session_diag.last_error,
                "known_path_count": session_diag.known_path_count,
                "propagation_enabled": session_diag.propagation_enabled,
                PENDING_DELIVERY_COUNT: session_diag.pending_delivery_count,
                "mode": session_diag.mode,
                # Legacy counter name: successful local SDK calls, not emission.
                "announces_sent": session_diag.announces_sent,
                "destination_stamp_state": session_diag.destination_stamp_state,
                "announce_failures": session_diag.announce_failures,
                "last_announce_error": session_diag.last_announce_error,
                "deliveries_received": session_diag.deliveries_received,
            }
        return base

    # -- Startup info -------------------------------------------------------

    def startup_info(self) -> dict[str, Any]:
        """Facts the adapter already holds, for core's startup block.

        Core duck-types this callable at the ready transition and renders
        the returned scalar facts; display ordering and caps are core's
        business.  Pure read: no RNS or interface I/O, no resource
        acquisition, no session mutation — the delivery-destination hash
        is a single atomic attribute read of the bound session, safe to
        call from any worker thread.  Facts not held yet (the delivery
        hash before the delivery identity registers, or an RNS version
        when the package is absent) are omitted rather than probed:
        startup info never gates, blocks, or delays the interface.
        """
        session = self._session
        destination_hash = (
            session.delivery_destination_hash if session is not None else None
        )
        return build_startup_info(self._config, destination_hash=destination_hash)

    # -- Background task management -----------------------------------------

    async def _drain_observation_tasks(self, timeout: float = 5.0) -> None:
        """Boundedly flush already-started post-handoff evidence writes.

        New delivery-state callbacks are gated before this method runs.  Tasks
        that were already scheduled get a chance to finish because cancelling
        them immediately could discard a provider fact that MEDRE had already
        accepted for durable persistence.  A task that exceeds *timeout* is
        cancelled so adapter shutdown still converges, and the post-cancellation
        grace is bounded with ``asyncio.wait``, which returns at its deadline
        even when a task suppresses ``CancelledError`` — awaiting the cancelled
        tasks through ``wait_for`` instead would let a cancellation-resistant
        write hold the stop deadline open.
        """
        tasks = list(self._observation_tasks)
        if not tasks:
            return
        done, pending = await asyncio.wait(tasks, timeout=max(0.0, timeout))
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=max(0.0, timeout))
        self._observation_tasks.difference_update(done)
        self._observation_tasks.difference_update(pending)

    async def _drain_background_tasks(self, timeout: float = 5.0) -> None:
        """Cancel and await all tracked ordinary background tasks.

        Parameters
        ----------
        timeout:
            Maximum seconds to wait for tasks to finish after cancellation.
        """
        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._background_tasks, return_exceptions=True),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                pass
        self._background_tasks.clear()

    # -- Outbound delivery --------------------------------------------------

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        """Enqueue a pre-rendered payload for paced delivery.

        The *result.payload* is expected to be an LXMF-ready content
        dict already rendered by
        :class:`~medre.adapters.lxmf.renderer.LxmfRenderer`.

        In fake mode, returns an :class:`AdapterHandoffResult` with a
        deterministic native_message_id and pending delivery state.

        In real mode, sends via the session's LXMF router and returns
        an honest result with the LXMF message hash and delivery state.

        **Honest delivery semantics**: the hand-off disposition is
        ``"transport_handoff"`` once the adapter gives the message to the
        LXMRouter (local acceptance).  This does **not** mean the
        message was confirmed delivered to the recipient.  LXMF
        delivery is asynchronous and multi-hop; the actual delivery
        state transitions are tracked per-message in the session.  The
        result metadata records only the initial state; later terminal states
        are reported separately as post-handoff delivery observations.

        Parameters
        ----------
        result:
            The rendered payload to deliver.

        Returns
        -------
        AdapterHandoffResult
            Handoff result with native message ID and state metadata.

        Raises
        ------
        AdapterPermanentError
            If a permanent error occurs (invalid input type, adapter not
            started, invalid destination, not initialised).
        AdapterSendError
            If a transient error occurs (timeout, connection, transport).
            ``transient`` is ``True``.
        asyncio.CancelledError
            Propagates without swallowing task cancellation.
        """
        if not isinstance(result, RenderingResult):
            raise AdapterPermanentError(
                f"LxmfAdapter.deliver() accepts RenderingResult only, "
                f"got {type(result).__name__}. Use simulate_inbound() for "
                f"the inbound path."
            )

        # Lifecycle/startup state missing — cannot be repaired by retry.
        if not self._started:
            raise AdapterPermanentError("Adapter not started")

        payload = result.payload
        if not isinstance(payload, dict):
            raise AdapterPermanentError("LXMF renderer produced a non-mapping payload")

        content = payload.get("content", "")
        title = payload.get("title", "")
        destination_hash = payload.get("destination_hash", "")
        delivery_method = payload.get("delivery_method")
        fields = payload.get("fields")

        if not isinstance(content, str) or not isinstance(title, str):
            raise AdapterPermanentError("LXMF rendered content and title must be text")
        if not content and not title:
            raise AdapterPermanentError(
                "LXMF renderer produced an empty title/content payload"
            )

        delivery_context = (
            _LxmfDeliveryObservationContext(
                attempt_provenance=result.attempt_provenance,
                native_channel_id=(str(destination_hash) if destination_hash else None),
            )
            if result.attempt_provenance is not None
            else None
        )
        session = self._session
        if session is None:
            raise AdapterPermanentError("LXMF session is unavailable")
        try:
            native_id, delivery_state = await session.send_text(
                destination_hash=str(destination_hash),
                content=content,
                title=title,
                delivery_method=(str(delivery_method) if delivery_method else None),
                fields=fields if isinstance(fields, dict) else None,
                delivery_context=delivery_context,
            )
        except asyncio.CancelledError:
            raise
        except LxmfSendError as exc:
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            else:
                raise AdapterPermanentError(str(exc)) from exc
        except (TimeoutError, ConnectionError, OSError) as exc:
            raise AdapterSendError(str(exc), transient=True) from exc

        resolved_delivery_method = (
            str(delivery_method) if delivery_method else None
        ) or self._config.default_delivery_method

        return AdapterHandoffResult(
            native_message_id=native_id,
            native_channel_id=str(destination_hash) if destination_hash else None,
            note="accepted by LXMRouter — async delivery pending",
            confirmation_level="local_queue",
            metadata={
                "lxmf": {
                    "schema_version": LXMF_NATIVE_SCHEMA_VERSION,
                    "delivery_state": delivery_state.value,
                    "delivery_method": resolved_delivery_method,
                },
            },
        )

    # -- Inbound callback ---------------------------------------------------

    def _on_packet(self, packet: dict[str, Any]) -> asyncio.Task[None] | None:
        """Process an inbound LXMF message payload.

        Receives normalised message dicts from the session (never raw
        LXMF/RNS objects).  Classifies the packet, decodes it via the
        codec, and publishes the resulting canonical event inbound.

        Parameters
        ----------
        packet:
            Normalised LXMF message payload dict.
        """
        if not self._started:
            return None
        if self.ctx is None:
            return None

        try:
            classification = self._classifier.classify(packet)
            if not self._classification_allows_relay(classification):
                return None

            # Dedup: suppress exact duplicate messages by message_id + content.
            # OrderedDict bounded to _DEDUP_MAX_SIZE (LRU eviction):
            # least-recently-seen entries evicted when full.
            dedup_key: tuple[str, str] | None = None
            msg_id = packet.get("message_id")
            if msg_id is not None:
                dedup_key = (str(msg_id), str(packet.get("content", "")))
                if dedup_key in self._inbound_dedup:
                    self._inbound_dedup.move_to_end(dedup_key)
                    self._record_duplicate_suppressed()
                    return None

            self._classifier_messages_relayed += 1

            # Enrich with announce-resolved display name before decode so
            # the codec can project it into the versioned LXMF display-name field.
            self._enrich_with_display_name(packet)

            # Decode before committing dedup key so that decode failures
            # do not suppress redelivery of the same packet.
            canonical = self._codec.decode(packet)

            # Commit dedup key only after successful decode.  The key
            # guards the async publish window against concurrent
            # duplicates.  If publish fails _on_packet_async rolls it
            # back so redelivery is not suppressed.
            if dedup_key is not None:
                self._inbound_dedup[dedup_key] = None
                if len(self._inbound_dedup) > _DEDUP_MAX_SIZE:
                    self._inbound_dedup.popitem(last=False)

            task = asyncio.create_task(self._on_packet_async(canonical, dedup_key))
            task.add_done_callback(self._background_tasks.discard)
            self._background_tasks.add(task)
            return task
        except Exception:
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "LxmfAdapter %s: error processing inbound packet",
                    self.adapter_id,
                )

        return None

    async def _on_packet_async(
        self,
        canonical: CanonicalEvent,
        dedup_key: tuple[str, str] | None = None,
    ) -> None:
        """Async handler for packets received via :meth:`_on_packet`.

        Publishes the canonical event and logs exceptions from the
        background task.

        Re-checks ``_started`` before publishing to close the race
        window where a task was scheduled by :meth:`_on_packet` but
        has not yet executed when :meth:`stop` sets ``_started = False``.

        Parameters
        ----------
        canonical:
            The decoded canonical event to publish.
        dedup_key:
            The dedup key committed by :meth:`_on_packet` after
            successful decode.  Rolled back on publish failure so that
            redelivery is not suppressed.
        """
        try:
            if self.ctx is not None and self._started:
                is_stale = self._is_stale_event(canonical)
                await self.publish_inbound(canonical)
                if not is_stale:
                    self._inbound_published += 1
        except Exception:
            # Roll back dedup key so redelivery is not suppressed.
            if dedup_key is not None:
                self._inbound_dedup.pop(dedup_key, None)
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "LxmfAdapter %s: error in background publish",
                    self.adapter_id,
                )

    def _on_delivery_state(
        self,
        message_hash: str,
        state: str,
        delivery_context: object | None,
    ) -> asyncio.Task[None] | None:
        """Report an LXMF provider delivery state as append-only evidence.

        The session passes through an opaque correlation object captured at
        send initiation, so SDK state updates are tied to the exact durable
        attempt without a post-send lookup race.  Core remains lifecycle
        authority: this provider observation never rewrites a receipt or outbox row.
        """
        if not self._started:
            return None
        if self.ctx is not None:
            self.ctx.logger.info(
                "LxmfAdapter %s: delivery %s → %s",
                self.adapter_id,
                message_hash[:16],
                state,
            )

        callback = self.ctx.report_delivery_feedback if self.ctx else None
        if callback is None or not isinstance(
            delivery_context, _LxmfDeliveryObservationContext
        ):
            return None
        if state not in DELIVERY_OBSERVATION_STATE_VALUES:
            return None

        error = None
        if state != "delivered":
            error = f"LXMF reported terminal delivery state {state}"
        provenance = delivery_context.attempt_provenance
        record = PostHandoffObservation(
            attempt_provenance=provenance,
            state=state,  # type: ignore[arg-type]
            native_channel_id=delivery_context.native_channel_id,
            native_message_id=message_hash,
            confirmation_level="unknown",
            error=error,
            metadata={
                "lxmf": {
                    "schema_version": LXMF_NATIVE_SCHEMA_VERSION,
                    "delivery_state": state,
                }
            },
        )
        task = asyncio.create_task(self._report_delivery_feedback(callback, record))
        task.add_done_callback(self._observation_tasks.discard)
        self._observation_tasks.add(task)
        return task

    async def _report_delivery_feedback(
        self,
        callback: Any,
        record: PostHandoffObservation,
    ) -> None:
        """Report post-handoff evidence without leaking callback failures.

        The runtime callback already contains persistence failures, but adapter
        contexts are also constructed directly by tests and embedders.  Keep
        this background-task boundary self-contained so an external callback
        exception cannot become an un-retrieved task failure.
        """
        try:
            await callback(record)
        except asyncio.CancelledError:
            raise
        except Exception:
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "LxmfAdapter %s: failed to record delivery observation "
                    "for outbox_id=%s attempt=%s state=%s",
                    self.adapter_id,
                    record.attempt_provenance.outbox_id,
                    record.attempt_provenance.attempt_number,
                    record.state,
                )

    async def simulate_inbound(self, packet: dict[str, Any]) -> None:
        """Simulate an inbound LXMF message payload for testing.

        Classifies, decodes, and publishes the packet through the same
        path as a real inbound packet.

        Parameters
        ----------
        packet:
            Raw LXMF message payload dict.

        Raises
        ------
        RuntimeError
            If the adapter has not been started yet.
        """
        if self.ctx is None:
            raise RuntimeError(
                f"Adapter {self.adapter_id!r} has not been started; "
                f"call start() before simulate_inbound()"
            )

        # Lifecycle guard: refuse post-stop calls.  ctx is retained
        # after stop() but _started is cleared — a stale ctx must not
        # be sufficient to publish lifecycle-stale inbound messages.
        if not self._started:
            return

        classification = self._classifier.classify(packet)
        if not self._classification_allows_relay(classification):
            return

        # Dedup: suppress exact duplicate messages by message_id + content.
        dedup_key: tuple[str, str] | None = None
        msg_id = packet.get("message_id")
        if msg_id is not None:
            dedup_key = (str(msg_id), str(packet.get("content", "")))
            if dedup_key in self._inbound_dedup:
                self._inbound_dedup.move_to_end(dedup_key)
                self._record_duplicate_suppressed()
                return

        self._classifier_messages_relayed += 1

        # Enrich with announce-resolved display name before decode so
        # the codec can project it into the versioned LXMF display-name field.
        self._enrich_with_display_name(packet)

        # Decode and publish before committing dedup key so that
        # failures do not suppress redelivery.
        canonical = self._codec.decode(packet)
        is_stale = self._is_stale_event(canonical)
        await self.publish_inbound(canonical)
        if not is_stale:
            self._inbound_published += 1

        # Commit dedup key only after successful decode + publish.
        if dedup_key is not None:
            self._inbound_dedup[dedup_key] = None
            if len(self._inbound_dedup) > _DEDUP_MAX_SIZE:
                self._inbound_dedup.popitem(last=False)

    # -- Codec access -------------------------------------------------------

    def get_codec(self) -> LxmfCodec:
        """Return the adapter's codec.

        Returns
        -------
        LxmfCodec
            The codec instance.
        """
        return self._codec

    # -- Session access -----------------------------------------------------

    @property
    def session(self) -> LxmfSession | WorkerSession | None:
        """The normalized local fake session or SDK-free native worker proxy."""
        return self._session
