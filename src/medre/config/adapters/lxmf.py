"""LXMF adapter configuration.

:class:`LxmfConfig` is a frozen dataclass that holds all settings
required to connect to an LXMF router or node.  Use
:meth:`LxmfConfig.validate` to verify the configuration before
passing it to :class:`LxmfAdapter`.

Connection types
----------------
``"fake"``
    No real LXMF/Reticulum connectivity.  Used for testing without
    the ``lxmf`` / ``RNS`` packages installed.

``"reticulum"``
    Connect to a locally-running Reticulum instance via the ``RNS``
    and ``lxmf`` packages.  Accepted as a valid shape by
    :meth:`validate`; runtime availability is checked by
    :class:`~medre.adapters.lxmf.adapter.LxmfAdapter.start`.

All non-fake modes require the ``lxmf`` optional dependency at runtime.
:meth:`validate` checks shape only; :class:`~medre.adapters.lxmf.adapter.LxmfAdapter.start`
raises :class:`~medre.adapters.lxmf.errors.LxmfConnectionError` when the
SDK is unavailable or the session fails to start.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Literal, Self

from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    validate_relay_prefix,
)

from medre.config.adapters.lxmf_errors import LxmfConfigError

__all__ = ["LxmfConfig"]


# Allowed connection_type values.
ConnectionType = Literal["fake", "reticulum"]
_ALLOWED_CONNECTION_TYPES: frozenset[str] = frozenset({"fake", "reticulum"})

# The pinned router accepts positive message stamp costs strictly below
# RNS.Transport.STAMP_COST_CAP (100). Keep validation SDK-free.
MAX_MESSAGE_STAMP_COST = 99

# Allowed default_delivery_method values.
DefaultDeliveryMethod = Literal["direct", "opportunistic", "propagated", "paper"]
_ALLOWED_DELIVERY_METHODS: frozenset[str] = frozenset(
    {
        "direct",
        "opportunistic",
        "propagated",
        "paper",
    }
)

# Fields that must never contain secrets or private keys.
_NO_SECRET_FIELDS: frozenset[str] = frozenset(
    {
        "display_name",
    }
)


@dataclass(frozen=True)
class LxmfConfig:
    """Immutable configuration for a
    :class:`~medre.adapters.lxmf.adapter.LxmfAdapter`.

    Attributes
    ----------
    adapter_id:
        Unique identifier for this adapter instance.
    connection_type:
        Connection mode.  ``"fake"`` for testing (default).
        ``"reticulum"`` for real LXMF connectivity (requires ``lxmf``
        and ``RNS`` packages).
    display_name:
        Optional display name for LXMF announces.
    stamp_cost:
        Advertised LXMF message stamp cost. ``0`` leaves the message cost
        unset; positive integers must be in ``1..99``. This is independent
        of RNS destination, path-request and link-request stamp enforcement.
    default_delivery_method:
        Default LXMF delivery method: ``"direct"``, ``"opportunistic"``,
        ``"propagated"``, or ``"paper"``.  Defaults to ``"direct"``.
    outbound_propagation_node:
        Optional 16-byte LXMF propagation-node destination hash encoded as
        32 hexadecimal characters. Required when real-mode default delivery
        is ``"propagated"``.
    origin_label:
        Optional label identifying this adapter as a message origin in
        cross-transport relay attribution. A non-empty label renders as
        ``/{origin_label}`` after the sender in composed relay prefixes;
        an empty string (the default) renders no label.
    default_channel:
        Legacy radio-channel index. The field is accepted and validated
        for stored-config compatibility, but the LXMF runtime never
        reads it; leave it at the default ``0``.
    message_delay_seconds:
        Minimum delay between outbound messages (pacing).
    metadata_embedding:
        Whether to embed MEDRE metadata envelopes in the LXMF fields
        of messages this adapter sends.  Envelopes contain provenance
        data only (event IDs, adapter names, relation metadata).  No
        private keys or secrets are ever embedded.  Disable it for
        interop experiments with plain LXMF clients.
    identity_path:
        Path to a Reticulum identity file.  Required for non-fake
        connection types if the identity is not auto-generated.
        Must be a non-empty string when provided.
    reticulum_config_dir:
        Optional explicit Reticulum configuration directory for
        embedded/local isolation (e.g. a directory whose ``config``
        defines exactly one RNodeInterface and ``share_instance = No``).
        ``None`` keeps the SDK's normal discovery behavior
        (``/etc/reticulum``, then the user's config directory).  Ignored
        in fake mode.
    storage_path:
        Path to a directory used by ``LXMF.LXMRouter`` for persistent
        message and peer storage.  **Required** when
        ``connection_type="reticulum"`` — the validated LXMF
        LXMRouter behavior raises ``ValueError`` if ``storagepath``
        is ``None``.  Ignored in fake mode.
    announce_interval_seconds:
        Interval in seconds between LXMF announce requests for mesh path
        discovery. Positive values request an initial announce immediately;
        ``0`` disables automatic announces. Default ``600`` (10 minutes).
        Only used in non-fake connection modes —
        fake mode never creates network-visible announces.
    relay_prefix:
        Relay prefix control for human-readable attribution prepended to
        outbound LXMF message body text.  Unset (``None``, the default)
        composes cross-transport origin-code attribution
        (``[{origin_code}] {sender}/{origin_label}: ``, omitting
        ``/{origin_label}`` when no label resolved and rendering
        ``{sender}: `` for same-transport or unknown origins) via
        :func:`~medre.core.rendering.attribution.format_default_relay_prefix`.
        An explicit empty string (``""``) disables attribution.  Any other
        string is a strict custom template resolved by
        :func:`~medre.core.rendering.attribution.format_checked_relay_prefix`
        against extracted relay attribution data.  The prefix is for human
        readability only; the MEDRE metadata envelope remains the
        authoritative provenance source.
    """

    adapter_id: str
    connection_type: ConnectionType = "fake"
    display_name: str = ""
    stamp_cost: int = 8
    default_delivery_method: DefaultDeliveryMethod = "direct"
    outbound_propagation_node: str | None = None
    origin_label: str = ""
    default_channel: int = 0
    message_delay_seconds: float = 0.5
    metadata_embedding: bool = True
    identity_path: str | None = None
    reticulum_config_dir: str | None = None
    storage_path: str | None = None
    announce_interval_seconds: float = 600.0
    relay_prefix: str | None = None

    def validate(self) -> Self:
        """Validate the configuration and return *self* for chaining.

        Raises
        ------
        LxmfConfigError
            If any required field is missing or malformed.
        """
        if not self.adapter_id:
            raise LxmfConfigError("adapter_id must be non-empty")

        # --- connection_type ---
        if self.connection_type not in _ALLOWED_CONNECTION_TYPES:
            raise LxmfConfigError(
                f"connection_type must be one of "
                f"{sorted(_ALLOWED_CONNECTION_TYPES)}, "
                f"got {self.connection_type!r}"
            )

        # Non-fake connection types are valid shapes.  Runtime availability
        # (whether lxmf/RNS are installed) is checked by LxmfAdapter.start(),
        # not by config validation.  Config only validates that the value
        # is a known connection_type.

        # --- default_delivery_method ---
        if self.default_delivery_method not in _ALLOWED_DELIVERY_METHODS:
            raise LxmfConfigError(
                f"default_delivery_method must be one of "
                f"direct/opportunistic/propagated/paper, "
                f"got {self.default_delivery_method!r}"
            )

        # --- outbound_propagation_node ---
        if self.outbound_propagation_node is not None:
            if not isinstance(self.outbound_propagation_node, str):
                raise LxmfConfigError(
                    "outbound_propagation_node must be a 32-character "
                    "hex string or None"
                )
            node_hash = self.outbound_propagation_node
            if len(node_hash) != 32:
                raise LxmfConfigError(
                    "outbound_propagation_node must encode a 16-byte "
                    "destination hash (32 hex characters)"
                )
            if any(ch not in "0123456789abcdefABCDEF" for ch in node_hash):
                raise LxmfConfigError(
                    "outbound_propagation_node must contain only hexadecimal "
                    "characters"
                )
        if (
            self.connection_type == "reticulum"
            and self.default_delivery_method == "propagated"
            and self.outbound_propagation_node is None
        ):
            raise LxmfConfigError(
                "outbound_propagation_node is required when real-mode "
                "default_delivery_method='propagated'"
            )

        # --- numeric fields ---
        if isinstance(self.message_delay_seconds, bool):
            raise LxmfConfigError(
                "message_delay_seconds must be int or float, got bool"
            )
        if not isinstance(self.message_delay_seconds, (int, float)):
            raise LxmfConfigError(
                f"message_delay_seconds must be int or float, "
                f"got {type(self.message_delay_seconds).__name__}"
            )
        if not math.isfinite(self.message_delay_seconds):
            raise LxmfConfigError("message_delay_seconds must be finite")
        if self.message_delay_seconds < 0:
            raise LxmfConfigError(
                f"message_delay_seconds must be >= 0, "
                f"got {self.message_delay_seconds}"
            )
        if isinstance(self.default_channel, bool):
            raise LxmfConfigError("default_channel must be an int, got bool")
        if not isinstance(self.default_channel, int):
            raise LxmfConfigError(
                f"default_channel must be an int, got {type(self.default_channel).__name__}"
            )
        if self.default_channel < 0:
            raise LxmfConfigError(
                f"default_channel must be >= 0, got {self.default_channel}"
            )
        if isinstance(self.stamp_cost, bool):
            raise LxmfConfigError("stamp_cost must be an integer, not a boolean")
        if not isinstance(self.stamp_cost, int):
            raise LxmfConfigError(
                f"stamp_cost must be an integer, got {type(self.stamp_cost).__name__}"
            )
        if not 0 <= self.stamp_cost <= MAX_MESSAGE_STAMP_COST:
            raise LxmfConfigError(
                f"stamp_cost must be between 0 and {MAX_MESSAGE_STAMP_COST}, "
                f"got {self.stamp_cost}"
            )

        # --- identity_path ---
        if self.identity_path is not None:
            if not isinstance(self.identity_path, str):
                raise LxmfConfigError(
                    f"identity_path must be a string or None, "
                    f"got {type(self.identity_path).__name__}"
                )
            if not self.identity_path.strip():
                raise LxmfConfigError(
                    "identity_path must be a non-empty string when provided"
                )

        # --- reticulum_config_dir ---
        if self.reticulum_config_dir is not None:
            if not isinstance(self.reticulum_config_dir, str):
                raise LxmfConfigError(
                    f"reticulum_config_dir must be a string or None, "
                    f"got {type(self.reticulum_config_dir).__name__}"
                )
            if not self.reticulum_config_dir.strip():
                raise LxmfConfigError(
                    "reticulum_config_dir must be a non-empty string when provided"
                )

        # --- storage_path ---
        if self.storage_path is not None:
            if not isinstance(self.storage_path, str):
                raise LxmfConfigError(
                    f"storage_path must be a string or None, "
                    f"got {type(self.storage_path).__name__}"
                )
            if not self.storage_path.strip():
                raise LxmfConfigError(
                    "storage_path must be a non-empty string when provided"
                )
        if self.connection_type == "reticulum" and not self.storage_path:
            raise LxmfConfigError(
                "storage_path is required when connection_type='reticulum' "
                "(required by the validated LXMF LXMRouter behavior)"
            )

        # --- announce_interval_seconds ---
        if isinstance(self.announce_interval_seconds, bool):
            raise LxmfConfigError(
                "announce_interval_seconds must be int or float, got bool"
            )
        if not isinstance(self.announce_interval_seconds, (int, float)):
            raise LxmfConfigError(
                f"announce_interval_seconds must be int or float, "
                f"got {type(self.announce_interval_seconds).__name__}"
            )
        if not math.isfinite(self.announce_interval_seconds):
            raise LxmfConfigError("announce_interval_seconds must be finite")
        if self.announce_interval_seconds < 0:
            raise LxmfConfigError(
                f"announce_interval_seconds must be >= 0, "
                f"got {self.announce_interval_seconds}"
            )

        # --- relay_prefix ---
        if isinstance(self.relay_prefix, bool):
            raise LxmfConfigError(
                "relay_prefix must be a string or None, not a boolean"
            )
        if self.relay_prefix is not None and not isinstance(self.relay_prefix, str):
            raise LxmfConfigError(
                f"relay_prefix must be a string or None, "
                f"got {type(self.relay_prefix).__name__}"
            )

        # --- origin_label ---
        if isinstance(self.origin_label, bool):
            raise LxmfConfigError("origin_label must be a string, not a boolean")
        if not isinstance(self.origin_label, str):
            raise LxmfConfigError(
                f"origin_label must be a string, "
                f"got {type(self.origin_label).__name__}"
            )

        # --- metadata_embedding safety ---
        # metadata_embedding is a bool — no secrets can be embedded.
        # LxmfFieldsHelper.embed_envelope explicitly documents that
        # no private keys or secrets are embedded in envelopes.

        try:
            validate_relay_prefix(
                self.relay_prefix, truncatable=TRUNCATABLE_RELAY_LABELS
            )
        except ValueError as exc:
            raise LxmfConfigError(str(exc)) from exc
        return self
