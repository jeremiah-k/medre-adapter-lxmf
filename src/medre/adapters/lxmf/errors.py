"""LXMF adapter exception hierarchy.

All LXMF-specific errors inherit from :class:`LxmfError` so that
callers can catch the entire family with a single ``except LxmfError``
clause.

Hierarchy::

    LxmfError
    ├── LxmfConnectionError — connection failures
    ├── LxmfSendError       — message send failures
    ├── LxmfCodecError      — encode / decode failures
    └── LxmfPacketError     — malformed or unparseable packets
"""

from __future__ import annotations


class LxmfError(Exception):
    """Base exception for all LXMF adapter errors."""


class LxmfConnectionError(LxmfError):
    """Raised when the adapter cannot connect to an LXMF router/node."""


class LxmfSendError(LxmfError):
    """Raised when a message send operation fails.

    Parameters
    ----------
    transient:
        ``True`` (default) if the error may succeed on retry;
        ``False`` for permanent failures (e.g. invalid destination,
        not initialised).
    """

    transient: bool

    def __init__(self, *args: object, transient: bool = True) -> None:
        self.transient = transient
        super().__init__(*args)


class LxmfCodecError(LxmfError):
    """Raised when encode or decode operations fail."""


class LxmfPacketError(LxmfError):
    """Raised when a packet is malformed or cannot be parsed."""


class LxmfSessionError(LxmfError):
    """Raised when the LXMF session lifecycle encounters an error."""


class LxmfSendCancelled(LxmfSendError):
    """Cancelled before native handoff; no payload was submitted.

    A retryable pre-handoff outcome: nothing reached the router, so a later
    attempt can never duplicate this message.
    """

    def __init__(self, message: str = "Cancelled before native handoff") -> None:
        super().__init__(message, transient=True)


class LxmfHandoffUnknownError(LxmfSendError):
    """Native handoff may have occurred; automatic resubmission is unsafe.

    This is a non-retryable dispatch failure, not evidence that the recipient
    failed to receive the message. Reconcile the native queue before retrying.
    """

    def __init__(
        self, message: str = "LXMF handoff outcome unknown; automatic retry suppressed"
    ) -> None:
        super().__init__(message, transient=False)
