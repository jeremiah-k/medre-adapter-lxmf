"""Executable contract checks for the pinned LXMF and Reticulum SDKs.

These tests are excluded from the default suite and run in the dedicated
``lxmf_sdk`` CI job with ``medre-adapter-lxmf`` installed.  They intentionally touch
real SDK classes so permissive fakes cannot hide constructor or state drift.
"""

from __future__ import annotations

import inspect
from importlib import import_module

import pytest
from medre_lxmf_tests.helpers.sdk_contract import (
    assert_installed_extra_matches_declared_pins,
)

pytestmark = pytest.mark.lxmf_sdk


def _load_sdks() -> tuple[object, object]:
    """Import the pinned LXMF and RNS modules or fail this contract tier."""
    try:
        return import_module("LXMF"), import_module("RNS")
    except ImportError as exc:  # pragma: no cover - CI dependency contract
        pytest.fail(f"lxmf_sdk tier requires medre-adapter-lxmf: {exc}")


def _destination_stub(rns: object, value: int) -> object:
    """Create a side-effect-free real ``RNS.Destination`` instance shell."""
    destination_type = rns.Destination
    destination = object.__new__(destination_type)
    destination.hash = bytes([value]) * 16
    return destination


def test_installed_lxmf_and_rns_match_declared_extra() -> None:
    """The contract tier executes against MEDRE's current declared SDK pins."""
    assert_installed_extra_matches_declared_pins("lxmf", ("lxmf", "rns"))


def test_lxmessage_requires_rns_destination_source() -> None:
    """LXMessage accepts a real Destination source and rejects a router/object."""
    lxmf, rns = _load_sdks()
    destination = _destination_stub(rns, 0x11)
    source = _destination_stub(rns, 0x22)

    message = lxmf.LXMessage(destination, source, "lxmf-sdk-contract")
    assert message.destination_hash == destination.hash
    assert message.source_hash == source.hash

    with pytest.raises(ValueError, match="invalid source"):
        lxmf.LXMessage(destination, object(), "invalid-source")


def test_native_attempt_limit_resolves_default_and_per_message_override() -> None:
    lxmf, rns = _load_sdks()
    message = lxmf.LXMessage(
        _destination_stub(rns, 0x11), _destination_stub(rns, 0x22), "limit"
    )
    router = object.__new__(lxmf.LXMRouter)
    assert message.max_delivery_attempts is None
    assert router.attempt_limit(message) == lxmf.LXMRouter.MAX_DELIVERY_ATTEMPTS
    message.max_delivery_attempts = 3
    assert router.attempt_limit(message) == 3


def test_lxmessage_constructor_accepts_medre_call_shape() -> None:
    """The constructor accepts the positional/keyword shape MEDRE actually uses."""
    lxmf, _ = _load_sdks()
    signature = inspect.signature(lxmf.LXMessage)
    signature.bind(
        object(),
        object(),
        "content",
        title="title",
        fields={},
        desired_method=object(),
    )


def test_router_identity_and_lookup_surfaces_match_session_usage() -> None:
    """Freeze every LXMF/RNS entry point used by the production session."""
    lxmf, rns = _load_sdks()

    # Full ``bind`` (not ``bind_partial``): the MEDRE call shape must also
    # supply every required parameter, so an SDK that adds a required argument
    # fails this contract instead of production with a ``TypeError``.
    router_signature = inspect.signature(lxmf.LXMRouter)
    router_signature.bind(identity=object(), storagepath="/tmp/medre-sdk-contract")

    for name in (
        "register_delivery_identity",
        "register_delivery_callback",
        "handle_outbound",
        "announce",
        "set_outbound_propagation_node",
        "get_outbound_propagation_node",
        "exit_handler",
    ):
        assert callable(getattr(lxmf.LXMRouter, name, None)), name

    registration_signature = inspect.signature(
        lxmf.LXMRouter.register_delivery_identity
    )
    registration_signature.bind(
        object(), object(), display_name="MEDRE", stamp_cost=None
    )

    for name in ("from_file", "recall", "recall_app_data"):
        assert callable(getattr(rns.Identity, name, None)), name

    assert isinstance(rns.Destination.OUT, int)
    assert isinstance(rns.Destination.SINGLE, int)
    inspect.signature(rns.Destination).bind(
        object(),
        rns.Destination.OUT,
        rns.Destination.SINGLE,
        "lxmf",
        "delivery",
    )
    assert callable(getattr(lxmf, "display_name_from_app_data", None))


def test_lxmessage_delivery_states_support_medre_mapping() -> None:
    """The named states and callbacks MEDRE uses remain available."""
    lxmf, _ = _load_sdks()
    assert callable(getattr(lxmf.LXMessage, "register_delivery_callback", None))
    assert callable(getattr(lxmf.LXMessage, "register_failed_callback", None))
    names = (
        "GENERATING",
        "OUTBOUND",
        "SENDING",
        "SENT",
        "DELIVERED",
        "REJECTED",
        "CANCELLED",
        "FAILED",
    )
    values = [getattr(lxmf.LXMessage, name) for name in names]
    assert all(isinstance(value, int) for value in values)
    assert len(set(values)) == len(values)


def test_router_and_reticulum_lifecycle_surfaces_exist() -> None:
    """Pin identity registration, announce, propagation, and shutdown surfaces."""
    lxmf, rns = _load_sdks()
    router = lxmf.LXMRouter
    assert callable(getattr(router, "register_delivery_identity", None))
    assert callable(getattr(router, "register_delivery_callback", None))
    assert callable(getattr(router, "announce", None))
    assert callable(getattr(router, "set_outbound_propagation_node", None))
    assert callable(getattr(router, "get_outbound_propagation_node", None))
    assert callable(getattr(router, "exit_handler", None))

    transport = rns.Transport
    inspect.signature(transport.enqueue_stamped_announce).bind(
        object(), app_data=b"test"
    )
    inspect.signature(router.get_announce_app_data).bind(object(), b"hash")
    assert callable(getattr(transport, "deregister_destination", None))
    assert callable(getattr(transport, "deregister_announce_handler", None))
    assert isinstance(getattr(transport, "announce_handlers", None), dict)

    handlers = import_module("LXMF.Handlers")
    router_owner = object()
    delivery_handler = handlers.LXMFDeliveryAnnounceHandler(router_owner)
    propagation_handler = handlers.LXMFPropagationAnnounceHandler(router_owner)
    assert delivery_handler.lxmrouter is router_owner
    assert propagation_handler.lxmrouter is router_owner

    reticulum = rns.Reticulum
    assert callable(getattr(reticulum, "get_instance", None))
    assert callable(getattr(reticulum, "exit_handler", None))
    assert callable(getattr(reticulum, "sigint_handler", None))
    assert callable(getattr(reticulum, "sigterm_handler", None))
    # MEDRE deliberately does not call global Reticulum shutdown per session.
    assert not hasattr(reticulum, "stop")


@pytest.mark.parametrize(
    ("size", "method"),
    [(286, "OPPORTUNISTIC"), (287, "OPPORTUNISTIC"), (288, "DIRECT"), (295, "DIRECT")],
)
def test_opportunistic_pack_respects_the_encrypted_packet_boundary(
    size: int,
    method: str,
) -> None:
    """Content above the encrypted packet budget falls back to link delivery."""
    lxmf, rns = _load_sdks()
    destination = _destination_stub(rns, 0x11)
    destination.type = rns.Destination.SINGLE
    source = _destination_stub(rns, 0x22)
    source.sign = rns.Identity().sign
    message = lxmf.LXMessage(
        destination,
        source,
        "x" * size,
        desired_method=lxmf.LXMessage.OPPORTUNISTIC,
    )
    message.pack()
    assert message.method == getattr(lxmf.LXMessage, method)
    assert message.content == b"x" * size


@pytest.mark.parametrize(
    ("prefix", "expected_prefix", "method"),
    [("", "", "OPPORTUNISTIC"), (None, "[MA] River: ", "DIRECT")],
)
async def test_composed_attribution_counts_toward_native_packet_budget(
    sample_event, prefix, expected_prefix, method
):
    from medre.core.rendering import RenderingContext
    from medre.core.rendering.attribution import RelayAttribution
    from msgspec.structs import replace

    from medre.adapters.lxmf.renderer import LxmfRenderer
    from medre.config.adapters.lxmf import LxmfConfig

    lxmf, rns = _load_sdks()
    config = LxmfConfig(
        adapter_id="lxmf-contract", relay_prefix=prefix, metadata_embedding=False
    )
    renderer = LxmfRenderer(configs={config.adapter_id: config})
    body = "x" * 280
    result = await renderer.render(
        replace(sample_event, payload={"text": body}),
        RenderingContext(
            target_adapter=config.adapter_id,
            target_platform="lxmf",
            delivery_strategy="direct",
            source_attribution=RelayAttribution(
                source_platform="matrix",
                source_sender_label="River",
            ),
        ),
    )
    destination = _destination_stub(rns, 0x11)
    destination.type = rns.Destination.SINGLE
    source = _destination_stub(rns, 0x22)
    source.sign = rns.Identity().sign
    message = lxmf.LXMessage(
        destination,
        source,
        result.payload["content"],
        desired_method=lxmf.LXMessage.OPPORTUNISTIC,
    )
    message.pack()
    assert message.method == getattr(lxmf.LXMessage, method)
    assert message.content == (expected_prefix + body).encode()


async def test_rendered_title_and_envelope_count_toward_opportunistic_fallback(
    sample_event,
) -> None:
    """MEDRE's metadata overhead changes delivery method without losing payload."""
    from medre.core.rendering import RenderingContext
    from msgspec.structs import replace

    from medre.adapters.lxmf.fields import FIELD_MEDRE_ENVELOPE, LXMF_NAMESPACE
    from medre.adapters.lxmf.renderer import LxmfRenderer
    from medre.config.adapters.lxmf import LxmfConfig

    lxmf, rns = _load_sdks()
    event = replace(sample_event, payload={"body": "x" * 200, "title": "reply title"})
    rendered = await LxmfRenderer(
        metadata_embedding=True,
        configs={
            "lxmf-contract": LxmfConfig(adapter_id="lxmf-contract", relay_prefix="")
        },
    ).render(
        event,
        RenderingContext(
            target_adapter="lxmf-contract",
            target_platform="lxmf",
            delivery_strategy="direct",
            max_text_chars=16384,
        ),
    )
    destination = _destination_stub(rns, 0x11)
    destination.type = rns.Destination.SINGLE
    source = _destination_stub(rns, 0x22)
    source.sign = rns.Identity().sign

    def pack(fields):
        message = lxmf.LXMessage(
            destination,
            source,
            rendered.payload["content"],
            title=rendered.payload["title"],
            fields=fields,
            desired_method=lxmf.LXMessage.OPPORTUNISTIC,
        )
        message.pack()
        return message

    plain = pack({})
    embedded = pack(rendered.payload["fields"])
    assert plain.method == lxmf.LXMessage.OPPORTUNISTIC
    assert embedded.method == lxmf.LXMessage.DIRECT
    assert embedded.content == plain.content == b"x" * 200
    assert embedded.title == plain.title == b"reply title"
    envelope = embedded.fields[FIELD_MEDRE_ENVELOPE][LXMF_NAMESPACE]
    assert envelope["event_id"] == event.event_id
    # Inspect the actual wire payload, not only the pre-pack fields dict.
    msgpack = import_module("RNS.vendor.umsgpack")
    header_length = (
        lxmf.LXMessage.DESTINATION_LENGTH * 2 + lxmf.LXMessage.SIGNATURE_LENGTH
    )
    payload = msgpack.unpackb(embedded.packed[header_length:])
    assert payload[1:] == [embedded.title, embedded.content, embedded.fields]


@pytest.mark.parametrize(
    ("candidate", "qualified"),
    [
        ({"transport": True}, False),
        ({"transport": True, "impl_name": "RNS", "version": None}, False),
        ({"transport": True, "impl_name": "other", "version": "9.0.0"}, False),
        ({"transport": True, "impl_name": "RNS", "version": "1.5.1"}, False),
        ({"transport": True, "impl_name": "RNS", "version": "1.5.6"}, False),
        ({"transport": True, "impl_name": "RNS", "version": "1.5.7"}, False),
        ({"transport": True, "impl_name": "RNS", "version": "1.6.0"}, False),
        ({"transport": True, "impl_name": "RNS", "version": "1.6.1"}, True),
    ],
)
def test_rns_discovery_requires_recognized_version_metadata(
    monkeypatch,
    candidate: dict,
    qualified: bool,
) -> None:
    """Document the default qualification boundary independently of live peers."""
    _, rns = _load_sdks()
    discovery_type = import_module("RNS.Discovery").InterfaceDiscovery
    discovery = object.__new__(discovery_type)
    monkeypatch.setattr(
        rns.Reticulum, "should_autoconnect_unverified_implementations", lambda: False
    )
    assert discovery.autoconnect_qualified(candidate) is qualified


@pytest.mark.parametrize("unverified", [False, True])
@pytest.mark.parametrize(
    "transport_metadata",
    [{}, {"transport": False}, {"transport": None}, {"transport": True}],
)
def test_rns_discovery_requires_advertised_transport_even_with_override(
    monkeypatch,
    transport_metadata: dict,
    unverified: bool,
) -> None:
    """The implementation override cannot bypass the transport-advertisement gate."""
    _, rns = _load_sdks()
    discovery_type = import_module("RNS.Discovery").InterfaceDiscovery
    discovery = object.__new__(discovery_type)
    monkeypatch.setattr(
        rns.Reticulum,
        "should_autoconnect_unverified_implementations",
        lambda: unverified,
    )
    candidate = {"impl_name": "RNS", "version": "1.6.1", **transport_metadata}
    assert discovery.autoconnect_qualified(candidate) is (
        transport_metadata.get("transport") is True
    )


@pytest.mark.parametrize("unverified", [False, True])
@pytest.mark.parametrize(
    "candidate",
    [
        {"transport": True},
        {"transport": True, "impl_name": "other", "version": "9.0.0"},
        {"transport": True, "impl_name": "RNS", "version": "1.5.1"},
    ],
)
def test_rns_discovery_override_bypasses_only_implementation_and_version(
    monkeypatch,
    candidate: dict,
    unverified: bool,
) -> None:
    """Explicit override admits unverified implementations only on transport nodes."""
    _, rns = _load_sdks()
    discovery_type = import_module("RNS.Discovery").InterfaceDiscovery
    discovery = object.__new__(discovery_type)
    monkeypatch.setattr(
        rns.Reticulum,
        "should_autoconnect_unverified_implementations",
        lambda: unverified,
    )
    assert discovery.autoconnect_qualified(candidate) is unverified


@pytest.fixture
def rnode_ble_interface():
    """Construct pinned RNode/BLE owners with device I/O at the boundary."""
    from unittest.mock import Mock

    module = import_module("RNS.Interfaces.RNodeInterface")
    interface = object.__new__(module.RNodeInterface)
    interface.name = "medre-rnode-contract"
    interface.port = "ble://contract"
    interface.use_ble = True
    interface.use_tcp = False
    interface.online = False
    interface.detached = False
    interface.reconnecting = False
    interface.serial = Mock()
    interface.serial.is_open = False
    interface.disable_external_framebuffer = Mock()
    interface.setRadioState = Mock()
    interface.leave = Mock()
    interface.open_port = Mock()

    # Use the actual BLE close/cleanup methods, without constructing a scanner
    # or requiring bleak/hardware. The idle job must be told to terminate.
    ble = object.__new__(module.BLEConnection)
    ble.connected = False
    ble.last_client = None
    ble.should_run = True
    interface.ble = ble
    return module, interface, ble


def test_rnode_ble_detach_releases_jobs_and_blocks_post_detach_reconnect(
    monkeypatch,
    rnode_ble_interface,
) -> None:
    """A reconnect started after detach must neither wait nor open the port."""
    module, interface, ble = rnode_ble_interface
    interface.detach()
    assert interface.detached is True
    assert interface.ble is None and ble.should_run is False
    assert interface.serial.close.called

    def unexpected_wait(_seconds):
        pytest.fail("a detached RNode attempted to wait for reconnect")

    monkeypatch.setattr(module.time, "sleep", unexpected_wait)
    interface.reconnect_port()
    interface.open_port.assert_not_called()
    assert interface.reconnecting is False


def test_rnode_reconnect_in_flight_can_attempt_open_after_ble_detach(
    monkeypatch,
    rnode_ble_interface,
) -> None:
    """Pin the SDK race separately from the post-detach reconnect guarantee.

    The loop checks detached before its retry wait, then calls open_port without
    checking again. Detachment during that wait can therefore leave one pending
    open attempt. This is an SDK limitation, not MEDRE-owned retry behavior.
    After an RNS upgrade, inspect failures here for a corrected retry loop. If
    the SDK rechecks detached after waiting, assert that open_port is not called
    and update the documented limitation.
    """
    module, interface, ble = rnode_ble_interface

    def detach_during_retry_wait(_seconds):
        assert interface.reconnecting is True
        interface.detach()
        assert interface.detached is True
        assert interface.ble is None and ble.should_run is False

    monkeypatch.setattr(module.time, "sleep", detach_during_retry_wait)
    interface.reconnect_port()
    interface.open_port.assert_called_once()
    assert interface.reconnecting is False


def test_teardown_removes_owned_handlers_from_real_transport_buckets(monkeypatch):
    """Remove both owned aspects while retaining another router in a shared bucket."""
    from types import SimpleNamespace
    from unittest.mock import Mock

    from medre.adapters.lxmf.session import LxmfSession
    from medre.config.adapters.lxmf import LxmfConfig

    _, rns = _load_sdks()
    handlers = import_module("LXMF.Handlers")
    monkeypatch.setattr(rns.Transport, "announce_handlers", {})
    monkeypatch.setattr(rns.Transport, "should_collect", False)
    owner = SimpleNamespace(exit_handler=Mock())
    other = object()
    owned = [
        handlers.LXMFDeliveryAnnounceHandler(owner),
        handlers.LXMFPropagationAnnounceHandler(owner),
    ]
    unrelated = handlers.LXMFDeliveryAnnounceHandler(other)
    for handler in [*owned, unrelated]:
        rns.Transport.register_announce_handler(handler)
    assert len(rns.Transport.announce_handlers) == 2
    session = LxmfSession(config=LxmfConfig(adapter_id="test"), adapter_id="test")
    session._router = owner
    session._rns_transport = rns.Transport

    session._teardown_sdk()

    owner.exit_handler.assert_called_once_with()
    assert [
        h for bucket in rns.Transport.announce_handlers.values() for h in bucket
    ] == [unrelated]


def test_message_stamp_cost_validation_matches_router() -> None:
    """Reject unsupported costs instead of silently advertising an unset cost."""
    from medre.config.adapters.lxmf import MAX_MESSAGE_STAMP_COST

    lxmf, rns = _load_sdks()
    destination = _destination_stub(rns, 0x11)
    router = object.__new__(lxmf.LXMRouter)
    router.delivery_destinations = {destination.hash: destination}
    assert MAX_MESSAGE_STAMP_COST == rns.Transport.STAMP_COST_CAP - 1
    assert router.set_inbound_stamp_cost(destination.hash, MAX_MESSAGE_STAMP_COST)
    assert destination.stamp_cost == MAX_MESSAGE_STAMP_COST
    assert not router.set_inbound_stamp_cost(
        destination.hash, MAX_MESSAGE_STAMP_COST + 1
    )
    assert router.set_inbound_stamp_cost(destination.hash, None)
    assert destination.stamp_cost is None


def test_idle_cleanup_keeps_pending_direct_link_until_active() -> None:
    """A link generating its request stamp must not be mistaken for idle."""
    from threading import Lock
    from unittest.mock import Mock

    lxmf, rns = _load_sdks()
    router = object.__new__(lxmf.LXMRouter)
    pending = Mock(status=rns.Link.PENDING, link_id=b"pending")
    active = Mock(status=rns.Link.ACTIVE, link_id=b"active")
    for link in (pending, active):
        link.no_data_for.return_value = router.LINK_MAX_INACTIVITY + 1
    router.direct_links = {b"pending": pending, b"active": active}
    router.validated_peer_links = {}
    router.active_propagation_links = []
    router.accepted_offer_links_lock = Lock()
    router.accepted_offer_links = {}
    router.outbound_propagation_link = None
    router.clean_links()
    pending.teardown.assert_not_called()
    active.teardown.assert_called_once_with()
    assert router.direct_links == {b"pending": pending}


def test_lxmf_field_constants_match_the_adapter_field_surface() -> None:
    """Pin the SDK constants behind the adapter's field-key claims.

    ``fields.py`` mirrors ``FIELD_FILE_ATTACHMENTS``/``FIELD_IMAGE``/
    ``FIELD_AUDIO`` as its attachment detection keys, ``codec.py`` keeps
    relations off ``FIELD_THREAD``, and the MEDRE envelope rides
    ``FIELD_CUSTOM_META``.  An SDK constant renumbering must fail this
    contract instead of silently re-scoping adapter detection.
    """
    lxmf, _ = _load_sdks()
    from medre.adapters.lxmf import fields as lxmf_fields

    assert lxmf.FIELD_FILE_ATTACHMENTS == 0x05
    assert lxmf.FIELD_IMAGE == 0x06
    assert lxmf.FIELD_AUDIO == 0x07
    assert lxmf.FIELD_THREAD == 0x08
    assert lxmf.FIELD_CUSTOM_META == 0xFD

    assert lxmf_fields.FIELD_MEDRE_ENVELOPE == lxmf.FIELD_CUSTOM_META
    assert lxmf_fields._ATTACHMENT_FIELD_KEYS == frozenset(
        {lxmf.FIELD_FILE_ATTACHMENTS, lxmf.FIELD_IMAGE, lxmf.FIELD_AUDIO}
    )
    # The thread field carries native threading, not attachments; the
    # adapter deliberately never reads or writes it — relations stay in
    # the 0xFD envelope.
    assert lxmf.FIELD_THREAD not in lxmf_fields._ATTACHMENT_FIELD_KEYS


def test_lxmf_native_relation_field_constants_match_the_pinned_sdk() -> None:
    """Pin the SDK's native relation and attachment-reference field surface.

    The adapter carries relations only in its MEDRE fields envelope
    (0xFD) and never reads or writes the SDK's native reply, thread,
    reaction, comment or continuation fields.  Pinning these constants
    freezes the wire vocabulary any future native relation work must map
    from.  Per the pinned LXMF field table, FIELD_THREAD and
    FIELD_REPLY_TO/REPLY_QUOTE carry bytes, while FIELD_REACTION,
    FIELD_COMMENT and FIELD_CONTINUATION carry dicts keyed by the
    corresponding integer index constants.
    """
    lxmf, _ = _load_sdks()
    from medre.adapters.lxmf import fields as lxmf_fields

    assert lxmf.FIELD_RNR_REFS == 0x0E
    assert lxmf.FIELD_REPLY_TO == 0x30
    assert lxmf.FIELD_REPLY_QUOTE == 0x31
    assert lxmf.FIELD_REACTION == 0x40
    assert lxmf.FIELD_COMMENT == 0x41
    assert lxmf.FIELD_CONTINUATION == 0x42

    assert lxmf.REACTION_TO == 0x00
    assert lxmf.REACTION_CONTENT == 0x01
    assert lxmf.COMMENT_FOR == 0x00
    assert lxmf.CONTINUATION_OF == 0x00

    native_relation_keys = {
        lxmf.FIELD_THREAD,
        lxmf.FIELD_REPLY_TO,
        lxmf.FIELD_REPLY_QUOTE,
        lxmf.FIELD_REACTION,
        lxmf.FIELD_COMMENT,
        lxmf.FIELD_CONTINUATION,
    }
    assert lxmf_fields._ATTACHMENT_FIELD_KEYS.isdisjoint(native_relation_keys)
    assert lxmf.FIELD_RNR_REFS not in lxmf_fields._ATTACHMENT_FIELD_KEYS


def test_lxmessage_pack_roundtrip_preserves_native_relation_fields() -> None:
    """Native LXMF relation fields survive a real packed LXMessage.

    Provenance: source-derived field keys and dict index constants from
    the pinned LXMF field table; synthetic scaffold values matching the
    documented payload types (32-byte hashes, UTF-8 quote and reaction
    content).  The SDK carries these fields opaquely, so exact bytes and
    integer-keyed nested maps must survive msgpack without coercion.
    """
    lxmf, rns = _load_sdks()
    destination = _destination_stub(rns, 0x11)
    destination.type = rns.Destination.SINGLE
    source = _destination_stub(rns, 0x22)
    source.sign = rns.Identity().sign

    parent_hash = bytes(range(32))
    fields = {
        lxmf.FIELD_THREAD: bytes(range(32, 64)),
        lxmf.FIELD_REPLY_TO: parent_hash,
        lxmf.FIELD_REPLY_QUOTE: b"quoted body",
        lxmf.FIELD_REACTION: {
            lxmf.REACTION_TO: parent_hash,
            lxmf.REACTION_CONTENT: "👍".encode(),
        },
        lxmf.FIELD_COMMENT: {lxmf.COMMENT_FOR: parent_hash},
        lxmf.FIELD_CONTINUATION: {lxmf.CONTINUATION_OF: parent_hash},
    }
    message = lxmf.LXMessage(
        destination,
        source,
        "native relation fields",
        fields=dict(fields),
        desired_method=lxmf.LXMessage.DIRECT,
    )
    message.pack()
    unpacked = lxmf.LXMessage.unpack_from_bytes(message.packed)

    assert unpacked.fields == fields
    reaction = unpacked.fields[lxmf.FIELD_REACTION]
    assert sorted(type(key).__name__ for key in reaction) == ["int", "int"]


def test_lxmessage_pack_roundtrip_preserves_integer_field_keys() -> None:
    """Integer field keys survive LXMessage packing and unpacking.

    The adapter keys attachment detection (0x05/0x06/0x07) and the MEDRE
    envelope (0xFD) on raw integers; the SDK's native thread field (0x08)
    is present in the test payload but not written by the adapter.  The
    msgpack roundtrip through a packed LXMessage must not coerce or drop
    those keys.
    """
    lxmf, rns = _load_sdks()
    destination = _destination_stub(rns, 0x11)
    destination.type = rns.Destination.SINGLE
    source = _destination_stub(rns, 0x22)
    source.sign = rns.Identity().sign

    fields = {
        lxmf.FIELD_FILE_ATTACHMENTS: [{"name": "medre.txt", "size": 4}],
        lxmf.FIELD_IMAGE: "image-bytes",
        lxmf.FIELD_AUDIO: "audio-bytes",
        lxmf.FIELD_THREAD: {"reply": "thread-id"},
        lxmf.FIELD_CUSTOM_META: {
            "medre": {"schema_version": 1, "event_id": "sdk-roundtrip"}
        },
        "string_key": "string-value",
    }
    message = lxmf.LXMessage(
        destination,
        source,
        "field-key-roundtrip",
        fields=dict(fields),
        desired_method=lxmf.LXMessage.OPPORTUNISTIC,
    )
    message.pack()

    unpacked = lxmf.LXMessage.unpack_from_bytes(message.packed)
    # Key types must survive exactly: five int keys (attachment keys, the
    # thread field, the envelope key) plus the contrastive str key.  A
    # msgpack side that coerces int keys to str (or drops them) fails here.
    key_types = sorted(type(key).__name__ for key in unpacked.fields)
    assert key_types == ["int"] * 5 + ["str"]
    assert dict(unpacked.fields) == fields
