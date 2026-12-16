"""Cross-transport default relay-prefix attribution in the LXMF renderer.

Unset (``None``) ``relay_prefix`` composes
``[{origin_code}] {sender}/{origin_label}: `` via core's
``format_default_relay_prefix``, omitting ``/{origin_label}`` when no label
resolves, rendering ``{sender}: `` for same-transport or unknown origins,
disabling attribution on ``""``, and validating custom templates strictly
against LXMF's truncatable label set while leaving ``bridge_context``
unmodified.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from medre.core.events import CanonicalEvent, EventMetadata, NativeMetadata
from medre.core.rendering.renderer import RenderingContext
from msgspec.structs import replace as replace_event

from medre.adapters.lxmf.fields import LxmfFieldsHelper
from medre.adapters.lxmf.renderer import LxmfRenderer
from medre.config.adapters.lxmf import LxmfConfig

TARGET = "lxmf-node"


def _message(
    *,
    sender: str = "@sam:example.org",
    text: str = "Hello from Matrix",
    native: dict[str, object] | None = None,
) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="lxmf-default-prefix-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(UTC),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"body": text},
        metadata=metadata,
    )


def _project(**fields: Any):
    def _fn(*_args: Any, **_kwargs: Any) -> dict[str, str | None]:
        return {"source_sender_label": "Sam Lakes", **fields}

    return _fn


@pytest.fixture
def renderer(monkeypatch: pytest.MonkeyPatch) -> LxmfRenderer:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform="matrix"),
    )
    return LxmfRenderer(configs={TARGET: LxmfConfig(adapter_id=TARGET)})


async def _render(
    renderer: LxmfRenderer,
    event: CanonicalEvent | None = None,
    **ctx_overrides: Any,
):
    return await renderer.render(
        event or _message(),
        RenderingContext(
            target_adapter=TARGET,
            target_channel="ab" * 16,
            target_platform="lxmf",
            delivery_strategy="direct",
            **ctx_overrides,
        ),
    )


def test_default_config_selects_composed_attribution() -> None:
    config = LxmfConfig(adapter_id=TARGET).validate()
    assert config.relay_prefix is None
    assert config.origin_label == ""


def test_explicit_yaml_null_selects_composed_attribution() -> None:
    settings = yaml.safe_load("relay_prefix: null")
    assert LxmfConfig(adapter_id=TARGET, **settings).validate().relay_prefix is None


async def test_matrix_source_renders_origin_code_with_label(
    renderer: LxmfRenderer,
) -> None:
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["content"] == "[MA] Sam Lakes/MatrixRoom: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Sam Lakes/MatrixRoom: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}/{origin_label}: "


async def test_matrix_source_without_label_omits_label_segment(
    renderer: LxmfRenderer,
) -> None:
    result = await _render(renderer)
    assert result.payload["content"] == "[MA] Sam Lakes: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Sam Lakes: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}: "


async def test_explicit_empty_route_origin_label_omits_label_segment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform="matrix"),
    )
    renderer = LxmfRenderer(
        configs={TARGET: LxmfConfig(adapter_id=TARGET)},
        source_attribution={"source": SimpleNamespace(origin_label="ConfiguredRoom")},
    )
    result = await _render(renderer, source_origin_label="")
    assert result.payload["content"] == "[MA] Sam Lakes: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}: "


async def test_unconfigured_renderer_also_composes_default_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform="matrix"),
    )
    result = await _render(LxmfRenderer(), source_origin_label="MatrixRoom")
    assert result.payload["content"] == "[MA] Sam Lakes/MatrixRoom: Hello from Matrix"


@pytest.mark.parametrize(
    ("platform", "code"),
    [
        ("matrix", "MA"),
        ("bitchat", "BC"),
        ("telegram", "TG"),
        ("discord", "DS"),
        ("meshcore", "MC"),
        ("meshtastic", "MT"),
        ("xmpp", "XM"),
        ("simplexchat", "SC"),
        ("chatmail", "CM"),
    ],
)
async def test_foreign_origin_codes_render_tagged(
    renderer: LxmfRenderer,
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
    code: str,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform=platform, source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="BridgeRoom")
    assert result.payload["content"] == f"[{code}] River/BridgeRoom: Hello from Matrix"
    assert (
        result.metadata["relay_prefix_template"]
        == f"[{code}] {{sender}}/{{origin_label}}: "
    )


async def test_same_transport_source_renders_untagged(
    renderer: LxmfRenderer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform="lxmf", source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="EastRidge")
    assert result.payload["content"] == "River: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender}: "


@pytest.mark.parametrize("platform", [None, "unknown-mesh"])
async def test_unknown_origin_renders_untagged_sender(
    renderer: LxmfRenderer,
    monkeypatch: pytest.MonkeyPatch,
    platform: str | None,
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(source_platform=platform, source_sender_label="River"),
    )
    result = await _render(renderer, source_origin_label="EastRidge")
    assert result.payload["content"] == "River: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "{sender}: "


async def test_sender_fallback_preserves_unmodified_bridge_context(
    renderer: LxmfRenderer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.project_source_fields",
        _project(
            source_platform="simplexchat",
            source_sender_label="   ",
            source_sender_short_label="Riv",
        ),
    )
    result = await _render(renderer, source_origin_label="SimpleX Group")
    assert result.payload["content"] == "[SC] Riv/SimpleX Group: Hello from Matrix"
    envelope = LxmfFieldsHelper.extract_envelope(result.payload["fields"])
    assert envelope is not None
    assert envelope["bridge_context"]["source"]["sender_name"] == "   "


async def test_empty_prefix_disables_attribution(
    renderer: LxmfRenderer,
) -> None:
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], relay_prefix="")
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["content"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_custom_template_preserves_lxmf_truncation_and_origin_code(
    renderer: LxmfRenderer,
) -> None:
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET],
        relay_prefix="[{origin_code}] {sender5}/{origin_label4}: ",
    )
    result = await _render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["content"] == "[MA] Sam L/Matr: Hello from Matrix"


@pytest.mark.parametrize("template", ["{unsupported}: ", "{sender!r}", "{sender:10}"])
async def test_custom_template_rejects_unknown_placeholders(
    renderer: LxmfRenderer, template: str
) -> None:
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix=template
    )
    with pytest.raises(ValueError, match="Invalid relay_prefix"):
        await _render(renderer)


async def test_default_prefix_counts_against_char_and_byte_budgets(
    renderer: LxmfRenderer,
) -> None:
    char_result = await _render(
        renderer, source_origin_label="MatrixRoom", max_text_chars=30
    )
    char_text = str(char_result.payload["content"])
    assert char_text.startswith("[MA] Sam Lakes/MatrixRoom: ")
    assert len(char_text) <= 30
    assert char_result.truncated is True

    byte_result = await _render(
        renderer, source_origin_label="MatrixRoom", max_text_bytes=32
    )
    byte_text = str(byte_result.payload["content"])
    assert byte_text.startswith("[MA] Sam Lakes/MatrixRoom: ")
    assert len(byte_text.encode("utf-8")) <= 32
    assert byte_result.truncated is True


async def test_title_only_message_does_not_gain_attribution_content(
    renderer: LxmfRenderer,
) -> None:
    event = _message(text="")
    event = replace_event(event, payload={"text": "", "title": "Subject"})
    result = await _render(renderer, event)
    assert result.payload["title"] == "Subject"
    assert result.payload["content"] == ""
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_composed_attribution_without_metadata_embedding(renderer: LxmfRenderer):
    disabled = {
        target: replace(config, metadata_embedding=False)
        for target, config in renderer._configs.items()
    }
    renderer = LxmfRenderer(configs=disabled)
    result = await _render(renderer)
    assert result.payload["content"] == "[MA] Sam Lakes: Hello from Matrix"
    assert result.payload["fields"] == {}


@pytest.mark.parametrize(
    "limits",
    [
        {"max_text_chars": len("[MA] Sam Lakes: ")},
        {"max_text_bytes": len("[MA] Sam Lakes: ") - 1},
        {"max_text_bytes": len("[MA] Sam Lakes: ") + 1},
    ],
)
async def test_budget_that_erases_multibyte_body_refuses_delivery(
    renderer: LxmfRenderer, limits: dict[str, int]
) -> None:
    with pytest.raises(ValueError, match="no room for the message body"):
        await _render(renderer, _message(text="é!"), **limits)


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.lxmf.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
            source_sender_short_label="   ",
        ),
    )
    result = await _render(renderer)
    assert result.payload["content"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


@pytest.mark.parametrize("value", ["false", 1, None])
async def test_invalid_embedding_switch_refuses_rendering(renderer, value):
    renderer = LxmfRenderer(configs={TARGET: SimpleNamespace(metadata_embedding=value)})
    with pytest.raises(ValueError, match="metadata_embedding must be a boolean"):
        await _render(renderer)
