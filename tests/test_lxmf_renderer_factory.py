"""The production renderer factory honors per-target ``metadata_embedding``.

``build_lxmf_renderer`` wires every enabled adapter's ``LxmfConfig``
into the target-aware renderer, so the MEDRE fields envelope follows
the *target* adapter's ``metadata_embedding`` switch: a disabled target
renders without the envelope, an enabled target embeds it, and targets
with mixed settings resolve independently — verified against the
rendered fields, not internal attributes.
"""

from __future__ import annotations

from collections.abc import Sequence

from medre_lxmf_tests.helpers.rendering_evidence import make_context, make_event

from medre.adapters.lxmf.fields import FIELD_MEDRE_ENVELOPE, LxmfFieldsHelper
from medre.adapters.lxmf.renderer import LxmfRenderer, build_lxmf_renderer
from medre.config.adapters.lxmf import LxmfConfig
from medre.config.adapters.lxmf_runtime import LxmfRuntimeConfig


def _runtime(config: LxmfConfig) -> LxmfRuntimeConfig:
    return LxmfRuntimeConfig(adapter_id=config.adapter_id, enabled=True, config=config)


def _factory(configs: Sequence[LxmfConfig]) -> LxmfRenderer | None:
    return build_lxmf_renderer(
        runtime_configs={c.adapter_id: _runtime(c) for c in configs},
        all_runtime_configs={},
        source_attribution={},
    )


async def test_disabled_embedding_target_renders_without_envelope() -> None:
    """An enabled adapter configured with metadata_embedding=False renders
    no MEDRE envelope through the production factory."""
    renderer = _factory([LxmfConfig(adapter_id="lxmf-out", metadata_embedding=False)])
    assert renderer is not None
    result = await renderer.render(
        make_event(), make_context(target_adapter="lxmf-out", target_platform="lxmf")
    )
    assert result.payload["fields"] == {}
    assert FIELD_MEDRE_ENVELOPE not in result.payload["fields"]
    assert result.payload["content"].endswith("evidence test message")


async def test_default_embedding_target_embeds_envelope() -> None:
    """A default (enabled) config embeds the envelope with the rendered
    event's identity."""
    renderer = _factory([LxmfConfig(adapter_id="lxmf-out")])
    assert renderer is not None
    result = await renderer.render(
        make_event(), make_context(target_adapter="lxmf-out", target_platform="lxmf")
    )
    envelope = LxmfFieldsHelper.extract_envelope(result.payload["fields"])
    assert envelope is not None
    assert envelope["event_id"] == "evt-evidence-001"
    assert envelope["source_adapter"] == "source-adapter"


async def test_explicit_enabled_embedding_target_embeds_envelope() -> None:
    """metadata_embedding=True on the target config embeds the envelope."""
    renderer = _factory([LxmfConfig(adapter_id="lxmf-out", metadata_embedding=True)])
    assert renderer is not None
    result = await renderer.render(
        make_event(), make_context(target_adapter="lxmf-out", target_platform="lxmf")
    )
    assert FIELD_MEDRE_ENVELOPE in result.payload["fields"]


async def test_mixed_embedding_configs_resolve_per_target() -> None:
    """Each target resolves its own config when adapters disagree."""
    renderer = _factory(
        [
            LxmfConfig(adapter_id="lxmf-off", metadata_embedding=False),
            LxmfConfig(adapter_id="lxmf-on"),
        ]
    )
    assert renderer is not None
    off_result = await renderer.render(
        make_event(), make_context(target_adapter="lxmf-off", target_platform="lxmf")
    )
    on_result = await renderer.render(
        make_event(event_id="evt-on"),
        make_context(target_adapter="lxmf-on", target_platform="lxmf"),
    )
    assert off_result.payload["fields"] == {}
    on_envelope = LxmfFieldsHelper.extract_envelope(on_result.payload["fields"])
    assert on_envelope is not None
    assert on_envelope["event_id"] == "evt-on"
