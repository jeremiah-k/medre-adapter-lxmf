"""LXMF renderer for target-specific event rendering.

The :class:`LxmfRenderer` converts canonical events into
LXMF-ready content payloads (dicts with ``content``, ``title``,
``fields``, and ``destination_hash``).

This renderer is owned by the LXMF adapter package and is registered
with the rendering pipeline.

Selection is via the rendering pipeline's platform registry: when the
pipeline populates the adapter's platform as ``"lxmf"``, the renderer
matches on that platform string directly.

**Target-aware rendering**

The renderer is initialised with an optional mapping of adapter IDs to
:class:`~medre.config.adapters.lxmf.LxmfConfig` instances.  At render
time the config for *ctx.target_adapter* is resolved from this mapping
— the ``relay_prefix`` from the target adapter's config is used
as the prefix template, and the target config's ``metadata_embedding``
decides whether the MEDRE envelope is embedded.  This allows
multi-LXMF setups where each adapter has a different relay prefix or
embedding switch.

Radio displays are constrained, so the label variables ``sender``,
``sender_short``, and ``origin_label`` additionally accept the shared
``{nameN}`` truncation suffix — ``{sender3}`` renders the first three
Unicode code points of the sender label (N >= 1).  A numeric-suffixed
undeclared name is rejected during configuration validation and rendering.

**Strict RenderingContext protocol**

Both ``can_render`` and ``render`` accept a frozen
:class:`~medre.core.rendering.renderer.RenderingContext` carrying all
dispatch metadata — delivery strategy, target identity, capability
constraints, and text budgets.  One strict renderer signature.

**fallback_text strategy**

When ``delivery_strategy == "fallback_text"``, relation semantics are
degraded into inline text within the LXMF content field while
preserving LXMF payload ownership (content, title, fields,
destination_hash).  The MEDRE fields envelope omits structured
relations (``relations=()``) — the only relation representation is
the inline text in the content field.  The result carries
``fallback_applied="strategy_fallback_text"``.
"""

from __future__ import annotations

from typing import Any, Mapping

from medre.adapters.metadata import project_source_fields
from medre.core.events import CanonicalEvent
from medre.core.events.text import select_message_body
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    RelayAttribution,
    format_checked_relay_prefix,
    format_default_relay_prefix,
    resolve_relay_attribution,
)
from medre.core.rendering.bridge_context import build_bridge_context
from medre.core.rendering.relations import compose_relation_text
from medre.core.rendering.renderer import RenderingContext, RenderingResult
from medre.core.rendering.text_helpers import truncate_text as _truncate_text
from medre.core.rendering.text_helpers import truncate_text_bytes

from medre.adapters.lxmf.fields import LxmfFieldsHelper

# Label variables that accept the ``{nameN}`` first-N-code-points
# truncation suffix in relay-prefix templates.  Radio displays are the
# constrained-display affordance that motivates truncation on this
# transport; identifier-like variables (``sender_id`` — the fixed-width
# LXMF source hash — ``platform``, ``channel``, ``route_id``) are
# deliberately excluded.


class LxmfRenderer:
    """Renderer for LXMF transport targets.

    Produces content dicts with ``content``, ``title``, ``fields``, and
    ``destination_hash``.

    **Target-aware rendering.** The renderer is initialised with an
    optional mapping of adapter IDs to LXMF config instances.  At render
    time the config for *ctx.target_adapter* is resolved from this
    mapping.  The ``relay_prefix`` from the resolved config is used
    as the prefix template.  This allows multi-LXMF setups where each
    adapter has a different relay prefix.

    The label variables ``sender``, ``sender_short``, and
    ``origin_label`` accept the shared ``{nameN}`` truncation suffix in
    custom templates: ``{sender3}`` renders the first three Unicode
    code points of the sender label (N >= 1).  A numeric suffix on an
    undeclared name is rejected during configuration validation and rendering.

    The renderer embeds a MEDRE metadata envelope (event ID, relations,
    and metadata keys) in the ``fields`` dict when the target adapter's
    config enables ``metadata_embedding``.  The constructor flag is the
    fallback for targets without a config and defaults to enabled.

    Selection is via the pipeline's platform registry.

    Parameters
    ----------
    configs:
        Optional mapping of adapter IDs to config objects.  When
        provided, the prefix template is resolved from the target
        adapter's ``relay_prefix`` at render time.
    source_attribution:
        Optional mapping of adapter IDs to source attribution config
        objects.  Used to resolve ``origin_label`` for the source
        adapter when formatting relay prefixes.
    metadata_embedding:
        Fallback for whether to embed MEDRE metadata envelopes in LXMF
        fields, applied when the target adapter has no config in
        ``configs``; a resolved target config's ``metadata_embedding``
        takes precedence.
    """

    name: str = "lxmf"
    """Platform name this renderer handles."""

    _PLATFORM: str = "lxmf"
    """Internal platform identifier for matching via ``target_platform``."""

    def __init__(
        self,
        metadata_embedding: bool = True,
        *,
        configs: Mapping[str, Any] | None = None,
        source_attribution: dict[str, Any] | None = None,
    ) -> None:
        self._configs: dict[str, Any] = dict(configs or {})
        self._source_attribution: dict[str, Any] = dict(source_attribution or {})
        self._metadata_embedding = metadata_embedding

    # ------------------------------------------------------------------
    # Capability check
    # ------------------------------------------------------------------

    def can_render(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext,
    ) -> bool:
        """Return ``True`` when the context's target platform is ``"lxmf"``.

        Parameters
        ----------
        event:
            The canonical event to check (not used for discrimination).
        ctx:
            Frozen rendering context with target identity, delivery
            strategy, and capability metadata.

        Returns
        -------
        bool
            Whether this renderer handles events for the given context.
        """
        return ctx.target_platform == self._PLATFORM

    # ------------------------------------------------------------------
    # Rendering
    # ------------------------------------------------------------------

    async def render(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext,
    ) -> RenderingResult:
        """Render a canonical event into an LXMF content payload.

        Under ``ctx.delivery_strategy == "fallback_text"``, relation
        semantics are degraded into inline text while the payload retains
        LXMF-native structure (content, title, fields, destination_hash).

        Parameters
        ----------
        event:
            The canonical event to render.
        ctx:
            Frozen rendering context with target identity, delivery
            strategy, capability metadata, and text budgets.

        Returns
        -------
        RenderingResult
            The rendered LXMF content dict wrapped in a result.
        """
        text = select_message_body(event.payload)
        title = str(event.payload.get("title", ""))

        # Determine fallback behaviour early — controls envelope relations
        is_fallback = ctx.delivery_strategy == "fallback_text"

        if is_fallback:
            text = compose_relation_text(event, text)

        # Build fields dict with optional MEDRE envelope.
        # Under fallback_text, relations are degraded to inline text only;
        # the envelope carries an empty relations list to avoid duplicating
        # relation data as both structured fields and inline text.
        fields: dict[int, Any] = {}
        prefix_template = self._resolve_prefix_template(ctx)
        embed_metadata = self._resolve_metadata_embedding(ctx)
        attr = (
            self._extract_attribution_with_source(event, ctx)
            if embed_metadata or (text and prefix_template != "")
            else None
        )

        if embed_metadata:
            meta_keys: dict[str, Any] = {}
            if event.metadata.native is not None:
                meta_keys = dict(event.metadata.native.data)
            fields = LxmfFieldsHelper.embed_envelope(
                fields=fields,
                event_id=event.event_id,
                relations=() if is_fallback else event.relations,
                metadata=meta_keys,
                source_adapter=event.source_adapter,
                source_transport_id=event.source_transport_id,
                source_channel_id=event.source_channel_id,
                lineage=event.lineage,
                bridge_context=build_bridge_context(
                    event, attr, include_relations=not is_fallback
                ),
            )

        # Optional human-readable relay prefix.  Resolved from target
        # adapter config (target-aware). Extracted from event
        # attribution and formatted via the shared prefix formatter.
        # The prefix is for human readability only — the MEDRE metadata
        # envelope in fields carries provenance claims, not identity authority.
        prefix_meta: dict[str, object] = {}
        rendered_prefix = ""
        has_body = bool(text)
        if has_body and prefix_template != "" and attr is not None:
            if prefix_template is None:
                prefix_result = format_default_relay_prefix(
                    attr, target_platform=self._PLATFORM
                )
            else:
                prefix_result = format_checked_relay_prefix(
                    prefix_template, attr, truncatable=TRUNCATABLE_RELAY_LABELS
                )
            if prefix_result.formatting_error:
                raise ValueError(
                    f"Invalid relay_prefix: {prefix_result.formatting_error}"
                )
            rendered_prefix = prefix_result.rendered_prefix
            text = rendered_prefix + text
            if prefix_result.template_used:
                prefix_meta = {
                    "relay_prefix_template": prefix_result.template_used,
                    "relay_prefix_rendered": rendered_prefix,
                    "relay_prefix_variables_used": prefix_result.variables_used,
                    "relay_prefix_missing_variables": prefix_result.missing_variables,
                    "relay_prefix_unknown_variables": prefix_result.unknown_variables,
                    "relay_prefix_formatting_error": prefix_result.formatting_error,
                }

        # Enforce character budget declared in adapter capabilities
        # (max_text_chars=16384 by default).  Record original length
        # in metadata for evidence without duplicating the payload.
        original_length = len(text)
        truncated = False
        if ctx.max_text_chars is not None:
            text, truncated = _truncate_text(text, max_text_chars=ctx.max_text_chars)
        text, byte_truncated, _, _ = truncate_text_bytes(text, ctx.max_text_bytes)
        truncated = truncated or byte_truncated
        if has_body and len(text) <= len(rendered_prefix):
            raise ValueError("LXMF text budget leaves no room for the message body")

        # Destination addressing — one authority with a documented
        # precedence (routing-delivery §2.4, transport-profiles/lxmf):
        # 1. A structured ``RouteTarget.destination`` with a hash is the
        #    normative identity/hash addressing form.
        # 2. Otherwise ``target_channel`` is the transport-defined address
        #    selector; for LXMF routes it carries the recipient LXMF
        #    destination hash.
        # ``None``/empty keeps the historical empty value:
        # :meth:`LxmfAdapter.deliver` treats an unusable destination as a
        # permanent delivery failure rather than guessing a recipient.
        destination = ctx.target_destination
        if destination is not None and destination.destination_hash:
            destination_hash = destination.destination_hash
        elif ctx.target_channel:
            destination_hash = str(ctx.target_channel)
        else:
            destination_hash = ""

        content: dict[str, object] = {
            "content": text,
            "title": title,
            "fields": fields,
            "destination_hash": destination_hash,
        }

        metadata: dict[str, object] = {
            "renderer": self.name,
            "original_length": original_length,
        }
        metadata.update(prefix_meta)

        return RenderingResult(
            event_id=event.event_id,
            target_adapter=ctx.target_adapter,
            target_channel=ctx.target_channel,
            payload=content,
            metadata=metadata,
            truncated=truncated,
            fallback_applied="strategy_fallback_text" if is_fallback else None,
        )

    # ------------------------------------------------------------------
    # Prefix resolution helpers
    # ------------------------------------------------------------------

    def _resolve_prefix_template(self, ctx: RenderingContext) -> str | None:
        """Resolve the relay prefix template for the target adapter.

        Looks up the target adapter in the configs mapping and returns
        its ``relay_prefix``. Missing target configuration resolves to
        ``None`` (the composed default).

        Parameters
        ----------
        ctx:
            Frozen rendering context with target adapter identity.

        Returns
        -------
        str | None
            ``None`` for the composed default, ``""`` to disable attribution,
            or a custom template string.
        """
        if self._configs:
            adapter_config = self._configs.get(ctx.target_adapter)
            if adapter_config is not None:
                return getattr(adapter_config, "relay_prefix", None)
        return None

    def _resolve_metadata_embedding(self, ctx: RenderingContext) -> bool:
        """Resolve the MEDRE envelope switch for the target adapter.

        Mirrors :meth:`_resolve_prefix_template`: a config found for
        *ctx.target_adapter* decides via its ``metadata_embedding``;
        the constructor flag applies when no config resolves for the
        target.

        Parameters
        ----------
        ctx:
            Frozen rendering context with target adapter identity.

        Returns
        -------
        bool
            Whether the MEDRE metadata envelope is embedded.
        """
        if self._configs:
            adapter_config = self._configs.get(ctx.target_adapter)
            if adapter_config is not None:
                return bool(
                    getattr(
                        adapter_config,
                        "metadata_embedding",
                        self._metadata_embedding,
                    )
                )
        return self._metadata_embedding

    def _extract_attribution_with_source(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext | None = None,
    ) -> RelayAttribution:
        """Extract relay attribution using adapter projection dispatch.

        Projects source identity via the adapter attribution dispatch,
        then builds the generic attribution with origin_label precedence:
        ``ctx.source_origin_label`` (route/context) > attribution snapshot >
        source_attribution registry > ``None``.

        Parameters
        ----------
        event:
            The canonical event to extract attribution from.
        ctx:
            Optional rendering context carrying the route-level
            ``source_origin_label``.

        Returns
        -------
        RelayAttribution
            Attribution snapshot with origin_label populated from the
            highest-precedence source.
        """
        source_info = self._source_attribution.get(event.source_adapter)
        native_data: dict[str, object] = {}
        if event.metadata and event.metadata.native:
            native_data = dict(event.metadata.native.data)

        platform_hint = getattr(source_info, "platform", None) if source_info else None
        projected = project_source_fields(
            native_data,
            source_adapter=event.source_adapter,
            source_transport_id=event.source_transport_id,
            platform_hint=platform_hint,
        )

        attr = resolve_relay_attribution(
            event,
            source_origin_label=ctx.source_origin_label if ctx else None,
            configured_origin_label=getattr(source_info, "origin_label", None),
            source_attribution=ctx.source_attribution if ctx else None,
            projected_fields=projected,
        )

        return attr

    # ------------------------------------------------------------------
    # Fallback helpers
    # ------------------------------------------------------------------


def build_lxmf_renderer(
    *,
    runtime_configs: Mapping[str, Any],
    all_runtime_configs: Mapping[str, Mapping[str, Any]],
    source_attribution: Mapping[str, Any],
) -> LxmfRenderer | None:
    """Build the registered LXMF renderer for runtime assembly.

    Each enabled adapter's ``LxmfConfig`` is passed through unchanged,
    so target-aware settings — ``relay_prefix`` and
    ``metadata_embedding`` — resolve from the target adapter's config
    at render time.
    """
    del all_runtime_configs
    from medre.config.adapters.lxmf import LxmfConfig

    configs: dict[str, LxmfConfig] = {}
    for rtc in runtime_configs.values():
        if not getattr(rtc, "enabled", False):
            continue
        adapter_id = rtc.adapter_id
        config = rtc.config or LxmfConfig(adapter_id=adapter_id, connection_type="fake")
        configs[adapter_id] = config
    if not configs:
        return None
    return LxmfRenderer(
        configs=configs,
        source_attribution=dict(source_attribution),
    )
