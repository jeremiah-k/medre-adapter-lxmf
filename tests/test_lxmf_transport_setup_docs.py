"""Prevent LXMF setup examples from regressing behind native worker ownership."""

from __future__ import annotations

import re
from pathlib import Path

from medre.config._yaml import parse_yaml_config

_DOC = Path(__file__).resolve().parent.parent / "docs" / "setup.md"


def _documented_commands() -> list[str]:
    """Return setup-guide shell commands with line continuations joined."""
    source = _DOC.read_text(encoding="utf-8")
    commands: list[str] = []
    for block in re.findall(r"```bash\n(.*?)\n```", source, flags=re.DOTALL):
        joined = block.replace("\\\n", " ")
        commands.extend(line.strip() for line in joined.splitlines() if line.strip())
    return commands


def _documented_yaml_adapters() -> list[tuple[str, dict]]:
    """Return each setup-guide YAML block beside its parsed adapters mapping."""
    source = _DOC.read_text(encoding="utf-8")
    documented: list[tuple[str, dict]] = []
    for block in re.findall(r"```yaml\n(.*?)\n```", source, flags=re.DOTALL):
        document = parse_yaml_config(block, str(_DOC))
        adapters = document.get("adapters", {})
        if isinstance(adapters, dict):
            documented.append((block, adapters))
    return documented


def _documented_lxmf_instances() -> list[dict]:
    """Return every ``adapters.lxmf.<id>`` mapping shown in the setup guide."""
    instances: list[dict] = []
    for _, adapters in _documented_yaml_adapters():
        group = adapters.get("lxmf", {})
        if not isinstance(group, dict):
            continue
        for settings in group.values():
            if isinstance(settings, dict):
                instances.append(settings)
    return instances


def test_real_lxmf_config_examples_include_required_private_storage() -> None:
    """Every documented real LXMF instance must pass the required store."""
    instances = _documented_lxmf_instances()
    assert instances, "Expected documented LXMF adapter YAML examples"
    real_examples = [
        settings
        for settings in instances
        if settings.get("connection_type") == "reticulum"
    ]
    assert real_examples, "Expected real-mode LXMF adapter examples"
    for settings in real_examples:
        storage = settings.get("storage_path")
        assert (
            isinstance(storage, str) and storage.strip()
        ), "Native LXMF needs an explicit storage_path"


def test_lxmf_operator_guide_preserves_identity_and_shared_service_boundary() -> None:
    """Operator instructions must not invent disposable identities or daemon conflict."""
    source = _DOC.read_text(encoding="utf-8")
    assert "{storage_path}/.medre-identity" in source
    assert "same identity on restart" in source
    assert "handoff journal" in source
    assert "share a running `rnsd`" in source
    assert "native worker" in source
    assert "not persisted across restarts" not in source
    assert "rnsd conflicts" not in source


def test_setup_guide_bridges_the_two_instance_draft() -> None:
    """Verify's bridge step must consume the file holding both instances."""
    commands = _documented_commands()
    bridges = [c for c in commands if c.startswith("medre config bridge")]
    assert bridges, "Expected a guided-configuration bridge step"
    for command in bridges:
        assert "--config connections-2.yaml" in command, (
            "config bridge must run on the two-instance draft, not the "
            f"single-instance file: {command}"
        )
    extends = [
        command
        for command in commands
        if command.startswith("medre config native")
        and "--config connections.yaml" in command
    ]
    assert extends, "Expected a second-instance form step extending the draft"
    assert any(
        "--output connections-2.yaml" in command for command in extends
    ), "The second-instance form step must write a new private file"


def test_setup_guide_pairing_example_pairs_lxmf_with_a_partner() -> None:
    """The hand-edited path must pair LXMF with another adapter transport."""
    pairings: list[dict] = []
    for _, adapters in _documented_yaml_adapters():
        lxmf = adapters.get("lxmf")
        partners = [key for key in adapters if key != "lxmf"]
        if isinstance(lxmf, dict) and lxmf and partners:
            pairings.append(adapters)
    assert pairings, "Expected an LXMF-plus-partner YAML pairing example"
    for adapters in pairings:
        for settings in adapters["lxmf"].values():
            if not isinstance(settings, dict):
                continue
            storage = settings.get("storage_path")
            assert (
                isinstance(storage, str) and storage.strip()
            ), "Native LXMF needs an explicit storage_path beside its partner"


def test_two_lxmf_instances_stay_a_labeled_offline_demonstration() -> None:
    """Blocks holding two LXMF instances must label themselves and split storage."""
    demonstrations: list[tuple[str, dict]] = []
    for block, adapters in _documented_yaml_adapters():
        group = adapters.get("lxmf", {})
        if isinstance(group, dict) and len(group) >= 2:
            demonstrations.append((block, group))
    assert demonstrations, "Expected the labeled two-LXMF offline demonstration block"
    for block, group in demonstrations:
        storages: list[str] = []
        for settings in group.values():
            if not isinstance(settings, dict):
                continue
            storage = settings.get("storage_path")
            assert (
                isinstance(storage, str) and storage.strip()
            ), "Every demonstrated LXMF instance needs an explicit storage_path"
            storages.append(storage)
        assert len(set(storages)) == len(
            storages
        ), "Two LXMF instances never share one private storage_path"
        assert (
            "offline demonstration topology" in block
        ), "The two-LXMF block must carry the offline-demonstration label"
