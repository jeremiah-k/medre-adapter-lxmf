"""Real LXMF endpoint restore and chat exchange on a running shared Reticulum."""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import tempfile
import time
import uuid
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from medre_lxmf_tests.helpers import native_recovery
from medre_lxmf_tests.helpers.native_chat_events import command as _command
from medre_lxmf_tests.helpers.native_chat_events import event as _event
from medre_lxmf_tests.helpers.native_chat_events import inbound as _inbound
from medre_lxmf_tests.helpers.native_chat_events import (
    outbound_received as _outbound_received,
)
from medre_lxmf_tests.helpers.native_chat_events import submit as _submit

# This campaign starts an independent Reticulum service and a live native peer.
# Run it in the required local integration job, separately from SDK API
# contracts. Both tags remain available for explicit native qualification.
pytestmark = [pytest.mark.lxmf_sdk, pytest.mark.local_integration]


@asynccontextmanager
async def _native(role, config, storage):
    """Reap the native service or peer and retain no subprocess transports."""
    from medre.adapters.lxmf.process_group import OwnedProcessGroup

    helper = Path(__file__).parent / "medre_lxmf_tests/helpers/native_chat_peer.py"
    group = OwnedProcessGroup()
    try:
        await group.start()
        with tempfile.TemporaryFile() as errors:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                str(helper),
                role,
                str(config),
                str(storage),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=errors,
                process_group=group.pid,
            )
            try:
                await group.detach()
                ready = await _event(process, "ready")
                yield process, ready
            finally:
                try:
                    if process.returncode is None:
                        await _command(process, command="stop")
                    await asyncio.wait_for(process.communicate(), 15)
                except (TimeoutError, BrokenPipeError, ConnectionResetError) as exc:
                    group.kill()
                    await asyncio.wait_for(process.communicate(), 5)
                    raise AssertionError(
                        "native peer required forced process-group cleanup"
                    ) from exc
                finally:
                    # The leader may have exited while native stamp children
                    # still own its process group. Keep the reservation through
                    # the last group signal, even after a successful exchange.
                    group.kill()
                errors.seek(0)
                assert process.returncode == 0, errors.read().decode(errors="replace")
    finally:
        await group.close()


async def _prepare_peer_stamp(peer):
    """Observe SDK cache persistence, without submitting a message or resending."""
    started = time.monotonic()
    await _command(peer, command="announce")
    await _event(peer, "announce_requested")
    async with asyncio.timeout(native_recovery.COLD_ANNOUNCE_SECONDS):
        while True:
            token = uuid.uuid4().hex
            await _command(peer, command="stamp_status", token=token)
            status = await _event(peer, "stamp_status", token=token)
            if status["persisted"] is True:
                break
            await asyncio.sleep(0.5)
    print(
        f"LXMF peer cold stamp persisted in {time.monotonic() - started:.3f}s",
        flush=True,
    )


@pytest.mark.timeout(720)
@pytest.mark.parametrize("first_direction", ["inbound", "outbound"])
async def test_shared_reticulum_chat_and_endpoint_restore(
    tmp_path, monkeypatch, first_direction
):
    """Restore the same LXMF contact while another chat peer and service stay live."""
    if sys.platform != "linux":
        pytest.skip("shared-service campaign is qualified on Linux")
    pytest.importorskip("RNS")
    pytest.importorskip("LXMF")

    from medre.maintenance import stopped_declare as maintenance
    from medre.maintenance.stopped_snapshot import (
        restore_stopped_snapshot,
        verify_stopped_snapshot,
    )

    from medre.adapters.lxmf.plugin import adapter_spec
    from medre.adapters.lxmf.worker_session import WorkerSession
    from medre.adapters.lxmf.worker_state import SubmissionRecord, WorkerProfile
    from medre.config.adapters.lxmf import LxmfConfig

    network = tmp_path / "independent-reticulum"
    network.mkdir()
    (network / "config").write_text(
        "[reticulum]\nshare_instance = Yes\nenable_transport = No\n"
        f"instance_name = medre-capture-{uuid.uuid4().hex}\n"
        "[logging]\nloglevel = 0\n[interfaces]\n"
    )
    root = tmp_path / "medre-state"
    config = LxmfConfig(
        "chat-bridge",
        connection_type="reticulum",
        storage_path=str(root / "endpoint"),
        reticulum_config_dir=str(network),
        display_name="before-restore-" + uuid.uuid4().hex,
        stamp_cost=0,
        message_delay_seconds=0,
        announce_interval_seconds=0.2,
    )
    async with _native("service", network, tmp_path / "service") as (
        service,
        service_ready,
    ):
        assert service_ready["shared"]
        async with _native("peer", network, tmp_path / "chat-app") as (
            peer,
            peer_ready,
        ):
            assert peer_ready["attached"]
            inbound = asyncio.Queue()
            session = WorkerSession(config)
            try:
                await session.start(inbound.put_nowait)
                address = session._delivery_destination_hash.hex()
                # Measure a cold announce separately. Only the exact peer
                # observation, not local ready or announce return, closes it.
                cold_started = time.monotonic()
                await _event(
                    peer,
                    "announce",
                    timeout=native_recovery.COLD_ANNOUNCE_SECONDS,
                    address=address,
                    display_name=config.display_name,
                )
                print(
                    f"MEDRE cold announce observed in {time.monotonic() - cold_started:.3f}s",
                    flush=True,
                )
                await session.refresh()
                assert session.diagnostics().destination_stamp_state == "available"
                stamp_path = network / "storage" / "stamps" / f"{address}.dstamp"
                assert stamp_path.is_file(), "RNS did not persist the endpoint stamp"
                stamp_bytes = stamp_path.read_bytes()
                await _prepare_peer_stamp(peer)
                first_inbound = f"Hello from an LXMF chat {uuid.uuid4().hex} ☃"
                await _submit(
                    peer,
                    destination=address,
                    content=first_inbound,
                )
                assert (
                    await _inbound(
                        inbound, peer, session, expected_content=first_inbound
                    )
                )["content"] == first_inbound
                await session.send_text(
                    peer_ready["address"], "[Alice/mesh] Reply through MEDRE ☃"
                )
                assert (await _outbound_received(peer, session))[
                    "content"
                ] == "[Alice/mesh] Reply through MEDRE ☃"
                await _command(peer, command="status", token="before-stop")
                native_state = await _event(peer, "status", token="before-stop")
                assert native_state["attached"]
                assert native_state["delivery_attempts"] >= 1
                assert type(native_state["max_delivery_attempts"]) is int
                assert (
                    native_state["max_delivery_attempts"]
                    >= native_state["delivery_attempts"]
                )
            finally:
                await session.stop()

            profile = WorkerProfile(config)
            try:
                profile.begin("accepted-sentinel", b"accepted")
                profile.finish(
                    "accepted-sentinel",
                    SubmissionRecord("accepted", "native-id", "outbound", None),
                )
                profile.begin("uncertain-sentinel", b"uncertain")
            finally:
                profile.close()
            core = root / "core.sqlite"
            with closing(sqlite3.connect(core)) as database, database:
                database.execute("CREATE TABLE retained(value TEXT)")
            monkeypatch.setattr(
                maintenance,
                "_prepare_instances",
                lambda *_: iter(
                    [("lxmf", config.adapter_id, "real", adapter_spec(), config)]
                ),
            )
            snapshot = tmp_path / "snapshot"
            plan = maintenance.capture_configured_stopped_state(
                SimpleNamespace(storage=SimpleNamespace(path=str(core))),
                SimpleNamespace(),
                common_root=root,
                snapshot=snapshot,
                runtime_stopped=True,
            )
            assert service.returncode is None and peer.returncode is None
            assert all(
                item.path.startswith("endpoint/") or item.path == "core.sqlite"
                for item in plan.entries
            )
            assert any(item.path.endswith(".ratchets") for item in plan.entries)
            assert any(
                item.path.endswith("lxmf/state.db") and item.format == "sqlite"
                for item in plan.entries
            )
            verify_stopped_snapshot(snapshot)
            restored = tmp_path / "restored"
            restore_stopped_snapshot(snapshot, restored, runtime_stopped=True)
            assert (root / "endpoint/.medre-identity").read_bytes() == (
                restored / "endpoint/.medre-identity"
            ).read_bytes()
            # Change only the advertised name to identify this worker lifetime;
            # the restored private identity and LXMF address remain the same.
            resumed_config = replace(
                config,
                storage_path=str(restored / "endpoint"),
                display_name="after-restore-" + uuid.uuid4().hex,
            )
            held = WorkerProfile(resumed_config)
            try:
                assert held.begin("accepted-sentinel", b"accepted").status == "accepted"
                assert (
                    held.begin("uncertain-sentinel", b"uncertain").status == "unknown"
                )
            finally:
                held.close()
            resumed = WorkerSession(resumed_config)
            resumed_inbound = asyncio.Queue()
            try:
                await resumed.start(resumed_inbound.put_nowait)
                assert resumed._delivery_destination_hash.hex() == address
                # Ready must already have a valid cached stamp for this warm
                # restore. Do not grant the cold budget to a broken restore.
                assert resumed.diagnostics().destination_stamp_state == "available"
                warm_started = time.monotonic()
                await _event(
                    peer,
                    "announce",
                    timeout=native_recovery.HEALTHY_DEADLINE_SECONDS,
                    address=address,
                    display_name=resumed_config.display_name,
                )
                assert stamp_path.read_bytes() == stamp_bytes
                print(
                    f"MEDRE warm restore announce observed in {time.monotonic() - warm_started:.3f}s",
                    flush=True,
                )
                await _command(peer, command="announce")
                await _event(peer, "announce_requested")

                async def outbound_roundtrip():
                    await resumed.send_text(
                        peer_ready["address"], "A fresh reply after restore"
                    )
                    assert (await _outbound_received(peer, resumed))[
                        "content"
                    ] == "A fresh reply after restore"

                if first_direction == "outbound":
                    await outbound_roundtrip()
                # The restored worker may inherit a peer-side closed link. The
                # SDK then spends one retry wait clearing it and one link
                # establishment timeout on the first replacement handshake.
                # Grant only the explicitly derived native recovery window;
                # terminal native states still fail at the healthy deadline.
                restored_inbound = (
                    f"The same contact after restore {uuid.uuid4().hex} ☃"
                )
                await _submit(peer, destination=address, content=restored_inbound)
                assert (
                    await _inbound(
                        resumed_inbound,
                        peer,
                        resumed,
                        timeout=native_recovery.HEALTHY_DEADLINE_SECONDS,
                        recovery_seconds=native_recovery.recovery_extension_seconds(),
                        expected_content=restored_inbound,
                    )
                )["content"] == restored_inbound
                if first_direction == "inbound":
                    await outbound_roundtrip()
            finally:
                await resumed.stop()
