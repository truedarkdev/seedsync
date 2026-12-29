"""A running mirror may continue writing an inode that left its staged path."""

import os
import sys

import pytest

from controller.model_builder import ModelBuilder
from controller.model_query import capture_model_page, render_model_records
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active inode observations")
@pytest.mark.parametrize("event", ["same", "rename", "replacement", "lost_then_replaced", "new_job"])
def test_mirror_measurement_stays_with_its_staged_inode(tmp_path, event):
    final, stage = tmp_path / "final", tmp_path / "stage"
    folder = stage / "folder"
    final.mkdir()
    folder.mkdir(parents=True)
    name = folder / "leaf"
    payload = folder / "leaf.lftp" if event == "rename" else name
    payload.write_bytes(b"a" * 1000)
    sidecar = payload.with_name(payload.name + ".lftp-pget-status")
    sidecar.write_text("size=1000\n0.pos=480\n")
    stamp = 1_700_000_000_000_000_000
    remote = SystemFile("folder", 1000, True)
    remote.path_pair_id = "one"
    remote.add_child(SystemFile("leaf", 1000, mtime_ns=stamp + 123))
    active = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    active.set_active_files([("folder", "one", "one")])
    local = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")])
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    key = ModelFile.build_file_id("folder", "one")

    def render(count=None, *, job=7, verifying=False, missing=False):
        status = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        status.path_pair_id = "one"
        status.total_transfer_state = LftpJobStatus.TransferState(900, 1000, 90, 5, 1)
        if count is not None or verifying:
            status.add_active_file_transfer_state("leaf", LftpJobStatus.TransferState(
                count, 1000 if count is not None else None, count // 10 if count is not None else None, 5, 1,
            ))
        builder.set_lftp_statuses([status])
        builder.set_local_files(local.scan())
        builder.set_active_files([] if missing else active.scan(), check_layout=True)
        builder.request_rebuild()
        model = builder.build_model()
        rows = render_model_records(capture_model_page(model, "one", 10, None, None, key))["records"]
        row, = rows
        assert row["file_id"] == ModelFile.build_file_id("folder/leaf", "one")
        assert not row["final_move_succeeded"]
        return row["view"]["transferred"]

    with payload.open("r+b", buffering=0) as writer:
        assert render(490) == 490
        replaced = event in ("replacement", "lost_then_replaced", "new_job")
        if replaced:
            incoming = folder / "incoming"
            incoming.write_bytes(b"b" * 1000)
            incoming.replace(name)
            assert not os.path.samestat(os.fstat(writer.fileno()), name.stat())
        if event == "rename":
            sidecar.unlink()
            payload.rename(name)
            os.utime(name, ns=(stamp,) * 2)
            assert os.path.samestat(os.fstat(writer.fileno()), name.stat())
        else:
            sidecar.write_text("size=1000\n0.pos=500\n")
            if event == "lost_then_replaced":
                assert render(700, missing=True) == 700
            writer.seek(899)
            writer.write(b"x")
        for count in (900, 910):
            assert render(count) == count
        assert render(verifying=True) == (None if replaced else 910)
        assert render() == (500 if replaced else 910)
        if replaced:
            assert name.read_bytes() == b"b" * 1000
            assert not builder.has_complete_local_coverage(key)
        if event == "new_job":
            # A different admitted mirror can measure the replacement.
            assert render(550, job=8) == 550
            assert render(verifying=True, job=8) == 550
            assert render(job=8) == 550


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active inode observations")
@pytest.mark.parametrize("event", [
    "rename", "replaced", "absent", "reset", "changed", "new_job", "zero_sidecar", "selected_reset", "fresh_zero",
])
def test_mirror_active_checkpoint_while_local_still_reports_zero(tmp_path, event):
    final, stage = tmp_path / "final", tmp_path / "stage"
    folder = stage / "folder"
    final.mkdir()
    folder.mkdir(parents=True)
    name = folder / "leaf"
    payload = folder / "leaf.lftp"
    payload.write_bytes(b"a" * 1000)
    sidecar = folder / "leaf.lftp.lftp-pget-status"
    if event == "selected_reset":
        sidecar.write_text("size=1000\n0.pos=870\n")
    if event == "zero_sidecar":
        sidecar.write_text("size=1000\n0.pos=0\n")
    stamp = 1_700_000_000_000_000_000
    remote = SystemFile("folder", 1200, True)
    remote.path_pair_id = "one"
    remote.add_child(SystemFile("leaf", 1000, mtime_ns=stamp + 123))
    remote.add_child(SystemFile("sibling", 200, mtime_ns=stamp + 123))
    active = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    active.set_active_files([("folder", "one", "one")])
    local = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")])
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files(local.scan())
    key = ModelFile.build_file_id("folder", "one")

    def render(count=None, *, job=7, missing=False, refresh=True):
        status = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        status.path_pair_id = "one"
        status.total_transfer_state = LftpJobStatus.TransferState(1050, 1200, 87, 5, 1)
        if count is not None:
            status.add_active_file_transfer_state("leaf", LftpJobStatus.TransferState(
                count, 1000, count // 10, 5, 1,
            ))
        builder.set_lftp_statuses([status])
        if refresh:
            builder.set_active_files([] if missing else active.scan(), check_layout=True)
        builder.request_rebuild()
        model = builder.build_model()
        rows = render_model_records(capture_model_page(model, "one", 10, None, None, key))["records"]
        return next(row for row in rows if row["name"] == "leaf")

    sidecar.write_text("size=1000\n0.pos=870\n")
    first = render(980)
    assert first["transferred_size"] == 980
    if event == "selected_reset":
        assert first["local_size"] == 870
        sidecar.unlink()
        builder.set_local_files(local.scan())
        reset = render(refresh=False)
        assert reset["local_size"] == 0 and reset["view"]["transferred"] is None
        return
    assert first["local_size"] == 0
    if event == "fresh_zero":
        sidecar.unlink()
        replacement = folder / "replacement"
        replacement.write_bytes(b"b" * 1000)
        replacement.replace(payload)
        builder.set_local_files(local.scan())
        reset = render(refresh=False)
        assert reset["local_size"] == 0 and reset["view"]["transferred"] is None
        return
    if event == "reset":
        sidecar.write_text("size=1000\n0.pos=0\n")
    else:
        sidecar.unlink()
        if event == "replaced":
            name.write_bytes(b"b" * 1000)
            payload.unlink()
        else:
            payload.rename(name)
        os.utime(name, ns=(stamp + 2_000_000_000 if event == "changed" else stamp,) * 2)
    row = render(job=8 if event == "new_job" else 7, missing=event == "absent")
    assert row["state"] == "queued" and row["local_size"] == 0
    assert not row["final_move_succeeded"] and not row["complete_local_coverage"]
    assert row["downloading_speed"] is None and row["eta"] is None
    assert row["view"]["transferred"] == (980 if event in ("rename", "zero_sidecar") else None)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active inode observations")
@pytest.mark.parametrize("event", [
    "unchanged", "local", "new_job", "new_source", "replaced", "reset", "lost", "stopped", "revoked",
    "unmeasured", "zero", "no_sidecar", "fresh_zero", "new_local", "new_proof", "unrelated", "verifying",
])
def test_mirror_measurements_advance_after_the_only_active_scan(tmp_path, event):
    final, stage = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    folder = stage / "folder"
    folder.mkdir(parents=True)
    payload = folder / "leaf.lftp"
    payload.write_bytes(b"a" * 1000)
    sidecar = folder / "leaf.lftp.lftp-pget-status"
    if event != "no_sidecar":
        sidecar.write_text("size=1000\n0.pos=0\n")
    active = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    active.set_active_files([("folder", "one", "one")])
    builder = ModelBuilder()
    key = ModelFile.build_file_id("folder", "one")
    leaf = ModelFile.build_file_id("folder/leaf", "one")

    def source(stamp):
        remote = SystemFile("folder", 1200, True)
        remote.path_pair_id = "one"
        remote.add_child(SystemFile("leaf", 1000, mtime_ns=stamp))
        remote.add_child(SystemFile("sibling", 200, mtime_ns=stamp))
        builder.set_remote_files([remote])

    def render(count=None, *, job=7, verifying=False):
        status = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "folder", "")
        status.path_pair_id = "one"
        status.total_transfer_state = LftpJobStatus.TransferState(1176, 1200, 98, 5, 1)
        status.add_active_file_transfer_state("sibling", LftpJobStatus.TransferState(196, 200, 98, 5, 1))
        if count is not None:
            status.add_active_file_transfer_state("leaf", LftpJobStatus.TransferState(count, 1000, count // 10, 5, 1))
        elif verifying:
            status.add_active_file_transfer_state("leaf", LftpJobStatus.TransferState(None, None, None, None, None))
        builder.set_lftp_statuses([status])
        model = builder.build_model()
        assert model.get_file(key).transferred_size == 1176
        rows = render_model_records(capture_model_page(model, "one", 10, None, None, key))["records"]
        return next(row for row in rows if row["file_id"] == leaf)

    source(1_700_000_000_000_000_000)
    if event in ("local", "new_local", "new_proof"):
        local = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")])
        builder.set_local_files(local.scan())
    original = active.scan()
    builder.set_active_files(original)
    if event != "unmeasured":
        assert render(820)["view"]["percent"] == 82
        assert render(970)["view"]["percent"] == 97
    if event == "new_source":
        source(1_700_000_005_000_000_000)
    if event == "replaced":
        replacement = folder / "new"
        replacement.write_bytes(b"b" * 1000)
        replacement.replace(payload)
        builder.set_active_files(active.scan())
    if event == "reset":
        payload.write_bytes(b"")
        builder.set_active_files(active.scan())
    if event in ("fresh_zero", "new_local", "new_proof", "unrelated"):
        assert render()["view"]["transferred"] == 970
        cached = builder.build_model()
        builder.set_active_files(original, check_layout=True)
        assert builder.build_model() is cached
        if event == "unrelated":
            # A different root can refresh without touching the bound scan.
            peer = SystemFile("other", 0)
            peer.path_pair_id = "one"
            builder.set_active_files([*original, peer])
            cached = builder.build_model()
            for _ in range(3):
                peer = SystemFile("other", 0)
                peer.path_pair_id = "one"
                builder.set_active_files([*original, peer], check_layout=True)
                assert builder.build_model() is cached
            assert render()["view"]["transferred"] == 970
            return
        # A sidecar reset need not change payload stat, inode or final size.
        sidecar.write_text("size=1000\n0.pos=970\n")
        sidecar.write_text("size=1000\n0.pos=0\n")
        for generation in range(1, 5):
            if event == "fresh_zero":
                builder.set_active_files(active.scan(), check_layout=True)
            elif event == "new_local":
                builder.set_local_files(local.scan())
            else:
                root, = local.scan()
                builder.adopt_local_root_scan_sources({key: (root, "session", generation)})
            current = builder.build_model()
            assert (current is cached) == (generation > 1)
            assert render()["view"]["transferred"] == 0
            cached = current
        return
    if event == "lost":
        builder.set_active_files([])
    if event == "stopped":
        builder.set_stopped_files({leaf})
    if event == "revoked":
        builder.evict_transfer_progress_for_lifecycle({leaf})
    if event == "zero":
        assert render(0)["view"]["transferred"] == 0
    if event == "verifying":
        assert render(verifying=True)["view"]["transferred"] == 970
    row = render(job=8 if event == "new_job" else 7)
    if event in ("unchanged", "local", "verifying"):
        assert row["state"] == "queued" and row["local_size"] == 0
        assert row["view"]["transferred"] == 970 and row["view"]["percent"] == 97
        assert row["downloading_speed"] is None and row["eta"] is None
        assert not row["complete_local_coverage"] and not row["final_move_succeeded"]
        assert render()["view"]["transferred"] == 970
    elif event in ("no_sidecar", "lost", "stopped"):
        assert row["view"]["transferred"] is None
    else:
        assert row["view"]["transferred"] == 0
