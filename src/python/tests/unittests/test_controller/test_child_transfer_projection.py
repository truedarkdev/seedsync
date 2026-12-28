"""Child rendering through scoped status and the normal ModelBuilder."""

import os
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.model_builder import ModelBuilder
from controller.model_query import capture_model_page, render_model_records
from controller.scan import LocalScanner, MultiPathActiveScanner, MultiPathLocalScanner
from lftp import LftpJobStatus, LftpJobStatusParser
from model import ModelFile
from system import SystemFile
from web.serialize.serialize_model import SerializeModel


def leaf_status(size, total=100):
    return LftpJobStatus.TransferState(size, total, size * 100 // total, 5, 6)


def file_id(pair, *parts):
    return ModelFile.build_file_id(os.path.join(*parts), pair)


def rendered_child(model, pair, name):
    root = model.get_file(file_id(pair, "bundle"))
    nested, = root.get_children()
    child, = (item for item in nested.iter_children() if item.name == name)
    assert child.file_id == file_id(pair, "bundle", "nested", name)
    return child


class CountingMirror(LftpJobStatus):
    def __init__(self, pair, job_id, rows):
        super().__init__(job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "bundle", "")
        self.path_pair_id = pair
        self.total_transfer_state = leaf_status(12, 300)
        self.rows = rows
        self.reads = 0
        self.root_reads = 0

    @LftpJobStatus.total_transfer_state.getter
    def total_transfer_state(self):
        self.root_reads += 1
        return super().total_transfer_state

    def get_active_file_transfer_states(self):
        self.reads += 1
        return list(self.rows)


def folder(pair, names, size=100):
    root = SystemFile("bundle", len(names) * size, True)
    root.path_pair_id = pair
    nested = SystemFile("nested", root.size, True)
    root.add_child(nested)
    for name in names:
        nested.add_child(SystemFile(name, size, False))
    return root


def test_root_active_rows_keep_first_match_and_are_read_once_per_build():
    names = [f"child-{i:02}" for i in range(24)]
    pair = "pair-selected"
    builder = ModelBuilder()
    builder.set_remote_files([folder(pair, names)])
    first_path = f"nested/{names[0]}"
    status = CountingMirror(pair, 7, [(first_path, leaf_status(11)), (first_path, leaf_status(77)),
                                      (f"nested/{names[1]}", leaf_status(22))])
    builder.set_lftp_statuses([status])
    status.root_reads = 0
    rendered = builder.build_model()
    for name, size in ((names[0], 11), (names[1], 22)):
        row = rendered_child(rendered, pair, name)
        assert row.state == ModelFile.State.DOWNLOADING and row.transferred_size == size
    assert status.reads == 1
    assert status.root_reads == 1

    replacement = CountingMirror(pair, 8, [(first_path, leaf_status(33))])
    builder.set_lftp_statuses([replacement])
    replacement.root_reads = 0
    refreshed = builder.build_model()
    assert rendered_child(refreshed, pair, names[0]).transferred_size == 33
    assert status.reads == replacement.reads == 1
    assert replacement.root_reads == 1


def test_canonical_child_status_stop_and_local_completion_keep_exact_peer_scope():
    selected, peer = "pair-selected", "pair-peer"
    builder = ModelBuilder()
    names = ["active.bin", "direct.bin", "finished.bin"]
    builder.set_remote_files([folder(selected, names), folder(peer, names)])
    builder.set_local_files([folder(selected, ["finished.bin"])])
    root = CountingMirror(selected, 7, [("nested/active.bin", leaf_status(18)),
                                        ("nested/direct.bin", leaf_status(24))])
    peer_root = CountingMirror(peer, 7, [("nested/active.bin", leaf_status(75)),
                                         ("nested/direct.bin", leaf_status(60))])
    direct = LftpJobStatus(8, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
                           os.path.join("bundle", "nested", "direct.bin"), "")
    direct.path_pair_id = selected
    direct.total_transfer_state = leaf_status(41)
    builder.set_lftp_statuses([root, peer_root, direct])

    first = builder.build_model()
    assert rendered_child(first, selected, "active.bin").transferred_size == 18
    assert rendered_child(first, selected, "direct.bin").transferred_size == 41
    assert rendered_child(first, selected, "finished.bin").state == ModelFile.State.DOWNLOADED
    assert rendered_child(first, selected, "finished.bin").complete_local_coverage
    assert rendered_child(first, peer, "active.bin").transferred_size == 75
    assert rendered_child(first, peer, "direct.bin").transferred_size == 60
    builder.set_stopped_files({file_id(selected, "bundle"), file_id(selected, "bundle", "nested", "direct.bin")})
    stopped = builder.build_model()
    assert rendered_child(stopped, selected, "active.bin").state == ModelFile.State.DEFAULT
    assert rendered_child(stopped, selected, "direct.bin").explicitly_stopped
    assert rendered_child(stopped, selected, "direct.bin").state == ModelFile.State.DEFAULT
    assert rendered_child(stopped, selected, "finished.bin").state == ModelFile.State.DOWNLOADED
    assert rendered_child(stopped, peer, "active.bin").transferred_size == 75
    assert rendered_child(stopped, peer, "direct.bin").transferred_size == 60


def test_repeated_raw_parser_path_keeps_the_accepted_parser_counter():
    status, = LftpJobStatusParser().parse(
        "[1] queue (sftp://user:@localhost)\n"
        "sftp://user:@localhost/remote\n"
        "Queue is running.\n"
        "[2] mirror -c /remote/bundle /local/ -- 40/100 (40%)\n"
        "\\transfer `nested/payload.bin'\n"
        "`payload.bin', got 10 of 100 (10%)\n"
        "\\transfer `nested/payload.bin'\n"
        "`payload.bin', got 40 of 100 (40%)\n"
    )
    pair = "pair-selected"
    status.path_pair_id = pair
    rows = status.get_active_file_transfer_states()
    assert len(rows) == 1 and rows[0][1].size_local == 40
    builder = ModelBuilder()
    builder.set_remote_files([folder(pair, ["payload.bin"])])
    builder.set_lftp_statuses([status])
    child = rendered_child(builder.build_model(), pair, "payload.bin")
    assert child.state == ModelFile.State.DOWNLOADING and child.transferred_size == 40


def test_nonempty_scanner_file_still_exposes_invalid_child_shape():
    remote = folder("pair-selected", ["payload.bin"])
    nested, = remote.iter_children()
    leaf, = nested.iter_children()
    leaf.children.append(SystemFile("unexpected.bin", 1))
    builder = ModelBuilder()
    builder.set_remote_files([remote])

    with pytest.raises(TypeError, match="Cannot add child to a non-directory"):
        builder.build_model()


@pytest.mark.parametrize("diagnostics", ("off", "on", "failing"))
def test_nested_counters_roll_up_until_exact_directory_owner_across_rebuilds(diagnostics):
    def sources(pair, *, local=False):
        leaf_size = 2 if local else 100
        scan_size = 11 if local else 100
        root = SystemFile("bundle", leaf_size * 2 + scan_size + (0 if local else 100), True)
        root.path_pair_id = pair
        nested = SystemFile("nested", root.size, True)
        owned = SystemFile("owned", leaf_size, True)
        root.add_child(nested)
        nested.add_child(owned)
        owned.add_child(SystemFile("inner.bin", leaf_size))
        nested.add_child(SystemFile("active.bin", leaf_size))
        nested.add_child(SystemFile("scanned.bin", scan_size))
        if not local:
            nested.add_child(SystemFile("remote-only.bin", 100))
        return root

    def status(pair, job_id, root_bytes, active_bytes, inner_bytes):
        mirror = CountingMirror(pair, job_id, [
            ("nested/owned", leaf_status(0)),
            ("nested/owned/inner.bin", leaf_status(inner_bytes)),
            ("nested/active.bin", leaf_status(active_bytes)),
            ("nested/remote-only.bin", leaf_status(72)),
        ])
        mirror.total_transfer_state = (
            LftpJobStatus.TransferState(None, None, None, None, None)
            if root_bytes is None else leaf_status(root_bytes, 400)
        )
        return mirror

    def published_bytes(model, pair):
        root = model.get_file(file_id(pair, "bundle"))
        nested, = root.get_children()
        children = {row.name: row for row in nested.iter_children()}
        inner, = children["owned"].get_children()
        assert inner.state == ModelFile.State.DOWNLOADING
        assert children["active.bin"].state == ModelFile.State.DOWNLOADING
        return (root.transferred_size, nested.transferred_size, children["owned"].transferred_size,
                inner.transferred_size, children["remote-only.bin"].transferred_size)

    def assert_trace(tracer, active_bytes, inner_bytes, root_bytes):
        observations = [call.args[1:] for call in tracer.record_numeric.call_args_list]
        tracer.record_numeric.reset_mock()
        if diagnostics == "off":
            assert not observations
            return
        leaves = [data for phase, data in observations if phase == "builder_leaf"]
        assert {leaf["selected_bytes"] for leaf in leaves} == {active_bytes, inner_bytes, 11, 72}
        totals = {"live_descendant_bytes": 0, "nonlive_descendant_bytes": 0, "blocked_descendant_bytes": 0}
        direct = 0
        for leaf in leaves:
            amount = leaf["selected_bytes"]
            if amount in (active_bytes, 11):
                direct += amount
                if root_bytes is not None:
                    totals["blocked_descendant_bytes"] += amount
                elif amount == active_bytes:
                    totals["live_descendant_bytes"] += amount
                else:
                    totals["nonlive_descendant_bytes"] += amount
            assert leaf["ancestor_bytes"] == (0 if amount == inner_bytes else direct)
            assert {key: leaf[key] for key in totals} == totals
        root, = (data for phase, data in observations if phase == "builder")
        assert root["live_root_bytes"] == root_bytes
        assert {key: root[key] for key in totals} == totals

    selected, peer = "pair-selected", "pair-peer"
    builder = ModelBuilder()
    observe_error = RuntimeError("diagnostic failure") if diagnostics == "failing" else None
    tracer = SimpleNamespace(select_numeric_subject=Mock(), record_numeric=Mock(side_effect=observe_error))
    builder.set_numeric_progress_trace(tracer)
    if diagnostics != "off":
        builder.set_stop_resume_trace_breadcrumb(SimpleNamespace(
            is_effectively_enabled=lambda category, level: category == "scan.authority",
            record=Mock(side_effect=observe_error),
        ))
    target_ids = (file_id(selected, "bundle"),)
    builder.set_remote_files([sources(selected), sources(peer)])
    builder.set_local_files([sources(selected, local=True), sources(peer, local=True)])
    first_selected = status(selected, 7, None, 23, 8)
    peer_status = status(peer, 7, None, 62, 18)
    builder.set_lftp_statuses([first_selected, peer_status])

    first = builder.build_model(diagnostic_target_root_ids=target_ids)
    assert published_bytes(first, selected) == (34, 34, 0, 8, 72)
    assert published_bytes(first, peer) == (73, 73, 0, 18, 72)
    assert_trace(tracer, 23, 8, None)
    assert builder.build_model() is first

    replacement = status(selected, 8, 4, 33, 9)
    builder.set_lftp_statuses([replacement, peer_status])
    refreshed = builder.build_model(diagnostic_target_root_ids=target_ids)
    assert published_bytes(refreshed, selected) == (4, 44, 0, 9, 72)
    assert published_bytes(refreshed, peer) == (73, 73, 0, 18, 72)
    assert published_bytes(first, selected) == (34, 34, 0, 8, 72)
    assert_trace(tracer, 33, 9, 4)

    selected_id = file_id(selected, "bundle")
    peer_id = file_id(peer, "bundle")
    peer_before = refreshed.get_file(peer_id)
    scoped = builder.build_active_transfer_roots({selected_id}).model
    assert scoped.get_file_ids() == {selected_id}
    row_json = SerializeModel._SerializeModel__model_file_to_json_dict
    assert row_json(scoped.get_file(selected_id)) == row_json(refreshed.get_file(selected_id))
    assert refreshed.get_file(peer_id) is peer_before
    assert published_bytes(refreshed, peer) == (73, 73, 0, 18, 72)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active scan witnesses")
@pytest.mark.parametrize("event", [
    "unchanged", "new_job", "new_inode", "reset", "changed_remote", "changed_stage", "revoked",
    "queued_root", "growth", "absent", "new_counter",
])
def test_mirror_child_counter_during_status_handoff(tmp_path, event):
    stage = tmp_path / "stage"
    folder = stage / "split"
    folder.mkdir(parents=True)
    payload = folder / "a"
    payload.write_bytes(b"a" * 1000)
    (folder / "b").write_bytes(b"b" * 100)
    sidecar = folder / "a.lftp-pget-status"
    sidecar.write_text("size=1000\n0.pos=970\n")
    scanner = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    scanner.set_active_files([("split", "one", "one")])
    builder = ModelBuilder()
    stamp = 1_700_000_000_000_000_000
    key = ModelFile.build_file_id("split", "one")
    child = ModelFile.build_file_id("split/a", "one")

    def source(modified):
        remote = SystemFile("split", 2000, True)
        remote.path_pair_id = "one"
        for name in "ab":
            remote.add_child(SystemFile(name, 1000, mtime_ns=modified))
        builder.set_remote_files([remote])

    def render(counter=None, job=1, queued=False):
        status = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.QUEUED if queued else
                               LftpJobStatus.State.RUNNING, "split", "")
        status.path_pair_id = "one"
        if not queued:
            status.total_transfer_state = LftpJobStatus.TransferState(1200, 2000, 60, 5, 4)
            status.add_active_file_transfer_state("b", LftpJobStatus.TransferState(210, 1000, 21, 5, 4))
            if counter is not None:
                status.add_active_file_transfer_state("a", LftpJobStatus.TransferState(counter, 1000, counter // 10, 5, 1))
        builder.set_lftp_statuses([status])
        builder.set_active_files(scanner.scan())
        builder.request_rebuild()
        model = builder.build_model()
        page = render_model_records(capture_model_page(model, "one", 20, None, None, key))
        return next(c for c in page["records"] if c["file_id"] == child)

    source(stamp + 123)
    first = render(990)
    assert first["local_size"] == 970 and first["transferred_size"] == 990
    if event == "changed_remote":
        source(stamp + 2_000_000_000)
    if event == "new_inode":
        replacement = folder / "replacement"
        replacement.write_bytes(payload.read_bytes())
        replacement.replace(payload)
    if event == "revoked":
        builder.evict_transfer_progress_for_lifecycle({child})
    if event == "growth":
        sidecar.write_text("size=1000\n0.pos=995\n")
    if event == "reset":
        sidecar.write_text("size=1000\n0.pos=0\n")
    if event == "absent":
        sidecar.unlink()
        payload.unlink()
    if event == "new_counter":
        assert render(994)["transferred_size"] == 994
        return
    row = render(job=2 if event == "new_job" else 1, queued=event == "queued_root")
    assert row["downloading_speed"] is None and row["eta"] is None
    if event in ("unchanged", "changed_stage"):
        assert row["transferred_size"] == 990 and row["local_size"] == 970
        assert row["view"]["transferred"] == 990 and row["view"]["visible_status"] == "queued"
        sidecar.unlink()
        os.utime(payload, ns=(stamp if event == "unchanged" else stamp + 4_000_000_000,) * 2)
        staged = render()
        assert staged["local_size"] == 1000
        assert staged["transferred_size"] == (990 if event == "unchanged" else None)
        assert not staged["final_move_succeeded"]
        assert staged["view"]["visible_status"] == "queued"
        assert staged["downloading_speed"] is None and staged["eta"] is None
    else:
        expected = {"growth": 995, "reset": 0, "absent": None}.get(event, 970)
        assert row["transferred_size"] == expected
        if event in ("growth", "reset", "new_job", "queued_root"):
            sidecar.unlink()
            os.utime(payload, ns=(stamp,) * 2)
            assert render()["transferred_size"] == (995 if event == "growth" else None)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active scan witnesses")
@pytest.mark.parametrize("root_counter", [None, 1320])
@pytest.mark.parametrize("folder_counter", [None, 701])
def test_retired_mirror_child_rolls_up_once_until_a_counter_barrier(tmp_path, root_counter, folder_counter):
    stage = tmp_path / "stage"
    folder = stage / "bundle" / "nested"
    (folder / "inner").mkdir(parents=True)
    payload = folder / "inner" / "a"
    payload.write_bytes(b"a" * 1000)
    (folder / "b").write_bytes(b"b" * 210)
    sidecar = folder / "inner" / "a.lftp-pget-status"
    sidecar.write_text("size=1000\n0.pos=970\n")
    scanner = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    scanner.set_active_files([("bundle", "one", "one")])
    stamp = 1_700_000_000_000_000_000
    root = SystemFile("bundle", 2000, True)
    root.path_pair_id = "one"
    nested = SystemFile("nested", 2000, True)
    inner = SystemFile("inner", 1000, True)
    root.add_child(nested)
    nested.add_child(inner)
    inner.add_child(SystemFile("a", 1000, mtime_ns=stamp + 123))
    nested.add_child(SystemFile("b", 1000, mtime_ns=stamp + 123))
    builder = ModelBuilder()
    builder.set_remote_files([root])
    key = file_id("one", "bundle")

    def render(measured=False):
        rows = [("nested/b", leaf_status(210, 1000))]
        if measured:
            rows.append(("nested/inner/a", leaf_status(990, 1000)))
        if folder_counter is not None:
            rows.append(("nested/inner", leaf_status(folder_counter, 1000)))
        mirror = CountingMirror("one", 7, rows)
        mirror.total_transfer_state = (leaf_status(root_counter, 2000) if root_counter is not None else
                                       LftpJobStatus.TransferState(None, None, None, None, None))
        builder.set_lftp_statuses([mirror])
        builder.set_active_files(scanner.scan())
        builder.request_rebuild()
        return builder.build_model()

    def totals(model):
        row = model.get_file(key)
        directory, = row.iter_children()
        files = {f.name: f for f in directory.iter_children()}
        child, = files["inner"].iter_children()
        return tuple(f.transferred_size for f in (row, directory, files["inner"], child, files["b"]))

    initial = totals(render(measured=True))
    held = totals(render())
    sidecar.unlink()
    os.utime(payload, ns=(stamp,) * 2)
    staged = totals(render())
    delta = totals(builder.build_active_transfer_roots({key}).model)
    subtotal = 210 if folder_counter is not None else 1200
    expected = (root_counter if root_counter is not None else subtotal, subtotal,
                folder_counter if folder_counter is not None else 990, 990, 210)
    assert initial == held == staged == delta == expected


@pytest.mark.parametrize("layout", [False, True])
@pytest.mark.parametrize("change", ["unchanged", "inode", "device", "lost"])
def test_child_checkpoint_replacement_with_equal_scan_metadata(layout, change):
    from datetime import datetime

    builder = ModelBuilder()
    pair = "one"
    key = file_id(pair, "bundle")
    stamp = datetime(2026, 1, 1)
    remote = SystemFile("bundle", 1000, True)
    remote.path_pair_id = pair
    remote.add_child(SystemFile("a", 1000, mtime_ns=1))
    builder.set_remote_files([remote])

    def files(event):
        root = SystemFile("bundle", 970, True, time_created=stamp, time_modified=stamp, mtime_ns=1)
        root.path_pair_id = pair
        leaf = SystemFile("a", 970, time_created=stamp, time_modified=stamp, mtime_ns=1)
        leaf.status_sidecar_ready = True
        leaf.status_sidecar_coverage = (970, 1000)
        if event != "lost":
            leaf.active_stat_witness = (2 if event == "device" else 1, 4 if event == "inode" else 3,
                                        0o100644, 1, "named_ctime")
        root.add_child(leaf)
        return root

    def row():
        model = builder.build_model()
        leaf, = model.get_file(key).iter_children()
        return leaf.transferred_size

    before = files("unchanged")
    builder.set_lftp_statuses([CountingMirror(pair, 7, [("a", leaf_status(990, 1000))])])
    builder.set_active_files([before], check_layout=layout)
    assert row() == 990
    builder.set_lftp_statuses([CountingMirror(pair, 7, [])])
    builder.request_rebuild()
    assert row() == 990
    after = files(change)
    builder.set_active_files([after], check_layout=layout)
    assert before == after  # SystemFile deliberately omits the native witness.
    assert row() == (990 if change == "unchanged" else 970)
    seen, = builder._ModelBuilder__active_files[key].iter_children()
    assert seen.active_stat_witness == next(after.iter_children()).active_stat_witness
    builder.set_active_files([files(change)], check_layout=layout)
    assert not builder.has_changes()
    assert row() == (990 if change == "unchanged" else 970)


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Active scan witnesses")
@pytest.mark.parametrize("event", [
    "local", "mixed", "temporary", "new_inode", "wrong_time", "missing_active", "active_reset",
    "live_old", "live_new", "both_reset", "missing_live", "tiny_decline",
    "alias_collision", "late_measurement", "late_replacement", "selected_reset", "selected_regression", "lagging_local",
])
def test_mirror_verification_retains_only_the_same_active_file(tmp_path, event):
    final, stage = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    folder = stage / "bundle"
    folder.mkdir(parents=True)
    temporary = event in ("temporary", "new_inode", "wrong_time", "alias_collision", "late_replacement")
    payload = folder / ("a.lftp" if temporary else "a")
    payload.write_bytes(b"a" * 1000)
    checkpoint = folder / (payload.name + ".lftp-pget-status")
    checkpoint.write_text("size=1000\n0.pos=970\n")
    stamp = 1_700_000_000_000_000_000
    if event == "mixed":
        (final / "bundle").mkdir()
        sibling = final / "bundle" / "b"
        sibling.write_bytes(b"b" * 100)
        os.utime(sibling, ns=(stamp,) * 2)
    remote = SystemFile("bundle", 1100, True)
    remote.path_pair_id = "one"
    remote.add_child(SystemFile("a", 1000, mtime_ns=stamp + 123))
    remote.add_child(SystemFile("b", 100, mtime_ns=stamp + 123))
    local = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")])
    active = MultiPathActiveScanner({"one": str(stage)}, use_temp_file=True)
    active.set_active_files([("bundle", "one", "one")])
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    key = file_id("one", "bundle")

    def render(progress="", *, read_local=True, active_roots=None):
        job, = LftpJobStatusParser().parse(
            "[1] queue (sftp://user:@localhost)\nsftp://user:@localhost/remote\nQueue is running.\n"
            "[2] mirror -c /remote/bundle /local/ -- 990/1100 (90%)\n"
            + ("\\transfer `a'\n`a'" + progress + "\n" if progress else "")
        )
        job.path_pair_id = "one"
        builder.set_lftp_statuses([job])
        if read_local:
            builder.set_local_files(local.scan())
        builder.set_active_files(active.scan() if active_roots is None else active_roots)
        builder.request_rebuild()
        model = builder.build_model()
        rows = render_model_records(capture_model_page(model, "one", 10, None, None, key))["records"]
        return next(row for row in rows if row["name"] == "a")

    first = render(", got 990 of 1000 (99%) 5K/s eta:1s")
    assert first["transferred_size"] == 990 and first["local_size"] == 970
    selected = builder._ModelBuilder__build_effective_local_files()[key]
    assert next(f for f in selected.iter_children() if f.name == "a").active_stat_witness is None
    verifying = render(" at 250 (25%) 5K/s [Receiving data->Verifying...]")
    assert verifying["state"] == "downloading" and verifying["transferred_size"] == 990
    if event == "missing_active":
        assert render(active_roots=[])["transferred_size"] == 970
        return
    if event == "tiny_decline":
        checkpoint.write_text("size=1000\n0.pos=100\n")
        assert render(", got 989 of 1000 (98%)")["transferred_size"] == 989
        assert render(" at 25 (2%) 5K/s [Receiving data->Verifying...]")["transferred_size"] is None
        assert render()["transferred_size"] == 100
        assert render(", got 110 of 1000 (11%)")["transferred_size"] == 110
        checkpoint.write_text("size=1000\n0.pos=110\n")
        assert render(", got 120 of 1000 (12%)")["transferred_size"] == 120
        assert render()["transferred_size"] == 120
        return
    if event in ("both_reset", "missing_live"):
        missing = [] if event == "missing_live" else None
        checkpoint.write_text("size=1000\n0.pos=100\n")
        for _ in range(2):
            assert render(", got 990 of 1000 (99%)", active_roots=missing)["transferred_size"] == 990
        if missing is not None:
            assert render(", got 100 of 1000 (10%)", active_roots=missing)["transferred_size"] == 100
        assert render(" at 25 (2%) 5K/s [Receiving data->Verifying...]", active_roots=missing)["transferred_size"] is None
        assert render(active_roots=missing)["transferred_size"] == 100
        checkpoint.write_text("size=1000\n0.pos=110\n")
        assert render(", got 110 of 1000 (11%)")["transferred_size"] == 110
        assert render()["transferred_size"] == 110
        return
    if event in ("live_old", "live_new"):
        prior = active.scan()
        checkpoint.write_text("size=1000\n0.pos=100\n")
        count = 990 if event == "live_old" else 100
        for _ in range(2):
            measured = render(f", got {count} of 1000 ({count // 10}%)", active_roots=prior)
            assert measured["transferred_size"] == count
        waiting = render(" at 25 (2%) 5K/s [Receiving data->Verifying...]", active_roots=prior)
        assert waiting["transferred_size"] is None
        assert render(active_roots=prior)["transferred_size"] == 100
        assert render(", got 110 of 1000 (11%)")["transferred_size"] == 110
        # Only the fresh 100-byte report is corroborated by the new scans.
        assert render()["transferred_size"] == (110 if event == "live_new" else 100)
        return
    if event == "lagging_local":
        checkpoint.write_text("size=1000\n0.pos=980\n")
        assert render(read_local=False)["transferred_size"] == 990
        return
    if event == "selected_regression":
        prior = active.scan()
        checkpoint.write_text("size=1000\n0.pos=100\n")
        assert render(active_roots=prior)["transferred_size"] == 100
        assert render(", got 110 of 1000 (11%)")["transferred_size"] == 110
        assert render()["transferred_size"] == 100
        return
    if event in ("active_reset", "selected_reset"):
        prior = active.scan()
        checkpoint.write_text("size=1000\n0.pos=0\n")
        if event == "active_reset":
            assert render(read_local=False)["transferred_size"] == 970
        else:
            assert render(active_roots=prior)["transferred_size"] == 0
        return
    if event == "alias_collision":
        (folder / "a").write_bytes(b"other")
        assert render(read_local=False)["transferred_size"] == 970
        return
    assert render()["transferred_size"] == 990
    checkpoint.unlink()
    if event in ("new_inode", "late_replacement"):
        payload = folder / "a"
        payload.write_bytes(b"b" * 1000)
        (folder / "a.lftp").unlink()
    elif temporary:
        payload = payload.rename(folder / "a")
    os.utime(payload, ns=(stamp + 2_000_000_000 if event == "wrong_time" else stamp,) * 2)
    if event in ("late_measurement", "late_replacement"):
        assert render(", got 995 of 1000 (99%) 5K/s eta:1s")["transferred_size"] == 995
    row = render()
    assert row["state"] == "queued" and not row["final_move_succeeded"]
    assert row["local_size"] == 1000 and row["downloading_speed"] is None and row["eta"] is None
    expected = {"new_inode": None, "wrong_time": None, "late_replacement": None, "late_measurement": 995}
    assert row["transferred_size"] == expected.get(event, 990)
