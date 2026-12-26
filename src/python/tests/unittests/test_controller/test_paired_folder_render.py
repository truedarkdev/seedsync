"""An unrelated full render may reuse settled descendants, never a live decision."""

import os
from unittest.mock import patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller import ModelBuilder
from controller.child_renderer import ChildTransfers
from controller.root_renderer import RootRenderer
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


def folder(size=6):
    row = SystemFile("finished", size, True)
    row.path_pair_id = "one"
    child = SystemFile("volume", size, True)
    child.add_child(SystemFile("leaf.zip", size))
    row.add_child(child)
    return row


def identity(*parts):
    return ModelFile.build_file_id(os.path.join("finished", *parts), "one")


def leaf(row):
    volume = next(child for child in row.iter_children() if child.name == "volume")
    return next(child for child in volume.iter_children() if child.name == "leaf.zip")


def paired():
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_local_files([folder()])
    builder.set_remote_files([folder()])
    return builder


@pytest.mark.parametrize("observer", ["off", "enabled", "raises"])
def test_full_render_keeps_root_checks_without_reprojecting_settled_children(observer):
    builder = paired()
    diagnostics = PerformanceDiagnosticsCollector(lambda: True)
    before = builder.build_model().get_file(identity())
    assert before.complete_local_coverage and before.state == ModelFile.State.DOWNLOADED
    expected = before.detached_snapshot()
    leaf(before).local_size = 987
    calls = []
    render = RootRenderer.render

    def observe(self, selected, *args, **kwargs):
        calls.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    collector = BreadcrumbTraceCollector(lambda: True, max_entries=64, policy={
        "default": "off", "rules": {"model.publication": "info", "scan.authority": "info"},
    })
    emitter = collector.create_emitter()
    try:
        if observer != "off":
            builder.set_stop_resume_trace_breadcrumb(emitter)
            builder.set_performance_diagnostics(diagnostics)
        if observer == "raises":
            def unavailable(*args, **kwargs):
                raise OSError("collector unavailable")

            emitter.record = unavailable
            diagnostics.increment = unavailable
        builder.set_local_files([folder()])
        builder.set_remote_files([folder()])
        builder.request_rebuild()
        with patch.object(RootRenderer, "render", observe), patch.object(
            ChildTransfers, "write_row", side_effect=AssertionError("unchanged child projected again"),
        ):
            result = builder.build_model(diagnostic_target_root_ids={identity()})
        assert calls == [identity()]
        assert result.tree_file_count == 3
        row = result.get_file(identity())
        assert row == expected and row is not before and row.is_extractable
        assert leaf(row) is not leaf(before) and leaf(row).parent.parent is row
        assert leaf(row).local_size == 6 and row.transferred_size == 6
        if observer == "enabled":
            assert diagnostics.snapshot()["counters"]["settled_paired_child_rows_reused"] == 2
    finally:
        collector.close()


@pytest.mark.parametrize("change", [
    "local", "remote", "missing", "incomplete", "staging", "stop", "timestamp",
    "child_stop", "child_final", "lost_child", "status", "child_status", "clear", "unknown",
    "active", "timestamp_change", "local_collision", "source_deleted", "new_local_leaf",
])
def test_changed_input_invalidates_paired_children(change):
    def read(reuse):
        builder = ModelBuilder(publish_rendered_roots=not reuse)
        local, remote = folder(), folder()
        builder.set_local_files([local])
        builder.set_remote_files([remote])
        if reuse:
            builder.build_model()
        if change == "local":
            builder.set_local_files([folder(3)])
        elif change == "remote":
            builder.set_remote_files([folder(9)])
        elif change == "missing":
            builder.set_remote_files([])
        elif change == "unknown":
            builder.set_unknown_local_path_pair_ids({"one"})
        elif change == "active":
            builder.set_active_files([folder(2)])
        elif change == "timestamp_change":
            builder.set_downloaded_timestamps({identity(): 1700000012})
        elif change == "local_collision":
            leaf(local).has_staging_collision = True
        elif change == "source_deleted":
            builder.set_local_files([])
        elif change == "new_local_leaf":
            local.add_child(SystemFile("extra", 3))
        elif change == "incomplete":
            builder.set_remote_files([remote.copy(incomplete=True)])
        elif change == "staging":
            leaf(local).is_staging = True
        elif change == "stop":
            builder.set_stopped_files({identity()})
        elif change == "child_stop":
            builder.set_stopped_files({identity("volume", "leaf.zip")})
        elif change == "child_final":
            builder.set_final_move_succeeded_files({identity("volume", "leaf.zip")})
        elif change == "timestamp":
            builder.set_downloaded_timestamps({identity("volume", "leaf.zip"): 1700000000})
        elif change == "lost_child":
            replacement = SystemFile("finished", 0, True)
            replacement.path_pair_id = "one"
            builder.set_local_files([replacement])
        elif change in ("status", "child_status"):
            root = change == "status"
            job = LftpJobStatus(
                1, LftpJobStatus.Type.MIRROR if root else LftpJobStatus.Type.PGET,
                LftpJobStatus.State.RUNNING, "finished" if root else os.path.join("finished", "volume", "leaf.zip"), "",
            )
            job.path_pair_id = "one"
            job.total_transfer_state = LftpJobStatus.TransferState(2, 6, 33, 1, 4)
            builder.set_lftp_statuses([job])
        else:
            builder.clear()
            builder.set_local_files([local])
            builder.set_remote_files([remote])
        builder.request_rebuild()
        return builder.build_model().get_file(identity())

    assert read(True) == read(False)


def test_settled_credit_counts_only_remote_leaves_and_rechecks_late_active_changes():
    builder = ModelBuilder(publish_rendered_roots=False)
    remote, local = folder(), folder()
    remote.add_child(SystemFile("second", 4))
    local.add_child(SystemFile("second", 4))
    local.add_child(SystemFile("extra", 12))
    builder.set_local_files([local.copy(children=list(local.iter_children()))])
    builder.set_remote_files([remote.copy(children=list(remote.iter_children()))])
    initial = builder.build_model().get_file(identity())
    assert initial.remote_size == 10 and initial.local_size == 22
    assert initial.transferred_size == 10 and initial.complete_local_coverage
    builder.request_rebuild()
    with patch.object(ChildTransfers, "write_row", side_effect=AssertionError("reprojected")):
        repeated = builder.build_model().get_file(identity())
    assert repeated == initial and repeated.transferred_size == 10
    assert repeated is not initial and leaf(repeated) is not leaf(initial)

    builder.set_stopped_files({identity("second")})
    builder.request_rebuild()
    changed = builder.build_model().get_file(identity())
    assert next(item for item in changed.iter_children() if item.name == "second").explicitly_stopped
    assert not any(item.explicitly_stopped for item in repeated.iter_children())
