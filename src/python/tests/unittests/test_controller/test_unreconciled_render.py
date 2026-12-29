"""Reusing a private projection cannot give either scanner standing authority."""

from functools import partial
import os
from unittest.mock import patch

import pytest

from controller import ModelBuilder, render_costs
from controller.child_source_plan import ChildSourcePlan
from controller.root_renderer import RootRenderer
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller.test_paired_folder_render import folder, identity, leaf
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


def _cut():
    return dict(local_scan_session="session", local_scan_generation=9, reconciled_remote_path_pair_ids={"two"})


def _render(builder, cut):
    builder.request_rebuild()
    costs = {"cached_route": "full", "cached_start_ns": "1"}
    with render_costs.measure(costs):
        candidate = builder.build_model(**cut)
    assert costs["render_detail"] == "complete"
    return candidate.get_file(identity()), costs["render_reused_children"]


def test_refresh_loss_and_return_reproject_without_changing_leaf_authority():
    builder = ModelBuilder(publish_rendered_roots=False)
    local, remote = folder(), folder()
    builder.set_local_files([local])
    builder.set_remote_files([remote])
    builder.set_unknown_local_path_pair_ids({"one"})
    marker = identity("volume", "leaf.zip")
    builder.set_downloaded_files({marker})
    builder.set_final_move_succeeded_files({marker})
    builder.set_downloaded_timestamps({marker: 1700000010})
    ready = dict(_cut(), reconciled_remote_path_pair_ids={"one", "two"})
    expected, _ = _render(builder, ready)
    assert leaf(expected).final_move_succeeded
    _, reused = _render(builder, ready)
    assert reused == 2
    first, reused = _render(builder, _cut())
    assert not reused
    leaf(first).local_size = 987
    roots, leaves = [], []
    render, walk = RootRenderer.render, ChildSourcePlan.settled_leaves

    def observe(self, selected, *args, **kwargs):
        roots.append(selected.file_id)
        return render(self, selected, *args, **kwargs)

    def checked(self, row):
        for parent, child, source in walk(self, row):
            leaves.append((child.state, source.size))
            yield parent, child, source

    with patch.object(RootRenderer, "render", observe), patch.object(ChildSourcePlan, "settled_leaves", checked):
        current, reused = _render(builder, _cut())
    assert current == expected and current is not first and leaf(current).parent.parent is current
    assert reused == 2 and roots == [identity()] and leaves == [(ModelFile.State.DOWNLOADED, 6)]
    assert builder.unknown_local_path_pair_ids_snapshot() == {"one"}
    assert not current.is_stoppable and not current.final_move_pending
    assert _render(builder, ready)[1] == 0


@pytest.mark.parametrize("change", [
    "none", "session", "generation", "no_cut", "settled", "other_pair", "local_copy", "remote_copy",
    "local_leaf", "remote_leaf", "timestamp", "child_stop", "child_final", "child_queue", "active",
    "local_incomplete", "remote_incomplete", "root_queue", "staging", "short", "unpaired", "collision",
])
def test_unreconciled_projection_matches_cold_render(change):
    def run(warm):
        builder = ModelBuilder(publish_rendered_roots=False)
        local, remote = folder(), folder()
        builder.set_local_files([local])
        builder.set_remote_files([remote] if change != "unpaired" else [])
        builder.set_unknown_local_path_pair_ids({"one"})
        cut = _cut()
        key = identity("volume", "leaf.zip")
        if warm:
            _render(builder, cut)
        if change == "session":
            cut["local_scan_session"] = "replacement"
        elif change == "generation":
            cut["local_scan_generation"] += 1
        elif change == "no_cut":
            cut.clear()
        elif change == "settled":
            builder.set_unknown_local_path_pair_ids(set())
        elif change == "other_pair":
            cut["reconciled_remote_path_pair_ids"].clear()
        elif change == "local_copy":
            builder.set_local_files([])
            builder.set_local_files([folder()])
            assert builder.get_local_source_root(identity()) is not local
        elif change == "remote_copy":
            builder.set_remote_files([])
            builder.set_remote_files([folder()])
            assert builder.get_remote_source_root(identity()) is not remote
        elif change in ("local_leaf", "remote_leaf", "short"):
            # Keep the same root object and size while replacing its leaf.
            source = remote if change == "remote_leaf" else local
            source.children[0].children[0] = SystemFile("leaf.zip", 4 if change == "short" else 6, mtime_ns=23)
        elif change in ("local_incomplete", "remote_incomplete"):
            source = remote if change == "remote_incomplete" else local
            source.children[0] = source.children[0].copy(incomplete=True)
        elif change == "timestamp":
            builder.set_downloaded_timestamps({key: 1700000012})
        elif change == "child_stop":
            builder.set_stopped_files({key})
        elif change == "child_final":
            builder.set_final_move_succeeded_files({key})
        elif change in ("child_queue", "root_queue"):
            root = change == "root_queue"
            job = LftpJobStatus(3, LftpJobStatus.Type.MIRROR if root else LftpJobStatus.Type.PGET,
                                LftpJobStatus.State.QUEUED, "finished" if root else "finished/volume/leaf.zip", "")
            job.path_pair_id = "one"
            builder.set_lftp_statuses([job])
        elif change == "active":
            builder.set_active_files([folder(2)])
        elif change == "staging":
            leaf(local).is_staging = True
        elif change == "collision":
            leaf(local).has_staging_collision = True
        result, reused = _render(builder, cut)
        if warm:
            assert reused == (2 if change in ("none", "other_pair") else 0)
        return result, builder.unknown_local_path_pair_ids_snapshot()

    assert run(True) == run(False)


@pytest.mark.parametrize("change", ["local_gap", "lossy_remote", "sidecar", "zero_generation", "stale_scope"])
def test_unresolved_pair_refuses_uncertain_sources_even_on_the_next_build(change):
    builder = ModelBuilder(publish_rendered_roots=False)
    local, remote = folder(), folder()
    cut = _cut()
    if change == "local_gap":
        local.add_child(SystemFile("extra", 0, True).copy(incomplete=True))
    elif change == "lossy_remote":
        leaf(remote).name_lossy = True
    elif change == "sidecar":
        leaf(local).status_sidecar_ready = True
    elif change == "zero_generation":
        cut["local_scan_generation"] = 0
    else:
        cut["local_scan_scope_tokens"] = {"one": ("session", 9, 9)}
    builder.set_local_files([local])
    builder.set_remote_files([remote])
    builder.set_unknown_local_path_pair_ids({"one"})
    first, _ = _render(builder, cut)
    second, reused = _render(builder, cut)
    assert first == second and not reused


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
def test_partial_pair_can_reuse_siblings_without_changing_reconciliation(tmp_path, monkeypatch):
    monkeypatch.setattr("tests.unittests.test_controller.test_private_copy_controller_isolation.ModelBuilder",
                        partial(ModelBuilder, publish_rendered_roots=False))
    with _controller(tmp_path, tmp_path / "final") as (controller, scan):
        local = tmp_path / "final" / "one"
        remote = tmp_path / "one" / "remote"
        for directory in (local, remote):
            (directory / "finished").mkdir()
            (directory / "finished" / "leaf").write_bytes(b"fixture")
        # Both published sources exist before either side loses the pair.
        scan()
        assert controller.scans.reconciled("one")
        assert controller._Controller__model.get_file(identity()).complete_local_coverage
        with _denied(local / "missing"), _denied(remote / "missing"):
            scan()
            builder = controller._Controller__model_builder
            controller._Controller__persist.downloaded_file_names.add(identity("leaf"))
            controller._Controller__updater.sync_persist_to_all_builders()
            for _ in range(3):
                builder.request_rebuild()
                event = {"cached_route": "full", "cached_start_ns": "1"}
                with render_costs.measure(event):
                    controller.process()
                assert controller.scans.reconciled("two") and not controller.scans.reconciled("one")
                assert builder.unknown_local_path_pair_ids_snapshot() == {"one"}
                assert controller._Controller__model.get_file(identity()).complete_local_coverage
            assert event["render_reused_children"] == 1
            entry = builder._ModelBuilder__local_folders._entries[identity()]
            assert not entry.inputs.scoped and not entry.inputs.refresh.remote_ready
            assert entry.inputs.refresh.generation == controller._Controller__local_scan_process.generation
            assert not controller._Controller__lftp.queue.called
