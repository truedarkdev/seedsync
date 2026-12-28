from unittest.mock import PropertyMock, patch

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import ModelBuilder
from controller.placement_completion import PreMoveStage
from controller.child_source_plan import ChildSourcePlan
from controller.effective_local_source import effective_local_covers_completion
from controller.file_state_policy import (
    LeafCompletion, RootCompletion, credit_independent_stage_placement, settle_root_completion,
)
from controller.root_render_evidence import RootCoverageObservation
from model import ModelFile
from web.serialize.serialize_model import SerializeModel
from system import SystemFile


def _directory(name, children=(), *, pair="selected", staged=False, size=None):
    if size is None:
        size = sum(child.size for child in children)
    root = SystemFile(name, size, is_dir=True, is_staging=staged)
    root.path_pair_id = pair
    for child in children:
        root.add_child(child)
    return root


def _leaf(name, size=6, *, staged=False):
    return SystemFile(name, size, is_staging=staged, mtime_ns=1_000_000_000)


def _observe(remote, local, active=None):
    plan = ChildSourcePlan(
        remote, local, root_path="release", pair_id="selected",
        active=active or {}, observe_coverage=True,
    )
    rows = list(plan)
    assert plan.coverage_observation is not None
    return plan.coverage_observation, rows


@pytest.mark.parametrize("change", ["none", "refreshing", "time", "size", "pair", "name", "collision", "removed"])
def test_old_stage_does_not_repeat_a_confirmed_file_move(change):
    source, staged, published = _leaf("item"), _leaf("item", staged=True), _leaf("item")
    if change == "size":
        published = _leaf("item", 7)
    if change == "time":
        published = SystemFile("item", 6, mtime_ns=2_000_000_000)
    if change == "name":
        published = _leaf("other")
    if change == "collision":
        published.has_staging_collision = True
    for node in (source, staged, published):
        node.path_pair_id = "one"
    if change == "pair":
        published.path_pair_id = "other"

    key = ModelFile.build_file_id("item", "one")
    builder = ModelBuilder()
    builder.set_remote_files([source])
    builder.set_local_files([staged])
    builder.set_downloaded_files({key})
    assert builder.build_model().get_file(key).final_move_pending
    builder.set_transient_final_sources({key: published})
    if change == "removed":
        builder.set_transient_final_sources({})
    if change == "refreshing":
        builder.set_unknown_local_path_pair_ids({"one"})

    row = builder.build_model().get_file(key)
    assert row.final_move_pending is (change not in ("none", "refreshing"))
    assert builder.get_local_source_root(key) is staged


@pytest.mark.parametrize("change", [
    "none", "removed", "collision", "different_pair", "different_time", "different_size",
    "sidecar", "unbound", "equal_snapshot", "equal_adoption",
    "stopped", "active", "new_stage", "replacement", "failed", "unmarked", "queued", "running",
])
def test_verified_regular_move_supersedes_only_its_own_empty_stage(change):
    from lftp import LftpJobStatus
    from model.file_record import model_file_record

    remote, staged, final = _leaf("item"), _leaf("item", 0, staged=True), _leaf("item")
    if change == "different_time":
        remote = SystemFile("item", 6, mtime_ns=3_000_000_000)
    if change == "different_size":
        remote = _leaf("item", 7)
    for node in (remote, staged, final):
        node.path_pair_id = "one"
    if change == "collision":
        staged.has_staging_collision = True
    if change == "different_pair":
        final.path_pair_id = "other"

    key = ModelFile.build_file_id("item", "one")
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([staged])
    builder.set_downloaded_files(set() if change == "unmarked" else {key})
    bound = {} if change == "unbound" else {key: PreMoveStage(staged)}
    builder.set_transient_final_sources({key: final}, pre_move_stages=bound)
    if change == "sidecar":
        staged.status_sidecar_ready = True
    if change in ("equal_snapshot", "equal_adoption"):
        assert builder.build_model().get_file(key).state == ModelFile.State.DOWNLOADED
        replacement = _leaf("item", 0, staged=True)
        replacement.path_pair_id = "one"
        assert replacement == staged and replacement is not staged
        if change == "equal_snapshot":
            builder.set_local_files([replacement])
        else:
            builder.adopt_local_root_scan_sources({key: (replacement, "session", 2)})
        staged = replacement
    if change == "removed":
        builder.set_transient_final_sources({})
    if change == "stopped":
        builder.set_stopped_files({key})
    if change == "failed":
        builder.set_move_failed_files({key})
    if change == "active":
        builder.set_active_files([staged])
    if change in ("queued", "running"):
        status = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State[change.upper()], "item", "")
        status.path_pair_id = "one"
        builder.set_lftp_statuses([status])
    if change in ("new_stage", "replacement"):
        staged = SystemFile("item", 0 if change == "new_stage" else 2,
                            is_staging=change == "new_stage", mtime_ns=4_000_000_000)
        staged.path_pair_id = "one"
        builder.set_local_files([staged])
        # Another publication must never rebind the first receipt.
        builder.set_transient_final_sources({key: final, "peer": _leaf("peer")}, pre_move_stages=bound)

    full = builder.build_model().get_file(key)
    progressive = builder.build_progressive_roots([staged], [remote], {"one"}).get_file(key)
    for row in (full, progressive):
        view = model_file_record(row)["view"]
        assert row.complete_local_coverage is (change == "none")
        assert (view["visible_status"] == "downloaded") is (change == "none")
        if change in ("queued", "running"):
            assert view["visible_status"] == ("queued" if change == "queued" else "downloading")
    assert builder.get_local_source_root(key) is staged
    assert not builder.has_complete_local_coverage(key)
    if change == "none":
        pair = builder.build_authoritative_pair_roots("one", [staged], [remote], set())
        assert pair.model.get_file(key).state == ModelFile.State.DOWNLOADED
        assert key not in pair.complete_local_coverage_file_ids


@pytest.mark.parametrize("change", [
    "none", "queued", "running", "new_snapshot", "replacement", "wrong_total", "wrong_kind", "unbound", "stopped",
])
def test_completed_pget_does_not_replay_a_retired_job_over_its_final_receipt(change):
    from lftp import LftpJobStatus
    from model.file_record import model_file_record

    remote, staged, final = _leaf("item", 100), _leaf("item", 97, staged=True), _leaf("item", 100)
    for node in (remote, staged, final):
        node.path_pair_id = "one"
    staged.status_sidecar_ready = True
    staged.status_sidecar_coverage = (97, 101 if change == "wrong_total" else 100)
    key = ModelFile.build_file_id("item", "one")
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([staged])

    def status(number, state):
        row = LftpJobStatus(number, LftpJobStatus.Type.PGET, state, "item", "")
        row.path_pair_id = "one"
        if state is LftpJobStatus.State.RUNNING:
            row.total_transfer_state = LftpJobStatus.TransferState(99, 100, 99, 4, 1)
        return row

    builder.set_lftp_statuses([status(1, LftpJobStatus.State.RUNNING)])
    assert builder.build_model().get_file(key).transferred_size == 99
    builder.set_lftp_statuses([])
    builder.evict_recent_live_transfer_snapshots_for_completed_file_ids(
        {key}, retired_job_identities={key: (1, "pget")},
    )
    builder.set_downloaded_files({key})
    builder.set_final_move_succeeded_files({key})
    job = None if change == "unbound" else (1, "get" if change == "wrong_kind" else "pget")
    builder.set_transient_final_sources({key: final}, pre_move_stages={key: PreMoveStage(staged, job)})
    if change == "replacement":
        staged = staged.copy()
        builder.set_local_files([staged])
    if change == "stopped":
        builder.set_stopped_files({key})
    if change == "queued":
        builder.set_lftp_statuses([status(2, LftpJobStatus.State.QUEUED)])
    if change in ("running", "new_snapshot"):
        builder.set_lftp_statuses([status(2, LftpJobStatus.State.RUNNING)])
        assert builder.build_model().get_file(key).state == ModelFile.State.DOWNLOADING
        if change == "new_snapshot":
            builder.set_lftp_statuses([])

    if change == "none":
        first = builder.build_progressive_roots([], [remote], {"one"}).get_file(key)
        assert first.state == ModelFile.State.DOWNLOADED and first.local_size == 100
        assert builder.recent_live_transfer_snapshot_identities({key}) == {key: (1, "pget")}
    row = builder.build_model().get_file(key)
    assert row.final_move_succeeded
    if change == "none":
        assert row.state == ModelFile.State.DOWNLOADED and row.transferred_size == row.local_size == 100
        assert row.downloading_speed is None and row.eta is None
        assert not builder.recent_live_transfer_snapshot_identities({key})
    else:
        assert model_file_record(row)["view"]["visible_status"] != "downloaded"
        if change == "new_snapshot":
            assert builder.recent_live_transfer_snapshot_identities({key}) == {key: (2, "pget")}
    assert not builder.has_complete_local_coverage(key)


def test_observation_uses_scan_coverage_and_never_credits_an_active_only_leaf():
    nested = _directory("nested", (_leaf("complete"),))
    remote = _directory("release", (nested,))
    local = _directory("release")
    active = _leaf("nested/complete", staged=True)
    view, rows = _observe(remote, local, {
        ModelFile.build_file_id("release/nested/complete", "selected"): active,
    })
    assert rows[-1].local is active
    assert (view.remote_leaves, view.covered_remote_leaves) == (1, 0)
    assert view.mixed_counts() == {"matched": 0, "missing": 1, "partial": 0, "extra_staging": 0, "collision": 0}
    assert not view.effective_tree_proof


def test_observation_distinguishes_staged_aggregate_from_presented_child_coverage():
    remote = _directory("release", (_directory("nested", (_leaf("complete"),)),))
    local = _directory("release", size=6, staged=True)
    view, _ = _observe(remote, local)
    assert view.effective_tree_proof == effective_local_covers_completion(remote, local) is True
    assert view.mixed_counts()["missing"] == 1
    assert view.covered_remote_leaves == 0


def test_observation_handles_matched_collision_and_unmatched_stage_without_mixing_them():
    remote = _directory("release", (_directory("nested", (_leaf("x"),)), _leaf("ready")))
    nested = _directory("nested", (_leaf("x"),))
    nested.has_staging_collision = True
    orphan = _directory("orphan", (_leaf("extra", staged=True),), staged=True)
    orphan.has_staging_collision = True
    local = _directory("release", (nested, _leaf("ready"), orphan))
    view, _ = _observe(remote, local)
    assert view.effective_tree_proof == effective_local_covers_completion(remote, local) is False
    assert (view.remote_leaves, view.covered_remote_leaves) == (2, 1)
    assert view.collision
    assert view.unmatched_staging == 1
    assert view.mixed_counts() == {"matched": 2, "missing": 0, "partial": 0, "extra_staging": 2, "collision": 1}


def test_root_completion_projection_keeps_final_completion_and_stage_placement_distinct():
    remote = _leaf("release")
    row = ModelFile("release", False)
    row.remote_size = 6
    row.state = ModelFile.State.DOWNLOADING
    row.transferred_size = 2
    row.downloading_speed = 3
    recent = pytest.fail
    completed = settle_root_completion(
        row, remote, _leaf("release"), LeafCompletion(None, True),
        has_status=True, has_retained_transfer=False, downloaded_marker=False,
        has_recent_transfer=recent,
    )
    assert completed.initial_state is ModelFile.State.DOWNLOADING
    assert completed.completion is RootCompletion.FINAL_DURING_DOWNLOAD
    assert completed.evict_live_transfer
    assert (row.state, row.transferred_size, row.download_progress, row.downloading_speed) == (
        ModelFile.State.DOWNLOADED, 6, 100, None,
    )
    assert not completed.mark_pending_placement(row, staged=False, independent=False)
    assert not row.final_move_pending

    directory = _directory("folder", (_leaf("ready"),))
    staging = _directory("folder", (_leaf("ready", staged=True),), staged=True)
    pending = ModelFile("folder", True)
    pending.remote_size = directory.size
    pending.complete_local_coverage = True
    pending.state = ModelFile.State.DEFAULT
    completion = settle_root_completion(
        pending, directory, staging, LeafCompletion(False, True),
        has_status=False, has_retained_transfer=False, downloaded_marker=False,
        has_recent_transfer=recent,
    )
    assert completion.completion is RootCompletion.SCAN_ONLY_STAGE
    assert not completion.mark_pending_placement(pending, staged=True, independent=False)
    assert pending.final_move_pending
    assert pending.state is ModelFile.State.DOWNLOADED


def test_stage_placement_does_not_read_proof_for_a_stopped_or_blocked_row():
    remote = _directory("folder", (_leaf("ready"),))
    row = ModelFile("folder", True)
    row.remote_size = remote.size
    row.complete_local_coverage = True
    row.state = ModelFile.State.DEFAULT
    assert not credit_independent_stage_placement(
        row, remote, staged=True, placement_blocked=True, verify_stage=pytest.fail,
    )
    row.explicitly_stopped = True
    assert not credit_independent_stage_placement(
        row, remote, staged=True, placement_blocked=False, verify_stage=pytest.fail,
    )
    row.explicitly_stopped = False
    assert credit_independent_stage_placement(
        row, remote, staged=True, placement_blocked=False, verify_stage=lambda: True,
    )
    assert row.transferred_size == 6 and row.download_progress == 100
    assert row.state is ModelFile.State.DEFAULT


def _selected_render_inputs():
    def remote(pair):
        return _directory("release", (_directory("nested", (_leaf("media"),), pair=pair),), pair=pair)

    def local(pair, size):
        return _directory("release", (_directory("nested", (_leaf("media", size, staged=True),), pair=pair),),
                          pair=pair, staged=True)

    return remote, local


@pytest.mark.parametrize("trace_mode", ["off", "enabled", "sink_failure", "projection_failure"])
def test_scoped_partial_render_matches_full_render_with_same_named_stopped_peer(trace_mode):
    remote, local = _selected_render_inputs()
    selected, peer = ModelFile.build_file_id("release", "selected"), ModelFile.build_file_id("release", "peer")

    class FailingSink:
        def is_effectively_enabled(self, category, level="info"):
            return category in ("model.mixed_root", "queue.exclusion")

        def record(self, *args, **kwargs):
            raise RuntimeError("trace transport failure")

    def build(local_size):
        builder = ModelBuilder()
        builder.set_remote_files([remote("selected"), remote("peer")])
        builder.set_local_files([local("selected", local_size), local("peer", 3)])
        builder.set_stopped_files({peer})
        if trace_mode == "sink_failure":
            builder.set_stop_resume_trace_breadcrumb(FailingSink())
        elif trace_mode != "off":
            collector = BreadcrumbTraceCollector(
                lambda: True, policy={"default": "off", "rules": {
                    "model.mixed_root": "info", "queue.exclusion": "info",
                }},
            )
            builder.set_stop_resume_trace_breadcrumb(collector.create_emitter())
        return builder

    def compare():
        live = build(2)
        original = live.build_model()
        candidate = live.build_authoritative_pair_roots(
            "selected", [local("selected", 6)], [remote("selected")], set(),
        )
        assert candidate is not None
        full = build(6).build_model()
        serialize = SerializeModel._SerializeModel__model_file_to_json_dict
        actual = candidate.model.get_file(selected)
        assert serialize(actual) == serialize(full.get_file(selected))
        assert serialize(original.get_file(peer)) == serialize(full.get_file(peer))
        assert actual.final_move_pending
        assert original.get_file(peer).explicitly_stopped

    if trace_mode == "projection_failure":
        with patch.object(RootCoverageObservation, "effective_tree_proof", new_callable=PropertyMock,
                          side_effect=RuntimeError("root trace composition failed")):
            compare()
    else:
        compare()
