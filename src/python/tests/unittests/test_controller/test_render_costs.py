"""Use the normal builder, with and without the first outstanding poll's timing."""

from unittest.mock import patch

import pytest

from controller import ModelBuilder, render_costs
from lftp import LftpJobStatus
from model import ModelDiffUtil, ModelFile
from system import SystemFile


def _folder(name, size, pair="one"):
    root = SystemFile(name, size, True)
    root.path_pair_id = pair
    root.add_child(SystemFile("leaf", size))
    return root


def _event():
    return {"cached_route": "full", "cached_start_ns": "1"}


@pytest.mark.parametrize("mode", ["measured", "no_poll", "pair", "no_start", "clock_failure"])
def test_costs_cover_disjoint_roots_without_changing_their_render(mode):
    builder = ModelBuilder(publish_rendered_roots=False)
    local = [_folder("pair", 8), _folder("local", 9, "two"), _folder("short", 5)]
    remote = [_folder("pair", 8), _folder("remote", 7), _folder("short", 8), _folder("running", 7)]
    builder.set_local_files(local)
    builder.set_remote_files(remote)
    status = LftpJobStatus(2, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "running", "")
    status.path_pair_id = "one"
    status.total_transfer_state = LftpJobStatus.TransferState(2, 7, 28, 1, 5)
    builder.set_lftp_statuses([status])
    initial = builder.build_model()
    builder.request_rebuild()
    event = _event()
    if mode == "pair":
        event["cached_route"] = "pair"
    elif mode == "no_start":
        del event["cached_start_ns"]
    with patch.object(render_costs, "thread_time_ns", wraps=render_costs.thread_time_ns) as clock:
        if mode == "clock_failure":
            clock.side_effect = [1, 2, RuntimeError("timer offline")]
        with render_costs.measure(None if mode == "no_poll" else event):
            candidate = builder.build_model()
        assert clock.called is (mode in ("measured", "clock_failure"))
    assert render_costs.current() is None
    assert not ModelDiffUtil.diff_models(initial, candidate)
    assert candidate.get_file(status.file_id).transferred_size == 2
    assert not candidate.get_file(ModelFile.build_file_id("short", "one")).complete_local_coverage
    if mode == "measured":
        assert event["render_detail"] == "complete"
        assert event["render_folder"] == 4 and event["render_local_hits"] == 1
        assert event["render_reused_children"] == event["render_local_hit_children"] == 1
        assert event["render_uncovered_children"] == event["render_paired_children"] == 1
        assert event["render_active_children"] == event["render_remote_children"] == 1
        assert event["render_ineligible_children"] == 2 and event["render_cold_children"] == 1
    elif mode == "clock_failure":
        assert event == dict(_event(), render_detail="unavailable")
    else:
        assert "render_detail" not in event


def test_cold_counts_follow_actual_invalidations_and_no_render_is_explicit():
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_local_files([_folder("covered", 8)])
    builder.set_remote_files([_folder("covered", 8)])
    builder.build_model()
    cached = _event()
    with render_costs.measure(cached):
        builder.build_model()
    assert cached == dict(_event(), render_detail="no_render")
    child = ModelFile.build_file_id("covered/leaf", "one")
    for reason, apply in (
        ("markers", lambda: builder.set_downloaded_timestamps({child: 5})),
        ("changing", lambda: builder.set_stopped_files({child})),
    ):
        event = _event()
        apply()
        builder.request_rebuild()
        with render_costs.measure(event):
            builder.build_model()
        assert event["render_" + reason + "_children"] == 1
        assert event["render_reused_children"] == 0


def test_failed_build_propagates_and_cannot_leave_a_profile_on_the_next_render():
    event = _event()
    with pytest.raises(RuntimeError, match="required render"):
        with render_costs.measure(event):
            raise RuntimeError("required render")
    assert event == dict(_event(), render_detail="unavailable")
    assert render_costs.current() is None
