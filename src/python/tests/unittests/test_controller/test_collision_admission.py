from threading import RLock
from unittest.mock import Mock

import pytest

from controller.collision_admission import CollisionAdmission
from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation
from model import Model, ModelFile


@pytest.mark.parametrize("trace_mode", ["off", "enabled", "failed"])
@pytest.mark.parametrize("held", ["cached", "stopped", "busy", "limit", "peer", "comparison", "eligible"])
def test_cached_rebuild_and_candidate_placement_check_their_own_authority(trace_mode, held):
    model = Model()
    file = ModelFile("sample", False)
    file.path_pair_id = "one"
    model.add_file(file)
    key = file.file_id
    trace = Mock()
    trace.enabled.return_value = trace_mode != "off"
    if trace_mode == "failed":
        trace.record.side_effect = RuntimeError()
    poll = LftpStatusIntake("cached_retry" if held == "cached" else "fresh_healthy", [],
                            LftpStatusObservation("healthy", []))
    decision = CollisionAdmission({key} if held == "busy" else set(), {key: 3 if held == "limit" else 0},
                                  3, lambda *_: held == "stopped", poll, True, True, trace)
    assert decision.needs_rebuild(lambda: {key}, model, RLock()) == (held in {"eligible", "comparison", "peer"})
    parked = []
    decision.park(model, {key}, {key, "unknown"}, selected=lambda _: held != "peer",
                  comparing=lambda *_: held == "comparison", apply=parked.append)
    assert parked == ([file] if held == "eligible" else [])
    if trace_mode == "off":
        trace.record.assert_not_called()
    else:
        assert 1 <= trace.record.call_count <= 16
