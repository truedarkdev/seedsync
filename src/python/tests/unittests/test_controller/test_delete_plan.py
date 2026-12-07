import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from controller import Controller
from controller.delete.delete_plan import LocalDeleteMode, locate_local_delete_targets, plan_local_delete
from lftp import LftpError


def test_delete_plan_selects_exact_final_and_staged_temporary_payload_without_counting_it_twice(tmp_path):
    final = tmp_path / "final"
    stage = tmp_path / "stage"
    for root in (final, stage):
        (root / "folder").mkdir(parents=True)
    (final / "folder" / "payload").write_bytes(b"abc")
    staged_payload = stage / "folder" / "payload.lftp"
    staged_payload.write_bytes(b"abc")
    sidecar = Path(str(staged_payload) + ".lftp-pget-status")
    sidecar.write_bytes(b"repairable map")

    fallback = Mock()
    targets = locate_local_delete_targets(
        str(final), str(stage), "folder/payload", False, Controller._Controller__safe_final_move_candidate, fallback,
    )
    assert targets == ((str(final), "folder/payload"), ((str(stage), "folder/payload.lftp", False),), 2)
    fallback.assert_not_called()
    plan = plan_local_delete(*targets, (str(staged_payload), str(sidecar)), str(stage),
                             modeled_local=False, move_failed=True)
    assert plan.mode is LocalDeleteMode.WORKER
    assert plan.delete_primary and not plan.requires_absence_proof
    assert plan.artifact_paths == (str(sidecar),)


def test_shared_physical_root_stays_a_single_target(tmp_path):
    path = tmp_path / "payload"
    path.write_bytes(b"abc")
    owned = locate_local_delete_targets(
        str(tmp_path), str(tmp_path), "payload", False, Controller._Controller__safe_final_move_candidate, Mock(),
    )
    assert owned == ((str(tmp_path), "payload"), (), 1)


def test_rejected_shape_never_reaches_fallback(tmp_path):
    (tmp_path / "folder").mkdir()
    fallback = Mock()
    with pytest.raises(LftpError, match="target type or root is unsafe"):
        locate_local_delete_targets(str(tmp_path), None, "folder", False,
                                    Controller._Controller__safe_final_move_candidate, fallback)
    fallback.assert_not_called()


@pytest.mark.parametrize("modeled_local,move_failed,has_artifact,mode,delete,proof", [
    (True, False, False, LocalDeleteMode.WORKER, True, False),
    (False, False, True, LocalDeleteMode.WORKER, False, False),
    (False, True, True, LocalDeleteMode.WORKER, False, True),
    (False, True, False, LocalDeleteMode.METADATA_REPAIR, False, True),
    (False, False, False, LocalDeleteMode.MISSING, False, False),
])
def test_absent_local_target_keeps_worker_and_metadata_repair_distinct(
        tmp_path, modeled_local, move_failed, has_artifact, mode, delete, proof,
):
    fallback = Mock(return_value=(str(tmp_path), "missing"))
    targets = locate_local_delete_targets(str(tmp_path), None, "missing", False,
                                          Controller._Controller__safe_final_move_candidate, fallback)
    fallback.assert_called_once_with()
    artifact = (os.path.join(str(tmp_path), "missing.lftp-pget-status"),) if has_artifact else ()
    plan = plan_local_delete(*targets, artifact, str(tmp_path), modeled_local=modeled_local, move_failed=move_failed)
    assert (plan.mode, plan.delete_primary, plan.requires_absence_proof) == (mode, delete, proof)
    assert plan.artifact_paths == artifact
