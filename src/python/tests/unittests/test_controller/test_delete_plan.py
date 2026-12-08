import os
from pathlib import Path

import pytest

from controller.delete.delete_plan import (
    LocalDeleteMode, LocalDeleteProof, LocalDeleteScope, locate_local_delete_targets, plan_local_delete,
)
from controller.delete.delete_process import DeleteLocalProcess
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

    targets = locate_local_delete_targets(
        str(final), str(stage), "folder/payload", False,
    )
    assert targets == ((str(final), "folder/payload"), ((str(stage), "folder/payload.lftp", False),), 2)
    plan = plan_local_delete(*targets, (str(staged_payload), str(sidecar)), str(stage),
                             modeled_local=False, move_failed=True)
    assert plan.mode is LocalDeleteMode.WORKER
    assert plan.delete_primary and not plan.requires_absence_proof
    assert plan.artifact_paths == (str(sidecar),)


def test_shared_physical_root_stays_a_single_target(tmp_path):
    path = tmp_path / "payload"
    path.write_bytes(b"abc")
    owned = locate_local_delete_targets(str(tmp_path), str(tmp_path), "payload", False)
    assert owned == ((str(tmp_path), "payload"), (), 1)


def test_rejected_shape_never_selects_an_absent_final_target(tmp_path):
    (tmp_path / "folder").mkdir()
    with pytest.raises(LftpError, match="target type or root is unsafe"):
        locate_local_delete_targets(str(tmp_path), None, "folder", False)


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
    targets = locate_local_delete_targets(str(tmp_path), None, "missing", False)
    assert targets.primary == (str(tmp_path), "missing")
    artifact = (os.path.join(str(tmp_path), "missing.lftp-pget-status"),) if has_artifact else ()
    plan = plan_local_delete(*targets, artifact, str(tmp_path), modeled_local=modeled_local, move_failed=move_failed)
    assert (plan.mode, plan.delete_primary, plan.requires_absence_proof) == (mode, delete, proof)
    assert plan.artifact_paths == artifact


def test_native_delete_rechecks_both_roots_before_mutating_a_replaced_selection(tmp_path):
    final = tmp_path / "final"
    stage = tmp_path / "stage"
    final.mkdir()
    stage.mkdir()
    (final / "payload").write_bytes(b"final")
    (stage / "payload.lftp").write_bytes(b"staged")
    (stage / "payload.lftp.lftp-pget-status").write_bytes(b"map")
    scope = LocalDeleteScope(str(final), str(stage), str(stage), "payload", False, True, False)
    plan = scope.prepare()
    replacement = stage / "replacement"
    replacement.write_bytes(b"later owner")
    replacement.replace(stage / "payload.lftp")
    process = DeleteLocalProcess(proof=LocalDeleteProof(scope, plan))
    try:
        with pytest.raises(OSError, match="could not be verified"):
            process.run_once()
    finally:
        process.close_queues()
    assert (final / "payload").read_bytes() == b"final"
    assert (stage / "payload.lftp").read_bytes() == b"later owner"
    assert (stage / "payload.lftp.lftp-pget-status").read_bytes() == b"map"


def test_auto_purge_removes_only_the_first_empty_location(tmp_path):
    final = tmp_path / "final"
    stage = tmp_path / "stage"
    final.mkdir()
    stage.mkdir()
    selected = final / "payload"
    selected.touch()
    staged = stage / "payload.lftp"
    staged.write_bytes(b"staged bytes")
    artifact = stage / "payload.lftp.lftp-pget-status"
    artifact.write_bytes(b"map")
    scope = LocalDeleteScope(str(final), str(stage), str(stage), "payload", False, True, False)
    plan = scope.prepare(auto_purge=True)
    assert plan.mode is LocalDeleteMode.AUTO_PURGE
    assert plan.primary_target == (str(final), "payload")
    process = DeleteLocalProcess(proof=LocalDeleteProof(scope, plan))
    try:
        process.run_once()
    finally:
        process.close_queues()
    assert not selected.exists()
    assert staged.read_bytes() == b"staged bytes"
    assert artifact.read_bytes() == b"map"


@pytest.mark.parametrize("change", ["write", "replace"])
def test_auto_purge_refuses_growth_or_a_new_zero_byte_leaf(tmp_path, change):
    selected = tmp_path / "payload"
    selected.touch()
    scope = LocalDeleteScope(str(tmp_path), None, None, "payload", False, True, False)
    plan = scope.prepare(auto_purge=True)
    if change == "write":
        selected.write_bytes(b"later bytes")
    else:
        other = tmp_path / "other"
        other.touch()
        other.replace(selected)
    process = DeleteLocalProcess(proof=LocalDeleteProof(scope, plan))
    try:
        with pytest.raises(OSError, match="could not be verified"):
            process.run_once()
    finally:
        process.close_queues()
    assert selected.read_bytes() == (b"later bytes" if change == "write" else b"")


def test_auto_purge_does_not_skip_nonempty_final_for_an_empty_stage_copy(tmp_path):
    stage = tmp_path / "stage"
    stage.mkdir()
    (tmp_path / "payload").write_bytes(b"complete")
    (stage / "payload.lftp").touch()
    scope = LocalDeleteScope(str(tmp_path), str(stage), str(stage), "payload", False, True, False)
    assert scope.prepare(auto_purge=True).mode is LocalDeleteMode.MISSING
