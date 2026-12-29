from contextlib import contextmanager
import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from controller.controller_persist import ControllerPersist
from controller.delete.delete_plan import (
    LocalDeleteMode, LocalDeleteProof, LocalDeleteScope, absent_repair_blocker, locate_local_delete_targets, plan_local_delete,
)
from controller.delete.delete_process import DeleteLocalProcess
from controller.lftp_status_intake import LftpStatusState
from lftp import LftpError
from model import ModelFile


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


@pytest.mark.parametrize("change", [None, "final", "sidecar", "refresh"])
def test_metadata_proof_only_joins_its_still_absent_saved_record(tmp_path, monkeypatch, change):
    final, stage, state = (tmp_path / name for name in ("final", "stage", "controller.json"))
    final.mkdir()
    stage.mkdir()
    scope = LocalDeleteScope(str(final), str(stage), str(stage), "target", False, False, True)
    proof = LocalDeleteProof(scope, scope.prepare())
    target, peer = ModelFile.build_file_id("target", "selected"), ModelFile.build_file_id("target", "peer")
    saved = ("a" * 64, "b" * 64)
    persist = ControllerPersist()
    persist.folder_resume_intents = {target: saved, peer: saved}
    persist.to_file(str(state))
    prepare = persist._prepare_file
    late = {"final": final / "target", "sidecar": stage / "target.lftp-pget-status"}.get(change)
    refresh_pending = False

    @contextmanager
    def prepare_state(path, serialize):
        nonlocal refresh_pending
        with prepare(path, serialize) as staged:
            if late is not None:
                late.write_bytes(b"later owner")
            refresh_pending = change == "refresh"
            yield staged

    monkeypatch.setattr(persist, "_prepare_file", prepare_state)
    failure = proof.authorize_metadata_repair(
        persist, str(state), (target, saved), authority_current=lambda: not refresh_pending, logger=Mock(),
    )
    expected = {peer: saved}
    if change is not None:
        expected[target] = saved
        assert failure == ("Delete Local target could not be verified", 409)
        if late is not None:
            assert late.read_bytes() == b"later owner"
    else:
        assert failure is None
    assert persist.folder_resume_intents == expected
    assert ControllerPersist.from_file(str(state)).folder_resume_intents == expected


def test_metadata_repair_uses_current_transfer_status_before_probing_path_owners():
    file = ModelFile("target", False)
    file.path_pair_id = "selected"
    file.remote_size = 100
    file.state = ModelFile.State.MOVE_FAILED
    status = LftpStatusState()
    scans_current, staging_busy, transfer_busy = Mock(return_value=True), Mock(return_value=False), Mock(return_value=True)
    cases = (
        ("Final move reset requires current transfer status", False, 0, 0),
        ("Final move reset is blocked by active transfer work", True, 1, 1),
    )
    for expected, idle, stage_reads, transfer_reads in cases:
        status.idle_authoritative = idle
        assert absent_repair_blocker(
            file, pair_enabled=True, terminal_failure=True, scans_current=scans_current,
            status=status, poll_healthy=True, staging_busy=staging_busy, transfer_busy=transfer_busy,
        ) == expected
        assert (staging_busy.call_count, transfer_busy.call_count) == (stage_reads, transfer_reads)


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


@pytest.mark.parametrize("change", ["growth", "replacement", "late_growth", "extra_target", "sidecar"])
def test_partial_mirror_cleanup_rechecks_selected_leaf_before_unlink(tmp_path, monkeypatch, change):
    final, stage = tmp_path / "final", tmp_path / "stage"
    for root in (final, stage):
        root.mkdir()
    selected, sibling = stage / "payload", stage / "other"
    selected.write_bytes(b"old")
    sibling.write_bytes(b"untouched")
    scope = LocalDeleteScope(str(final), str(stage), str(stage), "payload", False, True, False, partial_size=3)
    if change == "extra_target":
        (final / "payload").write_bytes(b"new")
    if change == "sidecar":
        (stage / "payload.lftp-pget-status").write_bytes(b"resume")
    if change in ("extra_target", "sidecar"):
        with pytest.raises(LftpError, match="could not be verified"):
            scope.prepare()
        return
    proof = LocalDeleteProof(scope, scope.prepare())
    if change == "replacement":
        replacement = stage / "new"
        replacement.write_bytes(b"new")
        replacement.replace(selected)
    elif change == "growth":
        selected.write_bytes(b"completed")
    else:
        recheck = LocalDeleteProof.recheck

        def finish_after_recheck(current):
            recheck(current)
            selected.write_bytes(b"completed")

        monkeypatch.setattr(LocalDeleteProof, "recheck", finish_after_recheck)
    before = selected.stat(), sibling.stat()
    process = DeleteLocalProcess(proof=proof)
    try:
        with pytest.raises(OSError, match="could not be verified|changed before deletion"):
            process.run_once()
    finally:
        process.close_queues()
    assert os.path.samestat(before[0], selected.stat()) and os.path.samestat(before[1], sibling.stat())
    assert selected.read_bytes() == (b"new" if change == "replacement" else b"completed")
    assert sibling.read_bytes() == b"untouched"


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
