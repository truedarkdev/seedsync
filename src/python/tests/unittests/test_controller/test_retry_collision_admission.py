"""Verify that the claim worker's native proof stays bound to its directory."""

import logging
import os
from concurrent.futures import Future
from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller
from controller.collision_claim import begin_comparison
from controller.retry_collision_admission import RetryCollisionAdmission, RetryCollisionPaths
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller


@pytest.mark.skipif(os.name != "posix", reason="requires native no-replace claim custody")
@pytest.mark.parametrize("changed", [
    None, "final-missing", "final-replaced", "private-replaced", "private-changed", "sidecar", "file-id",
])
def test_direct_retry_proof_requires_current_held_collision_custody(tmp_path, changed):
    controller = _fixture_controller(tmp_path)
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    controller._Controller__staging_path = str(stage)
    controller._Controller__legacy_local_path = str(final)
    controller._Controller__legacy_remote_path = '/synthetic-remote'
    source, destination = stage / "leaf", final / "leaf"
    for path in (source, destination):
        path.write_bytes(b"same bytes")
    file_id = "sibling" if changed == "file-id" else "leaf"
    claim = begin_comparison(str(source), str(destination), None, file_id, None, None, None,
                             logging.getLogger(__name__))
    comparison = Future()
    comparison.set_result(claim.compare(Event()))
    assert comparison.result()[0] == "equal"
    controller._collisions.claim = claim
    controller._collisions.comparison = comparison
    if changed == "final-missing":
        destination.unlink()
    elif changed in ("final-replaced", "private-replaced"):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"same bytes")
        os.replace(replacement, destination if changed == "final-replaced" else claim.private)
    elif changed == "private-changed":
        Path(claim.private).write_bytes(b"diff bytes")
    elif changed == "sidecar":
        Path(claim.sidecar).write_text("unrelated", encoding="utf-8")

    with patch.object(controller._Controller__model_builder, "get_staging_collision_relative_paths", return_value=("",)), \
            patch.object(controller._collisions, "settle_for_tree", wraps=controller._collisions.settle_for_tree) as settle:
        result = controller._Controller__move_from_staging("leaf", require_collision_proof=True)
    assert not source.exists()
    if changed is None:
        settle.assert_called_once_with(str(source), str(destination))
        assert result is Controller.MoveFromStagingResult.ALREADY_COMPLETED
        assert not Path(claim.private).exists()
        assert destination.read_bytes() == b"same bytes"
    else:
        settle.assert_not_called()
        assert result is Controller.MoveFromStagingResult.DEFERRED
        assert Path(claim.private).is_file()


@pytest.mark.skipif(os.name != "posix", reason="requires native no-replace claim custody")
def test_retry_collision_proof_rejects_replaced_stage_root(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    staged_leaf, final_leaf = stage / "payload.bin", final / "payload.bin"
    for path in (staged_leaf, final_leaf):
        path.write_bytes(b"fixture payload")

    claim = begin_comparison(
        str(staged_leaf), str(final_leaf), "pair", "target", None, None, None,
        logging.getLogger(__name__),
    )
    paths = RetryCollisionPaths.bind(str(stage), str(final), claim, "pair")
    assert paths is not None
    admission = RetryCollisionAdmission.capture(paths, ("payload.bin",))
    assert admission is not None
    witness = admission.inspect_retry_collision_admission(claim)
    assert witness is not None and witness.is_current(paths)

    moved = stage.rename(tmp_path / "formerly-staged")
    stage.mkdir()

    assert not witness.is_current(paths)
    assert (moved / os.path.basename(claim.private)).read_bytes() == b"fixture payload"
    assert final_leaf.read_bytes() == b"fixture payload"
