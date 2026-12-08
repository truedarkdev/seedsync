"""Verify that the claim worker's native proof stays bound to its directory."""

import logging
import os

import pytest

from controller.collision_claim import begin_comparison
from controller.retry_collision_admission import RetryCollisionAdmission, RetryCollisionPaths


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
