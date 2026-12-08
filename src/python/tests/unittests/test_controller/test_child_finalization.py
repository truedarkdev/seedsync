"""Sibling-independent child selection without placement effects."""

import pytest

from controller.child_finalization import (
    ChildFinalizationAuthority, child_batch_candidates, child_finalization_authority,
    normalize_child_candidates,
)
from model import ModelFile


def test_child_candidates_keep_pair_and_legacy_identities_after_normalization():
    candidates = normalize_child_candidates((
        ('["pair-a", "root"]', "dir/child.bin"), ("invalid row",), None,
        ('["pair-b","root"]', "dir/child.bin"), ("legacy", "child.bin"),
        ('{"pair-a": 1, "root": 2}', "child.bin"),
    ))

    assert [candidate.file_id for candidate in candidates] == [
        ModelFile.build_file_id("root/dir/child.bin", "pair-a"),
        ModelFile.build_file_id("root/dir/child.bin", "pair-b"),
        "legacy/child.bin",
        '{"pair-a": 1, "root": 2}/child.bin',
    ]
    assert [candidate.path_pair_id for candidate in candidates] == ["pair-a", "pair-b", None, None]


def test_batch_selection_is_bounded_and_excludes_only_the_exact_active_leaf():
    candidates = normalize_child_candidates((
        ('["pair-a","root"]', "child.bin"),
        ('["pair-b","root"]', "child.bin"),
        ('["pair-b","root"]', "sibling.bin"),
        ('["pair-b","root"]', "third.bin"),
        ('["existing","root"]', "child.bin"),
        ("legacy", "child.bin"),
    ))

    assert child_batch_candidates(candidates, {candidates[0].file_id}, {"existing"}) == {
        "pair-b": [("root", "child.bin"), ("root", "sibling.bin")],
    }


@pytest.mark.parametrize(
    ("local", "remote", "resume", "active", "accepted", "reason"),
    [
        (True, True, False, False, True, "reconciled_both_sides"),
        (False, True, False, False, False, "local_unreconciled"),
        (False, True, True, False, True, "local_unreconciled"),
        (False, True, True, True, False, "active_leaf_transfer"),
        (True, False, True, False, False, "remote_unreconciled"),
        (False, False, False, True, False, "local_and_remote_unreconciled"),
    ],
)
def test_child_authority_preserves_active_leaf_veto_and_exact_resume_route(
        local, remote, resume, active, accepted, reason,
):
    assert child_finalization_authority(
        local=local, remote=remote, retired_resume=resume, active_leaf=active,
    ) == ChildFinalizationAuthority(accepted, reason)
