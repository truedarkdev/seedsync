"""Child placement decisions need neither a controller nor a running scanner."""

from unittest.mock import Mock, call

from controller.child_finalization import ChildFinalizationCandidate
from controller.child_placement import ChildPlacementSource
from controller.child_reconciliation import ChildCandidates, ChildReconciliation
from model import ModelFile


def child(pair, name):
    return ChildFinalizationCandidate.from_root_id(ModelFile.build_file_id("folder", pair), name)


def proof(*_):
    return ChildPlacementSource((1, 2), (3, 4), 5, (6, 7))


def admit(owner, candidate, **kwargs):
    def finalize(root, leaf, pair, **options):
        assert (root, leaf, pair) == (candidate.root_name, candidate.relative_path, candidate.path_pair_id)
        return options

    return owner.admit(candidate, finalize, local=kwargs.get("local", True), remote=kwargs.get("remote", True),
                       active=kwargs.get("active", False), resume=kwargs.get("resume"))


def test_equal_names_in_different_pairs_hold_separate_batches():
    tokens = {pair: (("local", 1), ("remote", 1)) for pair in ("left", "right")}
    request = Mock()
    owner = ChildReconciliation(tokens.get, request)
    first, second, peer, other = (child(pair, name) for pair in tokens for name in ("one", "two"))
    owner.prepare(tokens.keys(), (first, second, peer, other), set(), proof)
    left = admit(owner, first).place()
    right = admit(owner, peer).place()
    assert left["defer_completed_scan"]() and right["defer_completed_scan"]()
    assert admit(owner, first).place is None
    tokens["left"] = (("local", 1), ("remote", 2))
    assert not left["batch_authority_current"]()
    assert right["batch_authority_current"]()
    owner.begin_update(tokens.keys())
    assert request.call_args_list == [call("left")]
    assert admit(owner, second).place is None
    assert not admit(owner, other).place()["defer_completed_scan"]()
    assert not right["batch_authority_current"]()
    assert owner.next_deadline() is None
    owner.begin_update(tokens.keys())
    request.assert_called_once_with("left")


def test_late_callback_cannot_defer_a_scan_for_a_replaced_batch():
    pair = "pair"
    candidates = child(pair, "one"), child(pair, "two")
    owner = ChildReconciliation(lambda _: (("local", 1), ("remote", 1)), Mock())
    owner.prepare({pair}, candidates, set(), proof)
    old = admit(owner, candidates[0]).place()
    owner.begin_update(set())
    owner.prepare({pair}, candidates, set(), proof)
    assert not old["batch_authority_current"]()
    assert not old["defer_completed_scan"]()
    current = admit(owner, candidates[0]).place()
    assert current["batch_authority_current"]()
    assert current["defer_completed_scan"]()


def test_explicit_resume_needs_remote_authority_and_never_joins_the_batch():
    owner = ChildReconciliation(lambda _: (("local", 1), ("remote", 1)), Mock())
    candidate = child("left", "one")
    owner.prepare({"left"}, (candidate, child("left", "two")), set(), proof)
    resume = Mock(return_value=True)
    assert admit(owner, candidate, local=False, remote=False, resume=resume).place is None
    assert admit(owner, candidate, active=True, resume=resume).place is None
    resume.assert_not_called()
    assert admit(owner, candidate, local=False, resume=resume).place() == {}
    resume.assert_called_once_with("folder", "folder/one", "left")
    resume.side_effect = RuntimeError("no current evidence")
    assert admit(owner, candidate, local=False, resume=resume).place is None


def test_discovery_failure_cannot_prune_retry_ownership():
    owner = ChildReconciliation(lambda _: None, Mock())
    prune, finalize = Mock(), Mock()
    def dispatch(discover):
        owner.dispatch(ChildCandidates.read(discover, []), finalize, pairs={"a"}, proof=None,
                       reconciled=lambda _: (True, True), resume=None, prune=prune, stopped=None, trace=Mock())

    dispatch(Mock(side_effect=OSError()))
    dispatch(lambda: [])
    prune.assert_not_called()
    finalize.assert_not_called()
    dispatch(lambda: ())
    prune.assert_called_once_with(set())


def test_each_leaf_rechecks_pair_after_prior_placement_and_skips_active_transfer():
    owner = ChildReconciliation(lambda _: None, Mock())
    seen, pairs = [], {"a", "b"}
    def place(root, path, pair):
        seen.append((root, path, pair))
        pairs.discard("a")
        if path == "first":
            raise OSError("test failure")

    keys = [(ModelFile.build_file_id("folder", pair), path) for pair, path in (
        ("a", "first"), ("a", "later"), ("b", "active"), ("b", "independent"),
    )]
    active = Mock(file_id=child("b", "active").file_id)
    candidates = ChildCandidates.read(lambda: tuple(keys), [active])
    owner.dispatch(candidates, place, pairs={"a", "b"}, proof=None,
                   reconciled=lambda pair: (pair in pairs, True), resume=None, prune=None, stopped=None, trace=Mock())
    assert seen == [("folder", "first", "a"), ("folder", "independent", "b")]
