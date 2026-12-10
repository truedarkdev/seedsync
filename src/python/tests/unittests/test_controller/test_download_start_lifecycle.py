from datetime import timedelta

from controller.download_start_lifecycle import DownloadStartLifecycle


def test_confirmation_compares_the_exact_candidate_after_stop_and_delete():
    owner = DownloadStartLifecycle()
    owner.arm("target", "pair")
    _, candidates = owner.confirmation_candidates(("target", "target"))
    candidate, = candidates
    owner.suppress("target")
    assert not owner.confirm(*candidate)
    owner.restore_stop(*candidate)
    assert owner.snapshot("target") is candidate[1]
    owner.reset_after_local_delete("target", "pair")
    owner.arm("target", "pair", is_resume=True, previously_downloaded=True)
    assert not owner.confirm(*candidate)
    _, candidates = owner.confirmation_candidates(("target",))
    successor, = candidates
    assert owner.confirm(*successor)
    assert not owner.confirm(*successor)


def test_queue_rollback_and_completion_keep_the_exact_legacy_transition():
    owner = DownloadStartLifecycle()
    owner.arm("target", "pair")
    eligible = owner.snapshot("target")
    owner.complete("target")
    assert owner.snapshot("target") is eligible
    owner.rollback_queue("target", eligible)
    assert owner.snapshot("target") is None
    owner.arm("target", "pair")
    owner.suppress("target")
    suppressed = owner.snapshot("target")
    owner.reset_after_local_delete("target", "pair")
    owner.rollback_queue("target", suppressed)
    assert owner.snapshot("target") is suppressed
    owner.complete("target")
    assert owner.snapshot("target") is None


def test_pruning_requires_fresh_authority_for_the_exact_pair():
    owner = DownloadStartLifecycle()
    owner.arm("target", "pair")
    owner.arm("peer", "other")
    target = owner.snapshot("target")
    owner.prune(target.transitioned_at - timedelta(seconds=1), {"pair"}, set(), set())
    assert owner.snapshot("target") is target
    owner.prune(target.transitioned_at, {"pair"}, set(), {"target"})
    assert owner.snapshot("target") is target
    owner.prune(target.transitioned_at, {"pair"}, set(), set())
    assert owner.snapshot("target") is None
    assert owner.snapshot("peer") is not None
