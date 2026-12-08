from controller.delete_ingress import DeleteAdmissionKind, PendingDelete, decide_delete_admission


def _admit(pending=None, backlog=0, *, waiters=1, origin="manual", remote=True):
    return decide_delete_admission(
        pending, backlog, waiters=waiters, origin=origin, remote=remote, waiter_limit=8, backlog_limit=16,
    )


def test_unique_delete_uses_the_backlog_limit():
    assert _admit(backlog=15).kind is DeleteAdmissionKind.ENQUEUE
    full = _admit(backlog=16)
    assert (full.kind, full.count, full.limit) == (DeleteAdmissionKind.BACKLOG_FULL, 16, 16)


def test_duplicate_uses_waiter_limit_before_backlog_and_promotion():
    accepted = _admit(PendingDelete(7, "auto_queue"), backlog=16)
    assert (accepted.kind, accepted.count, accepted.promote_origin) == (DeleteAdmissionKind.COALESCE, 8, True)

    denied = _admit(PendingDelete(7, "auto_queue"), backlog=16, waiters=2)
    assert (denied.kind, denied.count, denied.limit) == (DeleteAdmissionKind.WAITERS_FULL, 7, 8)
    assert not denied.promote_origin


def test_promotion_is_only_from_auto_queue_to_a_non_auto_remote_delete():
    assert not _admit(PendingDelete(0, "manual"), origin="auto_queue").promote_origin
    assert not _admit(PendingDelete(0, "auto_queue"), origin="auto_queue").promote_origin
    assert not _admit(PendingDelete(0, "auto_queue"), remote=False).promote_origin
    assert _admit(PendingDelete(0, "auto_queue"), waiters=0).promote_origin
