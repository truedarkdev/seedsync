from concurrent.futures import Future
from enum import Enum
from types import SimpleNamespace

from controller.delete_ingress import DeleteAdmissionKind, DeleteAdmissions


class Action(Enum):
    LOCAL = 1
    REMOTE = 2


def _command(file_id, action=Action.LOCAL, origin="manual"):
    return SimpleNamespace(
        action=action, delete_identity=file_id, origin=origin, callbacks=[],
        duplicate_waiter_count=0, lifecycle_token=None, local_delete_preparation=None, auto_purge=None,
    )


def _admit(owner, command, backlog=16):
    return owner.admit(
        command, command.delete_identity, remote=command.action is Action.REMOTE,
        waiter_limit=2, backlog_limit=backlog,
    ).kind


def test_dispatch_retains_exact_waiters_without_charging_the_fifo_backlog():
    owner = DeleteAdmissions()
    current = _command('["left","same"]')
    peer = _command('["right","same"]')
    alternate = _command(current.delete_identity, Action.REMOTE)
    duplicate = _command(current.delete_identity)
    duplicate.callbacks.append(object())
    assert _admit(owner, current, backlog=1) is DeleteAdmissionKind.ENQUEUE
    assert owner.claim(current)
    assert _admit(owner, duplicate, backlog=1) is DeleteAdmissionKind.COALESCE
    assert current.callbacks == duplicate.callbacks
    assert owner.file_ids() == {current.delete_identity}
    assert _admit(owner, peer, backlog=1) is DeleteAdmissionKind.ENQUEUE
    assert _admit(owner, alternate, backlog=1) is DeleteAdmissionKind.BACKLOG_FULL
    assert _admit(owner, alternate, backlog=2) is DeleteAdmissionKind.ENQUEUE
    assert owner.file_ids() == {current.delete_identity, peer.delete_identity}


def test_terminal_physical_owner_fences_until_disposal_without_stealing_a_new_waiter():
    owner = DeleteAdmissions()
    selected = _command("selected")
    assert _admit(owner, selected) is DeleteAdmissionKind.ENQUEUE
    assert owner.claim(selected)
    process = SimpleNamespace(command=selected, file_id="selected", accepts_callback_waiters=False)
    owner.bind_process(process)
    follower = _command("selected")
    assert _admit(owner, follower) is DeleteAdmissionKind.ENQUEUE
    duplicate = _command("selected")
    duplicate.callbacks.append(object())
    assert _admit(owner, duplicate) is DeleteAdmissionKind.COALESCE
    assert follower.callbacks == duplicate.callbacks
    assert selected.callbacks == []
    assert owner.native_for("selected", Action.LOCAL) == (process,)
    owner.retire_process(process)
    owner.release(selected)
    assert owner.pending("selected", Action.LOCAL)
    assert owner.claim(follower)
    owner.release(follower)
    assert not owner.pending("selected", Action.LOCAL)


def test_proof_ready_and_cancelled_leases_keep_retry_order_and_exact_ownership():
    owner = DeleteAdmissions()
    first, second = _command("first"), _command("second")
    for command in (first, second):
        assert _admit(owner, command) is DeleteAdmissionKind.ENQUEUE
        assert owner.claim(command)
        command.local_delete_preparation = SimpleNamespace(future=Future(), file_id=command.delete_identity)
    owner.park(second)
    owner.park(first)
    assert owner.parked_commands() == (second, first)
    second.local_delete_preparation.future.set_result(None)
    assert [command for command, _ in owner.take_proofs(resume=True)] == [second]
    assert owner.claim(second)
    assert [command for command, _ in owner.take_proofs(resume=False)] == [first]
    first.local_delete_preparation.future.set_result(None)
    assert owner.take_proofs(resume=True) == ()
    assert not owner.claim(first)
    assert owner.pending("second", Action.LOCAL)


def test_late_identity_binding_keeps_current_canonical_lease():
    owner = DeleteAdmissions()
    current, alias = _command('["pair","selected"]'), _command("selected")
    assert _admit(owner, current) is DeleteAdmissionKind.ENQUEUE
    assert _admit(owner, alias) is DeleteAdmissionKind.ENQUEUE
    assert not owner.bind_file(_command(alias.delete_identity), current.delete_identity)
    assert owner.claim(alias)
    assert not owner.bind_file(alias, current.delete_identity)
    owner.release(current)
    assert owner.bind_file(alias, current.delete_identity)
    assert not owner.pending("selected", Action.LOCAL)
    assert owner.pending(current.delete_identity, Action.LOCAL)
    owner.release_dispatches()
    assert not owner.pending(current.delete_identity, Action.LOCAL)


def test_manual_delete_supersedes_waiting_auto_purge_but_retains_a_running_proof_slot():
    admissions = DeleteAdmissions()
    automatic = _command("selected", origin="auto_purge")
    automatic.auto_purge = object()
    assert _admit(admissions, automatic) is DeleteAdmissionKind.ENQUEUE
    assert admissions.claim(automatic)
    held = Future()
    assert held.set_running_or_notify_cancel()
    automatic.local_delete_preparation = SimpleNamespace(future=held, file_id="selected")
    assert admissions.park(automatic)

    manual = _command("selected")
    assert _admit(admissions, manual) is DeleteAdmissionKind.ENQUEUE
    assert not admissions.owns(automatic)
    assert not admissions.park(automatic)
    assert admissions.claim(manual)
    assert admissions.proof_count() == 1
    held.set_result(None)
    assert admissions.proof_count() == 0
    assert admissions.take_proofs(resume=True) == ()


def test_manual_delete_waits_for_native_auto_purge_without_coalescing_its_callback():
    admissions = DeleteAdmissions()
    automatic = _command("selected", origin="auto_purge")
    automatic.auto_purge = object()
    assert _admit(admissions, automatic) is DeleteAdmissionKind.ENQUEUE
    assert admissions.claim(automatic)
    process = SimpleNamespace(command=automatic, file_id="selected", accepts_callback_waiters=True)
    admissions.bind_process(process)

    manual = _command("selected")
    manual.callbacks.append(object())
    assert _admit(admissions, manual) is DeleteAdmissionKind.ENQUEUE
    assert not automatic.callbacks
    assert admissions.native_for("selected", Action.LOCAL) == (process,)
    admissions.retire_process(process)
    assert admissions.claim(manual)
