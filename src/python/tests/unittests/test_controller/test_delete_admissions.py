from logging import getLogger
from unittest.mock import Mock

from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from controller.command import Command
from controller.command_cleanup import DeleteCommand
from controller.delete_ingress import DeleteAdmissionKind, DeleteAdmissions


def _command(file_id, action=Command.Action.DELETE_LOCAL, origin="manual"):
    return Command(action, file_id, origin=origin)


def _admit(owner, command, backlog=16):
    return owner.admit(
        command, command.delete_identity,
        waiter_limit=2, backlog_limit=backlog,
    ).kind


def test_dispatch_retains_exact_waiters_without_charging_the_fifo_backlog():
    owner = DeleteAdmissions()
    current = _command('["left","same"]')
    peer = _command('["right","same"]')
    alternate = _command(current.delete_identity, Command.Action.DELETE_REMOTE)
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
    assert owner.native_for("selected", Command.Action.DELETE_LOCAL) == (process,)
    owner.retire_process(process)
    owner.release(selected)
    assert owner.pending("selected", Command.Action.DELETE_LOCAL)
    assert owner.claim(follower)
    owner.release(follower)
    assert not owner.pending("selected", Command.Action.DELETE_LOCAL)


@pytest.mark.parametrize("running", [False, True])
def test_proof_ready_and_cancelled_leases_keep_retry_order_and_exact_ownership(running):
    owner = DeleteAdmissions()
    first, second = _command("first"), _command("second")
    for command in (first, second):
        assert _admit(owner, command) is DeleteAdmissionKind.ENQUEUE
        assert owner.claim(command)
        command.local_delete_preparation = SimpleNamespace(future=Future(), file_id=command.delete_identity)
    pending = first.local_delete_preparation.future
    if running:
        assert pending.set_running_or_notify_cancel()
    owner.park(second)
    owner.park(first)
    assert owner.parked_commands() == (second, first)
    second.local_delete_preparation.future.set_result(None)
    assert [command for command, _ in owner.take_proofs(resume=True)] == [second]
    assert owner.claim(second)
    assert [command for command, _ in owner.take_proofs(resume=False)] == [first]
    if running:
        assert owner.proof_count() == 1
        pending.set_result(None)
    else:
        assert pending.cancelled()
    assert owner.proof_count() == 0
    assert owner.take_proofs(resume=True) == ()
    assert not owner.claim(first)
    assert owner.pending("second", Command.Action.DELETE_LOCAL)


def test_alias_cannot_inherit_another_target_even_after_its_lease_is_released():
    owner = DeleteAdmissions()
    current, alias = _command('["pair","selected"]'), _command("selected")
    assert _admit(owner, current) is DeleteAdmissionKind.ENQUEUE
    assert _admit(owner, alias) is DeleteAdmissionKind.ENQUEUE
    assert not owner.matches(_command(alias.delete_identity), current.delete_identity)
    assert owner.claim(alias)
    assert not owner.matches(alias, current.delete_identity)
    owner.release(current)
    assert not owner.matches(alias, current.delete_identity)
    assert owner.matches(alias, alias.delete_identity)
    assert owner.pending("selected", Command.Action.DELETE_LOCAL)
    assert not owner.pending(current.delete_identity, Command.Action.DELETE_LOCAL)
    owner.release(alias, dispatch_only=True)
    assert not owner.pending("selected", Command.Action.DELETE_LOCAL)
    assert not owner.pending(current.delete_identity, Command.Action.DELETE_LOCAL)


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
    assert admissions.native_for("selected", Command.Action.DELETE_LOCAL) == (process,)
    admissions.retire_process(process)
    assert admissions.claim(manual)


def test_manual_delete_promotes_only_an_automatic_remote_request():
    for action in (Command.Action.DELETE_REMOTE, Command.Action.DELETE_LOCAL):
        owner = DeleteAdmissions()
        automatic = _command("selected", action, origin="auto_queue")
        token = automatic.lifecycle_token = object()
        assert _admit(owner, automatic) is DeleteAdmissionKind.ENQUEUE
        assert _admit(owner, _command("selected", action)) is DeleteAdmissionKind.COALESCE
        if action is Command.Action.DELETE_REMOTE:
            assert automatic.origin == "manual"
            assert automatic.lifecycle_token is None
        else:
            assert automatic.origin == "auto_queue"
            assert automatic.lifecycle_token is token


def test_refused_delete_joins_remaining_direct_waiter_after_callback_failure(tmp_path):
    from controller.command_reply import CommandReply
    from model import ModelFile

    source = tmp_path / "folder"
    source.mkdir()
    selected = source / "retained.bin"
    selected.write_bytes(b"selected")
    file = ModelFile("folder", True)
    command = Command(Command.Action.DELETE_LOCAL, file.file_id)
    first, second = Mock(), Mock()
    first.on_failure.side_effect = OSError("callback failed")
    command.add_callback(first)
    command.add_callback(second)
    processes, lock = Mock(), Mock()
    record = Mock(side_effect=OSError("trace failed"))
    logger = getLogger(__name__)

    def reject(command, message, status, file):
        CommandReply(message, status).reject_dispatch(command, file, logger, record)

    delete = DeleteCommand(command, file, processes, lock, [], logger, reject)
    revoke, advance = Mock(), Mock()
    assert not delete.reserve_worker(None, revoke, advance)
    assert selected.read_bytes() == b"selected"
    processes.defer_delete_worker.assert_not_called()
    revoke.assert_not_called()
    advance.assert_not_called()
    for callback in (first, second):
        callback.on_failure.assert_called_once_with("Delete target could not be verified", 409)
        callback.on_success.assert_not_called()
