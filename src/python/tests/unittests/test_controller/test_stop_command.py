from concurrent.futures import Future
from unittest.mock import Mock
from logging import getLogger

import pytest

from controller.command import Command
from controller.download_start_lifecycle import DownloadStartLifecycle
from controller.lftp_operation_settlement import LftpOperation
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from controller.queue_retry import DeferredQueueIntent
from controller.stop_command import (
    StopDispatch, StopLaunch, StopRefusal, StopRoute, idle_stop_confirmed, plan_stop,
)
from controller.stop_settlement import StopAdmission, StopRestore, StopSettlement
from lftp import LftpError, LftpJobStatusParserError
from model import ModelFile
from transfer import RcloneTransferError


@pytest.mark.parametrize("facts,expected,census_reads", [
    ({"deferred_queue": True, "pending_completion": True}, StopRoute.DEFERRED_QUEUE, (0, 0)),
    ({"pending_completion": True, "deletes": True}, StopRefusal.DELETE_PENDING, (1, 0)),
    ({"pending_completion": True, "idle": True}, StopRoute.PENDING_COMPLETION, (1, 1)),
    ({"pending_completion": True, "pending_dispatch": True, "idle": True}, StopRoute.TRANSFER, (1, 0)),
    ({"pending_dispatch": True}, StopRoute.TRANSFER, (0, 0)),
    ({"pending_completion": True}, StopRoute.TRANSFER, (1, 1)),
    ({"retry_stopped": True}, StopRoute.TRANSFER, (0, 0)),
    ({"active_scan_ready": True}, StopRefusal.NOT_ACTIVE, (0, 0)),
    ({"active": True}, StopRefusal.NOT_STOPPABLE, (0, 0)),
    ({"active": True, "active_scan_ready": True}, StopRoute.TRANSFER, (0, 0)),
    ({"active": True, "stoppable": True}, StopRoute.TRANSFER, (0, 0)),
    ({"saved": True, "retry_stopped": True}, StopRoute.SAVED_STARTUP, (1, 0)),
    ({"saved": True, "queued": True, "deletes": True}, StopRefusal.DELETE_PENDING, (1, 0)),
    ({"saved": True, "active": True}, StopRefusal.NOT_STOPPABLE, (0, 0)),
    ({"saved": True, "pending_dispatch": True}, StopRoute.TRANSFER, (0, 0)),
    ({"saved": True, "pending_completion": True}, StopRoute.TRANSFER, (1, 1)),
    ({"saved": True, "deferred_queue": True}, StopRoute.DEFERRED_QUEUE, (0, 0)),
    ({"saved": True, "leaf": True}, StopRefusal.NOT_ACTIVE, (0, 0)),
])
def test_plan_stop_orders_deferred_queue_completion_and_native_authority(facts, expected, census_reads):
    root = ModelFile("folder", not facts.get("leaf", False))
    if facts.get("active"):
        root.state = ModelFile.State.DOWNLOADING
    elif facts.get("queued"):
        root.state = ModelFile.State.QUEUED
    root.is_stoppable = facts.get("stoppable", False)
    deletion = Mock(return_value=facts.get("deletes", False))
    idle = Mock(return_value=facts.get("idle", False))
    saved_startup = Mock(return_value=facts.get("saved", False))

    assert plan_stop(
        root,
        pending_dispatch=facts.get("pending_dispatch", False),
        deferred_queue=facts.get("deferred_queue", False),
        pending_completion=facts.get("pending_completion", False),
        retry_stopped=facts.get("retry_stopped", False),
        active_scan_ready=facts.get("active_scan_ready", False),
        deletion_pending=deletion,
        idle_proven=idle,
        saved_startup=saved_startup,
    ) is expected
    assert (deletion.call_count, idle.call_count) == census_reads
    can_read_saved_startup = not any(facts.get(key) for key in
                                    ("active", "leaf", "deferred_queue", "pending_completion", "pending_dispatch"))
    assert saved_startup.call_count == int(can_read_saved_startup)


def test_idle_proof_requires_current_complete_native_inventory():
    assert idle_stop_confirmed(((), True, True, 7, None), 7, True)
    assert not idle_stop_confirmed(((), True, True, 6, None), 7, True)
    assert not idle_stop_confirmed(((), True, False, 7, None), 7, True)
    assert not idle_stop_confirmed(((), True, True, 7, None), 7, False)


@pytest.mark.parametrize(("asynchronous", "result", "expected"), [
    (True, True, StopDispatch("pending")),
    (True, False, StopDispatch("rejected", "executor_unavailable", "Transfer backend is shutting down", 503)),
    (False, True, StopDispatch("success")),
    (False, False, StopDispatch("rejected", "backend_rejected", "File 'target' could not be stopped", 409)),
    (True, LftpError("failed"), StopDispatch("error", "backend_error", "Transfer backend error: failed", 500)),
    (False, LftpJobStatusParserError("failed"),
     StopDispatch("error", "backend_error", "Transfer backend error: failed", 500)),
    (False, RcloneTransferError("failed"), StopDispatch("error", "backend_error", "Transfer backend error: failed", 500)),
])
def test_dispatch_stop_classifies_one_selected_effect(asynchronous, result, expected):
    file = ModelFile("target", True)
    file.path_pair_id = "selected"
    command = Command(Command.Action.STOP, file.name)
    launch = StopLaunch(command, file, StopRoute.TRANSFER, StopAdmission(False),
                        remote_path="/remote/target", local_path="/stage")
    stop = launch.claim(file.file_id, QueueDispatchRegistry(), DownloadStartLifecycle(), set(), set(), None)
    backend = Mock()
    submit = Mock() if asynchronous else None
    invoke = submit if asynchronous else backend.kill
    if isinstance(result, Exception):
        invoke.side_effect = result
    else:
        invoke.return_value = result
    assert launch.dispatch_kill(backend, stop, submit) == expected
    invoke.assert_called_once()
    if asynchronous:
        backend.kill.assert_not_called()
        assert submit.call_args.kwargs == {"stop": stop, "stop_poll_correlation": None}
        submit.call_args.args[0]()
    backend.kill.assert_called_once_with("target", path_pair_id="selected", remote_path="/remote/target", local_path="/stage")


def test_dispatch_stop_preserves_unexpected_backend_errors():
    file = ModelFile("target", False)
    launch = StopLaunch(Command(Command.Action.STOP, file.name), file, StopRoute.TRANSFER, StopAdmission(False))
    backend = Mock()
    backend.kill.side_effect = RuntimeError("backend unavailable")
    with pytest.raises(RuntimeError, match="backend unavailable"):
        launch.dispatch_kill(backend, StopSettlement([]), None)


@pytest.mark.parametrize("route", [StopRoute.TRANSFER, StopRoute.DEFERRED_QUEUE])
def test_stop_launch_claim_displaces_only_the_selected_transfer_that_it_can_stop(route):
    file = ModelFile("folder", True)
    file.path_pair_id = "selected"
    peer_id = ModelFile.build_file_id(file.name, "peer")
    pending = QueueDispatchRegistry()
    prior = PendingQueueDispatch(0.0, operation_sequence=pending.next_sequence(file.file_id))
    peer = PendingQueueDispatch(0.0, operation_sequence=pending.next_sequence(peer_id))
    pending.admit(file.file_id, prior)
    pending.admit(peer_id, peer)
    starts = DownloadStartLifecycle()
    starts.arm(file.file_id)
    starts.arm(peer_id)
    before = starts.snapshot(file.file_id)
    peer_before = starts.snapshot(peer_id)
    markers, stopped_in_turn = {peer_id}, set()
    command = Command(Command.Action.STOP, file.file_id)
    saved = file.file_id, ("source", "identity")
    prepared = StopAdmission(False, saved, predecessor_sequence=prior.operation_sequence)
    launch = StopLaunch(command, file, route, prepared).saved(retire_previous=False)

    stop = launch.claim(file.file_id, pending, starts, markers, stopped_in_turn, before)
    admission = stop.admission

    assert markers == {file.file_id, peer_id}
    assert stopped_in_turn == {file.file_id}
    assert admission.durable_folder_stop and admission.folder_resume == saved
    assert admission.download_start is before and admission.predecessor_sequence == prior.operation_sequence
    assert pending[peer_id] is peer and starts.snapshot(peer_id) is peer_before
    assert starts.snapshot(file.file_id).state == "suppressed"
    if route is StopRoute.TRANSFER:
        assert admission.dispatch is prior and file.file_id not in pending
    else:
        assert admission.dispatch is None and pending[file.file_id] is prior


@pytest.mark.parametrize("change", ["none", "refresh", "generation", "lifecycle"])
def test_deferred_stop_has_one_owner_for_duplicate_and_terminal_reply(change):
    file = ModelFile("target", True)
    file.path_pair_id = "selected"
    selected, peer = file.file_id, ModelFile.build_file_id(file.name, "peer")
    callback = Mock()
    command = Command(Command.Action.STOP, selected)
    command.add_callback(callback)
    deferred = DeferredQueueIntent(Command(Command.Action.QUEUE, selected), selected, file.path_pair_id)
    folder_resume = selected, ("source", "identity")
    launch = StopLaunch(command, file, StopRoute.DEFERRED_QUEUE, StopAdmission(False, folder_resume), deferred=deferred)
    edit = launch.restart_revocation()
    assert (edit.file_id, edit.identity, edit.stop) == (selected, None, (selected, True))
    assert launch.saved(retire_previous=False).restart_revocation() is None

    pending = QueueDispatchRegistry()
    stop = launch.claim(selected, pending, DownloadStartLifecycle(), set(), set(), None)
    assert launch.wait_for_cleanup(stop, 12, 1, 2) is deferred
    assert deferred.stop_settlement is stop
    assert not stop.expired(16.99)
    assert stop.expired(17)
    old_seq = pending.next_sequence(selected)
    stale = LftpOperation("stop", Future(), selected, old_seq, stop=StopSettlement([]))
    pending.next_sequence(selected)
    peer_stop = LftpOperation("stop", Future(), peer, pending.next_sequence(peer), stop=StopSettlement([]))
    assert StopSettlement.pending_for(selected, (peer_stop, stale), pending, stop) is stop
    joined = Mock()
    assert StopSettlement.admit_callbacks([joined], stop) == (None, [])

    callbacks, failure = stop.deferred_result(2 if change == "generation" else 1,
                                             3 if change == "lifecycle" else 2, change == "refresh")
    assert callbacks == [callback, joined]
    assert failure == (("Stop was superseded", 409) if change != "none" else None)
    assert StopSettlement.pending_for(selected, (peer_stop, stale), pending, stop) is None
    assert stop.take_callbacks() is None


def test_restart_restore_requires_the_original_sequence_marker_and_vacant_saved_slot():
    file = ModelFile("target", True)
    file.path_pair_id = "selected"
    selected, peer = file.file_id, ModelFile.build_file_id(file.name, "peer")
    pending = QueueDispatchRegistry()
    sequence = pending.next_sequence(selected)
    identity = ("source", "identity")
    admission = StopAdmission(False, (selected, identity), durable_folder_stop=True)
    stop = StopSettlement([], admission)
    restored = StopRestore.prepare(selected, sequence, stop, admission, ("Transfer backend is shutting down", 503))

    assert (restored.edit.file_id, restored.edit.identity, restored.edit.stop) == (selected, identity, (selected, False))
    assert restored.is_current(pending, {peer: identity}, {peer})
    assert not restored.is_current(pending, {selected: identity}, {peer})
    assert not restored.is_current(pending, {}, {selected})
    pending.next_sequence(selected)
    assert not restored.is_current(pending, {}, set())


def test_stop_completion_owns_one_terminal_result_even_if_callbacks_and_reporting_fail():
    first, peer = Mock(), Mock()
    first.on_failure.side_effect = OSError("callback unavailable")
    logger = Mock()
    logger.exception.side_effect = logger.warning.side_effect = OSError("logger unavailable")
    stop = StopSettlement([first, peer], pending_completion=True)

    def finalize():
        stop.settle(logger, False, "Reentrant duplicate", 409)
        raise OSError("failed to finish the completion record")

    stop.settle(logger, True, finalize_completion=finalize)
    stop.settle(logger, True)

    for callback in (first, peer):
        callback.on_failure.assert_called_once_with("Stop outcome could not be finalized", 500)
        callback.on_success.assert_not_called()
    logger.exception.assert_called_once()
    logger.warning.assert_called_once()


def test_stop_join_keeps_callbackless_native_owner_until_terminal_delivery():
    command = Command(Command.Action.STOP, "folder")
    callback = Mock()
    command.add_callback(callback)
    pending = QueueDispatchRegistry()
    stop = StopSettlement([])
    sequence = pending.next_sequence(command.filename)
    operation = Mock(file_id=command.filename, operation_sequence=sequence, stop=stop)
    logger = getLogger(__name__)
    assert not StopSettlement.join_pending(command, command.filename, (operation,), pending, None, logger)

    stop.settle(logger, True)
    stop.settle(logger, False, "stale")
    callback.on_success.assert_called_once_with()
    callback.on_failure.assert_not_called()


def test_deferred_stop_delivers_one_success_across_repeated_cleanup_receipts():
    stop = StopSettlement([], refresh_generation=2, lifecycle_epoch=1)
    clear = Mock()
    for _ in range(2):
        stop.finish_deferred("folder", 2, 1, False, object(), getLogger(__name__), Mock(), clear, None)
    clear.assert_called_once_with("folder")
