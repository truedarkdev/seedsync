from concurrent.futures import Future
from queue import Queue
from threading import Event, Lock
from unittest.mock import MagicMock, Mock, call

import pytest

from common.path_pair import PathPair
from controller.auxiliary_process import AuxiliaryStartReceipt, PendingAuxiliaryStarts
from controller.child_resume import ChildResumeOwner
from controller.collision_work import CollisionWork, RetryFirstClaim
from controller.command import Command
from controller.command_drain import CommandDrain, MIN_BATCH_SIZE
from controller.delete_ingress import DeleteAdmissions, DeleteAdmissionKind
from controller.pair_work import PairWork
from controller.path_pair_runtime import PathPairRelocation
from controller.queue_admission import StagingQueueGuard
from controller.queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry
from model import ModelFile


def _drain(incoming, lock, admissions, starts, read, writes=None, *, generation=None, placement=None, overlap=None):
    return CommandDrain(incoming, lock, admissions, starts, read, generation or Mock(return_value=1),
                        PairWork(), CollisionWork(Mock(), Mock()),
                        placement or Mock(return_value=False), overlap or Mock(return_value=False), writes)


def test_stop_arriving_during_batch_precedes_only_overlapping_starts():
    incoming = Queue()
    original = Command(Command.Action.QUEUE, "first")
    for _ in range(MIN_BATCH_SIZE):
        incoming.put(original)
    starts = PendingAuxiliaryStarts()
    worker = Mock()
    worker.dispatch.return_value = AuxiliaryStartReceipt(Mock(), Future())
    worker.started.return_value = True
    selected, peer = ModelFile("folder", True), ModelFile("folder", True)
    selected.path_pair_id, peer.path_pair_id = "one", "two"
    for file in selected, peer:
        starts.offer(Command(Command.Action.VALIDATE, file.file_id), file, worker, set(), Mock(), timeout=10)
    drain = _drain(incoming, Lock(), Mock(), starts, Mock())
    commands = drain.commands(Mock())
    for _ in range(MIN_BATCH_SIZE):
        assert next(commands) == (original, None)
    stop = Command(Command.Action.STOP, ModelFile.build_file_id("folder/child", "one"))
    incoming.put(stop)
    assert [file_id for _, file_id in commands] == [peer.file_id]
    assert starts.file_ids() == {selected.file_id}
    assert incoming.get_nowait() is stop


def test_finish_requeues_its_parked_delete_and_releases_only_its_active_delete():
    incoming, lock, admissions, starts = Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts()
    outer, inner = (_drain(incoming, lock, admissions, starts, Mock()) for _ in range(2))
    selected, parked, interrupted = (Command(Command.Action.DELETE_LOCAL, name)
                                      for name in ("selected", "parked", "interrupted"))
    for command in (selected, parked, interrupted):
        assert admissions.admit(command, command.filename, waiter_limit=3, backlog_limit=5).kind is DeleteAdmissionKind.ENQUEUE
    assert outer.claim(selected)
    assert inner.claim(parked)
    assert inner.claim(interrupted)
    assert admissions.park(parked, inner.deferred)

    inner.finish()

    assert admissions.matches(selected, selected.filename)
    assert not admissions.owns(interrupted)
    assert incoming.get_nowait() is parked
    assert admissions.claim(parked)
    outer.finish()
    assert not admissions.owns(selected)
    assert admissions.matches(parked, parked.filename)


def test_target_read_is_scoped_to_one_command_and_one_generation():
    incoming = Queue()
    command = Command(Command.Action.QUEUE, "requested")
    incoming.put(command)
    incoming.put(command)
    original, renewed, other = (ModelFile("folder", True) for _ in range(3))
    original.path_pair_id = renewed.path_pair_id = "selected"
    other.path_pair_id = "peer"
    read = Mock(side_effect=(original, renewed, other, None))
    generation = Mock(return_value=1)
    drain = _drain(incoming, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), read, generation=generation)

    commands = drain.commands(Mock())
    assert next(commands) == (command, None)
    assert drain.resolve_target() is original
    expected = original.file_id
    assert drain.resolve_target(exact=expected) is original
    original.path_pair_id = "changed"
    assert drain.resolve_target(exact=expected) is None
    generation.return_value = 2
    assert drain.resolve_target(exact=expected) is renewed
    generation.return_value = 3
    assert drain.resolve_target(exact=expected) is None
    assert read.call_args_list == [call("requested")] * 3
    assert next(commands) == (command, None)
    assert drain.resolve_target() is None
    assert drain.resolve_target() is None
    assert read.call_args_list == [call("requested")] * 4


def test_folder_write_parks_exact_stop_before_claiming_delete_and_reuses_peer_target():
    incoming = Queue()
    admissions = DeleteAdmissions()
    folder, peer = ModelFile("folder", True), ModelFile("folder", True)
    folder.path_pair_id, peer.path_pair_id = "selected", "peer"
    leaf = ModelFile("leaf.bin", False)
    leaf.path_pair_id = folder.path_pair_id
    folder.add_child(leaf)
    stop = Command(Command.Action.STOP, leaf.file_id)
    delete = Command(Command.Action.DELETE_LOCAL, peer.file_id)
    assert admissions.admit(delete, peer.file_id, waiter_limit=3, backlog_limit=5).kind is DeleteAdmissionKind.ENQUEUE
    incoming.put(stop)
    incoming.put(delete)
    read = Mock(side_effect=(leaf, peer))
    writes = MagicMock()
    writes.park.side_effect = lambda root, command, *, stop: root == folder.file_id and stop
    drain = _drain(incoming, Lock(), admissions, PendingAuxiliaryStarts(), read, writes)
    commands = drain.commands(Mock())

    assert next(commands) == (stop, None)
    assert not drain.claim(stop)
    assert next(commands) == (delete, None)
    assert drain.claim(delete)
    assert drain.bind_target(delete, ChildResumeOwner(), QueueDispatchRegistry()) == (peer, None)
    assert writes.park.call_args_list == [call(folder.file_id, stop, stop=True), call(peer.file_id, delete, stop=False)]
    assert read.call_args_list == [call(leaf.file_id), call(peer.file_id)]


def test_guarded_alias_preserves_child_resume_and_unresolved_request_still_revokes():
    pending = QueueDispatchRegistry()
    file = ModelFile("folder", True)
    file.path_pair_id = "selected"
    original = Command(Command.Action.QUEUE, file.file_id)
    guard = StagingQueueGuard(original, file, False, False, Mock(), 1, None, None)
    child_resume = Mock()
    dispatch = PendingQueueDispatch(0.0, file.full_path, file.path_pair_id, child_source=child_resume, queue_guard=guard)
    pending.admit(file.file_id, dispatch)

    alias = Command(Command.Action.QUEUE, file.name)
    missing = Command(Command.Action.QUEUE, "missing")
    startup = Command(Command.Action.QUEUE, "startup", origin="startup_recovery")
    incoming = Queue()
    for command in (alias, missing, startup):
        incoming.put(command)
    drain = _drain(incoming, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(side_effect=(file, None, None)))
    children = Mock(spec_set=ChildResumeOwner)
    commands = drain.commands(Mock())

    assert next(commands) == (alias, None)
    refused = ("This folder Queue is already awaiting transfer admission", 409)
    assert drain.guarded_queue(original.filename, pending) == refused
    assert drain.guarded_queue(alias.filename, pending) is None
    assert drain.bind_target(alias, children, pending) == (file, refused)
    assert not drain.work.dispatching
    children.revoke.assert_not_called()
    assert dispatch.child_source is child_resume

    assert next(commands) == (missing, None)
    bound, failure = drain.bind_target(missing, children, pending)
    assert (bound, failure) == (None, None)
    children.revoke.assert_called_once_with(pending, ("QUEUE", "missing", "missing"), None)
    assert drain.admit_selected(missing, bound, None, Mock(), refreshing=False,
                                runtime_error="Path pairs unavailable").failure == ("File 'missing' not found", 404)
    assert next(commands) == (startup, None)
    assert drain.bind_target(startup, children, pending) == (None, None)
    children.revoke.assert_called_once()


def test_target_binding_revokes_lexical_scope_if_interrupted_before_lookup():
    pending = QueueDispatchRegistry()
    command = Command(Command.Action.STOP, "folder")
    generation, children, logger = Mock(), Mock(spec_set=ChildResumeOwner), Mock()
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(), generation=generation)
    logger.info.side_effect = KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        drain.bind_target(command, children, pending, logger=logger)

    generation.assert_not_called()
    children.revoke.assert_called_once_with(pending, ("STOP", "folder", "folder"), None)


def test_selected_admission_parks_only_manual_folder_queue_before_claiming_work():
    file = ModelFile("same-name", True)
    placement, overlap, reject = Mock(return_value=False), Mock(return_value=False), Mock()
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(), placement=placement, overlap=overlap)
    manual = Command(Command.Action.QUEUE, file.file_id)
    auto = Command(Command.Action.QUEUE, file.file_id, origin="auto_queue")
    assert drain.admit_selected(manual, file, None, reject, refreshing=True).deferred
    assert drain.deferred == [manual]
    assert not drain.work.dispatching
    placement.assert_not_called()
    assert not drain.admit_selected(auto, file, None, reject, refreshing=True).deferred
    placement.assert_called_once_with(auto, file)
    overlap.assert_not_called()
    assert drain.work.dispatching == {file.file_id}
    drain.finish()
    assert not drain.work.dispatching
    assert drain.queue.get_nowait() is manual


def test_selected_admission_preserves_stop_custody_and_rejects_stale_auxiliary_resume():
    placement, overlap, reject = Mock(return_value=True), Mock(return_value=True), Mock()
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(), placement=placement, overlap=overlap)
    owner, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    owner.path_pair_id, peer.path_pair_id = "owner", "peer"
    preparation = Mock(intent=Mock(spec=RetryFirstClaim), cancelled=Event())
    preparation.intent.file_id = owner.file_id
    drain.collisions.preparation = preparation
    worker = Mock()
    worker.dispatch.return_value = AuxiliaryStartReceipt(Mock(), Future())
    known_start = Command(Command.Action.VALIDATE, owner.file_id)
    peer_start = Command(Command.Action.VALIDATE, peer.file_id)
    for command, file in ((known_start, owner), (peer_start, peer)):
        drain.starts.offer(command, file, worker, drain.work.dispatching, Mock(), timeout=10)
    exact = drain.admit_selected(Command(Command.Action.STOP, owner.file_id), owner, None, reject, refreshing=False)
    assert exact.failure is None and exact.cancel_retry_claim is preparation.cancelled
    assert not preparation.cancelled.is_set()
    reject.assert_called_once_with(known_start)
    assert drain.starts.file_ids() == {peer.file_id}
    placement.assert_not_called()
    overlap.assert_not_called()
    overlapping = drain.admit_selected(Command(Command.Action.STOP, peer.file_id), peer, None, reject, refreshing=False)
    assert overlapping.failure == ("Collision custody is still pending", 409)
    overlap.return_value = placement.return_value = False
    stale = drain.admit_selected(Command(Command.Action.VALIDATE, peer.file_id), peer, owner.file_id, reject, refreshing=False)
    assert stale.failure == ("Controller is busy", 503)
    assert drain.work.dispatching == {owner.file_id, peer.file_id}
    drain.finish()
    assert drain.work.dispatching == {peer.file_id}


def test_selected_admission_relocation_checks_placement_before_reserving_only_the_peer():
    placement, overlap, reject = Mock(side_effect=(True, False, False)), Mock(return_value=False), Mock()
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(), placement=placement, overlap=overlap)
    selected, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    selected.path_pair_id, peer.path_pair_id = "selected", "peer"
    pair = PathPair(id="selected", name="Selected", remote_path="/remote", local_path="/final", enabled=True, auto_queue=False)
    drain.work.reserve(pair, pair, PathPairRelocation("/final", "/alias", (1, 2)), set())
    queue = Command(Command.Action.QUEUE, selected.file_id)

    assert drain.admit_selected(queue, selected, None, reject, refreshing=False).failure == ("A child move is awaiting durable settlement", 409)
    assert drain.admit_selected(queue, selected, None, reject, refreshing=False).failure == ("Path pair relocation is in progress", 409)
    assert not drain.work.dispatching
    assert drain.admit_selected(Command(Command.Action.QUEUE, peer.file_id), peer, None, reject, refreshing=False).failure is None
    assert drain.work.dispatching == {peer.file_id}
    overlap.assert_not_called()
