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
from controller.queue_retry import DeferredQueueOwner, DeferredQueueRetries, InitialScanHandoff
from model import ModelFile


def _drain(incoming, lock, admissions, starts, read, writes=None, *, generation=None, placement=None, overlap=None):
    return CommandDrain(incoming, lock, admissions, starts, read, generation or Mock(return_value=1),
                        PairWork(), CollisionWork(Mock(), Mock()),
                        placement or Mock(return_value=False), overlap or Mock(return_value=False), writes)


def _selections(drain, children=None, pending=None, retries=None, **options):
    defaults = dict(reject=Mock(), retry_ready=Mock(return_value=True), refreshing=False,
                    read_runtime_error=Mock(return_value=None), record=Mock(), record_ingress=Mock())
    return drain.selections(
        children if children is not None else ChildResumeOwner(),
        pending if pending is not None else QueueDispatchRegistry(),
        retries if retries is not None else DeferredQueueRetries(DeferredQueueOwner(), drain.queue),
        **(defaults | options),
    )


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

    assert next(commands) == (delete, None)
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
    for command in (original, alias, missing, startup):
        incoming.put(command)
    read = Mock(side_effect=(file, None, None))
    drain = _drain(incoming, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), read)
    children = Mock(spec_set=ChildResumeOwner)
    refused = ("This folder Queue is already awaiting transfer admission", 409)
    reject = Mock()
    assert list(_selections(drain, children, pending, reject=reject,
                            read_runtime_error=Mock(return_value="Path pairs unavailable"))) == []
    assert reject.call_args_list == [call(original, *refused, None), call(alias, *refused, file),
                                     call(missing, "File 'missing' not found", 404, None),
                                     call(startup, "File 'startup' not found", 404, None)]
    assert read.call_args_list == [call(alias.filename), call(missing.filename), call(startup.filename)]
    assert not drain.work.dispatching
    assert dispatch.child_source is child_resume
    children.revoke.assert_called_once_with(pending, ("QUEUE", "missing", "missing"), None)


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


def test_queue_final_target_skips_retired_join_before_rereading_the_model():
    file = ModelFile("folder", True)
    command = Command(Command.Action.QUEUE, file.file_id)
    incoming, owners, pending = Queue(), DeferredQueueOwner(), QueueDispatchRegistry()
    intent = owners.park_scan(command, file)
    intent.joined_rescan_tokens["local"] = ("scan", 1)
    retries = DeferredQueueRetries(owners, incoming)
    assert retries.ready(intent, "initial_rescan", InitialScanHandoff(False))
    generation = Mock(return_value=1)
    read = Mock(return_value=file)
    drain = _drain(incoming, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), read, generation=generation)
    selected, = _selections(drain, pending=pending, retries=retries)
    assert selected.joined is not None and selected.joined.intent is intent

    assert owners.discard(intent)
    generation.return_value = 2
    assert drain.queue_target(selected, pending, retries) == (None, None)
    read.assert_called_once_with(file.file_id)


def test_selected_admission_parks_only_manual_folder_queue_before_claiming_work():
    file = ModelFile("same-name", True)
    placement, overlap, reject = Mock(return_value=False), Mock(return_value=False), Mock()
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), Mock(return_value=file),
                   placement=placement, overlap=overlap)
    manual = Command(Command.Action.QUEUE, file.file_id)
    auto = Command(Command.Action.QUEUE, file.file_id, origin="auto_queue")
    drain.queue.put(manual)
    assert list(_selections(drain, reject=reject, refreshing=True)) == []
    assert drain.deferred == [manual]
    assert not drain.work.dispatching
    placement.assert_not_called()
    drain.queue.put(auto)
    selected, = _selections(drain, reject=reject, refreshing=True)
    assert selected.command is auto and selected.file is file and selected.file_id == file.file_id
    placement.assert_called_once_with(auto, file)
    overlap.assert_not_called()
    reject.assert_not_called()
    assert drain.work.dispatching == {file.file_id}
    drain.finish()
    assert not drain.work.dispatching
    assert drain.queue.get_nowait() is manual


def test_selected_admission_preserves_stop_custody_and_rejects_stale_auxiliary_resume():
    placement, overlap, reject = Mock(return_value=True), Mock(return_value=True), Mock()
    owner, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    owner.path_pair_id, peer.path_pair_id = "owner", "peer"
    read = Mock(side_effect={owner.file_id: owner, peer.file_id: peer}.get)
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), read, placement=placement, overlap=overlap)
    preparation = Mock(intent=Mock(spec=RetryFirstClaim), cancelled=Event())
    preparation.intent.file_id = owner.file_id
    drain.collisions.preparation = preparation
    worker = Mock()
    worker.dispatch.return_value = AuxiliaryStartReceipt(Mock(), Future())
    worker.started.return_value = None
    known_start = Command(Command.Action.VALIDATE, owner.file_id)
    peer_start = Command(Command.Action.VALIDATE, peer.file_id)
    for command, file in ((known_start, owner), (peer_start, peer)):
        drain.starts.offer(command, file, worker, drain.work.dispatching, Mock(), timeout=10)
    exact_stop = Command(Command.Action.STOP, owner.file_id)
    drain.queue.put(exact_stop)
    exact, = _selections(drain, reject=reject)
    assert exact.command is exact_stop and exact.cancel_retry_claim is preparation.cancelled
    assert not preparation.cancelled.is_set()
    reject.assert_called_once_with(known_start, "Validate worker unavailable", 503, None)
    assert drain.starts.file_ids() == {peer.file_id}
    placement.assert_not_called()
    overlap.assert_not_called()
    overlapping = Command(Command.Action.STOP, peer.file_id)
    drain.queue.put(overlapping)
    assert list(_selections(drain, reject=reject)) == []
    assert reject.call_args == call(overlapping, "Collision custody is still pending", 409, peer)
    assert drain.work.dispatching == {owner.file_id, peer.file_id}
    drain.finish()
    assert drain.work.dispatching == {peer.file_id}
    overlap.return_value = placement.return_value = False
    worker.started.return_value = True
    read.side_effect = lambda _: owner
    assert list(_selections(drain, reject=reject)) == []
    assert reject.call_args == call(peer_start, "Controller is busy", 503, owner)
    assert not drain.starts.file_ids()


def test_selected_admission_relocation_checks_placement_before_reserving_only_the_peer():
    placement, overlap, reject = Mock(side_effect=(True, False, False)), Mock(return_value=False), Mock()
    selected, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    selected.path_pair_id, peer.path_pair_id = "selected", "peer"
    drain = _drain(Queue(), Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(),
                   Mock(side_effect={selected.file_id: selected, peer.file_id: peer}.get), placement=placement, overlap=overlap)
    pair = PathPair(id="selected", name="Selected", remote_path="/remote", local_path="/final", enabled=True, auto_queue=False)
    drain.work.reserve(pair, pair, PathPairRelocation("/final", "/alias", (1, 2)), set())
    queue = Command(Command.Action.QUEUE, selected.file_id)

    drain.queue.put(queue)
    drain.queue.put(queue)
    assert list(_selections(drain, reject=reject)) == []
    assert reject.call_args_list == [call(queue, "A child move is awaiting durable settlement", 409, selected),
                                     call(queue, "Path pair relocation is in progress", 409, selected)]
    assert not drain.work.dispatching
    peer_queue = Command(Command.Action.QUEUE, peer.file_id)
    drain.queue.put(peer_queue)
    selected_peer, = _selections(drain, reject=reject)
    assert selected_peer.command is peer_queue and selected_peer.file is peer
    assert drain.work.dispatching == {peer.file_id}
    overlap.assert_not_called()


def test_saved_folder_waits_for_child_settlement_and_discards_obsolete_proof():
    root, peer = ModelFile("same", True), ModelFile("same", True)
    root.path_pair_id, peer.path_pair_id = "one", "two"
    inbox = Queue()
    busy = {root.file_id}
    reject = Mock()
    drain = _drain(inbox, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(),
                   {root.file_id: root, peer.file_id: peer}.get,
                   placement=lambda command, file: file.file_id in busy)
    saved = Command(Command.Action.QUEUE, root.file_id, origin="startup_recovery")
    saved.saved_folder_result = Mock()
    inbox.put(saved)
    inbox.put(Command(Command.Action.QUEUE, peer.file_id))
    peer_selection, = _selections(drain, reject=reject)
    assert peer_selection.file is peer
    drain.finish()
    reject.assert_not_called()
    assert inbox.qsize() == 1 and saved.saved_folder_result is None
    busy.clear()
    fresh = _drain(inbox, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), lambda _: root)
    recovered, = _selections(fresh, reject=reject)
    assert recovered.command is saved and recovered.file is root
    reject.assert_not_called()
