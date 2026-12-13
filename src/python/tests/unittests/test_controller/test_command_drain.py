from concurrent.futures import Future
from queue import Queue
from threading import Lock
from unittest.mock import MagicMock, Mock, call

from controller.auxiliary_process import AuxiliaryStartReceipt, PendingAuxiliaryStarts
from controller.command import Command
from controller.command_drain import CommandDrain, MIN_BATCH_SIZE
from controller.delete_ingress import DeleteAdmissions, DeleteAdmissionKind
from model import ModelFile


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
    drain = CommandDrain(incoming, Lock(), Mock(), starts, Mock())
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
    outer, inner = (CommandDrain(incoming, lock, admissions, starts, Mock()) for _ in range(2))
    selected, parked, interrupted = (Command(Command.Action.DELETE_LOCAL, name)
                                      for name in ("selected", "parked", "interrupted"))
    for command in (selected, parked, interrupted):
        assert admissions.admit(command, command.filename, waiter_limit=3, backlog_limit=5).kind is DeleteAdmissionKind.ENQUEUE
    assert outer.claim(selected, 1)
    assert inner.claim(parked, 1)
    assert inner.claim(interrupted, 1)
    assert admissions.park(parked, inner.deferred)

    inner.finish(set())

    assert admissions.matches(selected, selected.filename)
    assert not admissions.owns(interrupted)
    assert incoming.get_nowait() is parked
    assert admissions.claim(parked)
    outer.finish(set())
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
    drain = CommandDrain(incoming, Lock(), DeleteAdmissions(), PendingAuxiliaryStarts(), read)

    commands = drain.commands(Mock())
    assert next(commands) == (command, None)
    assert drain.resolve_target(1) is original
    expected = original.file_id
    assert drain.resolve_target(1, exact=expected) is original
    original.path_pair_id = "changed"
    assert drain.resolve_target(1, exact=expected) is None
    assert drain.resolve_target(2, exact=expected) is renewed
    assert drain.resolve_target(3, exact=expected) is None
    assert read.call_args_list == [call("requested")] * 3
    assert next(commands) == (command, None)
    assert drain.resolve_target(3) is None
    assert drain.resolve_target(3) is None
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
    drain = CommandDrain(incoming, Lock(), admissions, PendingAuxiliaryStarts(), read, writes)
    commands = drain.commands(Mock())

    assert next(commands) == (stop, None)
    assert not drain.claim(stop, 1)
    assert next(commands) == (delete, None)
    assert drain.claim(delete, 1)
    assert drain.bind_target(delete, drain.resolve_target(1)) == (peer, True)
    assert writes.park.call_args_list == [call(folder.file_id, stop, stop=True), call(peer.file_id, delete, stop=False)]
    assert read.call_args_list == [call(leaf.file_id), call(peer.file_id)]
