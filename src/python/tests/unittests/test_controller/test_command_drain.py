from concurrent.futures import Future
from queue import Queue
from threading import Lock
from unittest.mock import Mock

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
    drain = CommandDrain(incoming, Lock(), Mock(), starts)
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
    outer, inner = (CommandDrain(incoming, lock, admissions, starts) for _ in range(2))
    selected, parked, interrupted = (Command(Command.Action.DELETE_LOCAL, name)
                                      for name in ("selected", "parked", "interrupted"))
    for command in (selected, parked, interrupted):
        assert admissions.admit(command, command.filename, waiter_limit=3, backlog_limit=5).kind is DeleteAdmissionKind.ENQUEUE
    assert outer.claim(selected)
    assert inner.claim(parked)
    assert inner.claim(interrupted)
    assert admissions.park(parked, inner.deferred)

    inner.finish(set(), ())

    assert admissions.matches(selected, selected.filename)
    assert not admissions.owns(interrupted)
    assert incoming.get_nowait() is parked
    assert admissions.claim(parked)
    outer.finish(set(), ())
    assert not admissions.owns(selected)
    assert admissions.matches(parked, parked.filename)
