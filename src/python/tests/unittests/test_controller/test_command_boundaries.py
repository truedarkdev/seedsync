"""Admission and settlement boundaries independent of the application shell."""

from logging import getLogger
from queue import Queue
from threading import Lock
from types import SimpleNamespace
from unittest.mock import Mock

from controller.command import Command
from controller.command_drain import CommandIngress, CommandSequence
from controller.controller_events import ControllerEvents
from controller.lftp_dispatch import DispatchTrace, LftpDispatch
from controller.lftp_operation_owner import LftpCommand
from controller.pending_queue_progress import PendingQueueProgress
from controller.placement_paths import RetirementJournals
from controller.queue_trace import QueueTrace
from controller.stop_settlement import StopObserver


def test_admission_accounts_for_failed_observer_after_insert():
    queue, sequence, wake = Queue(), CommandSequence(), Mock()
    scope = SimpleNamespace(reserved=lambda _: False)
    ingress = CommandIngress(sequence, Lock(), queue, scope, None, None, getLogger(), 1, 1)
    events = ControllerEvents(Mock(side_effect=RuntimeError("sink unavailable")))
    commands = [Command(Command.Action.QUEUE, "one") for _ in range(2)]
    for command in commands:
        ingress.admit(command, None, read_target=Mock(), phase=Mock(),
                      readiness=Mock(side_effect=OSError()), wake=wake, record=events.command,
                      trace_reply=Mock())
    assert [queue.get_nowait(), queue.get_nowait()] == commands
    assert [command.flow_id for command in commands] == ["cmd:queue:one:1", "cmd:queue:one:2"]
    assert queue.empty() and wake.call_count == 2


def test_dispatch_invalidates_only_an_accepted_queue():
    owner = Mock(closing=False)
    owner.submit.side_effect = [False, True]
    poll = SimpleNamespace(correlation="prior")
    dispatch = LftpDispatch(Mock(), owner, poll, DispatchTrace(QueueTrace(None), None))
    command = LftpCommand("queue", Mock(), file_id="root", sequence=1)
    for accepted in (False, True):
        assert dispatch.submit(command, asynchronous=True, census=Mock(), current=Mock()) is accepted
        assert owner.discard_status.call_count == int(accepted)
        assert poll.correlation == (None if accepted else "prior")
    owner.discard_status.assert_called_once_with(refresh=True)
    command.run.assert_not_called()


def test_expired_stop_restores_displaced_dispatch_before_reply():
    timeline = []
    attempt = object()
    pending = Mock()
    pending.restore.side_effect = lambda key, item: timeline.append((key, item))
    stop = Mock(waiting=True, callbacks=(), admission=SimpleNamespace(dispatch=attempt))
    stop.expired.return_value = True
    stop.settle.side_effect = lambda log, success, msg, code, **kw: timeline.append((success, code))
    observer = StopObserver.bind(pending, getLogger(), Mock())
    assert not observer.waiting(SimpleNamespace(stop=stop, file_id="root"))
    assert timeline == [("root", attempt), (False, 504)]


def test_pending_revoke_is_scoped_to_the_exact_changed_source():
    def folder(pair):
        return SimpleNamespace(path_pair_id=pair, name="same", startup_folder_recovery=True,
                               startup_folder_source_changed=False, startup_folder_verified_progress=123)

    pending = {key: folder(key) for key in ("first", "second")}
    builder = Mock()
    progress = PendingQueueProgress(pending, builder, Mock(), Mock(), Mock(), Mock())
    changed = {("second", "same")}
    progress.revoke(changed)
    assert pending["first"].startup_folder_verified_progress == 123
    assert pending["second"].startup_folder_verified_progress is None
    builder.revoke_changed_startup_folder_final_progress.assert_called_once_with(changed)


def test_absent_inventory_is_distinct_from_empty_and_already_settled(monkeypatch):
    from controller import retirement_journal

    journals = RetirementJournals(SimpleNamespace(config="config"), {"final"})
    model = SimpleNamespace(get_file_ids=lambda: ["root", "final"])
    for keys, expected in ((None, None), (set(), set()),
                           ({retirement_journal.marker_name(x) for x in model.get_file_ids()}, {"root"})):
        monkeypatch.setattr(retirement_journal, "names", lambda _config: keys)
        assert journals.recovering(model) == expected
