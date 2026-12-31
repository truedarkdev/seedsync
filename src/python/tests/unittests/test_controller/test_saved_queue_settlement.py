"""An idle poll can finish between command settlement and status intake."""

import logging
from threading import Event
import time
from types import SimpleNamespace

import pytest

from controller.lftp_operation_owner import LftpCommand, LftpExecutionTrace, LftpOperationOwner
from controller.queue_admission import QueueStagingAuthority
from controller.queue_dispatch_registry import PendingQueueDispatch
from controller.queue_startup import QueueStartup
from model import Model, ModelFile
from model.transfer import TransferKind, TransferPoll, TransferStatus

from .test_startup_recovery import saved_pairs


@pytest.mark.parametrize("reason", ["CHANGED", "WORK_LOCK_BUSY", "SCAN_PENDING"])
@pytest.mark.parametrize("order", ["before", "after"])
def test_idle_read_waits_for_the_saved_queue_refusal(saved_pairs, monkeypatch, reason, order):
    owner, (scanner, _) = saved_pairs
    key = ModelFile.build_file_id("same", "second")
    sibling = ModelFile.build_file_id("same", "first")
    persist = owner._Controller__persist
    model = Model(persist.folder_resume_intents)
    for root in owner._Controller__model.iter_files():
        model.add_file(root.detached_snapshot())
    owner._Controller__model = model
    model.start_download_snapshots()
    owner._startup_recovery.finish({"first"})
    engine = owner._Controller__lftp
    engine.queue.return_value = True
    owner.decisions.start()
    original = QueueStartup.native_current
    entered, release = Event(), Event()
    worker = owner._Controller__lftp_owner
    pending = owner._pending_queue_attempts()
    generation = scanner.generation

    def state():
        return model.downloads.scope("second").get(key).record()["state"]

    def authorize(self, *args):
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
            return QueueStagingAuthority[reason]
        return original(self, *args)

    def drive(until):
        deadline = time.monotonic() + 3
        while not until() and time.monotonic() < deadline:
            owner.runtime_turn.run()
            time.sleep(.005)
        assert until()

    monkeypatch.setattr(QueueStartup, "native_current", authorize)
    wave = SimpleNamespace(drain=SimpleNamespace(local=None, remote=SimpleNamespace(failed=False)))
    owner._Controller__updater._recover_startup(wave, {"first", "second"}, None, owner._Controller__model_builder)
    try:
        drive(entered.is_set)
        owner.runtime_turn.run()
        drive(lambda: worker.status_future is not None)
        poll = worker.status_future
        operation, = [op for op in worker.operations() if op.action == "queue" and op.file_id == key]
        attempt = pending[key]
        assert operation.pending_dispatch is attempt and attempt.startup_folder_recovery
        assert state() == "queued" and not poll.done() and not engine.queue.called

        def finish():
            release.set()
            operation.future.result(timeout=2)
            result = poll.result(timeout=2)
            assert result.complete and result.healthy and not result.statuses

        if order == "before":
            finish()
        else:
            harvest = owner._Controller__drain_lftp_operations

            def finish_after_harvest():
                harvest()
                if not release.is_set():
                    finish()

            monkeypatch.setattr(owner, "_Controller__drain_lftp_operations", finish_after_harvest)
            owner.runtime_turn.run()
            assert pending.get(key) is attempt and worker.status_future is poll
            assert state() == "queued" and not engine.queue.called
    finally:
        release.set()

    drive(lambda: key not in pending)
    assert not engine.queue.called and model.has_startup_folder_queue(sibling)
    if reason == "CHANGED":
        assert state() == "default" and not model.has_startup_folder_queue(key)
    else:
        assert state() == "queued" and key in persist.folder_resume_intents
        drive(lambda: engine.queue.called)
        assert engine.queue.call_count == 1 and state() == "queued"
        assert scanner.generation == generation


@pytest.mark.parametrize("case", ["ordinary", "accepted", "live", "incomplete", "unhealthy", "failed_read"])
def test_other_ready_results_are_still_consumed_immediately(case):
    owner = LftpOperationOwner(lambda: None)
    trace = LftpExecutionTrace()
    dispatch = PendingQueueDispatch(0, is_dir=True, operation_sequence=1, startup_folder_recovery=case != "ordinary")
    rows = [TransferStatus(5, TransferKind.SEGMENTED, TransferStatus.State.RUNNING, "peer", "")] if case == "live" else []
    response = TransferPoll(rows, case != "unhealthy", case != "incomplete")

    def read():
        if case == "failed_read":
            raise RuntimeError("unavailable")
        return response

    try:
        assert owner.submit(LftpCommand("queue", lambda: case == "accepted", "saved", 1, dispatch), trace)
        assert owner.submit(LftpCommand("status", read), trace, status_binding=(7, "current"))
        future = owner.status_future
        if case == "failed_read":
            with pytest.raises(RuntimeError, match="unavailable"):
                future.result(timeout=2)
        else:
            assert future.result(timeout=2) is response
        poll = owner.completed_status()
        assert poll is not None and poll.future is future
        assert owner.take_status(poll, 7) == "accepted" and owner.status_future is None
    finally:
        owner.shutdown(lambda: None, None, 3, logging.getLogger(__name__))
