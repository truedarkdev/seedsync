from unittest.mock import Mock

import pytest

from controller.stop_command import StopDispatch, StopRefusal, StopRoute, dispatch_stop, idle_stop_confirmed, plan_stop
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
    invoke = Mock(side_effect=result) if isinstance(result, Exception) else Mock(return_value=result)
    assert dispatch_stop(invoke, asynchronous=asynchronous, filename="target") == expected
    invoke.assert_called_once_with()


def test_dispatch_stop_preserves_unexpected_backend_errors():
    kill = Mock(side_effect=RuntimeError("backend unavailable"))
    with pytest.raises(RuntimeError, match="backend unavailable"):
        dispatch_stop(kill, asynchronous=False, filename="target")
