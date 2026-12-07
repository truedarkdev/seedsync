from unittest.mock import Mock

import pytest

from controller.stop_command import StopDispatch, StopRoute, dispatch_stop, idle_stop_confirmed, plan_stop
from model import ModelFile


@pytest.mark.parametrize("facts,expected,census_reads", [
    ({"deferred_queue": True, "pending_completion": True}, StopRoute.DEFERRED_QUEUE, (0, 0)),
    ({"pending_completion": True, "deletes": True}, StopRoute.DELETE_PENDING, (1, 0)),
    ({"pending_completion": True, "idle": True}, StopRoute.PENDING_COMPLETION, (1, 1)),
    ({"pending_completion": True, "pending_dispatch": True, "idle": True}, StopRoute.TRANSFER, (1, 0)),
    ({"pending_dispatch": True}, StopRoute.TRANSFER, (0, 0)),
    ({"pending_completion": True}, StopRoute.TRANSFER, (1, 1)),
    ({"retry_stopped": True}, StopRoute.TRANSFER, (0, 0)),
    ({"active_scan_ready": True}, StopRoute.NOT_ACTIVE, (0, 0)),
    ({"active": True}, StopRoute.NOT_STOPPABLE, (0, 0)),
    ({"active": True, "active_scan_ready": True}, StopRoute.TRANSFER, (0, 0)),
    ({"active": True, "stoppable": True}, StopRoute.TRANSFER, (0, 0)),
])
def test_plan_stop_orders_deferred_queue_completion_and_native_authority(facts, expected, census_reads):
    root = ModelFile("folder", True)
    if facts.get("active"):
        root.state = ModelFile.State.DOWNLOADING
    root.is_stoppable = facts.get("stoppable", False)
    deletion = Mock(return_value=facts.get("deletes", False))
    idle = Mock(return_value=facts.get("idle", False))

    assert plan_stop(
        root,
        pending_dispatch=facts.get("pending_dispatch", False),
        deferred_queue=facts.get("deferred_queue", False),
        pending_completion=facts.get("pending_completion", False),
        retry_stopped=facts.get("retry_stopped", False),
        active_scan_ready=facts.get("active_scan_ready", False),
        deletion_pending=deletion,
        idle_proven=idle,
    ) is expected
    assert (deletion.call_count, idle.call_count) == census_reads


def test_idle_proof_requires_current_complete_native_inventory():
    assert idle_stop_confirmed(((), True, True, 7, None), 7, True)
    assert not idle_stop_confirmed(((), True, True, 6, None), 7, True)
    assert not idle_stop_confirmed(((), True, False, 7, None), 7, True)
    assert not idle_stop_confirmed(((), True, True, 7, None), 7, False)


def test_asynchronous_stop_only_submits_and_keeps_native_outcome_pending():
    kill = Mock()
    submit = Mock(side_effect=[True, False])

    assert dispatch_stop(kill, submit) is StopDispatch.PENDING
    assert dispatch_stop(kill, submit) is StopDispatch.EXECUTOR_UNAVAILABLE
    assert [call.args for call in submit.call_args_list] == [(kill,), (kill,)]
    kill.assert_not_called()


def test_synchronous_stop_returns_only_its_inline_result_or_backend_error():
    kill = Mock(side_effect=[True, False, RuntimeError("backend unavailable")])

    assert dispatch_stop(kill) is StopDispatch.INLINE
    assert dispatch_stop(kill) is StopDispatch.BACKEND_REJECTED
    with pytest.raises(RuntimeError, match="backend unavailable"):
        dispatch_stop(kill)
