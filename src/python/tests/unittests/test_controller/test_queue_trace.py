import logging
from unittest.mock import Mock, call

import pytest

from controller.queue_admission import QueueSubmission, submit_queue
from controller.queue_trace import (
    dispatch_fields, queue_submission_fields, queue_trace_correlation, readiness_fields, record_queue_trace,
)
from lftp import LftpError
from transfer import RcloneTransferError


def test_queue_dispatch_shapes_keep_field_order_and_false_exclusion():
    submitted = dispatch_fields("async_future", "pending", "pending", "submitted", exclusions=False)
    assert tuple(submitted.items()) == (
        ("schema", "fractional_mtime_redownload.queue_dispatch.v2"), ("dispatch_mode", "async_future"),
        ("future_outcome", "pending"), ("status_acknowledgement", "pending"),
        ("exclusions_present", False), ("result", "submitted"),
    )
    rejected = dispatch_fields("sync_backend", "error", "not_applicable", "rejected",
                               outcome="exception", exclusions=False, reason="backend_error")
    assert tuple(rejected) == (
        "schema", "dispatch_mode", "outcome", "future_outcome", "status_acknowledgement", "exclusions_present",
        "result", "reason",
    )
    noop = dispatch_fields("idempotent_noop", "not_applicable", "already_active", "accepted")
    assert tuple(noop) == ("schema", "dispatch_mode", "future_outcome", "status_acknowledgement", "result")


@pytest.mark.parametrize(('submission', 'mode', 'future', 'ack', 'result', 'outcome', 'reason'), [
    (QueueSubmission.ASYNC_SUBMITTED, 'async_future', 'pending', 'pending', 'submitted', None, None),
    (QueueSubmission.INLINE_SUBMITTED, 'sync_backend', 'not_applicable', 'pending', 'submitted', None, None),
    (QueueSubmission.EXECUTOR_UNAVAILABLE, 'async_future', 'backend_rejection', 'not_applicable', 'rejected',
     'backend_rejection', 'backend_shutting_down'),
    (QueueSubmission.INLINE_REJECTED, 'sync_backend', 'backend_rejection', 'not_applicable', 'rejected',
     'backend_rejection', 'backend_rejected'),
    (QueueSubmission.INLINE_ERROR, 'sync_backend', 'error', 'not_applicable', 'rejected', 'exception', 'backend_error'),
    (QueueSubmission.ASYNC_ERROR, 'async_future', 'error', 'not_applicable', 'rejected', 'exception', 'backend_error'),
])
def test_submission_dispatch_fields_preserve_order(submission, mode, future, ack, result, outcome, reason):
    expected = dispatch_fields(mode, future, ack, result, outcome=outcome, exclusions=False, reason=reason)
    assert tuple(queue_submission_fields(submission, False).items()) == tuple(expected.items())


def test_submission_touches_only_one_backend_boundary():
    run = Mock(return_value=False)
    submit = Mock(side_effect=[False, True])
    assert submit_queue(run, submit) == (QueueSubmission.EXECUTOR_UNAVAILABLE, None)
    assert submit_queue(run, submit) == (QueueSubmission.ASYNC_SUBMITTED, None)
    run.assert_not_called()
    assert submit.call_args_list == [call(), call()]

    assert submit_queue(run, None) == (QueueSubmission.INLINE_REJECTED, None)
    run.return_value = 0
    assert submit_queue(run, None) == (QueueSubmission.INLINE_SUBMITTED, None)
    error = OSError('backend raised')
    run.side_effect = error
    with pytest.raises(OSError) as exc:
        submit_queue(run, None)
    assert exc.value is error


@pytest.mark.parametrize(("asynchronous", "error", "outcome"), [
    (True, LftpError("async transport failed"), QueueSubmission.ASYNC_ERROR),
    (False, RcloneTransferError("inline transport failed"), QueueSubmission.INLINE_ERROR),
])
def test_submission_preserves_expected_backend_error(asynchronous, error, outcome):
    backend = Mock(side_effect=error)
    if asynchronous:
        untouched = Mock()
        assert submit_queue(untouched, backend) == (outcome, str(error))
        untouched.assert_not_called()
    else:
        assert submit_queue(backend, None) == (outcome, str(error))
    backend.assert_called_once_with()


def test_queue_producer_preserves_stage_category_and_failure_classification():
    trace = Mock()
    trace.is_effectively_enabled.return_value = True
    details = readiness_fields("final_decision", outcome="rejected")
    correlation = queue_trace_correlation("selected")
    record_queue_trace(trace, None, "selected", "queue_final_decision", details)
    record_queue_trace(trace, None, "selected", "queue_dispatch", details, exclusion=True, flow_id="operation")
    assert trace.record.call_args_list == [
        call("controller", "queue_final_decision", details, stage="queue_readiness", event_type="failure",
             category="queue.readiness", level="info", corr_id=correlation, flow_id=None, trace_scope="flow"),
        call("controller", "queue_dispatch", details, stage="queue_fractional_mtime", event_type="diagnostic",
             category="queue.exclusion", level="info", corr_id=correlation, flow_id="operation", trace_scope="flow"),
    ]


def test_queue_producer_does_not_evaluate_disabled_payload_or_raise_through_broken_sinks():
    trace = Mock()
    trace.is_effectively_enabled.return_value = False
    details = Mock(return_value={})
    record_queue_trace(trace, None, "selected", "queue_dispatch", details, exclusion=True)
    details.assert_not_called()
    trace.record.assert_not_called()

    trace.is_effectively_enabled.return_value = True
    trace.record.side_effect = OSError("broken sink")
    logger = Mock()
    logger.debug.side_effect = OSError("broken logger")
    record_queue_trace(trace, logger, "selected", "queue_dispatch", details, exclusion=True)
    details.assert_called_once_with()
    logger.debug.assert_called_once()


@pytest.mark.parametrize(("exclusion", "message"), [
    (False, "Ignoring Queue readiness breadcrumb failure"),
    (True, "Ignoring fractional-mtime Queue breadcrumb failure"),
])
def test_queue_producer_logs_the_original_recorder_failure(caplog, exclusion, message):
    failure = OSError("broken recorder")
    trace = Mock()
    trace.is_effectively_enabled.return_value = True
    trace.record.side_effect = failure
    logger = logging.getLogger("seedsync.test.queue_trace")

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        record_queue_trace(trace, logger, "selected", "queue_dispatch", {}, exclusion=exclusion)

    trace.record.assert_called_once()
    records = [record for record in caplog.records if record.name == logger.name]
    assert [record.getMessage() for record in records] == [message]
    assert records[0].exc_info[1] is failure
