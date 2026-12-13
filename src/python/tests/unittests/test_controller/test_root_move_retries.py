from datetime import datetime, timedelta
from unittest import TestCase

from controller.root_move_retries import RootMoveRetries


class TestRootMoveRetries(TestCase):
    def test_move_retry_blockers_distinguish_budget_and_deadline(self):
        retries = RootMoveRetries()
        counts = {"target": 1}
        now = datetime.now()
        retries.due["target"] = now + timedelta(minutes=1)
        self.assertIsNone(retries.blockers("peer", counts, 3))
        waiting = retries.blockers("target", counts, 3)
        self.assertEqual((False, True), waiting)
        self.assertEqual("retry_not_due", waiting.reason)
        counts["target"] = 3
        blocked = retries.blockers("target", counts, 3)
        self.assertEqual((True, True), blocked)
        self.assertEqual("retry_limit_reached", blocked.reason)
        retries.due["target"] = now - timedelta(seconds=1)
        self.assertEqual((True, False), retries.blockers("target", counts, 3))
        counts["target"] = 1
        self.assertIsNone(retries.blockers("target", counts, 3))

    def test_move_retry_rebuild_gate_is_edge_triggered_and_rearms_after_future_due(self):
        gate = RootMoveRetries()
        now = datetime.now()
        failure_counts = {"retry": 1}

        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))

        gate.due["retry"] = now + timedelta(seconds=10)
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))
        gate.due["retry"] = now - timedelta(seconds=1)
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))

        failure_counts.clear()
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))

    def test_move_retry_gate_detects_due_token_change_without_intermediate_tick(self):
        gate = RootMoveRetries()
        now = datetime.now()
        failure_counts = {"retry": 1}
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))

        # A failed attempt writes a new future due time while the controller
        # is busy.  The next observation is already past that due time.
        gate.due = {"retry": now + timedelta(seconds=10)}
        later = now + timedelta(seconds=20)
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, later))

    def test_deferred_attempt_stays_retryable_without_repeated_idle_rebuilds(self):
        gate = RootMoveRetries()
        now = datetime.now()
        failure_counts = {"retry": 1}
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))
        gate.deferred.add("retry")
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))
        gate.due["retry"] = now - timedelta(seconds=1)
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))

    def test_move_retry_gate_resets_when_an_identical_marker_is_recreated(self):
        gate = RootMoveRetries()
        now = datetime.now()
        failure_counts = {"retry": 1}

        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))
        self.assertEqual([], gate.due_ids(failure_counts, 4, now))

        # The marker can be removed and recreated before the next updater
        # observation.  Explicit lifecycle reset must not suppress the new
        # marker merely because its persisted token is identical.
        gate.reset("retry")
        failure_counts.clear()
        failure_counts["retry"] = 1
        self.assertEqual(["retry"], gate.due_ids(failure_counts, 4, now))

        gate.deferred.add("retry")
        pending_ids = {"retry"}
        self.assertEqual(["retry"], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))
        self.assertEqual([], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))
        gate.reset("retry")
        gate.deferred.add("retry")
        self.assertEqual(["retry"], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))

    def test_deferred_recovery_gate_is_edge_triggered_and_rearms_on_token_change(self):
        gate = RootMoveRetries()
        now = datetime.now()
        failure_counts = {"retry": 0}
        gate.deferred.add("retry")
        pending_ids = {"retry"}

        self.assertEqual(["retry"], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))
        self.assertEqual([], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))
        failure_counts["retry"] = 1
        self.assertEqual(["retry"], gate.deferred_recovery_ids(
            failure_counts, pending_ids, 4, now
        ))

    def test_wake_only_for_unconsumed_deadlines_and_rearm_on_failure(self):
        retries = RootMoveRetries()
        counts = {}
        now = datetime.now()
        retries.failed("first", counts, 3, (2, 10), now)
        retries.failed("second", counts, 3, (2, 10), now + timedelta(seconds=1))
        self.assertEqual(2, retries.next_delay(counts, 3, now))
        now += timedelta(seconds=2)
        self.assertEqual(0, retries.next_delay(counts, 3, now))
        self.assertEqual(["first"], retries.due_ids(counts, 3, now))
        self.assertEqual(1, retries.next_delay(counts, 3, now))
        retries.failed("first", counts, 3, (2, 10), now)
        self.assertEqual(["second"], retries.due_ids(counts, 3, now + timedelta(seconds=1)))
        self.assertEqual(9, retries.next_delay(counts, 3, now + timedelta(seconds=1)))
        retries.failed("first", counts, 3, (2, 10), now + timedelta(seconds=10))
        self.assertIsNone(retries.next_delay(counts, 3, now + timedelta(seconds=10)))
