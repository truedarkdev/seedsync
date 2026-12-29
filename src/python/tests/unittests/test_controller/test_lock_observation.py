"""Exercise the raw acquisition path with a deliberately held controller lock."""

import json
from threading import Event, Thread
from time import monotonic_ns
from unittest import TestCase
from unittest.mock import Mock, patch

from controller.lock_observation import accepted_poll, direct_publication, status_entry, writer_turn
from controller.observed_lock import ControllerLockMonitor, HOLD_LIMIT_NS, ObservedLock


class TestLockObservation(TestCase):
    def setUp(self):
        self.metrics = Mock()
        self.metrics.observation_generation.return_value = 1
        self.lock = ObservedLock("model", Mock(), reentrant=True)
        self.monitor = ControllerLockMonitor((self.lock,), self.metrics)
        self.history = self.monitor.observations
        self.polls = []

    def snapshot(self):
        return self.history.snapshot(1, self.polls, HOLD_LIMIT_NS)

    def test_writer_and_bystander_have_different_effects(self):
        # Start with the bystander, before the writer intentionally fills
        # the secondary ring with probes on a potentially coarse clock.
        for writer in (False, True):
            with self.subTest(writer=writer):
                self._held(writer)

    def _held(self, writer):
        launched = Event()
        resumed = Event()
        original = self.history.start

        def observe(*args):
            wait = original(*args)
            launched.set()
            return wait

        def acquire():
            with self.lock:
                resumed.set()

        def run():
            if not writer:
                acquire()
                return
            with writer_turn(self.lock):
                callback = monotonic_ns()
                acquire()
                accepted = monotonic_ns()
                self.polls.append(dict(callback_ns=str(callback), harvest_ns=str(accepted), accepted_ns=str(accepted)))
                accepted_poll(1, accepted)
                with direct_publication():
                    pass

        thread = Thread(target=run)
        with patch.object(self.history, "start", side_effect=observe):
            with self.lock, self.lock:
                thread.start()
                self.assertTrue(launched.wait(2))
                if not writer:
                    with writer_turn(self.lock):
                        callback = monotonic_ns()
                        self.assertFalse(resumed.wait(.03))
                        accepted = monotonic_ns()
                        self.polls.append(dict(callback_ns=str(callback), harvest_ns=str(accepted), accepted_ns=str(accepted)))
                        accepted_poll(1, accepted)
                        with direct_publication():
                            pass
                # Some supported runtimes use a coarse monotonic clock.
                self.assertFalse(resumed.wait(.03))
                sample = self.history.snapshot(1, self.polls, 1)
                row = sample["waits"][-1]
                self.assertEqual("waiting", row["result"])
                self.assertEqual(writer, row["writer_turn_ns"] is not None)
                self.assertEqual("model", row["lock"])
                self.assertTrue(row["overdue"])
                self.assertEqual(sample["holds"]["model"], row["initial_owner"])
                self.assertIn("_held:", row["initial_owner"]["site"])
                self.assertIn("acquire:", row["site"])
                self.assertEqual(thread.ident, row["waiter"])
                if writer:
                    for _ in range(80):
                        # A series of unrelated probes cannot erase this wait.
                        probe = Thread(target=lambda: self.lock.acquire(False))
                        probe.start()
                        probe.join(2)
                    still_waiting = self.snapshot()
                    self.assertEqual([row["sequence"]], still_waiting["active_wait_sequences"])
            thread.join(2)
        self.assertTrue(resumed.is_set())
        sample = self.snapshot()
        completed = next(item for item in sample["waits"] if item["sequence"] == row["sequence"])
        self.assertEqual("acquired", completed["result"])
        self.assertGreater(completed["wait_us"], 0)
        self.assertIsNotNone(completed["initial_owner"]["end_ns"])
        self.assertIsNone(sample["holds"]["model"])
        progress = sample["progress"][-1]
        self.assertGreater(progress["ready_to_harvest_us"], 0)
        self.assertEqual(completed["wait_us"] if writer else 0, progress["ready_to_harvest_wait_us"])
        self.assertEqual([completed["sequence"]] if writer else [], progress["ready_to_harvest_wait_sequences"])
        if writer:
            self.assertIsNone(progress["handoff_probes"])  # Unrelated history overflowed.
        else:
            self.assertEqual(1, progress["handoff_other_waits"])
            self.assertEqual(0, progress["handoff_probes"])
            self.assertEqual(progress["ready_to_harvest_us"], progress["handoff_unattributed_us"])
        self.assertIsNone(progress["worker_fence_wait_us"])
        self.assertEqual([], progress["direct_wait_sequences"])
        self.assertEqual(0, progress["direct_wait_us"])
        self.assertEqual(0, progress["accepted_to_direct_wait_us"])

    def test_timeout_direct_attempt_missing_native_boundary_and_reset(self):
        held, release = Event(), Event()

        def hold():
            with self.lock:
                held.set()
                release.wait(5)

        thread = Thread(target=hold)
        thread.start()
        try:
            self.assertTrue(held.wait(2))
            with writer_turn(self.lock):
                accepted_poll(1, monotonic_ns())
                self.assertFalse(self.lock.acquire(False, site="/private/fixture"))
                with direct_publication():
                    self.assertFalse(self.lock.acquire(timeout=.02))
                sample = self.snapshot()
                self.assertNotIn("private", json.dumps(sample))
                probe, wait = sample["waits"]
                self.assertEqual(("probe", 0), (probe["result"], probe["wait_us"]))
                self.assertEqual("timeout", wait["result"])
                self.assertGreater(wait["wait_us"], 0)
                progress, = sample["progress"]
                self.assertEqual(wait["wait_us"], progress["direct_wait_us"])
                self.assertEqual([wait["sequence"]], progress["direct_wait_sequences"])
                self.assertIsNone(progress["ready_to_harvest_wait_us"])
                self.assertEqual([], self.history.snapshot(2, [], HOLD_LIMIT_NS)["waits"])
                self.metrics.observation_generation.return_value = None
                self.assertFalse(self.lock.acquire(False))
                sample = self.snapshot()
                self.assertEqual(2, len(sample["waits"]))
                self.assertIsNotNone(sample["last_gap_ns"])
                self.assertIsNone(sample["progress"][0]["direct_wait_us"])
                self.assertIsNone(sample["progress"][0]["direct_wait_sequences"])
        finally:
            release.set()
            thread.join(2)

    def test_poll_ready_in_an_unobserved_turn_has_unknown_wait(self):
        self.metrics.observation_generation.side_effect = [OSError(), 1]
        with writer_turn(self.lock):
            callback = monotonic_ns()
            Event().wait(.03)
        with writer_turn(self.lock):
            accepted = monotonic_ns()
            accepted_poll(1, accepted)
            self.polls.append(dict(callback_ns=str(callback), harvest_ns=str(accepted), accepted_ns=str(accepted)))
        progress, = self.snapshot()["progress"]
        self.assertGreater(progress["ready_to_harvest_us"], 0)
        self.assertIsNone(progress["ready_to_harvest_wait_us"])

    def test_disabled_failed_and_unblocked_paths_preserve_authority(self):
        for value in (None, OSError("collector unavailable"), 1):
            self.metrics.observation_generation.side_effect = [value]
            with writer_turn(self.lock):
                with self.lock, self.lock:
                    self.assertFalse(self.lock.overdue_for_caller())
                with self.assertRaisesRegex(ValueError, "original"):
                    with direct_publication():
                        raise ValueError("original")
        self.assertEqual(1, self.snapshot()["turn_count"])
        self.assertEqual([], self.snapshot()["waits"])
        self.assertTrue(self.lock.acquire(False))
        self.lock.release()

    def test_render_attempts_do_not_invent_adoptions_or_retain_native_payloads(self):
        timing = dict(generation=1, submitted_ns="10", callback_ns="20", other="private")
        with writer_turn(self.lock):
            for _ in range(66):
                with self.history.render_publication(timing):
                    pass
            with self.assertRaisesRegex(ValueError, "original"):
                with self.history.render_publication(timing):
                    raise ValueError("original")
            for invalid in (None, dict(timing, generation=2), dict(timing, submitted_ns="private")):
                with self.history.render_publication(invalid):
                    pass
        sample = self.snapshot()
        self.assertEqual([], sample["progress"])
        rows = sample["render_publications"]
        self.assertEqual(64, len(rows))
        self.assertEqual(list(range(7, 71)), [row["sequence"] for row in rows])
        self.assertEqual("interrupted", rows[-4]["result"])
        self.assertEqual("10", rows[-4]["submitted_ns"])
        self.assertEqual([], rows[-4]["render_wait_sequences"])
        self.assertIsNone(rows[-4]["ready_to_render_wait_us"])
        self.assertNotIn("private", json.dumps(sample))
        for row in rows[-3:]:
            self.assertIsNone(row["submitted_ns"])
            self.assertIsNone(row["callback_ns"])
        self.assertEqual([], self.history.snapshot(2, [], HOLD_LIMIT_NS)["render_publications"])

    def test_render_observer_failure_and_reset_cannot_change_publication(self):
        applied = []
        with writer_turn(self.lock):
            with patch("controller.lock_observation.monotonic_ns", side_effect=RuntimeError):
                with self.history.render_publication(None):
                    applied.append("failed")
            with self.history.render_publication(None):
                self.metrics.observation_generation.return_value = 2
                applied.append("reset")
        with writer_turn(self.lock):
            with self.history.render_publication(dict(generation=1, submitted_ns="10")):
                applied.append("new")
        current, = self.history.snapshot(2, [], HOLD_LIMIT_NS)["render_publications"]
        self.assertIsNone(current["submitted_ns"])
        self.assertEqual(["failed", "reset", "new"], applied)

    def test_native_entry_missing_disabled_and_failed_clocks_preserve_execution(self):
        for timing in (None, {}, {"submitted_ns": "outside", "generation": 1}):
            with status_entry(timing, self.lock), self.lock:
                self.assertTrue(self.lock._is_owned())
            self.assertFalse(self.lock._is_owned())
        receipt = {"generation": 1, "submitted_ns": "12"}
        with patch("controller.lock_observation.monotonic_ns", side_effect=OSError):
            with self.assertRaisesRegex(ValueError, "original"):
                with status_entry(receipt, self.lock), self.lock:
                    raise ValueError("original")
        self.assertNotIn("worker_entry_ns", receipt)
        self.assertTrue(self.lock.acquire(False))
        self.lock.release()

    def test_worker_wait_can_belong_to_a_render_without_a_status_harvest(self):
        fence = ObservedLock("status_start", Mock())
        history = ControllerLockMonitor((self.lock, fence), self.metrics).observations
        timing = dict(generation=1, submitted_ns=str(monotonic_ns()))
        waiting = Event()
        original = history.start

        def observe(*args):
            wait = original(*args)
            waiting.set()
            return wait

        def run():
            with status_entry(timing, fence), fence:
                pass

        with patch.object(history, "start", side_effect=observe):
            with fence:
                thread = Thread(target=run)
                thread.start()
                self.assertTrue(waiting.wait(2))
                Event().wait(.03)
            thread.join(2)
        self.assertFalse(thread.is_alive())
        with writer_turn(self.lock):
            with history.render_publication(timing):
                pass
            with history.render_publication(dict(timing, worker_fence_end_ns="invalid")):
                pass
        sample = history.snapshot(1, [], HOLD_LIMIT_NS)
        self.assertEqual([], sample["progress"])
        wait, = sample["waits"]
        complete, incomplete = sample["render_publications"]
        self.assertEqual("status_worker", wait["role"])
        self.assertGreater(wait["wait_us"], 0)
        self.assertEqual(wait["wait_us"], complete["worker_fence_wait_us"])
        self.assertEqual([wait["sequence"]], complete["worker_fence_wait_sequences"])
        self.assertIsNone(incomplete["worker_fence_wait_sequences"])
        self.assertIsNone(incomplete["worker_fence_wait_us"])
