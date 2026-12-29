import json
import os
import tempfile
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from time import monotonic_ns
from datetime import datetime, timedelta
from queue import Full, Queue
from threading import Event, Lock, RLock, Thread
from types import SimpleNamespace
from unittest.mock import MagicMock, PropertyMock, patch

from common import BreadcrumbTraceCollector, Config, PerformanceDiagnosticsCollector
from common.breadcrumb_trace import BreadcrumbDurableSpool
from controller.lftp_status_intake import StatusReceipt
from controller.transfer_settings import TransferSettings
from controller.pair_work import PairWork
from controller.command_cleanup import CommandProcesses
from controller.delete.auto_purge import AutoPurgeCandidates
from controller import Controller
from controller.controller_persist import ControllerPersist
from controller.lftp_operation_owner import LftpOperationOwner, LftpStatusPoll
from controller.poll_trace import PollTrace
from controller.process_shutdown import ProcessShutdown
from controller.queue_dispatch_registry import QueueDispatchRegistry
from lftp import LftpJobStatus
from model import Model
from web.auth_store import ApiKeyStore
from web.handler.performance_diagnostics import PerformanceDiagnosticsHandler
from web.web_app import WebApp
from webtest import TestApp


def _controller() -> Controller:
    from controller.delete.auto_purge import AutoPurgeCandidates
    from model import Model
    controller = Controller.__new__(Controller)
    controller._Controller__model = Model()
    controller.logger = MagicMock()
    controller._Controller__command_queue = Queue()
    controller._Controller__context = SimpleNamespace(breadcrumb_trace=None)
    from controller.controller_events import ControllerEvents
    from controller.command_drain import CommandSequence
    controller.events = ControllerEvents(lambda: None)
    controller._command_sequence = CommandSequence()
    controller._shutdown = ProcessShutdown(controller.logger)
    controller._pair_work = PairWork()
    Controller._Controller__bind_runtime_schedule(controller)
    Controller._Controller__bind_transfer_status(controller)
    controller._auto_purge = AutoPurgeCandidates()
    controller._Controller__model = Model()
    controller._Controller__work_state_lock = RLock()
    controller._Controller__pending_queues = QueueDispatchRegistry()
    controller._Controller__deferred_queue_intents = {}
    controller._Controller__command_flow_lock = Lock()
    controller._Controller__command_processes = CommandProcesses(controller.wake_process, 1)
    controller._poll_trace = PollTrace()
    controller._Controller__lftp_owner = LftpOperationOwner(lambda: controller.wake_process())
    controller._lftp_status = controller._Controller__lftp_owner.status
    controller._transfer_settings = TransferSettings()
    controller._shutdown.started = True
    controller._Controller__persist = ControllerPersist()
    return controller


def _hold_lock(lock: object) -> tuple[Thread, Event]:
    acquired = Event()
    release = Event()

    def hold() -> None:
        lock.acquire()
        acquired.set()
        release.wait(2)
        lock.release()

    thread = Thread(target=hold)
    thread.start()
    if not acquired.wait(1):
        release.set()
        thread.join(1)
        raise AssertionError("test lock holder did not acquire the lock")
    return thread, release


class TestPerformanceDiagnosticsRuntimeCounts(unittest.TestCase):
    def test_counts_real_admission_drain_and_dispatch_handoff_separately(self):
        controller = _controller()
        command = Controller.Command(Controller.Command.Action.QUEUE, "private-file-id")
        controller.queue_command(command)
        controller._Controller__pending_queues._pending = {"pending": object()}
        controller._Controller__deferred_queue_intents = {"deferred": object()}

        with patch.object(controller._Controller__command_queue, "qsize", side_effect=AssertionError("qsize used")):
            counts = controller.runtime_counters.snapshot()

        self.assertTrue(counts["command_queue"]["known"])
        self.assertEqual(1, counts["command_queue"]["queued"])
        self.assertEqual(1, counts["dispatch"]["pending_queue_dispatches"])
        self.assertEqual(1, counts["dispatch"]["deferred_queue_intents"])
        self.assertEqual(0, counts["dispatch"]["pending_command_dispatches"])
        self.assertTrue(counts["lftp_operations"]["known"])
        self.assertEqual(0, counts["lftp_operations"]["count"])
        self.assertNotIn("private-file-id", json.dumps(counts))

        dequeued = controller._Controller__command_queue.get_nowait()
        self.assertIs(command, dequeued)
        drain_ids = set()
        with controller._Controller__work_state_lock:
            self.assertTrue(controller._pair_work.begin_dispatch(command.filename, None, drain_ids))
        drained = controller.runtime_counters.snapshot()
        self.assertEqual(0, drained["command_queue"]["queued"])
        self.assertEqual(1, drained["dispatch"]["pending_queue_dispatches"])
        self.assertEqual(1, drained["dispatch"]["pending_command_dispatches"])
        with controller._Controller__work_state_lock:
            controller._pair_work.dispatching.difference_update(drain_ids)
        self.assertEqual(0, controller.runtime_counters.snapshot()["dispatch"]["pending_command_dispatches"])

    def test_status_observation_rejects_an_intervening_writer_without_blocking(self):
        controller = _controller()
        persist = controller._Controller__persist

        def observe_status(*args):
            with persist.controller_update():
                pass
            return 0, 0

        with patch("controller.runtime_diagnostics.status_counts", side_effect=observe_status):
            counts = controller.runtime_counters.snapshot()
        for field in ("dispatch", "lftp_status", "lftp_operations"):
            self.assertFalse(counts[field]["known"])
        self.assertTrue(counts["command_queue"]["known"])
        self.assertTrue(controller.runtime_counters.snapshot()["dispatch"]["known"])
        with persist.controller_update():
            self.assertFalse(controller.runtime_counters.snapshot()["dispatch"]["known"])

    def test_busy_component_locks_return_unknown_without_waiting(self):
        controller = _controller()
        locks = [
            controller._Controller__command_queue.mutex,
            controller._Controller__work_state_lock,
            controller._Controller__command_flow_lock,
        ]
        holders = [_hold_lock(lock) for lock in locks]
        try:
            counts = controller.runtime_counters.snapshot()
        finally:
            for _, release in holders:
                release.set()
            for thread, _ in holders:
                thread.join(1)

        self.assertFalse(counts["command_queue"]["known"])
        self.assertFalse(counts["dispatch"]["known"])
        self.assertFalse(counts["active_commands"]["known"])

    def test_dispatch_and_status_share_the_work_state_read_with_independent_failures(self):
        controller = _controller()
        work_lock = MagicMock(wraps=controller._Controller__work_state_lock)
        controller._Controller__work_state_lock = work_lock
        controller._Controller__lftp = MagicMock()
        with patch.object(type(controller._Controller__lftp), "last_status_poll_healthy", new_callable=PropertyMock,
                          create=True, side_effect=OSError("health unavailable")):
            counts = controller.runtime_counters.snapshot()
        work_lock.acquire.assert_called_once_with(False)
        work_lock.release.assert_called_once_with()
        self.assertTrue(counts["dispatch"]["known"])
        self.assertEqual("read_failed", counts["lftp_status"]["reason"])
        self.assertIsNone(counts["lftp_status"]["running"])

    def test_lftp_operations_do_not_report_idle_during_owner_contention_or_teardown(self):
        controller = _controller()
        for lock, reason in (
            (controller._Controller__persist._ControllerPersist__lock, "lftp_registry_busy"),
            (controller._transfer_settings.lock, "lftp_reconfigure_busy"),
        ):
            with self.subTest(reason=reason):
                thread, release = _hold_lock(lock)
                try:
                    busy = controller.runtime_counters.snapshot()["lftp_operations"]
                finally:
                    release.set()
                    thread.join(1)
                self.assertFalse(busy["known"])
                self.assertIsNone(busy["count"])
                self.assertEqual(reason, busy["reason"])

        controller._Controller__lftp_owner.begin_closing()
        closing = controller.runtime_counters.snapshot()["lftp_operations"]
        self.assertFalse(closing["known"])
        self.assertIsNone(closing["count"])
        self.assertEqual("lftp_owner_unavailable", closing["reason"])

    def test_lftp_status_requires_fresh_healthy_cache_without_pending_status_future(self):
        controller = _controller()
        controller._lftp_status.rows = [
            LftpJobStatus(-1, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, "private-name", ""),
            LftpJobStatus(-2, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "another-private-name", ""),
        ]
        controller._lftp_status.expires_at = datetime.now() + timedelta(seconds=30)
        controller._lftp_status.retry_active = False
        controller._Controller__lftp = SimpleNamespace(last_status_poll_healthy=False)

        unhealthy = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertFalse(unhealthy["known"])
        self.assertEqual("status_unhealthy", unhealthy["reason"])

        controller._Controller__lftp.last_status_poll_healthy = True

        unproven = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertFalse(unproven["known"])
        self.assertEqual("status_membership_incomplete", unproven["reason"])

        statuses = controller._lftp_status.rows
        rows = tuple((status.file_id, status.path_pair_id, status.remote_path,
                      status.local_path, status.type, status.state, status.job_correlation)
                     for status in statuses)
        poll = "synthetic-poll"
        census = (rows, True, True, 0, poll)
        controller._lftp_status.latest = StatusReceipt(
            statuses, 0, poll, census,
        )

        fresh = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertTrue(fresh["known"])
        self.assertEqual(1, fresh["queued"])
        self.assertEqual(1, fresh["running"])
        self.assertNotIn("private-name", json.dumps(fresh))

        controller._lftp_status.expires_at = datetime.now() - timedelta(seconds=1)
        controller._lftp_status.idle_authoritative = True
        stale = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertFalse(stale["known"])
        self.assertEqual("status_cache_expired_or_missing", stale["reason"])

        controller._lftp_status.expires_at = datetime.now() + timedelta(seconds=30)
        controller._Controller__lftp_owner._status = LftpStatusPoll(Future())
        inflight = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertFalse(inflight["known"])
        self.assertEqual("status_poll_inflight_or_unharvested", inflight["reason"])

    def test_idle_status_keeps_only_the_current_complete_empty_census(self):
        controller = _controller()
        controller._Controller__lftp = SimpleNamespace(last_status_poll_healthy=True)
        controller._lftp_status.expires_at = datetime.now() - timedelta(minutes=5)
        controller._Controller__progress_publication_epoch = 7
        statuses = controller._lftp_status.rows
        poll = "idle-poll"
        census = ((), True, True, 7, poll)
        controller._lftp_status.latest = StatusReceipt(
            statuses, 7, poll, census,
        )

        def status():
            return controller.runtime_counters.snapshot()["lftp_status"]

        self.assertEqual("status_cache_expired_or_missing", status()["reason"])
        controller._lftp_status.idle_authoritative = True
        idle = status()
        self.assertTrue(idle["known"])
        self.assertEqual((0, 0), (idle["queued"], idle["running"]))

        controller._Controller__lftp_owner._status = LftpStatusPoll(Future())
        self.assertEqual("status_poll_inflight_or_unharvested", status()["reason"])
        controller._Controller__lftp_owner.discard_status()

        controller._Controller__progress_publication_epoch = 8
        self.assertEqual("status_membership_incomplete", status()["reason"])
        controller._Controller__model = MagicMock()
        controller._Controller__model_lock = RLock()
        controller.request_lftp_reconfigure()
        self.assertFalse(controller._lftp_status.idle_authoritative)
        self.assertEqual("status_cache_expired_or_missing", status()["reason"])

    def test_status_count_budget_does_not_limit_transfer_membership_authority(self):
        controller = _controller()
        controller._Controller__lftp = SimpleNamespace(last_status_poll_healthy=True)
        controller._lftp_status.expires_at = datetime.now() + timedelta(seconds=30)
        statuses = [
            LftpJobStatus(index, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, f"peer-{index}", "")
            for index in range(10_001)
        ]
        rows = tuple((status.file_id, None, None, None, status.type, status.state, None) for status in statuses)
        controller._lftp_status.rows = statuses
        controller._Controller__progress_publication_epoch = 4
        census = (rows, True, True, 4, "large-poll")
        controller._lftp_status.latest = StatusReceipt(
            statuses, 4, 'large-poll', census,
        )
        counts = controller.runtime_counters.snapshot()["lftp_status"]
        self.assertEqual("status_count_scan_limit_exceeded", counts["reason"])
        self.assertIsNone(counts["queued"])
        self.assertIsNone(counts["running"])
        self.assertTrue(controller._has_current_complete_lftp_membership(statuses))
        state = controller._lftp_status
        state.latest = StatusReceipt(list(statuses), 4, "large-poll", census)
        self.assertFalse(controller._has_current_complete_lftp_membership(statuses))
        state.latest = StatusReceipt(statuses, 4, "large-poll")
        self.assertFalse(controller._has_current_complete_lftp_membership(statuses))
        invalid = ((rows[0][:-1], *rows[1:]), True, True, 4, "large-poll")
        state.latest = StatusReceipt(statuses, 4, "large-poll", invalid)
        self.assertFalse(controller._has_current_complete_lftp_membership(statuses))


class TestPerformanceDiagnosticsHandler(unittest.TestCase):
    def test_render_publication_distinguishes_held_sse_callbacks_from_unrelated_scope(self):
        for kind in ("sse_scoped", "sse_summary", "other_scope"):
            with self.subTest(kind=kind):
                self._render_listener_control(kind)

    def _render_listener_control(self, kind):
        import gc
        import weakref
        from controller.controller import MODEL_LEGACY_SCOPE_ID
        from controller.observed_lock import ControllerLockMonitor, ObservedLock
        from controller.runtime_turn import CommandPhases, RuntimeTurn, RuntimeTurnWork
        from model import ActiveProgressOverlay, ModelFile
        from web.handler.model_api import ScopedModelListener, SummaryModelListener

        context = MagicMock()
        context.args.html_path = "/tmp"
        context.config = Config()
        context.breadcrumb_trace = None
        metrics = context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        generation = metrics.duration_generation()
        owner = _controller()
        registry = ObservedLock("model_listeners", owner.logger)
        model = owner._Controller__model = Model(listeners_lock=registry)
        model.start_download_snapshots()
        root = ModelFile("private-fixture", False)
        root.state = ModelFile.State.DOWNLOADING
        root.is_stoppable = True
        model.add_file(root)
        if kind == "sse_summary":
            listener = SummaryModelListener()
            lock = listener._SummaryModelListener__lock
        else:
            listener = ScopedModelListener(MODEL_LEGACY_SCOPE_ID if kind == "sse_scoped" else "other")
            lock = listener._ScopedModelListener__lock
        model.subscribe(listener)
        history = owner.lock_observations = ControllerLockMonitor((owner.decisions.admission, registry), metrics).observations
        auth = ApiKeyStore()
        token = auth.create_api_key("test", ["admin"])["secret"]
        app = WebApp(context, owner, auth_store=auth)
        PerformanceDiagnosticsHandler(context, owner).add_routes(app)
        client = TestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})

        def report():
            return client.get("/server/admin/performance-diagnostics/v1").json["controller_locks"]

        def update(publications, replies):
            timing = dict(generation=generation, submitted_ns=str(monotonic_ns()), callback_ns=str(monotonic_ns()))
            with history.render_publication(timing):
                result = model.publish_active_lftp_root_counters(
                    {root.file_id: ActiveProgressOverlay(50, 500, None, None)},
                    {root.file_id: (6, "pget")}, lambda _: True,
                )
            self.assertEqual(({root.file_id}, "accepted"), result)

        turn = RuntimeTurn(
            MagicMock(), CommandPhases(MagicMock(), MagicMock(), MagicMock()),
            RuntimeTurnWork(MagicMock(), MagicMock(), update, MagicMock(), MagicMock()),
            context=lambda: context, persist=lambda: owner._Controller__persist,
            poll_correlation=lambda: None, logger=owner.logger, decisions=owner.decisions,
        )
        waiting = Event()
        start = history.start

        def observe(*args):
            wait = start(*args)
            waiting.set()
            return wait

        with patch.object(history, "start", side_effect=observe), ThreadPoolExecutor(1) as pool:
            with lock:
                future = pool.submit(turn.run)
                if kind == "other_scope":
                    future.result(3)
                else:
                    self.assertTrue(waiting.wait(3))
                    live = report()
                    self.assertFalse(future.done())
                    self.assertIsNone(live["holds"]["model_listeners"])
                    self.assertEqual("waiting", live["waits"][0]["result"])
                    active, = live["render_publications"]
                    self.assertEqual("running", active["result"])
                    self.assertIsNone(active["render_wait_sequences"])
                    self.assertIsNone(active["render_wait_us"])
            future.result(3)
        sample = report()
        self.assertNotIn("private-fixture", json.dumps(sample))
        self.assertEqual([], sample["progress"])
        attempt, = sample["render_publications"]
        self.assertNotIn("accepted_ns", attempt)
        self.assertEqual("returned", attempt["result"])
        self.assertEqual(0, attempt["ready_to_render_wait_us"])
        if kind == "other_scope":
            self.assertEqual([], sample["waits"])
            self.assertEqual(0, attempt["render_wait_us"])
        else:
            wait, = sample["waits"]
            self.assertEqual(kind, wait["lock"])
            self.assertIn("model_version_", wait["site"])
            self.assertIn("_render_listener_control:", wait["initial_owner"]["site"])
            self.assertEqual(attempt["turn_ns"], wait["writer_turn_ns"])
            self.assertEqual([wait["sequence"]], attempt["render_wait_sequences"])
            self.assertEqual(wait["wait_us"], attempt["render_wait_us"])
            self.assertGreater(wait["wait_us"], 0)
            self.assertIsNotNone(listener.take_next_event())
        self.assertEqual(500, model.published_file(root.file_id).transferred_size)
        self.assertTrue(model.discard_listener(listener))
        listener.close()
        reference = weakref.ref(listener)
        del listener
        gc.collect()
        self.assertIsNone(reference())
        metrics.reset()
        self.assertEqual([], report()["render_publications"])

    def test_writer_wait_visible_during_publication_and_after_release(self):
        from controller.lock_observation import direct_publication
        from controller.observed_lock import ControllerLockMonitor, ObservedLock
        from controller.peer_observation import PeerObservations, observe_native_poll
        from controller.runtime_turn import CommandPhases, RuntimeTurn, RuntimeTurnWork
        from model import ModelFile

        context = MagicMock()
        context.args.html_path = "/tmp"
        context.config = Config()
        context.breadcrumb_trace = None
        enabled = True
        metrics = context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: enabled)
        generation = metrics.duration_generation()
        owner = _controller()
        lock = ObservedLock("model_listeners", owner.logger)
        model = owner._Controller__model = Model(listeners_lock=lock)
        model.start_download_snapshots()
        owner.peer_observations = PeerObservations()
        monitor = ControllerLockMonitor((owner.decisions.admission, lock), metrics)
        history = owner.lock_observations = monitor.observations
        auth = ApiKeyStore()
        token = auth.create_api_key("test", ["admin"])["secret"]
        app = WebApp(context, owner, auth_store=auth)
        PerformanceDiagnosticsHandler(context, owner).add_routes(app)
        client = TestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})
        path = "/server/admin/performance-diagnostics/v1"

        def report():
            return client.get(path).json

        def update(publications, replies):
            # Real native observation identity checks, synthetic completed poll.
            rows = []
            stamp = monotonic_ns()
            receipt = SimpleNamespace(accepted_ns=stamp, epoch=1, statuses=rows, complete=True, poll=None)
            timing = dict(generation=generation, end_ns=str(stamp), callback_ns=str(stamp), harvest_ns=str(stamp))
            state = SimpleNamespace(latest=receipt, origin=lambda _: receipt, native_observation=timing)
            intake = SimpleNamespace(source="fresh", healthy=True,
                                     observation=SimpleNamespace(completed=True, polled_rows=rows))
            observe_native_poll(SimpleNamespace(_lftp_status=state, peer_observations=owner.peer_observations),
                                SimpleNamespace(epoch=1), SimpleNamespace(intake=intake, complete=True))
            with direct_publication():
                model.add_file(ModelFile("private-fixture", False))

        turn = RuntimeTurn(
            MagicMock(), CommandPhases(MagicMock(), MagicMock(), MagicMock()),
            RuntimeTurnWork(MagicMock(), MagicMock(), update, MagicMock(), MagicMock()),
            context=lambda: context, persist=lambda: owner._Controller__persist,
            poll_correlation=lambda: None, logger=owner.logger, decisions=owner.decisions,
        )
        waiting = Event()
        start = history.start

        def observe(*args):
            wait = start(*args)
            waiting.set()
            return wait

        with patch.object(history, "start", side_effect=observe), ThreadPoolExecutor(1) as pool:
            with lock:
                future = pool.submit(turn.run)
                self.assertTrue(waiting.wait(3))
                # Exercise the complete admin route while all preliminary
                # runtime probes are busy as well as the publication lock.
                holders = [_hold_lock(mutex) for mutex in (
                    owner._Controller__command_queue.mutex, owner._Controller__work_state_lock,
                    owner._Controller__command_flow_lock, owner._Controller__persist._ControllerPersist__lock,
                    owner._transfer_settings.lock,
                )]
                try:
                    current = report()
                    self.assertTrue(all(thread.is_alive() for thread, _ in holders))
                    self.assertTrue(all(not section["known"] for section in current["runtime_counts"].values()))
                    live = current["controller_locks"]
                finally:
                    for thread, release in holders:
                        release.set()
                        thread.join(2)
                self.assertFalse(future.done())
                self.assertEqual("waiting", live["waits"][0]["result"])
                self.assertIsNone(live["progress"][0]["direct_wait_us"])
            future.result(3)
        response = report()
        locks = response["controller_locks"]
        self.assertNotIn("private-fixture", json.dumps(locks))
        progress, = locks["progress"]
        wait, = locks["waits"]
        self.assertEqual(response["peer_placement"]["native_polls"][0]["accepted_ns"], progress["accepted_ns"])
        self.assertEqual(progress["turn_ns"], wait["writer_turn_ns"])
        self.assertEqual(wait["wait_us"], progress["direct_wait_us"])
        self.assertEqual([wait["sequence"]], progress["direct_wait_sequences"])
        self.assertEqual([], progress["ready_to_harvest_wait_sequences"])
        self.assertGreater(wait["wait_us"], 0)
        self.assertEqual("acquired", wait["result"])
        self.assertTrue(model.has_root_file("private-fixture"))
        with patch.object(history, "snapshot", side_effect=RuntimeError):
            self.assertEqual({"unavailable": "snapshot_failed"}, report()["controller_locks"])
        metrics.reset()
        self.assertEqual([], report()["controller_locks"]["waits"])
        enabled = False
        self.assertNotIn("controller_locks", report())

    def test_trace_health_separates_full_queues_from_other_failures_and_writer_restarts(self):
        context = MagicMock()
        context.args.html_path = "/tmp"
        context.config = Config()
        context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        enabled = False
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        trace = BreadcrumbTraceCollector(
            lambda: enabled, max_entries=8, durable_enabled=True, durable_path=directory.name,
        )
        self.addCleanup(trace.close)
        context.breadcrumb_trace = trace
        controller = _controller()
        auth = ApiKeyStore()
        token = auth.create_api_key("test", ["admin"])["secret"]
        app = WebApp(context, controller, auth_store=auth)
        PerformanceDiagnosticsHandler(context, controller).add_routes(app)
        client = TestApp(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + token})

        def health():
            return client.get("/server/admin/performance-diagnostics/v1").json["trace_health"]

        emitter = trace.create_emitter()
        self.assertEqual("disabled", emitter.record("test", "inactive"))
        self.assertEqual(0, health()["ingress"]["normal_queue_full"])
        self.assertFalse(health()["durable"]["known"])
        enabled = True
        trace.sync_enabled_state()
        spool = trace._BreadcrumbTraceCollector__durable_spool
        for lane, category, ingress, durable in (
            ("normal", "model.progress", trace._BreadcrumbTraceCollector__normal_external_records, spool.normal_queue),
            ("critical", "queue.lifecycle", trace._BreadcrumbTraceCollector__critical_external_records, spool.critical_queue),
        ):
            for error in (Full, OSError):
                with patch.object(ingress, "put_nowait", side_effect=error):
                    self.assertEqual("dropped", emitter.record("test", "event", category=category))
                with patch.object(durable, "put_nowait", side_effect=error):
                    self.assertEqual("retained", trace.record("test", error.__name__, category=category))
            report = health()
            self.assertEqual(2, report["ingress"][lane + "_rejected"])
            self.assertEqual(2, report["durable"][lane + "_lost"])
            for stage in ("ingress", "durable"):
                self.assertEqual(1, report[stage][lane + "_queue_full"])

        self.assertEqual(8, report["ingress"]["normal_capacity"])
        self.assertEqual(192, report["durable"]["normal_capacity"])
        self.assertEqual(0, report["durable"]["writer_failures"])
        self.assertEqual("enqueued", emitter.record("test", "recovered"))
        enabled = False
        trace.sync_enabled_state()
        enabled = True
        trace.sync_enabled_state()
        restarted = health()
        self.assertGreater(restarted["durable"]["writer_generation"], report["durable"]["writer_generation"])
        self.assertEqual(0, restarted["durable"]["normal_queue_full"])
        self.assertEqual(1, restarted["ingress"]["normal_queue_full"])

    def test_authenticated_endpoint_composes_fixed_counts_and_trace_health(self):
        controller = _controller()
        controller._Controller__command_queue.put(
            Controller.Command(Controller.Command.Action.QUEUE, "private-file-id")
        )
        controller.memory_census = SimpleNamespace(snapshot=MagicMock(side_effect=AssertionError("graph census invoked")))
        controller._Controller__lftp = MagicMock()

        context = MagicMock()
        context.logger.getChild.return_value = MagicMock()
        context.args.html_path = "/tmp"
        context.config = Config()
        context.status = MagicMock()
        context.performance_diagnostics = PerformanceDiagnosticsCollector(lambda: True)
        context.breadcrumb_trace = BreadcrumbTraceCollector(lambda: True)
        context.breadcrumb_trace.ingress_snapshot = MagicMock(side_effect=AssertionError("blocking ingress snapshot invoked"))
        context.breadcrumb_trace.durable_snapshot = MagicMock(side_effect=AssertionError("blocking durable snapshot invoked"))

        auth_store = ApiKeyStore()
        admin_secret = auth_store.create_api_key("unit-admin", ["admin"])["secret"]
        read_secret = auth_store.create_api_key("unit-reader", ["read"])["secret"]
        baseline_size = len(json.dumps(context.performance_diagnostics.snapshot()))
        web_app = WebApp(context, controller, auth_store=auth_store)
        PerformanceDiagnosticsHandler(context, controller).add_routes(web_app)
        client = TestApp(web_app)

        response = client.get(
            "/server/admin/performance-diagnostics/v1",
            extra_environ={"HTTP_AUTHORIZATION": "Bearer " + admin_secret},
        )
        payload = response.json

        self.assertEqual(200, response.status_int)
        self.assertEqual(1, payload["runtime_counts"]["command_queue"]["queued"])
        self.assertTrue(payload["runtime_counts"]["lftp_operations"]["known"])
        self.assertEqual(0, payload["runtime_counts"]["lftp_operations"]["count"])
        controller._Controller__model = MagicMock()
        controller._Controller__model_lock = RLock()
        controller.request_lftp_reconfigure()
        pending = client.get(
            "/server/admin/performance-diagnostics/v1",
            extra_environ={"HTTP_AUTHORIZATION": "Bearer " + admin_secret},
        ).json["runtime_counts"]["lftp_operations"]
        self.assertTrue(pending["known"])
        self.assertEqual(1, pending["count"])
        self.assertEqual(0, payload["trace_health"]["ingress"]["critical_rejected"])
        self.assertIn("critical_lost", payload["trace_health"]["durable"])
        self.assertLess(len(response.body) - baseline_size, 4096)
        self.assertNotIn("private-file-id", response.text)
        controller.memory_census.snapshot.assert_not_called()
        controller._Controller__lftp.assert_not_called()
        denied = client.get(
            "/server/admin/performance-diagnostics/v1",
            extra_environ={"HTTP_AUTHORIZATION": "Bearer " + read_secret},
            status=403,
        )
        self.assertEqual(403, denied.status_int)


class TestBreadcrumbDiagnosticProjection(unittest.TestCase):
    def test_projects_loss_counters_without_records_or_private_metadata(self):
        collector = BreadcrumbTraceCollector(lambda: True)
        critical = collector._BreadcrumbTraceCollector__critical_ingress_rejected_count
        normal = collector._BreadcrumbTraceCollector__normal_ingress_rejected_count
        with critical.get_lock():
            critical.value = 3
        with normal.get_lock():
            normal.value = 2
        collector._BreadcrumbTraceCollector__ingress_unresolved = 4
        collector.record("private-source", "private-message", {"path": "C:/private/item"})

        health = collector.performance_diagnostic_health_snapshot()

        self.assertTrue(health["ingress"]["known"])
        self.assertFalse(health["ingress"]["pending_known"])
        self.assertEqual(3, health["ingress"]["critical_rejected"])
        self.assertEqual(2, health["ingress"]["normal_rejected"])
        self.assertEqual(4, health["ingress"]["unresolved"])
        self.assertNotIn("private-source", json.dumps(health))
        self.assertNotIn("private-message", json.dumps(health))
        self.assertNotIn("C:/private/item", json.dumps(health))
        collector_lock = collector._BreadcrumbTraceCollector__lock
        thread, release = _hold_lock(collector_lock)
        try:
            busy = collector.performance_diagnostic_health_snapshot()
        finally:
            release.set()
            thread.join(1)
        self.assertFalse(busy["ingress"]["known"])
        self.assertEqual("collector_busy", busy["ingress"]["reason"])

        collector._BreadcrumbTraceCollector__critical_ingress_rejected_count = object()
        failed = collector.performance_diagnostic_health_snapshot()
        self.assertFalse(failed["ingress"]["known"])
        self.assertEqual("counter_read_failed", failed["ingress"]["reason"])
        lifecycle_lock = collector._BreadcrumbTraceCollector__durable_lifecycle_lock
        lifecycle_lock.acquire()
        try:
            health = collector.performance_diagnostic_health_snapshot()
        finally:
            lifecycle_lock.release()
        self.assertFalse(health["durable"]["known"])
        self.assertEqual("durable_lifecycle_busy", health["durable"]["reason"])
        absent = collector.performance_diagnostic_health_snapshot()["durable"]
        self.assertFalse(absent["known"])
        self.assertIsNone(absent["lost"])
        self.assertEqual("durable_cache_incomplete", absent["reason"])

        collector._BreadcrumbTraceCollector__durable_last_snapshot = {"lost": 0}
        incomplete = collector.performance_diagnostic_health_snapshot()["durable"]
        self.assertFalse(incomplete["known"])
        self.assertIsNone(incomplete["accepted"])
        self.assertEqual("durable_cache_incomplete", incomplete["reason"])

    def test_durable_loss_counters_are_projected_from_the_spool_owner(self):
        with tempfile.TemporaryDirectory() as directory:
            spool = BreadcrumbDurableSpool(os.path.join(directory, "trace.jsonl"))
            collector = BreadcrumbTraceCollector(lambda: True)
            collector._BreadcrumbTraceCollector__durable_spool = spool
            try:
                spool._BreadcrumbDurableSpool__record_loss(True)
                spool._BreadcrumbDurableSpool__record_loss(False)

                health = collector.performance_diagnostic_health_snapshot()["durable"]

                self.assertTrue(health["known"])
                self.assertEqual(2, health["lost"])
                self.assertEqual(1, health["critical_lost"])
                self.assertEqual(1, health["normal_lost"])
                self.assertNotIn(directory, json.dumps(health))

                with spool._BreadcrumbDurableSpool__lock:
                    del spool._BreadcrumbDurableSpool__health["lost"]
                incomplete = collector.performance_diagnostic_health_snapshot()["durable"]
                self.assertFalse(incomplete["known"])
                self.assertIsNone(incomplete["lost"])
                self.assertEqual("durable_health_incomplete", incomplete["reason"])

                spool_lock = spool._BreadcrumbDurableSpool__lock
                thread, release = _hold_lock(spool_lock)
                try:
                    busy = collector.performance_diagnostic_health_snapshot()["durable"]
                finally:
                    release.set()
                    thread.join(1)
                self.assertFalse(busy["known"])
                self.assertEqual("durable_spool_busy", busy["reason"])
            finally:
                spool.close(0.5)


if __name__ == "__main__":
    unittest.main()
