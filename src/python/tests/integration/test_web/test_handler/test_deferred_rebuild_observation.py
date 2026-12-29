"""Exercise the updater's wake decisions through the admin sampler."""

import json
import time
from unittest.mock import Mock

import pytest
from webtest import TestApp as Client

from common.performance_diagnostics import DEFERRED_MOVE_SOURCES, PerformanceDiagnosticsCollector
from controller import Controller, model_updater
from controller.lftp_status_intake import LftpStatusIntake, LftpStatusObservation
from controller.peer_observation import PeerObservations, observe_deferred_rebuild
from model import ModelFile
from model.transfer import TransferPoll
from tests.integration.test_web.test_web_app import BaseTestWebApp
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _status, _submit
from web import WebAppBuilder


ADMIN = "/server/admin/performance-diagnostics/v1"


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("mode", ["enabled", "disabled", "broken"])
def test_deferred_rebuilds_survive_admin_sampling(tmp_path, monkeypatch, pair, mode):
    web = BaseTestWebApp()
    web.setUp()
    try:
        with _downloads(tmp_path) as controller:
            peer = ModelFile.build_file_id("peer", pair)
            queued = _submit(controller, Controller.Command.Action.QUEUE, peer)
            _drive(controller, lambda: queued)
            assert queued == ["ok"]
            controller.peer_observations = PeerObservations()
            diagnostics = PerformanceDiagnosticsCollector(lambda: mode != "disabled")
            controller._Controller__context.performance_diagnostics = web.context.performance_diagnostics = diagnostics
            app = WebAppBuilder(web.context, controller, web.auto_queue_persist, web.auth_store).build()
            client = Client(app, extra_environ={"HTTP_AUTHORIZATION": "Bearer " + web.integration_admin_secret})
            assert client.get(ADMIN).json["enabled"] is (mode != "disabled")
            if mode == "broken":
                monkeypatch.setattr(controller.peer_observations, "append_rebuild", Mock(side_effect=RuntimeError))

            # Supply simultaneous signals without granting physical placement authority.
            updater = controller._Controller__updater
            history = updater._ModelUpdater__retirement_history
            pending = controller._pending_completions
            regular = Mock(side_effect=[True, False])
            stage = Mock(return_value=True)
            monkeypatch.setattr(pending.regular, "observe", regular)
            monkeypatch.setattr(model_updater, "needs_stage_display", stage)
            monkeypatch.setattr(history._directory, "take_changed", Mock(side_effect=[True, False]))
            monkeypatch.setattr(history.reads, "take_ready", Mock(side_effect=[True, False]))
            monkeypatch.setattr(history._folder_reads, "take_ready", Mock(side_effect=[True, False]))
            monkeypatch.setattr(pending.folders, "reconcile", Mock(side_effect=[True, False]))
            monkeypatch.setattr(model_updater.CompletionGate, "needs_rebuild", Mock(side_effect=[True, False]))
            monkeypatch.setattr(controller._root_retries, "deferred_recovery_ids", Mock(return_value={peer}))
            state = controller._lftp_status
            state.retry_active = True
            epoch = controller._Controller__progress_publication_epoch

            def poll():
                row = _status(1, pair, progress)
                row.remote_path = str(tmp_path / pair / "remote" / "peer")
                row.local_path = str(tmp_path / pair / "stage") + "/"
                raw = (peer, pair, row.remote_path, row.local_path, row.type, row.state, row.job_correlation)
                rows = [row]
                state.accept_native(TransferPoll(rows, True, True, (raw,), True), epoch, None)
                return rows, True

            controller._get_lftp_status_snapshot = poll
            start = time.monotonic_ns()
            accepted = []
            for progress in (10, 20):
                state.refresh_at()
                controller.runtime_turn.run()
                accepted.append(str(state.adopted.accepted_ns))
                assert controller.get_model_root_updates(pair, [peer])["records"][0]["transferred_size"] == progress
                assert not (tmp_path / pair / "final" / "peer").exists()
            assert regular.call_count == 2 and stage.call_count == 1
            sample = tmp_path / "sample.json"
            sample.write_bytes(client.get(ADMIN + "?limit=4").body)
            payload = json.loads(sample.read_bytes())
            if mode == "disabled":
                assert "peer_placement" not in payload
                return
            counters = payload["counters"]
            assert counters["model_rebuild_deferred_move_pending"] == 5
            assert all(counters["model_rebuild_" + name] == 1 for name in DEFERRED_MOVE_SOURCES)
            events = payload["peer_placement"]["deferred_rebuilds"]
            if mode == "broken":
                assert controller.peer_observations.append_rebuild.call_count == 5 and not events
                return
            assert [row["causes"] for row in events] == [
                ["regular_release"], ["history_regular", "history_folder", "history_directory"],
                ["completion_gate", "folder_handoff"], ["recovery_retry"], ["omitted_stage"],
            ]
            assert [row["accepted_ns"] for row in events] == [accepted[0]] * 4 + [accepted[1]]
            assert all(row["epoch"] == epoch and row["source"] == "fresh_healthy"
                       and start <= int(row["accepted_ns"]) <= int(row["requested_ns"]) <= time.monotonic_ns()
                       for row in events)
            assert "peer" not in json.dumps(events) and str(tmp_path) not in json.dumps(events)
            # Equal rows in a copied list are not the adopted native receipt.
            copied = LftpStatusIntake("cached_inflight", list(state.rows), LftpStatusObservation("inflight"))
            for _ in range(70):
                observe_deferred_rebuild(controller, epoch, copied, **{"folder_handoff": True, str(tmp_path): True})
            observed = client.get(ADMIN).json["peer_placement"]
            rows = observed["deferred_rebuilds"]
            assert len(rows) == observed["rebuild_limit"] == 64
            assert [r["sequence"] for r in rows] == list(range(12, 76))
            assert all(r["causes"] == ["folder_handoff"] and r["accepted_ns"] is None for r in rows)
            client.post(ADMIN + "/reset")
            assert not client.get(ADMIN).json["peer_placement"]["deferred_rebuilds"]
    finally:
        web.tearDown()
        web.doCleanups()
