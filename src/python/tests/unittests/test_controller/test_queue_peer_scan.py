"""Queue must keep an unrelated, already published temporary writer's reading."""

import os
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime
from threading import Event
from unittest.mock import patch

import pytest

from common import Constants
from controller import Controller
from controller.render_progress import RenderProgress
from controller.scan.contract import Traversal
from controller.scan.coverage import TraversalGaps
from controller.scan.progressive import _ProgressiveScanAccumulator
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive, _submit
from tests.unittests.test_controller.test_render_progress import _blocked, _stage_backed_jobs, _Subscriber
from tests.unittests.test_controller.test_scan.test_inventory import root, sample
from tests.unittests.test_controller.test_scan.test_partial_coverage import _denied, _during_local_scan


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX traversal")
@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", ["renewed", "renewed_ready", "renewed_reset", "renewed_expired", "renewed_replaced",
                                     "steady", "restart", "replacement", "reset", "consecutive", "consecutive_replaced",
                                     "consecutive_restart", "consecutive_cancel", "consecutive_reset",
                                     "consecutive_expired", "consecutive_stopped",
                                     "consecutive_late_session", "consecutive_late_lifecycle",
                                     "consecutive_pre_ack", "consecutive_pre_ack_ready",
                                     "consecutive_pre_ack_cancel", "consecutive_pre_ack_superseded",
                                     "consecutive_pre_ack_taken"])
def test_disjoint_queue_with_partial_local_inventory(tmp_path, pair, change):
    final = tmp_path / "one" / "final"
    with _downloads(tmp_path) as controller, _denied(final / "unrelated"):
        local = controller._Controller__local_scan_process
        for scanner in local._ScannerProcess__scanner._MultiPathLocalScanner__scanners:
            scanner._LocalScanner__use_temp_file = True
            for source in (scanner._LocalScanner__scanner, scanner._LocalScanner__staging_scanner):
                source.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        (final / "a-hold").mkdir()
        local.run_loop()
        controller.runtime_turn.run()
        keys, command = _stage_backed_jobs(controller, tmp_path, pair, waiting=0)
        state = controller._lftp_status
        model = controller._Controller__model
        owner = controller._Controller__lftp_owner
        frame = command.return_value

        def count(n):
            return frame.replace("got 60 of 100 (60%)", f"got {n} of 100 ({n}%)")

        command.return_value = count(30)
        state.refresh_at()
        assert controller._get_lftp_status_snapshot() is None
        prior = owner.status_future.result(timeout=2)
        consume = state.consume

        def settle(*args, **kwargs):
            result = consume(*args, **kwargs)
            if result.fresh_healthy:
                state.refresh_at(state.expires_at)
            return result

        with patch.object(state, "consume", settle):
            controller.runtime_turn.run()
        assert state.adopted.statuses is prior.statuses and command.call_count == 1
        assert model.get_file(keys[0]).transferred_size == 30
        scans = controller.scans
        survey = scans.evidence().progressive.partial_inventory("one")
        assert survey is not None
        assert survey.observe("other.bin").state == "absent"

        consecutive = change.startswith("consecutive")
        operator = controller._Controller__updater
        epoch = controller._Controller__progress_publication_epoch
        sent, release, ingress = Event(), Event(), Event()
        listener = _Subscriber(model, keys[0])
        model.add_listener(listener)
        target = ModelFile.build_file_id("next.bin", pair)
        observe = RenderProgress.observe
        preview = Event()

        def observed(lane, poll):
            result = observe(lane, poll)
            preview.set()
            state.refresh_at(state.expires_at)
            assert ingress.wait(4)
            return result

        # Queue can supersede an in-flight read before its journal settles.
        # Distinguish each response and require intake of the current future.
        readings = []

        def delayed(*args, **kwargs):
            if sent.is_set() and kwargs.get("status_poll"):
                assert release.wait(5)
                settled = terminal.call_count == 2
                reset = change in ("reset", "renewed_reset") or (change == "consecutive_reset" and settled)
                readings.append(0 if reset else 70 + len(readings))
                lines = count(readings[-1]).splitlines(keepends=True)
                lines.insert(4, "\tCommands queued:\n"
                             f"\t1. pget -c {tmp_path / pair / 'remote' / 'next.bin'} "
                             f"-o {tmp_path / pair / 'stage'}/\n")
                if settled:
                    lines.insert(5, f"\t2. pget -c {tmp_path / 'one' / 'remote' / 'waiting.bin'} "
                                 f"-o {tmp_path / 'one' / 'stage'}/\n")
                return "".join(lines)
            return count(50)

        renewed = change.startswith("renewed")
        if renewed:
            command.return_value = count(40)
            state.refresh_at()
            assert controller._get_lftp_status_snapshot() is None
            fresh = owner.status_future.result(timeout=2)
            committed = operator._checkpoint_ownership._committed
            prior_owner = committed[keys[0]]
            assert prior_owner.expiry == state.expires_at

        command.side_effect = delayed
        engine = controller._Controller__lftp
        with _during_local_scan(local, "a-hold"), \
                patch.object(engine, "queue", side_effect=lambda *a, **k: sent.set() or True) as terminal:
            try:
                with patch.object(RenderProgress, "observe", observed), _blocked(controller):
                    assert scans.resume_blocked("one", "other.bin")
                    assert preview.wait(2), listener.records
                    assert listener.ready.wait(2)
                    if renewed:
                        assert state.adopted.statuses is fresh.statuses
                        assert committed[keys[0]] is prior_owner and prior_owner.expiry < state.expires_at
                        assert [n for _, n in listener.records] == [40, 50]
                    assert model.published_file(keys[0]).transferred_size == 50
                    reason = scans.evidence().progressive.queue_peer_refresh_denial
                    assert reason("one", "other.bin", local.session_token) is None
                    assert reason("one", "unrelated", local.session_token) == "local_gap_overlap"
                    assert reason("two", "other.bin", local.session_token) == "access_denied"
                    if change == "restart":
                        local._ScannerProcess__session_token = "replacement"
                    elif change == "replacement":
                        stage = tmp_path / "one" / "stage" / "other.bin.lftp"
                        other = stage.with_suffix(".new")
                        other.write_bytes(stage.read_bytes())
                        other.replace(stage)
                        controller._Controller__active_scan_process.run_loop()
                    answer = _submit(controller, Controller.Command.Action.QUEUE, target)
                    ingress.set()
                    assert sent.wait(1)
                    assert command.call_count == (3 if renewed else 2)
                terminal.assert_called_once()
                if consecutive:
                    with patch.object(controller, "_get_lftp_status_snapshot", return_value=None):
                        _drive(controller, lambda: answer)
                else:
                    _drive(controller, lambda: answer and owner.status_future is not None)
                    pending = owner.status_future
                    assert not pending.done()
                assert answer == ["ok"] and state.adopted is None
                if renewed:
                    # Queue retained the measurement. Now render the older
                    # structural base before the next native read finishes.
                    assert model.published_file(keys[0]).transferred_size == 50
                    carried = committed[keys[0]]
                    assert carried.expiry == prior_owner.expiry and carried.publication_epoch == epoch + 1
                    if change == "renewed_expired":
                        committed[keys[0]] = replace(carried, expiry=datetime.min)
                    elif change == "renewed_replaced":
                        path = tmp_path / "one" / "stage" / "other.bin.lftp"
                        replacement = path.with_suffix(".new")
                        replacement.write_bytes(path.read_bytes())
                        replacement.replace(path)
                        controller._Controller__active_scan_process.run_loop()
                    with _blocked(controller):
                        assert owner.status_future is pending and not pending.done()
                        if change == "renewed_ready":
                            release.set()
                            receipt = pending.result(timeout=2)
                            assert receipt.complete and receipt.healthy
                            assert owner.status_future is pending and state.adopted is None
                    assert not controller._completion_custody().census_current()
                    if change in ("renewed_expired", "renewed_replaced"):
                        assert model.published_file(keys[0]).transferred_size == 40
                        return
                    if change == "renewed_ready":
                        values = [n for _, n in listener.records]
                        assert values == sorted(values)
                        assert set(values) <= {40, 50, readings[-1]}
                    else:
                        assert all(n == 50 for _, n in listener.records[1:])
                expected = 30 if change in ("restart", "replacement") else 50
                if change == "renewed_ready":
                    assert model.published_file(keys[0]).transferred_size in (50, readings[-1])
                else:
                    assert model.published_file(keys[0]).transferred_size == expected, listener.records
                if expected == 50 and not renewed:
                    assert listener.records and all(n == 50 for _, n in listener.records)
            finally:
                ingress.set()
                if not consecutive:
                    release.set()
            if consecutive:
                second = ModelFile.build_file_id("waiting.bin", "one")
                listener.ready.clear()
                ingress.clear()
                assert controller._Controller__progress_publication_epoch == epoch + 1
                # A normal status request can be submitted after Queue
                # dispatch and before the controller receives confirmation.
                pre_ack = change.startswith("consecutive_pre_ack")
                read_status = controller._get_lftp_status_snapshot
                with ExitStack() as stack, patch.object(RenderProgress, "observe", observed):
                    with _blocked(controller):
                        try:
                            pending = owner.status_future
                            release.set()
                            result = pending.result(timeout=2)
                            assert listener.ready.wait(1), listener.records
                            peer, = [row for row in result.statuses if row.file_id == keys[0]]
                            amount = peer.total_transfer_state.size_local
                            assert amount == readings[-1] == model.published_file(keys[0]).transferred_size
                            assert owner.status_future is pending and state.adopted is state.latest is None
                            assert scans.resume_blocked("one", "other.bin")
                            assert operator.queue_peer_denial(model.published_file(keys[0])) == "receipt"
                            assert not controller._completion_custody().census_current()
                            if change == "consecutive_cancel":
                                owner.discard_status(cancel=True)
                            elif change == "consecutive_expired":
                                state.expires_at = datetime.min
                            elif change == "consecutive_stopped":
                                controller._Controller__persist.stopped_file_names.add(keys[0])
                            elif change == "consecutive_restart":
                                local._ScannerProcess__session_token = "new-session"
                            elif change == "consecutive_replaced":
                                path = tmp_path / "one" / "stage" / "other.bin.lftp"
                                replacement = path.with_suffix(".new")
                                replacement.write_bytes(path.read_bytes())
                                replacement.replace(path)
                                controller._Controller__active_scan_process.run_loop()
                            stack.enter_context(patch.object(controller, "_get_lftp_status_snapshot", return_value=None))
                            sent.clear()
                            answer = _submit(controller, Controller.Command.Action.QUEUE, second)
                        finally:
                            ingress.set()
                        assert sent.wait(1)
                    if pre_ack:
                        assert owner.status_future is None
                        assert owner.discarded_queue_preview(keys[0], epoch + 1) is not None
                        release.clear()
                        assert read_status() is None
                        interim = owner.status_future
                        assert interim is not None and interim is not pending
                        if change in ("consecutive_pre_ack_ready", "consecutive_pre_ack_taken"):
                            release.set()
                            assert interim.result(timeout=2).complete
                        else:
                            assert not interim.done()
                        assert owner.discarded_queue_preview(keys[0], epoch + 1) is not None
                        if change == "consecutive_pre_ack_cancel":
                            owner.discard_status(cancel=True)
                        elif change == "consecutive_pre_ack_superseded":
                            owner.discard_status(refresh=True)
                        elif change == "consecutive_pre_ack_taken":
                            assert owner.take_status(owner.completed_status(), epoch + 1) == "accepted"
                        if change not in ("consecutive_pre_ack", "consecutive_pre_ack_ready"):
                            assert owner.discarded_queue_preview(keys[0], epoch + 1) is None
                        assert state.latest is state.adopted is None
                        assert not controller._completion_custody().census_current()
                    try:
                        _drive(controller, lambda: answer)
                    finally:
                        release.set()
                assert answer == ["ok"] and terminal.call_count == 2
                assert controller._Controller__progress_publication_epoch == epoch + 2
                assert owner.status_future is None and state.adopted is state.latest is None
                assert owner.discarded_queue_preview(keys[0], epoch + 1) is None
                if pre_ack and not interim.cancelled():
                    assert interim.result(timeout=2).complete
                if change in ("consecutive", "consecutive_reset", "consecutive_pre_ack",
                              "consecutive_pre_ack_ready") or change.startswith("consecutive_late_"):
                    assert model.published_file(keys[0]).transferred_size == amount, listener.records
                    assert [n for _, n in listener.records] == [50, amount]
                    assert not controller._completion_custody().census_current()
                    source = controller._Controller__model_builder.get_lftp_status(keys[0])
                    overlay = model.active_progress_overlay(keys[0])
                    assert state.queued_preview_base(source, overlay, epoch + 2) is source
                    assert state.queued_preview_base(source, replace(overlay), epoch + 2) is None
                    assert state.queued_preview_base(source, overlay, epoch + 3) is None
                    if change == "consecutive_late_session":
                        controller._Controller__active_scan_process._ScannerProcess__session_token = "replacement"
                    elif change == "consecutive_late_lifecycle":
                        controller.transfer_lifecycle.epochs[keys[0]] = controller.transfer_lifecycle.epoch(keys[0]) + 1
                    # A second disjoint Queue can force a cached rebuild
                    # before its native response is available.
                    release.clear()
                    try:
                        with _blocked(controller):
                            pending = owner.status_future
                            assert pending is not None and not pending.done()
                        if change.startswith("consecutive_late_"):
                            assert model.published_file(keys[0]).transferred_size != amount
                            return
                        assert model.published_file(keys[0]).transferred_size == amount, listener.records
                        assert all(n == amount for _, n in listener.records[1:])
                    finally:
                        release.set()
                else:
                    assert model.published_file(keys[0]).transferred_size == 30
            if change in ("steady", "reset", "renewed", "renewed_ready", "renewed_reset", "consecutive", "consecutive_reset",
                          "consecutive_pre_ack", "consecutive_pre_ack_ready"):
                receipt = pending.result(timeout=2)
                assert receipt.healthy and receipt.complete and len(receipt.statuses) == (4 if consecutive else 3)
                peer, = [row for row in receipt.statuses if row.file_id == keys[0]]
                assert peer.total_transfer_state.size_local == readings[-1]
                assert command.call_count == (3 if renewed else 2) + len(readings)
                extra = int(consecutive and pre_ack and not interim.cancelled())
                assert len(readings) - extra in ((2, 3) if consecutive else (1, 2))

                with patch.object(state, "consume", settle):
                    controller.runtime_turn.run()

                assert state.adopted.statuses is receipt.statuses and owner.status_future is None
                assert model.published_file(keys[0]).transferred_size == readings[-1]
                if consecutive:
                    assert not state._preview_bases


@pytest.mark.parametrize("suffix", ["", ".lftp", ".lftp-pget-status", ".lftp.lftp-pget-status"])
def test_queue_peer_denial_tracks_only_the_first_refresh_and_checks_aliases(suffix):
    progress = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    denial = progress.queue_peer_refresh_denial
    event = sample("one", 1, [], failed=True)
    name = "blocked" + suffix
    event.failed_local_namespace_by_pair = {"one": frozenset({name})}
    event.recoverable_failure_path_pair_ids = event.local_access_denied_pairs = {"one"}
    gaps = TraversalGaps(staging=frozenset({(name,)}))
    event.partial = {"one": Traversal(gaps, [], frozenset({name}))}
    progress.apply([event], {"one"})
    assert progress.partial_inventory("one") is not None
    assert denial("one", "peer", "run") == "access_denied"
    progress.apply([sample("one", 2, [], complete=False)], {"one"})
    assert denial("one", "blocked", "run") == "local_gap_overlap"
    assert denial("one", "peer", "run") is None
    assert denial("one", "peer", "old") == "access_denied"
    assert progress.access_denied("one", "peer")
    progress.apply([sample("one", 2, [root("one", 12, "peer")], complete=False)], {"one"})
    assert denial("one", "peer", "run") == "access_denied"
    assert denial("one", "other", "run") is None
    progress.apply([sample("one", 3, [], complete=False)], {"one"})
    assert denial("one", "other", "run") == "access_denied"
