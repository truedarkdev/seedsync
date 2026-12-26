"""Exercise native folder Queue when a completed staging leaf moves to Final."""

from copy import deepcopy
from datetime import datetime
import os
from pathlib import Path
import shutil
import subprocess
from threading import Event, RLock
import time
from urllib.parse import urlencode
from unittest.mock import Mock, patch

import pytest

from controller import Controller, queue_staging
from controller.queue_command import QueueCommand
from controller.queue_execution import QueueIssuer
from controller.controller import PendingQueueDispatch
from controller.placement_boundary import ChildPublicationBoundary
from controller.lftp_operation_owner import LftpStatusPoll
from controller.scan_drain import _pop_scan_updates
from controller.placement_commands import PlacementCommandScope
from controller.queue_admission import StagingQueueGuard
from controller.queue_admission import QueueStageRoute
from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerProcess
from lftp import Lftp, LftpError
from model import Model, ModelFile
from system import SystemFile
from tests.integration.test_web.test_handler import test_controller as controller_tests


@pytest.mark.skipif(os.name != "posix" or shutil.which("lftp") is None, reason="needs native Linux LFTP")
@pytest.mark.parametrize("case", [
    "pending-poll", "pending-poll-stop", "pending-poll-final-stop", "pending-poll-source-change",
    "pending-poll-equivalent-scan",
    "placement", "backend-failure", "removed-stage-parent", "wait-floor", "peer-scan", "no-proof", "stopped-leaf", "active-leaf", "collision",
    "checkpoint", "late-collision", "replaced-stage", "symlink-parent", "late-stop", "retry-owner-busy",
    "retry-owner-busy-bulk", "retry-late-stop", "retry-replaced-stage", "retry-source-change", "retry-expired",
])
def test_normal_queue_preserves_complete_staging_leaf_during_placement(case):
    fixture = controller_tests.TestControllerHandler()
    fixture.setUp()
    try:
        controller, _, app = fixture._build_real_authority_controller_composition()
        del controller.command_targets.identities
        del controller.get_model_summary
        controller._Controller__model = Model()
        controller._Controller__model_lock = RLock()
        builder = controller._Controller__model_builder
        updater = controller._Controller__updater
        pair, peer = "pair-a", "peer"
        name, completed, partial, missing, history = "Queue root", "nested/complete.bin", "partial.bin", "new.bin", "history.bin"
        file_id = ModelFile.build_file_id(name, pair)
        child_name = f"{name}/{completed}"
        child_id = ModelFile.build_file_id(child_name, pair)
        final, remote, stage, peer_root = (Path(fixture.temp_dir) / part for part in ("final", "remote", "stage", "peer"))
        for root in (final, remote, stage):
            (root / name).mkdir(parents=True)
        peer_root.mkdir()
        stamp = 1_700_000_000_000_000_000
        complete_contents = b"complete source" * 1024
        history_contents = b"verified historical final" * 400
        partial_contents = b"partially fetched" * 400
        local_entries = [(stage, completed, complete_contents), (final, history, history_contents)]
        if case == "collision":
            local_entries.append((final, completed, complete_contents))
        for root, leaf, content in [*local_entries, (remote, completed, complete_contents),
                                    (remote, partial, partial_contents), (remote, missing, b"new data"),
                                    (remote, history, history_contents)]:
            path = root / name / leaf
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            os.utime(path, ns=(stamp, stamp))
        partial_path = stage / name / partial
        partial_path.write_bytes(partial_contents[:1024])
        os.utime(partial_path, ns=(stamp, stamp))
        stage_leaf, final_leaf = stage / child_name, final / child_name
        stage_inode = stage_leaf.stat().st_ino
        if case == "checkpoint":
            stage_leaf.rename(str(stage_leaf) + ".lftp")
            Path(str(stage_leaf) + ".lftp.lftp-pget-status").write_text(
                f"size={len(complete_contents)}\n0.pos=1024\n0.limit={len(complete_contents)}\n", encoding="ascii",
            )
        historical_identity = (final / name / history).stat()
        paths = controller._Controller__path_pairs_by_id[pair]
        paths.enabled, paths.local_path, paths.remote_path = True, str(final), str(remote)
        controller._Controller__path_pair_staging_paths[pair] = str(stage)

        def scanner(*sources):
            process = ScannerProcess(MultiPathLocalScanner(list(sources)), interval_in_ms=0, verbose=False)
            fixture.addCleanup(process.close_queues)
            return process

        local = scanner(LocalScanner(str(final), staging_path=str(stage), path_pair_id=pair, use_temp_file=True),
                        LocalScanner(str(peer_root), path_pair_id=peer, use_temp_file=True))
        source = scanner(LocalScanner(str(remote), path_pair_id=pair, use_temp_file=False))
        controller._Controller__local_scan_process = local
        controller._Controller__remote_scan_process = source
        fixture.addCleanup(controller._collisions.shutdown)
        backend = Lftp.__new__(Lftp)
        backend.logger = controller.logger
        backend._Lftp__last_status_poll_healthy = True
        backend._Lftp__net_socket_buffer = ""
        backend._status_with_private_census = Mock(return_value=([], True, True))
        controller._Controller__lftp = backend
        controller._lftp_status.next_poll_at = datetime.now()
        # A placement owner can still be preparing while Queue is requested.
        placement_token = controller._reserve_move_attempt(child_id)
        assert placement_token is not None
        source.run_loop()
        local.run_loop()
        updater.update()
        controller._Controller__lftp_owner.status_future.result(timeout=3)
        for _ in range(5):
            updater.update()
        controller._release_move_attempt(child_id, placement_token)
        selected = controller._Controller__model.get_file(file_id)
        if case == "collision":
            assert builder.has_unresolved_staging_collision(file_id)
            assert builder.get_queue_staging_leaves(file_id) == ()
            return
        if case == "checkpoint":
            assert builder.get_queue_staging_leaves(file_id) == ()
            assert Path(str(stage_leaf) + ".lftp").stat().st_ino == stage_inode
            return
        assert stage_leaf.is_file() and not final_leaf.exists()
        proof = controller.scans.proof(selected, allow_reconciled=True)
        assert proof is not None
        if case == "wait-floor":
            # Use a single scanner snapshot. Waiting must not depend on a diagnostic replay.
            accumulator = controller._Controller__progressive_local_scan_state
            scope = (proof[1], proof[2] + 1, proof[2] + 1)
            with patch.object(local, "root_scan_authority_snapshot", return_value=scope) as snapshot, \
                    patch.object(type(accumulator), "current_root_scan_source_with_proof_diagnostic") as detail:
                wait = controller._Controller__queue_staging_plan(selected, wait_for_local_scan=True)
            assert wait.scan_floor == (proof[1], proof[2] + 1)
            snapshot.assert_called_once_with(pair)
            detail.assert_not_called()
            return
        if case == "peer-scan":
            local.prioritize_scan(peer)
            local.run_loop()
            assert local.generation > proof[2]
            assert local.root_scan_authority_snapshot(pair)[2] <= proof[2]
            peer_id = ModelFile.build_file_id(name, peer)
            controller._Controller__pending_queues._pending[peer_id] = PendingQueueDispatch(0, name, peer)
        if case == "no-proof":
            builder.adopt_local_root_scan_sources({})
        elif case == "stopped-leaf":
            controller._Controller__persist.stopped_file_names.add(child_id)
        elif case == "active-leaf":
            controller._Controller__pending_queues._pending[child_id] = PendingQueueDispatch(0, child_name, pair)

        if case in ("no-proof", "stopped-leaf", "active-leaf"):
            assert controller._Controller__queue_staging_plan(selected) is QueueStageRoute.REFUSED
            return
        assert [leaf.relative_path for leaf in controller._Controller__queue_staging_plan(selected).leaves] == [completed]

        native_results = []

        def native_queue(command, **_kwargs):
            if case == "backend-failure":
                native_results.append((command, None))
                raise LftpError("fixture native Queue failure")
            result = subprocess.run(("lftp", "-c", "open file:///; set cmd:fail-exit yes; " + command + "; sleep 1; jobs; exit"),
                                    check=True, capture_output=True, timeout=12, text=True)
            native_results.append((command, result.returncode))

        backend._Lftp__run_command = native_queue
        enqueue = controller.queue_command
        release_verifier = Event()
        persisted = Mock()
        controller._Controller__persist_controller_state = persisted
        callback, attached = Mock(), Mock()
        results, custody_checks = [], []
        awaiting_status = []
        exclusions = Mock(wraps=controller._Controller__transfer_exclude_patterns)
        retry = case.startswith("retry-")

        def await_operation(future):
            until = time.monotonic() + 15
            while not future.done() and time.monotonic() < until:
                controller.decisions.serve()
                time.sleep(0.005)
            return future.result(timeout=0)

        def drain(command):
            controller.decisions.start()
            command.add_callback(callback)
            if case.startswith("pending-poll"):
                # The previous healthy snapshot loses authority at poll submission.
                assert controller._get_lftp_status_snapshot() is None
                poll = controller._Controller__lftp_owner.status_future
                assert poll is not None
            enqueue(command)
            controller._Controller__process_commands()
            if case.startswith("pending-poll"):
                intent = controller._Controller__deferred_queue_intents[file_id]
                assert intent.staging_scan_wait.scan_floor == proof[1:]
                controller._Controller__process_commands()
                assert not native_results and file_id not in controller._Controller__pending_queues
                awaiting_status.append((controller._Controller__pending_queues.sequence(file_id), exclusions.call_count))
                callback.on_failure.assert_not_called()
                callback.on_success.assert_not_called()
                if case == "pending-poll-final-stop":
                    duplicate = Controller.Command(Controller.Command.Action.QUEUE, file_id)
                    duplicate.add_callback(attached)
                    enqueue(duplicate)
                    controller._Controller__process_commands()
                    assert intent.command.callbacks[-1] is attached
                    attached.on_failure.assert_not_called()
                    attached.on_success.assert_not_called()
                if case == "pending-poll-stop":
                    controller._Controller__persist.stopped_file_names.add(child_id)
                poll.result(timeout=3)
                # Consume the real poll without also running the fixture's placement pass.
                snapshot = controller._get_lftp_status_snapshot()
                assert snapshot is not None and snapshot[1]
                controller._lftp_status.rows = snapshot[0]
                assert controller._completion_custody().census_current()
                if case == "pending-poll-final-stop":
                    read_stop = QueueCommand.stopped

                    def publish_stop_at_final_gate(*args, **kwargs):
                        if kwargs.get("final"):
                            controller._Controller__persist.stopped_file_names.add(file_id)
                        return read_stop(*args, **kwargs)

                    with patch.object(QueueCommand, "stopped", autospec=True, side_effect=publish_stop_at_final_gate):
                        controller._Controller__process_commands()
                    assert file_id in controller._Controller__persist.stopped_file_names
                    controller._Controller__process_commands()
                    return
                if case == "pending-poll-equivalent-scan":
                    previous = intent.staging_scan_wait.plan
                    assert previous.fingerprint is not None
                    assert builder.get_remote_source_root(file_id) is previous.source
                    leaves = builder.get_queue_staging_leaves(file_id)
                    (remote / "other-root.bin").write_bytes(b"separate remote root")
                    successor = scanner(LocalScanner(str(remote), path_pair_id=pair, use_temp_file=False))
                    controller._Controller__remote_scan_process = successor
                    successor.run_loop()
                    accepted = _pop_scan_updates(controller, "remote", successor)
                    assert accepted is not None and accepted.is_scan_final and not accepted.failed
                    builder.set_remote_files(accepted.files)
                    authority = controller._Controller__progressive_remote_scan_state
                    current, fingerprint = authority.accepted_root_source(pair, name)
                    assert current is builder.get_remote_source_root(file_id) and current is not previous.source
                    assert previous.fingerprint == fingerprint
                    assert builder.get_queue_staging_leaves(file_id) == leaves
                    controller._Controller__process_commands()
                    if file_id not in controller._Controller__pending_queues:
                        return
                elif case == "pending-poll-source-change":
                    dispatch = controller._queue_issuer().dispatch

                    def replace_remote_at_dispatch(*args):
                        current = builder.get_remote_source_root(file_id)
                        assert current is intent.staging_scan_wait.plan.source
                        leaves = builder.get_queue_staging_leaves(file_id)
                        replacement = deepcopy(current)
                        data = b"new remote sibling"
                        (remote / name / "added.bin").write_bytes(data)
                        os.utime(remote / name / "added.bin", ns=(stamp, stamp))
                        replacement.add_child(SystemFile("added.bin", len(data), False, mtime_ns=stamp))
                        builder.set_remote_files([replacement])
                        assert builder.get_remote_source_root(file_id) is replacement
                        assert builder.get_queue_staging_leaves(file_id) == leaves
                        return dispatch(*args)

                    with patch.object(QueueIssuer, "dispatch", side_effect=replace_remote_at_dispatch):
                        controller._Controller__process_commands()
                else:
                    controller._Controller__process_commands()
                if case == "pending-poll-stop" or (case == "pending-poll-source-change" and file_id not in controller._Controller__pending_queues):
                    return
            operation, = (op for op in controller._Controller__lftp_owner._operations if op.action == "queue")
            guard = operation.pending_dispatch.queue_guard
            assert isinstance(guard, StagingQueueGuard)
            assert file_id not in controller._Controller__persist.folder_resume_intents
            if retry:
                # Leave the first decision unserved. A retry must reacquire
                # all evidence and cannot reuse the timed-out permission.
                release_verifier.set()
                results.append(operation.future.result(timeout=3))
                assert results[-1].result is False
                assert results[-1].staging_authority.name == "WORK_LOCK_BUSY"
                assert not native_results
                assert file_id not in controller._Controller__persist.folder_resume_intents
                future = operation.future
                if case == "retry-expired":
                    command.queue_deadline_monotonic = time.monotonic() - 1
                status_future = controller._Controller__lftp_owner._executor.submit(lambda: "peer work completed")
                controller._Controller__lftp_owner._status = LftpStatusPoll(status_future)
                controller._Controller__drain_lftp_operations()
                if case == "retry-expired":
                    controller._Controller__drain_lftp_operations()
                    assert operation.pending_dispatch.queue_guard is None
                    return
                assert operation.future is not future
                assert controller._Controller__pending_queues._pending[file_id] is operation.pending_dispatch
                assert operation.pending_dispatch.queue_guard is guard
                assert controller._Controller__lftp_owner.status_future is None
                results.append(await_operation(operation.future))
                assert status_future.result(timeout=1) == "peer work completed"
            else:
                release_verifier.set()
                if case == "backend-failure":
                    with pytest.raises(LftpError, match="fixture native Queue failure"):
                        await_operation(operation.future)
                else:
                    results.append(await_operation(operation.future))
            assert file_id not in controller._Controller__persist.folder_resume_intents
            controller._Controller__drain_lftp_operations()
            controller._Controller__drain_lftp_operations()
            assert operation.pending_dispatch.queue_guard is None
            # The HTTP handler is synchronous here. Drive the same settlement
            # turn the running controller receives after a successful submit.
            if reset := controller._queue_resets.pending.get(file_id):
                callback.on_success.assert_not_called()
                reset.future.result(timeout=3)
                controller._Controller__process_commands()

        controller.queue_command = drain
        verify = queue_staging.has_custody

        def publish_before_mirror(*args):
            assert file_id in controller._Controller__pending_queues._pending
            assert release_verifier.wait(timeout=5)
            custody_checks.append(None)
            if retry and len(custody_checks) == 1:
                return verify(*args)
            if case in ("retry-source-change", "backend-failure"):
                return verify(*args)
            if case in ("late-collision", "replaced-stage", "late-stop", "retry-replaced-stage", "retry-late-stop"):
                final_leaf.parent.mkdir(parents=True, exist_ok=True)
                if case == "late-collision":
                    final_leaf.write_bytes(complete_contents)
                    os.utime(final_leaf, ns=(stamp, stamp))
                elif case in ("replaced-stage", "retry-replaced-stage"):
                    replacement = stage_leaf.with_suffix(".replace")
                    time.sleep(0.01)
                    replacement.write_bytes(complete_contents)
                    os.utime(replacement, ns=(stamp, stamp))
                    replacement.replace(stage_leaf)
                else:
                    def stop():
                        controller._Controller__persist.stopped_file_names.add(child_id)
                        return True

                    assert controller.decisions.decide(stop, False)
                return verify(*args)
            boundary = ChildPublicationBoundary(controller.placement_authority.fence(PlacementCommandScope(name, child_name, pair)))
            final_leaf.parent.mkdir(parents=True, exist_ok=True)
            assert boundary.publish_no_replace(lambda: stage_leaf.rename(final_leaf))
            assert not stage_leaf.exists()
            if case in ("removed-stage-parent", "symlink-parent"):
                stage_leaf.parent.rmdir()
                if case == "symlink-parent":
                    stage_leaf.parent.symlink_to(final_leaf.parent, target_is_directory=True)
            return verify(*args)

        get_remote_root = builder.get_remote_source_root

        def remote_root(identifier):
            if case == "retry-source-change" and len(custody_checks) == 2:
                return None
            return get_remote_root(identifier)

        with patch.object(queue_staging, "has_custody", side_effect=publish_before_mirror), \
                patch.object(controller, "_Controller__transfer_exclude_patterns", exclusions), \
                patch.object(builder, "get_remote_source_root", side_effect=remote_root):
            if case == "retry-owner-busy-bulk":
                response = app.post_json("/server/command/bulk/queue", {
                    "files": [{"name": name, "file_id": file_id, "path_pair_id": pair}],
                })
            else:
                response = app.post("/server/command/queue/Queue%20root?" + urlencode({"file_id": file_id}),
                                    expect_errors=True)
        if case == "pending-poll":
            assert awaiting_status == [(0, 0)]
        if case == "pending-poll-equivalent-scan":
            assert response.status_code == 200, response.text
        if case == "backend-failure":
            assert response.status_code == 500
            assert response.text == "Queue preflight cancelled: the transfer backend rejected the folder Queue"
            callback.on_failure.assert_called_once_with(response.text, 500)
            callback.on_success.assert_not_called()
            (command, sent), = native_results
            assert sent is None and r"complete\\.bin" in command
            assert len(custody_checks) == 1 and stage_leaf.stat().st_ino == stage_inode and not final_leaf.exists()
            assert file_id not in controller._Controller__pending_queues
            assert file_id not in controller._Controller__persist.folder_resume_intents
            persisted.assert_not_called()
            return
        assert response.status_code != 500, response.text
        if case in ("pending-poll-stop", "pending-poll-final-stop", "pending-poll-source-change"):
            assert response.status_code == 409 and not native_results
            assert file_id not in controller._Controller__deferred_queue_intents
            assert stage_leaf.stat().st_ino == stage_inode and not final_leaf.exists()
            callback.on_failure.assert_called_once()
            callback.on_success.assert_not_called()
            if case == "pending-poll-final-stop":
                attached.on_failure.assert_called_once_with(response.text, 409)
                attached.on_success.assert_not_called()
            return
        assert len(results) == len(custody_checks) == (2 if retry and case != "retry-expired" else 1)
        result = results[-1]
        if case in ("late-collision", "replaced-stage", "symlink-parent", "late-stop", "retry-late-stop",
                    "retry-replaced-stage", "retry-source-change", "retry-expired"):
            reason = ("Controller is busy" if case == "retry-expired"
                      else "staging custody or controller authority changed")
            assert response.status_code == 409 and reason in response.text
            assert result.result is False and native_results == []
            assert not (stage / name / missing).exists()
            assert file_id not in controller._Controller__persist.folder_resume_intents
            persisted.assert_not_called()
            callback.on_failure.assert_called_once()
            callback.on_success.assert_not_called()
            return
        assert response.status_code == 200
        callback.on_success.assert_called_once()
        callback.on_failure.assert_not_called()
        assert file_id in controller._Controller__persist.folder_resume_intents
        persisted.assert_called_once()
        (command, exitcode), = native_results
        assert exitcode == 0 and r"complete\\.bin" in command and r"history\\.bin" in command
        assert r"partial\\.bin" not in command
        assert not stage_leaf.exists() and final_leaf.stat().st_ino == stage_inode and final_leaf.read_bytes() == complete_contents
        assert partial_path.read_bytes() == partial_contents and (stage / name / missing).read_bytes() == b"new data"
        after = (final / name / history).stat()
        assert (after.st_ino, after.st_mtime_ns, after.st_ctime_ns) == (
            historical_identity.st_ino, historical_identity.st_mtime_ns, historical_identity.st_ctime_ns,
        )
    finally:
        if "controller" in locals() and controller._Controller__lftp_owner._executor is not None:
            controller._Controller__lftp_owner._executor.shutdown(wait=True)
        fixture.tearDown()
        fixture.doCleanups()
