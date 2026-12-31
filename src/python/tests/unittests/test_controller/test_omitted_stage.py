"""A native poll can keep an omitted owner while its staged inode has closed."""

from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime
import os
import shutil
import sys
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pexpect
import pytest

from common import Constants, native_poll
from common.breadcrumb_trace import opaque_trace_correlation
from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller.peer_observation import PeerObservations
from controller import Controller, ModelBuilder, candidate_diff, omitted_stage
from controller.model_query import render_model_records
from controller.omitted_stage import _writer_refusal
from controller.render_progress import RenderProgress
from lftp import Lftp
from model import ActiveProgressOverlay, ModelFile, VersionOnlyModelListener
from model.transfer import TransferPoll
from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running, _turn
from tests.unittests.test_controller.test_independent_download_updates import _drive, _submit
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux descriptor metadata")
@pytest.mark.parametrize("event", ["repeated", "held_after_retry", "changed_again", "lost_peer", "exited"])
def test_descriptor_retry_needs_one_complete_pass(tmp_path, event):
    retired = tmp_path / "retired"
    retired.touch()
    peer = tmp_path / "peer"
    info = retired.stat()
    child = pexpect.spawn(sys.executable, ["-u", "-c", """
import sys
a = open(sys.argv[1], 'ab')
b = open(sys.argv[2], 'ab')
print("ready")
input()
a.close()
if sys.argv[3] == 'held_after_retry':
    c = open(sys.argv[4], 'ab')
    b.close()
if sys.argv[3] == 'lost_peer':
    b.close()
if sys.argv[3] == 'exited':
    sys.exit(0)
print("changed")
input()
""", str(tmp_path / "other"), str(peer), event, str(retired)], echo=False, timeout=3)
    try:
        child.delaybeforesend = None
        child.expect_exact(b"ready")
        checks = []

        @contextmanager
        def changing(directory):
            checks.append(directory)
            with os.scandir(directory) as entries:
                items = list(entries)
            if event == "repeated" or (event == "held_after_retry" and len(checks) == 1):
                items = [SimpleNamespace(name="99999999")]
            if event == "changed_again" and len(checks) % 2 == 0:
                items.pop()
            yield items
            if len(checks) == 1 and event not in ("repeated", "changed_again"):
                child.sendline(b"change")
                if event == "exited":
                    child.expect(pexpect.EOF)
                    child.wait()
                else:
                    child.expect_exact(b"changed")

        with patch.object(omitted_stage, "scandir", changing):
            refusal = _writer_refusal(child, (info.st_dev, info.st_ino), (str(peer),))
        assert refusal == {
            "held_after_retry": "still_open", "lost_peer": "peer_not_writable",
            "repeated": "descriptor_disappeared", "changed_again": "descriptors_changed",
            "exited": "descriptors_unknown",
        }[event]
        assert len(checks) == {
            "repeated": 2, "exited": 1, "changed_again": 4, "held_after_retry": 2, "lost_peer": 3,
        }[event]
    finally:
        child.close(force=True)


def _due_render(owner, backend, reply, key, successor, stage, *, second=False, reuse=False):
    """Make the next read due while the private render is still outstanding."""
    state = owner._lftp_status
    runtime = owner._Controller__lftp_owner
    census = backend._status_with_private_census
    before = census.call_count
    assert reply.staged_display
    owner._Controller__model_builder.request_rebuild()
    build = ModelBuilder.build_model
    observe = omitted_stage.observe_stage_display
    serve = RenderProgress.serve
    wait = owner.wait_for_process_wake
    release = Event()
    decisions, renders = [], []

    def delayed(item, **kwargs):
        assert release.wait(3)
        return build(item, **kwargs)

    def wake_after_deadline(*args, **kwargs):
        release.set()
        return wait(*args, **kwargs)

    def serve_render(lane, future):
        renders.append(state.adopted is state.latest is lane.receipt)
        with patch.object(owner, "wait_for_process_wake", wake_after_deadline):
            return serve(lane, future)

    def seen(controller, adopted, outcome, target):
        if target == key:
            decisions.append((outcome, state.latest is adopted, runtime.status_future is None))
        observe(controller, adopted, outcome, target)

    def followup(**kwargs):
        assert decisions, "The next poll invalidated a verified handoff before publication"
        rows = [_running(1, 96), _running(4 if second else 3, 10)]
        if reuse:
            rows[1].id = reply.statuses[1].id
        if not second:
            waiting = _running(4, 0)
            waiting.state = waiting.State.QUEUED
            rows.append(waiting)
        for job in rows:
            job.remote_path = str(stage.parent.parent / "remote" / job.name)
            job.local_path = str(stage.parent / job.name)
        return rows, True, True

    census.side_effect = followup
    with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.now()), \
            patch.object(ModelBuilder, "build_model", delayed), patch.object(RenderProgress, "serve", serve_render), \
            patch.object(omitted_stage, "observe_stage_display", seen):
        owner.process()
    assert renders == [True] and release.is_set() and state.adopted.statuses is reply.statuses
    assert decisions == [("offered", True, True)], decisions
    retired = _record(owner, key)
    assert retired["view"]["status"] == "moving" and not retired["view"]["actions"]
    assert retired["view"]["percent"] == 100 and not retired["final_move_succeeded"]
    assert _record(owner, successor)["view"]["status"] == "downloading"
    following = runtime.status_future
    if following is None:
        owner.process()
        following = runtime.status_future
    assert following is not None
    advanced = following.result(timeout=3)
    assert advanced.healthy and advanced.complete and census.call_count == before + 1
    if not second:
        next_stage = stage.with_name("3.bin.lftp")
        shutil.copy2(stage.parent.parent / "remote/3.bin", next_stage)
        next_stage.with_name("3.bin.lftp.lftp-pget-status").write_text("size=100\n0.pos=8\n")
        owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
    with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max):
        owner.process()
    assert state.adopted.statuses is advanced.statuses and runtime.status_future is None
    assert _record(owner, key)["view"]["status"] == ("moving" if second else "downloaded")
    assert _record(owner, successor)["transferred_size"] == 10
    census.side_effect = None


def _slot_history(owner, keys):
    model = owner._Controller__model
    states = []

    class Reader(VersionOnlyModelListener):
        def model_version_published(self, scope_version, version, pair, file_id):
            if file_id in keys:
                snapshots = model.downloads
                states.append(tuple(snapshots.lookup("one", key).summary.project().visible_state for key in keys))

    model.add_listener(Reader())
    return states


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux descriptor metadata")
@pytest.mark.parametrize("case", [
    "closed", "overlay", "sibling", "late_sidecar", "later_reset", "temp", "held", "positive", "replacement", "new_job",
    "stopped", "short", "process_changed", "conflict", "same_job", "wrong_time", "stale",
    "fewer_peers", "unknown_owner", "sidecar", "denied", "missing",
    "entry_zero", "entry_readonly", "entry_changed_job", "entry_open",
    "entry_held", "entry_other", "entry_replaced",
    "entry_missing", "entry_disabled", "entry_broken", "complete_entry_open", "complete_entry_other",
    "complete_closed", "complete_late_sidecar", "complete_held", "complete_replacement", "complete_due",
    "complete_after_omission", "complete_later_reset", "complete_overlay", "complete_sibling",
    "complete_partial_rebuild", "complete_partial_replace", "complete_partial_new_job",
    "complete_then_partial", "complete_process_changed", "complete_stale", "complete_invalid_census",
    "complete_probe_ready", "complete_probe_late", "complete_probe_partial", "complete_probe_expired",
    "complete_probe_other_job", "complete_probe_replaced", "complete_probe_session", "complete_probe_error",
    "complete_probe_disabled", "complete_probe_broken", "complete_probe_other_pair", "complete_probe_generation",
    "complete_probe_reset", "complete_probe_replacement",
    "complete_entry_reuse", "entry_reuse", "complete_entry_reuse_measured", "complete_entry_reuse_held",
    "complete_entry_reuse_other", "complete_entry_reuse_readonly", "complete_entry_reuse_replaced",
    "complete_entry_reuse_missing", "complete_entry_reuse_changed_job", "complete_entry_reuse_duplicate",
    "complete_same_job", "complete_entry_reuse_disabled", "complete_entry_reuse_broken",
    "complete_entry_reuse_due", "complete_entry_reuse_measured_other", "complete_entry_reuse_later_reset",
    "complete_entry_reuse_stale", "complete_entry_reuse_old_replaced", "complete_entry_reuse_process_changed",
    "complete_entry_cached_zero", "complete_entry_reuse_scanned", "complete_entry_reuse_scanned_replaced",
    "complete_entry_reuse_churn", "complete_entry_reuse_churn_disabled", "complete_entry_reuse_churn_broken",
    "complete_entry_reuse_late", "complete_entry_reuse_late_scan", "complete_entry_reuse_late_absent",
    "complete_entry_reuse_late_replaced", "complete_entry_reuse_late_reopened", "complete_entry_reuse_late_stop",
    "complete_entry_reuse_late_existing", "complete_entry_reuse_late_peer_swap", "complete_entry_reuse_late_session",
    "complete_entry_reuse_foreign", "complete_entry_reuse_wrong_target", "complete_entry_reuse_late_queue",
    "complete_entry_late", "complete_entry_late_existing", "complete_entry_late_absent",
    "complete_entry_late_replaced", "complete_entry_late_reopened", "complete_entry_late_peer_swap",
    "complete_entry_late_session", "complete_entry_late_stop",
    "entry_late_partial", "complete_entry_late_wrong_root", "complete_entry_late_unlisted",
])
def test_native_omission_needs_verified_closed_stage(tmp_path, case):
    scanned = case.startswith("complete_entry_reuse_scanned")
    exchanged = case == "complete_entry_reuse_scanned_replaced"
    churn = case.startswith("complete_entry_reuse_churn")
    if scanned:
        case = "complete_entry_reuse"
    if churn:
        case = case.replace("_churn", "")
    complete_poll = case.startswith("complete_")
    case = case.removeprefix("complete_")
    reuse = case.startswith("entry_reuse")
    if reuse:
        case = case.replace("entry_reuse", "entry", 1) if case != "entry_reuse" else "entry_zero"
    late_peer = case.startswith("entry_late") and case != "entry_later_reset"
    retry_refused = case in ("entry_late_partial", "entry_late_wrong_root", "entry_late_unlisted")
    with _controller(tmp_path, tmp_path / "final") as (owner, scan), ExitStack() as stack:
        owner._Controller__explicit_staging_path_configured = True
        active = owner._Controller__active_scanner
        active._MultiPathActiveScanner__use_temp_file = True
        for scanner in active._MultiPathActiveScanner__scanners.values():
            scanner.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        a, b, c = (_running(i, count) for i, count in ((1, 95), (2, 99), (3, 4)))
        b.total_transfer_state = b.TransferState(99, 100, 99, 123, 0)
        c.total_transfer_state = c.TransferState(4, 100, 4, None, None)
        entering = case.startswith("entry_")
        waiting = []
        if entering:
            c.total_transfer_state = c.TransferState(0 if case == "entry_zero" else None, None, None, None, None)
            queued_c = _running(7, 0)
            queued_c.name = c.name
            queued_c.state = c.State.QUEUED
            queued_d = _running(4, 0)
            queued_d.state = c.State.QUEUED
            waiting = [queued_c, queued_d]
            if reuse:
                # The queue positions can also coincide with the two live job numbers.
                queued_c.id, queued_d.id = a.id, b.id
                c.id = a.id if case == "entry_duplicate" else b.id
                if case != "entry_due":
                    c.name = queued_c.name = "3 with spaces.bin"
                if case in ("entry_measured", "entry_measured_other"):
                    c.total_transfer_state = c.TransferState(4, 100, 4, None, None)
        if case == "due":
            waiting = [_running(3, 0), _running(4, 0)]
            for queued_job in waiting:
                queued_job.state = c.State.QUEUED
        for job in (a, b, c, *waiting[1:]):
            source = tmp_path / "one/remote" / job.name
            source.write_bytes(b"x" * 100)
            os.utime(source, (1700000000,) * 2)
        key = b.file_id
        versions = _observe(owner, key)
        successor = _observe(owner, c.file_id)
        if case == "entry_late_queue":
            (tmp_path / "two" / "remote" / "extra.bin").write_bytes(b"extra")
        if case == "sibling":
            stack.enter_context(_denied(tmp_path / "final/one/.unreadable"))
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, a, b, *waiting)
        stage = tmp_path / "one/stage" / b.name
        temp = stage.with_name(stage.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        checkpoint = temp.with_name(temp.name + ".lftp-pget-status")
        source = tmp_path / "one/remote" / b.name
        shutil.copy2(source, temp)
        zero = reuse or case == "entry_cached_zero"
        checkpoint.write_text("size=100\n0.pos=0\n" if zero else "size=100\n0.pos=20\n")
        if case in ("due", "entry_due") or (late_peer and case != "entry_late_scan"):
            prior = stage.with_name(a.name + ".lftp")
            prior.write_bytes(b"x" * 100)
            prior.with_name(prior.name + ".lftp-pget-status").write_text("size=100\n0.pos=75\n")
        _turn(owner, a, b, *waiting, active=True)
        old = _record(owner, key)
        assert old["downloading_speed"] == 123 and old["download_progress"] == 99 and "stop" in old["view"]["actions"]
        witness = owner._Controller__model_builder.active_staging_custody(key)[0][1]
        assert witness[4] == "temporary_ctime"
        peer_temp = stage.with_name(c.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        other = tmp_path / "other"
        if entering:
            assert _record(owner, c.file_id)["view"]["status"] == "queued"
            if not late_peer or case in ("entry_late_existing", "entry_late_peer_swap"):
                peer_temp.touch()
            if not late_peer and case not in ("entry_other", "entry_measured_other"):
                other = peer_temp
        child = pexpect.spawn(sys.executable, ["-u", "-c",
            "import sys; f=open(sys.argv[1], 'ab'); other=open(sys.argv[2], sys.argv[3]); "
            "extra=open(sys.argv[1], 'rb') if sys.argv[6] else None; "
            "print('armed'); input(); f.close(); print('closed'); input(); "
            "extra.close() if extra else None; print('gone') if extra else None; input() if extra else None; "
            "late=open(sys.argv[4], 'ab'); prior=open(sys.argv[5], 'ab') if sys.argv[5] else None; "
            "print('late'); input()", str(temp), str(other),
            "rb" if case == "entry_readonly" else "ab", str(peer_temp), str(stage) if case == "entry_late_reopened" else "",
            "churn" if churn else ""],
            echo=False, timeout=3)
        stack.callback(child.close, force=True)
        child.expect_exact(b"armed")
        assert _writer_refusal(child, witness) == "still_open"
        if case == "entry_missing":
            peer_temp.unlink()
        if case == "entry_replaced":
            peer_temp.rename(tmp_path / "orphan")
            peer_temp.touch()
        if case not in ("held", "temp", "entry_held"):
            child.sendline(b"release")
            child.expect_exact(b"closed")
            assert _writer_refusal(child, witness) is None
        if case == "late_sidecar":
            checkpoint.write_text("size=100\n0.pos=96\n")
            owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
        if case != "temp":
            checkpoint.unlink()
            temp.rename(stage)
            assert stage.stat().st_ino == witness[1]
        if case in ("replacement", "entry_old_replaced"):
            stage.rename(stage.with_suffix(".old"))
            shutil.copy2(source, stage)
            assert stage.stat().st_ino != witness[1]
        if case == "missing":
            stage.unlink()
        if case == "short":
            stage.write_bytes(b"x")
        if case == "wrong_time":
            os.utime(stage, (1700000001,) * 2)
        if case == "conflict":
            shutil.copy2(source, tmp_path / "final/one" / b.name)
        if case == "overlay":
            model = owner._Controller__model
            result = model.publish_active_lftp_root_counters(
                {key: ActiveProgressOverlay(99, 99, 123, 0)}, {key: (b.id, "pget")},
                lambda _: True, lambda _: owner._Controller__progress_publication_epoch,
            )
            assert result[1] == "accepted"
        if case == "sidecar":
            checkpoint.write_text("invalid")
        if case == "stopped":
            owner._Controller__persist.stopped_file_names.add(key)

        backend = MagicMock(spec=Lftp)
        backend.last_status_poll_healthy = True
        backend.writer_session.return_value = (child, 2)
        owner._Controller__lftp = backend
        state = owner._lftp_status
        runtime = owner._Controller__lftp_owner
        versions.clear()
        successor.clear()
        peers = [a] if case == "fewer_peers" else [a, c]
        if entering or case == "due":
            peers.append(waiting[-1])
        if reuse:
            peers[-1] = _running(4, 0)
            peers[-1].id = a.id
            peers[-1].state = c.State.QUEUED
            if case == "entry_foreign":
                c.path_pair_id = "two"
        if entering and case != "entry_foreign":
            history = _slot_history(owner, [r.file_id for r in (a, b, c, peers[-1])])
        if case == "positive":
            peers.append(b)
        if case == "same_job":
            c.id = b.id
        if case == "new_job":
            other = _running(2, 11)
            other.id = 44
            peers.append(other)

        def publish(rows, complete, *, active_scan):
            # Submit to the real serial worker, then harvest on the normal
            # controller turn. Only the transport response is synthetic.
            if complete_poll or entering:
                for peer in rows:
                    peer.remote_path = str(tmp_path / "one/remote" / peer.name)
                    peer.local_path = str(tmp_path / "one/stage" / peer.name)
                if case == "entry_late_unlisted":
                    c.name = "not-queued.bin"
                if case in ("entry_wrong_target", "entry_late_wrong_root"):
                    c.local_path = str(tmp_path / "two/stage" / c.name)
                backend._status_with_private_census.return_value = (rows, True, complete)
                transport = nullcontext()
                if case == "invalid_census":
                    transport = patch.object(Lftp, "poll_transfers", return_value=TransferPoll(rows, True, True))
            else:
                transport = patch.object(Lftp, "poll_transfers", return_value=TransferPoll(rows, True, complete))
            # Each call supplies exactly one response. A slow render must
            # not prefetch that response a second time before we select
            # the next one. Keep the real worker and lease expiry intact.
            with transport, patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max):
                assert runtime.status_future is None
                assert owner._get_lftp_status_snapshot() is None
                future = runtime.status_future
                assert future is not None
                reply = future.result(timeout=3)
                if case == "entry_changed_job":
                    assert reply.staged_display
                    c.id = 40
                if case in ("later_reset", "entry_later_reset"):
                    assert reply.staged_display
                    stage.rename(temp)
                    checkpoint.write_text("size=100\n0.pos=96\n")
                    owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                if case == "unknown_owner":
                    backend.writer_session.return_value = (child, 3)
                if case in ("process_changed", "entry_process_changed"):
                    backend.writer_session.return_value = (MagicMock(pid=child.pid), 2)
                if case in ("stale", "entry_stale"):
                    assert reply.staged_display
                if exchanged:
                    stage.rename(tmp_path / "replaced")
                    shutil.copy2(source, stage)
                if active_scan:
                    owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                state.next_poll_at = None
                if retry_refused:
                    assert not reply.staged_display and reply.stage_recheck is None
                    return reply
                if late_peer:
                    original = ModelBuilder.build_model
                    child.delaybeforesend = None
                    assert not reply.staged_display and reply.stage_recheck is not None
                    if case == "entry_late_queue":
                        sent = Event()
                        backend.queue.side_effect = lambda *a, **k: sent.set() or True

                        def held(transport, check):
                            _submit(owner, Controller.Command.Action.QUEUE, ModelFile.build_file_id("extra.bin", "two"))
                            assert sent.wait(2)
                            return omitted_stage.recheck_peer(transport, check)

                        stack.enter_context(patch("controller.render_progress.recheck_peer", held))

                    def delayed(builder, **kwargs):
                        Event().wait(.037)
                        if case == "entry_late_peer_swap":
                            peer_temp.rename(tmp_path / "orphan")
                        if case != "entry_late_absent":
                            child.sendline(b"advance")
                            child.expect_exact(b"late")
                        if case == "entry_late_replaced":
                            stage.rename(tmp_path / "old")
                            shutil.copy2(source, stage)
                        elif case == "entry_late_session":
                            backend.writer_session.return_value = (MagicMock(pid=child.pid), 2)
                        elif case == "entry_late_stop":
                            owner._Controller__persist.stopped_file_names.add(key)
                        if case == "entry_late_scan":
                            owner._Controller__active_scan_process._ScannerProcess__run_inline_scan()
                        return original(builder, **kwargs)

                    with patch.object(ModelBuilder, "build_model", delayed):
                        owner.process()
                    if case == "entry_late_queue":
                        assert sent.is_set() and backend.queue.call_count == 1
                        assert not reply.stage_recheck.confirmed.done()
                        return reply
                    assert runtime.status_future is None and state.adopted.statuses is reply.statuses
                    assert backend._status_with_private_census.call_count == 1
                    return reply
                if case in ("due", "entry_due"):
                    second = rows[1].id == 4
                    _due_render(owner, backend, reply, c.file_id if second else key, rows[1].file_id, stage,
                                second=second, reuse=reuse)
                    return reply
                owner.process()
            assert runtime.status_future is None
            assert state.adopted is not None and state.adopted.statuses is reply.statuses
            assert state.adopted.complete == complete
            return reply

        if entering:
            diagnostics = PerformanceDiagnosticsCollector(lambda: case != "entry_disabled")
            owner._Controller__context.performance_diagnostics = diagnostics
            owner.peer_observations = PeerObservations()
            generation = diagnostics.duration_generation()

            def census(**kwargs):
                if not complete_poll:
                    native_poll.note("title_queue_cd")
                return backend._status_with_private_census.return_value

            backend._status_with_private_census.side_effect = census
            if case == "entry_broken":
                broken = stack.enter_context(patch.object(native_poll, "note_stage", side_effect=RuntimeError))
            if case == "entry_stale":
                clock = stack.enter_context(patch("controller.omitted_stage.time"))
                clock.monotonic_ns.side_effect = [1, 10**18]
            if churn:
                child.delaybeforesend = None
                closed = Event()

                @contextmanager
                def close_after_listing(directory):
                    with os.scandir(directory) as entries:
                        yield entries
                    if not closed.is_set():
                        assert directory == f"/proc/{child.pid}/fd"
                        child.sendline(b"close")
                        child.expect_exact(b"gone")
                        closed.set()

                stack.enter_context(patch.object(omitted_stage, "scandir", close_after_listing))
            if scanned:
                original_diff = candidate_diff.ModelDiffUtil.diff_models

                def successor_first(*args, **kwargs):
                    return sorted(original_diff(*args, **kwargs), key=lambda diff: diff.new_file.file_id == key)

                stack.enter_context(patch.object(candidate_diff.ModelDiffUtil, "diff_models", successor_first))
            reply = publish(peers, complete_poll, active_scan=scanned)
            if retry_refused:
                assert reply.healthy and reply.complete is complete_poll
                assert not reply.staged_display and reply.stage_recheck is None
                assert stage.exists() and not (tmp_path / "final/one" / b.name).exists()
                return
            if churn:
                assert closed.is_set()
            if scanned:
                row = _record(owner, key)
                assert reply.staged_display and stage.exists() and not owner._pending_completions.regular.has_proof(key)
                assert not (tmp_path / "final/one" / b.name).exists()
                if exchanged:
                    assert row["view"]["status"] != "moving"
                    return
                assert row["view"]["status"] == "moving" and row["transferred_size"] == 99
                assert row["downloading_speed"] is None and row["eta"] is None and not row["view"]["actions"]
                assert versions[0][0] < successor[0][0], history
                assert history and all(snapshot.count("downloading") <= 2 for snapshot in history)
                publish(peers, True, active_scan=True)
                assert _record(owner, key)["view"]["status"] == "downloaded"
                assert not stage.exists() and key not in owner._pending_completions
                assert (tmp_path / "final/one" / b.name).read_bytes() == source.read_bytes()
                return
            if late_peer:
                row = _record(owner, key)
                assert not row["final_move_succeeded"] and stage.exists()
                assert not owner._pending_completions.regular.has_proof(key)
                assert not (tmp_path / "final/one" / b.name).exists()
                if case in ("entry_late_scan", "entry_late_queue"):
                    assert not reply.stage_recheck.confirmed.done()
                else:
                    assert reply.stage_recheck.confirmed.done()
                if case not in ("entry_late", "entry_late_scan", "entry_late_existing"):
                    assert row["view"]["status"] != "moving"
                    return
                assert row["view"]["status"] == "moving" and not row["view"]["actions"]
                assert _record(owner, c.file_id)["view"]["status"] == "downloading"
                assert versions[0][0] < successor[0][0]
                assert history and all(snapshot.count("downloading") <= 2 for snapshot in history)
                return
            if case == "entry_due":
                assert versions[0][0] < successor[0][0]
                assert history and all(snapshot.count("downloading") <= 2 for snapshot in history)
                return
            polls = owner.peer_observations.snapshot(generation)["native_polls"]
            if case == "entry_disabled":
                assert not polls
            else:
                poll, = polls
                assert poll.get("reason") == (None if complete_poll else "title_queue_cd")
                if case == "entry_broken":
                    assert broken.called and "stage_checks" not in poll
                else:
                    check, = poll["stage_checks"]
                    assert set(check) == {"checked_ns", "completion_correlation", "outcome"}
                    assert check["completion_correlation"] == "completion:" + opaque_trace_correlation(key)
                    assert int(poll["end_ns"]) <= int(check["checked_ns"]) <= int(poll["accepted_ns"])
                    expected = {
                        "entry_missing": "peer_missing", "entry_held": "still_open",
                        "entry_other": "peer_not_writable", "entry_readonly": "peer_not_writable",
                        "entry_replaced": "peer_not_writable",
                        "entry_measured": "verified_measured", "entry_duplicate": "slots_unverified",
                        "entry_measured_other": "peer_not_writable", "entry_old_replaced": "stage_unverified",
                        "entry_foreign": "slots_unverified", "entry_wrong_target": "slots_unverified",
                    }.get(case, "verified_peer_writer")
                    assert check["outcome"] == ("slots_unverified" if reuse and not complete_poll else expected)
            assert reply.healthy and reply.complete == complete_poll
            if case in ("entry_foreign", "entry_wrong_target"):
                assert not reply.staged_display and _record(owner, key)["view"]["status"] != "moving"
                return
            assert _record(owner, c.file_id)["view"]["status"] == "downloading"
            if case in ("entry_measured", "entry_measured_other"):
                assert _record(owner, c.file_id)["transferred_size"] == 4
            else:
                assert _record(owner, c.file_id)["transferred_size"] in (None, 0)
            assert _record(owner, a.file_id)["view"]["status"] == "downloading"
            assert (key in owner._pending_completions) == complete_poll
            if case == "entry_later_reset":
                assert temp.exists() and _record(owner, key)["view"]["status"] != "moving"
                return
            assert stage.exists() and not owner._pending_completions.regular.has_proof(key)
            row = _record(owner, key)
            if case in ("entry_changed_job", "entry_stale", "entry_process_changed"):
                assert row["view"]["status"] != "moving"
                return
            if (reuse and not complete_poll) or case not in (
                    "entry_open", "entry_zero", "entry_disabled", "entry_broken", "entry_measured", "entry_cached_zero"):
                assert not reply.staged_display and row["view"]["status"] != "moving"
                return
            assert row["view"]["status"] == "moving", (row["transferred_size"], row["downloading_speed"])
            assert versions[0][2].summary.project().visible_state == "moving"
            assert versions[0][0] < successor[0][0]
            assert history and all(snapshot.count("downloading") <= 2 for snapshot in history)
            assert not row["view"]["actions"] and row["downloading_speed"] is None and row["eta"] is None
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                state.begin_poll(asynchronous=True)
                _turn(owner, active=not complete_poll)
            assert _record(owner, key)["view"]["status"] == "moving"
            measured = _running(3, 18)
            if reuse:
                measured.id = c.id
                measured.name = c.name
            publish([a, measured, peers[-1]], complete_poll, active_scan=False)
            assert _record(owner, measured.file_id)["transferred_size"] == 18
            assert _record(owner, key)["view"]["status"] == "moving"
            assert all(entry.summary.project().visible_state == "moving" for _, _, entry in versions)
            return

        if complete_poll:
            if case == "after_omission":
                publish(peers, False, active_scan=False)
                assert key not in owner._pending_completions and _record(owner, key)["view"]["status"] == "moving"
            if case == "stale":
                clock = stack.enter_context(patch("controller.omitted_stage.time"))
                clock.monotonic_ns.side_effect = [1, 10**18]
            reply = publish(peers, True, active_scan=False)
            if case == "due":
                assert versions[0][2].summary.project().visible_state == "moving"
                assert versions[0][0] < successor[0][0]
                successor.clear()
                fourth = _running(4, 4)
                fourth_versions = _observe(owner, fourth.file_id)
                peer_temp.with_name("3.bin.lftp.lftp-pget-status").unlink()
                peer_temp.rename(stage.with_name("3.bin"))
                publish([_running(1, 96), fourth], True, active_scan=False)
                assert successor[0][2].summary.project().visible_state == "moving"
                assert successor[0][0] < fourth_versions[0][0]
                return
            assert reply.complete and reply.healthy
            if case == "invalid_census":
                assert reply.staged_display and not owner._completion_custody().census_current()
                assert _record(owner, key)["view"]["status"] != "moving"
                return
            assert len(reply.rows) == 2
            assert state.adopted.statuses is reply.statuses and not state.adopted.unobserved
            assert list(state.adopted.membership_states(reply.statuses, state.adopted.epoch)) == [
                a.State.RUNNING, c.State.RUNNING,
            ]
            assert all(_record(owner, peer.file_id)["view"]["status"] == "downloading" for peer in peers)
            pending = owner._pending_completions.regular
            assert pending.record(key).job == (b.id, "pget") and not pending.has_proof(key)
            assert not (tmp_path / "final/one" / b.name).exists()
            row = _record(owner, key)
            if case in ("process_changed", "stale"):
                assert reply.staged_display and row["view"]["status"] != "moving"
                return
            if case == "later_reset":
                assert temp.exists() and row["view"]["status"] != "moving"
                return
            assert stage.exists()
            if case in ("held", "replacement", "same_job"):
                assert not reply.staged_display and row["view"]["status"] != "moving"
                return
            assert row["view"]["status"] == "moving", (row["transferred_size"], row["downloading_speed"])
            assert versions[0][2].summary.project().visible_state == "moving"
            assert versions[0][0] < successor[0][0]
            assert not row["view"]["actions"] and row["transferred_size"] == 99 and row["view"]["percent"] == 100
            with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                state.begin_poll(asynchronous=True)
                _turn(owner)
            assert _record(owner, key)["view"]["status"] == "moving"
            if case.startswith("probe_"):
                from controller.automatic_placement import regular_authority

                process = owner._Controller__active_scan_process
                authority = regular_authority(owner, owner._pending_completions)
                previous, = state.adopted.staged_display
                late = case == "probe_late"
                if not late:
                    process._ScannerProcess__run_inline_scan()
                    proof = pending.presentation_probe(key, authority, process)
                    assert proof and proof["source_identity"] == previous.writer.named
                assert not pending.has_proof(key) and stage.exists()
                if case == "probe_expired":
                    state.expires_at = datetime.min
                if case in ("probe_reset", "probe_replacement"):
                    stage.rename(temp)
                    if case == "probe_reset":
                        checkpoint.write_text("size=100\n0.pos=20\n")
                    else:
                        temp.rename(tmp_path / "retained")
                        stage.write_bytes(b"y" * 100)
                if case == "probe_session":
                    missing = process.published_regular_probe(key, "prior-session")
                    assert missing is None
                    stack.enter_context(patch.object(process, "published_regular_probe", return_value=missing))
                if case in ("probe_other_job", "probe_replaced", "probe_generation", "probe_other_pair"):
                    generation, raw = process.published_regular_probe(key, authority.session)
                    altered = dict(raw)
                    if case == "probe_other_job":
                        altered["job"] = (999, "pget")
                    elif case == "probe_other_pair":
                        altered["pair_id"] = "two"
                    elif case == "probe_generation":
                        generation = 0
                    else:
                        altered["source_identity"] = (*raw["source_identity"][:-1], -1)
                    stack.enter_context(patch.object(process, "published_regular_probe", return_value=(generation, altered)))
                if case == "probe_error":
                    stack.enter_context(patch.object(process, "published_regular_probe", side_effect=OSError))
                diagnostics = PerformanceDiagnosticsCollector(lambda: case != "probe_disabled")
                owner._Controller__context.performance_diagnostics = diagnostics
                owner.peer_observations = PeerObservations()
                generation = diagnostics.duration_generation()
                if case == "probe_broken":
                    stack.enter_context(patch.object(native_poll, "note_candidate", side_effect=RuntimeError))
                complete = case != "probe_partial"
                skip = case in ("probe_ready", "probe_partial", "probe_disabled", "probe_broken",
                                "probe_reset", "probe_replacement")
                with patch.object(omitted_stage, "_probe_pending_regular",
                                  wraps=omitted_stage._probe_pending_regular) as check:
                    result = publish([a, _running(3, 18)], complete, active_scan=late)
                assert check.call_count == int(not skip)
                assert bool(result.staged_display) is (not skip)
                assert _record(owner, c.file_id)["transferred_size"] == 18
                if case in ("probe_reset", "probe_replacement"):
                    # The peek must not grant placement after physical custody changes.
                    assert key in owner._pending_completions and not (tmp_path / "final/one" / b.name).exists()
                    assert key not in owner._Controller__persist.final_move_succeeded_file_names
                    if case == "probe_reset":
                        assert temp.exists() and checkpoint.exists() and not stage.exists()
                    else:
                        assert stage.read_bytes() == b"y" * 100
                    return
                if case == "probe_ready":
                    poll, = owner.peer_observations.snapshot(generation)["native_polls"]
                    assert {"completion_correlation": "completion:" + opaque_trace_correlation(key),
                            "outcome": "scanner_published"} in poll["stage_candidates"]
                if not complete:
                    assert key in owner._pending_completions and stage.exists()
                    assert _record(owner, key)["view"]["status"] == "moving"
                    publish(peers, True, active_scan=False)
                assert key not in owner._pending_completions and not stage.exists()
                assert (tmp_path / "final/one" / b.name).read_bytes() == source.read_bytes()
                return
            if case.startswith("partial_"):
                if case == "partial_replace":
                    stage.rename(stage.with_suffix(".old"))
                    shutil.copy2(source, stage)
                    assert stage.stat().st_ino != witness[1]
                if case == "partial_new_job":
                    new_job = _running(2, 11)
                    new_job.id = 44
                    peers.append(new_job)
                owner._Controller__model_builder.request_rebuild()
                renewal = publish(peers, False, active_scan=False)
                assert not renewal.complete and not state.adopted.unobserved
                if case != "partial_rebuild":
                    assert not renewal.staged_display and _record(owner, key)["view"]["status"] != "moving"
                    return
                assert len(renewal.staged_display) == 1
                assert pending.record(key).job == (b.id, "pget") and not pending.has_proof(key)
                assert stage.exists() and _record(owner, key)["view"]["status"] == "moving"
                adopted = state.adopted
                owner._Controller__model_builder.request_rebuild()
                owner.process()
                assert state.adopted is adopted and runtime.status_future is None
                assert _record(owner, key)["view"]["status"] == "moving"
                with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
                    state.begin_poll(asynchronous=True)
                    _turn(owner)
                assert _record(owner, key)["view"]["status"] == "moving"
            if case == "then_partial":
                publish(peers, False, active_scan=False)
                assert _record(owner, key)["view"]["status"] == "moving"
            publish(peers, True, active_scan=False)
            assert not pending.has_proof(key) and _record(owner, key)["view"]["status"] == "moving"
            publish(peers, True, active_scan=True)
            # Only the independent post-retirement probe can admit placement.
            assert key not in owner._pending_completions and not stage.exists()
            assert (tmp_path / "final/one" / b.name).read_bytes() == source.read_bytes()
            records = [entry.record() for _, _, entry in versions]
            render_model_records({"records": records})
            assert records[-1]["view"]["status"] == "downloaded"
            assert all(r["view"]["status"] == "moving" and not r["view"]["actions"]
                       and r["downloading_speed"] is None and r["eta"] is None for r in records[:-1])
            return

        if case == "denied":
            stack.enter_context(patch("controller.omitted_stage.scandir", side_effect=PermissionError))
        if case == "stale":
            with patch("controller.omitted_stage.time") as clock:
                clock.monotonic_ns.side_effect = [1, 10**18]
                publish(peers, False, active_scan=False)
        else:
            publish(peers, False, active_scan=False)
        row = _record(owner, key)
        assert key not in owner._pending_completions and not owner._Controller__persist.downloaded_file_names
        assert (tmp_path / "final/one" / b.name).exists() is (case == "conflict")
        if case not in ("closed", "sibling", "overlay", "late_sidecar"):
            assert row["view"]["status"] != "moving" and not row["final_move_succeeded"]
            return
        assert state.adopted.unobserved == (b,) and not state.idle_authoritative
        assert versions[0][2].summary.project().visible_state == "moving"
        assert versions[0][0] < successor[0][0]
        assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
        assert row["transferred_size"] == 99 and row["state"] == "downloading"
        assert not row["view"]["actions"] and _record(owner, c.file_id)["view"]["status"] == "downloading"
        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
            state.begin_poll(asynchronous=True)
            _turn(owner, active=True)
        assert _record(owner, key)["view"]["status"] == "moving"
        publish(peers, False, active_scan=True)
        assert key not in owner._pending_completions
        publish(peers, True, active_scan=True)
        assert key in owner._pending_completions and stage.read_bytes() == source.read_bytes()
        records = [entry.record() for _, _, entry in versions]
        render_model_records({"records": records})
        assert records and all(r["view"]["status"] == "moving" and not r["view"]["actions"]
                               and r["downloading_speed"] is None and r["eta"] is None for r in records)


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux descriptor metadata")
@pytest.mark.parametrize("event", [
    "last", "one_peer", "queue", "held", "missing", "replacement", "reset", "stopped", "new_job",
])
def test_delayed_zero_before_verified_rename(tmp_path, event):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan), ExitStack() as stack:
        owner._Controller__explicit_staging_path_configured = True
        scanner = owner._Controller__active_scanner
        scanner._MultiPathActiveScanner__use_temp_file = True
        for reader in scanner._MultiPathActiveScanner__scanners.values():
            reader.set_lftp_temp_suffix(Constants.LFTP_TEMP_FILE_SUFFIX)
        job = _running(1, 99)
        peers = [_running(2, 60)] if event == "one_peer" else []
        key = job.file_id
        source = tmp_path / "one/remote" / job.name
        stage = tmp_path / "one/stage" / job.name
        final = tmp_path / "final/one" / job.name
        temp = stage.with_name(stage.name + Constants.LFTP_TEMP_FILE_SUFFIX)
        checkpoint = temp.with_name(temp.name + ".lftp-pget-status")
        source.write_bytes(b"x" * 100)
        os.utime(source, (1700000000,) * 2)
        for peer in peers:
            shutil.copy2(source, source.with_name(peer.name))
            peer.remote_path = str(source.with_name(peer.name))
            peer.local_path = str(stage.with_name(peer.name))
        versions = _observe(owner, key)
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        _turn(owner, job, *peers)
        shutil.copy2(source, temp)
        checkpoint.write_text("size=100\n0.pos=58\n")
        _turn(owner, job, *peers, active=True)
        assert _record(owner, key)["local_size"] == 58
        assert owner._Controller__model.published_file_with_job_identity(key)[1] is None
        witness = owner._Controller__model_builder.active_staging_custody(key)[0][1]
        child = pexpect.spawn(sys.executable, ["-u", "-c",
            "import sys; f=open(sys.argv[1], 'ab'); print('armed'); input(); f.close(); print('closed'); input()",
            str(temp)], echo=False, timeout=3)
        stack.callback(child.close, force=True)
        child.expect_exact(b"armed")
        assert _writer_refusal(child, witness) == "still_open"
        if event != "held":
            child.sendline(b"release")
            child.expect_exact(b"closed")
        # A temporary inode with no sidecar contributes zero, even at full apparent size.
        active = owner._Controller__active_scan_process
        checkpoint.unlink()
        active._ScannerProcess__run_inline_scan()
        assert active.has_pending_results()
        temp.rename(stage)
        if event == "missing":
            stage.unlink()
        elif event == "replacement":
            stage.rename(tmp_path / "previous")
            shutil.copy2(source, stage)
        elif event == "stopped":
            owner._Controller__persist.stopped_file_names.add(key)
        elif event == "new_job":
            successor = _running(1, 17)
            successor.id = 42
            peers.append(successor)
        backend = MagicMock(spec=Lftp)
        backend.last_status_poll_healthy = True
        backend.writer_session.return_value = (child, 2)
        owner._Controller__lftp = backend
        backend._status_with_private_census.return_value = (peers, True, True)
        versions.clear()

        def scripted_poll(*, reset=False):
            # A slow turn must not submit the same scripted census twice.
            # Leave receipt expiry and the real status worker in effect.
            runtime = owner._Controller__lftp_owner
            assert runtime.status_future is None
            assert owner._get_lftp_status_snapshot() is None
            future = runtime.status_future
            assert future is not None
            result = future.result(timeout=3)
            if reset:
                assert result.staged_display
                stage.rename(temp)
                active._ScannerProcess__run_inline_scan()
            owner._lftp_status.refresh_at()
            with patch("controller.lftp_status_intake.accepted_status_poll_deadline", return_value=datetime.max):
                owner.process()
            assert runtime.status_future is None
            assert owner._lftp_status.adopted.statuses is result.statuses and result.complete
            return result

        reply = scripted_poll(reset=event == "reset")
        pending = owner._pending_completions.regular
        assert not final.exists() and not pending.has_proof(key)
        row = _record(owner, key)
        if event == "queue":
            original = pending.record(key)
            transport = Lftp.__new__(Lftp)
            transport.logger = MagicMock()
            transport._Lftp__run_command = MagicMock()
            backend.queue.side_effect = transport.queue
            attempted = _submit(owner, Controller.Command.Action.QUEUE, key)
            _drive(owner, lambda: attempted)
            # An already active row accepts Queue idempotently.
            transport._Lftp__run_command.assert_not_called()
            backend.queue.assert_not_called()
            assert attempted == ["ok"] and pending.record(key) is original
        if event not in ("last", "one_peer", "queue"):
            assert row["view"]["status"] != "moving" and not row["final_move_succeeded"]
            if event in ("missing", "replacement", "held", "new_job"):
                assert not reply.staged_display
            if event == "new_job":
                assert row["view"]["status"] == "downloading" and pending.record(key) is None
            return
        assert pending.record(key).job == (1, "pget") and reply.staged_display
        assert row["view"]["status"] == "moving", (row["local_size"], row["transferred_size"])
        assert versions[0][2].summary.project().visible_state == "moving"
        assert not row["view"]["actions"] and row["transferred_size"] == 99 and row["view"]["percent"] == 100
        with patch.object(owner, "_get_lftp_status_snapshot", return_value=None):
            if peers:
                owner._lftp_status.begin_poll(asynchronous=True)
            _turn(owner)
        assert _record(owner, key)["view"]["status"] == "moving"
        active._ScannerProcess__run_inline_scan()
        scripted_poll()
        if not peers:
            assert pending.has_proof(key) and stage.exists()
            scan()
        _drive(owner, lambda: _record(owner, key)["view"]["status"] == "downloaded")
        assert final.read_bytes() == source.read_bytes() and not stage.exists()
        assert all(entry.summary.project().visible_state in ("moving", "downloaded") for _, _, entry in versions)
