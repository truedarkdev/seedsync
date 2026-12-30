"""A closing writer cannot hold an independent accepted counter behind a full render."""

import shutil
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Event
from unittest.mock import patch

import pexpect
import pytest

from common import PathPair
from controller import ModelBuilder
from model import VersionOnlyModelListener
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _running


@pytest.mark.skipif(sys.platform != "linux", reason="requires native descriptor custody")
@pytest.mark.parametrize("pair,event", [
    ("one", "verified"), ("two", "verified"), ("one", "open"), ("one", "replaced"),
    ("one", "changed_job"), ("one", "reset"), ("one", "same_job"), ("two", "scan"),
    ("one", "session"), ("one", "stop"), ("two", "lifecycle"), ("one", "retirement"),
])
def test_continuing_counter_precedes_retirement_build(tmp_path, pair, event):
    other = tmp_path / "other"
    other.mkdir()
    second = PathPair(str(other), str(tmp_path / "peer"), name="two", id="two")
    with ExitStack() as stack:
        child = pexpect.spawn(sys.executable, ["-u", "-c",
            "f=open(input(),'ab'); print('open'); input(); f.close(); print('closed'); input()"],
            echo=False, timeout=3)
        stack.callback(child.close, force=True)
        fixture = stack.enter_context(_default_mirror_controller(tmp_path, additional=(second,)))
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        owner._Controller__context.performance_diagnostics = None
        peer_root = remote if pair == "one" else other
        peer_stage = stage if pair == "one" else tmp_path / "peer/incomplete"
        model = owner._Controller__model

        def job(index, size, target):
            row = _running(index, size)
            row.path_pair_id = target
            row.remote_path = str((remote if target == "one" else other) / row.name)
            row.local_path = str(stage if target == "one" else peer_stage) + "/"
            return row

        retiring, peer = job(1, 95, "one"), job(3, 74, pair)
        (remote / retiring.name).write_bytes(b"x" * 100)
        (peer_root / peer.name).write_bytes(b"y" * 100)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([retiring, peer])
        temp = stage / (retiring.name + ".lftp")
        sidecar = stage / (temp.name + ".lftp-pget-status")
        shutil.copy2(remote / retiring.name, temp)
        sidecar.write_text("size=100\n0.pos=10\n")
        active_peer = peer_stage / (peer.name + ".lftp")
        active_peer.write_bytes(b"y" * 100)
        (peer_stage / (active_peer.name + ".lftp-pget-status")).write_text("size=100\n0.pos=72\n")
        child.sendline(str(temp).encode())
        child.expect_exact(b"open")
        owner._Controller__lftp.writer_session.return_value = child, 2
        active._ScannerProcess__run_inline_scan()
        poll([retiring, peer])
        if event != "open":
            child.sendline(b"release")
            child.expect_exact(b"closed")
        sidecar.unlink()
        target = stage / retiring.name
        temp.rename(target)
        if event == "replaced":
            target.rename(tmp_path / "old")
            shutil.copy2(remote / retiring.name, target)

        def read():
            state = model.downloads
            counter = state.lookup(pair, peer.file_id).summary.project()
            phase = state.lookup("one", retiring.file_id).summary.project()
            return counter.transferred, phase.visible_state

        assert read() == (74, "downloading")
        updates = []

        class Reader(VersionOnlyModelListener):
            def model_version_published(self, scope, version, path_pair, key):
                updates.append(read())

        model.add_listener(Reader())
        fresh = job(3, 0 if event == "reset" else 87, pair)
        if event in ("same_job", "changed_job"):
            fresh.id = retiring.id if event == "same_job" else 42
        if event == "scan":
            with active.root_scan_admission_lock:
                active._ScannerProcess__admit_scan_generation_locked({pair})
        publish = model.publish_active_lftp_root_counters
        late = event in ("session", "stop", "lifecycle", "retirement")
        intercepted = []

        def intervene(counters, *args, **kwargs):
            if late and peer.file_id in counters:
                intercepted.append(True)
                if event == "session":
                    active._ScannerProcess__session_token = "new-session"
                elif event == "stop":
                    owner._Controller__persist.stopped_file_names.add(peer.file_id)
                else:
                    key = retiring.file_id if event == "retirement" else peer.file_id
                    owner.transfer_lifecycle.epochs[key] = owner.transfer_lifecycle.epoch(key) + 1
            return publish(counters, *args, **kwargs)

        stack.enter_context(patch.object(model, "publish_active_lftp_root_counters", intervene))
        build = ModelBuilder.build_model
        entered, release = Event(), Event()

        def held(builder, **kwargs):
            entered.set()
            assert release.wait(5)
            return build(builder, **kwargs)

        with patch.object(ModelBuilder, "build_model", held), ThreadPoolExecutor(1) as pool:
            turn = pool.submit(poll, [fresh])
            try:
                assert entered.wait(3)
                assert not turn.done()
                before = read()
                assert target.exists() and not (final / retiring.name).exists()
            finally:
                release.set()
                turn.result(timeout=3)
        assert bool(intercepted) == late
        if late or event in ("changed_job", "reset", "same_job", "scan"):
            assert before == (74, "downloading")
            return
        assert before == (87, "downloading")
        assert updates and all(count == 87 for count, _ in updates)
        assert read() == (87, "moving" if pair == "one" and event == "verified" else "downloading")
        phases = list(dict.fromkeys(phase for _, phase in updates))
        assert phases == (["downloading", "moving"] if read()[1] == "moving" else ["downloading"])
        if read()[1] == "moving":
            assert all(phase == "moving" for _, phase in updates[updates.index((87, "moving")):])
        assert target.exists() and not (final / retiring.name).exists()
