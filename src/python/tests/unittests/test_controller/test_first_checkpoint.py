"""An early Active wake is a scheduling hint, never a measurement."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from controller import Controller
from controller.scan.active_demand import ActiveScanDemand
from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
from model import ModelFile
from tests.unittests.test_controller import test_independent_download_updates as fixture
from tests.unittests.test_controller.test_deferred_regular_handoff import _record, _running


def _file():
    file = ModelFile("sample", False)
    file.remote_size = 100
    file.state = ModelFile.State.DOWNLOADING
    return file


def test_first_reading_retries_are_bounded_and_need_an_answer():
    demand = ActiveScanDemand()
    file = _file()
    model = SimpleNamespace(get_file=lambda key: file)
    seen = []
    start = datetime.now()

    def turn(ms, answered=False):
        result = SimpleNamespace(files=[], failed=False) if answered else None
        demand.check_stoppability({file.file_id}, result, model, lambda: seen.append(ms),
                                  start + timedelta(milliseconds=ms))

    turn(0)
    turn(100, True)
    turn(349)
    turn(350)
    turn(600)
    turn(900)
    assert seen == [0, 350]
    for ms in range(1000, 5800, 50):
        turn(ms, ms in (1000, 1600, 2700, 3800))
    assert seen == [0, 350, 1500, 2600, 3700, 5700]


@pytest.mark.parametrize("event", ["stopped", "zero", "measured", "empty", "wrong", "error", "gone", "ready"])
def test_first_reading_does_not_accelerate_unrelated_work(event):
    file = _file()
    model = SimpleNamespace(get_file=lambda key: file)
    demand = ActiveScanDemand()
    start = datetime.now()
    seen = []
    active = {file.file_id}
    demand.check_stoppability(active, None, model, lambda: seen.append(0), start)
    demand.check_stoppability(active, SimpleNamespace(files=[], failed=False), model, lambda: seen.append(1),
                              start + timedelta(milliseconds=1))
    if event == "stopped":
        file.explicitly_stopped = True
    if event == "zero":
        file.transferred_size = 0
    if event == "measured":
        file.transferred_size = 20
    if event == "empty":
        file.remote_size = 0
    if event == "wrong":
        wrong = _file()
        wrong.path_pair_id = "two"
        model.get_file = lambda key: wrong
    if event == "gone":
        active.clear()
    rows = [SimpleNamespace(name=file.name, status_sidecar_ready=True)] if event == "ready" else []
    result = SimpleNamespace(files=rows, failed=event == "error")
    for ms in (300, 900, 1900):
        answer = result if ms == 300 and event in ("error", "ready") else None
        demand.check_stoppability(active, answer, model, lambda: seen.append(ms), start + timedelta(milliseconds=ms))
    assert seen == [0]


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("event", ["ready", "busy", "other_pair", "malformed"])
def test_first_checkpoint_reaches_publication_beside_another_job(tmp_path, pair, event):
    def temporary_scanner(paths, **kwargs):
        return MultiPathActiveScanner(paths, use_temp_file=True)

    with patch.object(fixture, "MultiPathActiveScanner", temporary_scanner), fixture._downloads(tmp_path) as owner:
        first, peer = _running(1, None), _running(2, 20)
        first.total_transfer_state = first.TransferState(None, None, None, None, None)
        peer.path_pair_id = pair
        for row in (first, peer):
            (tmp_path / row.path_pair_id / "remote" / row.name).write_bytes(b"x" * 100)
        owner._Controller__remote_scan_process.run_loop()
        owner.runtime_turn.run()
        for row in (first, peer):
            reply = fixture._submit(owner, Controller.Command.Action.QUEUE, row.file_id)
            fixture._drive(owner, lambda: reply)
            assert reply == ["ok"]
        proc = owner._Controller__active_scan_process
        check = owner._active_demand.check_stoppability
        start = datetime.now()
        offset = 0

        def observe(active, scan, model, force, now):
            check(active, scan, model, force, start + timedelta(milliseconds=offset))

        backend = owner._Controller__lftp

        def poll():
            before = backend.status.call_count
            backend.status.return_value = [first, peer]
            owner._lftp_status.next_poll_at = datetime.min
            owner.runtime_turn.run()
            assert backend.status.call_count == before + 1
            return _record(owner, first.file_id)["view"]

        scans = (owner._Controller__local_scan_process, owner._Controller__remote_scan_process)
        with patch.object(scans[0], "force_scan", wraps=scans[0].force_scan) as local, \
                patch.object(scans[1], "force_scan", wraps=scans[1].force_scan) as remote, \
                patch.object(proc, "force_scan", wraps=proc.force_scan) as wake, \
                patch.object(owner._active_demand, "check_stoppability", observe):
            assert poll()["status"] == "downloading"
            offset = 100
            assert wake.call_count == 1
            original = tmp_path / "one/stage/1.bin.lftp.lftp-pget-status"
            original.write_text("size=100\n0.pos=0\n")
            proc.run_loop()
            assert poll()["percent"] is None
            stage = tmp_path / ("two" if event == "other_pair" else "one") / "stage"
            if event != "malformed":
                (stage / "1.bin.lftp").write_bytes(b"x" * 100)
            checkpoint = "size=-1\n" if event == "malformed" else "size=100\n0.pos=20\n"
            (stage / "1.bin.lftp.lftp-pget-status").write_text(checkpoint)
            offset = 1150 if event == "busy" else 400
            peer = _running(2, 30)
            peer.path_pair_id = pair
            assert poll()["percent"] is None
            assert wake.call_count == 2
            other, = owner.get_model_root_updates(pair, [peer.file_id])["records"]
            assert other["view"]["transferred"] == 30
            if event == "busy":
                # Hold the first Active read while the independent peer advances.
                scanner = owner._Controller__active_scanner._MultiPathActiveScanner__scanners["one"]
                read = scanner.scan_single
                entered, release = Event(), Event()

                def held(name):
                    if name == first.name:
                        entered.set()
                        assert release.wait(5)
                    return read(name)

                with patch.object(scanner, "scan_single", held), ThreadPoolExecutor(1) as pool:
                    work = pool.submit(proc.run_loop)
                    try:
                        assert entered.wait(2)
                        offset += 400
                        peer = _running(2, 35)
                        peer.path_pair_id = pair
                        assert poll()["percent"] is None
                        other, = owner.get_model_root_updates(pair, [peer.file_id])["records"]
                        assert other["view"]["transferred"] == 35
                        assert wake.call_count == 2
                    finally:
                        release.set()
                    work.result(3)
            else:
                proc.run_loop()
            peer = _running(2, 40)
            peer.path_pair_id = pair
            offset += 100
            view = poll()
            if event in ("ready", "busy"):
                assert view["transferred"] == 20 and view["percent"] == 20
            else:
                assert view["percent"] is None
            assert wake.call_count == 2
            other, = owner.get_model_root_updates(pair, [peer.file_id])["records"]
            assert other["view"]["transferred"] == 40
            assert backend.queue.call_count == 2
            assert not local.called and not remote.called
