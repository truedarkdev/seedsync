"""Retired folder evidence must survive unrelated work only by a new observation."""

from contextlib import ExitStack
from pathlib import Path
import shutil
import sys
import tempfile

import pytest

from controller import Controller
from controller.scan.schedule import ScanSchedule
from lftp import LftpJobStatus
from model import ModelFile
from tests.unittests.test_controller.test_independent_download_updates import _submit
from tests.unittests.test_controller.test_scan.test_partial_child_refresh import _drive
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _during_local_scan


def test_hint_waits_for_covering_manifest_without_waking_or_displacing_explicit_work():
    schedule = ScanSchedule()
    names = ["early", "explicit", "pending", "requested"]
    for root in ("pending", "missing", "requested"):
        schedule.prefer_pending_folder("one", root)
    assert schedule.next_delay(frozenset({"one"}), 5.) == 5.
    schedule.request("two")
    assert schedule.take() == ({"two"}, False)
    assert schedule.visit_order("two", names) == names
    schedule.request("one", first=("requested", "explicit"), caller="final_move")
    assert schedule.take() == ({"one"}, False)
    assert schedule.visit_origin("one", "pending") == ("final_move", True)
    assert schedule.visit_order("one", names) == ["explicit", "requested", "pending", "early"]
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", names) == names


def test_pending_preferences_are_bounded_and_detached_at_admission():
    schedule = ScanSchedule()
    roots = [str(n) for n in range(schedule.MAX_PENDING_FOLDERS + 1)]
    for root in roots:
        schedule.prefer_pending_folder("one", root)
    assert schedule.take() == (None, False)
    schedule.prefer_pending_folder("one", roots[-1])
    assert schedule.visit_order("one", ["first", *roots]) == [*roots[:-1], "first", roots[-1]]
    assert schedule.take() == (None, False)
    assert schedule.visit_order("one", roots) == [roots[-1], *roots[:-1]]


@pytest.mark.skipif(sys.platform != "linux", reason="requires native Linux placement")
@pytest.mark.parametrize("partial,changed", [(False, False), (True, False), (True, True)])
@pytest.mark.parametrize("native", [True, False])
def test_retired_folder_refresh(tmp_path, partial, changed, native):
    with ExitStack() as context:
        output = tmp_path / "final" if native else Path(context.enter_context(tempfile.TemporaryDirectory(dir="/dev/shm")))
        owner, scan = context.enter_context(_controller(tmp_path, output))
        final = output / "one"
        stage = tmp_path / "one/stage"
        remote = tmp_path / "one/remote"
        (remote / "series").mkdir()
        names = ("item", "next", "last")
        for name in names:
            (remote / "series" / name).write_bytes(b"complete")
        (remote / "a-remote").mkdir()
        (final / "b-unrelated").mkdir()
        (final / "z-explicit").mkdir()
        key = ModelFile.build_file_id("series", "one")
        scan()
        queued = _submit(owner, Controller.Command.Action.QUEUE, key)
        owner.process()
        assert queued == ["ok"]
        backend = owner._Controller__lftp
        running = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "series", "")
        running.path_pair_id = "one"
        running.total_transfer_state = LftpJobStatus.TransferState(21, 24, 87, 12, 1)
        backend.status.return_value = [running]
        owner._lftp_status.refresh_at()
        owner.process()
        model = owner._Controller__model
        assert model.get_file(key).state == ModelFile.State.DOWNLOADING
        local = owner._Controller__local_scan_process
        sources = owner._Controller__remote_scan_process
        builder = owner._Controller__model_builder
        with _during_local_scan(sources, "a-remote"):
            owner.process()
            assert not owner.scans.remote_present("one", "series")
            shutil.copytree(remote / "series", stage / "series")
            backend.status.return_value = []
            owner._lftp_status.refresh_at()
            owner.process()
            assert key in owner._pending_completions
            local.run_loop()
            owner.process()
            assert builder.local_root_scan_proof_generation(key) == local.generation
            assert not (final / "series/item").exists()
            previous = local.generation
            # A covering successor consumes the first preference. The next
            # must be armed whether this pair completes before Remote or not.
            local.force_scan("one", first=("series",), caller="transfer_retirement")
            if partial:
                with _during_local_scan(local, "b-unrelated"):
                    owner.process()
                    assert not owner.scans.remote_present("one", "series")
            else:
                local.run_loop()
                owner.process()
            assert builder.local_root_scan_proof_generation(key) == local.generation > previous
            previous = local.generation
            assert not (final / "series").exists()
        if changed:
            (stage / "series/item").write_bytes(b"short")
        # A disjoint request supersedes that proof before Remote is consumed.
        local.force_scan("one", first=("z-explicit",), caller="final_move")
        with _during_local_scan(local, "b-unrelated"):
            assert local.generation > previous
            owner.process()
            assert owner.scans.remote_present("one", "series")
            assert builder.local_root_scan_proof_generation(key) == local.generation
            if changed:
                for _ in range(5):
                    owner.process()
                assert (stage / "series/item").read_bytes() == b"short"
                assert not (final / "series/item").exists()
                return
            _drive(owner, lambda: all((final / "series" / name).is_file()
                                      and not (stage / "series" / name).exists() for name in names))
            for name in names:
                assert (final / "series" / name).read_bytes() == b"complete"
            assert not owner.scans.reconciled("one")
            assert local.generation == previous + 1
