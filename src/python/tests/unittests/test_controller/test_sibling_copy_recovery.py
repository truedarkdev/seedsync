"""Exercise private copies and native rename reservations in the same folder."""

import errno
import shutil
import sys
import time
from unittest.mock import patch

import pytest

from controller import Controller, placement_publication
from controller.native_child_placement import NativeChildStep
from model import ModelFile
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _denied


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux native placement and copy leases")
@pytest.mark.parametrize("change", ["none", "stop", "destination", "stage"])
def test_partial_scan_allows_ready_copy_to_release_a_siblings_rename_slot(tmp_path, monkeypatch, change):
    with _controller(tmp_path, tmp_path / "final") as (owner, scan):
        owner._Controller__explicit_staging_path_configured = True
        stage, remote, final = tmp_path / "one/stage", tmp_path / "one/remote", tmp_path / "final/one"
        for root in (stage, remote, final):
            (root / "folder").mkdir()
            (root / "peer").mkdir()
        for leaf in ("peer/one", "folder/two", "folder/three", "folder/four"):
            (remote / leaf).write_bytes(leaf.encode() * 16)
        scan()
        native = owner._Controller__native_children
        primary, other = owner.placement_continuity.copies._pairs["one"].lanes
        monkeypatch.setattr(placement_publication, "strict_placement_rename",
                            lambda *_: OSError(errno.EXDEV, "copy required"))

        def advance(predicate):
            deadline = time.monotonic() + 5
            while not predicate() and time.monotonic() < deadline:
                owner.native_recovery.recover()
                time.sleep(.005)
            assert predicate()

        def admit(leaf):
            shutil.copy2(remote / leaf, stage / leaf)
            result = owner._finalize_staging_child(*leaf.split("/"), "one")
            assert result is Controller.MoveFromStagingResult.DEFERRED
            attempt = native.find(ModelFile.build_file_id(leaf, "one"))
            assert attempt.placement._preparation.result(timeout=3).record["phase"] == "intent"
            deadline = time.monotonic() + 3
            while attempt.placement._preparation_lane._lane._native_child is not None:
                assert time.monotonic() < deadline
                time.sleep(.005)
            return attempt

        # A separate folder occupies one slot. Both sibling intents become
        # durable before the first one learns that it must use a private copy.
        admit("peer/one")
        advance(lambda: primary._copy is not None and primary._copy.ready and not native.has_attempts())
        first = admit("folder/two")
        second = admit("folder/three")
        assert first.placement._preparation_lane._lane is other
        assert second.placement._preparation_lane._lane is other
        with patch.object(second.placement, "poll", return_value=NativeChildStep.WAITING):
            advance(lambda: other._copy is not None and other._copy.ready and len(native.snapshot()) == 1)
        assert native.has_reserved_child("one", "folder")
        assert other._copy.target == ModelFile.build_file_id("folder/two", "one")
        original = (stage / "folder/two").read_bytes()
        assert next((final / "folder").glob("*/payload")).read_bytes() == original
        shutil.copy2(remote / "folder/four", stage / "folder/four")
        if change == "stop":
            owner._Controller__persist.stopped_file_names.add(other._copy.target)
        elif change == "destination":
            (final / "folder/two").write_bytes(b"keep")
        elif change == "stage":
            (stage / "folder/two").write_bytes(b"changed")
        with _denied(final / "unrelated"):
            scan()
            assert not owner.scans.reconciled("one")
            # A fresh rename must still respect the existing reservation.
            assert native.find(ModelFile.build_file_id("folder/four", "one")) is None
            if change != "none":
                assert (stage / "folder/two").read_bytes() == (b"changed" if change == "stage" else original)
                if change == "destination":
                    assert (final / "folder/two").read_bytes() == b"keep"
                else:
                    assert not (final / "folder/two").exists()
                return
            assert (final / "folder/two").read_bytes() == original
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and (native.has_attempts() or any((stage / "folder").iterdir())):
                scan()
                for _ in range(3):
                    owner.process()
                    time.sleep(.005)
            assert not native.has_attempts()
            assert not list((stage / "folder").iterdir())
            for name in ("two", "three", "four"):
                assert (final / "folder" / name).read_bytes() == (remote / "folder" / name).read_bytes()
            assert (final / "peer/one").read_bytes() == (remote / "peer/one").read_bytes()
            assert not owner._Controller__lftp.queue.called
