from datetime import datetime

import pytest

from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.scanner_process import ScannerResult
from system import SystemFile


@pytest.mark.parametrize("remote", [False, True])
def test_equal_remote_folders_keep_queue_identity_but_local_scans_keep_fresh_objects(remote):
    scans = _ProgressiveScanAccumulator(retain_remote_fingerprints=remote)
    key = ("pair", "folder")

    def admit(generation, child):
        folder = SystemFile("folder", 3, True)
        folder.add_child(SystemFile(child, 3))
        scans.apply([ScannerResult(
            datetime.now(), [folder, SystemFile("peer", generation)], scanned_path_pair_ids={"pair"},
            generation=generation, is_progress=True, completed_path_pair_ids={"pair"}, session_token="session",
            is_full_snapshot=True, full_snapshot_path_pair_ids={"pair"},
        )])
        return folder

    original = admit(1, "leaf")
    equal = admit(2, "leaf")
    expected = original if remote else equal
    assert scans.snapshot()[key] is expected and scans.authority()[key] is expected
    assert scans.committed_changed_keys() == {("pair", "peer")}

    replacement = admit(3, "renamed")
    assert scans.snapshot()[key] is replacement and scans.authority()[key] is replacement
    assert key in scans.committed_changed_keys()

    scans.set_session_token("replacement")
    assert key not in scans.snapshot()
