"""Verify Linux descriptor checks on a child with other active files."""

from contextlib import contextmanager
import os
import sys
from unittest.mock import patch

import pexpect
import pytest

from controller.omitted_stage import _writer_refusal


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux descriptor metadata")
@pytest.mark.parametrize("case", ["closed", "read_only", "held", "peer_read_only", "reused"])
def test_only_matching_descriptors_need_access_flags(tmp_path, case):
    retired, peer, folder = tmp_path / "retired", tmp_path / "peer", tmp_path / "folder"
    folder.mkdir()
    retired.touch()
    peer.touch()
    info = retired.stat()
    child = pexpect.spawn(sys.executable, ["-u", "-c", """
import os, sys
retired, peer, leaf, case = sys.argv[1:]
others = [open(leaf, "ab") for _ in range(24)]
writer = open(peer, "rb" if case == "peer_read_only" else "ab")
old = None if case == "closed" else open(retired, "ab" if case == "held" else "rb")
print("ready", writer.fileno(), old.fileno() if old else -1)
input()
os.dup2(others[0].fileno(), old.fileno())
print("replaced")
input()
""", str(retired), str(peer), str(folder / "part"), case], echo=False, timeout=3)
    try:
        child.expect(rb"ready (\d+) (-?\d+)\r?\n")
        current, previous = (int(value) for value in child.match.groups())
        checked = []

        @contextmanager
        def flags(path, mode):
            fd = int(os.path.basename(path))
            checked.append(fd)
            with open(path, mode) as stream:
                yield stream
            if case == "reused" and fd == previous:
                # The set of descriptor numbers stays unchanged.
                child.sendline(b"replace")
                child.expect_exact(b"replaced")

        with patch("controller.omitted_stage.open", flags, create=True):
            refusal = _writer_refusal(child, (info.st_dev, info.st_ino), (str(peer),))
        assert refusal == {
            "held": "still_open", "peer_read_only": "peer_not_writable", "reused": "descriptors_unknown",
        }.get(case)
        assert set(checked) <= {current, previous}
        if case not in ("held", "reused"):
            assert current in checked
        if case != "closed":
            assert previous in checked
    finally:
        child.close(force=True)
