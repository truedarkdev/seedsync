from pathlib import Path

import pytest

from controller.queue_collision import CollisionLeafReaders, CollisionLeafTrace, QueueCollisionBatch


@pytest.mark.parametrize("drift", [None, "stage-reappears", "final-replaced", "remote-changed", "partial-source"])
def test_retired_and_pending_leaves_share_one_proof(tmp_path, drift):
    staging, final = tmp_path / "staging", tmp_path / "final"
    names = ("first.bin", "second.bin")
    for root in (staging, final):
        root.mkdir()
        for name in names:
            (root / name).write_bytes(b"complete")

    def signature(path):
        value = Path(path).lstat()
        return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns, value.st_mode

    remote = {name: ("absent", None, None) for name in names}
    readers = CollisionLeafReaders(
        str(staging), str(final), lambda root, name: str(Path(root) / name), signature,
        lambda actual, expected: actual == expected, remote.__getitem__,
        lambda path: Path(path + ".lftp-pget-status").exists(),
    )
    checked_mounts = []
    batch = QueueCollisionBatch.capture(readers, names, ("test-scan", 1), 2, 32, checked_mounts.append, CollisionLeafTrace())
    assert checked_mounts == [str(staging), str(final)]
    assert batch.is_current(readers)
    (staging / names[0]).unlink()
    batch.index += 1
    assert batch.is_current(readers)

    if drift == "stage-reappears":
        (staging / names[0]).write_bytes(b"complete")
    elif drift == "final-replaced":
        (final / names[0]).rename(final / "older.bin")
        (final / names[0]).write_bytes(b"complete")
    elif drift == "remote-changed":
        remote[names[1]] = ("file", 8, 1)
    elif drift == "partial-source":
        (staging / (names[1] + ".lftp-pget-status")).touch()
    assert batch.is_current(readers) is (drift is None)
