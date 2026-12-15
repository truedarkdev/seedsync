from dataclasses import replace
from datetime import datetime, timedelta

from controller.checkpoint_ownership import CheckpointOwnership, CheckpointScope
from controller.scan import ScannerResult
from lftp import LftpJobStatus
from system import SystemFile


def _scope(now, rows):
    return CheckpointScope("session", 1, 7, {}, now + timedelta(seconds=30), False, now,
                           [(row.name, row.path_pair_id, None) for row in rows], set(), lambda *_: False)


def test_one_scan_repairs_many_checkpoints_without_repeated_walks():
    class Entries(list):
        visits = 0

        def __iter__(self):
            for value in super().__iter__():
                self.visits += 1
                yield value

    now = datetime.now()
    rows = [LftpJobStatus(i, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, f"leaf-{i}", "") for i in range(64)]
    scope = _scope(now, rows)
    by_id = {row.file_id: [row] for row in rows}
    scope.markers.update(by_id)
    owner = CheckpointOwnership()
    broken = ScannerResult(now, [], list(by_id), generation=1, session_token=scope.session, scan_started_at=now)
    masked = owner.reconcile(scope, rows, by_id, set(), broken, "fresh_healthy", True)
    assert masked.keys() == by_id.keys() and all(masked[row.file_id] is not row for row in rows)
    entries = Entries()
    for row in rows:
        item = SystemFile(row.name, 12, False)
        item.status_sidecar_ready = True
        entries.append(item)
    later = now + timedelta(seconds=1)
    scan = ScannerResult(later, entries, generation=2, session_token=scope.session, scan_started_at=later)
    entries.visits = 0
    scope = replace(scope, now=later, generation=2)
    assert owner.reconcile(scope, rows, by_id, set(by_id), scan, "fresh_healthy", True) == {}
    assert not scope.markers and not owner.rechecks
    assert entries.visits == len(rows)


def test_cached_presentation_requires_committed_ownership_and_the_original_lease():
    row = LftpJobStatus(1, LftpJobStatus.Type.GET, LftpJobStatus.State.RUNNING, "payload", "")
    scope = _scope(datetime.now(), [row])
    owner = CheckpointOwnership()
    counts = {row.file_id: 1}

    def cached(current=scope):
        return owner.presentation(current, [row], [row], counts, 7, "cached_inflight", False)

    owner.stage(scope, [row], counts, 7, "fresh_healthy", True)
    assert not cached()
    owner.finish(True)
    assert cached() == {row.file_id}
    assert not cached(replace(scope, expiry=scope.expiry + timedelta(seconds=1)))
    assert not cached(replace(scope, stopped=lambda *_: True))
    assert not cached(replace(scope, stopped=None))
    assert not cached(replace(scope, epoch=8))
    assert not cached(replace(scope, now=scope.expiry))
    owner.stage(scope, [row], counts, 7, "fresh_healthy", True)
    owner.finish(False)
    assert not cached()
