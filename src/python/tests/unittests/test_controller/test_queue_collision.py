import logging
import os
from pathlib import Path

import pytest

from controller import collision_claim, placement_publication, queue_collision
from controller.queue_collision import CollisionLeafReaders, CollisionLeafTrace, CollisionRefusal, QueueCollisionBatch


TOKEN = ("test-scan", 1)
OWNER = ("target", "pair")
NAMES = ("first.bin", "second.bin")


@pytest.fixture
def twins(tmp_path):
    staging, final = tmp_path / "staging", tmp_path / "final"
    for root in (staging, final):
        root.mkdir()
        for name in NAMES:
            (root / name).write_bytes(b"complete")
    remote = {name: ("absent", None, None) for name in NAMES}
    readers = CollisionLeafReaders(
        str(staging), str(final), remote.__getitem__,
        lambda path: Path(path + ".lftp-pget-status").exists(),
    )
    return staging, final, remote, readers


@pytest.mark.parametrize("drift", [
    None, "stage-reappears", "stage-inaccessible", "final-replaced", "remote-changed", "partial-source",
])
def test_retired_and_pending_leaves_share_one_proof(twins, monkeypatch, drift):
    staging, final, remote, readers = twins
    names = NAMES
    trace = CollisionLeafTrace()
    batch = QueueCollisionBatch.capture(readers, names, TOKEN, 2, 32, trace)

    def select():
        return batch.select(readers, TOKEN, OWNER, None, trace)

    assert select().relative == names[0]
    (staging / names[0]).unlink()
    batch.settle("equal", 0)
    assert select().relative == names[1]

    if drift == "stage-reappears":
        (staging / names[0]).write_bytes(b"complete")
    elif drift == "stage-inaccessible":
        lstat = os.lstat
        candidate = queue_collision.safe_local_candidate
        resolving = False

        def candidate_probe(root, relative):
            nonlocal resolving
            resolving = True
            try:
                return candidate(root, relative)
            finally:
                resolving = False

        def guarded_lstat(path, *args, **kwargs):
            if not resolving and Path(path) == staging / names[0]:
                raise PermissionError("selected Stage path cannot be observed")
            return lstat(path, *args, **kwargs)

        monkeypatch.setattr(queue_collision, "safe_local_candidate", candidate_probe)
        monkeypatch.setattr(os, "lstat", guarded_lstat)
    elif drift == "final-replaced":
        (final / names[0]).rename(final / "older.bin")
        (final / names[0]).write_bytes(b"complete")
    elif drift == "remote-changed":
        remote[names[1]] = ("file", 8, 1)
    elif drift == "partial-source":
        (staging / (names[1] + ".lftp-pget-status")).touch()
    if drift is None:
        assert select().relative == names[1]
    else:
        expected = PermissionError if drift == "stage-inaccessible" else CollisionRefusal
        with pytest.raises(expected):
            select()
    assert batch.index == 1


def test_cursor_and_successor_only_advance_after_the_exact_receipt(twins, monkeypatch):
    staging, final, _, readers = twins
    trace = CollisionLeafTrace()
    batch = QueueCollisionBatch.capture(readers, NAMES, TOKEN, 2, 32, trace)
    calls = []
    actual = queue_collision.safe_local_candidate

    def record_candidate(root, name):
        calls.append((root, name))
        return actual(root, name)

    monkeypatch.setattr(queue_collision, "safe_local_candidate", record_candidate)
    with pytest.raises(CollisionRefusal, match="collision_authority_stale"):
        batch.select(readers, ("test-scan", 2), OWNER, None, trace)
    assert not calls and trace.gate == "remote_token"
    selected = batch.select(readers, TOKEN, OWNER, None, trace)
    assert selected.paths == (str(staging / NAMES[0]), str(final / NAMES[0]))
    assert calls == [(str(root), name) for name in NAMES for root in (staging, final)]
    batch.settle("equal", 0, authorized=False, stopped=True)
    batch.settle("pending", 0)
    assert batch.index == 0
    with pytest.raises(CollisionRefusal, match="collision_conflict"):
        batch.settle("terminal", 0)
    (staging / NAMES[0]).unlink()
    batch.settle("equal", 0)
    with pytest.raises(CollisionRefusal, match="collision_authority_stale"):
        batch.settle("equal", 0)
    (staging / NAMES[1]).unlink()
    batch.settle("equal", 1)
    with pytest.raises(CollisionRefusal, match="scoped_rescan_request_failed"):
        batch.request_successor(lambda: False)
    assert not batch.awaiting_successor
    batch.request_successor(lambda: True)
    batch.prove_successor(readers, ("test-scan", 2))
    with pytest.raises(CollisionRefusal, match="collision_authority_stale"):
        batch.request_successor(lambda: pytest.fail("stale receipt must not request a second scan"))


@pytest.mark.parametrize(("limit", "max_bytes", "gate"), [(1, 32, "owner_identity"), (2, 7, "byte_budget")])
def test_collision_budget_refuses_before_claim(twins, monkeypatch, limit, max_bytes, gate):
    mounts = []
    monkeypatch.setattr(placement_publication, "reject_nested_mounts_or_reparse_points", mounts.append)
    *_, readers = twins
    trace = CollisionLeafTrace()
    with pytest.raises(CollisionRefusal, match="collision_not_terminalizable"):
        QueueCollisionBatch.capture(readers, NAMES, TOKEN, limit, max_bytes, trace)
    assert trace.gate == gate
    assert mounts == ([readers.staging, readers.final] if gate == "byte_budget" else [])


@pytest.mark.parametrize(("token", "fingerprint", "allowed"), [
    (("test-scan", 2), "accepted-root", True),
    (("test-scan", 2), "changed-root", False),
    (("different-session", 2), "accepted-root", False),
    (("test-scan", 0), "accepted-root", False),
    (("test-scan", 2), None, False),
])
def test_newer_scan_must_prove_the_same_full_remote_root(twins, token, fingerprint, allowed):
    staging, _, _, readers = twins
    trace = CollisionLeafTrace()
    batch = QueueCollisionBatch.capture(readers, NAMES, TOKEN, 2, 32, trace, fingerprint="accepted-root")
    if allowed:
        assert batch.select(readers, token, OWNER, None, trace, fingerprint=fingerprint).relative == NAMES[0]
    else:
        with pytest.raises(CollisionRefusal, match="collision_authority_stale"):
            batch.select(readers, token, OWNER, None, trace, fingerprint=fingerprint)
    for index, name in enumerate(NAMES):
        (staging / name).unlink()
        batch.settle("equal", index)
    batch.request_successor(lambda: True)
    if allowed:
        batch.prove_successor(readers, token, fingerprint)
    else:
        with pytest.raises(CollisionRefusal, match="collision_authority_stale"):
            batch.prove_successor(readers, token, fingerprint)


@pytest.mark.skipif(os.name != "posix", reason="requires native claim custody")
def test_revalidated_leaf_must_be_owned_by_the_exact_claim(twins):
    staging, final, _, readers = twins
    trace = CollisionLeafTrace()
    batch = QueueCollisionBatch.capture(readers, NAMES, TOKEN, 2, 32, trace)
    source, destination = str(staging / NAMES[0]), str(final / NAMES[0])
    claim = collision_claim.begin_comparison(source, destination, OWNER[1], OWNER[0], None, None, None,
                                             logging.getLogger(__name__))
    assert batch.select(readers, TOKEN, OWNER, claim, trace).paths == (source, destination)
    with pytest.raises(CollisionRefusal, match="collision_claim_identity_unknown"):
        batch.select(readers, TOKEN, ("sibling", OWNER[1]), claim, trace)
    assert batch.index == 0
