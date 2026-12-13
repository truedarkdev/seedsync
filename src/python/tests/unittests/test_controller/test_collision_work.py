import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from hashlib import sha256
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from controller import collision_claim
from controller.collision_work import CollisionWork, PendingSettlement, QueueCollisionTerminal


def test_only_the_parked_queue_waits_for_its_preparation_and_settlement():
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    intent, replacement = SimpleNamespace(), SimpleNamespace()
    work.preparation = SimpleNamespace(intent=intent)
    assert work.waiting_for_queue(intent)
    assert not work.waiting_for_queue(replacement)
    work.preparation = None
    scope = QueueCollisionTerminal(root="folder", pair_id="pair", scanner=None, tracker=None, invalidation=1,
                                   intent=intent, lifecycle=0, batch=None, index=0)
    work.settlement = PendingSettlement(claim=None, epoch=0, scope=scope)
    assert work.waiting_for_queue(intent)
    assert not work.waiting_for_queue(replacement)
    work.settlement = None
    assert not work.waiting_for_queue(intent)


@pytest.mark.parametrize("interrupt", ["settle", "shutdown"])
def test_claim_io_does_not_hold_state_lock_or_lose_private_file(tmp_path, interrupt):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"payload")
    target.write_bytes(b"payload")
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    entered, release = Event(), Event()
    begin = collision_claim.begin_comparison

    def hold(*args, **kwargs):
        claim = begin(*args, **kwargs)
        entered.set()
        assert release.wait(5)
        return claim

    src, dst = str(source), str(target)
    try:
        with ThreadPoolExecutor(1) as pool, patch.object(collision_claim, "begin_comparison", hold):
            pending = pool.submit(work.compare_leaf, src, dst)
            try:
                assert entered.wait(3)
                assert work.lock.acquire(False)
                work.lock.release()
                assert not work.idle()
                assert work.io_overlaps(src, dst)
                assert not work.io_overlaps(src + ".other", dst + ".other")
                assert not work.cancel_for_refresh()
                if interrupt == "shutdown":
                    work.shutdown()
            finally:
                release.set()
            assert pending.result(timeout=3) == "pending"
        if interrupt == "settle":
            assert work.comparison.result(timeout=3)[0] == "equal"
            assert work.settle_for_tree(src, dst) == "equal"
            assert not source.exists()
        else:
            assert source.read_bytes() == b"payload"
        assert work.idle()
        assert target.read_bytes() == b"payload"
        assert set(tmp_path.iterdir()) <= {source, target}
    finally:
        work.shutdown()


@pytest.mark.parametrize("change", ["none", "released", "cancelled", "new-comparison", "new-epoch"])
def test_retry_observation_rechecks_owner_after_unlocked_disk_read(tmp_path, change):
    from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    controller._Controller__retry_move_incarnation = "a" * 32
    owner = controller._collisions
    retries = controller._Controller__retry_moves
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"payload")
    target.write_bytes(b"payload")
    file_id = "source"
    subject = sha256(file_id.encode()).hexdigest()
    entered, release = Event(), Event()
    read_sidecar = collision_claim.read_sidecar

    def hold(path):
        entered.set()
        assert release.wait(5)
        return read_sidecar(path)

    claim = collision_claim.begin_comparison(
        str(source), str(target), None, file_id, None, None, None, controller.logger,
    )
    try:
        with owner.lock:
            callback = owner.start_comparison(claim, Event(), lambda *_: None)
            retries.collision_claim = claim
        callback()
        assert owner.comparison.result(timeout=3)[0] == "equal"
        if change == "none":
            lstat = collision_claim.os.lstat

            def denied(path, *args, **kwargs):
                if path == claim.original:
                    raise PermissionError
                return lstat(path, *args, **kwargs)

            with patch.object(collision_claim.os, "lstat", denied):
                observed = controller.get_retry_move_claim_observation(subject)
            assert observed["state"] == "unknown"
            assert observed["claim_token"] is None
        with ThreadPoolExecutor(1) as pool, patch.object(collision_claim, "read_sidecar", hold):
            pending = pool.submit(controller.get_retry_move_claim_observation, subject)
            try:
                assert entered.wait(3)
                work = controller._Controller__work_state_lock
                assert work.acquire(False)
                try:
                    assert owner.lock.acquire(False)
                    try:
                        if change == "released":
                            retries.collision_claim = None
                        elif change == "cancelled":
                            owner.cancelled.set()
                        elif change == "new-comparison":
                            owner.comparison = pool.submit(lambda: None)
                        elif change == "new-epoch":
                            owner.epoch += 1
                    finally:
                        owner.lock.release()
                finally:
                    work.release()
            finally:
                release.set()
            observed = pending.result(timeout=3)
            assert observed["state"] == ("equal" if change == "none" else "unknown")
            assert bool(observed["claim_token"]) == (change == "none")
    finally:
        with owner.lock:
            owner.clear()
            retries.collision_claim = None
        owner.shutdown()
        claim.restore_cancelled()
    assert source.read_bytes() == target.read_bytes() == b"payload"


@pytest.mark.parametrize("outcome", ["pending", "equal", "mismatch", "cancelled", "failed", "busy"])
def test_guarded_refresh_is_a_one_shot_poll_without_a_disk_read(tmp_path, outcome):
    from concurrent.futures import Future
    from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    controller._Controller__retry_move_incarnation = "a" * 32
    owner = controller._collisions
    retries = controller._Controller__retry_moves
    owner.claim = retries.collision_claim = collision_claim.CollisionClaim(
        "file", "private", "target", (), "sidecar", "pair", "selected",
    )
    owner.cancelled = Event()
    future = owner.comparison = Future()
    if outcome == "failed":
        future.set_exception(OSError())
    elif outcome == "cancelled":
        owner.cancelled.set()
    elif outcome != "pending":
        future.set_result(("mismatch" if outcome == "mismatch" else "equal", (), ()))
    now = datetime.now()
    retries.arm_guarded_poll(owner.claim, future, "a" * 32, now + timedelta(seconds=3), 5)
    with controller._Controller__work_state_lock, patch.object(collision_claim, "read_sidecar") as read:
        if outcome == "busy":
            with owner.lock:
                assert not controller.take_manual_retry_status_refresh(now)
            assert retries.has_guarded_poll()
            now += timedelta(seconds=1)
        refresh = controller.take_manual_retry_status_refresh(now)
        read.assert_not_called()
        assert refresh is (outcome in ("pending", "equal", "busy"))
        assert not controller.take_manual_retry_status_refresh(now)
        assert not retries.has_guarded_poll()
