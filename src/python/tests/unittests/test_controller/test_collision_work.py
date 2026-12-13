import logging
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch

import pytest

from controller import collision_claim
from controller.collision_work import CollisionWork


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
