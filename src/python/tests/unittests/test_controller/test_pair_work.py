from types import SimpleNamespace

import pytest

from common import PathPairError
from controller.pair_work import PairWork, pair_path
from model import ModelFile


def test_relocation_and_worker_claims_exclude_only_the_same_pair():
    work = PairWork()
    pair = SimpleNamespace(id="one", name="first", local_path="/final", enabled=True)
    proof = SimpleNamespace(old_path="/final")
    key = ModelFile.build_file_id("same", "one")
    peer = ModelFile.build_file_id("same", "two")
    owners = set()
    assert work.begin_dispatch(key, "one", owners)
    with pytest.raises(PathPairError, match="busy"):
        work.reserve(pair, pair, proof, set())
    work.validating.add(key)
    work.dispatching.difference_update(owners)
    assert set(work.owners(key)) == {key}
    with pytest.raises(PathPairError, match="busy"):
        work.reserve(pair, pair, proof, set())
    work.finish_workers(set(), {key})
    work.reserve(pair, pair, proof, set())
    assert not work.begin_dispatch(key, "one", set())
    assert work.begin_dispatch(peer, "two", set())
    assert work.dispatching == {peer}
    work.release(pair.id)
    assert work.begin_dispatch(key, "one", set())


def test_legacy_and_scoped_owners_are_separate():
    assert pair_path("root/child", None) == "root/child"
    assert pair_path("root/child", "one") is None
    scoped = ModelFile.build_file_id("root/child", "one")
    assert pair_path(scoped, "one") == "root/child"
    assert pair_path(scoped, None) is None
    assert pair_path(scoped, "two") is None

def test_invalid_path_still_blocks_only_its_declared_pair():
    key = '["one",null]'
    assert pair_path(key, "one") == ""
    assert pair_path(key, "two") is None
    work = PairWork()
    work.dispatching.add(key)
    with pytest.raises(PathPairError, match="busy"):
        work.require_idle(SimpleNamespace(id="one", name="first"), set())
