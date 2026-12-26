from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import MappingProxyType
from unittest.mock import patch

import pytest

from controller.pending_completion import PendingCompletions
from model import ModelFile


def test_snapshot_retains_every_label_and_discard_removes_all_exact_id_aliases():
    exact = ("folder", "selected", "New name")
    old_label = ("folder", "selected", "Old name")
    peer = ("folder", "peer", "New name")
    exact_id = ModelFile.build_file_id(*exact[:2])
    peer_id = ModelFile.build_file_id(*peer[:2])
    unscoped_alias = (exact_id, None, None)
    pending = PendingCompletions((exact, old_label, peer, unscoped_alias))
    before = pending.snapshot()
    assert before.file_ids == {exact_id, peer_id}
    assert before.entries == {exact, old_label, peer, unscoped_alias}
    assert before.targets[unscoped_alias] == exact_id
    assert pending.contains_scope(exact[0], exact[1]) and pending.contains_entry(old_label)
    assert not pending.contains_entry(("folder", "selected", None))
    with pytest.raises(TypeError):
        before.targets[peer] = exact_id
    pending.add(exact)
    assert pending.snapshot() is before

    pending.acknowledge_authority(exact_id)
    pending.acknowledge_authority(peer_id)
    pending.discard(exact_id)

    assert exact_id not in pending and peer_id in pending
    assert not pending.contains_scope(exact[0], exact[1]) and not pending.contains_entry(unscoped_alias)
    assert pending.snapshot().entries == {peer}
    assert pending.authority_snapshot() == {peer_id}
    assert before.entries == {exact, old_label, peer, unscoped_alias}
    assert before.file_ids == {exact_id, peer_id}
    pending.acknowledge_authority(exact_id)
    pending.add(exact)
    assert not pending.authority_rebuilt(exact_id)


def test_scan_discovery_never_replaces_a_transfer_retirement_or_outlives_its_file():
    selected, peer = ("file", "one", None), ("file", "two", None)
    key, other = (ModelFile.build_file_id(*entry[:2]) for entry in (selected, peer))
    pending = PendingCompletions()
    pending.add(selected, discovered=True)
    pending.add(peer, discovered=True)
    assert pending.discovered(key) and pending.discovered(other)
    pending.register_retirements({selected: key})
    pending.add(selected, discovered=True)
    assert not pending.discovered(key) and pending.discovered(other)
    pending.discard(other)
    pending.add(peer)
    assert not pending.discovered(other)


def test_registering_a_new_retirement_reuses_exact_ids_and_rearms_only_its_authority():
    selected, peer = ("folder", "selected", None), ("folder", "peer", None)
    targets = {entry: ModelFile.build_file_id(*entry[:2]) for entry in (selected, peer)}
    pending = PendingCompletions()
    with patch.object(ModelFile, "build_file_id", side_effect=AssertionError("indexed IDs must be reused")):
        pending.register_retirements(targets)
        first = pending.snapshot()
        selected_id, peer_id = targets[selected], targets[peer]
        pending.acknowledge_authority(selected_id)
        pending.acknowledge_authority(peer_id)
        pending.await_source(selected_id)
        pending.await_source(peer_id)
        pending.register_retirements({selected: selected_id})
        assert pending.snapshot() is first
        assert selected_id in pending and peer_id in pending
        assert pending.authority_snapshot() == {peer_id}
        assert not pending.awaiting_source(selected_id) and pending.awaiting_source(peer_id)
        pending.acknowledge_authority(peer_id)
        assert not pending.awaiting_source(peer_id)
        pending.await_source(peer_id)
        pending.discard(peer_id)
        assert not pending.awaiting_source(peer_id)
        assert dict(first.targets) == targets


def test_snapshot_finishing_after_discard_cannot_cache_an_obsolete_membership():
    entry = ("folder", "selected", "Old name")
    same_id = ("folder", "selected", "New name")
    pending = PendingCompletions((entry, same_id))
    file_id = ModelFile.build_file_id(*entry[:2])
    entered, finish = Event(), Event()

    def held_snapshot(targets):
        entered.set()
        assert finish.wait(3)
        return MappingProxyType(targets)

    with ThreadPoolExecutor(max_workers=1) as peer, \
            patch("controller.pending_completion.MappingProxyType", side_effect=held_snapshot):
        before = peer.submit(pending.snapshot)
        try:
            assert entered.wait(1)
            pending.discard(file_id)
        finally:
            finish.set()
        assert before.result(timeout=3).entries == {entry, same_id}

    assert not pending.snapshot().entries
    assert not pending.snapshot().file_ids
