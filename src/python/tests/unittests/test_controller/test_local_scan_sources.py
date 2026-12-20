import weakref
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller import Controller, ModelBuilder
from controller.command_completion import CommandCompletions, CompletionPublication
from controller.pending_completion import PendingCompletions
from controller.pending_completion_floor import PendingCompletionProgress
from controller.root_move_retries import RootMoveRetries
from controller.scan.final_visibility import FinalMoveVisibility
from controller.local_scan_sources import LocalScanSources, LocalScanToken
from controller.model_updater import ModelUpdater
from controller.scan import LocalScanner, MultiPathLocalScanner
from controller.scan.progressive import _ProgressiveScanAccumulator
from controller.scan.scanner_process import ScannerResult
from controller.scan.source_settlement import collect_local_root_sources
from model import ModelFile
from system import SystemFile
from web.serialize.serialize_model import SerializeModel


def _root(pair, size=6, name="folder"):
    node = SystemFile(name, size, is_dir=True)
    node.path_pair_id = pair
    node.add_child(SystemFile("leaf", size))
    return node


def _source(root, generation, session="scope-session"):
    return {ModelFile.build_file_id(root.name, root.path_pair_id): (root, session, generation)}


@pytest.mark.parametrize("cut", ["confirmed_delete", "newer_scan"])
def test_scanner_callback_cannot_restore_an_older_or_confirmed_deleted_local_root(tmp_path, cut):
    pair = "selected"
    folder = tmp_path / "folder"
    folder.mkdir()
    content = folder / "payload"
    content.write_bytes(b"old")
    scanner = MultiPathLocalScanner([LocalScanner(str(tmp_path), path_pair_id=pair, use_temp_file=False)])
    accumulator = _ProgressiveScanAccumulator()

    def capture(generation, state=accumulator):
        roots = scanner.scan()
        state.apply([ScannerResult(
            datetime.now(), roots, scanned_path_pair_ids={pair}, generation=generation,
            is_progress=True, session_token="scope-session",
            root_scan_outcomes_by_pair={pair: {"folder": (True, True)}},
        )], {pair})
        return collect_local_root_sources(True, state, None).sources

    initial = capture(11)
    key = ModelFile.build_file_id("folder", pair)
    old_root = initial[key][0]
    assert old_root.path_pair_id == pair and old_root.size == 3
    builder = ModelBuilder()
    builder.adopt_local_root_scan_sources(initial)
    assert builder.has_current_local_root_scan_proof(key, "scope-session", 11, expected_source=old_root)

    peer = _root("peer")
    peer_key = ModelFile.build_file_id("folder", "peer")
    if cut == "confirmed_delete":
        assert accumulator.confirm_local_deletion(pair, "folder", (), 11, "scope-session")
        builder.confirm_local_deletions({key})
        assert builder.get_local_source_root(key) is None
        assert not collect_local_root_sources(True, accumulator, None).sources
        builder.adopt_local_root_scan_sources(_source(peer, 81))
        current = None
    else:
        content.write_bytes(b"new-scan")
        newer = capture(12)
        current = newer[key][0]
        assert current.size == 8
        builder.adopt_local_root_scan_sources({**newer, **_source(peer, 81)})
        assert builder.has_current_local_root_scan_proof(key, "scope-session", 12)

    builder.adopt_local_root_scan_sources(initial)
    assert builder.get_local_source_root(key) is current
    assert not builder.has_current_local_root_scan_proof(key, "scope-session", 11)
    assert builder.get_local_source_root(peer_key) is peer
    assert builder.has_current_local_root_scan_proof(peer_key, "scope-session", 81)
    if cut == "confirmed_delete":
        newer = capture(12, _ProgressiveScanAccumulator())
        builder.adopt_local_root_scan_sources({**newer, **_source(peer, 81)})
        assert builder.has_current_local_root_scan_proof(key, "scope-session", 12)


def test_scoped_adoption_transfers_exact_ownership_with_one_comparison_and_no_peer_rebucketing():
    builder = ModelBuilder()
    first = _root("selected")
    peers = [_root("peer", name=f"folder-{index}") for index in range(32)]
    peer_proofs = {file_id: triple for root in peers for file_id, triple in _source(root, 9).items()}
    builder.adopt_local_root_scan_sources({**_source(first, 3), **peer_proofs})
    key = ModelFile.build_file_id("folder", "selected")
    previous_peer_bucket = builder._ModelBuilder__local_files_by_pair["peer"]
    cached = builder.build_model()
    newer = _root("selected")
    comparisons = 0
    original = SystemFile.__eq__

    def counted(left, right):
        nonlocal comparisons
        if left is first or left is newer:
            comparisons += 1
        return original(left, right)

    with patch.object(SystemFile, "__eq__", counted), patch.object(
            builder, "_ModelBuilder__refresh_source_name_counts",
            side_effect=AssertionError("adoption rebucketed unrelated Local sources"),
    ):
        builder.adopt_local_root_scan_sources({**_source(newer, 4), **peer_proofs})
    assert comparisons == 1
    assert builder._ModelBuilder__local_files_by_pair["peer"] is previous_peer_bucket
    assert builder.get_local_source_root(key) is newer
    assert not builder.has_current_local_root_scan_proof(key, "scope-session", 3)
    assert builder.has_current_local_root_scan_proof(key, "scope-session", 4)
    assert builder.build_model() is cached


def test_partial_or_failed_current_wave_revokes_omitted_proofs_without_dropping_sources():
    owner = LocalScanSources()
    selected, peer = _root("selected"), _root("peer")
    selected_key, peer_key = (ModelFile.build_file_id("folder", pair) for pair in ("selected", "peer"))
    owner.adopt({**_source(selected, 3), **_source(peer, 19)}, publish_sources=lambda *_: None)
    owner.adopt(_source(selected, 4), publish_sources=lambda *_: None)
    assert owner.get("peer", peer_key) is peer
    assert owner.proof("peer", peer_key) is None
    assert owner.proof("selected", selected_key) == ("scope-session", 4, selected)
    owner.adopt({}, publish_sources=lambda *_: None)
    assert owner.get("selected", selected_key) is selected
    assert owner.proof("selected", selected_key) is None


def test_deferred_pair_cannot_publish_across_same_content_local_source_rebinding():
    builder = ModelBuilder()
    selected, peer = _root("selected"), _root("peer")
    key = ModelFile.build_file_id("folder", "selected")
    peer_key = ModelFile.build_file_id("folder", "peer")
    remotes = [_root("selected"), _root("peer")]
    builder.set_remote_files(remotes)
    builder.adopt_local_root_scan_sources({**_source(selected, 1), **_source(peer, 1)})
    standing = builder.build_model()
    staged = builder.build_authoritative_pair_roots("selected", [selected], [remotes[0]], set(), defer_render=True)
    assert staged is not None
    refreshed_peer = _root("peer")
    builder.adopt_local_root_scan_sources({**_source(selected, 1), **_source(refreshed_peer, 2)})
    assert builder.authorize_authoritative_pair_delta(lambda file_id: standing.get_file(file_id) is not None, staged)
    current = _root("selected")
    builder.adopt_local_root_scan_sources({**_source(current, 2), **_source(refreshed_peer, 2)})
    assert not builder.authorize_authoritative_pair_delta(lambda file_id: standing.get_file(file_id) is not None, staged)
    assert builder.get_local_source_root(key) is current
    assert builder.get_local_source_root(peer_key) is refreshed_peer


def test_authoritative_pair_replacement_fences_old_proof_until_its_exact_source_is_adopted():
    builder = ModelBuilder()
    old, new = _root("selected", 3), _root("selected", 9)
    key = ModelFile.build_file_id("folder", "selected")
    builder.adopt_local_root_scan_sources(_source(old, 4))
    builder.replace_completed_pair_sources_for_full_rebuild("selected", [new], None, None)
    builder.adopt_local_root_scan_sources(_source(old, 4))
    assert builder.get_local_source_root(key) is new
    assert builder.local_root_scan_proof_generation(key) is None
    builder.adopt_local_root_scan_sources(_source(new, 4))
    assert builder.has_current_local_root_scan_proof(key, "scope-session", 4, expected_source=new)


def test_retired_epochs_do_not_reclaim_a_restarted_selected_scope():
    builder = ModelBuilder()
    first, second, current = [_root("selected", size) for size in (3, 5, 6)]
    for root, session, generation in ((first, "one", 14), (second, "two", 7), (current, "three", 2)):
        builder.adopt_local_root_scan_sources(_source(root, generation, session))
    for root, session, generation in ((first, "one", 14), (second, "two", 7)):
        builder.adopt_local_root_scan_sources(_source(root, generation, session))
    key = ModelFile.build_file_id("folder", "selected")
    assert builder.get_local_source_root(key) is current
    assert builder.has_current_local_root_scan_proof(key, "three", 2)


def test_partial_authoritative_render_matches_the_full_selected_root_and_leaves_peer_source_exact():
    builder = ModelBuilder()
    selected, peer = _root("selected", 3), _root("peer", 7)
    selected_id = ModelFile.build_file_id("folder", "selected")
    peer_id = ModelFile.build_file_id("folder", "peer")
    remotes = [_root("selected"), _root("peer", 8)]
    builder.set_remote_files(remotes)
    builder.adopt_local_root_scan_sources({**_source(selected, 1), **_source(peer, 19)})
    live = builder.build_model()
    replacement = _root("selected", 6)
    partial = builder.build_authoritative_pair_roots("selected", [replacement], [remotes[0]], set())
    assert partial is not None
    builder.adopt_local_root_scan_sources({**_source(replacement, 2), **_source(peer, 19)})
    full = builder.build_model()
    serialize = SerializeModel._SerializeModel__model_file_to_json_dict
    assert serialize(partial.model.get_file(selected_id)) == serialize(full.get_file(selected_id))
    assert serialize(live.get_file(peer_id)) == serialize(full.get_file(peer_id))
    assert builder.get_local_source_root(peer_id) is peer
    assert builder.has_current_local_root_scan_proof(peer_id, "scope-session", 19)


def test_replay_of_deleted_root_does_not_expire_a_later_sibling_in_the_same_scan():
    builder = ModelBuilder()
    deleted = _root("selected")
    peer = _root("selected", name="later-sibling")
    deleted_id = ModelFile.build_file_id("folder", "selected")
    peer_id = ModelFile.build_file_id("later-sibling", "selected")
    captured = _source(deleted, 8)
    builder.adopt_local_root_scan_sources(captured)
    builder.adopt_local_root_scan_sources({**captured, **_source(peer, 8)})
    builder.confirm_local_deletions({deleted_id})
    builder.adopt_local_root_scan_sources(captured)
    assert builder.get_local_source_root(deleted_id) is None
    assert builder.has_current_local_root_scan_proof(peer_id, "scope-session", 8, expected_source=peer)


def test_first_captured_map_cannot_restore_an_already_deleted_root():
    builder = ModelBuilder()
    old = _root("selected")
    incoming = _source(old, 11)
    key, = incoming
    builder.set_local_files([old])
    builder.confirm_local_deletions({key}, scan_cut=LocalScanToken("scope-session", 11))
    assert builder.get_local_source_root(key) is None
    builder.adopt_local_root_scan_sources(incoming)
    assert builder.get_local_source_root(key) is None
    assert not builder.has_current_local_root_scan_proof(key, "scope-session", 11)


@pytest.mark.parametrize("later_scan_is_empty", [False, True])
def test_delete_cut_releases_root_and_expires_without_its_reappearance(later_scan_is_empty):
    class TrackedRoot(SystemFile):
        pass

    owner = LocalScanSources()
    old = TrackedRoot("folder", 6, is_dir=True)
    old.path_pair_id = "selected"
    old_reference = weakref.ref(old)
    key, = _source(old, 11)
    owner.replace_pair("selected", {key: old})
    owner.confirm_delete("selected", key, old.name, LocalScanToken("scope-session", 11))
    del old
    assert old_reference() is None

    sibling = _root("selected", name="sibling")
    sibling_key, = _source(sibling, 12)
    owner.adopt({}, publish_sources=lambda *_: None, completed_pair_token=lambda _: None)
    assert owner._deletion_waves
    if later_scan_is_empty:
        owner.adopt({}, publish_sources=lambda *_: None,
                    completed_pair_token=lambda pair: ("scope-session", 12) if pair == "selected" else None)
    else:
        owner.adopt(_source(sibling, 12), publish_sources=lambda *_: None)
        assert owner.has_proof("selected", sibling_key, "scope-session", 12, sibling)
    assert not owner._deletion_waves
    assert not owner._scopes["selected"].deleted_ids
    recreated = _root("selected")
    owner.adopt(_source(recreated, 11), publish_sources=lambda *_: None)
    assert owner.get("selected", key) is None
    owner.adopt({**_source(recreated, 13), **_source(sibling, 13)}, publish_sources=lambda *_: None)
    assert owner.has_proof("selected", key, "scope-session", 13, recreated)


@pytest.mark.parametrize(("replay", "delete_generation"), [(False, 11), (True, 11), (True, 12)])
def test_first_proof_fence_preserves_a_real_later_recreation_and_same_name_peer(tmp_path, replay, delete_generation):
    pair = "selected"
    folder = tmp_path / "folder"
    folder.mkdir()
    content = folder / "payload"
    content.write_bytes(b"old")
    sibling_folder = tmp_path / "sibling"
    sibling_folder.mkdir()
    (sibling_folder / "payload").write_bytes(b"sibling")
    scanner = MultiPathLocalScanner([LocalScanner(str(tmp_path), path_pair_id=pair, use_temp_file=False)])
    accumulator = _ProgressiveScanAccumulator()

    def capture(generation, complete=True):
        roots = scanner.scan()
        accumulator.apply([ScannerResult(
            datetime.now(), roots, scanned_path_pair_ids={pair}, generation=generation,
            is_progress=True, session_token="scope-session",
            root_scan_outcomes_by_pair={pair: {"folder": (complete, True), "sibling": (True, True)}},
        )], {pair})
        return collect_local_root_sources(True, accumulator, None).sources

    initial = capture(11)
    key = ModelFile.build_file_id("folder", pair)
    old = initial[key][0]
    builder = ModelBuilder()
    builder.set_local_files([old])
    assert not builder.has_current_local_root_scan_proof(key, "scope-session", 11)
    controller = Controller.__new__(Controller)
    controller._Controller__model_builder = builder
    controller._Controller__progressive_joint_mode = True
    controller._Controller__local_scan_process = SimpleNamespace(
        session_token="scope-session", generation=delete_generation,
    )
    controller._Controller__progressive_local_scan_state = accumulator
    updater = ModelUpdater(controller)
    completions = CommandCompletions(
        persist=SimpleNamespace(final_move_succeeded_file_names=set(), move_failure_counts={}),
        pending=PendingCompletions(), progress=PendingCompletionProgress(), retries=RootMoveRetries(),
        builder=builder, model=None, model_lock=None, paths=None, starts=Mock(), visibility=FinalMoveVisibility(),
        scanner=controller._Controller__local_scan_process, updater=updater, native_updater=True,
        progressive=True, failure_limit=4, logger=Mock(),
        effects=CompletionPublication(Mock(), Mock(), Mock(), Mock(), Mock(), Mock()),
    )
    content.unlink()
    folder.rmdir()
    completions.delete_local(key, pair)
    assert builder.get_local_source_root(key) is None
    sibling_key = ModelFile.build_file_id("sibling", pair)
    remaining = collect_local_root_sources(True, accumulator, None).sources
    assert set(remaining) == {sibling_key}
    assert remaining[sibling_key][1:] == ("scope-session", 11)

    peer = _root("peer")
    peer_key = ModelFile.build_file_id("folder", "peer")
    builder.adopt_local_root_scan_sources(_source(peer, 81))
    if replay:
        builder.adopt_local_root_scan_sources({key: initial[key]})
        assert builder.get_local_source_root(key) is None
        assert not builder.has_current_local_root_scan_proof(key, "scope-session", 11)
        assert builder.has_current_local_root_scan_proof(peer_key, "scope-session", 81, expected_source=peer)
        builder.adopt_local_root_scan_sources(initial)
    else:
        builder.adopt_local_root_scan_sources({**remaining, **_source(peer, 81)})
    assert builder.get_local_source_root(key) is None
    assert builder.has_current_local_root_scan_proof(
        sibling_key, "scope-session", 11, expected_source=remaining[sibling_key][0],
    )
    assert builder.has_current_local_root_scan_proof(peer_key, "scope-session", 81, expected_source=peer)
    if not replay:
        del initial, old

    folder.mkdir()
    content.write_bytes(b"recreated")
    partial = capture(12, complete=False)
    assert key not in partial and sibling_key in partial
    builder.adopt_local_root_scan_sources({**partial, **_source(peer, 81)})
    assert builder.get_local_source_root(key) is None
    recreated = capture(13)
    current = recreated[key][0]
    assert current.size == 9
    builder.adopt_local_root_scan_sources({**recreated, **_source(peer, 81)})
    assert builder.get_local_source_root(key) is current
    assert builder.has_current_local_root_scan_proof(key, "scope-session", 13, expected_source=current)
    assert builder.has_current_local_root_scan_proof(peer_key, "scope-session", 81, expected_source=peer)
    if replay:
        builder.adopt_local_root_scan_sources(initial)
        assert builder.get_local_source_root(key) is current
        assert builder.has_current_local_root_scan_proof(peer_key, "scope-session", 81, expected_source=peer)


@pytest.mark.parametrize("changed", [False, True])
def test_refresh_local_only_proof_invalidates_only_for_data_changes(changed):
    pair = "selected"
    builder = ModelBuilder(publish_rendered_roots=False)
    initial = _root(pair)
    builder.set_local_files([initial])
    builder.set_unknown_local_path_pair_ids({pair})
    key, = _source(initial, 1)
    builder.adopt_local_root_scan_sources(_source(initial, 1))
    builder.build_model(
        local_scan_session="scope-session", local_scan_generation=1, reconciled_remote_path_pair_ids={pair},
    )
    replacement = _root(pair, 9 if changed else 6)
    builder.adopt_local_root_scan_sources(_source(replacement, 2))
    assert builder.has_current_local_root_scan_proof(key, "scope-session", 2, expected_source=replacement)
    assert builder.get_local_source_root(key) is replacement
    assert builder.has_changes() is changed
