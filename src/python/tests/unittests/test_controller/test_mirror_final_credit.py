"""Verify retained MIRROR credit through its owner and the normal Builder."""

import os
import re

import pytest

from controller.mirror_final_credit import MirrorFinalCredit
from controller.model_builder import ModelBuilder
from lftp import LftpJobStatus
from model import ModelFile
from model.transfer import TransferCounters, TransferKind, TransferStatus
from system import SystemFile


_SECOND = 1_000_000_000
_MTIME = 1_700_000_000 * _SECOND
_SELECTED = "nested/kept (final).bin"
_OTHER = "nested/peer.bin"


def _root(pair, size, *, staging=False):
    root = SystemFile("release", size, True, is_staging=staging, mtime_ns=_MTIME)
    root.path_pair_id = pair
    return root


def _sources(pair, *, final_mtime=_MTIME):
    remote, local, active = _root(pair, 100), _root(pair, 200), _root(pair, 10, staging=True)
    for root, leaf_mtime in ((remote, _MTIME + 123), (local, final_mtime)):
        nested = SystemFile("nested", 60, True)
        nested.add_child(SystemFile("kept (final).bin", 50, mtime_ns=leaf_mtime))
        nested.add_child(SystemFile("peer.bin", 10, mtime_ns=_MTIME))
        root.add_child(nested)
    remote.add_child(SystemFile("delta", 40, mtime_ns=_MTIME))
    local.add_child(SystemFile("unrelated", 140))
    active.add_child(SystemFile("delta", 10, is_staging=True, mtime_ns=_MTIME))
    return remote, local, active


def _status(pair, paths=(_SELECTED,), *, patterns=None, raw=10, selected=40):
    if patterns is None:
        patterns = {f"^{re.escape(path)}$" for path in paths}
    status = LftpJobStatus(
        7, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "release", "",
        mirror_exclusion_patterns=frozenset(patterns),
    )
    status.path_pair_id = pair
    status.total_transfer_state = LftpJobStatus.TransferState(
        raw, selected, raw * 100 // selected if raw is not None and selected else None, 1, 1,
    )
    return status


def test_measured_folder_adds_verified_excluded_final_once_and_revokes_disproved_credit():
    remote, local, active = _sources("pair")
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    builder.set_active_files([active])
    for measured, expected in ((10, 60), (None, 60), (None, 60), (0, 50), (25, 75)):
        row = TransferStatus(7, TransferKind.MEASURED_FOLDER, TransferStatus.State.RUNNING, "release")
        row.path_pair_id = "pair"
        row.excluded_paths = frozenset({_SELECTED})
        row.total_transfer_state = TransferCounters(measured, None, None, None, None)
        builder.set_lftp_statuses([row])
        builder.request_rebuild()
        assert builder.build_model().get_file(row.file_id).transferred_size == expected
    _, changed, _ = _sources("pair", final_mtime=_MTIME + _SECOND)
    builder.set_local_files([changed])
    assert builder.build_model().get_file(row.file_id).transferred_size == 25


def test_refresh_credit_uses_detached_witnesses_for_previously_verified_exclusions():
    credit = MirrorFinalCredit()
    status = _status("pair")
    remote, original, active = _sources("pair")

    assert credit.running_bytes(status.file_id, remote, original, active, status, local_refreshing=False) == 50
    expanded = _status("pair", (_SELECTED, _OTHER))
    assert credit.running_bytes(status.file_id, remote, original, active, expanded, local_refreshing=True) == 50

    # Mutating the old scan's descendants cannot forge evidence for a new identity.
    new_remote, new_local, _ = _sources("pair", final_mtime=_MTIME + _SECOND)
    new_remote.children[0].children[0] = SystemFile("kept (final).bin", 50, mtime_ns=_MTIME + _SECOND)
    original.children[0].children[0] = new_local.children[0].children[0]
    assert credit.running_bytes(status.file_id, new_remote, new_local, active, status, local_refreshing=True) == 0
    assert credit.running_bytes(status.file_id, new_remote, new_local, active, status, local_refreshing=False) == 50


@pytest.mark.parametrize("overlap", ("leaf", "collision", "remote_alias", "local_alias", "active_alias", "sidecar"))
def test_refresh_credit_fails_closed_for_overlap_and_ambiguous_evidence(overlap):
    credit = MirrorFinalCredit()
    status = _status("pair", (_SELECTED, _OTHER))
    remote, local, active = _sources("pair")
    assert credit.queue_inventory(status.file_id, remote, local).paths == (_SELECTED, _OTHER)
    _, replacement, _ = _sources("pair")

    if overlap == "leaf":
        staged = SystemFile("nested", 50, True, is_staging=True)
        staged.add_child(SystemFile("kept (final).bin", 50, is_staging=True, mtime_ns=_MTIME))
        active.add_child(staged)
    elif overlap == "collision":
        staged = SystemFile("nested", 0, True, is_staging=True)
        staged.has_staging_collision = True
        active.add_child(staged)
    elif overlap == "remote_alias":
        remote.children[0].add_child(SystemFile("kept (final).bin", 50, mtime_ns=_MTIME))
    elif overlap == "local_alias":
        replacement.children[0].add_child(SystemFile("kept (final).bin", 50, mtime_ns=_MTIME))
    elif overlap == "active_alias":
        active.add_child(SystemFile("nested", 0, True, is_staging=True))
        active.add_child(SystemFile("nested", 0, True, is_staging=True))
    else:
        replacement.children[0].children[0].status_sidecar_ready = True

    expected = 0 if overlap in ("collision", "active_alias") else 10
    assert credit.running_bytes(status.file_id, remote, replacement, active, status, local_refreshing=True) == expected


def test_only_canonical_literal_exclusions_contribute():
    credit = MirrorFinalCredit()
    pair = "pair"
    remote, local, active = _sources(pair)
    path = r"nested/back\slash [v1].bin"
    name = path.split("/", 1)[1]
    for root in (remote, local):
        root.children[0].children[0] = SystemFile(name, 50, mtime_ns=_MTIME)
    ineligible = _status(pair, patterns={"^nested/.*$", "^nested/peer.bin$", str(50)})
    assert credit.running_bytes(ineligible.file_id, remote, local, active, ineligible, local_refreshing=False) == 0
    eligible = _status(pair, (path,))
    assert credit.running_bytes(eligible.file_id, remote, local, active, eligible, local_refreshing=False) == 50


def test_temporary_overlap_does_not_replace_previously_verified_final_evidence():
    credit = MirrorFinalCredit()
    status = _status("pair")
    remote, local, active = _sources("pair")
    assert credit.running_bytes(status.file_id, remote, local, active, status, local_refreshing=False) == 50
    overlap = SystemFile("nested", 50, True, is_staging=True)
    overlap.add_child(SystemFile("kept (final).bin", 50, is_staging=True))
    active.add_child(overlap)
    assert credit.running_bytes(status.file_id, remote, local, active, status, local_refreshing=False) == 0
    active.children.remove(overlap)
    assert credit.running_bytes(status.file_id, remote, local, active, status, local_refreshing=True) == 50


def test_refresh_credit_supports_many_exact_exclusions_without_losing_any_leaves():
    pair, count = "pair", 4096
    remote, local = _root(pair, count + 1), _root(pair, count)
    names = [f"leaf-{index:04d}" for index in range(count)]
    for root in (remote, local):
        for name in names:
            root.add_child(SystemFile(name, 1, mtime_ns=_MTIME))
    remote.add_child(SystemFile("delta", 1, mtime_ns=_MTIME))
    status = _status(pair, names, raw=0, selected=1)
    credit = MirrorFinalCredit()
    assert credit.running_bytes(status.file_id, remote, local, None, status, local_refreshing=False) == count
    assert credit.running_bytes(status.file_id, remote, local.copy(), None, status, local_refreshing=True) == count


def test_credit_capacity_and_partial_owners_are_scoped_by_canonical_root():
    credit = MirrorFinalCredit()
    roots = {}
    for index in range(17):
        pair = f"pair-{index:02d}"
        status = _status(pair)
        paths = _sources(pair)
        roots[status.file_id] = (status, paths)
        credit.queue_inventory(status.file_id, paths[0], paths[1])
    first, selected, peer = list(roots)[:3]
    partial = credit.copy_for_roots({selected})

    def refreshing(owner, root):
        status, (remote, local, active) = roots[root]
        return owner.running_bytes(root, remote, local, active, status, local_refreshing=True)

    assert (refreshing(credit, first), refreshing(credit, selected), refreshing(credit, peer)) == (0, 50, 50)
    assert (refreshing(partial, selected), refreshing(partial, peer)) == (50, 0)
    partial.forget_path(selected, ("nested",))
    assert (refreshing(partial, selected), refreshing(credit, selected)) == (0, 50)


def _configure_builder():
    builder = ModelBuilder()
    roots = {pair: _sources(pair) for pair in ("selected", "peer")}
    builder.set_remote_files([root[0] for root in roots.values()])
    builder.set_local_files([root[1] for root in roots.values()])
    builder.set_active_files([root[2] for root in roots.values()])
    statuses = {pair: _status(pair, (_SELECTED, _OTHER)) for pair in roots}
    for status in statuses.values():
        assert builder.get_trusted_final_leaf_paths(status.file_id) == (_SELECTED, _OTHER)
    builder.set_lftp_statuses(list(statuses.values()))
    builder.set_unknown_local_path_pair_ids(set(roots))
    return builder, roots, statuses


def test_builder_partial_render_and_confirmed_delete_keep_unaffected_credit():
    builder, roots, statuses = _configure_builder()
    selected, peer = statuses["selected"], statuses["peer"]
    before = builder.build_model()
    assert before.get_file(selected.file_id).transferred_size == 70
    assert before.get_file(peer.file_id).transferred_size == 70
    assert builder.build_model() is before

    new_remote, new_local, _ = _sources("selected", final_mtime=_MTIME - _SECOND)
    partial = builder.build_progressive_roots([new_local], [new_remote], set(roots))
    assert partial.get_file(selected.file_id).transferred_size == 20
    assert builder.build_model() is before
    delta = builder.build_active_transfer_roots({selected.file_id}).model
    assert delta.get_file(selected.file_id).transferred_size == 70
    assert peer.file_id not in delta.get_file_ids()

    deleted = ModelFile.build_file_id(os.path.join("release", "nested", "kept (final).bin"), "selected")
    builder.confirm_local_deletions({deleted})
    after = builder.build_model()
    assert after is not before
    assert after.get_file(selected.file_id).transferred_size == 20
    assert after.get_file(peer.file_id).transferred_size == 70

    # A same-size scan arriving while authority is unknown cannot resurrect the deleted witness.
    builder.set_local_files([root[1] for root in roots.values()])
    restored = builder.build_model()
    selected_row = restored.get_file(selected.file_id)
    assert (selected_row.transferred_size, selected_row.display_transferred_size, selected_row.display_size_total) == (
        20, 160, 240,
    )
    assert restored.get_file(peer.file_id).transferred_size == 70
    assert tuple(selected.total_transfer_state[:2]) == (10, 40)
    assert tuple(peer.total_transfer_state[:2]) == (10, 40)


@pytest.mark.parametrize("invalidation", ("local", "remote", "root_paths"))
def test_builder_clears_proofs_after_root_loss_or_rebinding(invalidation):
    builder, roots, statuses = _configure_builder()
    selected, peer = statuses["selected"], statuses["peer"]
    assert builder.build_model().get_file(selected.file_id).transferred_size == 70

    if invalidation == "local":
        builder.set_local_files([roots["peer"][1]])
        builder.set_local_files([root[1] for root in roots.values()])
    elif invalidation == "remote":
        builder.set_remote_files([roots["peer"][0]])
        builder.set_remote_files([root[0] for root in roots.values()])
    else:
        builder.set_local_root_paths({"selected": "/fixture/new-final"})

    after = builder.build_model()
    assert after.get_file(selected.file_id).transferred_size == 10
    assert after.get_file(peer.file_id).transferred_size == (10 if invalidation == "root_paths" else 70)
