import os

from controller import ModelBuilder
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


def tree(pair, matched_size, *, scanned_local=False):
    root = SystemFile("release", matched_size if scanned_local else 200, is_dir=True, is_staging=scanned_local)
    root.path_pair_id = pair
    nested = SystemFile("nested", root.size, is_dir=True, is_staging=scanned_local)
    matched = SystemFile("matched.bin", matched_size, is_staging=scanned_local)
    matched.status_sidecar_ready = scanned_local
    nested.add_child(matched)
    if not scanned_local:
        nested.add_child(SystemFile("missing.bin", 100))
    root.add_child(nested)
    return root


def leaf_path(name):
    return os.path.join("release", "nested", name)


def active(pair, name, size):
    row = SystemFile(leaf_path(name), size, is_staging=True)
    row.status_sidecar_ready = True
    row.path_pair_id = pair
    return row


def status(pair, name, size):
    row = LftpJobStatus(7, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, leaf_path(name), "")
    row.path_pair_id = pair
    row.total_transfer_state = LftpJobStatus.TransferState(size, 100, size, 10, 4)
    return row


def test_nested_child_sources_keep_scanned_matches_and_exact_active_fallback_on_rebuild():
    selected, peer = "chosen", "peer"
    selected_id = ModelFile.build_file_id("release", selected)
    peer_id = ModelFile.build_file_id("release", peer)
    builder = ModelBuilder()
    builder.set_remote_files([tree(selected, 100), tree(peer, 100)])
    builder.set_local_files([tree(selected, 35, scanned_local=True), tree(peer, 61, scanned_local=True)])

    def scans(selected_missing):
        return [active(selected, "matched.bin", 70), active(selected, "missing.bin", selected_missing),
                active(peer, "missing.bin", 90)]

    selected_statuses = [status(selected, "matched.bin", 40), status(selected, "missing.bin", 31)]
    peer_statuses = [status(peer, "matched.bin", 65), status(peer, "missing.bin", 91)]
    builder.set_lftp_statuses(selected_statuses + peer_statuses)
    builder.set_current_child_ownership({row.file_id for row in selected_statuses + peer_statuses})
    builder.set_stopped_files({peer_statuses[0].file_id})
    builder.set_active_files(scans(25))

    def children(model, root_id):
        nested, = model.get_file(root_id).get_children()
        return {child.name: child for child in nested.get_children()}

    full = builder.build_model()
    assert full.get_file_ids() == {selected_id, peer_id}
    selected_rows = children(full, selected_id)
    assert selected_rows["matched.bin"].local_size == 35
    assert selected_rows["matched.bin"].transferred_size == 40
    assert selected_rows["missing.bin"].local_size == 25
    assert selected_rows["missing.bin"].transferred_size == 31
    assert selected_rows["missing.bin"].file_id == selected_statuses[1].file_id
    assert selected_rows["missing.bin"].is_stoppable
    assert not full.get_file(selected_id).complete_local_coverage
    peer_rows = children(full, peer_id)
    assert peer_rows["matched.bin"].local_size == 61
    assert peer_rows["matched.bin"].explicitly_stopped and not peer_rows["matched.bin"].is_stoppable
    assert peer_rows["missing.bin"].local_size == 90
    assert peer_rows["missing.bin"].file_id == peer_statuses[1].file_id

    partial = builder.build_active_transfer_roots({selected_id}).model
    assert partial.get_file_ids() == {selected_id}
    assert children(partial, selected_id)["missing.bin"].transferred_size == 31
    assert builder.build_model() is full

    builder.set_active_files(scans(26))
    rebuilt = builder.build_model()
    assert rebuilt is not full
    assert children(rebuilt, selected_id)["missing.bin"].local_size == 26
    assert children(rebuilt, peer_id)["missing.bin"].local_size == 90
