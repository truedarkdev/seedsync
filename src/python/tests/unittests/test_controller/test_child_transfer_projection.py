"""Child rendering through scoped status and the normal ModelBuilder."""

import os

import pytest

from controller.model_builder import ModelBuilder
from lftp import LftpJobStatus, LftpJobStatusParser
from model import ModelFile
from system import SystemFile


def leaf_status(size, total=100):
    return LftpJobStatus.TransferState(size, total, size * 100 // total, 5, 6)


def file_id(pair, *parts):
    return ModelFile.build_file_id(os.path.join(*parts), pair)


def rendered_child(model, pair, name):
    root = model.get_file(file_id(pair, "bundle"))
    nested, = root.get_children()
    child, = (item for item in nested.iter_children() if item.name == name)
    assert child.file_id == file_id(pair, "bundle", "nested", name)
    return child


class CountingMirror(LftpJobStatus):
    def __init__(self, pair, job_id, rows):
        super().__init__(job_id, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING, "bundle", "")
        self.path_pair_id = pair
        self.total_transfer_state = leaf_status(12, 300)
        self.rows = rows
        self.reads = 0
        self.root_reads = 0

    @LftpJobStatus.total_transfer_state.getter
    def total_transfer_state(self):
        self.root_reads += 1
        return super().total_transfer_state

    def get_active_file_transfer_states(self):
        self.reads += 1
        return list(self.rows)


def folder(pair, names, size=100):
    root = SystemFile("bundle", len(names) * size, True)
    root.path_pair_id = pair
    nested = SystemFile("nested", root.size, True)
    root.add_child(nested)
    for name in names:
        nested.add_child(SystemFile(name, size, False))
    return root


def test_root_active_rows_keep_first_match_and_are_read_once_per_build():
    names = [f"child-{i:02}" for i in range(24)]
    pair = "pair-selected"
    builder = ModelBuilder()
    builder.set_remote_files([folder(pair, names)])
    first_path = f"nested/{names[0]}"
    status = CountingMirror(pair, 7, [(first_path, leaf_status(11)), (first_path, leaf_status(77)),
                                      (f"nested/{names[1]}", leaf_status(22))])
    builder.set_lftp_statuses([status])
    status.root_reads = 0
    rendered = builder.build_model()
    for name, size in ((names[0], 11), (names[1], 22)):
        row = rendered_child(rendered, pair, name)
        assert row.state == ModelFile.State.DOWNLOADING and row.transferred_size == size
    assert status.reads == 1
    assert status.root_reads == 1

    replacement = CountingMirror(pair, 8, [(first_path, leaf_status(33))])
    builder.set_lftp_statuses([replacement])
    replacement.root_reads = 0
    refreshed = builder.build_model()
    assert rendered_child(refreshed, pair, names[0]).transferred_size == 33
    assert status.reads == replacement.reads == 1
    assert replacement.root_reads == 1


def test_canonical_child_status_stop_and_local_completion_keep_exact_peer_scope():
    selected, peer = "pair-selected", "pair-peer"
    builder = ModelBuilder()
    names = ["active.bin", "direct.bin", "finished.bin"]
    builder.set_remote_files([folder(selected, names), folder(peer, names)])
    builder.set_local_files([folder(selected, ["finished.bin"])])
    root = CountingMirror(selected, 7, [("nested/active.bin", leaf_status(18)),
                                        ("nested/direct.bin", leaf_status(24))])
    peer_root = CountingMirror(peer, 7, [("nested/active.bin", leaf_status(75)),
                                         ("nested/direct.bin", leaf_status(60))])
    direct = LftpJobStatus(8, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING,
                           os.path.join("bundle", "nested", "direct.bin"), "")
    direct.path_pair_id = selected
    direct.total_transfer_state = leaf_status(41)
    builder.set_lftp_statuses([root, peer_root, direct])

    first = builder.build_model()
    assert rendered_child(first, selected, "active.bin").transferred_size == 18
    assert rendered_child(first, selected, "direct.bin").transferred_size == 41
    assert rendered_child(first, selected, "finished.bin").state == ModelFile.State.DOWNLOADED
    assert rendered_child(first, selected, "finished.bin").complete_local_coverage
    assert rendered_child(first, peer, "active.bin").transferred_size == 75
    assert rendered_child(first, peer, "direct.bin").transferred_size == 60
    builder.set_stopped_files({file_id(selected, "bundle"), file_id(selected, "bundle", "nested", "direct.bin")})
    stopped = builder.build_model()
    assert rendered_child(stopped, selected, "active.bin").state == ModelFile.State.DEFAULT
    assert rendered_child(stopped, selected, "direct.bin").explicitly_stopped
    assert rendered_child(stopped, selected, "direct.bin").state == ModelFile.State.DEFAULT
    assert rendered_child(stopped, selected, "finished.bin").state == ModelFile.State.DOWNLOADED
    assert rendered_child(stopped, peer, "active.bin").transferred_size == 75
    assert rendered_child(stopped, peer, "direct.bin").transferred_size == 60


def test_repeated_raw_parser_path_keeps_the_accepted_parser_counter():
    status, = LftpJobStatusParser().parse(
        "[1] queue (sftp://user:@localhost)\n"
        "sftp://user:@localhost/remote\n"
        "Queue is running.\n"
        "[2] mirror -c /remote/bundle /local/ -- 40/100 (40%)\n"
        "\\transfer `nested/payload.bin'\n"
        "`payload.bin', got 10 of 100 (10%)\n"
        "\\transfer `nested/payload.bin'\n"
        "`payload.bin', got 40 of 100 (40%)\n"
    )
    pair = "pair-selected"
    status.path_pair_id = pair
    rows = status.get_active_file_transfer_states()
    assert len(rows) == 1 and rows[0][1].size_local == 40
    builder = ModelBuilder()
    builder.set_remote_files([folder(pair, ["payload.bin"])])
    builder.set_lftp_statuses([status])
    child = rendered_child(builder.build_model(), pair, "payload.bin")
    assert child.state == ModelFile.State.DOWNLOADING and child.transferred_size == 40


def test_nonempty_scanner_file_still_exposes_invalid_child_shape():
    remote = folder("pair-selected", ["payload.bin"])
    nested, = remote.iter_children()
    leaf, = nested.iter_children()
    leaf.children.append(SystemFile("unexpected.bin", 1))
    builder = ModelBuilder()
    builder.set_remote_files([remote])

    with pytest.raises(TypeError, match="Cannot add child to a non-directory"):
        builder.build_model()
