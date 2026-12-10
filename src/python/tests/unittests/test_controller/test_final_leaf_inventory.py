"""Final path and byte admission through ModelBuilder's production callers."""

import os
from unittest.mock import Mock

import pytest

from controller.effective_local_source import matches_exact_remote_leaf
from controller.model_builder import ModelBuilder
from controller.scan import LocalScanner
from model import ModelFile
from system import SystemFile


STAMP_NS = 1_700_000_000_000_000_000


def scanned_leaf(name, size, offset=0):
    return SystemFile(name, size, False, mtime_ns=STAMP_NS + offset)


def scanned_root(*children):
    root = SystemFile("bundle", sum(child.size for child in children), True)
    root.path_pair_id = "pair-a"
    for child in children:
        root.add_child(child)
    return root


@pytest.mark.parametrize("duplicate_side", ("local", "remote", "both"))
@pytest.mark.parametrize("other_size", (7, 12))
def test_ambiguous_leaf_grants_neither_queue_exclusion_nor_byte_credit(duplicate_side, other_size):
    def tree(side):
        siblings = [scanned_leaf("ambiguous", 7), scanned_leaf("safe", 5)]
        if duplicate_side in (side, "both"):
            siblings.append(scanned_leaf("ambiguous", other_size))
        return scanned_root(*siblings)

    remote, local = tree("remote"), tree("local")
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    file_id = ModelFile.build_file_id("bundle", "pair-a")
    assert builder.get_trusted_final_leaf_paths(file_id) == ("safe",)
    assert ModelBuilder._ModelBuilder__trusted_final_leaf_bytes(remote, local) == 5

    emitter = Mock()
    emitter.is_effectively_enabled.return_value = True
    builder.set_stop_resume_trace_breadcrumb(emitter)
    assert builder.get_trusted_final_leaf_paths(file_id) == ("safe",)
    details = emitter.record.call_args.args[2]
    assert details["decisions"] == {"excluded": True, "rejected": True}
    assert details["rejection_reasons"]["not_ready_present"]
    emitter.record.side_effect = OSError("diagnostic sink unavailable")
    assert builder.get_trusted_final_leaf_paths(file_id) == ("safe",)


def test_portable_final_inventory_does_not_upgrade_exact_completion_identity():
    remote_leaf, local_leaf = scanned_leaf("safe", 5, 400), scanned_leaf("safe", 5)
    remote, local = scanned_root(remote_leaf), scanned_root(local_leaf)
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    file_id = ModelFile.build_file_id("bundle", "pair-a")
    assert builder.get_trusted_final_leaf_paths(file_id) == ("safe",)
    assert ModelBuilder._ModelBuilder__trusted_final_leaf_bytes(remote, local) == 5
    assert not matches_exact_remote_leaf(remote_leaf, local_leaf)


@pytest.mark.skipif(os.name != "posix", reason="requires distinct undecodable POSIX filename bytes")
def test_real_local_scan_normalizes_distinct_names_without_proving_either_leaf(tmp_path):
    final = tmp_path / "bundle"
    final.mkdir()
    for name in (b"duplicate-\x80", b"duplicate-\x81", b"safe"):
        path = os.path.join(os.fsencode(final), name)
        with open(path, "wb") as handle:
            handle.write(b"proof")
        os.utime(path, ns=(STAMP_NS, STAMP_NS))
    local, = LocalScanner(str(tmp_path), use_temp_file=False).scan()
    local.path_pair_id = "pair-a"
    assert sorted(child.name for child in local.iter_children()) == ["duplicate-\ufffd", "duplicate-\ufffd", "safe"]
    remote = scanned_root(scanned_leaf("duplicate-\ufffd", 5), scanned_leaf("safe", 5))
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    builder.set_local_files([local])
    file_id = ModelFile.build_file_id("bundle", "pair-a")

    assert builder.get_trusted_final_leaf_paths(file_id) == ("safe",)
    assert ModelBuilder._ModelBuilder__trusted_final_leaf_bytes(remote, local) == 5
