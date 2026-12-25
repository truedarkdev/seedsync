"""A pending mirror needs a current scan and disjoint ownership before placement."""

from dataclasses import replace
from datetime import datetime, timedelta
import os
import shutil
import sys
from unittest.mock import Mock, patch

import pytest

from controller.child_resume import child_census_inventory
from controller.completion_gate import CompletionGate, CompletionPoll
from controller.completion_trace import CompletionTrace
from controller.lftp_status_intake import StatusReceipt
from controller.pending_completion_proof import CompletionBlocker
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from lftp import Lftp
from model import ModelFile
from model.transfer import TransferKind, TransferStatus
from tests.unittests.test_controller.test_independent_download_updates import _downloads


pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires Linux mount identity")


def _adopt_peer(owner, root, pair="two", name="peer", *, destination=None):
    row = TransferStatus(
        job_id=3, job_type=TransferKind.FOLDER_WORK, state=TransferStatus.State.RUNNING,
        name=name, remote_path=str(root / pair / "remote" / name),
        local_path=destination or str(root / pair / "stage") + "/",
    )
    row.path_pair_id = pair
    status = owner._lftp_status
    epoch = owner._Controller__progress_publication_epoch
    raw = (row.file_id, pair, row.remote_path, row.local_path, row.type, row.state, row.job_correlation)
    status.rows = [row]
    status.idle_authoritative = False
    status.expires_at = datetime.now() + timedelta(seconds=30)
    status.adopted = status.latest = StatusReceipt(
        statuses=status.rows, epoch=epoch, poll="poll", census=((raw,), True, True, epoch, "poll"),
    )
    inventory = child_census_inventory(status.rows, owner._placement_paths.census_roots())
    assert inventory == {(pair, name): [row]} and inventory[pair, name][0] is row
    return replace(owner._completion_custody(), backend=Mock(spec=Lftp, last_status_poll_healthy=True))


@pytest.mark.parametrize("change", [
    "none", "incomplete", "retry", "expired", "superseded", "wrong_epoch", "wrong_poll", "wrong_list",
    "changed_path", "unscoped", "exact", "descendant", "nested_dispatch", "nested_alias", "case_alias", "refresh",
    "own_retry", "child_retry", "reserved_retry",
])
def test_folder_peer_requires_current_membership_and_disjoint_owners(tmp_path, change):
    with _downloads(tmp_path) as owner:
        key = ModelFile.build_file_id("peer", "one")
        file = owner._Controller__model.get_file(key)
        owner._pending_completions.add((file.name, "one", None))
        if change == "nested_alias":
            owner._Controller__path_pair_staging_paths["one"] = str(tmp_path / "one" / "final" / "incomplete")
        pair, name = {
            "exact": ("one", "peer"),
            "descendant": ("one", "peer/sub/leaf"),
            "case_alias": ("one", "PEER/child"),
        }.get(change, ("two", "peer"))
        custody = _adopt_peer(owner, tmp_path, pair, name)
        state = custody.status
        receipt = state.latest
        if change == "incomplete":
            state.latest = state.adopted = replace(receipt, complete=False)
        elif change == "retry":
            state.retry_active = True
        elif change == "expired":
            state.expires_at = datetime.now() - timedelta(seconds=1)
        elif change == "superseded":
            state.latest = replace(receipt)
        elif change == "wrong_epoch":
            owner._Controller__progress_publication_epoch += 1
        elif change == "wrong_poll":
            state.latest = state.adopted = replace(receipt, poll="other")
        elif change == "wrong_list":
            state.rows = list(state.rows)
        elif change == "changed_path":
            state.rows[0].local_path = str(tmp_path / "one" / "stage")
        elif change == "unscoped":
            state.rows[0].path_pair_id = None
        elif change in ("nested_dispatch", "nested_alias"):
            path = "incomplete/peer/child" if change == "nested_alias" else "peer/child"
            owner._pair_work.dispatching.add(ModelFile.build_file_id(path, "one"))
        elif change == "refresh":
            owner._path_pair_refresh.requested = True
        elif change in ("own_retry", "child_retry", "reserved_retry"):
            owner._root_retries.deferred.add(
                ModelFile.build_file_id("peer/child", "one") if change == "child_retry" else key)
            if change == "reserved_retry":
                assert owner._reserve_move_attempt(key) is not None
        with patch("os.lstat", side_effect=AssertionError("storage on progress wake")):
            assert custody.root_ownership_clear(file) is (change in ("none", "own_retry"))


@pytest.mark.parametrize("change", [
    "none", "final", "changed_remote", "changed_stage", "wrong_mtime", "missing", "hardlink",
    "sidecar", "shared_final", "bind", "wrong_destination", "symlink", "expired_during_check",
])
def test_folder_peer_rechecks_selected_tree_and_storage_aliases(tmp_path, change):
    with _downloads(tmp_path) as owner:
        file = owner._Controller__model.get_file(ModelFile.build_file_id("peer", "one"))
        base = tmp_path / "one"
        stage, final = base / "stage", base / "final"
        peer = tmp_path / "two" / "stage" / "peer"
        peer.mkdir()
        source = base / "remote" / "peer"
        (source / "sub").mkdir()
        (source / "sub" / "leaf").write_bytes(b"nested")
        target = (final if change == "final" else stage) / "peer"
        shutil.copytree(source, target)
        leaf = target / "sub" / "leaf"
        if change == "hardlink":
            os.link(leaf, peer / "other")
        if change == "symlink":
            peer.rmdir()
            peer.symlink_to(target, target_is_directory=True)
        if change == "shared_final":
            owner._Controller__path_pairs_by_id["two"].local_path = str(final)
        local, = MultiPathLocalScanner([
            LocalScanner(str(final), False, staging_path=str(stage), path_pair_id="one"),
        ]).scan()
        if change == "changed_remote":
            (source / "sub" / "leaf").write_bytes(b"changed")
        elif change == "changed_stage":
            leaf.write_bytes(b"changed")
        elif change == "wrong_mtime":
            os.utime(leaf, (1, 1))
        elif change == "missing":
            leaf.unlink()
        elif change == "sidecar":
            leaf.with_name("leaf.lftp-pget-status").touch()
        remote, = MultiPathLocalScanner([LocalScanner(str(base / "remote"), False, path_pair_id="one")]).scan()
        assert remote.path_pair_id == local.path_pair_id == file.path_pair_id == "one"
        destination = str(peer.parent / "other") if change == "wrong_destination" else None
        custody = _adopt_peer(owner, tmp_path, destination=destination)
        if change == "bind":
            dev = base.stat().st_dev
            device = f"{os.major(dev)}:{os.minor(dev)}"
            mounts = [(device, "/selected", str(base)), (device, "/selected", str(tmp_path / "two"))]
            custody = replace(custody, mounts=lambda: mounts)
        if change == "expired_during_check":
            read = custody.mounts

            def expire():
                custody.status.expires_at = datetime.now() - timedelta(seconds=1)
                return read()

            custody = replace(custody, mounts=expire)
        assert custody.root_ownership_clear(file)
        assert custody.folder_storage_clear(file, remote, local, final=change == "final") is (change in ("none", "final"))


@pytest.mark.parametrize("change", ["none", "source", "session", "unknown_remote", "unhealthy", "journal"])
def test_even_a_reconciled_folder_needs_the_current_scanner_source(tmp_path, change):
    with _downloads(tmp_path) as owner:
        base = tmp_path / "one"
        shutil.copytree(base / "remote" / "peer", base / "stage" / "peer")
        process = owner._Controller__local_scan_process
        process.run_loop()
        owner._Controller__updater.update()
        builder = owner._Controller__model_builder
        key = ModelFile.build_file_id("peer", "one")
        file = owner._Controller__model.get_file(key)
        if change == "source":
            builder.set_local_files([])
        if change == "session":
            process._ScannerProcess__session_token = "new-run"
        ownership = Mock(return_value=True)
        gate = CompletionGate(
            CompletionPoll(change != "unhealthy", set(), set()), {"one"},
            set() if change == "unknown_remote" else {"one"}, builder,
            lambda: (process, owner._Controller__progressive_local_scan_state),
            Mock(), Mock(side_effect=AssertionError("regular proof for a folder")), ownership, lambda: False,
            CompletionTrace(lambda: None), None,
        )
        authority, regular = gate.read(file, key, journal_recovery=change == "journal")
        assert regular is None
        assert authority.folder_peer is (change == "none")
        assert authority.blocker is {
            "none": None, "unknown_remote": CompletionBlocker.REMOTE, "unhealthy": CompletionBlocker.POLL,
        }.get(change, CompletionBlocker.IDLE)
        assert ownership.called is (change == "none")
