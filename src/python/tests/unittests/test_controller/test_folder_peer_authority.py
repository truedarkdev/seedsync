"""A pending mirror needs a current scan and disjoint ownership before placement."""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
import os
import shutil
import sys
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller.child_resume import child_census_inventory
from controller.completion_gate import CompletionGate, CompletionPoll
from controller.completion_trace import CompletionTrace
from controller.lftp_status_intake import LftpStatusObservation, StatusReceipt
from controller.pending_completion_proof import CompletionBlocker
from controller.queue_dispatch_registry import PendingQueueDispatch
from controller.retirement_history import RetirementHistory
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from lftp import Lftp
from model import ModelFile
from model.transfer import TransferExit, TransferKind, TransferPoll, TransferStatus
from system import SystemFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads, _drive
from transfer import RcloneTransferBackend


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
    "none", "same", "child", "case_alias", "expired", "superseded", "repolled", "wrong_epoch",
    "changed_path", "unscoped", "wrong_job", "stale_dispatch", "cancelled", "extra_job",
    "missing_exit", "failed_exit", "new_retirement", "discarded",
])
def test_measured_folder_requires_its_exit_and_the_current_launch_reservations(tmp_path, change):
    entered, release = Event(), Event()

    def held(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        raise OSError("fixture stopped")

    with _downloads(tmp_path) as owner, patch("transfer.rclone_backend.shutil.which", return_value="rclone"):
        backend = RcloneTransferBackend("example.test", 22, "user", password=None, use_ssh_key=True)
        backend.start_launch_workers(lambda: None)
        pair = "one"
        remote, stage = owner._placement_paths.census_roots()[pair]
        backend.set_path_pairs([SimpleNamespace(id=pair, name=pair, remote_path=remote, local_path=stage)])
        key = ModelFile.build_file_id("peer", pair)
        file = owner._Controller__model.get_file(key)
        name = {"same": "peer", "child": "peer/child", "case_alias": "PEER/child"}.get(change, "other")
        other = ModelFile.build_file_id(name, pair)
        pending, queues = owner._pending_completions, owner._Controller__pending_queues
        targets = {("peer", pair, pair): key}
        outcome = "failed" if change == "failed_exit" else "succeeded"
        success = TransferExit("peer", pair, pair, (2, TransferKind.MEASURED_FOLDER.value), outcome)
        pending.register_retirements(targets, exits=() if change == "missing_exit" else (success,))
        with patch.object(owner, "_Controller__lftp", backend), patch("transfer.rclone_backend.subprocess.Popen", held):
            try:
                job = backend.queue(name, False, remote, stage)
                assert entered.wait(1)
                dispatch = PendingQueueDispatch(0, name, pair, False, queues.next_sequence(other),
                                                submission_started=True, job=job)
                queues.admit(other, dispatch)
                rows, healthy = owner._get_lftp_status_snapshot()
                state, epoch = owner._lftp_status, owner._Controller__progress_publication_epoch
                assert healthy and len(rows) == 1 and rows[0].file_id == other
                state.consume(LftpStatusObservation("healthy", rows, True, datetime.now()), epoch, current_epoch=epoch)
                custody = owner._completion_custody()
                assert custody.current_launches(rows) and custody.census_current()
                if change == "expired":
                    state.expires_at = datetime.now() - timedelta(seconds=1)
                elif change == "superseded":
                    state.latest = state.adopted = replace(state.latest, poll="replacement")
                elif change == "repolled":
                    backend.poll_transfers()
                elif change == "wrong_epoch":
                    owner._Controller__progress_publication_epoch += 1
                elif change == "changed_path":
                    rows[0].local_path = os.path.join(stage, "peer")
                elif change == "unscoped":
                    rows[0].path_pair_id = None
                elif change == "wrong_job":
                    dispatch.job = job._replace(id=job.id + 1)
                elif change == "stale_dispatch":
                    queues.next_sequence(other)
                elif change == "cancelled":
                    assert backend.kill(name, pair)
                elif change == "extra_job":
                    backend.queue("extra", False, remote, stage)
                elif change == "new_retirement":
                    pending.register_retirements(targets)
                elif change == "discarded":
                    pending.discard(key)
                    pending.add(("peer", pair, pair))
                with patch("os.lstat", side_effect=AssertionError("storage on progress wake")):
                    assert custody.root_ownership_clear(file) is (change == "none")
            finally:
                release.set()
                backend.exit()


@pytest.mark.parametrize("change", [
    "none", "final", "changed_remote", "changed_stage", "wrong_mtime", "missing", "hardlink",
    "sidecar", "shared_final", "bind", "wrong_destination", "symlink", "expired_during_check", "parent_swap",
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
        if change == "parent_swap":
            (source / "sub" / "sibling").write_bytes(b"other")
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
        check = custody.folder_storage_check(file, remote, local, final=change == "final")
        if change == "parent_swap":
            # The descriptor still points at valid siblings after the parent is replaced.
            second = [entry.parts[-1] for entry in check.leaves if entry.parts[-2] == "sub"][1]
            moved = stage / "old"
            filesystem = SimpleNamespace(**vars(os))

            def swap(name, **kwargs):
                if name == second and not moved.exists():
                    leaf.parent.rename(moved)
                    leaf.parent.mkdir()
                return os.stat(name, **kwargs)

            filesystem.stat = swap
            with patch("controller.queue_staging.os", filesystem):
                assert not check.read() and moved.is_dir()
            return
        allowed = check is not None and check.read() and custody.root_ownership_clear(file)
        assert allowed is (change in ("none", "final"))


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


@pytest.mark.parametrize("change", [
    "none", "local", "remote", "scan", "lifecycle", "config", "poll", "owner", "alias", "leaf", "discard", "fault",
    "new_local", "new_unbound", "new_session", "new_changed", "new_remote_changed", "expired",
])
def test_folder_storage_result_rejoins_only_an_unchanged_candidate(tmp_path, change):
    entered, release, wake = Event(), Event(), Event()
    history = RetirementHistory(wake.set)
    with _downloads(tmp_path) as owner:
        key = ModelFile.build_file_id("peer", "one")
        file = owner._Controller__model.get_file(key)
        base = tmp_path / "one"
        shutil.copytree(base / "remote" / "peer", base / "stage" / "peer")
        local, = MultiPathLocalScanner([LocalScanner(
            str(base / "final"), False, staging_path=str(base / "stage"), path_pair_id="one",
        )]).scan()
        remote = owner._Controller__model_builder.get_remote_source_root(key)
        custody = _adopt_peer(owner, tmp_path)
        rows = SimpleNamespace(epoch=owner._Controller__progress_publication_epoch)
        candidate = SimpleNamespace(
            folders=SimpleNamespace(controller=owner), transfer=SimpleNamespace(rows=rows),
            model_builder=owner._Controller__model_builder,
        )
        probes = []

        def held_mounts():
            probes.append(True)
            entered.set()
            assert release.wait(5)
            if change == "fault":
                raise OSError("mount evidence unavailable")
            return custody.mounts()

        check = replace(custody.folder_storage_check(file, remote, local, final=False), mounts=held_mounts)

        def ready():
            return history.folder_ready(candidate, file, check, remote, local)

        try:
            assert not ready()
            assert entered.wait(1)
            assert not ready() and not history.take_ready()
            if change == "local":
                local = deepcopy(local)
            elif change == "remote":
                remote = deepcopy(remote)
            elif change in ("new_local", "new_unbound", "new_session", "new_changed"):
                session, generation = owner.scan_authority.tokens["local"]["one"]
                token = ("other" if change == "new_session" else session, generation + 1)
                local = deepcopy(local)
                if change == "new_changed":
                    local.has_staging_collision = True
                if change != "new_unbound":
                    candidate.model_builder.adopt_local_root_scan_sources({key: (local, *token)})
                    assert candidate.model_builder.has_current_local_root_scan_proof(key, *token, expected_source=local)
                owner.scan_authority.tokens["local"]["one"] = token
            elif change == "new_remote_changed":
                session, generation = owner.scan_authority.tokens["remote"]["one"]
                remote = deepcopy(remote)
                remote.add_child(SystemFile("new.bin", 1))
                candidate.model_builder.set_remote_files([remote])
                owner.scan_authority.tokens["remote"]["one"] = session, generation + 1
            elif change == "scan":
                owner.scan_authority.tokens["local"]["one"] = ("replacement", 1)
            elif change == "lifecycle":
                owner.transfer_lifecycle.advance(key)
            elif change == "config":
                owner._path_pair_refresh.generation += 1
            elif change == "poll":
                rows.epoch += 1
            elif change == "owner":
                check = replace(check, peers=(check.peers[0]._replace(job=99),))
            elif change == "alias":
                check = replace(check, other_roots=(check.stage,))
            elif change == "leaf":
                check = replace(check, leaves=(check.leaves[0]._replace(size=1),))
            release.set()
            assert wake.wait(2)
            assert history.take_ready() and len(probes) == 1
            if change == "discard":
                history.discard(key)
            if change == "expired":
                class Later(datetime):
                    @classmethod
                    def now(cls):
                        return super().now() + timedelta(minutes=1)

                with patch("controller.retirement_history.datetime", Later):
                    owner._lftp_status.expires_at = Later.now() + timedelta(seconds=30)
                    wake.clear()
                    assert not ready()
                    assert wake.wait(2) and len(probes) == 2
                    assert ready()
            else:
                assert ready() is (change in ("none", "new_local"))
        finally:
            release.set()
            history.close()


@pytest.mark.parametrize("pair,renew", [("one", False), ("two", False), ("one", True)])
def test_empty_native_poll_can_finish_a_folder_beside_an_unobserved_queue(tmp_path, pair, renew, monkeypatch):
    with _downloads(tmp_path) as owner:
        target = ModelFile.build_file_id("peer", "one")
        name = "other" if pair == "one" else "peer"
        sibling = ModelFile.build_file_id(name, pair)
        if pair == "one":
            shutil.copytree(tmp_path / pair / "remote" / "peer", tmp_path / pair / "remote" / name)
            owner._Controller__remote_scan_process.run_loop()
            owner.runtime_turn.run()
        assert owner._Controller__model.get_file(sibling).is_dir
        registry = owner._Controller__pending_queues
        dispatch = PendingQueueDispatch(0., name, pair, True, registry.next_sequence(sibling))
        assert registry.reserve(sibling, dispatch) and registry.begin_submission(sibling, dispatch)
        owner._Controller__lftp = Mock(spec=Lftp, last_status_poll_healthy=True)
        state = owner._lftp_status

        def healthy_empty():
            rows = []
            state.accept_native(TransferPoll(rows, True, complete=True), owner._Controller__progress_publication_epoch,
                                "empty-poll")
            return rows, True

        owner._get_lftp_status_snapshot = healthy_empty
        root = tmp_path / "one"
        renewed = []
        if renew:
            ready = RetirementHistory.folder_ready

            def fresh_scan(history, *args, **kwargs):
                result = ready(history, *args, **kwargs)
                if result and not renewed:
                    scanner = owner._Controller__local_scan_process
                    scanner.force_scan("one")
                    scanner.run_loop()
                    renewed.append(scanner.root_scan_authority_snapshot("one"))
                return result

            monkeypatch.setattr(RetirementHistory, "folder_ready", fresh_scan)
        shutil.copytree(root / "remote" / "peer", root / "stage" / "peer")
        owner._pending_completions.add(("peer", "one", "one"))
        owner._Controller__local_scan_process.run_loop()
        state.refresh_at()
        owner.runtime_turn.run()
        assert not state.idle_authoritative and state.rows == [] and state.adopted is state.latest
        assert state.latest is not None and owner._has_current_complete_lftp_membership(state.rows)
        assert registry.owns(sibling, dispatch)
        if renew:
            _drive(owner, lambda: bool(renewed))
            assert renewed[0][2] > owner._Controller__model_builder.local_root_scan_proof_generation(target)
            assert target in owner._pending_completions and not (root / "final" / "peer").exists()
        _drive(owner, lambda: target not in owner._pending_completions and (root / "final" / "peer" / "payload.bin").exists())
        assert registry.owns(sibling, dispatch) and not state.idle_authoritative
        assert owner._Controller__model.get_file(sibling).state == ModelFile.State.QUEUED
        assert (root / "final" / "peer" / "payload.bin").read_bytes() == b"x" * 100


@pytest.mark.parametrize("change", [
    "none", "expired", "no_lease", "other_epoch", "incomplete", "retry", "wrong_list", "no_dispatch",
    "unsubmitted", "stale_sequence", "unscoped", "wrong_pair", "overlap", "nested", "unsafe", "alias",
])
def test_empty_native_poll_requires_a_current_disjoint_dispatch(tmp_path, change):
    with _downloads(tmp_path) as owner:
        target = ModelFile.build_file_id("peer", "one")
        file = owner._Controller__model.get_file(target)
        custody = _adopt_peer(owner, tmp_path)
        state = custody.status
        rows = []
        epoch = owner._Controller__progress_publication_epoch
        state.rows = rows
        state.adopted = state.latest = StatusReceipt(
            rows, epoch, "poll", ((), True, change != "incomplete", epoch, "poll"),
        )
        if change == "expired":
            state.expires_at = datetime.now() - timedelta(seconds=1)
        state.healthy_lease = None if change == "no_lease" else (state.expires_at, epoch)
        state.retry_active = change == "retry"
        if change == "other_epoch":
            owner._Controller__progress_publication_epoch += 1
        if change == "wrong_list":
            state.rows = []

        registry = owner._Controller__pending_queues
        pair = None if change == "unscoped" else "one"
        name = {"overlap": "peer", "nested": "peer/child", "unsafe": "../peer"}.get(change, "other")
        key = ModelFile.build_file_id(name, pair)
        dispatch = PendingQueueDispatch(0., name, pair, True, registry.next_sequence(key))
        if change != "no_dispatch":
            assert registry.reserve(key, dispatch)
            if change != "unsubmitted":
                assert registry.begin_submission(key, dispatch)
        if change == "stale_sequence":
            registry.next_sequence(key)
        if change == "wrong_pair":
            dispatch.path_pair_id = "two"
        if change == "alias":
            base = tmp_path / "one"
            shutil.copytree(base / "remote" / "peer", base / "stage" / "peer")
            local, = MultiPathLocalScanner([LocalScanner(
                str(base / "final"), False, staging_path=str(base / "stage"), path_pair_id="one",
            )]).scan()
            remote = owner._Controller__model_builder.get_remote_source_root(target)
            (base / "stage" / "other").symlink_to(base / "stage" / "peer", target_is_directory=True)
            check = custody.folder_storage_check(file, remote, local, final=False)
            assert check is not None and not check.read()
        assert custody.root_ownership_clear(file) is (change in ("none", "alias"))
        assert not state.idle_authoritative
