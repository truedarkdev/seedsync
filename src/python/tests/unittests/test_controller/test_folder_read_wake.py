"""A storage wake never grants authority or renews the originating poll."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from threading import Event
from unittest.mock import Mock, patch
import sys

import pytest

from controller.completion_gate import CompletionGate, CompletionPoll
from controller.completion_trace import CompletionTrace
from controller.folder_storage import FolderStorageCheck
from controller.lftp_status_intake import LftpStatusObservation
from controller.retirement_history import RetirementHistory
from system import SystemFile
from tests.unittests.test_controller.test_independent_download_updates import _downloads
from tests.unittests.test_controller.test_rated_peer_storage import _poll, _split


pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires Linux mount identity")


def test_failed_preparations_spend_the_reader_budget_and_rotate_across_peers():
    history = RetirementHistory(Mock())
    owner, builder = Mock(), Mock()
    files = [SimpleNamespace(file_id=str(i)) for i in range(7)]
    builder.get_local_source_root.return_value = None
    try:
        for i in range(4):
            history.prepare_splits(owner, builder, 2, files)
            assert builder.get_local_source_root.call_count == (i + 1) * 2
        assert [c.args[0] for c in builder.get_local_source_root.call_args_list] == list("01234560")
        owner._completion_custody.assert_not_called()
    finally:
        history.close()


@pytest.mark.parametrize("side", ["local", "remote"])
@pytest.mark.parametrize("count,nested,expected", [(64, False, 1), (65, False, 0), (1, True, 0)])
def test_preparation_does_not_duplicate_unbounded_tree_checks(side, count, nested, expected):
    history = RetirementHistory(Mock())
    owner, builder = Mock(), Mock()
    owner._completion_custody.return_value.folder_storage_check.return_value = None
    for source in ("local", "remote"):
        root = SystemFile("folder", 100, is_dir=True, has_staging_origin=True)
        for i in range(count if source == side else 1):
            root.add_child(SystemFile(str(i), 1, is_dir=nested and source == side))
        getattr(builder, "get_" + source + "_source_root").return_value = root
    try:
        history.prepare_split(owner, builder, 2, SimpleNamespace(file_id="key"))
        assert owner._completion_custody.call_count == expected
    finally:
        history.close()


@pytest.mark.parametrize("pair", ["one", "two"])
@pytest.mark.parametrize("change", ["none", "expired", "lifecycle", "destination", "failed", "source"])
def test_split_read_waits_for_current_ownership_without_rearming_the_controller(tmp_path, pair, change):
    with _downloads(tmp_path) as owner:
        file, remote, local = _split(owner, tmp_path)
        builder = owner._Controller__model_builder
        builder.set_local_files([local])
        builder.set_remote_files([remote])
        custody, first = _poll(owner, tmp_path, pair, "24.06")
        assert first.complete and custody.root_ownership_clear(file)
        epoch = owner._Controller__progress_publication_epoch
        candidate = SimpleNamespace(folders=SimpleNamespace(controller=owner),
                                    transfer=SimpleNamespace(rows=SimpleNamespace(epoch=epoch)), model_builder=builder)
        state = owner._lftp_status
        ready, entered, release = Event(), Event(), Event()
        wake = Mock(side_effect=ready.set)
        history = RetirementHistory(wake)
        checks = []
        read = FolderStorageCheck.read

        def held(check):
            checks.append(check)
            entered.set()
            assert release.wait(5)
            return change != "failed" and read(check)

        try:
            with patch.object(owner, "_completion_custody", return_value=custody), patch.object(FolderStorageCheck, "read", held):
                history.prepare_split(owner, builder, epoch, file)
                assert entered.wait(2)
                history.prepare_split(owner, builder, epoch, file)
                assert history.folder_waiting(file.file_id) and len(checks) == 1
                assert not history.folder_ready(candidate, file, checks[0], remote, local)
                # The read may finish while another native poll is stalled.
                pending = state.consume(LftpStatusObservation("inflight"), epoch, current_epoch=epoch)
                assert state.refreshing_current(pending, epoch, epoch, datetime.now())
                release.set()
                assert ready.wait(2)
                for _ in range(100):
                    assert not history.take_ready(refreshing=True)
                assert wake.call_count == len(checks) == 1
                assert not (tmp_path / "one" / "final" / "peer" / "payload.bin").exists()
                ready.clear()
                history.reads.resolve("unrelated", SimpleNamespace(read=lambda: True))
                assert ready.wait(2) and history.take_ready(refreshing=True)
                assert not history.take_ready(refreshing=True)
                assert history.take_ready() and not history.take_ready()
                assert len(checks) == 1
                if change == "lifecycle":
                    owner.transfer_lifecycle.advance(file.file_id)
                if change == "source":
                    local = local.copy()
                destination = tmp_path / pair / "stage" / "wrong" if change == "destination" else None
                refreshed, second = _poll(owner, tmp_path, pair, "18.02", directory=destination)
                assert second.complete and refreshed.root_ownership_clear(file)
                check = refreshed.folder_storage_check(file, remote, local, final=False)
                assert check is not None
                if change == "expired":
                    class Later(datetime):
                        @classmethod
                        def now(cls):
                            return super().now() + timedelta(minutes=1)
                    with patch("controller.retirement_history.datetime", Later):
                        state.expires_at = Later.now() + timedelta(seconds=3)
                        assert not history.folder_ready(candidate, file, check, remote, local)
                else:
                    assert history.folder_ready(candidate, file, check, remote, local) is (change == "none")
        finally:
            release.set()
            history.close()


@pytest.mark.parametrize("change", ["none", "no_selection", "stop", "owner", "unhealthy", "covered", "idle", "conflict"])
def test_only_a_disjoint_uncovered_folder_wake_can_start_a_read(tmp_path, change):
    with _downloads(tmp_path) as owner:
        file, _, _ = _split(owner, tmp_path)
        owner._pending_completions.add((file.name, "one", None))
        prepare = Mock()
        active = {file.file_id} if change == "owner" else set()
        gate = CompletionGate(
            CompletionPoll(change != "unhealthy", active, set()), {"one"}, {"one"},
            owner._Controller__model_builder, lambda: (None, None), Mock(), Mock(),
            lambda _: change != "conflict", lambda: change == "idle", CompletionTrace(lambda: None), None,
        )
        with patch.object(CompletionGate, "_local_root", return_value=True):
            result = gate.needs_rebuild(
                owner._pending_completions, owner._Controller__model,
                None if change == "no_selection" else {"one"} if change == "covered" else set(),
                lambda *_: change == "stop", None, prepare_folders=prepare,
            )
        assert result is (change in ("none", "no_selection", "idle"))
        assert prepare.call_count == int(change in ("none", "no_selection"))
