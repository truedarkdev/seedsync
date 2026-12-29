"""An owned link can retire Stage while the journal worker is still running."""

import errno
import os
import shutil
import sys
import time
from threading import Event
from unittest.mock import patch

import pytest

from controller import Controller, candidate_diff, placement_publication, retirement_journal
from controller.command_cleanup import DeleteCommand
from migration.runtime_exclusion import RuntimeExclusion
from tests.unittests.test_controller.test_default_mirror_handoff import _default_mirror_controller
from tests.unittests.test_controller.test_deferred_regular_handoff import _observe, _record, _running
from tests.unittests.test_controller.test_independent_download_updates import _submit


@pytest.mark.skipif(sys.platform != "linux", reason="requires native regular link placement")
@pytest.mark.parametrize("event", [
    "early", "indexed", "finished", "before_link", "deleted", "replaced", "journal_error",
    "changed_remote", "new_job", "stopped",
])
def test_active_absence_during_owned_link_keeps_moving(tmp_path, event):
    with RuntimeExclusion(tmp_path, "normal-runtime") as lease, _default_mirror_controller(tmp_path) as fixture:
        owner, remote, stage, final, active, local, sources, poll, _ = fixture
        owner._retain_runtime = lease.retain_posix
        job, peer, successor = _running(1, 99), _running(2, 20), _running(3, 5)
        key = job.file_id
        for item in job, peer, successor:
            path = remote / item.name
            path.write_bytes(b"x" * 100)
            os.utime(path, (1700000000,) * 2)
            item.remote_path, item.local_path = str(path), str(stage / item.name)
        for scanner in active, local, sources:
            scanner._ScannerProcess__run_inline_scan()
        poll([])
        poll([job, peer])
        versions = _observe(owner, key)
        staged, destination = stage / job.name, final / job.name
        temp = stage / (job.name + ".lftp")
        shutil.copy2(remote / job.name, temp)
        active._ScannerProcess__run_inline_scan()
        poll([job, peer])
        temp.rename(staged)
        poll([peer, successor])
        assert owner._pending_completions.regular.record(key) is not None
        entered, release = Event(), Event()
        write = retirement_journal._write_guarded_link
        rename = placement_publication.rename_no_replace
        link = os.link

        def guarded_link(src, dst, **kwargs):
            if event == "before_link" and src == str(staged):
                entered.set()
                assert release.wait(5)
            return link(src, dst, **kwargs)

        def fallback(src, dst):
            if src == str(staged):
                raise OSError(errno.EINVAL, "unsupported")
            return rename(src, dst)

        def hold(path, record, prior):
            if record["phase"] == "settled":
                entered.set()
                assert release.wait(5)
                if event == "journal_error":
                    raise OSError(errno.EIO, "journal sync failed")
            return write(path, record, prior)

        with patch.object(placement_publication, "rename_no_replace", fallback), \
                patch.object(os, "link", guarded_link), \
                patch.object(retirement_journal, "_write_guarded_link", hold):
            try:
                active._ScannerProcess__run_inline_scan()
                poll([peer, successor])
                assert owner._peer_links.owns(key)
                deadline = time.monotonic() + 2
                while not entered.wait(.005) and time.monotonic() < deadline:
                    owner.process()
                assert entered.is_set() and owner._peer_links.owns(key)
                links = owner._peer_links
                attempt = links._jobs[key]
                assert attempt.committed and not attempt.future.done()
                if event == "before_link":
                    assert not destination.exists()
                    staged.rename(stage / "displaced")
                else:
                    assert destination.exists() and not staged.exists()
                    assert destination.stat().st_ino == attempt.attempt.identity.st_ino
                before = _record(owner, key)
                assert before["view"]["status"] == "moving" and before["complete_local_coverage"]
                if event == "indexed":
                    # The background directory index may already know the
                    # unsettled journal when the Active result is consumed.
                    directory = owner._Controller__updater._ModelUpdater__retirement_history._directory
                    while time.monotonic() < deadline:
                        directory.refresh(owner._placement_paths.config)
                        directory._pending.result(timeout=2)
                        directory.take_changed()
                        if retirement_journal.marker_name(key) in directory._current.markers:
                            break
                    assert retirement_journal.marker_name(key) in directory._current.markers

                versions.clear()
                active._ScannerProcess__run_inline_scan()
                builder = owner._Controller__model_builder
                builder.request_rebuild()
                following = [_running(2, 33), _running(3, 12)]
                if event == "changed_remote":
                    os.utime(remote / job.name, (1700000100,) * 2)
                    sources._ScannerProcess__run_inline_scan()
                if event == "new_job":
                    replacement = _running(1, 21)
                    replacement.id = 7
                    following[1] = replacement
                if event == "stopped":
                    owner._Controller__persist.stopped_file_names.add(key)

                seen = []
                retain = candidate_diff.CandidateDiff.retain

                def observe(diff, change, old, new):
                    if new is not None and new.file_id == key:
                        seen.append((new.local_size, key in diff.moves.recovering))
                        if event == "finished":
                            release.set()
                            attempt.future.result(timeout=2)
                    return retain(diff, change, old, new)

                with patch.object(candidate_diff.CandidateDiff, "retain", observe):
                    poll(following)
                assert seen and seen[0][0] is None
                if event == "indexed":
                    assert seen[0][1]
                row = _record(owner, key)
                assert _record(owner, peer.file_id)["transferred_size"] == 33
                if event in ("before_link", "changed_remote", "new_job", "stopped"):
                    assert row["view"]["status"] != "moving", row
                else:
                    assert row["view"]["status"] == "moving" and row["view"]["percent"] == 100
                    assert not row["view"]["actions"] and row["local_size"] == 100
                    assert key in owner._pending_completions
                    assert key not in owner._Controller__persist.downloaded_file_names
                if event in ("early", "indexed"):
                    with patch.object(DeleteCommand, "start_worker") as launch:
                        for action in (Controller.Command.Action.DELETE_REMOTE, Controller.Command.Action.QUEUE):
                            reply = _submit(owner, action, key)
                            owner._Controller__process_commands()
                            assert len(reply) == 1 and reply[0][1] == 503
                        launch.assert_not_called()
                        owner._Controller__lftp.queue.assert_not_called()
                    builder.request_rebuild()
                    poll([_running(2, 42), _running(3, 18)])
                    assert _record(owner, peer.file_id)["transferred_size"] == 42
                    assert _record(owner, key)["view"]["status"] == "moving"
                if event == "deleted":
                    destination.unlink()
                if event == "replaced":
                    newer = final / "replacement"
                    newer.write_bytes(b"z" * 100)
                    shutil.copystat(destination, newer)
                    newer.replace(destination)
            finally:
                release.set()
            attempt.future.exception(timeout=3)
        owner.process()
        assert not links.owns(key)
        if event in ("early", "indexed", "finished"):
            assert _record(owner, key)["view"]["status"] == "downloaded"
            assert destination.read_bytes() == (remote / job.name).read_bytes()
            assert versions and all(entry.summary.project().visible_state in ("moving", "downloaded")
                                    for _, _, entry in versions)
        else:
            assert key not in owner._Controller__persist.downloaded_file_names
            assert key not in owner._Controller__persist.final_move_succeeded_file_names
            if event in ("before_link", "deleted"):
                assert not destination.exists()
            if event == "replaced":
                assert destination.read_bytes() == b"z" * 100
