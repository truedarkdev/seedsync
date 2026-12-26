"""Verify the boundary between saved-folder evidence and native PGET dispatch."""

import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from common.exclude_patterns import ExactPathExclusion
from common.lftp_status import parse_lftp_pget_status_bytes
from controller.queue_admission import QueueStagingAuthority
from controller.queue_dispatch import QueueTransfer
from controller.startup_resume import FileResumePermission, verify_folder_stage
from lftp import Lftp
from lftp.resume_gap import ResumeGap
from system import SystemFile


pytestmark = pytest.mark.skipif(os.name != "posix", reason="descriptor-bound native checkpoint updates")
ORIGINAL = b"size=100\n0.pos=25\n0.limit=25\n1.pos=42\n1.limit=50\n"
RESUMED = b"size=100\n0.pos=00\n0.limit=00\n1.pos=42\n1.limit=50\n"


def staged(tmp_path):
    directory = tmp_path / "folder"
    directory.mkdir()
    payload = directory / "part.lftp"
    checkpoint = directory / "part.lftp.lftp-pget-status"
    payload.write_bytes(bytes(range(100)))
    checkpoint.write_bytes(ORIGINAL)
    remote = SystemFile("folder", 100, True)
    remote.add_child(SystemFile("part", 100, mtime_ns=1_700_000_000_000_000_000))
    stage = verify_folder_stage(str(directory), remote, False)
    assert stage is not None and dict(stage.bytes_by_path) == {"part": 92}
    assert len(stage.resume_gaps) == 1 and stage.is_current()
    assert checkpoint.read_bytes() == ORIGINAL
    return stage, payload, checkpoint


def bind(stage, backend, authority, patterns=()):
    transfer = QueueTransfer("folder", True, None, None, None, FileResumePermission.NONE, True)
    return transfer.bind(backend, list(patterns), check_authority=authority, resume_stage=stage)


def test_native_submit_changes_only_the_completed_range_after_admission(tmp_path):
    stage, payload, checkpoint = staged(tmp_path)
    before = payload.stat()
    marker = checkpoint.stat()
    backend = Mock(spec=Lftp)
    observed = []

    def authorize():
        observed.append(checkpoint.read_bytes())
        return QueueStagingAuthority.CURRENT

    backend.queue.side_effect = lambda *args, **kwargs: observed.append(checkpoint.read_bytes())
    send = bind(stage, backend, authorize, [ExactPathExclusion("other")])
    assert not observed and checkpoint.read_bytes() == ORIGINAL
    send()
    assert observed == [ORIGINAL, RESUMED]
    backend.queue.assert_called_once()
    assert os.path.samestat(marker, checkpoint.stat()) and checkpoint.stat().st_size == marker.st_size
    assert payload.stat().st_ctime_ns == before.st_ctime_ns and payload.read_bytes() == bytes(range(100))
    assert parse_lftp_pget_status_bytes(ORIGINAL) == parse_lftp_pget_status_bytes(RESUMED)
    assert not stage.is_current() and not stage.resume_gaps[0].prepare()


@pytest.mark.parametrize("reason", ["denied", "unbound", "excluded", "glob", "other_engine"])
def test_no_checkpoint_change_outside_approved_work(tmp_path, reason):
    stage, _, marker = staged(tmp_path)
    backend = Mock() if reason == "other_engine" else Mock(spec=Lftp)
    patterns = {"excluded": [ExactPathExclusion("part")], "glob": ["*.tmp"]}.get(reason, [])
    authority = QueueStagingAuthority.CHANGED if reason == "denied" else QueueStagingAuthority.CURRENT
    result = bind(stage, backend, None if reason == "unbound" else lambda: authority, patterns)()
    assert marker.read_bytes() == ORIGINAL
    if reason in ("denied", "unbound"):
        backend.queue.assert_not_called()
        assert result.staging_authority is QueueStagingAuthority.CHANGED
    else:
        backend.queue.assert_called_once()


@pytest.mark.parametrize("reason", ["link", "alias", "swap", "overwrite", "payload", "truncate", "missing"])
def test_changed_artifacts_cannot_be_patched_or_dispatched(tmp_path, reason):
    stage, payload, marker = staged(tmp_path)
    peer = tmp_path / "peer"
    peer.write_bytes(ORIGINAL)
    if reason in ("link", "alias", "swap", "missing"):
        marker.unlink()
        if reason == "link":
            marker.symlink_to(peer)
        elif reason == "alias":
            os.link(peer, marker)
        elif reason == "swap":
            marker.write_bytes(ORIGINAL)
    elif reason == "overwrite":
        marker.write_bytes(ORIGINAL.replace(b"42", b"43"))
    elif reason == "payload":
        os.replace(peer, payload)
    else:
        payload.write_bytes(b"short")
    before = {p: p.read_bytes() for p in (peer, marker, payload) if p.exists()}
    backend = Mock(spec=Lftp)
    result = bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    assert result.staging_authority is QueueStagingAuthority.CHANGED
    backend.queue.assert_not_called()
    assert all(p.read_bytes() == data for p, data in before.items())


def test_changed_gap_during_prepare_refuses_dispatch(tmp_path, monkeypatch):
    stage, _, marker = staged(tmp_path)
    write = os.pwrite

    def competing_update(fd, data, at):
        count = write(fd, data, at)
        write(fd, b"41", ORIGINAL.index(b"42"))
        return count

    monkeypatch.setattr(os, "pwrite", competing_update)
    backend = Mock(spec=Lftp)
    result = bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    backend.queue.assert_not_called()
    assert result.staging_authority is QueueStagingAuthority.CHANGED
    assert marker.read_bytes() == RESUMED.replace(b"42", b"41")


def test_each_short_write_leaves_the_original_gap_unclaimed(tmp_path, monkeypatch):
    stage, payload, marker = staged(tmp_path)
    gap, = stage.resume_gaps
    # A partial write can add a missing prefix. It cannot consume the real gap.
    for count in range(len(gap.replacement) + 1):
        changed = ORIGINAL[:gap.offset] + gap.replacement[:count] + ORIGINAL[gap.offset + count:]
        status = parse_lftp_pget_status_bytes(changed)
        assert status is not None and status.covered_size <= 92
        assert changed.endswith(b"1.pos=42\n1.limit=50\n")
    write = os.pwrite
    monkeypatch.setattr(os, "pwrite", lambda fd, data, at: write(fd, data[:2], at))
    backend = Mock(spec=Lftp)
    result = bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    backend.queue.assert_not_called()
    assert result.staging_authority is QueueStagingAuthority.CHANGED
    assert parse_lftp_pget_status_bytes(marker.read_bytes()).covered_size < 92
    assert payload.read_bytes() == bytes(range(100))


@pytest.mark.parametrize("raw", [
    b"size=100\n0.pos=25\n",
    b"size=100\n0.pos=25\n0.limit=100\n",
    ORIGINAL.replace(b"0.pos=25", b"0.pos=26"),
    ORIGINAL.replace(b"42", b"50"),
    ORIGINAL + b"2.pos=70\n2.limit=70\n",
    ORIGINAL + b"2.pos=30\n2.limit=40\n",
    ORIGINAL + b"2.pos=70\n2.limit=80\n\n",
    RESUMED,
])
def test_other_checkpoints_keep_the_native_resume_path(tmp_path, raw):
    _, payload, marker = staged(tmp_path)
    marker.write_bytes(raw)
    status = parse_lftp_pget_status_bytes(raw)
    assert status is not None
    assert ResumeGap.capture("part", str(marker), marker.stat(), payload.stat(), raw, status) is None


def test_overlapping_segments_are_rejected_before_restart(tmp_path):
    _, payload, marker = staged(tmp_path)
    invalid = ORIGINAL.replace(b"42", b"20")
    marker.write_bytes(invalid)
    remote = SystemFile("folder", 100, True)
    remote.add_child(SystemFile("part", 100, mtime_ns=1_700_000_000_000_000_000))
    assert verify_folder_stage(str(payload.parent), remote, False) is None
    assert marker.read_bytes() == invalid


@pytest.mark.parametrize("tail", [
    b"2.pos=70\n2.limit=80\n",
    b"2.pos=50\n2.limit=75\n3.pos=92\n3.limit=100\n",
])
def test_only_the_completed_base_changes_for_multiple_gaps(tmp_path, tail):
    _, payload, marker = staged(tmp_path)
    original = ORIGINAL + tail
    marker.write_bytes(original)
    status = parse_lftp_pget_status_bytes(original)
    gap = ResumeGap.capture("part", str(marker), marker.stat(), payload.stat(), original, status)
    assert gap is not None
    for count in range(len(gap.replacement)):
        changed = original[:gap.offset] + gap.replacement[:count] + original[gap.offset + count:]
        assert parse_lftp_pget_status_bytes(changed).covered_size <= status.covered_size
        assert changed.endswith(b"1.pos=42\n1.limit=50\n" + tail)
    assert gap.prepare()
    assert marker.read_bytes() == RESUMED + tail
    assert parse_lftp_pget_status_bytes(marker.read_bytes()) == status


IN_PROGRESS = ORIGINAL.replace(b"0.pos=25", b"0.pos=24") + b"2.pos=73\n2.limit=80\n"
EXPANDED = (b"size=100\n0.pos=0\n0.limit=0\n1.pos=24\n1.limit=25\n"
            b"2.pos=42\n2.limit=50\n3.pos=73\n3.limit=80\n")


def partial_base(tmp_path):
    _, payload, marker = staged(tmp_path)
    marker.write_bytes(IN_PROGRESS)
    folder = SystemFile("folder", 100, True)
    folder.add_child(SystemFile("part", 100, mtime_ns=1_700_000_000_000_000_000))
    stage = verify_folder_stage(str(payload.parent), folder, False)
    assert stage is not None and dict(stage.bytes_by_path) == {"part": 84}
    assert len(stage.resume_gaps) == 1 and stage.is_current()
    return folder, stage, payload, marker


def test_unfinished_base_is_itself_a_worker_and_another_restart_is_idempotent(tmp_path):
    folder, stage, payload, marker = partial_base(tmp_path)
    before = payload.stat()
    original = marker.stat()
    backend = Mock(spec=Lftp)
    observed = []
    backend.queue.side_effect = lambda *a, **k: observed.append(marker.read_bytes())
    bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    assert observed == [EXPANDED]
    assert marker.stat().st_mode == original.st_mode
    assert payload.stat().st_ctime_ns == before.st_ctime_ns and payload.read_bytes() == bytes(range(100))
    assert set(payload.parent.iterdir()) == {payload, marker}
    assert not stage.is_current()
    repeated = verify_folder_stage(str(payload.parent), folder, False)
    assert repeated is not None and repeated.bytes_by_path == stage.bytes_by_path
    assert not repeated.resume_gaps


@pytest.mark.parametrize("event", ["partial", "write_error", "marker_swap", "payload_change", "rename_failure"])
def test_expanded_map_is_all_or_nothing_under_failure_or_changed_custody(tmp_path, monkeypatch, event):
    _, stage, payload, marker = partial_base(tmp_path)
    write = os.write

    def interrupt(fd, data):
        if event == "partial":
            return write(fd, data[:12])
        if event == "write_error":
            raise OSError("no space")
        if event == "marker_swap":
            marker.unlink()
            marker.write_bytes(b"replacement")
        elif event == "payload_change":
            payload.write_bytes(b"changed")
        return write(fd, data)

    monkeypatch.setattr(os, "write", interrupt)
    if event == "rename_failure":
        monkeypatch.setattr(os, "replace", Mock(side_effect=OSError("busy")))
    backend = Mock(spec=Lftp)
    result = bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    assert result.staging_authority is QueueStagingAuthority.CHANGED
    backend.queue.assert_not_called()
    assert marker.read_bytes() == (b"replacement" if event == "marker_swap" else IN_PROGRESS)
    assert payload.read_bytes() == (b"changed" if event == "payload_change" else bytes(range(100)))
    assert set(payload.parent.iterdir()) == {payload, marker}


@pytest.mark.parametrize("cut", [0, 3, len(EXPANDED)])
def test_restart_recovers_an_interrupted_private_map_without_crediting_it(tmp_path, cut):
    folder, original, payload, marker = partial_base(tmp_path)
    scratch = Path(original.resume_gaps[0].expansion.path)
    scratch.write_bytes(EXPANDED[:cut])
    assert not original.is_current()
    stage = verify_folder_stage(str(payload.parent), folder, False)
    assert stage is not None and stage.is_current() and stage.bytes_by_path == original.bytes_by_path
    backend = Mock(spec=Lftp)
    bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
    backend.queue.assert_called_once()
    assert marker.read_bytes() == EXPANDED and not scratch.exists()
    assert payload.read_bytes() == bytes(range(100))


@pytest.mark.parametrize("event", ["unexpected", "content", "linked", "replaced", "late"])
def test_other_files_cannot_be_consumed_as_preparations(tmp_path, event):
    folder, stage, payload, marker = partial_base(tmp_path)
    scratch = Path(stage.resume_gaps[0].expansion.path)
    if event == "unexpected":
        scratch = scratch.with_name(".seedsync-resume-unrelated.lftp-pget-status")
    scratch.write_bytes(b"other" if event == "content" else EXPANDED)
    if event == "linked":
        os.link(scratch, tmp_path / "linked")
    if event in {"late", "replaced"}:
        if event == "replaced":
            stage = verify_folder_stage(str(payload.parent), folder, False)
            assert stage is not None
            scratch.write_bytes(b"changed")
        before = scratch.read_bytes()
        backend = Mock(spec=Lftp)
        result = bind(stage, backend, lambda: QueueStagingAuthority.CURRENT)()
        assert result.staging_authority is QueueStagingAuthority.CHANGED
        backend.queue.assert_not_called()
        assert scratch.read_bytes() == before
    else:
        assert verify_folder_stage(str(payload.parent), folder, False) is None
    assert scratch.exists() and marker.read_bytes() == IN_PROGRESS
    assert payload.read_bytes() == bytes(range(100))
