"""A temporary root may finish between the sidecar stat and open."""

import os
from unittest.mock import Mock, patch

import pytest

from controller.scan import LocalScanner, MultiPathLocalScanner, ScannerError


@pytest.mark.skipif(os.name != "posix", reason="requires native rename and no-follow metadata")
@pytest.mark.parametrize("event", [
    "rename", "selected", "denied_sibling", "denied_sidecar", "missing", "replacement", "recreated",
    "truncated", "symlink", "lost_base", "replaced_base", "sidecar_only", "dangling_sidecar",
    "new_link", "denied_sibling_checkpoint", "sibling_checkpoint", "late_base_swap",
])
def test_staging_sidecar_retires_during_progressive_visit(tmp_path, event):
    final, stage = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    stage.mkdir()
    payload, target = stage / "b.lftp", stage / "b"
    sidecar = stage / "b.lftp.lftp-pget-status"
    payload.write_bytes(b"data")
    sidecar.write_text("size=4\n0.pos=3\n")
    for name in ("a", "c"):
        (stage / name).write_bytes(b"other")
    scanner = MultiPathLocalScanner([LocalScanner(str(final), True, staging_path=str(stage), path_pair_id="one")])
    if event == "selected":
        scanner = scanner.selected_pair("one", ("b",))
    trace = Mock()
    trace.is_effectively_enabled.return_value = True
    scanner.set_breadcrumb_trace(trace)
    events = []
    scanner.set_progress_callback(lambda *args: events.append(args))
    visited = []

    def finish(path, mode):
        if path != str(sidecar):
            return open(path, mode)
        visited.append(path)
        if event == "denied_sidecar":
            raise PermissionError(13, "denied", path)
        sidecar.unlink()
        if event in ("lost_base", "replaced_base"):
            stage.rename(tmp_path / "old")
            if event == "replaced_base":
                stage.mkdir()
                (tmp_path / "old" / payload.name).rename(target)
        elif event in ("missing", "replacement", "symlink"):
            payload.rename(tmp_path / "other")
            if event == "replacement":
                target.write_bytes(b"data")
            if event == "symlink":
                target.symlink_to(tmp_path / "other")
        elif event != "sidecar_only":
            payload.rename(target)
            if event == "recreated":
                payload.write_bytes(b"more")
            if event == "truncated":
                target.write_bytes(b"x")
            if event == "dangling_sidecar":
                sidecar.symlink_to(tmp_path / "missing")
            if event == "new_link":
                os.link(target, tmp_path / "alias")
            if event == "sibling_checkpoint":
                (stage / "b.lftp-pget-status").write_text("size=4\n0.pos=2\n")
        return open(path, mode)

    original = os.stat

    def check(path, *args, **kwargs):
        if event == "denied_sibling" and path == str(stage / "a"):
            raise PermissionError(13, "denied", path)
        if event == "denied_sibling_checkpoint" and path == str(stage / "b.lftp-pget-status"):
            raise PermissionError(13, "denied", path)
        if event == "late_base_swap" and path == str(stage / "b.lftp-pget-status"):
            stage.rename(tmp_path / "old")
            stage.mkdir()
            (tmp_path / "old" / target.name).rename(target)
        return original(path, *args, **kwargs)

    with patch("system.scanner.open", finish, create=True), patch("os.stat", check):
        if event in ("rename", "selected", "sibling_checkpoint"):
            assert [row.name for row in scanner.scan()] == ["a", "b", "c"]
            assert events[-1][4] and not scanner.failed_path_pair_ids()
        else:
            with pytest.raises(ScannerError) as failure:
                scanner.scan()
            assert failure.value.recoverable and scanner.failed_path_pair_ids() == {"one"}
            assert not any(e[4] for e in events)
            if event.startswith("denied"):
                assert failure.value.local_access_denied_pairs == {"one"}
    assert visited == [str(sidecar)]
    emitted = {e[0][0].name: e for e in events if e[0]}
    missing = any(call.args[1] == "scan_missing_root" for call in trace.record.call_args_list)
    if event in ("rename", "selected", "denied_sibling", "sibling_checkpoint"):
        assert not missing and "c" in emitted
        assert ("a" in emitted) == (event != "denied_sibling")
        row, = emitted["b"][0]
        checkpoint = event == "sibling_checkpoint"
        assert row.is_staging and row.size == (2 if checkpoint else 4) and row.status_sidecar_ready == checkpoint
        assert emitted["b"][7] is None  # No move witness from a temporary scan.
    else:
        assert "b" not in emitted
        assert missing == (not event.startswith("denied"))
