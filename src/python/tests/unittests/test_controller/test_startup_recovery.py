from collections import Counter
from unittest.mock import Mock

import pytest

from common.path_pair import PathPair
from controller.controller_persist import ControllerPersist
from controller.startup_resume import (
    StartupCheckpointDecision, StartupRecovery, StartupRecoveryScope, StartupStageListing,
    recover_startup_scope, safe_recovery_staging_entry,
)
from model import ModelFile
from system import SystemFile


def _source(name, pair, *, folder=False):
    source = SystemFile(name, 10, folder, mtime_ns=1_700_000_000_000_000_000)
    source.path_pair_id = pair
    return source


def test_startup_recovery_retries_one_scope_without_reopening_its_peer():
    recovery = StartupRecovery()
    selected, peer = _source("file", "selected"), _source("file", "peer")
    enabled = {"selected", "peer"}
    assert recovery.pending(enabled) == enabled
    assert recovery.inspect(enabled, (selected, peer), selected={"selected"}) == {"selected": [selected]}
    recovery.finish({"selected"})
    assert not recovery.complete
    assert recovery.inspect(enabled, (selected, peer)) == {"peer": [peer]}
    recovery.finish({"peer"})
    assert recovery.complete

    recovery.retry("selected")
    assert not recovery.complete
    assert recovery.recovered("peer")
    assert recovery.inspect(enabled, (selected, peer)) == {"selected": [selected]}
    recovery.finish({"selected"})
    assert recovery.complete


def test_startup_recovery_uses_the_legacy_scope_only_without_named_pairs():
    recovery = StartupRecovery()
    named, legacy = _source("file", "named"), _source("file", None)
    assert recovery.inspect((), (named, legacy), selected={"named"}) == {}
    assert not recovery.complete
    assert recovery.inspect((), (named, legacy)) == {None: [legacy]}
    recovery.finish({None})
    assert recovery.complete
    assert recovery.pending({"named"}) == {"named"}


@pytest.mark.parametrize("stage", ("awaiting", "error", "replaced"))
def test_unready_stage_does_not_expand_remote_descendants_or_read_ownership(tmp_path, stage):
    source = Mock(spec=SystemFile, name="selected")
    source.is_dir = True
    scope = StartupRecoveryScope("selected", [source], frozenset(), str(tmp_path), Mock(spec_set=[]), str(tmp_path))
    listings = {
        "awaiting": {},
        "error": {"selected": OSError("listing unavailable")},
        "replaced": {"selected": StartupStageListing(str(tmp_path / "old"), (0, 0, 0, 0), (), ())},
    }[stage]
    read_owned, safe_entry, folder, submit = (Mock() for _ in range(4))

    result = recover_startup_scope(
        scope, listings, ControllerPersist(), Counter(), read_owned=read_owned,
        safe_entry=safe_entry, saved_folder=folder, submit=submit,
    )

    assert result is False if stage == "awaiting" else isinstance(result, OSError)
    source.iter_children.assert_not_called()
    for callback in (read_owned, safe_entry, folder, submit):
        callback.assert_not_called()


def test_startup_scope_keeps_saved_folder_stop_and_transfer_ownership_exact(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    selected = "selected"
    folders = ["saved", "stopped", "busy"]
    files = ["resume", "stopped-file", "busy-file", "finished"]
    roots = [_source(name, selected, folder=True) for name in folders]
    roots += [_source(name, selected) for name in files]
    for name in files:
        (stage / f"{name}.lftp").write_bytes(b"partial")
    markers = ControllerPersist()
    markers.stopped_file_names = {
        ModelFile.build_file_id("stopped/child", selected), ModelFile.build_file_id("stopped-file", selected),
        ModelFile.build_file_id("saved", "peer"), ModelFile.build_file_id("resume", "peer"),
    }
    markers.downloaded_file_names = {ModelFile.build_file_id("finished", selected)}
    pair_config = PathPair("/remote", str(final), name=selected, id=selected)
    scope = StartupRecoveryScope(selected, roots, frozenset(folders), str(stage), pair_config, str(final))
    folder, submit = Mock(), Mock(return_value=True)
    counts = Counter()

    assert recover_startup_scope(
        scope, None, markers, counts, read_owned=lambda pair: {"busy/child", "busy-file"},
        safe_entry=safe_recovery_staging_entry, saved_folder=folder, submit=submit,
    ) is True

    assert {call.args for call in folder.call_args_list} == {
        ("selected", "saved", True), ("selected", "stopped", False), ("selected", "busy", False),
    }
    submit.assert_called_once()
    checkpoint, pair, stage_path, remote = submit.call_args.args
    assert (checkpoint.target, pair, stage_path, remote) == ("resume", selected, str(stage), "/remote")
    assert counts == {
        StartupCheckpointDecision.ADMIT: 1, StartupCheckpointDecision.STOPPED: 1,
        StartupCheckpointDecision.OWNED: 1, StartupCheckpointDecision.SKIP: 1,
    }
