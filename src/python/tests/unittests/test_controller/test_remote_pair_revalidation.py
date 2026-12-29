"""An ordinary Remote refresh need not render unrelated pairs again."""

from datetime import datetime
from unittest.mock import Mock, patch

import pytest

from common.performance_diagnostics import PerformanceDiagnosticsCollector
from controller.model_builder import ModelBuilder
from controller.model_updater import ModelUpdater
from controller.scan import ScannerResult
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller import test_model_updater as fixtures


def _root(pair, stamp=1):
    root = SystemFile("folder", 3, True)
    root.path_pair_id = pair
    root.add_child(SystemFile("leaf", 3, False, mtime_ns=stamp))
    return root


def _scan(session, generation, pairs, files, *, unknown=(), targeted=False):
    return ScannerResult(
        datetime.now(), files, session_token=session, generation=generation, is_progress=True,
        is_scan_final=True, is_full_snapshot=True, full_snapshot_path_pair_ids=pairs,
        scanned_path_pair_ids=pairs | set(unknown), completed_path_pair_ids=pairs,
        unknown_path_pair_ids=set(unknown), is_targeted_scan=targeted,
    )


@pytest.mark.parametrize("case", ["same", "off", "failed_observer", "marker", "child", "removed", "targeted",
                                  "pending", "explicit"])
def test_remote_only_completion_preserves_scoped_authority(case):
    builder = ModelBuilder(publish_rendered_roots=False)
    model = builder.build_model()
    fixture = fixtures.TestModelUpdater()
    controller, _ = fixture._make_progressive_update_controller(
        None, local_scan=None, authoritative=False, model_builder=builder, model=model,
    )
    pairs = {"one", "two", "unavailable"}
    controller._Controller__path_pairs_by_id = {key: Mock() for key in pairs}
    first = _scan("remote", 1, pairs, [_root("one"), _root("two")])
    local = _scan("local", 1, {"one", "two"}, [], unknown={"unavailable"})
    repeated = _scan("remote", 2, {"two"}, [] if case == "removed" else [_root("two", 2 if case == "child" else 1)],
                     targeted=case == "targeted")
    controller._Controller__remote_scan_process = fixture._progressive_process("remote", [[first], [repeated]])
    controller._Controller__local_scan_process = fixture._progressive_process("local", [[local], []])
    diagnostics = PerformanceDiagnosticsCollector(lambda: case != "off")
    controller._Controller__context.performance_diagnostics = diagnostics
    updater = ModelUpdater(controller)
    updater.update()
    key = ModelFile.build_file_id("folder", "two")
    peer = ModelFile.build_file_id("folder", "one")
    assert model.has_root_file(key) and model.has_root_file(peer) and not builder.has_changes()
    assert controller.scan_authority.tokens["remote"]["two"] == ("remote", 1)
    old = model.get_file(peer)
    old_source = builder.get_remote_source_root(key)
    if case == "marker":
        builder.set_downloaded_files({key})
    elif case == "pending":
        controller._pending_completions.add(("folder", "one", None))
    elif case == "explicit":
        builder.request_rebuild()
    elif case == "failed_observer":
        increment = diagnostics.increment

        def fail(name, *args, **kwargs):
            if name == "remote_pair_render_reused":
                raise RuntimeError("unavailable")
            return increment(name, *args, **kwargs)

        diagnostics.increment = fail

    with patch.object(builder, "build_model", wraps=builder.build_model) as build:
        updater.update()
    assert controller.scan_authority.tokens["remote"]["two"] == ("remote", 2)
    assert builder.unknown_local_path_pair_ids_snapshot() == {"unavailable"}
    assert controller.scan_authority.tokens["remote"]["one"] == ("remote", 1)
    if case in ("same", "off", "failed_observer"):
        build.assert_not_called()
        assert model.get_file(peer) is old
        assert builder.get_remote_source_root(key) == old_source
        if case == "same":
            assert diagnostics.snapshot()["counters"]["remote_pair_render_reused"] == 1
    else:
        build.assert_called_once()
        if case == "child":
            assert builder.get_remote_source_root(key) != old_source
        if case == "removed":
            assert builder.get_remote_source_root(key) is None
            assert not model.has_root_file(key)


def test_equal_refresh_requires_the_exact_live_cache_and_matching_committed_metadata():
    builder = ModelBuilder(publish_rendered_roots=False)
    builder.set_remote_files([_root("one")])
    old = builder.build_model()
    builder.request_rebuild()
    current = builder.build_model()
    assert builder.replace_completed_pair_sources_for_full_rebuild(
        "one", None, [_root("one")], None, revalidated_model=old,
    ) is False
    assert builder.has_changes()
    current = builder.build_model()
    assert builder.replace_completed_pair_sources_for_full_rebuild(
        "one", None, [_root("one", 10)], None, revalidated_model=current,
    ) is False
    assert builder.has_changes()
