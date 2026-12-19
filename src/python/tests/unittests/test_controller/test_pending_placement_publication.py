"""A presence-only scanner wave cannot settle pending placement."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.final_folder_presentation import FinalFolderPresentationHolds
from controller.render_choice import ProgressiveRoots
from controller.update_scans import FolderPublication
from model import ModelFile
from system import SystemFile
from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller
from tests.unittests.test_controller.test_transfer_progress_publication import _status, _turn


@pytest.mark.parametrize("pending", [False, True])
def test_partial_local_wave_cannot_publish_terminal_before_pending_placement_settlement(tmp_path, pending):
    controller = _fixture_controller(tmp_path)
    model = controller._Controller__model
    builder = controller._Controller__model_builder
    pair, name = "selected", "folder"

    def folder(complete):
        root = SystemFile(name, 100 if complete else 10, True, mtime_ns=1)
        root.path_pair_id = pair
        root.add_child(SystemFile("established", 10, mtime_ns=1))
        if complete:
            root.add_child(SystemFile("payload", 90, mtime_ns=1))
        return root

    remote, local = folder(True), folder(True)
    key = ModelFile.build_file_id(name, pair)
    builder.set_remote_files([remote])
    builder.set_local_files([folder(False)])
    old = builder.build_model().get_file(key)
    assert old.local_size == 10 and not old.complete_local_coverage
    old.final_move_active = pending
    model.add_file(old)
    if pending:
        controller._pending_completions.add((name, pair, None))
    peer = SystemFile("new-peer", 5, mtime_ns=1)
    peer.path_pair_id = pair
    roots = ProgressiveRoots(True)
    progress = _turn(model, _status(1, 15))
    wave = SimpleNamespace(
        result=SimpleNamespace(local_files=[local, peer], remote_files=[remote], unknown={pair}, remote_touched=set()),
        before=SimpleNamespace(local_unknown=set()), drain=SimpleNamespace(remote=None),
        intake=SimpleNamespace(local=SimpleNamespace(accumulator=None), remote=SimpleNamespace(accumulator=None)),
    )
    roots.publish(
        {(pair, name), (pair, peer.name)},
        folders=FolderPublication(controller, model, FinalFolderPresentationHolds(), Mock()),
        scan_wave=wave, transfer=SimpleNamespace(observations=SimpleNamespace(roots=Mock(return_value=())), progress=progress),
        model_builder=builder, evidence=SimpleNamespace(poll=SimpleNamespace(active=set())),
    )
    assert model.get_file(ModelFile.build_file_id(peer.name, pair)).local_size == 5
    current = model.get_file(key)
    if pending:
        assert current is old and current.final_move_active
        assert key in controller._pending_completions
        # The next ordinary build still owns the older source until adoption.
        builder.request_rebuild()
        assert builder.build_model().get_file(key).local_size == 10
        builder.adopt_local_root_scan_sources({key: (local, "local", 8)})
        settled = builder.build_model().get_file(key)
        assert settled.local_size == 100 and settled.complete_local_coverage
        assert settled.state == ModelFile.State.DOWNLOADED
    else:
        assert current.state == ModelFile.State.DOWNLOADED and current.complete_local_coverage
        assert current.local_size == 100
