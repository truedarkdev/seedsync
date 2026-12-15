from contextlib import contextmanager
from dataclasses import replace
import errno
from threading import Lock
from types import SimpleNamespace

import pytest

from common.path_pair import PathPair
from controller import Controller
from controller.path_pair_refresh import PathPairRefreshRequests
from controller.pending_completion_floor import PendingCompletionProgress
from controller.placement_boundary import (
    AutomaticPlacementAuthority, AutomaticPublicationGate, PlacementControls, PublishedPlacementSnapshot,
)
from controller.placement_commands import AutomaticPlacementScope
from model import ActiveProgressOverlay, Model, ModelFile


def _scope():
    return AutomaticPlacementScope("selected", ("root",), frozenset(("root", '["selected","root"]')))


def _authority(proof=None):
    return AutomaticPlacementAuthority(
        1, (False, 2), ("selected", "/final", "/remote", "/stage", True), 3,
        (("active", "session"),), (1, "job"), PublishedPlacementSnapshot(True), ("root",), proof,
    )


def test_automatic_observation_joins_selected_publication_and_adopted_scan_tokens():
    controller = Controller.__new__(Controller)
    pair = PathPair("/remote", "/final", name="Selected", id="selected")
    controller._Controller__path_pairs_by_id = {pair.id: pair}
    controller._Controller__path_pair_staging_paths = {pair.id: "/stage"}
    controller._path_pair_refresh = PathPairRefreshRequests()
    controller._path_pair_refresh.requested = False
    controller._path_pair_refresh.generation = 2
    controller._Controller__progress_publication_epoch = 3
    controller.scan_authority.snapshot["publication_id"] = 4
    local = SimpleNamespace(session_token="local", generation=5)
    controller._Controller__local_scan_process = local
    controller._Controller__remote_scan_process = SimpleNamespace(session_token="remote", generation=6)
    controller._Controller__active_scan_process = SimpleNamespace(session_token="active", generation=7)
    tokens = {"local": {pair.id: ("local", 4)}, "remote": {pair.id: ("remote", 5)}}
    controller.scan_authority.tokens = tokens
    controller._Controller__pending_completion_progress = PendingCompletionProgress()
    model = controller._Controller__model = Model()
    file = ModelFile("root", False)
    file.path_pair_id = pair.id
    assert controller._observe_automatic_placement(file, None).published_snapshot == PublishedPlacementSnapshot(True)

    file.state = ModelFile.State.DOWNLOADING
    file.is_stoppable = True
    model.add_file(file)
    job = (17, "pget")
    model.publish_active_lftp_root_counters(
        {file.file_id: ActiveProgressOverlay(100, 1000, None, None)}, {file.file_id: job}, lambda _: True,
    )
    original = controller._observe_automatic_placement(file, None)
    assert original.active_paths == (pair.id, "/final", "/remote", "/stage", True)
    assert original.published_snapshot.job_identity == job
    assert original.published_snapshot.file[0] == file.file_id

    local.generation += 1
    tokens["local"]["peer"] = ("local", local.generation)
    assert controller._observe_automatic_placement(file, None) == original

    tokens["local"][pair.id] = ("local", local.generation)
    admitted = controller._observe_automatic_placement(file, None)
    assert admitted.changes_from(original) == ("scanner_authority",)
    local.session_token = "new-local"
    assert controller._observe_automatic_placement(file, None).changes_from(admitted) == ("scanner_authority",)


@pytest.mark.parametrize("action, filename, rebound, overlaps", [
    ("STOP", "folder", None, True),
    ("STOP", "root/child", None, True),
    ("STOP", "folder/sibling", None, False),
    ("STOP", "Root/child", None, False),
    ("STOP", '["cross","root/child"]', None, False),
    ("DELETE_LOCAL", "unrelated", '["selected","folder"]', True),
    ("DELETE_REMOTE", '["selected","root/child"]', '["cross","elsewhere"]', True),
    ("QUEUE", '["selected","root/child"]', None, False),
])
def test_automatic_control_keeps_raw_aliases_and_rebound_delete_identity(action, filename, rebound, overlaps):
    scope = AutomaticPlacementScope("selected", ("root", "folder/root"), frozenset((
        "root", "folder/root", '["selected","folder/root"]',
    )))
    command = Controller.Command(Controller.Command.Action[action], filename)
    _ = command.placement_command
    if rebound is not None:
        command.delete_identity = rebound
    assert scope.overlaps(command) is overlaps


@pytest.mark.parametrize("where", ["queued", "active", "deferred"])
def test_automatic_control_checks_the_selected_scope_under_the_queue_lock(where):
    refresh, queue = Lock(), Lock()
    original = _authority()
    captured, published = [], []
    selected = Controller.Command(Controller.Command.Action.STOP, ModelFile.build_file_id("root/child", "selected"))
    cross = Controller.Command(Controller.Command.Action.STOP, ModelFile.build_file_id("root/child", "cross"))
    pending = {key: [] for key in ("queued", "active", "deferred")}

    def capture():
        assert refresh.locked() and not queue.locked()
        captured.append(True)
        return original

    @contextmanager
    def controls():
        assert refresh.locked()
        with queue:
            yield PlacementControls(**pending, stopped=lambda *_: False)

    def publish():
        assert refresh.locked() and queue.locked()
        published.append(True)

    def retarget(command):
        pending[where][:] = [SimpleNamespace(command=command) if where == "active" else command]

    gate = AutomaticPublicationGate(_scope(), "root", original, refresh, controls)
    retarget(selected)
    denial = gate.publish(publish, capture_authority=capture, require_regular_proof=False,
                          fence_bound=False, prepared_source_current=None)
    assert denial.reason == "stop_or_delete_pending"
    assert not published
    retarget(cross)
    assert gate.publish(publish, capture_authority=capture, require_regular_proof=False,
                        fence_bound=False, prepared_source_current=None) is None
    assert published == [True]
    assert captured == [True, True]


def test_stale_automatic_authority_does_not_acquire_command_controls():
    original = _authority()
    refresh = Lock()
    candidate = replace(original, refresh=(True, 3), published_snapshot=PublishedPlacementSnapshot(False))

    def controls():
        pytest.fail("stale scanner and refresh evidence entered command controls")

    gate = AutomaticPublicationGate(_scope(), "root", original, refresh, controls)
    denial = gate.publish(pytest.fail, capture_authority=lambda: candidate, require_regular_proof=False,
                          fence_bound=False, prepared_source_current=None)
    assert denial.reason == "stale_authority"
    assert denial.changed_dimensions == ("refresh", "published_snapshot")


@pytest.mark.parametrize("suffix", [".lftp-pget-status", ".lftp.lftp-pget-status"])
def test_automatic_regular_publish_requires_the_original_scan_proof_and_absent_sidecars(tmp_path, suffix):
    proof = {"name": "root", "root_authority": {"staging": {"configured_path": str(tmp_path)}}}
    original = _authority(proof)
    refresh, queue = Lock(), Lock()
    authority = replace(original, regular_proof=dict(proof))

    @contextmanager
    def controls():
        with queue:
            yield PlacementControls((), (), (), lambda *_: False)

    def no_publish():
        pytest.fail("changed source evidence authorized a physical mutation")

    def capture():
        return authority

    gate = AutomaticPublicationGate(_scope(), "root", original, refresh, controls)
    denial = gate.publish(no_publish, capture_authority=capture, require_regular_proof=True,
                          fence_bound=True, prepared_source_current=None)
    assert denial.reason == "stale_regular_proof"
    authority = original

    def changed_source():
        assert queue.locked()
        return False

    denial = gate.publish(no_publish, capture_authority=capture, require_regular_proof=True,
                          fence_bound=True, prepared_source_current=changed_source)
    assert denial.reason == "stale_authority"
    sidecar = tmp_path / ("root" + suffix)
    sidecar.touch()
    with pytest.raises(OSError) as exc:
        gate.publish(no_publish, capture_authority=capture, require_regular_proof=True,
                     fence_bound=True, prepared_source_current=None)
    assert exc.value.errno == errno.EAGAIN and exc.value.filename == str(sidecar)
    assert not refresh.locked() and not queue.locked()
