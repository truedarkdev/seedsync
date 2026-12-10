from contextlib import contextmanager
from dataclasses import replace
import errno
from threading import Lock
from types import SimpleNamespace

import pytest

from controller import Controller
from controller.placement_boundary import (
    AutomaticPlacementAuthority, AutomaticPublicationGate, PlacementControls, PublishedPlacementSnapshot,
)
from controller.placement_commands import AutomaticPlacementScope
from model import ModelFile


def _scope():
    return AutomaticPlacementScope("selected", ("root",), frozenset(("root", '["selected","root"]')))


def _authority(proof=None):
    return AutomaticPlacementAuthority(
        1, (False, 2), ("selected", "/final", "/remote", "/stage", True), 3,
        (("active", "session"),), (1, "job"), PublishedPlacementSnapshot(True), ("root",), proof,
    )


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
