"""Exercise physical strategy substitution through the real Stage publisher."""

import errno
from dataclasses import replace
from unittest.mock import Mock

import pytest

from controller import placement_publication as fs, retirement_journal
from controller.placement_strategy import PlacementStrategies, PublicationFact


@pytest.mark.parametrize("route", ["native", "fallback", "permission", "stale", "identity", "unbound", "false-success", "wrong-destination"])
def test_strategy_binding_and_fallback(tmp_path, route):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.write_bytes(b"selected")
    calls = []

    def native(attempt):
        calls.append(attempt)
        if route == "native":
            return fs.publish_native(attempt)
        if route == "stale":
            return PublicationFact(replace(attempt))
        if route in ("false-success", "wrong-destination"):
            if route == "wrong-destination":
                stage.rename(tmp_path / "before")
                final.write_bytes(b"partial")
            return PublicationFact(attempt)
        if route == "unbound":
            return None
        if route == "identity":
            stage.rename(tmp_path / "before")
            stage.write_bytes(b"foreign")
        return PublicationFact(attempt, OSError(errno.EACCES if route == "permission" else errno.EXDEV, "unavailable"))

    def copy(attempt):
        assert attempt is calls[0]
        calls.append(attempt)
        return fs.publish_copy(attempt)

    strategies = PlacementStrategies(native, copy)
    if route in ("native", "fallback"):
        fs.publish_staging_no_replace(str(stage), str(final), strategies=strategies)
        assert not stage.exists() and final.read_bytes() == b"selected"
        assert len(calls) == (1 if route == "native" else 2)
        return
    with pytest.raises(PermissionError if route == "permission" else fs.MovePublicationDeferred):
        fs.publish_staging_no_replace(str(stage), str(final), strategies=strategies)
    if route == "wrong-destination":
        assert (tmp_path / "before").read_bytes() == b"selected" and final.read_bytes() == b"partial"
        assert len(calls) == 1
        return
    assert len(calls) == 1 and not final.exists()
    assert stage.read_bytes() == (b"foreign" if route == "identity" else b"selected")


@pytest.mark.parametrize("policy", ["native_only", "peer_regular"])
def test_scoped_placement_never_falls_through_to_inline_copy(tmp_path, policy):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.write_bytes(b"selected")
    boundary = Mock(spec=[policy], **{policy: True})
    copy = Mock()
    strategies = PlacementStrategies(lambda attempt: PublicationFact(attempt, OSError(errno.EXDEV, "unavailable")), copy)
    with pytest.raises(fs.MovePublicationDeferred):
        fs.publish_staging_no_replace(str(stage), str(final), automatic_move_boundary=boundary, strategies=strategies)
    copy.assert_not_called()
    assert stage.read_bytes() == b"selected" and not final.exists()


@pytest.mark.parametrize("prepared", [False, True])
def test_native_sync_capability_fallback_requires_finished_preparation(tmp_path, monkeypatch, prepared):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.write_bytes(b"selected")
    identity = stage.stat()
    roots = str(tmp_path), str(tmp_path)
    marker = tmp_path / "intent"
    binding = retirement_journal.NativeRenameBinding(str(marker), [], str(stage), str(final), roots)
    monkeypatch.setattr(retirement_journal, "sync_directory", Mock(side_effect=OSError(errno.ENOTSUP, "unsupported")))
    if prepared:
        ready = binding.prepare(identity)
        assert ready.record is None and not marker.exists()
        fs.publish_staging_no_replace(str(stage), str(final), native_retirement=(binding, identity), prepared_native=ready)
        assert not stage.exists() and final.read_bytes() == b"selected" and not marker.exists()
    else:
        with pytest.raises(fs.NativeChildMoveDeferred) as pending:
            fs.publish_staging_no_replace(str(stage), str(final), native_retirement=(binding, identity))
        assert pending.value.step is fs.NativeChildPublishStep.PREPARE
        assert stage.read_bytes() == b"selected" and not final.exists()
