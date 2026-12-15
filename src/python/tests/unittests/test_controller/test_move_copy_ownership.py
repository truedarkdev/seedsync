"""Exercise copy ownership through real Linux leases and preparation workers."""

import hashlib
import json
import logging
from pathlib import Path
import shutil
import stat
from threading import Event
import time

import pytest

from controller import retirement_journal
from controller.move_copy_ownership import AutomaticCopyPlacement, MoveCopyAdmission, MoveCopyOwnership
from controller.placement_completion import MoveBinding
from controller.private_move_copy import PrivateMoveCopy
from model import ModelFile


pytestmark = pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires native private copy leases")


def _wait(predicate):
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    pytest.fail("copy ownership evidence did not arrive before the test deadline")


def _ticket_path(config: Path, scope: list[str] | None = None) -> Path:
    suffix = "" if scope is None else "." + hashlib.sha256(
        json.dumps(scope, separators=(",", ":")).encode(),
    ).hexdigest()
    return config / f".seedsync-prepared-copy{suffix}.json"


def _write_old_ticket(config: Path, parent: Path, scope: list[str] | None = None) -> Path:
    scratch = parent / ".seedsync-publish-abcdefgh.lftp-pget-status"
    scratch.mkdir()
    marker = "a" * 32
    (scratch / "lease").write_text(marker, encoding="ascii")
    (scratch / "payload").write_bytes(b"old private bytes")
    _ticket_path(config, scope).write_text(json.dumps({
        "parent": str(parent), "parent_id": [parent.stat().st_dev, parent.stat().st_ino],
        "name": scratch.name, "directory_id": [scratch.stat().st_dev, scratch.stat().st_ino],
        "token": marker,
    }), encoding="utf-8")
    return scratch


def _start(attempt, source, final, copy=shutil.copy2):
    assert attempt is not None
    admission = MoveCopyAdmission(str(source), str(final / source.name), str(final),
                                 retirement_journal.source_tree_witness(str(source)), final.stat())
    assert attempt.prepare(("fixture",), admission, copy, admission.stage_is_current) is None


def test_automatic_copy_preparation_retains_exact_scope_until_cleanup(tmp_path):
    final, stage = (tmp_path / name for name in ("final", "stage"))
    source, destination = stage / "folder" / "payload", final / "folder" / "payload"
    source.parent.mkdir(parents=True)
    destination.parent.mkdir(parents=True)
    source.write_bytes(b"selected payload")
    file_id = ModelFile.build_file_id("folder", "pair")
    binding = MoveBinding(2, 4, str(final), str(stage))
    witness = source.stat()
    remote = (witness.st_size, witness.st_mtime_ns)
    ownership = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))
    trace = []

    def run_unlocked(operation):
        return operation()

    def fail_copy():
        raise OSError("copy failed")

    try:
        ownership.configure(str(tmp_path / "settings.cfg"), {"pair": (str(final), str(stage))})
        attempt = ownership.root_attempt("pair", file_id)
        owner = AutomaticCopyPlacement("folder", True, binding, attempt, remote, run_unlocked,
                                       lambda *event: trace.append(event))
        assert owner.directory_recovery_attempt() is attempt
        assert owner.private_copy_root(str(source.parent), str(destination.parent), stat.S_IFDIR) == str(final)
        assert owner.private_copy_root(str(source), str(destination), stat.S_IFREG) == str(destination.parent)
        assert owner.private_copy_root(str(source.parent), str(destination.parent), stat.S_IFREG) is None
        assert owner.private_copy_root(str(source), str(final / "other" / source.name), stat.S_IFREG) is None
        (stage / "folder" / "alias").symlink_to(source.parent, target_is_directory=True)
        assert owner.private_copy_root(str(source.parent / "alias" / source.name),
                                       str(destination.parent / "alias" / destination.name), stat.S_IFREG) is None

        admission = MoveCopyAdmission(str(source), str(destination), str(destination.parent),
                                      retirement_journal.source_tree_witness(str(source)), destination.parent.stat())
        assert owner.prepare_copy(admission, shutil.copy2) is None
        _wait(lambda: ownership.take_root_ready_signal("pair", file_id))
        assert ownership.has_current_root("pair", file_id, binding, remote)
        assert owner.owns_prepared_copy(str(source), str(destination))
        assert not owner.owns_prepared_copy(str(source), str(destination.with_name("other")))
        assert owner.verify_prepared_copy() and owner.active_scratch_directory()
        owner.bind_prepared_source(admission.stage_is_current)
        assert owner.prepared_source_current()
        replacement = source.with_name("replacement")
        replacement.write_bytes(b"new Stage custody")
        replacement.replace(source)
        assert not owner.prepared_source_current()
        owner.finish_prepared_copy()
        assert owner.prepared_source_current is None
        _wait(lambda: not owner.owns_prepared_copy(str(source), str(destination)))
        assert source.read_bytes() == b"new Stage custody" and not destination.exists()

        assert owner.copy_private(lambda: "private bytes") == "private bytes"
        with pytest.raises(OSError, match="copy failed"):
            owner.copy_private(fail_copy)
        assert [(phase, outcome) for phase, outcome, _, _ in trace] == [
            ("copy_yield", "started"), ("copy_reacquired", "ready"),
            ("copy_yield", "started"), ("copy_reacquired", "failed"),
        ]
    finally:
        ownership.close()


def test_regular_preparation_fences_only_the_selected_root_until_discard(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    source, destination = stage / "payload", final / "payload"
    source.write_bytes(b"selected payload")
    target = ModelFile.build_file_id(source.name, "pair")
    binding = MoveBinding(2, 4, str(final), str(stage))
    remote = (source.stat().st_size, source.stat().st_mtime_ns)
    ownership = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))
    try:
        ownership.configure(str(tmp_path / "settings.cfg"), {"pair": (str(final), str(stage))})
        owner = AutomaticCopyPlacement(source.name, False, binding, ownership.root_attempt("pair", target),
                                       remote, lambda operation: operation(), lambda *args: None)
        assert owner.private_copy_root(str(source), str(destination), stat.S_IFREG) == str(final)
        assert owner.private_copy_root(str(source), str(destination), stat.S_IFDIR) is None
        assert owner.private_copy_root(str(source), str(final / "other"), stat.S_IFREG) is None
        assert owner.private_copy_root(str(source / "leaf"), str(destination / "leaf"), stat.S_IFREG) is None
        admission = MoveCopyAdmission(str(source), str(destination), str(final),
                                      retirement_journal.source_tree_witness(str(source)), final.stat())
        assert owner.prepare_copy(admission, shutil.copy2) is None
        _wait(lambda: ownership.take_root_ready_signal("pair", target))
        assert ownership.owns_regular("pair", target)
        assert not ownership.owns_regular("other", target)
        assert not ownership.owns_regular("pair", ModelFile.build_file_id("other", "pair"))
        ownership.discard(target)
        _wait(lambda: not ownership.owns_regular("pair", target))
        assert source.read_bytes() == b"selected payload" and not destination.exists()
    finally:
        ownership.close()


def test_recovers_legacy_and_both_scoped_ticket_namespaces(tmp_path):
    config, first, second = (tmp_path / name for name in ("config", "first", "second"))
    for path in (config, first, second):
        path.mkdir()
    primary_parent, child_parent = second / "primary", second / "child"
    primary_parent.mkdir()
    child_parent.mkdir()
    legacy = _write_old_ticket(config, first)
    primary = _write_old_ticket(config, primary_parent, ["second"])
    child = _write_old_ticket(config, child_parent, ["second", "child"])
    unrelated = second / legacy.name
    unrelated.mkdir()
    (unrelated / "payload").write_bytes(b"independent bytes")

    ownership = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))
    try:
        ownership.configure(str(config / "settings.cfg"), {
            "first": (str(first), None), "second": (str(second), None),
        })
        _wait(lambda: not any(_ticket_path(config, scope).exists()
                              for scope in (None, ["second"], ["second", "child"])))
        assert not any(path.exists() for path in (legacy, primary, child))
        assert (unrelated / "payload").read_bytes() == b"independent bytes"
    finally:
        ownership.close()


def test_held_legacy_lease_defers_only_its_matching_pair(tmp_path):
    config, first, second = (tmp_path / name for name in ("config", "first", "second"))
    for path in (config, first, second):
        path.mkdir()
    source = tmp_path / "stage.bin"
    source.write_bytes(b"complete fixture bytes")
    entered, release = Event(), Event()
    legacy = PrivateMoveCopy(str(config), lambda: None, lambda _: False)
    ownership = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))

    def held_copy(src, dst):
        entered.set()
        assert release.wait(5)
        return shutil.copy2(src, dst)

    first_id = ModelFile.build_file_id("folder/complete.bin", "first")
    second_id = ModelFile.build_file_id("folder/complete.bin", "second")
    try:
        assert legacy.request(first_id, ("historic",), str(source), source.stat(), str(first), held_copy) is None
        assert entered.wait(3)
        ownership.configure(str(config / "settings.cfg"), {
            "first": (str(first), None), "second": (str(second), None),
        })
        blocked = ownership.root_attempt("first", first_id)
        peer = ownership.root_attempt("second", second_id)
        _start(blocked, source, first)
        _wait(lambda: not blocked.owns(()))
        assert not _ticket_path(config, ["first"]).exists()
        _start(peer, source, second)
        _wait(lambda: ownership.take_root_ready_signal("second", second_id))
        assert peer.verify_ready()
        assert legacy.owns_target(first_id)
        assert _ticket_path(config).exists() and _ticket_path(config, ["second"]).exists()
    finally:
        release.set()
        legacy.close()
        ownership.close()


def test_path_refresh_revokes_only_changed_pair_attempts(tmp_path):
    config, first, second, stage = (tmp_path / name for name in ("config", "first", "second", "stage"))
    for path in (config, first, second, stage):
        path.mkdir()
    source = stage / "payload"
    source.write_bytes(b"verified staging bytes")
    first_id = ModelFile.build_file_id("folder/leaf", "first")
    peer_id = ModelFile.build_file_id("folder/leaf", "second")
    ownership = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))
    entered, release, unexpected = Event(), Event(), Event()

    def held_copy(src, dst):
        entered.set()
        assert release.wait(5)
        return shutil.copy2(src, dst)

    def unexpected_copy(src, dst):
        unexpected.set()
        return shutil.copy2(src, dst)

    settings = str(config / "settings.cfg")
    first_paths = str(first), str(stage)
    second_paths = str(second), str(stage)
    try:
        ownership.configure(settings, {"first": first_paths, "second": second_paths})
        attempt = ownership.root_attempt("first", first_id)
        peer = ownership.root_attempt("second", peer_id)
        _start(attempt, source, first, held_copy)
        assert entered.wait(3)
        _start(peer, source, second)
        _wait(lambda: ownership.take_root_ready_signal("second", peer_id))

        ownership.configure(settings, {"second": second_paths})
        assert ownership.root_attempt("first", first_id) is None
        assert not attempt.owns(()) and peer.verify_ready()
        release.set()
        _wait(lambda: not _ticket_path(config, ["first"]).exists())

        ownership.configure(settings, {"first": first_paths, "second": second_paths})
        _start(attempt, source, first, unexpected_copy)
        assert not attempt.owns(()) and peer.verify_ready()
        assert not _ticket_path(config, ["first"]).exists()
        replacement = ownership.root_attempt("first", first_id)
        _start(replacement, source, first)
        _wait(lambda: ownership.take_root_ready_signal("first", first_id))
        assert replacement.verify_ready() and not unexpected.is_set()
        replacement.discard()
        _wait(lambda: not _ticket_path(config, ["first"]).exists())
        assert source.read_bytes() == b"verified staging bytes"
        assert not list(first.iterdir())
    finally:
        release.set()
        ownership.close()
