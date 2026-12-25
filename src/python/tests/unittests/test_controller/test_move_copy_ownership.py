"""Exercise copy ownership through real Linux leases and preparation workers."""

import errno
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import stat
from threading import Event
import tempfile
import time

import pytest

from controller import retirement_journal
from controller.move_copy_ownership import AutomaticCopyPlacement, MoveCopyAdmission, MoveCopyOwnership
from controller.placement_completion import MoveBinding
from controller.placement_publication import publish_staging_no_replace
from controller.placement_strategy import MovePublicationDeferred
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


def _substitute_workspace(config, parent, scope):
    # Recreate the same names, marker and contents on the same filesystem.
    # Both original directory identities are still allocated elsewhere.
    scratch = _write_old_ticket(config, parent, scope)
    saved = parent.with_name(parent.name + "-original")
    parent.rename(saved)
    shutil.copytree(saved, parent)
    ticket = _ticket_path(config, scope)
    state = json.loads(ticket.read_bytes())
    assert state["parent_id"] != [parent.stat().st_dev, parent.stat().st_ino]
    assert state["directory_id"] != [scratch.stat().st_dev, scratch.stat().st_ino]
    assert (scratch / "lease").read_text() == state["token"]
    return ticket, scratch, saved / scratch.name


@pytest.mark.skipif(not os.path.isdir("/dev/shm"), reason="requires distinct filesystems")
@pytest.mark.parametrize("role,direct", [
    ("legacy", False), ("legacy", True), ("primary", False), ("additional", False),
])
def test_failed_recovery_does_not_strand_disjoint_cross_device_root(tmp_path, role, direct, caplog):
    config, final = tmp_path / "config", tmp_path / "final"
    previous = final if direct else final / "existing"
    previous.mkdir(parents=True)
    config.mkdir()
    scope = {"legacy": None, "primary": ["pair"], "additional": ["pair", "child"]}[role]
    ticket, scratch, original = _substitute_workspace(config, previous, scope)
    retained = {file: file.read_bytes() for file in (
        ticket, scratch / "payload", scratch / "lease", original / "payload", original / "lease",
    )}
    recovered = Event()
    ownership = MoveCopyOwnership(recovered.set, lambda _: False, logging.getLogger(__name__))
    with tempfile.TemporaryDirectory(dir="/dev/shm") as directory:
        stage = Path(directory)
        assert stage.stat().st_dev != final.stat().st_dev
        try:
            ownership.configure(str(config / "settings.cfg"), {"pair": (str(final), str(stage))})
            assert recovered.wait(3)
            for name in ("next.bin", "next-folder"):
                source, destination = stage / name, final / name
                folder = name == "next-folder"
                if folder:
                    source.mkdir()
                (source / "leaf" if folder else source).write_bytes(b"other download")
                key = ModelFile.build_file_id(name, "pair")
                binding = MoveBinding(2, 4, str(final), str(stage))
                receipt = (source.stat().st_size, source.stat().st_mtime_ns)

                def placement():
                    attempt = ownership.root_attempt("pair", key)
                    assert attempt is not None and attempt.available()
                    return AutomaticCopyPlacement(name, folder, binding, attempt, receipt, None, lambda *_: None)

                with pytest.raises(MovePublicationDeferred):
                    publish_staging_no_replace(str(source), str(destination), copy_placement=placement())
                _wait(lambda: ownership.take_root_ready_signal("pair", key))
                assert ownership.has_current_root("pair", key, binding, receipt)
                assert ownership.owns_regular("pair", key)
                assert placement().verify_prepared_copy()
                publish_staging_no_replace(str(source), str(destination), copy_placement=placement())
                _wait(lambda: not ownership.owns_regular("pair", key))
                assert (destination / "leaf" if folder else destination).read_bytes() == b"other download"
                assert not source.exists()
                assert list(config.glob("*.json")) == [ticket]
        finally:
            ownership.close()
    assert {file: file.read_bytes() for file in retained} == retained
    assert "parent_changed" in caplog.text and role in caplog.text
    assert str(previous) not in caplog.text and scratch.name not in caplog.text
    assert "a" * 32 not in caplog.text


@pytest.mark.parametrize("risk", [
    "held_lease", "unreadable_ticket", "replaced_ticket", "mount", "alias", "overlap", "case_alias",
    "source_inside", "unknown_layout", "marker_changed", "symlink_parent", "changed_device", "ambiguous_root",
])
def test_unresolved_legacy_copy_never_admits_unproved_separation(tmp_path, risk, monkeypatch):
    from controller import private_move_copy

    config, final, stage = (tmp_path / name for name in ("config", "final", "stage"))
    for root in (config, final, stage):
        root.mkdir()
    folder = final / "existing"
    folder.mkdir()
    ticket = _ticket_path(config)
    if risk == "marker_changed":
        scratch = _write_old_ticket(config, folder)
        (scratch / "lease").write_bytes(b"wrong marker")
    else:
        ticket, scratch, _ = _substitute_workspace(config, folder, None)
    if risk == "unreadable_ticket":
        ticket.write_bytes(b"{}")
    if risk == "changed_device":
        content = json.loads(ticket.read_bytes())
        content["parent_id"][0] += 1
        ticket.write_text(json.dumps(content))
    ready, copied = Event(), Event()
    ownership = MoveCopyOwnership(ready.set, lambda path: risk == "mount" and path == str(folder),
                                  logging.getLogger(__name__))
    lease = None
    try:
        pairs = {"pair": (str(final), str(stage))}
        if risk == "ambiguous_root":
            pairs["nested"] = str(folder), str(stage)
        ownership.configure(str(config / "settings.cfg"), pairs)
        if risk != "unreadable_ticket":
            assert ready.wait(3)
        if risk == "held_lease":
            lease = PrivateMoveCopy(str(config), lambda: None, lambda _: False)._lease()
            assert lease is not None
        if risk == "replaced_ticket":
            content = json.loads(ticket.read_bytes())
            content["token"] = "b" * 32
            ticket.write_text(json.dumps(content))
        if risk == "unknown_layout":
            monkeypatch.setattr(private_move_copy, "linux_mountinfo_roots", lambda: [])
        if risk in ("alias", "symlink_parent"):
            (final / "alias").symlink_to(folder, target_is_directory=True)
            final = final / "alias"
            if risk == "alias":
                (folder / "sub").mkdir()
                final = final / "sub"
        name = {"overlap": "existing", "case_alias": "Existing"}.get(risk, "other")
        source = scratch / "payload" if risk == "source_inside" else stage / name
        if risk != "source_inside":
            source.write_bytes(b"disjoint source")
        before = {path: path.read_bytes() for path in (ticket, scratch / "lease", scratch / "payload", source)}
        target = ModelFile.build_file_id(name, "pair")
        attempt = ownership.root_attempt("pair", target)
        _start(attempt, source, final, lambda *args: copied.set())
        _wait(lambda: not attempt.owns(()))
        assert not copied.is_set() and not attempt.verify_ready()
        if risk == "symlink_parent":
            assert ownership.take_root_ready_signal("pair", target)
            with pytest.raises(OSError) as failure:
                _start(attempt, source, final)
            assert failure.value.errno in (errno.ENOTDIR, errno.ELOOP)
        else:
            assert not ownership.take_root_ready_signal("pair", target)
        assert not _ticket_path(config, ["pair"]).exists()
        assert {path: path.read_bytes() for path in before} == before
    finally:
        if lease is not None:
            os.close(lease)
        ownership.close()


def test_failed_copy_reports_its_original_error_before_routing_new_attempts(tmp_path):
    config, final, stage = (tmp_path / name for name in ("config", "final", "stage"))
    for root in (config, final, stage):
        root.mkdir()
    source = stage / "selected"
    source.write_bytes(b"selected source")
    key = ModelFile.build_file_id(source.name, "pair")
    owner = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))

    def fail_copy(src, dst):
        private = Path(dst).parent.resolve()
        private.rename(final / "saved")
        private.mkdir()
        raise OSError("copy failed before publication")

    try:
        owner.configure(str(config / "settings.cfg"), {"pair": (str(final), str(stage))})
        _start(owner.root_attempt("pair", key), source, final, fail_copy)
        _wait(lambda: owner.take_root_ready_signal("pair", key))
        with pytest.raises(OSError, match="copy failed before publication"):
            _start(owner.root_attempt("pair", key), source, final)
        assert owner.root_attempt("pair", key).available()
        assert _ticket_path(config, ["pair"]).exists()
        assert source.read_bytes() == b"selected source"
        assert not (final / source.name).exists()
    finally:
        owner.close()


def test_live_failed_child_cleanup_retains_ticket_and_bounds_remaining_lane(tmp_path, caplog):
    config, final, stage = (tmp_path / name for name in ("config", "final", "stage"))
    for root in (config, final, stage):
        root.mkdir()
    payload = stage / "selected"
    payload.write_bytes(b"selected source")
    parent = final / "folder"
    parent.mkdir()
    child = ModelFile.build_file_id("folder/selected", "pair")
    owner = MoveCopyOwnership(lambda: None, lambda _: False, logging.getLogger(__name__))
    entered, release = Event(), Event()

    def hold(src, dst):
        entered.set()
        assert release.wait(5)
        return shutil.copy2(src, dst)

    try:
        owner.configure(str(config / "settings.cfg"), {"pair": (str(final), str(stage))})
        first = owner.child_attempt("pair", "folder", child)
        _start(first, payload, parent)
        _wait(first.verify_ready)
        ticket = _ticket_path(config, ["pair"])
        private = Path(first.scratch_directory())
        saved = private.with_name("saved")
        private.rename(saved)
        shutil.copytree(saved, private)
        retained = {file: file.read_bytes() for file in (
            ticket, private / "lease", private / "payload", saved / "payload", payload,
        )}
        first.discard()
        _wait(lambda: not first.owns(()))
        assert not first.available()
        assert "directory_changed" in caplog.text
        other, waiting = stage / "other", stage / "waiting"
        other.write_bytes(b"next root")
        waiting.write_bytes(b"another root")
        other_id, waiting_id = (ModelFile.build_file_id(file.name, "pair") for file in (other, waiting))
        peer = owner.root_attempt("pair", other_id)
        _start(peer, other, final, hold)
        assert entered.wait(3)
        deferred = owner.root_attempt("pair", waiting_id)
        _start(deferred, waiting, final)
        assert not deferred.owns(())
        assert set(config.glob("*.json")) == {ticket, _ticket_path(config, ["pair", "child"])}
        release.set()
        _wait(lambda: owner.take_root_ready_signal("pair", other_id))
        assert peer.verify_ready()
        peer.discard()
        _wait(lambda: not peer.owns(()))
        _start(deferred, waiting, final)
        _wait(lambda: owner.take_root_ready_signal("pair", waiting_id))
        assert deferred.verify_ready()
        assert {file: file.read_bytes() for file in retained} == retained
    finally:
        release.set()
        owner.close()
