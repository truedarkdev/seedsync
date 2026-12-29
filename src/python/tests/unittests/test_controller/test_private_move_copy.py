import errno
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from threading import Event
import time

import pytest

from controller.private_move_copy import ChildCopyReservations, PrivateMoveCopy
from system import SystemScanner


pytestmark = pytest.mark.skipif(not PrivateMoveCopy.supported(), reason="requires Linux descriptor and lease support")


def test_directory_and_child_copy_reservations_cannot_overlap(tmp_path):
    reservations = ChildCopyReservations()
    stage = tmp_path / "stage"
    final = tmp_path / "final"
    directory = (str(stage / "folder"), str(final / "folder"))
    leaf = (str(stage / "folder" / "payload"), str(final / "folder" / "payload"))
    peer = (str(stage / "other"), str(final / "other"))
    assert reservations.acquire(frozenset(), leaf, False)
    assert not reservations.acquire(frozenset(), directory, True)
    assert reservations.acquire(frozenset(), peer, True)
    reservations.release(frozenset(), leaf)
    assert reservations.acquire(frozenset(), directory, True)
    assert not reservations.acquire(frozenset(), leaf, False)


def wait_for(predicate, seconds=4):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    pytest.fail("private copy did not reach the expected state")


def test_recovery_check_waits_and_wakes_on_existing_placement_lane(tmp_path):
    entered, release = Event(), Event()
    lane = PrivateMoveCopy(str(tmp_path), lambda: None, lambda _: False)

    def held_native():
        entered.set()
        assert release.wait(2)

    try:
        native = lane.run_native_child("another-file", held_native)
        assert native is not None and entered.wait(1)
        assert lane.check_placement_read("recovery", ("current binding",), lambda _: None) is None
        assert not lane.take_ready_signal("recovery")
        release.set()
        native.result(timeout=1)
        assert wait_for(lambda: lane.take_ready_signal("recovery"))
        assert not lane.take_ready_signal("recovery")
        assert lane.check_placement_read("recovery", ("current binding",), lambda _: None) is None
        assert wait_for(lambda: lane.take_ready_signal("recovery"))
        assert lane.check_placement_read("different recovery", (), lambda _: None) is None
        verified = lane.check_placement_read("recovery", ("current binding",), lambda _: None)
        assert verified is not None and verified.result(timeout=0) is None
    finally:
        release.set()
        lane.close()


def test_discarded_recovery_signals_running_worker_and_releases_lane(tmp_path):
    entered, release, cancelled = Event(), Event(), Event()
    lane = PrivateMoveCopy(str(tmp_path), lambda: None, lambda _: False)

    def held_read(is_cancelled):
        entered.set()
        assert release.wait(2)
        if is_cancelled():
            cancelled.set()

    try:
        assert lane.check_placement_read("first", (), held_read) is None
        assert entered.wait(1)
        lane.discard("first")
        release.set()
        assert cancelled.wait(1)
        assert wait_for(lane.idle)
        assert lane.check_placement_read("next", (), lambda _: None) is None
        assert wait_for(lambda: lane.take_ready_signal("next"))
    finally:
        release.set()
        lane.close()


@pytest.fixture
def layout(tmp_path):
    source, final, config = (tmp_path / name for name in ("source", "final", "config"))
    for path in (source, final, config):
        path.mkdir()
    (source / "payload").write_bytes(b"complete source")
    user = final / ".seedsync-publish-not-private"
    user.mkdir()
    (user / "data").write_bytes(b"existing user data")
    return source, final, config, user


@pytest.mark.parametrize("cancelled_by", ["stop", "changed_source", "shutdown"])
def test_inflight_private_copy_is_bounded_hidden_and_discarded(layout, cancelled_by):
    source, final, config, user = layout
    started, release = Event(), Event()
    owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)

    def blocked_copy(src, dst):
        started.set()
        assert release.wait(4)
        return shutil.copy2(src, dst, follow_symlinks=False)

    def request(target="one", token="first"):
        return owner.request(target, (token,), str(source), source.stat(), str(final), blocked_copy)

    try:
        assert request() is None and started.wait(3)
        assert request() is None and request("other") is None
        assert owner.owns_target("one", ("first",), preparing=True)
        assert not owner.owns_target("one", ("changed",), preparing=True)
        assert not owner.owns_target("other", ("first",), preparing=True)
        assert len(list(final.glob("*.lftp-pget-status"))) == 1
        assert [row.name for row in SystemScanner(str(final)).scan()] == [user.name]
        if cancelled_by == "stop":
            owner.discard("one")
        elif cancelled_by == "changed_source":
            (source / "payload").write_bytes(b"changed source")
            assert request(token="changed") is None
        else:
            start = time.monotonic()
            owner.close()
            assert time.monotonic() - start < 1 and not release.is_set()
        assert not owner.owns_target("one", ("first",), preparing=True)
        release.set()
        wait_for(lambda: not owner.owns_target("one"))
        assert not owner.take_ready_signal("one")
        assert sorted(path.name for path in final.iterdir()) == [user.name]
        assert (user / "data").read_bytes() == b"existing user data"
        assert (source / "payload").read_bytes() == (b"changed source" if cancelled_by == "changed_source" else b"complete source")
    finally:
        release.set()
        owner.close()


def test_copy_errors_are_reported_once_and_leave_owned_cleanup(layout):
    source, final, config, user = layout
    owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)
    entered, release = Event(), Event()

    def failure(src, dst):
        entered.set()
        assert release.wait(3)
        Path(dst).write_bytes(b"partial bytes")
        raise OSError(errno.ENOSPC, "synthetic full filesystem")

    def request(target):
        return owner.request(target, (target,), str(source), source.stat(), str(final), failure,
                             publication_source=(target,))

    try:
        assert request("one") is None
        assert entered.wait(2) and owner.owns_target("one", ("one",), preparing=True)
        release.set()
        wait_for(lambda: owner.take_ready_signal("one"))
        assert not owner.owns_target("one", ("one",), preparing=True)
        assert not owner.take_ready_signal("one")
        assert not list(final.glob("*.lftp-pget-status"))
        release.clear()
        entered.clear()
        assert request("two") is None
        assert entered.wait(2)
        assert owner.preparing_peer("one") is None
        assert owner.preparing_peer("two") is None
        assert owner.preparing_peer("three") == ("two",)
        release.set()
        wait_for(lambda: owner.take_ready_signal("two"))
        assert owner.preparing_peer("three") is None
        for target in ("one", "two"):
            with pytest.raises(OSError):
                request(target)
        wait_for(lambda: not owner.owns_target("one"))
        assert not list(final.glob("*.lftp-pget-status"))
        assert (source / "payload").read_bytes() == b"complete source"
        assert (user / "data").read_bytes() == b"existing user data"
    finally:
        release.set()
        owner.close()


def test_anchored_child_preparations_reserve_the_physical_leaf_across_pairs(layout):
    stage, final, config, _ = layout
    (stage / "sibling").write_bytes(b"disjoint source")
    reservations = ChildCopyReservations()
    owners = [PrivateMoveCopy(str(config), lambda: None, lambda _: False,
                              scope_key=pair, child_reservations=reservations)
              for pair in ("one", "alias", "other")]
    entered, release, alias_entered = Event(), Event(), Event()
    source_parent = os.open(stage, os.O_RDONLY | os.O_DIRECTORY)
    final_parent = os.open(final, os.O_RDONLY | os.O_DIRECTORY)

    def request(owner, target, leaf, copy):
        source = f"/proc/self/fd/{source_parent}/{leaf}"
        return owner.request(
            target, (target,), source, os.stat(source), str(final), copy,
            child_parents=(source_parent, final_parent), destination_parent=os.fstat(final_parent),
        )

    def hold(source, destination):
        entered.set()
        assert release.wait(5)
        return shutil.copy2(source, destination)

    def copy_alias(source, destination):
        alias_entered.set()
        return shutil.copy2(source, destination)

    try:
        assert request(owners[0], "one", "payload", hold) is None
        assert entered.wait(3)
        assert request(owners[1], "alias", "payload", copy_alias) is None
        wait_for(lambda: not owners[1].owns_target("alias"))
        assert not alias_entered.is_set()
        assert request(owners[2], "other", "sibling", shutil.copy2) is None
        wait_for(lambda: owners[2].take_ready_signal("other"))
        assert not release.is_set()
        owners[0].discard("one")
        release.set()
        wait_for(lambda: not owners[0].owns_target("one"))
        assert request(owners[1], "alias", "payload", copy_alias) is None
        assert alias_entered.wait(3)
        wait_for(lambda: owners[1].take_ready_signal("alias"))
        assert (stage / "payload").read_bytes() == b"complete source"
        assert not (final / "payload").exists()
    finally:
        release.set()
        os.close(source_parent)
        os.close(final_parent)
        for owner in owners:
            owner.close()


@pytest.mark.parametrize("crash_state", ["ready", "empty_without_marker", "populated_without_marker", "substituted",
                                         "reconfigured", "before_ticket", "published_pending_sync", "published_verifying",
                                         "reservation", "reservation_data", "reservation_link", "reservation_peer",
                                         "reservation_permissions", "reservation_other"])
def test_restart_removes_only_the_durable_owned_directory(layout, crash_state):
    source, final, config, user = layout
    child = r'''
from threading import Event
import os, shutil, sys, time
from controller.placement_manifest import verify_published_tree
from controller.private_move_copy import PrivateMoveCopy
config, source, final, crash_boundary = sys.argv[1:]
owner = PrivateMoveCopy(config, lambda: None, lambda _: False)
if crash_boundary == "before_ticket":
    owner._write_ticket = lambda _: os._exit(25)
owner.request("one", ("first",), source, os.stat(source), final, shutil.copy2)
for _ in range(300):
    if owner.take_ready_signal("one"):
        if crash_boundary in {"published_pending_sync", "published_verifying"}:
            prepared = owner.request("one", ("first",), source, os.stat(source), final, shutil.copy2)
            published = os.path.join(final, "published")
            os.rename(prepared.path, published)
            expected = os.lstat(published)
            if crash_boundary == "published_verifying":
                scandir = os.scandir
                def scan(path):
                    if os.path.realpath(path) == published:
                        os._exit(26)
                    return scandir(path)
                os.scandir = scan
                owner.verify_publication("one", lambda descriptor: verify_published_tree(
                    f"/proc/self/fd/{descriptor}/published", expected, prepared.manifest, prepared.tree_identity))
            else:
                owner.verify_publication("one", lambda descriptor: os._exit(26))
            time.sleep(3)
            raise RuntimeError("crash fixture never entered post-publication work")
        if crash_boundary not in {"ready", "reconfigured"}:
            native_rmdir = os.rmdir
            def rmdir(path, *, dir_fd=None):
                if path.endswith(".lftp-pget-status"):
                    os._exit(24)
                native_rmdir(path, dir_fd=dir_fd)
            os.rmdir = rmdir
            owner.discard("one")
            time.sleep(3)
            raise RuntimeError("crash fixture never entered private cleanup")
        os._exit(23)
    time.sleep(.01)
raise RuntimeError("crash fixture never prepared its payload")
'''
    app_root = Path(__file__).resolve().parents[3]
    env = dict(os.environ, PYTHONPATH=str(app_root))
    process = subprocess.run([sys.executable, "-B", "-c", child, str(config), str(source), str(final), crash_state],
                             cwd=app_root, env=env, capture_output=True, timeout=8)
    published = crash_state in {"published_pending_sync", "published_verifying"}
    expected_exit = 26 if published else {"ready": 23, "reconfigured": 23, "before_ticket": 25}.get(crash_state, 24)
    assert process.returncode == expected_exit, process.stderr
    ticket_file = config / ".seedsync-prepared-copy.json"
    if crash_state == "before_ticket":
        retained, = final.glob("*.lftp-pget-status")
        assert not ticket_file.exists() and [entry.name for entry in retained.iterdir()] == ["lease"]
        assert [row.name for row in SystemScanner(str(final)).scan()] == [user.name]
        owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)
        owner.recover({str(final)})
        assert owner.available() and retained.exists()
        return
    ticket = json.loads(ticket_file.read_bytes())
    retained = final / ticket["name"]
    if crash_state in {"ready", "reconfigured"}:
        assert (retained / "payload/payload").read_bytes() == b"complete source"
    elif published:
        assert [entry.name for entry in retained.iterdir()] == ["lease"]
        assert (final / "published/payload").read_bytes() == b"complete source"
    else:
        assert list(retained.iterdir()) == []
        if crash_state == "populated_without_marker":
            (retained / "new-user-data").write_bytes(b"not owned by the copy")
        elif crash_state.startswith("reservation"):
            reservation = retained / ".seedsync-publish-a1_23456"
            if crash_state == "reservation_link":
                reservation.symlink_to(user, target_is_directory=True)
            elif crash_state == "reservation_other":
                (retained / "other").mkdir(mode=0o700)
            else:
                reservation.mkdir(mode=0o700)
                if crash_state == "reservation_data":
                    (reservation / "data").write_bytes(b"keep")
                elif crash_state == "reservation_peer":
                    (retained / "another").mkdir()
                elif crash_state == "reservation_permissions":
                    reservation.chmod(0o755)
        elif crash_state == "substituted":
            retained.rename(final / "other-private-directory.lftp-pget-status")
            retained.mkdir()
    visible = sorted([user.name, "published"]) if published else [user.name]
    assert sorted(row.name for row in SystemScanner(str(final)).scan()) == visible
    finished = Event()
    owner = PrivateMoveCopy(str(config), finished.set, lambda _: False)
    try:
        if crash_state == "reconfigured":
            with pytest.raises(OSError, match="parent no longer configured"):
                owner.recover({str(final.parent / "different-final")})
            assert not owner.available() and ticket_file.exists()
            assert (retained / "payload/payload").read_bytes() == b"complete source"
            return
        owner.recover({str(final)})
        assert finished.wait(2)
        if published or crash_state in {"ready", "empty_without_marker", "reservation"}:
            assert owner.available()
            assert not ticket_file.exists() and not retained.exists()
            assert sorted(path.name for path in final.iterdir()) == visible
            if published:
                assert (final / "published/payload").read_bytes() == b"complete source"
        else:
            assert not owner.available()
            assert ticket_file.exists() and retained.exists()
            if crash_state.startswith("reservation"):
                if crash_state == "reservation_other":
                    assert (retained / "other").is_dir()
                else:
                    assert reservation.exists()
                if crash_state == "reservation_data":
                    assert (reservation / "data").read_bytes() == b"keep"
                if crash_state == "reservation_link":
                    assert reservation.is_symlink()
            elif crash_state == "populated_without_marker":
                assert (retained / "new-user-data").read_bytes() == b"not owned by the copy"
            else:
                assert (final / "other-private-directory.lftp-pget-status").exists()
        assert (source / "payload").read_bytes() == b"complete source"
        assert (user / "data").read_bytes() == b"existing user data"
    finally:
        owner.close()


def test_live_cleanup_finishes_empty_reservation_and_accepts_next_copy(layout):
    source, final, config, user = layout
    owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)

    def request(name):
        return owner.request(name, (name,), str(source), source.stat(), str(final), shutil.copy2)

    try:
        prepared = wait_for(lambda: request("first"))
        private = Path(prepared.path).parent
        (private / ".seedsync-publish-qw12_345").mkdir(mode=0o700)
        owner.discard("first")
        wait_for(owner.idle)
        assert not private.exists()
        assert wait_for(lambda: request("second"))
        owner.discard("second")
        wait_for(owner.idle)
        assert list(final.iterdir()) == [user]
        assert (source / "payload").read_bytes() == b"complete source"
    finally:
        owner.close()


@pytest.mark.parametrize("operation", ["discard", "sweep", "restart", "shutdown"])
def test_failed_cleanup_launch_preserves_ticket_and_can_retry(layout, monkeypatch, operation):
    source, final, config, user = layout
    owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)
    def request(name):
        return owner.request(name, (name,), str(source), source.stat(), str(final), shutil.copy2)

    wait_for(lambda: request("one"))
    assert owner.recovery_parent() == str(final)
    from threading import Thread
    start = Thread.start
    failures = []

    def fail_cleanup(thread):
        if thread.name != "SeedSyncPrivateCopyCleanup":
            return start(thread)
        failures.append(thread)
        raise RuntimeError("cleanup worker unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(Thread, "start", fail_cleanup)
        if operation == "shutdown":
            owner.close()
        else:
            owner.discard("one")
        assert len(failures) == 1
        assert owner.recovery_parent() == str(final)
        if operation in ("restart", "shutdown"):
            if operation == "restart":
                owner.close()
            owner = PrivateMoveCopy(str(config), lambda: None, lambda _: False)
            owner.recover({str(final)})
            assert len(failures) >= 2
            assert owner.recovery_pending()
    try:
        if operation == "discard":
            assert request("two") is None
        elif operation == "sweep":
            owner.drop_unowned(set())
        else:
            owner.recover({str(final)})
        wait_for(lambda: not owner.recovery_pending())
        assert owner.idle()
        wait_for(lambda: request("two"))
        owner.discard("two")
        wait_for(lambda: not owner.recovery_pending())
        assert list(final.iterdir()) == [user]
        assert (user / "data").read_bytes() == b"existing user data"
        assert (source / "payload").read_bytes() == b"complete source"
    finally:
        owner.close()
