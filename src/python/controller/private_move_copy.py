"""One disposable destination-side directory copy owned by the controller."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from typing import AbstractSet, Any, Callable, Literal, Optional, TypeVar, cast
import errno
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import stat
import tempfile

from .placement_manifest import TreeManifest, publication_tree_identity, publication_tree_manifest
from .storage_geometry import backing_directory, linux_mountinfo_roots, path_contains

try:
    import fcntl
except ImportError:
    fcntl = None


_PREFIX = ".seedsync-publish-"
# SystemScanner already excludes this suffix in both the manifest and tree.
_SUFFIX = ".lftp-pget-status"
_TEMPORARY = re.compile(r"\.seedsync-publish-[a-z0-9_]{8}\.lftp-pget-status")
_RESERVATION = re.compile(r"\.seedsync-publish-[a-z0-9_]{8}")
_TOKEN = re.compile(r"[0-9a-f]{32}")
_DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
_READ_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
_LOGGER = logging.getLogger(__name__)
PhysicalLeaf = tuple[int, int, str]
_ChildResult = TypeVar("_ChildResult")


def _identity(fd: int) -> list[int]:
    result = os.fstat(fd)
    return [result.st_dev, result.st_ino]


def _remove_empty_reservation(directory: int, owner: os.stat_result, *, leased: bool) -> None:
    """Finish the one empty fallback reservation inside a ticket-bound workspace."""
    with os.scandir(directory) as entries:
        children = (entry.name for entry in entries if not leased or entry.name != "lease")
        name = next(children, None)
        if name is None:
            return
        if next(children, None) is not None or not _RESERVATION.fullmatch(name):
            raise OSError(errno.EAGAIN, "unexpected private copy entries")
    if stat.S_IMODE(owner.st_mode) != 0o700:
        raise OSError(errno.EAGAIN, "private copy permissions changed")
    # ScratchEntry._claim may be interrupted after publishing its payload.
    # An empty reservation is the only supported nested entry. Never recurse.
    fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=directory)
    try:
        opened = os.fstat(fd)
        if (opened.st_uid != owner.st_uid or opened.st_dev != owner.st_dev
                or stat.S_IMODE(opened.st_mode) != 0o700):
            raise OSError(errno.EAGAIN, "private reservation identity changed")
        with os.scandir(fd) as entries:
            if next(entries, None) is not None:
                raise OSError(errno.EAGAIN, "private reservation is populated")
        if not os.path.samestat(opened, os.stat(name, dir_fd=directory, follow_symlinks=False)):
            raise OSError(errno.EAGAIN, "private reservation replaced")
        os.rmdir(name, dir_fd=directory)
    finally:
        os.close(fd)


class ChildCopyReservations:
    """Reserve physical leaves and prevent a directory copy from overlapping them."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._active: set[PhysicalLeaf] = set()
        self._paths: dict[tuple[str, str], bool] = {}

    def acquire(self, leaves: frozenset[PhysicalLeaf], paths: tuple[str, str], directory: bool) -> bool:
        with self._lock:
            if paths in self._paths or not self._active.isdisjoint(leaves):
                return False
            if any(os.path.commonpath((old_path, path)) in (old_path, path)
                   for old_paths, old_directory in self._paths.items() if old_directory or directory
                   for old_path in old_paths for path in paths):
                return False
            self._active.update(leaves)
            self._paths[paths] = directory
            return True

    def release(self, leaves: frozenset[PhysicalLeaf], paths: tuple[str, str]) -> None:
        with self._lock:
            self._active.difference_update(leaves)
            del self._paths[paths]


@dataclass
class _Copy:
    target: Optional[str]
    key: tuple[object, ...]
    ticket: Optional[dict] = None
    lease: Optional[int] = None
    publication_source: Optional[tuple[object, ...]] = None
    thread: Optional[Thread] = None
    ready: bool = False
    discard: bool = False
    notified: bool = False
    error: Optional[Exception] = None
    prepared: Optional[PreparedMoveCopy] = None
    final_verification: Future[bytes] | None = None
    leaves: frozenset[PhysicalLeaf] = frozenset()
    paths: Optional[tuple[str, str]] = None


@dataclass
class _FailedCopy:
    key: tuple[object, ...]
    error: Exception
    notified: bool = False


@dataclass(frozen=True)
class PreparedMoveCopy:
    """An owned payload and the manifest built before the worker reports ready."""

    path: str
    identity: os.stat_result
    manifest: TreeManifest
    tree_identity: bytes | None = None

    def is_current(self, path: Optional[str] = None) -> bool:
        info = os.lstat(self.path if path is None else path)
        expected = self.identity
        return (os.path.samestat(info, expected) and info.st_mode == expected.st_mode and
                info.st_size == expected.st_size and info.st_mtime_ns == expected.st_mtime_ns and
                info.st_ctime_ns == expected.st_ctime_ns)


@dataclass
class _PlacementRead:
    key: tuple[object, ...]
    future: Future[object] | None
    cancelled: Event
    notified: bool = False


class _ChangedWorkspace(OSError):
    """The recorded path still exists but its owner cannot be confirmed."""

    def __init__(self, part: Literal["parent", "directory"]) -> None:
        super().__init__(errno.EAGAIN, f"private copy {part} changed")
        self.reason = part + "_changed"


class PrivateMoveCopy:
    """Prepare private bytes only. The caller retains publication authority."""

    def __init__(self, config_dir: str, wake: Callable[[], None],
                 contains_mount: Callable[[str], bool], *,
                 scope_key: Optional[str] = None,
                 role: Literal["legacy", "primary", "additional"] = "legacy",
                 may_prepare: Optional[Callable[[str, str], bool]] = None,
                 child_reservations: Optional[ChildCopyReservations] = None) -> None:
        basename = ".seedsync-prepared-copy"
        if scope_key is not None:
            basename += "." + hashlib.sha256(scope_key.encode("utf-8")).hexdigest()
        self._record = Path(config_dir) / (basename + ".json")
        self._lease_path = Path(config_dir) / (basename + ".lock")
        self._wake = wake
        self._contains_mount = contains_mount
        self._may_prepare = may_prepare
        self._child_reservations = child_reservations
        self._lock = Lock()
        self._copy: Optional[_Copy] = None
        self._native_child: tuple[str, Thread] | None = None
        self._placement_read: _PlacementRead | None = None
        self._failures: dict[str, _FailedCopy] = {}
        self._closing = False
        self._cleanup_blocked = False
        self._role = role
        self._stale_ticket: dict[str, Any] | None = None

    @staticmethod
    def supported() -> bool:
        return (fcntl is not None and os.path.isdir("/proc/self/fd") and
                shutil.rmtree.avoids_symlink_attacks and hasattr(os, "O_NOFOLLOW"))

    def available(self) -> bool:
        with self._lock:
            return not self._closing and not self._cleanup_blocked

    def idle(self) -> bool:
        with self._lock:
            return (not self._closing and not self._cleanup_blocked and
                    self._copy is None and self._native_child is None and not self._failures)

    def attempted_targets(self) -> tuple[str, ...]:
        with self._lock:
            if self._native_child is not None:
                return (self._native_child[0],)
            target = self._copy.target if self._copy is not None else None
            return (*self._failures, target) if target is not None else tuple(self._failures)

    def run_native_child(self, target: str, operation: Callable[[], _ChildResult]) -> Future[_ChildResult] | None:
        """Return a future only once the bounded native placement slot starts work."""
        with self._lock:
            return self._run_native_child_locked(target, operation)

    def _run_native_child_locked(self, target: str, operation: Callable[[], _ChildResult]) -> Future[_ChildResult] | None:
        if self._closing or self._copy is not None or self._native_child is not None:
            return None
        future: Future[_ChildResult] = Future()

        def finish() -> None:
            try:
                future.set_result(operation())
            except BaseException as error:
                future.set_exception(error.with_traceback(None))
            finally:
                with self._lock:
                    self._native_child = None
                self._wake()

        thread = Thread(target=finish, daemon=True, name="SeedSyncNativeChild")
        self._native_child = target, thread
        try:
            thread.start()
        except (OSError, RuntimeError):
            self._native_child = None
            return None
        except BaseException:
            self._native_child = None
            raise
        return future

    def check_placement_read(
            self, target: str, binding: tuple[object, ...],
            read: Callable[[Callable[[], bool]], _ChildResult],
    ) -> Future[_ChildResult] | None:
        """Retain one matching result between serialized Controller turns."""
        key = (target, *binding)
        with self._lock:
            if self._closing:
                return None
            pending = self._placement_read
            if pending is not None:
                if pending.key[0] != target:
                    return None
                if pending.future is not None:
                    if not pending.future.done():
                        return None
                    if pending.key == key:
                        self._placement_read = None
                        return cast(Future[_ChildResult], pending.future)
                self._placement_read = None
            cancelled = Event()
            future = self._run_native_child_locked(target, lambda: read(cancelled.is_set))
            self._placement_read = _PlacementRead(key, cast(Future[object] | None, future), cancelled)
        return None

    def _cancel_placement_read_locked(self) -> None:
        if self._placement_read is not None:
            self._placement_read.cancelled.set()
            self._placement_read = None

    def _lease(self) -> Optional[int]:
        assert fcntl is not None
        fd = os.open(self._lease_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            value = os.fstat(fd)
            if not stat.S_ISREG(value.st_mode) or value.st_uid != os.geteuid() or value.st_nlink != 1:
                raise OSError(errno.EINVAL, "invalid private copy lease")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except BlockingIOError:
            os.close(fd)
            return None
        except BaseException:
            os.close(fd)
            raise

    def _read_ticket(self) -> Optional[dict[str, Any]]:
        try:
            fd = os.open(self._record, _READ_FLAGS)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1:
                raise OSError(errno.EINVAL, "invalid private copy ticket identity")
            raw = stream.read(4097)
        try:
            value = json.loads(raw)
            if (len(raw) > 4096 or set(value) != {"parent", "parent_id", "name", "directory_id", "token"} or
                    not isinstance(value["parent"], str) or not os.path.isabs(value["parent"]) or
                    _TEMPORARY.fullmatch(value["name"]) is None or _TOKEN.fullmatch(value["token"]) is None or
                    any(not isinstance(value[k], list) or len(value[k]) != 2 or
                        any(type(field) is not int or field < 0 for field in value[k]) for k in ("parent_id", "directory_id"))):
                raise ValueError("bad private copy ticket fields")
        except (ValueError, KeyError, TypeError) as error:
            raise OSError(errno.EINVAL, "invalid private copy ticket") from error
        return value

    def _write_ticket(self, ticket: dict) -> None:
        fd, scratch = tempfile.mkstemp(prefix=".seedsync-prepared-copy-", dir=self._record.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(json.dumps(ticket, separators=(",", ":")).encode())
                stream.flush()
                os.fsync(stream.fileno())
            os.link(scratch, self._record, follow_symlinks=False)
            directory = os.open(self._record.parent, _DIRECTORY_FLAGS)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            os.unlink(scratch)

    @staticmethod
    def _open_owned(ticket: dict) -> tuple[int, int]:
        parent = os.open(ticket["parent"], _DIRECTORY_FLAGS)
        try:
            if _identity(parent) != ticket["parent_id"]:
                raise _ChangedWorkspace("parent")
            child = os.open(ticket["name"], _DIRECTORY_FLAGS, dir_fd=parent)
            try:
                if os.fstat(child).st_uid != os.geteuid():
                    raise OSError(errno.EAGAIN, "private copy directory changed")
                if _identity(child) != ticket["directory_id"]:
                    raise _ChangedWorkspace("directory")
                marker = os.open("lease", _READ_FLAGS, dir_fd=child)
                with os.fdopen(marker, "rb") as stream:
                    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode) or stream.read(33) != ticket["token"].encode():
                        raise OSError(errno.EAGAIN, "private copy marker changed")
                return parent, child
            except BaseException:
                os.close(child)
                raise
        except BaseException:
            os.close(parent)
            raise

    def _cleanup(self, job: _Copy) -> None:
        assert job.ticket is not None and job.lease is not None
        failed = False
        stale_ticket = None
        try:
            path = os.path.join(job.ticket["parent"], job.ticket["name"])
            if self._contains_mount(path):
                raise OSError(errno.EAGAIN, "private copy contains a mounted path")
            try:
                parent, child = self._open_owned(job.ticket)
            except FileNotFoundError:
                self._finish_markerless_cleanup(job)
                self._remove_ticket(job)
                return
            try:
                # Remove only the payload in the verified, descriptor-bound
                # directory. Leave the marker if cleanup fails partway.
                try:
                    payload = os.stat("payload", dir_fd=child, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    if stat.S_ISDIR(payload.st_mode):
                        shutil.rmtree("payload", dir_fd=child)
                    elif stat.S_ISREG(payload.st_mode):
                        os.unlink("payload", dir_fd=child)
                    else:
                        raise OSError(errno.EAGAIN, "private copy payload identity changed")
                marker = os.stat("lease", dir_fd=child, follow_symlinks=False)
                named = os.stat(job.ticket["name"], dir_fd=parent, follow_symlinks=False)
                if not stat.S_ISREG(marker.st_mode) or not os.path.samestat(named, os.fstat(child)):
                    raise OSError(errno.EAGAIN, "private copy identity changed during cleanup")
                _remove_empty_reservation(child, os.fstat(child), leased=True)
                os.unlink("lease", dir_fd=child)
                os.rmdir(job.ticket["name"], dir_fd=parent)
            finally:
                os.close(child)
                os.close(parent)
            self._remove_ticket(job)
        except OSError as error:
            # Never reuse the lane or its bytes. Only an attributed identity
            # refusal can be isolated from unrelated legacy work.
            failed = True
            if isinstance(error, _ChangedWorkspace):
                stale_ticket = job.ticket
            reason = error.reason if isinstance(error, _ChangedWorkspace) else "cleanup_refused"
            _LOGGER.warning("Private move copy cleanup deferred (lane=%s reason=%s errno=%s)",
                            self._role, reason, error.errno)
        finally:
            os.close(job.lease)
            self._release_reservation(job)
            with self._lock:
                if job.error is not None and job.target is not None and not job.discard:
                    self._failures[job.target] = _FailedCopy(job.key, job.error.with_traceback(None))
                self._cleanup_blocked = failed
                self._stale_ticket = stale_ticket
                self._copy = None
            self._wake()

    def _finish_markerless_cleanup(self, job: _Copy) -> None:
        # A previous process may have removed the payload and marker but
        # died before rmdir or ticket removal. Only empty directories can
        # be retired here. Never unlink a file without the marker.
        ticket = job.ticket
        assert ticket is not None
        parent = os.open(ticket["parent"], _DIRECTORY_FLAGS)
        try:
            if _identity(parent) != ticket["parent_id"]:
                raise _ChangedWorkspace("parent")
            try:
                child = os.open(ticket["name"], _DIRECTORY_FLAGS, dir_fd=parent)
            except FileNotFoundError:
                return
            try:
                opened = os.fstat(child)
                if opened.st_uid != os.geteuid():
                    raise OSError(errno.EAGAIN, "private copy directory changed")
                if [opened.st_dev, opened.st_ino] != ticket["directory_id"]:
                    raise _ChangedWorkspace("directory")
                if self._read_ticket() != ticket:
                    raise OSError(errno.EAGAIN, "private copy ticket changed during recovery")
                _remove_empty_reservation(child, opened, leased=False)
                named = os.stat(ticket["name"], dir_fd=parent, follow_symlinks=False)
                if not os.path.samestat(named, opened):
                    raise OSError(errno.EAGAIN, "private copy directory changed during cleanup")
                os.rmdir(ticket["name"], dir_fd=parent)
            finally:
                os.close(child)
        finally:
            os.close(parent)

    def _remove_ticket(self, job: _Copy) -> None:
        if self._read_ticket() != job.ticket:
            raise OSError(errno.EAGAIN, "private copy ticket changed during cleanup")
        self._record.unlink()

    def _start_cleanup_locked(self, job: _Copy) -> None:
        # A discarded copy without a worker retains its lease until a later
        # sweep starts cleanup or shutdown hands its ticket to recovery.
        first_attempt = job.thread is not None or not job.discard
        job.discard, job.ready, job.thread = True, False, None
        try:
            worker = Thread(target=self._cleanup, args=(job,), daemon=True, name="SeedSyncPrivateCopyCleanup")
            worker.start()
        except (RuntimeError, OSError):
            if first_attempt:
                _LOGGER.warning("Private move cleanup could not start, retaining its ticket", exc_info=True)
            if self._closing:
                self._copy = None
                self._release_reservation(job)
                os.close(job.lease)
        else:
            job.thread = worker

    def _discard_locked(self, job: _Copy) -> None:
        if job.ready or job.thread is None:
            self._start_cleanup_locked(job)
        else:
            # An active preparation or sync performs its own cleanup.
            job.discard = True

    def recover(self, allowed_parents: AbstractSet[str]) -> None:
        """Dispose of a prior process's exact directory; never reuse its payload."""
        with self._lock:
            if self._copy is not None and self._copy.thread is None:
                self._start_cleanup_locked(self._copy)
                return
            if self._copy is not None or not self._record.exists():
                return
            self._recover_locked(allowed_parents)

    def recovery_parent(self) -> Optional[str]:
        """Read the exact ticket parent without recovering or using its payload."""
        with self._lock:
            ticket = self._read_ticket()
            return ticket["parent"] if ticket is not None else None

    def recovery_pending(self) -> bool:
        with self._lock:
            return self._copy is not None or self._record.exists()

    def permits_disjoint_preparation(self, roots: AbstractSet[str], source: str, destination: str) -> bool:
        """Check separation on the preparing worker, without acquiring cleanup authority."""
        with self._lock:
            ticket = self._stale_ticket
            if self._closing or self._copy is not None or not self._cleanup_blocked or ticket is None:
                return False
        lease = None
        try:
            lease = self._lease()
            if lease is None or self._read_ticket() != ticket:
                return False
            self._require_recovery_parent(ticket, roots)
            parent = ticket["parent"]
            # Fence the entire affected top-level folder, including when
            # the workspace itself is a direct child of the configured root.
            root, = (r for r in roots if path_contains(r, parent))
            if not path_contains(root, destination):
                return False
            workspace = os.path.join(parent, ticket["name"])
            folder = os.path.join(root, os.path.relpath(workspace, root).split(os.sep)[0])
            if self._contains_mount(folder) or os.stat(parent).st_dev != ticket["parent_id"][0]:
                return False
            mounts = linux_mountinfo_roots()
            canonical, device, blocked = backing_directory(folder, mounts)
            if canonical != folder:
                return False
            blocked = blocked.casefold()
            for path in (os.path.realpath(source, strict=True), destination):
                directory, name = os.path.split(path)
                canonical, dev, backing = backing_directory(directory, mounts)
                if canonical != directory or (path == destination and dev != device):
                    return False
                candidate = os.path.join(backing, name).casefold()
                if os.path.commonpath((blocked, candidate)) in (blocked, candidate):
                    return False
            return True
        except (OSError, ValueError):
            return False
        finally:
            if lease is not None:
                os.close(lease)

    def _recover_locked(self, allowed_parents: AbstractSet[str]) -> bool:
        lease = None
        try:
            lease = self._lease()
            if lease is None:
                return True
            ticket = self._read_ticket()
            if ticket is None:
                return False
            self._require_recovery_parent(ticket, allowed_parents)
            job = _Copy(None, (), ticket, lease)
            self._copy = job
            lease = None
            self._start_cleanup_locked(job)
            return True
        except OSError:
            self._cleanup_blocked = True
            raise
        finally:
            if lease is not None:
                os.close(lease)

    @staticmethod
    def _require_recovery_parent(ticket: dict, allowed_parents: AbstractSet[str]) -> None:
        parent = ticket["parent"]
        if os.path.realpath(parent) != parent or not any(
                os.path.commonpath((root, parent)) == root for root in allowed_parents
        ):
            raise OSError(errno.EAGAIN, "private copy parent no longer configured")

    def request(self, target: str, key: tuple[object, ...], source: str, source_stat: os.stat_result, parent: str,
                copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool] | None = None,
                *, publication_source: Optional[tuple[object, ...]] = None,
                child_parents: Optional[tuple[int, int]] = None,
                destination_parent: Optional[os.stat_result] = None,
                source_mount_check: Callable[[str], object] | None = None) -> Optional[PreparedMoveCopy]:
        """Schedule preparation, lending the already anchored child parents when supplied."""
        with self._lock:
            if self._closing or self._native_child is not None:
                return None
            failure = self._failures.pop(target, None)
            if failure is not None and failure.key == key:
                if isinstance(failure.error, OSError):
                    raise failure.error
                raise OSError(errno.EIO, "private staging copy failed") from failure.error
            if self._cleanup_blocked:
                raise OSError(errno.EAGAIN, "private move copy cleanup is unresolved")
            job = self._copy
            if job is not None:
                if job.thread is None:
                    self._start_cleanup_locked(job)
                    return None
                if job.target != target or job.discard or job.final_verification is not None:
                    return None
                if job.key != key:
                    self._discard_locked(job)
                    return None
                if not job.ready:
                    return None
                assert job.ticket is not None and job.prepared is not None
                opened = self._open_owned(job.ticket)
                for descriptor in opened:
                    os.close(descriptor)
                return job.prepared
            descriptors: list[int] = []
            try:
                anchors = None
                if child_parents is not None:
                    descriptors.append(os.dup(child_parents[0]))
                    descriptors.append(os.dup(child_parents[1]))
                    anchors = descriptors[0], descriptors[1]
                job = _Copy(target, key, publication_source=publication_source)
                job.thread = Thread(
                    target=self._prepare, name="SeedSyncPrivateMoveCopy", daemon=True,
                    args=(job, source, source_stat, parent, destination_parent, anchors, copy_file, source_is_current,
                          source_mount_check),
                )
                self._copy = job
                try:
                    job.thread.start()
                except BaseException:
                    self._copy = None
                    raise
                descriptors.clear()
                return None
            finally:
                for descriptor in descriptors:
                    os.close(descriptor)

    def _prepare(self, job: _Copy, source: str, source_stat: os.stat_result, parent: str,
                 destination_parent: Optional[os.stat_result], anchors: Optional[tuple[int, int]],
                 copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool] | None,
                 source_mount_check: Callable[[str], object] | None) -> None:
        error = None
        stale = False
        blocked_recovery = False
        lease = source_fd = child_fd = None
        source_parent, parent_fd = anchors if anchors is not None else (None, None)
        name = None
        try:
            with self._lock:
                if job.discard:
                    return
            lease = self._lease()
            if lease is None:
                stale = True
                return
            try:
                previous = self._read_ticket()
                if previous is not None:
                    self._require_recovery_parent(previous, {parent})
            except OSError:
                blocked_recovery = True
                raise
            if previous is not None:
                with self._lock:
                    job.ticket, job.lease = previous, lease
                lease = None
                stale = True
                return

            is_directory = stat.S_ISDIR(source_stat.st_mode)
            flags = _DIRECTORY_FLAGS if is_directory else _READ_FLAGS
            leaf = os.path.basename(source) if source_parent is not None else source
            source_fd = os.open(leaf, flags, dir_fd=source_parent)
            opened = os.fstat(source_fd)
            if not os.path.samestat(opened, source_stat) or opened.st_ctime_ns != source_stat.st_ctime_ns:
                raise OSError(errno.EAGAIN, "copy source identity changed before preparation")
            if parent_fd is None:
                parent_fd = os.open(parent, _DIRECTORY_FLAGS)
            parent_stat = os.fstat(parent_fd)
            if not os.path.samestat(parent_stat, os.stat(parent, follow_symlinks=False)) or (
                    destination_parent is not None and not os.path.samestat(parent_stat, destination_parent)):
                raise OSError(errno.EAGAIN, "private copy parent changed before preparation")
            source_path = os.path.realpath(f"/proc/self/fd/{source_fd}")
            paths = (source_path, os.path.join(parent, os.path.basename(leaf)))
            if self._may_prepare is not None and not self._may_prepare(*paths):
                stale = True
                return
            if self._child_reservations is not None:
                leaves: frozenset[PhysicalLeaf] = frozenset()
                if source_parent is not None:
                    source_root = os.fstat(source_parent)
                    leaves = frozenset({(source_root.st_dev, source_root.st_ino, leaf),
                                        (parent_stat.st_dev, parent_stat.st_ino, leaf)})
                if not self._child_reservations.acquire(leaves, paths, is_directory):
                    stale = True
                    return
                job.leaves, job.paths = leaves, paths
            if source_mount_check is not None:
                source_mount_check(source)
                current = os.stat(leaf, dir_fd=source_parent, follow_symlinks=False)
                if not os.path.samestat(opened, current) or current.st_ctime_ns != opened.st_ctime_ns:
                    raise OSError(errno.EAGAIN, "copy source identity changed during mount inspection")
                with self._lock:
                    if job.discard:
                        return
            temporary = tempfile.mkdtemp(prefix=_PREFIX, suffix=_SUFFIX, dir=f"/proc/self/fd/{parent_fd}")
            name = os.path.basename(temporary)
            child_fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
            token = secrets.token_hex(16)
            marker = os.open("lease", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=child_fd)
            with os.fdopen(marker, "wb") as stream:
                stream.write(token.encode())
                stream.flush()
                os.fsync(stream.fileno())
            os.fsync(child_fd)
            os.fsync(parent_fd)
            ticket = {"parent": parent, "parent_id": _identity(parent_fd), "name": name,
                      "directory_id": _identity(child_fd), "token": token}
            self._write_ticket(ticket)
            with self._lock:
                job.ticket, job.lease = ticket, lease
                lease = None
                if job.discard:
                    return
            pinned_source, payload = f"/proc/self/fd/{source_fd}", f"/proc/self/fd/{child_fd}/payload"
            if is_directory:
                shutil.copytree(pinned_source, payload, symlinks=True, copy_function=copy_file)
            else:
                copy_file(pinned_source, payload)
            try:
                current = os.stat(leaf, dir_fd=source_parent, follow_symlinks=False)
                stale = not os.path.samestat(opened, current) or current.st_ctime_ns != opened.st_ctime_ns
                stale = stale or (source_is_current is not None and not source_is_current())
            except OSError:
                stale = True
            if not stale:
                with self._lock:
                    if job.discard:
                        return
                identity = os.lstat(payload)
                manifest, tree_identity = publication_tree_identity(payload) if is_directory else (
                    publication_tree_manifest(payload), None,
                )
                prepared = PreparedMoveCopy(
                    os.path.join(parent, name, "payload"), identity, manifest, tree_identity,
                )
                if not prepared.is_current(payload):
                    raise OSError(errno.EAGAIN, "private copy payload changed during preparation")
                job.prepared = prepared
        except Exception as exc:
            error = exc
        finally:
            if lease is not None:
                if parent_fd is not None and child_fd is not None and name is not None:
                    self._remove_unregistered_scratch(parent_fd, child_fd, name)
                os.close(lease)
            for descriptor in (source_parent, source_fd, parent_fd, child_fd):
                if descriptor is not None:
                    os.close(descriptor)
            self._finish_preparation(job, stale, blocked_recovery, error)

    @staticmethod
    def _remove_unregistered_scratch(parent_fd: int, child_fd: int, name: str) -> None:
        # A failed reservation can only own this empty directory and marker.
        try:
            if not os.path.samestat(os.stat(name, dir_fd=parent_fd, follow_symlinks=False), os.fstat(child_fd)):
                return
            try:
                os.unlink("lease", dir_fd=child_fd)
            except FileNotFoundError:
                pass
            os.rmdir(name, dir_fd=parent_fd)
        except OSError:
            pass

    def _finish_preparation(self, job: _Copy, stale: bool, blocked_recovery: bool, error: Optional[Exception]) -> None:
        if job.ticket is None:
            self._release_reservation(job)
        with self._lock:
            job.discard |= stale
            job.error = error
            # A caller may start sync or discard as soon as the lock is released.
            ready = job.ready = not (job.discard or error is not None)
            if job.ticket is None:
                self._cleanup_blocked |= blocked_recovery
                if error is not None and job.target is not None and not job.discard:
                    self._failures[job.target] = _FailedCopy(job.key, error.with_traceback(None))
                self._copy = None
        if not ready and job.ticket is not None:
            self._cleanup(job)
        elif ready or error is not None:
            self._wake()

    def _release_reservation(self, job: _Copy) -> None:
        if self._child_reservations is not None and job.paths is not None:
            self._child_reservations.release(job.leaves, job.paths)
            job.leaves = frozenset()
            job.paths = None

    def verify_ready_directory(self, target: str) -> bool:
        with self._lock:
            job = self._copy
            if (job is None or job.target != target or not job.ready or job.discard or
                    job.ticket is None or job.final_verification is not None):
                return False
            parent, child = self._open_owned(job.ticket)
            os.close(child)
            os.close(parent)
            return True

    def verify_publication(self, target: str, verify: Callable[[int], bytes]) -> Future[bytes] | None:
        """Keep the prepared copy lease while its atomically published tree is verified."""
        return self.with_prepared_publication(target, lambda parent, _scratch: verify(parent))

    def with_prepared_publication(self, target: str, verify: Callable[[int, int], bytes]) -> Future[bytes] | None:
        with self._lock:
            job = self._copy
            if (self._closing or job is None or job.target != target or not job.ready or job.discard or
                    job.ticket is None or job.final_verification is not None):
                return None
            future: Future[bytes] = Future()
            thread = Thread(target=self._verify_publication, args=(job, verify),
                            daemon=True, name="SeedSyncFinalVerification")
            job.final_verification = future
            job.ready = False
            try:
                thread.start()
            except BaseException:
                job.final_verification = None
                job.ready = True
                raise
            job.thread = thread
            return future

    def _verify_publication(self, job: _Copy, verify: Callable[[int, int], bytes]) -> None:
        assert job.final_verification is not None and job.ticket is not None
        error = None
        try:
            parent, child = self._open_owned(job.ticket)
            try:
                snapshot = verify(parent, child)
            finally:
                os.close(child)
                os.close(parent)
        except BaseException as failure:
            error = failure.with_traceback(None)
        with self._lock:
            discard = job.discard
            job.ready = not discard
        if error is None:
            job.final_verification.set_result(snapshot)
        else:
            job.final_verification.set_exception(error)
        if discard:
            self._cleanup(job)
        else:
            self._wake()

    def resume_unpublished(self, target: str, future: Future[bytes]) -> bool:
        with self._lock:
            job = self._copy
            if (job is None or job.target != target or not job.ready or job.discard
                    or job.final_verification is not future or not future.done()):
                return False
            job.final_verification = None
            return True

    def take_ready_signal(self, target: str) -> bool:
        with self._lock:
            placement = self._placement_read
            if placement is not None and placement.key[0] == target and not placement.notified:
                ready = (placement.future.done() if placement.future is not None
                         else self._native_child is None and self._copy is None)
                if ready:
                    placement.notified = True
                    return True
            failure = self._failures.get(target)
            if failure is not None and not failure.notified:
                failure.notified = True
                return True
            job = self._copy
            if (job is None or job.target != target or not job.ready or job.notified or job.discard or
                    job.final_verification is not None):
                return False
            job.notified = True
            return True

    def owns_target(self, target: str, prefix: tuple[object, ...] = (), *, preparing: bool = False) -> bool:
        with self._lock:
            job = self._copy
            if job is None or job.target != target or job.key[:len(prefix)] != prefix:
                return False
            return not preparing or (not self._closing and not job.discard and not job.ready
                                     and job.thread is not None and job.error is None and job.final_verification is None)

    def _publishing_copy_locked(self, *, submitted: bool = False) -> _Copy | None:
        job = self._copy
        if (self._closing or job is None or job.discard or job.error is not None
                or job.final_verification is not None
                or (job.ticket is None and not (submitted and job.thread is not None))):
            return None
        return job

    def has_current_target(self, target: str, binding: tuple[object, ...],
                           publication_source: tuple[object, ...]) -> bool:
        """Return the live preparation identity without opening or creating any files."""
        with self._lock:
            job = self._publishing_copy_locked()
            return (job is not None and job.target == target and job.key[:len(binding)] == binding
                    and job.publication_source == publication_source)

    def preparing_peer(self, target: str) -> tuple[object, ...] | None:
        """Snapshot the work blocking a new target, leaving prior failures observable."""
        with self._lock:
            job = self._publishing_copy_locked(submitted=True)
            if (job is None or job.thread is None or job.ready or job.target in (None, target)
                    or self._cleanup_blocked or target in self._failures):
                return None
            return job.publication_source

    def current_publication_source(self) -> tuple[object, ...] | None:
        """Snapshot only. Never check controller ownership while holding the lane lock."""
        with self._lock:
            # A submitted child already owns the work while creating its ticket.
            job = self._publishing_copy_locked(submitted=True)
            return job.publication_source if job is not None else None

    def active_scratch_directory(self, target: str) -> Optional[str]:
        with self._lock:
            job = self._copy
            if job is None or job.target != target or job.ticket is None:
                return None
            return os.path.join(job.ticket["parent"], job.ticket["name"])

    def discard(self, target: str) -> None:
        with self._lock:
            self._failures.pop(target, None)
            if self._placement_read is not None and self._placement_read.key[0] == target:
                self._cancel_placement_read_locked()
            if self._copy is not None and self._copy.target == target:
                self._discard_locked(self._copy)

    def drop_unowned(self, owned: set[str]) -> None:
        with self._lock:
            if self._placement_read is not None and self._placement_read.key[0] not in owned:
                self._cancel_placement_read_locked()
            for target in self._failures.keys() - owned:
                del self._failures[target]
            job = self._copy
            if job is not None and (job.thread is None or (job.target is not None and job.target not in owned)):
                self._discard_locked(job)

    def close(self) -> None:
        with self._lock:
            self._closing = True
            self._cancel_placement_read_locked()
            self._failures.clear()
            job = self._copy
            if job is not None:
                self._discard_locked(job)
            thread = job.thread if job is not None else self._native_child[1] if self._native_child is not None else None
        if thread is not None:
            thread.join(timeout=0.25)
