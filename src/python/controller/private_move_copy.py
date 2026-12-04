"""One disposable destination-side directory copy owned by the controller."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from threading import Lock, Thread
from typing import Callable, Optional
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

try:
    import fcntl
except ImportError:
    fcntl = None


_PREFIX = ".seedsync-publish-"
# SystemScanner already excludes this suffix in both the manifest and tree.
_SUFFIX = ".lftp-pget-status"
_TEMPORARY = re.compile(r"\.seedsync-publish-[a-z0-9_]{8}\.lftp-pget-status")
_TOKEN = re.compile(r"[0-9a-f]{32}")
_DIRECTORY_FLAGS = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
_READ_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
_LOGGER = logging.getLogger(__name__)


def _identity(fd: int) -> list[int]:
    result = os.fstat(fd)
    return [result.st_dev, result.st_ino]


@dataclass
class _Copy:
    target: Optional[str]
    key: tuple[object, ...]
    ticket: dict
    lease: int
    publication_source: Optional[tuple[object, ...]] = None
    thread: Optional[Thread] = None
    ready: bool = False
    discard: bool = False
    notified: bool = False
    error: Optional[Exception] = None


@dataclass
class _FailedCopy:
    key: tuple[object, ...]
    error: Exception
    notified: bool = False


class PrivateMoveCopy:
    """Prepare private bytes only. The caller retains publication authority."""

    def __init__(self, config_dir: str, wake: Callable[[], None],
                 contains_mount: Callable[[str], bool], *,
                 scope_key: Optional[str] = None,
                 may_prepare: Optional[Callable[[], bool]] = None) -> None:
        basename = ".seedsync-prepared-copy"
        if scope_key is not None:
            basename += "." + hashlib.sha256(scope_key.encode("utf-8")).hexdigest()
        self._record = Path(config_dir) / (basename + ".json")
        self._lease_path = Path(config_dir) / (basename + ".lock")
        self._wake = wake
        self._contains_mount = contains_mount
        self._may_prepare = may_prepare
        self._lock = Lock()
        self._copy: Optional[_Copy] = None
        self._failures: dict[str, _FailedCopy] = {}
        self._closing = False
        self._cleanup_blocked = False

    @staticmethod
    def supported() -> bool:
        return (fcntl is not None and os.path.isdir("/proc/self/fd") and
                shutil.rmtree.avoids_symlink_attacks and hasattr(os, "O_NOFOLLOW"))

    def available(self) -> bool:
        with self._lock:
            return not self._closing and not self._cleanup_blocked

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

    def _read_ticket(self) -> Optional[dict]:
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
                raise OSError(errno.EAGAIN, "private copy parent changed")
            child = os.open(ticket["name"], _DIRECTORY_FLAGS, dir_fd=parent)
            try:
                if _identity(child) != ticket["directory_id"] or os.fstat(child).st_uid != os.geteuid():
                    raise OSError(errno.EAGAIN, "private copy directory changed")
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
        failed = False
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
                os.unlink("lease", dir_fd=child)
                os.rmdir(job.ticket["name"], dir_fd=parent)
            finally:
                os.close(child)
                os.close(parent)
            self._remove_ticket(job)
        except OSError:
            # Keep uncertain residue and its ticket; no subsequent copy can
            # reuse the bytes or allocate a second directory over it.
            _LOGGER.warning("Private move copy cleanup deferred")
            failed = True
        finally:
            os.close(job.lease)
            with self._lock:
                if job.error is not None and job.target is not None and not job.discard:
                    self._failures[job.target] = _FailedCopy(job.key, job.error.with_traceback(None))
                self._cleanup_blocked = failed
                self._copy = None
            self._wake()

    def _finish_markerless_cleanup(self, job: _Copy) -> None:
        # A previous process may have removed the payload and marker but
        # died before rmdir or ticket removal. Never remove any contents
        # without the marker. Only unlink the ticket-owned empty directory.
        ticket = job.ticket
        parent = os.open(ticket["parent"], _DIRECTORY_FLAGS)
        try:
            if _identity(parent) != ticket["parent_id"]:
                raise OSError(errno.EAGAIN, "private copy parent changed")
            try:
                child = os.open(ticket["name"], _DIRECTORY_FLAGS, dir_fd=parent)
            except FileNotFoundError:
                return
            try:
                opened = os.fstat(child)
                if [opened.st_dev, opened.st_ino] != ticket["directory_id"] or opened.st_uid != os.geteuid():
                    raise OSError(errno.EAGAIN, "private copy directory changed")
                with os.scandir(child) as entries:
                    if next(entries, None) is not None:
                        raise OSError(errno.EAGAIN, "private copy marker missing from populated directory")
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

    def _discard_locked(self, job: _Copy) -> None:
        if job.discard:
            return
        job.discard = True
        if job.ready:
            job.thread = Thread(target=self._cleanup, args=(job,), daemon=True, name="SeedSyncPrivateCopyCleanup")
            job.thread.start()

    def recover(self, allowed_parents: set[str]) -> None:
        """Dispose of a prior process's exact directory; never reuse its payload."""
        with self._lock:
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

    def _recover_locked(self, allowed_parents: set[str]) -> bool:
        lease = None
        try:
            lease = self._lease()
            if lease is None:
                return True
            ticket = self._read_ticket()
            if ticket is None:
                return False
            parent = ticket["parent"]
            if os.path.realpath(parent) != parent or not any(
                    os.path.commonpath((root, parent)) == root for root in allowed_parents
            ):
                raise OSError(errno.EAGAIN, "private copy parent no longer configured")
            job = _Copy(None, (), ticket, lease, discard=True)
            self._copy = job
            job.thread = Thread(target=self._cleanup, args=(job,), daemon=True, name="SeedSyncPrivateCopyCleanup")
            job.thread.start()
            lease = None
            return True
        except OSError:
            self._cleanup_blocked = True
            raise
        finally:
            if lease is not None:
                os.close(lease)

    def request(self, target: str, key: tuple[object, ...], source: str, source_stat: os.stat_result, parent: str,
                copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool] | None = None,
                *, publication_source: Optional[tuple[object, ...]] = None) -> Optional[str]:
        if self._may_prepare is not None and not self._may_prepare():
            return None
        with self._lock:
            if self._closing:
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
                if job.target != target or job.discard:
                    return None
                if job.key != key:
                    self._discard_locked(job)
                    return None
                if not job.ready:
                    return None
                opened = self._open_owned(job.ticket)
                for descriptor in opened:
                    os.close(descriptor)
                return os.path.join(parent, job.ticket["name"], "payload")
            if self._record.exists() and self._recover_locked({parent}):
                return None
            lease = self._lease()
            if lease is None:
                return None
            descriptors: list[int] = []
            temporary: Optional[str] = None
            registered = False
            try:
                if self._read_ticket() is not None:
                    return None
                is_directory = stat.S_ISDIR(source_stat.st_mode)
                source_fd = os.open(source, _DIRECTORY_FLAGS if is_directory else _READ_FLAGS)
                descriptors.append(source_fd)
                opened_source = os.fstat(source_fd)
                if not os.path.samestat(opened_source, source_stat) or opened_source.st_ctime_ns != source_stat.st_ctime_ns:
                    raise OSError(errno.EAGAIN, "copy source identity changed before preparation")
                parent_fd = os.open(parent, _DIRECTORY_FLAGS)
                descriptors.append(parent_fd)
                temporary = tempfile.mkdtemp(prefix=_PREFIX, suffix=_SUFFIX, dir=parent)
                name = os.path.basename(temporary)
                child = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
                descriptors.append(child)
                token = secrets.token_hex(16)
                marker = os.open("lease", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=child)
                with os.fdopen(marker, "wb") as stream:
                    stream.write(token.encode())
                    stream.flush()
                    os.fsync(stream.fileno())
                os.fsync(child)
                os.fsync(parent_fd)
                ticket = {"parent": parent, "parent_id": _identity(parent_fd), "name": name,
                          "directory_id": _identity(child), "token": token}
                self._write_ticket(ticket)
                registered = True
                job = _Copy(target, key, ticket, lease, publication_source=publication_source)
                job.thread = Thread(target=self._prepare,
                                    args=(job, source_fd, child, is_directory, copy_file, source_is_current),
                                    daemon=True, name="SeedSyncPrivateMoveCopy")
                self._copy = job
                try:
                    job.thread.start()
                except BaseException:
                    self._copy = None
                    raise
                descriptors.remove(source_fd)
                descriptors.remove(child)
                lease = None
                return None
            finally:
                for descriptor in descriptors:
                    os.close(descriptor)
                if lease is not None:
                    os.close(lease)
                    if not registered and temporary is not None:
                        try:
                            os.unlink(os.path.join(temporary, "lease"))
                            os.rmdir(temporary)
                        except OSError:
                            pass

    def _prepare(self, job: _Copy, source_fd: int, child_fd: int, is_directory: bool,
                 copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool] | None) -> None:
        error = None
        try:
            source, payload = f"/proc/self/fd/{source_fd}", f"/proc/self/fd/{child_fd}/payload"
            if is_directory:
                shutil.copytree(source, payload, symlinks=True, copy_function=copy_file)
            else:
                copy_file(source, payload)
        except Exception as exc:
            error = exc
        finally:
            os.close(source_fd)
            os.close(child_fd)
        try:
            stale = source_is_current is not None and not source_is_current()
        except OSError:
            stale = True
        with self._lock:
            job.discard |= stale
            job.error = error
            needs_cleanup = job.discard or error is not None
            job.ready = not needs_cleanup
        if needs_cleanup:
            self._cleanup(job)
        else:
            self._wake()

    def verify_ready_directory(self, target: str) -> bool:
        with self._lock:
            job = self._copy
            if job is None or job.target != target or not job.ready or job.discard or job.error is not None:
                return False
            parent, child = self._open_owned(job.ticket)
            os.close(child)
            os.close(parent)
            return True

    def take_ready_signal(self, target: str) -> bool:
        with self._lock:
            failure = self._failures.get(target)
            if failure is not None and not failure.notified:
                failure.notified = True
                return True
            job = self._copy
            if job is None or job.target != target or not job.ready or job.notified or job.discard:
                return False
            job.notified = True
            return True

    def owns_target(self, target: str, prefix: tuple[object, ...] = ()) -> bool:
        with self._lock:
            job = self._copy
            return job is not None and job.target == target and job.key[:len(prefix)] == prefix

    def has_current_target(self, target: str, binding: tuple[object, ...],
                           publication_source: tuple[object, ...]) -> bool:
        """Return the live preparation identity without opening or creating any files."""
        with self._lock:
            job = self._copy
            return (not self._closing and job is not None and not job.discard and job.error is None
                    and job.target == target and job.key[:len(binding)] == binding
                    and job.publication_source == publication_source)

    def active_scratch_directory(self, target: str) -> Optional[str]:
        with self._lock:
            job = self._copy
            if job is None or job.target != target:
                return None
            return os.path.join(job.ticket["parent"], job.ticket["name"])

    def discard(self, target: str) -> None:
        with self._lock:
            self._failures.pop(target, None)
            if self._copy is not None and self._copy.target == target:
                self._discard_locked(self._copy)

    def drop_unowned(self, owned: set[str]) -> None:
        with self._lock:
            for target in self._failures.keys() - owned:
                del self._failures[target]
            job = self._copy
            if job is not None and job.target is not None and job.target not in owned:
                self._discard_locked(job)

    def close(self) -> None:
        with self._lock:
            self._closing = True
            self._failures.clear()
            job = self._copy
            if job is not None:
                self._discard_locked(job)
            thread = job.thread if job is not None else None
        if thread is not None:
            thread.join(timeout=0.25)
