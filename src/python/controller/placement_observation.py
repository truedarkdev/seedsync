"""Track mutation and bounded evidence at native placement boundaries."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from enum import Enum
import errno
import os
import stat
import time
from typing import Callable, Optional

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation

from .placement_manifest import TreeManifest


_ERRNO_CLASSES = {
    errno.ENOENT: "enoent", errno.EEXIST: "eexist", errno.EACCES: "permission",
    errno.EPERM: "permission", errno.ENOSPC: "enospc", errno.EXDEV: "exdev", errno.EINVAL: "einval",
    errno.ENOSYS: "enosys", errno.EIO: "eio", errno.EAGAIN: "eagain", errno.ELOOP: "eloop",
    errno.EISDIR: "eisdir", errno.ENOTEMPTY: "enotempty", errno.ENOTSUP: "enotsup",
}
for _errno_name, _error_class in (("ECANCELED", "ecanceled"), ("EOPNOTSUPP", "enotsup")):
    if hasattr(errno, _errno_name):
        _ERRNO_CLASSES[getattr(errno, _errno_name)] = _error_class

_PUBLICATION_CATEGORY = "final_move.publication"
_COPY_METRICS = ("copy_bytes_ns", "temporary_fsync_ns", "metadata_copy_ns")


class _MoveMutationOutcome(Enum):
    """Physical-move evidence used only until its local scan fence is finished."""

    NO_MUTATION = "no_mutation"
    MUTATED = "mutated"
    UNCERTAIN = "uncertain"


class LocalMovePublication:
    """Own one local scan invalidation until placement settles or transfers it."""

    def __init__(self, name: str, pair_id: str | None, *,
                 begin: Callable[[str, str | None, int], int | None] | None,
                 finish: Callable[..., None] | None,
                 pending: Callable[[str | None, str, int], bool] | None,
                 bind: Callable[[str | None, str, int, int], None] | None,
                 record: Callable[..., None] | None) -> None:
        self.root = name.replace("\\", "/").split("/", 1)[0]
        self.invalidation: tuple[str, int] | None = None
        self._pair = pair_id
        self._begin = begin
        self._finish = finish
        self._pending = pending
        self._bind = bind
        self._record = record

    def begin(self, generation: object) -> None:
        if not self.root or not isinstance(generation, int) or not callable(self._begin):
            return
        token = self._begin(self.root, self._pair, generation)
        if isinstance(token, int):
            self.invalidation = self.root, token
            if callable(self._bind):
                self._bind(self._pair, self.root, generation, token)

    def take_invalidation(self) -> tuple[str, int] | None:
        token, self.invalidation = self.invalidation, None
        return token

    def completed(self, tracker: _MoveMutationTracker, destination: str, *, recovered: bool = False) -> None:
        at = datetime.now()
        if self.invalidation is not None and callable(self._finish):
            root, token = self.invalidation
            self._finish(root, self._pair, token, True, at)
            self.invalidation = None
        if callable(self._record):
            try:
                folder = tracker.published_directory
                if recovered:
                    self._record(tracker.published_regular_stat, at, recovered=True)
                elif folder is not None and folder[0] == destination:
                    self._record(folder[1], at, directory_manifest=folder[2])
                else:
                    self._record(tracker.published_regular_stat, at)
            except Exception:
                pass

    def recovered(self, tracker: _MoveMutationTracker, destination: str, generation: object) -> None:
        if tracker.published_regular_stat is None or type(generation) is not int or \
                not all(callable(part) for part in (self._bind, self._record, self._finish)):
            return
        try:
            self.begin(generation)
            if self.invalidation is not None:
                self.completed(tracker, destination, recovered=True)
        except Exception:
            # A committed fence must survive a failure in optional projection.
            token = self.take_invalidation()
            if token is not None and callable(self._pending) and callable(self._finish):
                try:
                    if self._pending(self._pair, *token):
                        self._finish(token[0], self._pair, token[1], False)
                except Exception:
                    pass

    def finish_unsettled(self, outcome: _MoveMutationOutcome) -> None:
        token = self.take_invalidation()
        if token is not None and callable(self._finish):
            self._finish(token[0], self._pair, token[1], outcome is not _MoveMutationOutcome.NO_MUTATION)


_FINAL_MOVE_REMOVE_SOURCE_METRICS = (
    "outer_source_recheck_ns",
    "source_identity_check_ns",
    "claim_rename_ns",
    "claim_parent_sync_ns",
    "claimed_identity_tree_validation_ns",
    "claim_delete_ns",
    "claim_final_sync_ns",
    "caller_parent_sync_ns",
)


def _bounded_nanoseconds(value: object) -> int | None:
    return value if type(value) is int and 0 <= value < 2**63 else None


def publication_clock(enabled: bool = True) -> int | None:
    """Read a bounded monotonic clock only for enabled diagnostics."""
    if enabled:
        try:
            return _bounded_nanoseconds(time.perf_counter_ns())
        except Exception:
            pass
    return None


def publication_elapsed(started_ns: int | None) -> int | None:
    if started_ns is not None:
        finished_ns = publication_clock()
        if finished_ns is not None:
            return _bounded_nanoseconds(finished_ns - started_ns)
    return None


@contextmanager
def publication_timing(metrics: dict[str, int | None] | None, key: str):
    started_ns = publication_clock(metrics is not None)
    try:
        yield
    finally:
        if metrics is not None:
            duration = publication_elapsed(started_ns)
            if duration is not None:
                try:
                    metrics[key] = duration
                except Exception:
                    pass


class _MoveMutationTracker:
    """Fail closed: only an observed no-mutation path may cancel a fence."""

    def __init__(self, file_id: Optional[str] = None, breadcrumb_trace: object = None) -> None:
        self.outcome = _MoveMutationOutcome.NO_MUTATION
        self.file_id = file_id
        self.breadcrumb_trace = breadcrumb_trace
        self.published_regular_stat: Optional[os.stat_result] = None
        self.published_directory: Optional[tuple[str, os.stat_result, TreeManifest]] = None

    def capture_destination(self, path: str, expected: os.stat_result,
                            directory_manifest: TreeManifest | None = None) -> None:
        if stat.S_ISREG(expected.st_mode):
            self.capture_regular_destination(path, expected)
        elif stat.S_ISDIR(expected.st_mode) and directory_manifest is not None:
            self.published_directory = (path, expected, directory_manifest)

    def capture_regular_destination(self, path: str, expected: object) -> None:
        """Retain optional metadata only for the exact verified final identity."""
        try:
            value = os.lstat(path)
            identity = (value.st_dev, value.st_ino, value.st_mode)
            if isinstance(expected, os.stat_result):
                expected_identity = (expected.st_dev, expected.st_ino, expected.st_mode)
                same_content_metadata = (value.st_size, value.st_mtime_ns) == (expected.st_size, expected.st_mtime_ns)
            else:
                expected_identity = tuple(expected)
                same_content_metadata = True
            if stat.S_ISREG(value.st_mode) and not getattr(value, "st_file_attributes", 0) & \
                    getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0) and identity == expected_identity and same_content_metadata:
                self.published_regular_stat = value
        except Exception:
            pass

    def mutated(self) -> None:
        if self.outcome == _MoveMutationOutcome.NO_MUTATION:
            self.outcome = _MoveMutationOutcome.MUTATED

    def uncertain(self) -> None:
        if self.outcome == _MoveMutationOutcome.NO_MUTATION:
            self.outcome = _MoveMutationOutcome.UNCERTAIN

    @staticmethod
    @contextmanager
    def retirement_phase(facts: Optional[dict[str, object]], phase: str,
                         claimed_path: Optional[str] = None, *, metrics: dict[str, int | None] | None = None):
        """Observe failures independently of optional clocks, without changing them."""
        try:
            if metrics is None:
                yield
            else:
                with publication_timing(metrics, f"{phase}_ns"):
                    yield
        except BaseException as error:
            if facts is not None:
                try:
                    facts["retirement_failure_phase"] = phase
                    if phase == "claim_delete" and isinstance(error, OSError) and error.errno == errno.ENOTEMPTY:
                        facts["retirement_residue"] = {
                            "retirement_residue_unknown": True,
                            "retirement_residue_truncated": False,
                            "retirement_fuse_hidden_present": None,
                        }
                        facts["retirement_residue"] = _MoveMutationTracker.retirement_residue(claimed_path)
                except Exception:
                    # Even unavailable diagnostic I/O must preserve the original failure.
                    pass
            raise

    @staticmethod
    def retirement_residue(path: Optional[str]) -> dict[str, object]:
        """Bounded changing-residue observation; never a deletion or identity oracle.

        Descriptor-relative opens prohibit following a replaced child symlink.
        No names, paths, sizes or contents leave this census. Unsupported hosts
        and raced/unreadable entries explicitly leave coverage unknown.
        """
        facts: dict[str, object] = {
            "retirement_residue_entries": 0, "retirement_residue_directories": 0,
            "retirement_residue_files": 0, "retirement_residue_symlinks": 0,
            "retirement_residue_other": 0, "retirement_residue_unknown": True,
            "retirement_residue_truncated": False, "retirement_fuse_hidden_present": None,
        }
        if path is None or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY") or \
                os.open not in os.supports_dir_fd or os.scandir not in os.supports_fd:
            return facts
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
        unknown = False
        hidden = False

        def visit(fd: int, depth: int) -> None:
            nonlocal unknown, hidden
            with os.scandir(fd) as entries:
                for entry in entries:
                    if facts["retirement_residue_entries"] >= 32:
                        facts["retirement_residue_truncated"] = True
                        return
                    facts["retirement_residue_entries"] += 1
                    hidden = hidden or entry.name.startswith(".fuse_hidden")
                    try:
                        mode = entry.stat(follow_symlinks=False).st_mode
                        kind = ("directories" if stat.S_ISDIR(mode) else "files" if stat.S_ISREG(mode)
                                else "symlinks" if stat.S_ISLNK(mode) else "other")
                        facts["retirement_residue_" + kind] += 1
                        if kind == "directories":
                            if depth >= 4:
                                facts["retirement_residue_truncated"] = True
                            else:
                                child = os.open(entry.name, flags, dir_fd=fd)
                                try:
                                    visit(child, depth + 1)
                                finally:
                                    os.close(child)
                    except (OSError, ValueError):
                        unknown = True
        try:
            root_fd = os.open(path, flags)
            try:
                visit(root_fd, 1)
            finally:
                os.close(root_fd)
        except (OSError, ValueError):
            unknown = True
        facts["retirement_residue_unknown"] = unknown
        facts["retirement_fuse_hidden_present"] = (
            True if hidden else None if unknown or facts["retirement_residue_truncated"] else False
        )
        return facts

    def publication_diagnostics_enabled(self) -> bool:
        """Check the publication gate before optional copy timing work."""
        breadcrumb_trace = self.breadcrumb_trace
        if breadcrumb_trace is None or not isinstance(self.file_id, str):
            return False
        try:
            return breadcrumb_effectively_enabled(breadcrumb_trace, _PUBLICATION_CATEGORY)
        except Exception:
            return False

    def record_publication(
            self,
            phase: str,
            operation: str,
            side: str,
            error: Optional[BaseException] = None,
            source_path: Optional[str] = None,
            temporary_path: Optional[str] = None,
            destination_parent_path: Optional[str] = None,
            destination_path: Optional[str] = None,
            temporary_created: Optional[bool] = None,
            residue_path: Optional[str] = None,
            copy_metrics: Optional[dict[str, int]] = None,
            publication_metrics: Optional[dict[str, Optional[int]]] = None,
            retirement_diagnostics: Optional[dict[str, object]] = None,
            rename_diagnostics: Optional[dict[str, object]] = None,
    ) -> None:
        """Emit fixed-schema, identity-free final publication evidence."""
        try:
            if not self.publication_diagnostics_enabled():
                return

            def probe(path: Optional[str]) -> Optional[bool]:
                if path is None:
                    return None
                try:
                    return bool(os.path.lexists(path))
                except (OSError, ValueError, TypeError):
                    return None

            details: dict[str, object] = {
                "phase": phase,
                "operation": operation,
                "side": side,
                "errno_class": "none" if error is None else _ERRNO_CLASSES.get(getattr(error, "errno", None), "unknown"),
                "mutation_state": self.outcome.value,
            }
            known_bools = {
                "temporary_created": temporary_created,
                "residue_present": probe(residue_path if residue_path is not None else temporary_path),
                "source_exists": probe(source_path),
                "destination_parent_exists": probe(destination_parent_path),
                "destination_exists": probe(destination_path),
            }
            details.update({key: value for key, value in known_bools.items() if type(value) is bool})
            if phase == "rename_attempt" and rename_diagnostics is not None:
                details.update(rename_diagnostics)
            if phase == "remove_source" and retirement_diagnostics is not None:
                details.update(retirement_diagnostics)
            if phase == "copy_complete" and isinstance(copy_metrics, dict):
                for key in _COPY_METRICS:
                    value = _bounded_nanoseconds(copy_metrics.get(key))
                    if value is not None:
                        details[key] = value
            if phase == "remove_source" and isinstance(publication_metrics, dict):
                details.update((key, _bounded_nanoseconds(publication_metrics.get(key)))
                               for key in _FINAL_MOVE_REMOVE_SOURCE_METRICS)
            self.breadcrumb_trace.record(
                "controller",
                "final_move_publication",
                details,
                category=_PUBLICATION_CATEGORY,
                stage="final_move_publication",
                level="info",
                event_type="diagnostic",
                corr_id=opaque_trace_correlation(self.file_id),
                trace_scope="flow",
            )
        except Exception:
            # Diagnostic evidence must never affect finalization or source safety.
            return
