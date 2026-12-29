"""Own move-copy lanes and recovery independently of model publication."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, replace
from logging import Logger
from typing import Callable, NamedTuple, Optional, TypeVar
import json
import os
import stat
import time

from .placement_completion import MoveBinding
from .private_move_copy import ChildCopyReservations, PreparedMoveCopy, PrivateMoveCopy
from . import retirement_journal


_PairPaths = tuple[str, Optional[str]]
_ChildResult = TypeVar("_ChildResult")


class ChildCopyActivity(NamedTuple):
    """A read-only report of one child worker, never a placement permit."""

    pair: str
    root: str
    child: str
    current: Callable[[], bool]


@dataclass(frozen=True)
class MoveCopyAdmission:
    """The Stage witness and scratch parent admitted for one publication."""

    source: str
    destination: str
    parent: str
    stage: retirement_journal.SourceTreeWitness
    parent_stat: os.stat_result
    source_mount_check: Callable[[str], object] | None = None

    @property
    def identity(self) -> tuple[bytes, int, int, int, int]:
        source = self.stage.root_stat
        return (self.stage.snapshot, source.st_dev, source.st_ino,
                self.parent_stat.st_dev, self.parent_stat.st_ino)

    def stage_is_current(self) -> bool:
        return retirement_journal.source_tree_snapshot(self.source) == self.stage.snapshot


@dataclass(frozen=True)
class MoveCopyAttempt:
    """Preparation access for one target. The publisher still owns its fences."""

    _lane: PrivateMoveCopy
    _target: str
    _current: Callable[[], bool]

    def available(self) -> bool:
        return self._lane.available()

    def idle(self) -> bool:
        return self._current() and self._lane.idle()

    def owns(self, key: tuple[object, ...], *, preparing: bool = False) -> bool:
        return self._current() and self._lane.owns_target(self._target, key, preparing=preparing)

    def preparing_sibling(self, pair: str, root: str) -> bool:
        """Only defer on the selected lane. Check controller authority outside its lock."""
        work = self._lane.preparing_peer(self._target)
        return (isinstance(work, ChildCopyActivity) and work.pair == pair and work.root == root
                and self._current() and work.current())

    def prepare(
            self, key: tuple[object, ...], admission: MoveCopyAdmission,
            copy_file: Callable[[str, str], str], source_is_current: Callable[[], bool], *,
            publication_source: Optional[tuple[object, ...]] = None,
            child_parents: Optional[tuple[int, int]] = None,
    ) -> Optional[PreparedMoveCopy]:
        if not self._current():
            return None
        return self._lane.request(
            self._target, key + admission.identity, admission.source, admission.stage.root_stat,
            admission.parent, copy_file,
            lambda: self._current() and source_is_current(),
            publication_source=publication_source, destination_parent=admission.parent_stat,
            child_parents=child_parents, source_mount_check=admission.source_mount_check,
        )

    def scratch_directory(self) -> Optional[str]:
        return self._lane.active_scratch_directory(self._target) if self._current() else None

    def verify_ready(self) -> bool:
        return self._current() and self._lane.verify_ready_directory(self._target)

    def verify_publication(self, verify: Callable[[int], bytes]) -> Future[bytes] | None:
        return self._lane.verify_publication(self._target, verify) if self._current() else None

    def with_prepared_publication(self, verify: Callable[[int, int], bytes]) -> Future[bytes] | None:
        return self._lane.with_prepared_publication(self._target, verify) if self._current() else None

    def resume_unpublished(self, future: Future[bytes]) -> bool:
        return self._current() and self._lane.resume_unpublished(self._target, future)

    def run_native_child(self, operation: Callable[[], _ChildResult]) -> Future[_ChildResult] | None:
        return self._lane.run_native_child(self._target, operation) if self._current() else None

    def check_copy_recovery(
            self, binding: tuple[object, ...],
            read: Callable[[Callable[[], bool]], retirement_journal.PreparedCopyRecovery | None],
    ) -> Future[retirement_journal.PreparedCopyRecovery | None] | None:
        return self.check_placement_read(("copy-recovery", *binding), read)

    def check_placement_read(
            self, binding: tuple[object, ...], read: Callable[[Callable[[], bool]], _ChildResult],
    ) -> Future[_ChildResult] | None:
        def scoped_read(cancelled: Callable[[], bool]) -> _ChildResult:
            return read(lambda: cancelled() or not self._current())

        return self._lane.check_placement_read(self._target, binding, scoped_read) if self._current() else None

    def clear_native_child_intent(self, clear: Callable[[], _ChildResult]) -> Future[_ChildResult] | None:
        # A refreshed pair may no longer admit publication. Its existing lane
        # can still dispose the exact intent it already produced.
        return self._lane.run_native_child(self._target, clear)

    def discard(self) -> None:
        if self._current():
            self._lane.discard(self._target)


class AutomaticCopyPlacement:
    """Bind automatic private work to one observed Stage and Final layout."""

    def __init__(
        self, name: str, directory: bool, binding: MoveBinding, attempt: MoveCopyAttempt | None,
        publication_source: tuple[object, ...], run_unlocked: Callable[[Callable[[], object]], object] | None,
        trace: Callable[[str, str, str | None, int | None], None],
    ) -> None:
        self._name = name
        self._directory = directory
        self._binding = binding
        self._attempt = attempt
        self._publication_source = publication_source
        self.cleanup_private = run_unlocked
        self._trace = trace
        self.prepared_source_current: Callable[[], bool] | None = None

    def copy_private(self, operation: Callable[[], object]) -> object:
        started = time.monotonic_ns()
        self._trace("copy_yield", "started", None, None)
        succeeded = False
        try:
            result = operation() if self.cleanup_private is None else self.cleanup_private(operation)
            succeeded = True
            return result
        finally:
            elapsed_ms = max(0, (time.monotonic_ns() - started) // 1_000_000)
            self._trace("copy_reacquired", "ready" if succeeded else "failed",
                        None if succeeded else "copy_failed", elapsed_ms)

    def private_copy_root(self, source: str, destination: str, source_kind: int) -> str | None:
        if self._attempt is None or not self._attempt.available():
            return None
        final_root, staging_root = self._binding.final_root, self._binding.staging_root
        if not isinstance(final_root, str) or not isinstance(staging_root, str) or os.path.basename(self._name) != self._name:
            return None
        relative = os.path.relpath(source, os.path.realpath(staging_root))
        if relative != os.path.relpath(destination, os.path.realpath(final_root)) or \
                relative.split(os.sep, 1)[0] != self._name:
            return None
        if relative == self._name:
            matches_root = stat.S_ISDIR(source_kind) if self._directory else stat.S_ISREG(source_kind)
            if not matches_root:
                return None
        elif not self._directory:
            return None
        source_parent, destination_parent = os.path.dirname(source), os.path.dirname(destination)
        if os.path.realpath(source_parent) != source_parent or os.path.realpath(destination_parent) != destination_parent:
            return None
        return destination_parent

    def _key(self, source: str, destination: str) -> tuple[object, ...]:
        return self._binding + (source, destination)

    def directory_recovery_attempt(self) -> MoveCopyAttempt | None:
        return self._attempt if self._directory else None

    def check_merge_preflight(
        self, binding: tuple[object, ...], read: Callable[[Callable[[], bool]], _ChildResult],
    ) -> Future[_ChildResult] | None:
        assert self._attempt is not None
        return self._attempt.check_placement_read(("merge-preflight", *self._binding, *binding), read)

    def active_scratch_directory(self) -> str | None:
        return self._attempt.scratch_directory() if self._attempt is not None else None

    def owns_prepared_copy(self, source: str, destination: str) -> bool:
        return self._attempt is not None and self._attempt.owns(self._key(source, destination))

    def prepare_copy(
        self, admission: MoveCopyAdmission, copy_file: Callable[[str, str], str],
    ) -> PreparedMoveCopy | None:
        assert self._attempt is not None
        return self._attempt.prepare(
            self._key(admission.source, admission.destination), admission, copy_file, admission.stage_is_current,
            publication_source=self._publication_source,
        )

    def bind_prepared_source(self, is_current: Callable[[], bool]) -> None:
        self.prepared_source_current = is_current

    def verify_prepared_copy(self) -> bool:
        return self._attempt is not None and self._attempt.verify_ready()

    def finish_prepared_copy(self) -> None:
        self.prepared_source_current = None
        if self._attempt is not None:
            self._attempt.discard()


@dataclass(frozen=True)
class _PairCopies:
    paths: Optional[_PairPaths]
    primary: PrivateMoveCopy
    additional: PrivateMoveCopy

    @property
    def lanes(self) -> tuple[PrivateMoveCopy, PrivateMoveCopy]:
        return self.primary, self.additional

    def for_root(self, target: str) -> PrivateMoveCopy:
        # Prefer the primary even when busy. Keep its failure with its
        # original target until consumed or discarded.
        if self.primary.available() or target in self.primary.attempted_targets():
            return self.primary
        return self.additional

    def for_child(self, pair_id: Optional[str], folder: str, *, native: bool = False) -> PrivateMoveCopy:
        folder = folder.rstrip("/\\")
        for lane in self.lanes:
            for target in lane.attempted_targets():
                path = target if pair_id is None else json.loads(target)[1]
                # The scanner reconciles all leaves of this folder together.
                if path == folder or path.startswith(folder + "/"):
                    return lane
        # A native child doesn't need scratch. Keep the primary available for a
        # different root's private copy when both lanes are idle.
        preferred = (self.additional, self.primary) if native else self.lanes
        return next((lane for lane in preferred if lane.idle()),
                    preferred[0] if preferred[0].available() else preferred[1])


@dataclass(frozen=True)
class _LegacyRecovery:
    allowed_parents: frozenset[str]
    blocked_pairs: frozenset[Optional[str]]


class MoveCopyOwnership:
    """Allocate bounded lanes, revoke attempts and bind restart recovery.

    The controller serializes configuration with placement. Preparation
    workers only consult the immutable legacy recovery binding and their lane.
    """

    def __init__(
            self, wake: Callable[[], None], contains_mount: Callable[[str], bool], logger: Logger,
    ) -> None:
        self._wake = wake
        self._contains_mount = contains_mount
        self._logger = logger
        self._supported = PrivateMoveCopy.supported()
        self._config_dir: Optional[str] = None
        self._pairs: dict[Optional[str], _PairCopies] = {}
        self._physical_reservations = ChildCopyReservations()
        self._legacy: Optional[PrivateMoveCopy] = None
        self._legacy_recovery = _LegacyRecovery(frozenset(), frozenset())

    def configure(self, config_path: str, pair_paths: dict[Optional[str], _PairPaths]) -> None:
        if not self._supported:
            return
        config_dir = os.path.dirname(os.path.abspath(config_path))
        enabled = {pair_id: paths for pair_id, paths in pair_paths.items() if os.path.isabs(paths[0])}
        if config_dir == self._config_dir and enabled == {
                pair_id: pair.paths for pair_id, pair in self._pairs.items() if pair.paths is not None
        }:
            return
        self._config_dir = config_dir
        roots = {pair_id: os.path.realpath(paths[0]) for pair_id, paths in enabled.items()}
        previous_blocks = self._legacy_recovery.blocked_pairs
        self._configure_legacy(config_dir, roots)
        new_blocks = self._legacy_recovery.blocked_pairs - previous_blocks
        for pair_id, pair in self._pairs.items():
            paths = enabled.get(pair_id)
            if pair_id in new_blocks or paths != pair.paths:
                # Retain the lanes and their leases while stale attempts settle.
                self._pairs[pair_id] = replace(pair, paths=paths)
                for lane in pair.lanes:
                    lane.drop_unowned(set())
        for pair_id, root in roots.items():
            pair = self._pairs.get(pair_id)
            if pair is None:
                pair = self._pairs[pair_id] = _PairCopies(
                    enabled[pair_id],
                    self._new_lane(config_dir, pair_id, [pair_id]),
                    self._new_lane(config_dir, pair_id, [pair_id, "child"]),
                )
            for lane in pair.lanes:
                self._recover(lane, frozenset({root}))

    def _new_lane(self, config_dir: str, pair_id: Optional[str], scope: list[Optional[str]]) -> PrivateMoveCopy:
        return PrivateMoveCopy(
            config_dir, self._wake, self._contains_mount,
            scope_key=json.dumps(scope, separators=(",", ":")),
            role="primary" if len(scope) == 1 else "additional",
            may_prepare=lambda source, destination: self._legacy_allows(pair_id, source, destination),
            child_reservations=self._physical_reservations,
        )

    def _configure_legacy(self, config_dir: str, roots: dict[Optional[str], str]) -> None:
        if self._legacy is None:
            self._legacy = PrivateMoveCopy(config_dir, self._wake, self._contains_mount)
        allowed = frozenset(roots.values())
        try:
            parent = self._legacy.recovery_parent()
        except OSError:
            # An unreadable ticket cannot be attributed safely.
            self._legacy_recovery = _LegacyRecovery(allowed, frozenset(roots))
            self._logger.warning("Previous private move copy ticket could not be read")
            return
        blocked = frozenset(
            pair_id for pair_id, root in roots.items()
            if parent is not None and os.path.commonpath((root, parent)) == root
        )
        self._legacy_recovery = _LegacyRecovery(allowed, blocked)
        self._recover(self._legacy, allowed)

    def _recover(self, lane: PrivateMoveCopy, allowed_parents: frozenset[str]) -> None:
        try:
            if lane.available():
                lane.recover(allowed_parents)
        except OSError:
            self._logger.warning("Previous private move copy could not be recovered")

    def _legacy_allows(self, pair_id: Optional[str], source: str, destination: str) -> bool:
        recovery = self._legacy_recovery
        if pair_id not in recovery.blocked_pairs:
            return True
        assert self._legacy is not None
        self._recover(self._legacy, recovery.allowed_parents)
        return not self._legacy.recovery_pending() or self._legacy.permits_disjoint_preparation(
            recovery.allowed_parents, source, destination,
        )

    def _configured_pair(self, pair_id: Optional[str]) -> Optional[_PairCopies]:
        pair = self._pairs.get(pair_id)
        return pair if pair is not None and pair.paths is not None else None

    def root_attempt(self, pair_id: str, target: str) -> Optional[MoveCopyAttempt]:
        pair = self._configured_pair(pair_id)
        if pair is None:
            return None
        return MoveCopyAttempt(pair.for_root(target), target, lambda: self._pairs.get(pair_id) is pair)

    def link_attempt(self, pair_id: str, target: str) -> MoveCopyAttempt | None:
        """Use either idle slot without moving a private copy or its failure to another lane."""
        pair = self._configured_pair(pair_id)
        if pair is None or any(target in lane.attempted_targets() for lane in pair.lanes):
            return None
        lane = next((lane for lane in pair.lanes if lane.idle()), None)
        return MoveCopyAttempt(lane, target, lambda: self._pairs.get(pair_id) is pair) if lane is not None else None

    def child_attempt(self, pair_id: Optional[str], folder: str, target: str, *,
                      native: bool = False, retained_preparations: int = 0) -> Optional[MoveCopyAttempt]:
        pair = self._configured_pair(pair_id)
        if pair is None or retained_preparations >= len(pair.lanes):
            return None
        return MoveCopyAttempt(pair.for_child(pair_id, folder, native=native), target,
                               lambda: self._pairs.get(pair_id) is pair)

    def owns_regular(self, pair_id: str | None, target: str) -> bool:
        pair = self._pairs.get(pair_id)
        return pair is not None and pair.for_root(target).owns_target(target)

    def has_current_root(self, pair_id: str, target: str,
                         binding: tuple[object, ...], source: tuple[object, ...]) -> bool:
        pair = self._configured_pair(pair_id)
        return pair is not None and pair.for_root(target).has_current_target(target, binding, source)

    def copying_child(self, pair_id: str, root: str) -> str | None:
        pair = self._configured_pair(pair_id)
        if pair is not None:
            for lane in pair.lanes:
                work = lane.current_publication_source()
                if (isinstance(work, ChildCopyActivity) and work.pair == pair_id and work.root == root
                        and work.current()):
                    return work.child
        return None

    def take_root_ready_signal(self, pair_id: Optional[str], target: str) -> bool:
        pair = self._configured_pair(pair_id)
        return pair is not None and pair.for_root(target).take_ready_signal(target)

    def discard(self, target: str) -> None:
        pair_ids: tuple[Optional[str], ...] = (None,)
        if target.startswith("["):
            try:
                identity = json.loads(target)
            except ValueError:
                identity = None
            if isinstance(identity, list) and len(identity) == 2 and isinstance(identity[0], str):
                # A legacy filename can itself look like a scoped file id.
                pair_ids = (identity[0], None)
        for pair_id in pair_ids:
            pair = self._pairs.get(pair_id)
            if pair is not None:
                for lane in pair.lanes:
                    lane.discard(target)

    def retain(self, owned: set[str]) -> None:
        for pair in self._pairs.values():
            for lane in pair.lanes:
                lane.drop_unowned(owned)

    def close(self) -> None:
        for pair in self._pairs.values():
            for lane in pair.lanes:
                lane.close()
        if self._legacy is not None:
            self._legacy.close()
