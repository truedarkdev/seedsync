"""Own native child placement attempts and pending journal recovery."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass
from enum import Enum, auto
import json
import os
from typing import Generic, Iterable, Literal, TypeVar

from model import ModelFile

from . import retirement_journal
from .move_copy_ownership import MoveCopyAttempt
from .placement_publication import PreparedNativeRename, prepare_native_child_rename
from .retirement_journal import NativeRenameBinding, NativeRenameReceipt
from .storage_geometry import local_path_pairs_overlap, move_path_parts


class NativeChildStep(Enum):
    IDLE = auto()
    WAITING = auto()
    PREPARED = auto()
    FALLBACK = auto()
    RETRY = auto()
    UNTOUCHED = auto()
    VERIFIED = auto()
    COMPLETED = auto()


class NativeChildPlacement:
    """Keep one bound filesystem receipt through verification and durable handoff.

    The controller owns lifecycle publication and its scan fence. This owner
    never waits for filesystem I/O on the caller's thread.
    """

    def __init__(self, binding: NativeRenameBinding) -> None:
        self.binding = binding
        self._preparation: Future[PreparedNativeRename] | None = None
        self._preparation_lane: MoveCopyAttempt | None = None
        self._rejected: PreparedNativeRename | None = None
        self.prepared: PreparedNativeRename | None = None
        self.fallback: OSError | None = None
        self._anchors: ExitStack | None = None
        self.paths: tuple[str, str, str, str] | None = None
        self._verification: Future[NativeRenameReceipt | Literal[False] | None] | None = None
        self._receipt: NativeRenameReceipt | None = None
        self._handoff: Future[None] | None = None

    def poll(self) -> NativeChildStep:
        if self._preparation is not None:
            if not self._preparation.done():
                return NativeChildStep.WAITING
            finished, self._preparation = self._preparation, None
            try:
                self.prepared = finished.result()
            except BaseException:
                self.close_anchors()
                raise
        if self.prepared is not None:
            return NativeChildStep.PREPARED
        if self._handoff is not None:
            if not self._handoff.done():
                return NativeChildStep.WAITING
            finished, self._handoff = self._handoff, None
            finished.result()
            return NativeChildStep.COMPLETED
        if self._verification is not None:
            if not self._verification.done():
                return NativeChildStep.WAITING
            finished, self._verification = self._verification, None
            outcome = finished.result()
            if outcome is None:
                self._rejected = None
                return NativeChildStep.FALLBACK if self.fallback is not None else NativeChildStep.UNTOUCHED
            if outcome is False:
                return NativeChildStep.RETRY
            self.close_anchors()
            self._receipt = outcome
        return NativeChildStep.IDLE if self._receipt is None else NativeChildStep.VERIFIED

    def prepare(self, lane: MoveCopyAttempt, expected: os.stat_result,
                paths: tuple[str, str, str, str], anchors: ExitStack) -> bool:
        self._preparation = lane.run_native_child(lambda: prepare_native_child_rename(self.binding, expected))
        if self._preparation is None:
            return False
        self._preparation_lane = lane
        self._anchors = anchors.pop_all()
        self.paths = paths
        return True

    def has_rename_to_commit(self) -> bool:
        return self.paths is not None

    def finish_rename(self) -> None:
        self.prepared = None
        self.fallback = None
        self.close_anchors()

    def reject_rename(self, fallback: OSError | None = None) -> None:
        if self.prepared is not None and self.prepared.record is not None:
            self._rejected = self.prepared
        self.prepared = None
        self.fallback = fallback
        if fallback is None:
            self.close_anchors()

    def discard_uncommitted(self) -> NativeChildStep:
        self.reject_rename()
        return NativeChildStep.WAITING if self.clear_rejection() else NativeChildStep.UNTOUCHED

    def owns_preparation(self) -> bool:
        return self.has_rename_to_commit() or self._rejected is not None

    def clear_rejection(self) -> bool:
        rejected, lane = self._rejected, self._preparation_lane
        if rejected is None or lane is None:
            return False
        record = rejected.record
        assert record is not None

        def clear() -> Literal[False] | None:
            try:
                current = rejected.marker_is_current(self.binding.path)
            except FileNotFoundError:
                # Retry the directory sync if the first cleanup unlinked its
                # own marker before receiving the durability error.
                cleared = self.binding.clear_rejected(record, already_missing=True)
            else:
                cleared = current and self.binding.clear_rejected(record)
            return None if cleared else False

        self._verification = lane.clear_native_child_intent(clear)
        return True

    def close_anchors(self) -> None:
        anchors, self._anchors = self._anchors, None
        self.paths = None
        if anchors is not None:
            anchors.close()

    def verify(self, lane: MoveCopyAttempt) -> None:
        self._verification = lane.run_native_child(self.binding.settle_pending)

    def receipt_is_current(self) -> bool:
        if self._receipt is not None and self._receipt.is_current():
            return True
        self._receipt = None
        return False

    def handoff(self, lane: MoveCopyAttempt) -> None:
        receipt = self._receipt
        assert receipt is not None
        self._handoff = lane.run_native_child(lambda: self.binding.handoff(receipt))


@dataclass(frozen=True)
class NativeChildScope:
    pair_id: str
    child: str

    @property
    def root(self) -> str:
        return self.child.split("/", 1)[0]

    @property
    def file_id(self) -> str:
        return ModelFile.build_file_id(self.child, self.pair_id)

    @property
    def marker_name(self) -> str:
        return retirement_journal.native_marker_name(ModelFile.build_file_id(self.root, self.pair_id), self.file_id)

    @classmethod
    def from_record(cls, name: str, record: retirement_journal.RetirementRecord) -> NativeChildScope:
        if record["version"] != 4:
            raise ValueError("unexpected pending record version")
        file_id = record["context"][0]
        pair_id, child = json.loads(file_id)
        if not isinstance(pair_id, str) or not isinstance(child, str):
            raise ValueError("invalid child identity")
        scope = cls(pair_id, child)
        parts = move_path_parts(child)
        if (parts is None or len(parts) < 2 or child != "/".join(parts)
                or scope.file_id != file_id or scope.marker_name != name):
            raise ValueError("pending child name does not match its scope")
        return scope


@dataclass(frozen=True)
class NativeChildScanFence:
    scanner: object
    session: str
    token: int | None

    def matches(self, scanner: object, session: str) -> bool:
        return self.scanner is scanner and self.session == session


_Authority = TypeVar("_Authority")


@dataclass
class NativeChildAttempt(Generic[_Authority]):
    scope: NativeChildScope
    placement: NativeChildPlacement | None = None
    authority: _Authority | None = None
    reservation: object | None = None
    fence: NativeChildScanFence | None = None
    retry_at: float = 0.0

    def preparing(self) -> bool:
        return self.placement is not None and self.placement.owns_preparation()

    def needs_fence(self, scanner: object, session: str) -> bool:
        return not self.preparing() and (self.fence is None or not self.fence.matches(scanner, session))

    def retry(self, now: float) -> bool:
        first_failure = not self.retry_at
        self.retry_at = now + 1.0
        return first_failure

    def bind_current(self, binding: NativeRenameBinding | None) -> NativeChildStep | None:
        move = self.placement
        if binding is not None and (move is None or move.binding == binding):
            if move is None:
                self.placement = NativeChildPlacement(binding)
            return None
        if move is not None and move.has_rename_to_commit():
            return move.discard_uncommitted()
        return NativeChildStep.RETRY


class NativeChildInventoryChange(Enum):
    NONE = auto()
    UNAVAILABLE = auto()
    DAMAGED = auto()


@dataclass(frozen=True)
class DamagedNativeRoot:
    pair_id: str | None
    name: str

    @property
    def key(self) -> str:
        return retirement_journal.native_root_key(ModelFile.build_file_id(self.name, self.pair_id))


class NativeChildRecovery(Generic[_Authority]):
    """Keep the pending journal inventory and exact recovery ownership.

    Scanner, permit and lifecycle effects belong to the caller. A live
    authority is carried with its attempt and is opaque to this owner.
    """

    def __init__(self) -> None:
        self._attempts: dict[str, NativeChildAttempt[_Authority]] = {}
        self._inventory_due = 0.0
        self.inventory_unavailable = False
        self._damaged: set[str] = set()
        self._damage_fences: dict[DamagedNativeRoot, NativeChildScanFence] = {}
        self._rescan_at: float | None = None

    def snapshot(self) -> tuple[tuple[str, NativeChildAttempt[_Authority]], ...]:
        return tuple(self._attempts.items())

    def find(self, file_id: str) -> NativeChildAttempt[_Authority] | None:
        return self._attempts.get(file_id)

    def remember(self, scope: NativeChildScope) -> None:
        self._attempts.setdefault(scope.file_id, NativeChildAttempt(scope))

    def register(self, attempt: NativeChildAttempt[_Authority]) -> None:
        self._attempts[attempt.scope.file_id] = attempt

    def release(self, file_id: str) -> None:
        self._attempts.pop(file_id, None)

    def close(self) -> None:
        for attempt in self._attempts.values():
            if attempt.placement is not None:
                attempt.placement.close_anchors()

    def retained_preparations(self, pair_id: str) -> int:
        return sum(attempt.scope.pair_id == pair_id and attempt.placement is not None
                   and attempt.placement.has_rename_to_commit() for attempt in self._attempts.values())

    def has_attempts(self) -> bool:
        return bool(self._attempts)

    def overlaps(self, source: str, final: str, ignore: NativeChildPlacement | None = None) -> bool:
        if not self._attempts:
            return False
        paths = os.path.realpath(source), os.path.realpath(final)
        return any(move is not None and move is not ignore
                   and local_path_pairs_overlap((move.binding.source, move.binding.final), paths)
                   for move in (attempt.placement for attempt in self._attempts.values()))

    def refresh_inventory(self, config_path: str | None, now: float) -> NativeChildInventoryChange:
        if now < self._inventory_due or not isinstance(config_path, str) or not config_path:
            return NativeChildInventoryChange.NONE
        names = retirement_journal.native_pending_names(config_path)
        was_unavailable = self.inventory_unavailable
        self.inventory_unavailable = names is None
        self._inventory_due = now + 1.0
        if names is None:
            return NativeChildInventoryChange.NONE if was_unavailable else NativeChildInventoryChange.UNAVAILABLE
        damaged = set()
        directory = os.path.dirname(os.path.abspath(config_path))
        for name, root_key in names.items():
            try:
                record = retirement_journal.read(os.path.join(directory, name))
                if record is not None:
                    self.remember(NativeChildScope.from_record(name, record))
            except (OSError, ValueError, TypeError, KeyError, IndexError):
                damaged.add(root_key)
        newly_damaged = bool(damaged - self._damaged)
        if not damaged:
            self._inventory_due = float("inf")
        if was_unavailable or self._damaged - damaged:
            self._rescan_at = 0.0
        self._damaged = damaged
        return NativeChildInventoryChange.DAMAGED if newly_damaged else NativeChildInventoryChange.NONE

    def rescan_due(self, now: float) -> bool:
        return self._rescan_at is not None and now >= self._rescan_at

    def rescan_failed(self, now: float) -> None:
        self._rescan_at = now + 1.0

    def rescan_sent(self) -> None:
        self._rescan_at = None

    def has_damage_fences(self) -> bool:
        return bool(self._damaged or self._damage_fences)

    def expired_damage_fences(self, scanner: object, session: str) -> Iterable[tuple[DamagedNativeRoot, int]]:
        for root, fence in tuple(self._damage_fences.items()):
            same_session = fence.matches(scanner, session)
            if root.key not in self._damaged or not same_session:
                del self._damage_fences[root]
                if same_session and fence.token is not None:
                    yield root, fence.token

    def unfenced_damage(self, roots: Iterable[DamagedNativeRoot]) -> Iterable[DamagedNativeRoot]:
        if self._damaged:
            for root in roots:
                if root not in self._damage_fences and root.key in self._damaged:
                    yield root

    def install_damage_fence(self, root: DamagedNativeRoot, fence: NativeChildScanFence) -> None:
        self._damage_fences[root] = fence
