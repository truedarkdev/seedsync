"""Own preparation and settlement receipts for one native child placement."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import ExitStack
from enum import Enum, auto
import os
from typing import Literal

from .move_copy_ownership import MoveCopyAttempt
from .placement_publication import PreparedNativeRename, prepare_native_child_rename
from .retirement_journal import NativeRenameBinding, NativeRenameReceipt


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
