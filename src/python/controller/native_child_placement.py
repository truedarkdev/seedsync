"""Receipt-driven settlement of an already admitted native child rename."""

from __future__ import annotations

from concurrent.futures import Future
from enum import Enum, auto
from typing import Literal

from .move_copy_ownership import MoveCopyAttempt
from .retirement_journal import NativeRenameBinding, NativeRenameReceipt


class NativeChildStep(Enum):
    IDLE = auto()
    WAITING = auto()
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
        self._verification: Future[NativeRenameReceipt | Literal[False] | None] | None = None
        self._receipt: NativeRenameReceipt | None = None
        self._handoff: Future[None] | None = None

    def poll(self) -> NativeChildStep:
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
                return NativeChildStep.UNTOUCHED
            if outcome is False:
                return NativeChildStep.RETRY
            self._receipt = outcome
        return NativeChildStep.IDLE if self._receipt is None else NativeChildStep.VERIFIED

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
