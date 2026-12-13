"""Own an automatic move admission through its terminal model decision."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Iterator

from model import ModelError, ModelFile

from .retry_move import MoveFromStagingResult


class MoveReservationDenial(Enum):
    UNAVAILABLE = "move_boundary_unavailable"
    OWNED = "move_reservation_unavailable"


class AutomaticMoveOutcome(Enum):
    DEFERRED = "deferred"
    RETRY = "retry"
    PLACED = "placed"
    COMPLETED = "completed"
    SAME_PATH = "same_path"


_FAILED = (MoveFromStagingResult.FAILED, MoveFromStagingResult.CONFLICT)


@dataclass
class AutomaticMoveAttempt:
    result: MoveFromStagingResult | None = None

    def finish(self, result: MoveFromStagingResult, *, quiet: bool) -> AutomaticMoveOutcome:
        self.result = result
        if result == MoveFromStagingResult.COMPLETED:
            return AutomaticMoveOutcome.PLACED
        if result in _FAILED:
            return AutomaticMoveOutcome.RETRY
        if result == MoveFromStagingResult.ALREADY_COMPLETED:
            return AutomaticMoveOutcome.COMPLETED
        if result == MoveFromStagingResult.NO_MOVE_APPLICABLE:
            return AutomaticMoveOutcome.SAME_PATH if quiet else AutomaticMoveOutcome.COMPLETED
        self.result = MoveFromStagingResult.DEFERRED
        return AutomaticMoveOutcome.DEFERRED


class AutomaticMoveAttempts:
    """Keep only pre-admissions between calls. A running attempt owns its token."""

    def __init__(
            self, reserve: Callable[[str], object | None] | None, release: Callable[[str, object], None] | None,
            publish_pending: Callable[[ModelFile, bool], None], current_file: Callable[[str], ModelFile],
            stopped: Callable[[str, str | None], bool],
    ) -> None:
        self._reserve, self._release = reserve, release
        self._publish_pending, self._current_file, self._stopped = publish_pending, current_file, stopped
        self._pre_admissions: dict[str, object] = {}

    @property
    def available(self) -> bool:
        return self._reserve is not None and self._release is not None

    def pre_admitted(self, file_id: str) -> bool:
        return file_id in self._pre_admissions

    def _new_token(self, file_id: str) -> object:
        if self._reserve is None or self._release is None:
            return MoveReservationDenial.UNAVAILABLE
        return self._reserve(file_id) or MoveReservationDenial.OWNED

    def pre_admit(self, file: ModelFile) -> MoveReservationDenial | None:
        token = self._new_token(file.file_id)
        if isinstance(token, MoveReservationDenial):
            return token
        self._pre_admissions[file.file_id] = token
        file.final_move_pending = True
        return None

    def cancel_pre_admission(self, file: ModelFile) -> None:
        file_id = file.file_id
        token = self._pre_admissions.pop(file_id, None)
        if token is not None:
            self._finish(file, file_id, token, None)

    @contextmanager
    def running(self, file: ModelFile) -> Iterator[AutomaticMoveAttempt | MoveReservationDenial]:
        file_id = file.file_id
        pre_admitted = self._pre_admissions.pop(file_id, None)
        token = pre_admitted if pre_admitted is not None else self._new_token(file_id)
        if isinstance(token, MoveReservationDenial):
            yield token
            return
        attempt = AutomaticMoveAttempt()
        try:
            if pre_admitted is None:
                self._publish_pending(file, True)
            yield attempt
        finally:
            self._finish(file, file_id, token, attempt.result)

    def _finish(
            self, file: ModelFile, file_id: str, token: object, result: MoveFromStagingResult | None,
    ) -> None:
        assert self._release is not None
        try:
            if not self._retain_pending(file_id, result):
                self._publish_pending(file, False)
        finally:
            self._release(file_id, token)

    def _retain_pending(self, file_id: str, result: MoveFromStagingResult | None) -> bool:
        if result not in (MoveFromStagingResult.DEFERRED, *_FAILED):
            return False
        try:
            current = self._current_file(file_id)
        except ModelError:
            return True
        if current.explicitly_stopped or self._stopped(current.full_path, current.path_pair_id):
            return False
        return result == MoveFromStagingResult.DEFERRED or (
            current.file_id == file_id and current.parent is None
            and current.final_move_pending and not current.final_move_succeeded and current.complete_local_coverage
            and current.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADING, ModelFile.State.DOWNLOADED)
        )

    def close(self) -> None:
        pending, self._pre_admissions = self._pre_admissions, {}
        if self._release is not None:
            with ExitStack() as release:
                for file_id, token in pending.items():
                    release.callback(self._release, file_id, token)
