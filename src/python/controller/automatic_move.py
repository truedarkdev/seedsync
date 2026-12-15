"""Own an automatic move admission through its terminal model decision."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from enum import Enum
from typing import Callable, Iterator, NamedTuple

from model import ModelError, ModelFile

from .pending_completion_proof import CompletionRoute
from .placement_completion import DownloadCompletion
from .retry_move import MoveFromStagingResult


class MoveReservationDenial(Enum):
    UNAVAILABLE = "move_boundary_unavailable"
    OWNED = "move_reservation_unavailable"


_FAILED = (MoveFromStagingResult.FAILED, MoveFromStagingResult.CONFLICT)


class _PreAdmission(NamedTuple):
    token: object
    candidate: ModelFile
    route: CompletionRoute


class AutomaticMoveAttempts:
    """Track admissions and physical attempts for a model update."""

    def __init__(
            self, reserve: Callable[[str], object | None] | None, release: Callable[[str, object], None] | None,
            publish_pending: Callable[[ModelFile, bool], None], current_file: Callable[[str], ModelFile],
            stopped: Callable[[str, str | None], bool],
    ) -> None:
        self._reserve, self._release = reserve, release
        self._publish_pending, self._current_file, self._stopped = publish_pending, current_file, stopped
        self._pre_admissions: dict[str, _PreAdmission] = {}
        self._attempted: set[str] = set()

    @property
    def available(self) -> bool:
        return self._reserve is not None and self._release is not None

    def pre_admitted(self, file_id: str) -> bool:
        return file_id in self._pre_admissions

    def pre_admitted_route(self, file: ModelFile) -> CompletionRoute | None:
        admission = self._pre_admissions.get(file.file_id)
        return admission.route if admission is not None and admission.candidate is file else None

    def attempted(self, file_id: str) -> bool:
        return file_id in self._attempted

    def existing_final(
            self, file: ModelFile, read_origin: Callable[[str, ModelFile], tuple[str, int | None]],
            confirm_retirement: Callable[[str, str | None, int, int | None], bool | None] | None, *,
            retirement_known: bool, recovering: bool,
    ) -> DownloadCompletion | None:
        """Use the candidate's Final proof when no reserved move needs to run."""
        if (not self.available or self.pre_admitted(file.file_id) or not retirement_known
                or file.parent is not None or file.is_dir or file.state != ModelFile.State.DOWNLOADED
                or file.complete_local_coverage is not True or file.remote_size is None or file.local_size != file.remote_size):
            return None
        origin, mtime = read_origin(file.file_id, file)
        if origin != "final":
            return None
        if not recovering:
            return DownloadCompletion.LOCAL
        settled = confirm_retirement(file.name, file.path_pair_id, file.remote_size, mtime) if confirm_retirement is not None else None
        if type(settled) is bool:
            return DownloadCompletion.PLACED if settled else DownloadCompletion.LOCAL
        return None

    def _new_token(self, file_id: str) -> object:
        if self._reserve is None or self._release is None:
            return MoveReservationDenial.UNAVAILABLE
        return self._reserve(file_id) or MoveReservationDenial.OWNED

    def pre_admit(self, file: ModelFile, route: CompletionRoute) -> MoveReservationDenial | None:
        token = self._new_token(file.file_id)
        if isinstance(token, MoveReservationDenial):
            return token
        self._pre_admissions[file.file_id] = _PreAdmission(token, file, route)
        file.final_move_pending = True
        return None

    def cancel_pre_admission(self, file: ModelFile) -> None:
        file_id = file.file_id
        admission = self._pre_admissions.pop(file_id, None)
        if admission is not None:
            self._finish(file, file_id, admission.token, None)

    @contextmanager
    def execute(
            self, file: ModelFile, place: Callable[[], MoveFromStagingResult | None], *, count_as_attempt: bool,
    ) -> Iterator[MoveFromStagingResult | MoveReservationDenial | None]:
        """Keep the reservation until the caller applies the physical result."""
        file_id = file.file_id
        pre_admitted = self._pre_admissions.pop(file_id, None)
        token = pre_admitted.token if pre_admitted is not None else self._new_token(file_id)
        if isinstance(token, MoveReservationDenial):
            yield token
            return
        result = None
        try:
            if pre_admitted is None:
                self._publish_pending(file, True)
            result = place()
            if result is not None:
                if not isinstance(result, MoveFromStagingResult):
                    result = MoveFromStagingResult.DEFERRED
                if count_as_attempt:
                    self._attempted.add(file_id)
            yield result
        finally:
            self._finish(file, file_id, token, result)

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
                for file_id, admission in pending.items():
                    release.callback(self._release, file_id, admission.token)
