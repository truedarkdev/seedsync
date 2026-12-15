"""Own an automatic move admission through its terminal model decision."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import AbstractSet, Callable, Iterator, NamedTuple, TYPE_CHECKING

from model import ModelError, ModelFile

from .pending_completion_proof import CompletionRoute
from .placement_completion import DownloadCompletion, commit_terminal_markers
from .retry_move import MoveFromStagingResult

if TYPE_CHECKING:
    from .completion_retirement import CompletionEntry
    from .controller_persist import ControllerPersist
    from .pending_completion import PendingCompletions
    from .root_move_retries import RootMoveRetries
    from .scan.final_visibility import FinalMoveVisibility


class MoveReservationDenial(Enum):
    UNAVAILABLE = "move_boundary_unavailable"
    OWNED = "move_reservation_unavailable"


_FAILED = (MoveFromStagingResult.FAILED, MoveFromStagingResult.CONFLICT)
_PENDING = (MoveFromStagingResult.DEFERRED, *_FAILED)


class MoveExecution(NamedTuple):
    result: MoveFromStagingResult | None
    lifecycle_current: bool = True


class AutomaticMoveOutcome(Enum):
    DEFER = "defer"
    RETRY = "retry"
    LOCAL = "local"
    SHARED_PATH = "shared_path"
    EXISTING_FINAL = "existing_final"
    PUBLISHED_FINAL = "published_final"

    @classmethod
    def resolve(
        cls, result: MoveFromStagingResult, *, prior_final: bool, quiet: bool,
    ) -> AutomaticMoveOutcome:
        if result is MoveFromStagingResult.DEFERRED:
            return cls.DEFER
        if result in _FAILED:
            return cls.RETRY
        if result is MoveFromStagingResult.COMPLETED:
            return cls.PUBLISHED_FINAL
        if quiet and result is MoveFromStagingResult.NO_MOVE_APPLICABLE:
            return cls.SHARED_PATH
        return cls.EXISTING_FINAL if prior_final else cls.LOCAL

    @property
    def placed(self) -> bool:
        return self in (self.EXISTING_FINAL, self.PUBLISHED_FINAL)


@dataclass(frozen=True, slots=True)
class AutomaticMoveMarkers:
    """Apply one automatic outcome within the existing model update transaction."""

    persist: ControllerPersist
    retries: RootMoveRetries
    pending: PendingCompletions
    visibility: FinalMoveVisibility
    failure_limit: int
    retry_delays: tuple[int, ...]

    def _retain_entry(self, file_id: str, entry: CompletionEntry) -> None:
        self.persist.final_move_succeeded_file_names.discard(file_id)
        self.visibility.revoke(file_id)
        self.pending.add(entry)

    def retain(self, file_id: str, entry: CompletionEntry, outcome: AutomaticMoveOutcome) -> bool:
        self._retain_entry(file_id, entry)
        if outcome is AutomaticMoveOutcome.RETRY:
            self.retries.failed(file_id, self.persist.move_failure_counts, self.failure_limit, self.retry_delays, datetime.now())
            return True
        request_rescan = file_id not in self.retries.deferred
        self.retries.deferred.add(file_id)
        return request_rescan

    def park_collision(self, file_id: str, entry: CompletionEntry) -> None:
        self._retain_entry(file_id, entry)
        self.persist.move_failure_counts[file_id] = self.failure_limit
        self.retries.reset(file_id)

    def failed_files(self) -> set[str]:
        return {file_id for file_id, count in self.persist.move_failure_counts.items() if count >= self.failure_limit}

    def clear_retry(self, file_id: str) -> set[str]:
        self.persist.move_failure_counts.pop(file_id, None)
        self.retries.reset(file_id)
        return self.failed_files()

    def complete(self, file_id: str, outcome: AutomaticMoveOutcome) -> bool:
        if outcome is AutomaticMoveOutcome.SHARED_PATH:
            self.persist.resume_source_identities.pop(file_id, None)
        completion = DownloadCompletion.PLACED if outcome.placed else DownloadCompletion.LOCAL
        return commit_terminal_markers(self.persist, file_id, completion)


class _PreAdmission(NamedTuple):
    token: object
    candidate: ModelFile
    route: CompletionRoute


class AutomaticMoveAttempts:
    """Track admissions and physical attempts for a model update."""

    def __init__(
            self, reserve: Callable[[str], object | None] | None, release: Callable[[str, object], None] | None,
            publish_pending: Callable[[ModelFile, bool], None], current_file: Callable[[str], ModelFile],
            stopped: Callable[[str, str | None], bool], prior_final: AbstractSet[str],
    ) -> None:
        self._reserve, self._release = reserve, release
        self._publish_pending, self._current_file, self._stopped = publish_pending, current_file, stopped
        self._prior_final = prior_final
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
    ) -> AutomaticMoveOutcome | None:
        """Use the candidate's Final proof when no reserved move needs to run."""
        if (not self.available or self.pre_admitted(file.file_id) or not retirement_known
                or file.parent is not None or file.is_dir or file.state != ModelFile.State.DOWNLOADED
                or file.complete_local_coverage is not True or file.remote_size is None or file.local_size != file.remote_size):
            return None
        origin, mtime = read_origin(file.file_id, file)
        if origin != "final":
            return None
        if recovering:
            settled = confirm_retirement(file.name, file.path_pair_id, file.remote_size, mtime) if confirm_retirement is not None else None
            if type(settled) is not bool:
                return None
            if settled:
                return AutomaticMoveOutcome.EXISTING_FINAL
        return AutomaticMoveOutcome.EXISTING_FINAL if file.file_id in self._prior_final else AutomaticMoveOutcome.LOCAL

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
            self, file: ModelFile, place: Callable[[], MoveExecution], *, quiet: bool,
    ) -> Iterator[AutomaticMoveOutcome | MoveReservationDenial | None]:
        """Keep the reservation until the caller applies the physical result."""
        file_id = file.file_id
        pre_admitted = self._pre_admissions.pop(file_id, None)
        token = pre_admitted.token if pre_admitted is not None else self._new_token(file_id)
        if isinstance(token, MoveReservationDenial):
            yield token
            return
        result = None
        superseded = False
        try:
            if pre_admitted is None:
                self._publish_pending(file, True)
            result, lifecycle_current = place()
            if result is not None:
                if not isinstance(result, MoveFromStagingResult):
                    result = MoveFromStagingResult.DEFERRED
                if not quiet:
                    self._attempted.add(file_id)
            if not lifecycle_current or result in _PENDING:
                stopped = self._stopped(file.full_path, file.path_pair_id) or (
                    lifecycle_current and self._modeled_stop(file_id)
                )
                superseded = not lifecycle_current and not stopped
                if superseded or (stopped and result is not MoveFromStagingResult.COMPLETED):
                    result = None
            yield AutomaticMoveOutcome.resolve(
                result, prior_final=file_id in self._prior_final, quiet=quiet,
            ) if result is not None else None
        finally:
            if superseded:
                assert self._release is not None
                self._release(file_id, token)
            else:
                self._finish(file, file_id, token, result)

    def _modeled_stop(self, file_id: str) -> bool:
        try:
            current = self._current_file(file_id)
        except ModelError:
            return False
        return current.file_id == file_id and current.explicitly_stopped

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
        if result not in _PENDING:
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
