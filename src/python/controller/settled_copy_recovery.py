"""Own verified v2 copy completion from the placement lane through projection."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
import errno
from typing import Callable, Iterator, Mapping, MutableMapping, Sized

from model import ModelFile

from . import retirement_journal
from .controller_persist import ControllerPersist, FolderIntentWrite
from .move_copy_ownership import MoveCopyAttempt
from .placement_boundary import PlacementControls, PlacementFence
from .placement_completion import DownloadCompletion, PlacementOperation
from .retirement_journal import PreparedCopyRecovery
from .scan import ScannerProcess


@dataclass(frozen=True)
class CopyRecoveryPaths:
    source: str
    final: str
    journal: str
    roots: tuple[str, str]
    context: list


@dataclass(frozen=True)
class CopyRecoverySource:
    job_identity: tuple[int, str] | None
    remote_size: int | None
    remote_modified_at: datetime | None

    def matches(self, file: ModelFile, job_identity: tuple[int, str] | None) -> bool:
        return (file.is_dir and not file.explicitly_stopped and job_identity == self.job_identity
                and file.remote_size == self.remote_size and file.remote_modified_timestamp == self.remote_modified_at)


@dataclass(frozen=True)
class CopyRecoverySavedIntent:
    path: str
    identity: tuple[str, str]


@dataclass(frozen=True)
class CopyRecoveryProjection:
    fence: PlacementFence
    retired_saved_intent: bool


@dataclass(frozen=True)
class CopyRecoveryState:
    local: tuple[ScannerProcess, str]
    remote: tuple[ScannerProcess, str]
    statuses: object
    idle_authoritative: bool
    receipts: tuple[tuple[str, int] | None, tuple[str, int] | None]


class CopyRecoveryAdmission:
    """Rejoin the same proof at namespace acceptance, marker claim and publication."""

    def __init__(
            self, paths: CopyRecoveryPaths, fence: PlacementFence, observe: Callable[[], CopyRecoveryState],
            permit: Callable[[Callable[[PlacementControls], bool], None], bool | None],
            layout_is_disjoint: Callable[[], bool],
            *, source: CopyRecoverySource | None = None, saved_intent: CopyRecoverySavedIntent | None = None,
    ) -> None:
        self.paths, self.fence = paths, fence
        self.source, self.saved_intent = source, saved_intent
        self._observe, self._permit = observe, permit
        self.layout_is_disjoint = layout_is_disjoint
        self._initial = observe()

    def binding(self) -> tuple[object, ...]:
        fence, initial = self.fence, self._initial
        return (self.paths, fence.refresh_generation, fence.lifecycle_epochs,
                (id(initial.statuses), initial.statuses), initial.local, initial.remote,
                initial.receipts, self.source, self.saved_intent)

    def saved_record_is_current(self, identities: Mapping[str, tuple[str, str]], path: str | None) -> bool:
        saved = self.saved_intent
        return (identities.get(self.fence.child_id) == (saved.identity if saved is not None else None)
                and (saved is None or saved.path == path))

    def matches_publication(self, file: ModelFile | None, job_identity: tuple[int, str] | None) -> bool:
        return self.source is not None and file is not None and self.source.matches(file, job_identity)

    def has_reservation_conflict(
            self, reservations: Mapping[str, object], overlaps: Callable[[object, str], bool],
    ) -> bool:
        fence = self.fence
        return (fence.child_id in reservations or
                any(fence.scope.overlaps_path(other) or overlaps(owner, fence.child_id)
                    for other, owner in reservations.items()))

    def reserve(
            self, reservations: MutableMapping[str, object], overlaps: Callable[[object, str], bool],
    ) -> None:
        """Reserve the overlapping paths before the worker touches a marker."""
        if self.has_reservation_conflict(reservations, overlaps):
            raise retirement_journal.CopyRecoveryPermitUnavailable(errno.EAGAIN, "copy recovery path owned", self.paths.journal)
        reservations[self.fence.child_id] = self.fence.scope

    def sessions_current(self) -> bool:
        state = self._observe()
        return self.fence.is_current() and state.local == self._initial.local and state.remote == self._initial.remote

    def authorize(
            self, proof: PreparedCopyRecovery, apply: Callable[[PlacementControls], bool], *,
            publishing_lane: MoveCopyAttempt | None = None,
    ) -> bool:
        if not proof.namespace_is_current():
            return False

        def decide(controls: PlacementControls) -> bool:
            state = self._observe()
            scope = self.fence.scope
            return (isinstance(controls.queued, Sized) and len(controls.queued) <= 64
                    and self.fence.is_current() and not controls.stopped(scope.child, scope.pair_id)
                    and not controls.overlaps(scope) and state.idle_authoritative
                    and state.statuses is self._initial.statuses and state.local == self._initial.local
                    and (publishing_lane is None or state.remote == self._initial.remote
                         and state.receipts == self._initial.receipts and publishing_lane.available())
                    and apply(controls))

        decision = self._permit(decide, None)
        if decision is None:
            raise retirement_journal.CopyRecoveryPermitUnavailable(errno.EAGAIN, "copy recovery permit busy")
        return decision

    def accept(self, proof: PreparedCopyRecovery) -> bool:
        return self.authorize(proof, lambda _: True)


class SettledCopyRecovery:
    """Commit durable state once, then release the current projection to Controller."""

    def __init__(self) -> None:
        self._ready: dict[str, CopyRecoveryProjection] = {}
        self._projecting: CopyRecoveryProjection | None = None
        self._closed = False

    @property
    def projection_due(self) -> bool:
        return bool(self._ready) or self._projecting is not None

    def check(
            self, lane: MoveCopyAttempt, admission: CopyRecoveryAdmission,
            claim: Callable[[PlacementControls, bool], bool], release: Callable[[], None],
            publish: Callable[[PlacementControls, bool], bool],
            persist: ControllerPersist,
    ) -> PreparedCopyRecovery | None:
        paths = admission.paths
        key = admission.binding()
        source, saved_intent = admission.source, admission.saved_intent
        if self._closed:
            raise OSError(errno.EAGAIN, "copy recovery is closed", paths.journal)

        @contextmanager
        def install(proof: PreparedCopyRecovery, replace_marker: Callable[[], None]) -> Iterator[None]:
            if not admission.authorize(proof, lambda controls: claim(controls, False)):
                raise OSError(errno.EAGAIN, "copy recovery authority changed", paths.journal)
            try:
                if not proof.namespace_is_current():
                    raise OSError(errno.EAGAIN, "copy recovery namespace changed", paths.journal)
                replace_marker()
                yield
            finally:
                release()

        def read(cancelled: Callable[[], bool]) -> PreparedCopyRecovery | None:
            def checkpoint() -> None:
                if cancelled() or self._closed or (source is not None and not admission.sessions_current()):
                    raise OSError(errno.EAGAIN, "copy recovery proof superseded", paths.journal)

            checkpoint()
            proof = retirement_journal.prepare_copy_recovery(
                paths.source, paths.final, paths.journal, paths.context, paths.roots,
                admission.accept, install, admission.layout_is_disjoint,
                checkpoint=checkpoint if source is not None else None,
            )
            if proof is None or not proof.detached_confirmation:
                return proof
            assert source is not None

            def finish(revoke: Callable[[], bool] | None = None) -> bool:
                still_current = proof.prepare_confirmation(layout_is_disjoint=admission.layout_is_disjoint, checkpoint=checkpoint)
                if still_current is None:
                    raise OSError(errno.EAGAIN, "copy recovery Final changed before publication", paths.final)
                checkpoint()
                if not admission.authorize(proof, lambda controls: claim(controls, True), publishing_lane=lane):
                    return False
                try:
                    if not still_current():
                        raise OSError(errno.EAGAIN, "copy recovery Final changed during admission", paths.final)
                    if revoke is not None and (not revoke() or not still_current()):
                        return False
                    return admission.authorize(
                        proof, lambda controls: publish(controls, revoke is not None), publishing_lane=lane,
                    )
                finally:
                    release()

            if saved_intent is None:
                published = finish()
            else:
                edit = FolderIntentWrite(admission.fence.child_id, None)
                expected = saved_intent.identity

                def permit(replace_file: Callable[[], bool]) -> bool:
                    # Only this path is claimed during the ordered replacement.
                    return finish(lambda: replace_file() and persist.join_revocation(edit, expected))

                published = persist.try_folder_intent_write(saved_intent.path, edit, permit)
            if not published:
                raise retirement_journal.CopyRecoveryPermitUnavailable(
                    errno.EAGAIN, "copy recovery authority changed", paths.journal,
                )
            return replace(proof, published=True)

        future = lane.check_copy_recovery(key, read)
        if future is None:
            raise OSError(errno.EAGAIN, "copy retirement proof pending", paths.journal)
        try:
            return future.result()
        except retirement_journal.CopyRecoveryPermitUnavailable:
            lane.check_copy_recovery(key, read)
            raise

    def commit(
            self, persist: ControllerPersist, fence: PlacementFence, completed_at: Callable[[], datetime],
            *, retired_saved_intent: bool = False,
    ) -> bool:
        file_id = fence.child_id
        if self._closed or file_id in persist.final_move_succeeded_file_names:
            return False
        if file_id not in persist.downloaded_timestamps:
            persist.downloaded_timestamps[file_id] = completed_at().timestamp()
        persist.display_progress_floors.pop(file_id, None)
        persist.extracted_file_names.discard(file_id)
        persist.move_failure_counts.pop(file_id, None)
        PlacementOperation(persist, file_id).commit(DownloadCompletion.PLACED)
        self._ready[file_id] = CopyRecoveryProjection(fence, retired_saved_intent=retired_saved_intent)
        return True

    @contextmanager
    def project_next(self, persist: ControllerPersist) -> Iterator[CopyRecoveryProjection | None]:
        """Claim one FIFO receipt with refresh fenced through its projection."""
        if self._closed or self._projecting is not None or not self._ready:
            yield None
            return
        file_id = next(iter(self._ready))
        projection = self._ready.pop(file_id)
        if (not projection.fence.is_current() or file_id not in persist.final_move_succeeded_file_names
                or file_id in persist.stopped_file_names):
            yield None
            return
        self._projecting = projection
        try:
            yield projection
        finally:
            self._projecting = None

    def close(self) -> None:
        self._closed = True
        self._ready.clear()
