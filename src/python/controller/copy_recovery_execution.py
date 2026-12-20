"""Join settled-copy custody to current scanner, command and model authority."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING

from .placement_commands import PlacementCommandScope
from .settled_copy_recovery import CopyRecoveryAdmission, CopyRecoverySavedIntent
from .storage_geometry import linux_mountinfo_roots, retry_root_layout_is_disjoint, retry_root_logical_scopes

if TYPE_CHECKING:
    from .lftp_operation_settlement import LftpOperation
    from .move_copy_ownership import MoveCopyAttempt
    from .native_child_placement import NativeChildRecovery
    from .pair_activity import PairActivityReader
    from .placement_authority import PlacementAuthority
    from .placement_boundary import PlacementControls
    from .placement_paths import PlacementPaths
    from .placement_projection import PlacementProjection
    from .retirement_journal import PreparedCopyRecovery
    from .settled_copy_recovery import CopyRecoveryPaths, CopyRecoverySource, CopyRecoveryState, SettledCopyRecovery


@dataclass(frozen=True)
class CopyRecoveryResumes:
    persist_path: Callable[[], str | None]
    write_ids: Callable[[], Iterable[str]]
    startup_read_pending: Callable[[str], bool]
    startup_ids: Callable[[], Iterable[str]]
    deferred_ids: Callable[[], Iterable[str]]
    operations: Callable[[], Iterable[LftpOperation]]

    def overlaps(self, scope: PlacementCommandScope, saved_ids: Iterable[str], except_saved_id: str | None) -> bool:
        if any(file_id != except_saved_id and scope.overlaps_path(file_id) for file_id in saved_ids):
            return True
        if except_saved_id is not None and self.startup_read_pending(except_saved_id):
            return True
        if any(scope.overlaps_path(file_id) for file_id in self.write_ids()):
            return True
        return except_saved_id is not None and (
            any(scope.overlaps_path(file_id) for file_id in self.startup_ids())
            or any(scope.overlaps_path(file_id) for file_id in self.deferred_ids())
            or any(operation.action != "status" and scope.overlaps_path(operation.file_id) for operation in self.operations())
        )


@dataclass(frozen=True)
class CopyRecoveryModel:
    files: PlacementProjection
    retire_pending: Callable[[str], None]
    clear_pending_floor: Callable[[str], None]
    clear_resume: Callable[[str], None]
    wake_turn: Callable[[], None]


@dataclass
class CopyRecoveryExecution:
    owner: SettledCopyRecovery
    native: NativeChildRecovery
    authority: PlacementAuthority
    paths: Callable[[], PlacementPaths]
    observe: Callable[[str], CopyRecoveryState]
    activity: Callable[[], PairActivityReader]
    resumes: CopyRecoveryResumes
    projection: CopyRecoveryModel
    clock: Callable[[], datetime]

    def _resume_current(self, admission: CopyRecoveryAdmission, retired: bool = False) -> bool:
        fence = admission.fence
        intents = self.authority.persist.folder_resume_intents
        except_saved = fence.child_id if admission.saved_intent is not None else None
        current = (fence.child_id not in intents if retired else
                   admission.saved_record_is_current(intents, self.resumes.persist_path()))
        return current and not self.resumes.overlaps(fence.scope, intents, except_saved)

    def check(
            self, name: str, pair_id: str, source: Callable[[], CopyRecoverySource | None],
            lane: MoveCopyAttempt, paths: CopyRecoveryPaths,
    ) -> PreparedCopyRecovery | None:
        publication_source = source()
        scope = PlacementCommandScope.retry(name, pair_id, retry_root_logical_scopes(name, *paths.roots))
        fence = self.authority.fence(scope)
        file_id = fence.child_id
        peers = self.paths().peers(pair_id)
        persist, moves = self.authority.persist, self.authority.moves
        saved_intent = None
        if publication_source is not None:
            resume_path = self.resumes.persist_path()
            saved = persist.folder_resume_intents.get(file_id)
            if resume_path is not None and saved is not None:
                saved_intent = CopyRecoverySavedIntent(resume_path, saved)
            if self.resumes.overlaps(scope, persist.folder_resume_intents, file_id if saved_intent is not None else None):
                publication_source = saved_intent = None
        admission = CopyRecoveryAdmission(
            paths, fence, partial(self.observe, pair_id), self.authority.decide,
            lambda: retry_root_layout_is_disjoint(name, *paths.roots, peers, linux_mountinfo_roots()),
            source=publication_source, saved_intent=saved_intent,
        )

        def claim(controls: PlacementControls, publishing: bool) -> bool:
            if publishing:
                if not self._ready(admission, controls):
                    return False
            elif admission.saved_intent is not None and not self._resume_current(admission):
                return False
            admission.reserve(moves.entries, moves.overlaps)
            return True

        return self.owner.check(
            lane, admission, claim, partial(moves.release, file_id, scope), partial(self.commit, admission), persist,
        )

    def _ready(
            self, admission: CopyRecoveryAdmission, controls: PlacementControls, *, retired: bool = False,
    ) -> bool:
        fence, paths = admission.fence, admission.paths
        file_id, scope = fence.child_id, fence.scope
        moves, activity = self.authority.moves, self.activity()
        if (activity.work.reserved(scope.pair_id) or not self._resume_current(admission, retired)
                or self.native.unresolved_root(scope.pair_id, scope.root)
                or self.native.overlaps_bound_paths(paths.source, paths.final)
                or admission.has_reservation_conflict(moves.entries, moves.overlaps)):
            return False
        published, job = self.projection.files.model().published_file_with_job_identity(file_id)
        return admission.matches_publication(published, job) and not any(
            scope.overlaps_path(value) for value in activity.busy_ids(
                scope.pair_id, ignored_pending_completion_file_id=file_id,
                ignored_deferred_move_file_id=file_id, publication_controls=controls,
            )
        )

    def commit(
            self, admission: CopyRecoveryAdmission, controls: PlacementControls, retired: bool = False,
    ) -> bool:
        fence = admission.fence
        if retired != (admission.saved_intent is not None):
            return False
        # The permit owns the reservation map. Consume just this worker's
        # claim before checking for competing owners and applying markers.
        entries = self.authority.moves.entries
        if entries.get(fence.child_id) is not fence.scope:
            return False
        del entries[fence.child_id]
        if not self._ready(admission, controls, retired=retired):
            return False
        if not self.owner.commit(self.authority.persist, fence, self.clock, retired_saved_intent=retired):
            return False
        # A scan can already show this folder as downloaded. Retire the
        # matched job at commit, even if projection occurs on the next turn.
        self.projection.retire_pending(fence.child_id)
        return True

    def project(self, publications: list[Callable[[], None]]) -> None:
        if not self.owner.projection_due:
            return
        effects, authority = self.projection, self.authority
        persist, files = authority.persist, effects.files
        with ExitStack() as projection_scope:
            with authority.refresh.lock:
                projection = projection_scope.enter_context(self.owner.project_next(persist))
            if projection is not None:
                fence = projection.fence
                scope, file_id = fence.scope, fence.child_id
                file = files.root(file_id, scope.root, scope.pair_id)
                files.clear_retry(file_id, False)
                effects.clear_pending_floor(file_id)
                if (projection.retired_saved_intent
                        and not self.resumes.overlaps(scope, persist.folder_resume_intents, None)):
                    effects.clear_resume(file_id)
                files.publish_durable(file, project_history=True)
                publications.append(files.wake_effect())
        if self.owner.projection_due:
            publications.append(effects.wake_turn)
