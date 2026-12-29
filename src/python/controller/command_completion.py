"""Own command completion markers, presentation fences, and selected ownership."""

from __future__ import annotations

import json
import os
import sys
import time
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from itertools import chain
from typing import TYPE_CHECKING, Callable, Optional, Protocol

from transfer.observation import requires_census
from model import ModelFile

from . import stage_publication
from .child_resume import child_census_inventory
from .final_leaf_inventory import lookup_scan_child, matches_portable_final_identity
from .pair_activity import PairActivity
from .pair_work import pair_path
from .placement_artifacts import staging_artifacts_present
from .placement_commands import retry_paths_overlap
from .placement_completion import PlacementHistory
from .folder_storage import FolderStorageCheck, PeerTarget, QueuedTarget
from .queue_staging import FolderLeaf
from .staging_leaf_proof import verified_complete_transfer_tree
from .storage_geometry import (
    backing_directory, path_contains, placement_path_parts, retry_root_logical_scopes, safe_local_candidate,
)

if TYPE_CHECKING:
    from logging import Logger

    from model.transfer import TransferStatus
    from model import Model
    from system import SystemFile

    from .child_resume import CensusRoots, ChildResumeOwner
    from .controller_persist import ControllerPersist
    from .download_start_lifecycle import DownloadStartLifecycle
    from .final_folder_presentation import FinalPresentationSources
    from .lftp_operation_owner import LftpOperationOwner
    from .lftp_status_intake import LftpStatusState
    from .model_builder import ModelBuilder
    from .model_updater import ModelUpdater
    from .pair_work import PairWork
    from .path_pair_refresh import PathPairRefreshRequests
    from .pending_completion import PendingCompletions
    from .pending_completion_floor import PendingCompletionProgress
    from .placement_completion import PlacementCompletion
    from .placement_paths import PlacementPaths
    from .queue_dispatch_registry import QueueDispatchRegistry
    from .queue_retry import DeferredQueueOwner
    from .root_move_retries import RootMoveRetries
    from .scan import ScannerProcess
    from .scan.final_visibility import FinalMoveVisibility
    from .storage_geometry import MountRoots


def clear_owned_floor(
        progress: PendingCompletionProgress, model: Model | None, file_id: str, *, invalidate: bool = False,
) -> None:
    expected_identity = progress.clear(file_id, invalidate=invalidate)
    if expected_identity is None:
        return
    clear_provenance = getattr(model, "clear_published_file_job_identity_if_matches", None)
    if callable(clear_provenance):
        try:
            clear_provenance(file_id, expected_identity)
        except (AttributeError, TypeError):
            pass


def owns_completion_publication(
        pending: PendingCompletions, progress: PendingCompletionProgress, file_id: str,
) -> bool:
    """Read the exact retired-job owner without inspecting other published rows."""
    return isinstance(file_id, str) and file_id in pending and progress.record(file_id).publication is not None


def pending_mirror_child(
        file: ModelFile, pending: PendingCompletions, builder: ModelBuilder,
        stopped: Callable[[str, str | None], bool], *, manual_delete_local: bool,
) -> bool:
    """Local adoption ends the scan wait before individual moves acquire native custody."""
    if file.parent is None or not file.remote_present or not pending:
        return False
    pair = file.path_pair_id
    root, *parts = file.full_path.split("/")
    key = ModelFile.build_file_id(root, pair)
    retired = pending.folders.mirror(key)
    if retired is None or not pending.contains_scope(root, pair) or stopped(root, pair):
        return False
    # A committed sibling can be selected again while other leaves wait.
    # Require the actual Final source, independent of displayed progress.
    remote, local = builder.get_remote_source_root(key), builder.get_local_source_root(key)
    owner = file
    for part in parts:
        if (remote is None or local is None or local.has_staging_collision
                or remote.scan_incomplete or local.scan_incomplete):
            return True
        if local.is_staging or local.has_staging_origin:
            manual_delete_local = False
        if owner.parent is not None:
            owner = owner.parent
        remote, _ = lookup_scan_child(remote, part)
        local, _ = lookup_scan_child(local, part)
    if (remote is None or local is None or local.status_sidecar_ready or local.has_staging_collision
            or remote.scan_incomplete or local.scan_incomplete):
        return True
    if matches_portable_final_identity(remote, local):
        return False
    # Manual cleanup of a known partial leaf still goes through Delete
    # Local's overlap checks and its size-bound worker proof.
    return not (manual_delete_local and not retired.stage_adopted and retired.custody is None
                and not (owner.final_move_pending or owner.final_move_active or owner.current_child_active)
                and not (file.is_dir or local.is_dir or remote.is_dir or local.is_staging or local.has_staging_origin)
                and file.state == ModelFile.State.DEFAULT and not file.complete_local_coverage
                and 0 < local.size < remote.size and file.local_size == local.size and file.remote_size == remote.size
                and builder.get_active_source_root(key) is None)


class CompletionBusy(Protocol):
    def __call__(self, pair_id: str | None, *, ignored_pending_completion_file_id: str | None = None,
                 ignored_deferred_move_file_id: str | None = None, ignored_move_attempt: object | None = None) -> set[str]: ...


@dataclass(frozen=True)
class CompletionPublication:
    advance: Callable[[str], None]
    observe_completion: Callable[[str, str, dict[str, object]], None]
    publish_visibility: Callable[[], None]
    mark_publication: Callable[[str], None]
    record_publication: Callable[[str], None]
    clear_extracted: Callable[[ModelFile], None]


@dataclass(frozen=True)
class CommandCompletions:
    persist: ControllerPersist
    pending: PendingCompletions
    progress: PendingCompletionProgress
    retries: RootMoveRetries
    builder: ModelBuilder
    model: Model
    paths: PlacementPaths
    starts: DownloadStartLifecycle
    visibility: FinalMoveVisibility
    scanner: ScannerProcess
    updater: ModelUpdater | None
    native_updater: bool
    progressive: bool
    failure_limit: int
    logger: Logger
    effects: CompletionPublication

    def clear_retry(self, file_id: str, *, clear_failure_marker: bool = True) -> None:
        """Retire the retry state for one completed canonical file."""
        self.retries.reset(file_id, self.persist.move_failure_counts if clear_failure_marker else None)

    def publish_placement(
            self, file: ModelFile, completion: PlacementCompletion,
    ) -> None:
        if completion.history is PlacementHistory.PROJECT:
            self.builder.set_downloaded_timestamps(self.persist.downloaded_timestamps)
        if file.parent is None:
            with suppress(Exception):
                self.effects.observe_completion(
                    file.file_id, "downloaded_marker_added",
                    {"marker_mutation": "inserted", "captured_monotonic_ns": time.monotonic_ns()},
                )
        if completion.published:
            self.visibility.awaiting_scan.add(file.file_id)
            if completion.request_scans:
                self.effects.mark_publication(file.file_id)
            else:
                self.effects.record_publication(file.file_id)
        self.starts.complete(file.file_id)
        if completion.history is PlacementHistory.PROJECT:
            self.builder.set_extracted_files(self.persist.extracted_file_names)
        elif completion.history is PlacementHistory.RECORD:
            self.effects.clear_extracted(file)
        self.pending.discard(file.file_id)
        self.progress.clear_completed_presentation(file.file_id)
        self.builder.set_downloaded_files(self.persist.downloaded_file_names)
        self.effects.publish_visibility()
        with suppress(Exception):
            self.builder.record_lifecycle_completion_arbitration(
                file.file_id, "completed" if completion.published else "already_completed",
                file.file_id in self.visibility.published,
            )
        self.builder.set_move_failed_files(self.retries.exhausted(self.persist.move_failure_counts, self.failure_limit))
        if completion.rescan_local:
            stage_publication.request_final_move_scan(
                self.scanner, file.path_pair_id, self.logger, caller="manual_move_retry",
            )

    def delete_local(
            self, file_id: str, path_pair_id: Optional[str], file_name: Optional[str] = None,
            file_path: Optional[str] = None,
    ) -> int:
        """Apply the shared metadata transition after a confirmed local delete."""
        self.effects.advance(file_id)
        updater = self.updater
        scan_cut = None
        if self.native_updater and self.progressive:
            scan_cut = updater.confirm_local_delete_cut(file_id, path_pair_id)
        else:
            confirm_local_delete = getattr(updater, "confirm_local_delete", None)
            if callable(confirm_local_delete):
                confirm_local_delete(file_id, path_pair_id)
        confirm_local_deletions = getattr(
            self.builder, "confirm_local_deletions", None,
        )
        if callable(confirm_local_deletions):
            if scan_cut is None:
                confirm_local_deletions({file_id})
            else:
                confirm_local_deletions({file_id}, scan_cut=scan_cut)
        self.clear_retry(file_id)
        self.consume(file_id)
        self.persist.final_move_succeeded_file_names.discard(file_id)
        self.visibility.revoke(file_id)
        self.effects.publish_visibility()
        self.builder.set_move_failed_files(self.retries.exhausted(self.persist.move_failure_counts, self.failure_limit))
        self.starts.reset_after_local_delete(file_id, path_pair_id)
        if isinstance(file_name, str):
            self.clear_absent_resume_binding(file_id, file_name, path_pair_id)
        return self.invalidate_ancestors(file_path, path_pair_id)

    def invalidate_ancestors(
            self, file_path: Optional[str], path_pair_id: Optional[str],
    ) -> int:
        """Invalidate only retained pending contexts for strict canonical ancestors."""
        if not isinstance(file_path, str) or not file_path:
            return 0
        invalidated = 0
        ancestor_path = os.path.dirname(file_path)
        while ancestor_path and ancestor_path != file_path:
            ancestor_id = ModelFile.build_file_id(ancestor_path, path_pair_id)
            if self.progress.record(ancestor_id).has_ancestor_context:
                clear_owned_floor(self.progress, self.model, ancestor_id, invalidate=True)
                invalidated += 1
            file_path, ancestor_path = ancestor_path, os.path.dirname(ancestor_path)
        return invalidated

    def finish_stop(self, file_id: str) -> None:
        if self.pending.regular.release_stop(file_id):
            self.consume(file_id)

    def consume(self, file_id: str) -> None:
        """Clear exact retired-job lifecycle state at an explicit reset boundary."""
        if not isinstance(file_id, str):
            return
        self.pending.discard(file_id)
        # Floors are generic retired-job lifecycle state.  The updater reads
        # any paired publication identity before clearing Model provenance, so
        # a later job's Model-owned overlay cannot be removed by this reset.
        clear_owned_floor(self.progress, self.model, file_id)

    def clear_absent_resume_binding(
            self, file_id: str, file_name: str, path_pair_id: Optional[str],
    ) -> None:
        """Forget a binding only when its guarded staging artifacts are gone."""
        staging_path = self.paths.stage(path_pair_id)
        target = safe_local_candidate(staging_path, file_name) \
            if isinstance(staging_path, str) else None
        if target is None:
            return
        if staging_artifacts_present(target, include_source=True):
            return
        self.persist.resume_source_identities.pop(file_id, None)

@dataclass(frozen=True)
class CompletionCustody:
    """Read transfer census and completion custody in one work-state transaction."""

    work: PairWork
    lftp: LftpOperationOwner
    status: LftpStatusState
    backend: object
    paths: PlacementPaths
    refresh: PathPairRefreshRequests
    intents: DeferredQueueOwner
    children: ChildResumeOwner
    retries: RootMoveRetries
    presentation_sources: FinalPresentationSources | None
    mounts: Callable[[], MountRoots]
    census_roots: Callable[[], CensusRoots]
    busy_ids: CompletionBusy
    complete_membership: Callable[[list[TransferStatus]], bool]
    dispatches: QueueDispatchRegistry | None = None
    current_launches: Callable[[list[TransferStatus]], bool] | None = None
    pending: PendingCompletions | None = None

    def census_current(self) -> bool:
        statuses = self.status.rows
        expiry = self.status.expires_at
        current = isinstance(expiry, datetime) and datetime.now() <= expiry
        # An empty same-epoch census remains authoritative while the single
        # backend owner is idle. Dispatch and lifecycle advance retire it.
        idle = self.status.idle_authoritative and statuses == []
        adopted = getattr(self.status, "adopted", None)
        return (isinstance(statuses, list) and (current or idle) and
                (adopted is None or adopted.complete) and
                getattr(self.backend, "last_status_poll_healthy", False) is True and not self.status.retry_active and
                self.lftp.status_future is None and
                (not requires_census(self.backend) or self.complete_membership(statuses)) and
                all(status.path_pair_id in self.paths.pairs for status in statuses))

    def root_ownership_clear(self, file: ModelFile, *, reservation: object | None = None) -> bool:
        """Disprove overlapping work on the controller's single writer."""
        pair_id = file.path_pair_id
        if (file.parent is not None or file.full_path != file.name or pair_id is None or pair_id not in self.paths.pairs or
                self.refresh.requested or self.work.reserved(pair_id) or
                not self.census_current()):
            return False
        native = requires_census(self.backend)
        if not native and (not file.is_dir or not self._only_pending_launches(file)):
            return False
        scopes = (file.name,)
        if file.is_dir:
            if (native and not self._folder_census_current()) or not (roots := self.paths.roots(file.name, pair_id)):
                return False
            scopes = retry_root_logical_scopes(file.name, *roots)

        def overlaps(path: str) -> bool:
            return any(retry_paths_overlap(path, scope) for scope in scopes)

        def overlaps_or_unknown(file_id: object) -> bool:
            try:
                scoped = json.loads(file_id) if isinstance(file_id, str) else None
            except ValueError:
                return True
            if not isinstance(scoped, list) or len(scoped) != 2 or not isinstance(scoped[0], str) or \
                    scoped[0] not in self.paths.pairs or not isinstance(scoped[1], str):
                return True
            return scoped[0] == pair_id and overlaps(scoped[1])

        # A deferred root retries its own pending placement. Keep real
        # reservations, commands and every descendant in the conflict set.
        busy = self.busy_ids(
            pair_id, ignored_pending_completion_file_id=file.file_id,
            ignored_deferred_move_file_id=file.file_id,
            **({"ignored_move_attempt": reservation} if reservation is not None else {}),
        )
        # A queued command may still carry a relative alias instead of a
        # canonical ID. The pair-specific busy snapshot resolved its scope.
        if any(overlaps(path if (path := pair_path(file_id, pair_id)) is not None else file_id) for file_id in busy):
            return False
        if any(overlaps_or_unknown(file_id) for file_id in self.intents) or \
                any(overlaps_or_unknown(file_id) for file_id in self.children):
            return False
        if any(map(overlaps_or_unknown, self.lftp.non_status_file_ids())):
            return False
        # A folder wake only establishes logical authority. A rendered
        # candidate must also prove the complete Local tree and backing paths.
        return file.is_dir or self.regular_scope_disjoint(pair_id)

    def _only_pending_launches(self, file: ModelFile) -> bool:
        """A measured folder needs a successful exit and one exact dispatch per outstanding launch."""
        rows, dispatches = self.status.rows, self.dispatches
        if (not rows or not dispatches or len(dispatches) != len(rows) or self.pending is None
                or (finished := self.pending.folder_exit(file.file_id)) is None
                or (finished.name, finished.pair) != (file.name, file.path_pair_id) or self.current_launches is None
                or not self.current_launches(rows) or not self._queued_targets()):
            return False
        return (len({row.file_id for row in rows}) == len(rows) and all(
            row.id != finished.identity[0] and (dispatch := dispatches.get(row.file_id)) is not None
            and dispatch.job == (row.id, row.type.value) and dispatch.is_dir == row.type.is_folder
            for row in rows
        ))

    def _folder_census_current(self) -> bool:
        receipt = self.status.latest
        rows = self.status.rows
        if (rows is None or receipt is None or receipt is not self.status.adopted or not receipt.complete
                or receipt.unobserved or receipt.census is None):
            return False
        if not rows:
            # A pending Queue keeps global idle revoked even when the last
            # complete native poll is empty. Require its exact live lease.
            return (isinstance(self.status.expires_at, datetime) and datetime.now() <= self.status.expires_at
                    and self.status.healthy_lease == (self.status.expires_at, receipt.epoch)
                    and bool(self._queued_targets()))
        # Membership alone compares IDs and states. Placement also depends
        # on the precise paths and transfer types from that same worker poll.
        return all(raw[:6] == (row.file_id, row.path_pair_id, row.remote_path, row.local_path, row.type, row.state)
                   for raw, row in zip(receipt.census[0], rows))

    def _queued_targets(self) -> tuple[QueuedTarget, ...] | None:
        dispatches = self.dispatches
        if not dispatches:
            return ()
        targets = []
        for key, dispatch in dispatches.items():
            pair, name = dispatch.path_pair_id, dispatch.name
            if (not pair or pair not in self.paths.pairs or not placement_path_parts(name)
                    or ModelFile.build_file_id(name, pair) != key or not dispatches.owns(key, dispatch)
                    or dispatch.submission_started is not True or type(dispatch.operation_sequence) is not int
                    or dispatch.operation_sequence <= 0):
                return None
            roots = self.paths.roots(name, pair)
            remote = self.paths.remote(pair)
            if roots is None or not remote:
                return None
            targets.append(QueuedTarget(pair, name, dispatch.operation_sequence, dispatch.is_dir, remote, *roots))
        return tuple(targets)

    def folder_storage_check(
            self, file: ModelFile, remote: SystemFile | None, local: SystemFile | None, *, final: bool,
    ) -> FolderStorageCheck | None:
        """Freeze only the selected scanner tree and peer ownership. No storage reads here."""
        pair, name = file.path_pair_id, file.name
        if (not sys.platform.startswith("linux") or pair is None or not file.is_dir
                or remote is None or local is None or not local.is_dir
                or (local.path_pair_id, local.name) != (pair, name)
                or (remote.path_pair_id, remote.name) != (pair, name)
                or verified_complete_transfer_tree(remote, local, require_staging=not final) is None):
            return None
        try:
            roots = self.census_roots()
            inventory = child_census_inventory(self.status.rows, roots)
            stage, destination = roots[pair][1], self.paths.pairs[pair].local_path
            queued = self._queued_targets()
            if inventory is None or queued is None or not (inventory or queued):
                return None
            peers = []
            for (key, relative), statuses in inventory.items():
                if key is None or len(statuses) != 1:
                    return None
                row = statuses[0]
                if not row.local_path or not row.remote_path:
                    return None
                peers.append(PeerTarget(key, row.id, row.type, row.state, row.remote_path, roots[key][1],
                                        relative, row.local_path))
            return FolderStorageCheck(name, stage, destination, self.paths.peers(pair), tuple(peers), queued,
                                      tuple(FolderLeaf.capture(local)), self.mounts)
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return None

    def regular_scope_disjoint(self, pair_id: str) -> bool:
        """Prove staging and Final separation, including Linux bind aliases."""
        if not sys.platform.startswith("linux"):
            return False
        try:
            roots = self.census_roots()
            inventory = child_census_inventory(self.status.rows, roots)
            if inventory is None:
                return False
            mounts = self.mounts()
            locations = {
                key: (backing_directory(staging, mounts), backing_directory(self.paths.pairs[key].local_path, mounts))
                for key, (_, staging) in roots.items()
            }
            for key, location in locations.items():
                if key == pair_id:
                    continue
                for _, target_device, target_backing in locations[pair_id]:
                    if any(device != target_device or path_contains(target_backing.casefold(), backing.casefold()) or
                           path_contains(backing.casefold(), target_backing.casefold())
                           for _, device, backing in location):
                        return False
            for (key, relative), statuses in inventory.items():
                stage = locations[key][0][0]
                if not path_contains(stage, os.path.realpath(os.path.join(stage, relative))) or any(
                        not path_contains(stage, os.path.realpath(status.local_path)) for status in statuses):
                    return False
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return False
        return True

    def protected_roots(
            self, pair_id: Optional[str], *, superseded_presentations: frozenset[str] = frozenset(),
    ) -> Optional[set[str]]:
        """Read exact root owners while the updater holds the work-state lock."""
        if self.refresh.requested or self.work.reserved(pair_id) or \
                not self.census_current():
            return None
        activity = PairActivity(pair_id, collected=self.busy_ids(pair_id))
        final_sources = self.presentation_sources
        presentations = set(final_sources.file_ids()) - superseded_presentations if final_sources else ()
        activity.include(chain(self.intents, self.children, presentations, self.retries.due))
        return activity.protected_roots(self.lftp.non_status_file_ids())
