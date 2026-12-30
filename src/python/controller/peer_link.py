"""Hand a verified regular root to an owned journal worker between writer turns."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import Future, wait
from threading import Lock
from dataclasses import dataclass, field
import os
from typing import TYPE_CHECKING

from common import Constants
from model import ModelError, ModelFile

from . import retirement_journal, retirement_overlap
from .automatic_move import AutomaticMoveMarkers
from .peer_observation import observe_peer
from .automatic_placement import _AutomaticMoveBoundary, move_publication_binding
from .placement_commands import PlacementCommandScope
from .placement_completion import MoveBinding, MoveFromStagingResult, PlacementCompletion, PlacementOperation, PlacementOutcome
from .placement_namespace import file_stamp, is_no_replace_capability_error
from .placement_observation import LocalMovePublication, _MoveMutationOutcome, _MoveMutationTracker
from .placement_strategy import MovePublicationDeferred, PublicationAttempt
from .storage_geometry import retry_root_logical_scopes

if TYPE_CHECKING:
    from .controller import Controller
    from .pending_regular import RegularRetirement
    from .scan import ScannerProcess


@dataclass
class _Link:
    controller: Controller
    key: str
    scope: PlacementCommandScope
    binding: MoveBinding
    attempt: PublicationAttempt
    retirement: RegularRetirement
    remote: tuple[int, int]
    tracker: _MoveMutationTracker = field(default_factory=_MoveMutationTracker)
    scan: LocalMovePublication | None = None
    scanner: ScannerProcess | None = None
    boundary: _AutomaticMoveBoundary | None = None
    future: Future[OSError | None] | None = None
    committed: bool = False
    cancelled: bool = False

    def run(self, release: Callable[[], None]) -> OSError | None:
        try:
            observe_peer(self.controller, self.key, "worker")
            rejected = self._publish()
            observe_peer(self.controller, self.key, "journal_returned", error=rejected)
            return rejected
        finally:
            release()

    def _publish(self) -> OSError | None:
        attempt = self.attempt
        binding = attempt.retirement
        assert binding is not None
        attempt.require_current()

        def notify() -> None:
            if self.committed and self.scanner is not None and self.scan is not None and self.scan.invalidation:
                self.scanner.retired_source(self.scope.pair_id, self.scope.root)

        with retirement_overlap.publishing(attempt.source, notify):
            return retirement_journal.publish_regular_link(
                attempt.source, attempt.destination, binding.path, binding.context, binding.roots,
                self.tracker, guard=self._permit,
            )

    def _permit(self, link: Callable[[], None]) -> None:
        observe_peer(self.controller, self.key, "prepared")
        # Keep this prepared intent across long renders. Only the reserved
        # worker waits. Shutdown refuses an unserved request and the writer
        # rechecks every ownership and evidence predicate before granting it.
        if self.cancelled or not self.controller.decisions.decide_reserved(self._commit, pending=self._poll_pending):
            raise MovePublicationDeferred()
        # The writer committed this one operation while holding the command
        # gate. The reservation excludes overlapping commands and refresh
        # through settlement, even if the filesystem blocks in link().
        self.attempt.require_current()
        for target in (self.attempt.source, self.attempt.source + Constants.LFTP_TEMP_FILE_SUFFIX):
            if retirement_journal.path_exists(target + ".lftp-pget-status"):
                raise MovePublicationDeferred()
        try:
            link()
            observe_peer(self.controller, self.key, "linked")
        except OSError:
            self.tracker.uncertain()
            raise

    def _poll_pending(self) -> bool:
        if self.cancelled or self.controller._Controller__lftp_owner.status_future is None:
            return False
        observe_peer(self.controller, self.key, "await_poll")
        return True

    def _current(self) -> ModelFile | None:
        controller, key = self.controller, self.key
        pair, name = self.scope.pair_id, self.scope.root
        if (controller._move_attempts.entries.get(key) is not self.scope
                or move_publication_binding(controller, key, pair) != self.binding
                or controller._pending_completions.regular.record(key) is not self.retirement
                or key not in controller._pending_completions
                or controller._Controller__model_builder.get_remote_resume_source_identity(name, pair) != self.remote):
            return None
        try:
            file = controller._Controller__model.get_file(key)
        except ModelError:
            return None
        if (file is None or file.is_dir or file.parent is not None or file.explicitly_stopped
                or (file.file_id, file.full_path, file.path_pair_id) != (key, name, pair)):
            return None
        return file

    def _commit(self) -> bool:
        controller = self.controller
        file = self._current()
        if self.cancelled or self.committed or file is None or not controller._completion_custody().root_ownership_clear(
                file, reservation=self.scope):
            observe_peer(controller, self.key, "owner_changed" if self.cancelled or self.committed or file is None
                         else "custody_denied")
            return False
        # A newer scan may have displaced the original proof. Rebuild the
        # gate only from a current matching proof for the same retired job.
        boundary = _AutomaticMoveBoundary(
            controller._Controller__updater.completion_trace, controller, None, file, None, peer_regular=True,
        )
        proof = boundary.pending_regular_proof()
        if (proof is None or proof.get("source_identity") != file_stamp(self.attempt.identity)
                or proof.get("root_authority") != self.attempt.roots
                or not controller._Controller__model_builder.has_verified_pending_regular_source(self.key, proof["root"])):
            observe_peer(controller, self.key, "proof_changed")
            return False
        scans = controller.stage_execution.scans
        self.scan = scans.publication(file.name, file.path_pair_id, boundary)
        self.scanner = scans.scanner()
        self.scan.begin(self.scanner.generation)
        self.boundary = boundary

        def commit() -> None:
            self.committed = True

        granted = boundary.publish_no_replace(commit)
        observe_peer(controller, self.key, "committed" if granted else "commit_denied")
        return granted

    def failed(self) -> None:
        from .stage_publication import request_final_move_scan

        controller = self.controller
        file = self._current()
        if file is None or self.cancelled or controller._path_pair_refresh.requested:
            return
        markers = AutomaticMoveMarkers(
            controller._Controller__persist, controller._root_retries, controller._pending_completions,
            controller._final_moves, controller._Controller__MAX_MOVE_FAILURES, controller._Controller__MOVE_RETRY_DELAYS,
        )
        markers.retain(self.key, (file.name, file.path_pair_id, file.path_pair_name), PlacementOutcome.RETRY)
        controller.final_publication.sync_markers()
        controller._Controller__model_builder.set_move_failed_files(markers.failed_files())
        request_final_move_scan(controller.stage_execution.scans.scanner(), file.path_pair_id, controller.logger,
                                caller="failed_completion_move")

    def settle(self) -> MoveFromStagingResult:
        assert self.future is not None and self.future.done()
        rejected = self.future.result()
        if rejected is not None:
            if is_no_replace_capability_error(rejected):
                self.controller._pending_completions.regular.defer_link(self.retirement)
                return MoveFromStagingResult.DEFERRED
            raise rejected
        controller = self.controller
        file, scan, boundary = self._current(), self.scan, self.boundary
        if (not self.committed or file is None or scan is None or boundary is None or scan.invalidation is None
                or not controller._Controller__progressive_local_scan_state.has_pending_root_move(
                    file.path_pair_id, *scan.invalidation)):
            return MoveFromStagingResult.DEFERRED
        self.attempt.require_published()
        final = os.lstat(self.attempt.destination)
        # Hard linking and retiring the old name change ctime and nlink.
        if file_stamp(final)[:-1] != file_stamp(self.attempt.identity)[:-1]:
            return MoveFromStagingResult.DEFERRED
        scan.completed(self.tracker, self.attempt.destination)
        if boundary.final_publication is not None:
            controller.final_publication.transient.record(self.key, boundary.final_publication)
        controller.download_history.completed(file)
        completion = controller._command_completions()
        completion.clear_retry(self.key)
        publication = PlacementCompletion.retry(published=True, already_final=False)
        PlacementOperation(completion.persist, self.key).commit(publication.marker)
        reports = controller.stage_execution.reports
        reports.move(file.name, file.path_pair_id, self.binding.staging_root, self.binding.final_root).moved(
            reports.record, scan_deferred=False,
        )
        completion.publish_placement(file, publication)
        return MoveFromStagingResult.COMPLETED


class PeerLinks:
    """The controller writer owns all admissions, decisions and completions."""

    def __init__(self, controller: Controller):
        self._controller = controller
        self._jobs: dict[str, _Link] = {}
        self._admission = Lock()
        self._closed = False

    def __bool__(self) -> bool:
        return bool(self._jobs)

    def owns(self, key: str) -> bool:
        return key in self._jobs

    def retains_moving(self, previous: ModelFile, candidate: ModelFile) -> bool:
        """Stage can disappear before the link worker returns its journal result."""
        job = self._jobs.get(candidate.file_id)
        if (job is None or not job.committed or job.cancelled
                or job.tracker.outcome is not _MoveMutationOutcome.MUTATED
                or job.scan is None or job.scan.invalidation is None
                or job._current() is not previous or not previous.final_move_pending
                or previous.state != ModelFile.State.DOWNLOADED or not previous.complete_local_coverage
                or previous.local_size != previous.remote_size or candidate.is_dir or candidate.parent is not None
                or candidate.state != ModelFile.State.DEFAULT or candidate.local_present or candidate.local_size is not None
                or candidate.explicitly_stopped or not candidate.remote_present
                or candidate.remote_size != previous.remote_size
                or candidate.remote_modified_timestamp != previous.remote_modified_timestamp):
            return False
        # The existing reservation keeps Moving authoritative only until
        # harvest. Settlement still validates Final and requests a rebuild.
        scans = self._controller._Controller__progressive_local_scan_state
        return scans.has_pending_root_move(previous.path_pair_id, *job.scan.invalidation)

    def blocks(self, key: object) -> bool:
        for job in self._jobs.values():
            if job.scope.overlaps_path(key):
                if not job.committed:
                    job.cancelled = True
                return True
        return False

    def submit(self, file: ModelFile, token: object, binding: MoveBinding, attempt: PublicationAttempt) -> None:
        controller = self._controller
        pair, name, key = file.path_pair_id, file.name, file.file_id
        journal = attempt.retirement
        if (pair is None or file.is_dir or file.parent is not None or key in self._jobs
                or journal is None or not journal.roots):
            return
        retirement = controller._pending_completions.regular.link_candidate(key)
        remote = controller._Controller__model_builder.get_remote_resume_source_identity(name, pair)
        copies = controller.placement_continuity.copies
        lane = copies.link_attempt(pair, key) if copies is not None else None
        if retirement is None or remote is None or lane is None:
            observe_peer(controller, key, "unsupported" if retirement is None else
                         "missing_remote" if remote is None else "no_lane")
            return
        scope = PlacementCommandScope.retry(name, pair, retry_root_logical_scopes(name, *journal.roots))
        job = _Link(controller, key, scope, binding, attempt, retirement, remote)
        moves = controller._move_attempts
        with self._admission:
            if self._closed or controller._retain_runtime is None:
                observe_peer(controller, key, "closed")
                return
            release = controller._retain_runtime()
            if release is None:
                observe_peer(controller, key, "no_lease")
                return
            try:
                # The original turn can release only its old token, not this owner.
                with moves.lock:
                    if moves.entries.get(key) is not token or any(
                            other != key and scope.overlaps_path(other) for other in moves.entries):
                        observe_peer(controller, key, "overlap")
                        return
                    moves.entries[key] = scope
                self._jobs[key] = job
                observe_peer(controller, key, "submit")
                job.future = lane.run_native_child(lambda: job.run(release))
            finally:
                if job.future is None:
                    release()
                    if self._jobs.get(key) is job:
                        self._release(job)

    def _release(self, job: _Link) -> None:
        try:
            if job.scan is not None:
                job.scan.finish_unsettled(job.tracker.outcome)
        finally:
            self._controller._move_attempts.release(job.key, job.scope)
            del self._jobs[job.key]

    def harvest(self) -> None:
        for job in tuple(self._jobs.values()):
            if job.future is not None and job.future.done():
                self.finish(job.key)

    def finish(self, key: str) -> MoveFromStagingResult:
        job = self._jobs[key]
        try:
            result = job.settle()
            observe_peer(self._controller, key, "harvest", result=result)
            return result
        except MovePublicationDeferred:
            observe_peer(self._controller, key, "harvest", result=MoveFromStagingResult.DEFERRED)
            return MoveFromStagingResult.DEFERRED
        except OSError as error:
            observe_peer(self._controller, key, "harvest", result=MoveFromStagingResult.FAILED, error=error)
            job.failed()
            self._controller.logger.warning("Regular placement interrupted (errno %s)", error.errno)
            return MoveFromStagingResult.FAILED
        finally:
            self._release(job)
            self._controller._Controller__model_builder.request_rebuild()

    def seal(self) -> None:
        with self._admission:
            self._closed = True
            for job in self._jobs.values():
                if not job.committed:
                    job.cancelled = True

    def close(self) -> None:
        # No later grant can pass. Committed operations may finish on the
        # worker under its retained runtime lease or recover from v3 at restart.
        jobs = tuple(self._jobs.values())
        if jobs:
            _, pending = wait([job.future for job in jobs if job.future is not None], timeout=.25)
            if pending:
                self._controller.logger.warning(
                    "Regular placement still owns the runtime lease during shutdown (workers=%d)", len(pending),
                )
        for job in jobs:
            if job.future is not None and job.future.done():
                self._release(job)
