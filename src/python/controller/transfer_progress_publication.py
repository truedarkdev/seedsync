"""Select and replace transfer progress for one updater turn."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property, partial
import posixpath
from time import monotonic_ns
from typing import TYPE_CHECKING

from model.transfer import TransferKind, TransferStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile
from system import SystemFile

from .active_delta import DeltaResult, reconcile_active_delta
from .active_progress_publication import (
    admit_direct_root_counters, replacement_status_evidence, status_rows_by_file_id, unique_status_rows,
)
from .direct_progress import CounterPoll, DirectProgress
from .lftp_status_intake import positive_running_mirror_identity
from .pending_completion_floor import (
    PendingCompletionPublication, PendingFloorCandidate, PendingFloorDecision, PendingFloorEvidence,
    completion_job_identity, project_pending_completion_floor,
)
from .process_wake import queue_busy
from .queue_dispatch_registry import QueueDispatchRegistry
from .render_progress import disjoint_regular_retirement
from .root_publication import StructuralRootInstall
from .stop_display_progress import queue_transfer_paths
from .storage_geometry import configured_transfers_overlap

if TYPE_CHECKING:
    from .build_route import BuildInputs, BuildRoute
    from .completion_trace import CompletionTrace
    from .lftp_status_intake import LftpStatusIntake, LftpStatusState
    from .model_builder import ModelBuilder
    from .pending_completion import PendingCompletions
    from .pending_completion_floor import PendingCompletionProgress


JobIdentity = tuple[int, str]
ProtectedOverlays = dict[str, tuple[ActiveProgressOverlay, JobIdentity]]


def apply_pending_floor(file: ModelFile, evidence: PendingFloorEvidence) -> PendingFloorDecision:
    decision = project_pending_completion_floor(PendingFloorCandidate(
        file.state, (file.download_progress, file.transferred_size), file.local_size, file.remote_size,
        file.display_size_total, file.display_transferred_size, file.explicitly_stopped,
        file.complete_local_coverage,
    ), evidence)
    if decision.projection is not None:
        file.download_progress, file.transferred_size = decision.projection.counters
        file.display_transferred_size = decision.projection.display_transferred_size
        file.state = decision.projection.state
    return decision


def healthy_mirror_sources(
        rows: Iterable[TransferStatus], remote_root: Callable[[str], SystemFile | None],
) -> dict[str, SystemFile]:
    return {
        status.file_id: source for status in rows
        if positive_running_mirror_identity(status) is not None and status.path_pair_id is not None
        and isinstance(source := remote_root(status.file_id), SystemFile)
    }


def _running_folder(file: ModelFile) -> bool:
    return (file.parent is None and file.is_dir and file.state == ModelFile.State.DOWNLOADING
            and file.is_stoppable is True and not file.explicitly_stopped)


def retained_structural_mirror_identity(
        candidate: ModelFile, previous: ModelFile | None, previous_identity: JobIdentity | None,
        cached_identity: JobIdentity | None,
        cached_source: SystemFile | None, candidate_source: SystemFile | None,
) -> JobIdentity | None:
    """Keep committed provenance for a scoped, positive, near-terminal running row."""
    if (cached_identity is None or cached_identity != previous_identity or cached_source is None
            or candidate_source is not cached_source or previous is None or candidate.path_pair_id is None
            or previous.file_id != candidate.file_id
            or not _running_folder(candidate) or not _running_folder(previous)
            or candidate.complete_local_coverage or not candidate.remote_present or not previous.remote_present
            or type(candidate.remote_size) is not int or candidate.remote_size <= 0
            or previous.remote_size != candidate.remote_size
            or previous.remote_modified_timestamp != candidate.remote_modified_timestamp
            or candidate.download_progress != 100 or previous.download_progress != 100
            or type(candidate.local_size) is not int or type(previous.local_size) is not int
            or not candidate.local_size >= previous.local_size > 0
            or type(candidate.transferred_size) is not int or type(previous.transferred_size) is not int
            or not candidate.transferred_size >= previous.transferred_size > 0):
        return None
    return previous_identity

def accepted_structural_mirror_identity(file: ModelFile, status: object, *, publication_current: bool) -> JobIdentity | None:
    if (publication_current is not True or not isinstance(status, TransferStatus) or not _running_folder(file)
            or status.file_id != file.file_id or status.name != file.full_path or status.path_pair_id != file.path_pair_id):
        return None
    percent = getattr(status.total_transfer_state, "percent_local", None)
    return positive_running_mirror_identity(status) if type(percent) is int and percent > 0 else None


@dataclass(frozen=True, slots=True)
class ProgressPoll:
    intake: LftpStatusIntake
    state: LftpStatusState
    epoch: int
    raw: Mapping[str, Sequence[TransferStatus]]
    filtered: Sequence[TransferStatus]
    prior: Sequence[TransferStatus]
    healthy_sources: Mapping[str, SystemFile]


@dataclass(frozen=True, slots=True)
class ProgressAuthority:
    current_model: Callable[[], bool]
    read_epoch: Callable[[object], object]
    root_epoch: Callable[[str], object]
    stopped: Callable[[str, str | None], bool]
    ordinary_peers: Callable[[], ProtectedOverlays] | None = None
    refresh_owners: Callable[[], dict[str, JobIdentity]] | None = None
    refresh_command_targets: Callable[[], None] | None = None
    witnessed: Callable[[str, JobIdentity, ActiveProgressOverlay], bool] | None = None


class _QueuedPeers:
    """Keep acknowledged queued roots out of a running file's counter publication."""

    def __init__(self, controller, pending, queues, receipt):
        self.controller = controller
        self.owner = controller._Controller__lftp_owner
        self.receipt = receipt
        self.pending = pending
        self.queues = queues
        self.attempts = tuple((key, item, item.operation_sequence) for key, item in queues.items())
        self.paths = controller._placement_paths
        self.refresh = controller._path_pair_refresh.generation
        self.session = controller._Controller__active_scan_process.session_token
        self.routes = []

    def current(self):
        c, state = self.controller, self.owner.status
        return (c._Controller__lftp_owner is self.owner and not self.owner.closing and not self.owner.operation_count()
                and c._Controller__pending_queues is self.queues and len(self.attempts) == len(self.queues)
                and self.owner.status_future is None and state.latest is self.receipt and state.adopted is self.receipt
                and not state.retry_active and c._Controller__active_scan_process.session_token == self.session
                and state.expires_at is not None and datetime.now() < state.expires_at
                and not c._path_pair_refresh.requested and c._path_pair_refresh.generation == self.refresh
                and not c._transfer_settings.pending()
                and not queue_busy(c._Controller__command_queue)
                and all(self.queues.get(key) is item and self.queues.owns_file_check(key, sequence)
                        and key not in self.pending and not c._Controller__is_explicitly_stopped(item.name, item.path_pair_id)
                        for key, item, sequence in self.attempts))

    def route(self, file, row):
        if file is None or file.is_dir or file.file_id != row.file_id or not file.path_pair_id:
            return None
        route = queue_transfer_paths(file, self.paths)
        if (route is None or route[0] != row.remote_path
                or posixpath.dirname(route[1]).rstrip("/") + "/" != row.local_path):
            return None
        return route

    def bind(self, model):
        if not self.current() or self.receipt.staged_display:
            return False
        waiting = set()
        for row in self.receipt.statuses:
            if row.type is not TransferKind.SEGMENTED:
                return False
            key = row.file_id
            if row.state is TransferStatus.State.RUNNING and key not in self.queues:
                continue
            if row.state is not TransferStatus.State.QUEUED or key not in self.queues or key in waiting:
                return False
            route = self.route(model.published_file(key), row)
            if route is None:
                return False
            waiting.add(key)
            self.routes.append(route)
        return waiting == self.queues.keys()

    def disjoint(self, file, row):
        route = self.route(file, row)
        return route is not None and not any(configured_transfers_overlap(route, peer) for peer in self.routes)


class ProgressPublication:
    """Use one poll's evidence for direct, delta, and structural publication."""

    def __init__(
            self, model: Model, poll: ProgressPoll, authority: ProgressAuthority, *,
            pending: PendingCompletions, floors: PendingCompletionProgress, clear_floor: Callable[[str], None],
            trace: CompletionTrace, poll_correlation: str | None,
    ) -> None:
        self._model, self._poll, self._authority = model, poll, authority
        self._pending, self._floors, self._clear_floor = pending, floors, clear_floor
        self._trace, self._correlation = trace, poll_correlation
        self.statuses = replacement_status_evidence(poll.raw, poll.filtered, fresh_healthy=poll.intake.fresh_healthy)
        self.direct = DirectProgress()
        self.render_peers: ProtectedOverlays = {}
        self.rechecked_folders: frozenset[str] = frozenset()
        self.prior = poll.prior

    def _contains(self, file_id: str) -> bool:
        if isinstance(self._model, Model):
            return self._model.has_root_file(file_id)
        return file_id in self._model.get_file_ids()

    def _current(self) -> bool:
        return self._authority.current_model() and self._authority.read_epoch(0) == self._poll.epoch

    def publish_direct(self, builder: ModelBuilder, rows: Sequence[TransferStatus], raw_count: int, malformed: Set[str]) -> None:
        counter_poll = CounterPoll(self._poll.intake.fresh_healthy, rows, self._poll.raw, raw_count, malformed)
        # A counter overlay leaves the scan dirty. Reconcile both inputs in
        # the ordinary scoped delta now, before another cached turn sees them.
        if (counter_poll.fresh and self._pending and not malformed
                and len(rows) == len(counter_poll.raw) == raw_count
                and builder.has_only_live_progress_with_active_scan() is True
                and not self._model.active_progress_overlays_snapshot()
                and self.can_batch_peer_scan(builder)):
            return
        early = self._before_rebuild(builder, counter_poll)
        self.direct.publish(self._model, builder, early or counter_poll, known=self._contains,
                            stopped=self._authority.stopped, current=self._current, lifecycle=self._authority.root_epoch,
                            before_rebuild=early is not None)
        if early is not None:
            # Publishing a newer count never consumes the structural refresh.
            self.direct.reconcile = True

    def _before_rebuild(self, builder: ModelBuilder, counters: CounterPoll) -> CounterPoll | None:
        """Only advance unchanged running folders from the exact complete poll."""
        if (not counters.fresh or not counters.rows or (counters.malformed and not self.rechecked_folders)
                or len(counters.rows) != counters.raw_count or len(counters.raw) != counters.raw_count):
            return None
        admit = getattr(builder, "can_publish_during_rebuild", None)
        if not callable(admit):
            return None
        poll = self._poll
        receipt = poll.state.origin(poll.epoch)
        if (receipt is None or receipt is not poll.state.latest or receipt.statuses is not poll.intake.rows
                or not receipt.complete or receipt.unobserved or receipt.exits or not self._current()):
            return None
        selected = []
        for row in counters.rows:
            key = row.file_id
            # The observer of a different file's checkpoint is not a
            # source of counters. Only the already verified folder may advance.
            if counters.malformed and (key in counters.malformed or key not in self.rechecked_folders):
                continue
            if (self.statuses.get(key) is not row or key in self._pending or row.path_pair_id is None
                    or admit(key) is not True):
                continue
            source = poll.healthy_sources.get(key)
            prior, job = self._model.published_file_with_job_identity(key)
            if (source is None or source is not builder.get_remote_source_root(key)
                    or prior is None or job is None or job != self.structural_identity(prior)
                    or prior.remote_size != source.size or type(prior.transferred_size) is not int
                    or type(prior.download_progress) is not int
                    or not 0 < row.total_transfer_state.percent_local < 100
                    or not prior.transferred_size <= row.total_transfer_state.size_local < source.size):
                continue
            selected.append(row)
        if not selected:
            return None
        raw = {row.file_id: counters.raw[row.file_id] for row in selected}
        return CounterPoll(True, selected, raw, len(selected), counters.malformed)

    def _ahead_of_base(self, builder: ModelBuilder, row: TransferStatus, previous: TransferStatus,
                       shown: ModelFile, job: JobIdentity | None, current) -> bool:
        """A read-only preview advanced the display, not the structural receipt."""
        key = row.file_id
        overlay = self._model.active_progress_overlay(key)
        amount = row.total_transfer_state.size_local
        if (job != (row.id, row.type.value) or overlay is None or not shown.is_stoppable
                or type(amount) is not int or type(shown.transferred_size) is not int
                or not overlay.transferred_size == shown.transferred_size < amount
                or not self._model.matching_active_progress_overlays({key: (overlay, job)}, self._authority.root_epoch)
                or not current(row)):
            return False
        base = self._model.get_file(key)
        return (type(base.transferred_size) is int and base.transferred_size < shown.transferred_size
                and builder.continuing_regular_counter(row, previous, base))

    def publish_rebuilding_files(self, builder: ModelBuilder, rows: Sequence[TransferStatus],
                                 continues: Callable[[TransferStatus, bool], bool], controller, handoff_counter) -> None:
        """Publish the new counters only. The already selected full render still runs."""
        poll = self._poll
        if (self.direct.outcome != "poll_gate" or not poll.intake.fresh_healthy or not rows
                or len(rows) != len(poll.raw) or len(rows) != len(poll.intake.rows)
                or poll.state.retry_active or not self._current()):
            return
        receipt = poll.state.origin(poll.epoch)
        if (receipt is None or receipt is not poll.state.latest or receipt.statuses is not poll.intake.rows
                or not receipt.complete or receipt.unobserved or receipt.exits
                or poll.state.expires_at is None or datetime.now() >= poll.state.expires_at
                or poll.state.healthy_lease != (poll.state.expires_at, poll.epoch)):
            return
        membership = receipt.membership_states(poll.intake.rows, poll.epoch)
        if membership is None or any(state is None for state in membership):
            return
        queues = getattr(controller, "_Controller__pending_queues", None)
        waiting = None
        if queues:
            # Bound comparison and per-root ownership checks. Larger
            # transactions still take the unchanged structural path.
            if not isinstance(queues, QueueDispatchRegistry) or len(queues) * len(rows) > 64:
                return
            waiting = _QueuedPeers(controller, self._pending, queues, receipt)
            if not waiting.bind(self._model):
                return
        previous = status_rows_by_file_id(poll.prior)
        selected = []
        initial = []
        scanned = set()
        corroborated = set()
        # A retirement requires the full pass even if the only invalidation
        # was the census. Publish just the unchanged, disjoint writer first.
        retiring = None
        if waiting is None and self._pending and builder.has_only_pending_active_transfer_delta():
            retiring = disjoint_regular_retirement(controller, previous, rows)

        def retirement_current(row):
            return (retiring.current(controller) and poll.state.latest is receipt
                    and poll.state.origin(poll.epoch) is receipt and not poll.state.retry_active
                    and not controller._Controller__pending_queues and not controller._transfer_settings.pending()
                    and not queue_busy(controller._Controller__command_queue) and continues(row, True))

        def current(row):
            if continues(row, True):
                return True
            if waiting is None and receipt.staged_display and handoff_counter(row, receipt):
                corroborated.add(row.file_id)
                return True
            return False

        for row in rows:
            key = row.file_id
            if (row.type is not TransferKind.SEGMENTED or self.statuses.get(key) is not row
                    or key in self._pending or len(previous.get(key, ())) != 1 or not continues(row, False)):
                continue
            prior, job = self._model.published_file_with_job_identity(key)
            from_scan = previous[key][0].total_transfer_state.size_local is None
            if retiring is not None and (
                    from_scan or prior is None or not prior.is_stoppable or not retirement_current(row)):
                continue
            if waiting is not None and (not waiting.disjoint(prior, row) or not prior.is_stoppable):
                continue
            if (waiting is not None or from_scan) and not continues(row, True):
                continue
            if prior is None or (job is not None and job != (row.id, row.type.value)):
                continue
            previous_row, = previous[key]
            if (builder.continuing_regular_counter(row, previous_row, prior, retiring_peer=retiring is not None)
                    or self._ahead_of_base(builder, row, previous_row, prior, job, current)):
                if prior.is_stoppable:
                    selected.append(row)
                    if from_scan:
                        scanned.add(key)
                elif job is None and builder.can_publish_during_rebuild(key):
                    initial.append((row, prior))
        if selected:
            raw = {row.file_id: poll.raw[row.file_id] for row in selected}

            def confirm(key):
                if retiring is not None:
                    return key not in self._pending and retirement_current(self.statuses[key])
                if key in corroborated:
                    return key not in self._pending and handoff_counter(self.statuses[key], receipt)
                return key not in self._pending and continues(self.statuses[key], waiting is not None or key in scanned)

            self.direct.publish(self._model, builder, CounterPoll(True, selected, raw, len(selected), set()),
                                known=self._contains, stopped=self._authority.stopped,
                                current=lambda: self._current() and (waiting is None or waiting.current()),
                                lifecycle=self._authority.root_epoch, before_rebuild=True,
                                confirm_peer=confirm if waiting is not None or scanned or corroborated or retiring else None)
        if not self.direct.accepted or not self.direct.published:
            return
        # A non-stoppable file cannot own an active overlay. Render just
        # this row in isolation and discard that builder's receipts.
        for row, prior in initial:
            key = row.file_id
            try:
                rendered = builder.build_active_transfer_roots({key}).model.get_file(key)
                overlay = ActiveProgressOverlay(rendered.download_progress, rendered.transferred_size,
                                                rendered.downloading_speed, rendered.eta)
                if (admit_direct_root_counters([row], {key: overlay}, {}).outcome != "accepted"
                        or rendered.transferred_size != row.total_transfer_state.size_local
                        or rendered.download_progress != row.total_transfer_state.percent_local
                        or not builder.can_publish_during_rebuild(key)
                        or not builder.continuing_regular_counter(row, previous[key][0], prior)
                        or key in self._pending or not self._current() or poll.state.retry_active
                        or poll.state.latest is not receipt or poll.state.origin(poll.epoch) is not receipt
                        or poll.state.healthy_lease != (poll.state.expires_at, poll.epoch)
                        or not continues(row, True)):
                    continue
                self._model.publish_initial_pget_measurement(
                    prior, rendered, retain=partial(builder.retain_initial_pget_measurement, row),
                )
            except Exception:
                # This optional projection must never consume the full render.
                continue

    def reconcile_initial_measurements(self, candidate: Model) -> None:
        """A failed build may leave a measured preview ahead of the structural base.

        A later authoritative render equal to that base produces no diff. Only
        refresh it if a fresh measurement independently confirms the same bytes.
        """
        poll = self._poll
        if not poll.intake.fresh_healthy or not poll.filtered or not self._current():
            return
        receipt = poll.state.origin(poll.epoch)
        if (receipt is None or receipt is not poll.state.latest or receipt.statuses is not poll.intake.rows
                or not receipt.complete or receipt.unobserved or receipt.exits or poll.state.retry_active):
            return
        for row in poll.filtered:
            key = row.file_id
            if (row.type is not TransferKind.SEGMENTED or row.state != TransferStatus.State.RUNNING
                    or self.statuses.get(key) is not row or key in self._pending):
                continue
            shown = self._model.published_file(key)
            if (shown is None or shown.is_stoppable or shown.is_dir or shown.local_size != 0
                    or type(shown.download_progress) is not int or not 0 < shown.download_progress < 100
                    or type(shown.transferred_size) is not int or not candidate.has_root_file(key)):
                continue
            rendered = candidate.get_file(key)
            raw = row.total_transfer_state
            if (rendered.download_progress == raw.percent_local == 0
                    and type(raw.size_local) is int and 0 < raw.size_local < shown.transferred_size
                    and rendered.transferred_size == raw.size_local and rendered.remote_size == raw.size_remote
                    and not self._authority.stopped(row.name, row.path_pair_id)):
                self._model.publish_initial_pget_measurement(shown, rendered, reconcile=True)

    @cached_property
    def _mirror_ownership_index(self) -> dict[str, JobIdentity]:
        prior_rows = status_rows_by_file_id(self._poll.prior)
        return {
            file_id: identity for file_id, status in unique_status_rows(prior_rows, self._poll.filtered).items()
            if status is prior_rows[file_id][0] and (identity := positive_running_mirror_identity(status)) is not None
        }

    def healthy_cached_mirrors(self) -> dict[str, JobIdentity]:
        poll = self._poll
        expires = poll.state.expires_at
        epoch = self._authority.read_epoch(None)
        if (poll.intake.source not in {"cached_inflight", "cached_retry"} or expires is None or datetime.now() > expires
                or type(epoch) is not int or epoch != poll.epoch or poll.state.healthy_lease != (expires, epoch)):
            return {}
        return self._mirror_ownership_index

    def _carried_peers(self) -> dict[str, JobIdentity]:
        lease = self._poll.state.peers
        witnessed = self._authority.witnessed
        if (lease is None or witnessed is None or not self._current()
                or lease.epoch != self._poll.epoch or datetime.now() > lease.expires):
            return {}
        return {key: job for key, job in lease.jobs.items()
                if key not in self.statuses and (overlay := self._model.active_progress_overlay(key)) is not None
                and witnessed(key, job, overlay) is True}

    def _refreshing_mirrors(self) -> dict[str, JobIdentity]:
        owners = self._carried_peers()
        if (self._poll.intake.source in {"cached_inflight", "cached_retry", "cached_unhealthy", "cached_error"}
                and callable(self._authority.refresh_owners)):
            owners.update(self._authority.refresh_owners())
        return owners

    def structural_identity(self, file: ModelFile) -> JobIdentity | None:
        current = self._authority.read_epoch(None)
        return accepted_structural_mirror_identity(
            file, self.statuses.get(file.file_id),
            publication_current=type(current) is int and current >= 0 and type(self._poll.epoch) is int and current == self._poll.epoch,
        )

    def replacement_identity(
            self, file: ModelFile, candidate_remote: Callable[[ModelFile], SystemFile | None], *,
            remote_session_replaced: Callable[[], bool],
            remote_changed: Set[tuple[str | None, str]], remote_incomplete: object,
    ) -> JobIdentity | None:
        identity = self.structural_identity(file)
        if (identity is not None or not _running_folder(file) or file.download_progress != 100
                or remote_session_replaced() or (file.path_pair_id, file.name) in remote_changed
                or (isinstance(remote_incomplete, (set, frozenset)) and file.path_pair_id in remote_incomplete)):
            return identity
        source = self._poll.healthy_sources.get(file.file_id)
        if source is None or not isinstance(self._model, Model):
            return None
        cached_identity = self.healthy_cached_mirrors().get(file.file_id)
        if cached_identity is None or self._authority.stopped(file.full_path, file.path_pair_id):
            return None
        previous, previous_identity = self._model.published_file_with_job_identity(file.file_id)
        return retained_structural_mirror_identity(
            file, previous, previous_identity, cached_identity, source, candidate_remote(file),
        )

    def floor_context(self, file: ModelFile, route: str, identity: object, floor: str = "not_called") -> dict[str, object] | None:
        try:
            if not self._trace.enabled("info"):
                return None
            record = self._floors.record(file.file_id)
            selected = completion_job_identity(identity)

            def matches(candidate: object) -> bool | None:
                candidate_id = completion_job_identity(candidate)
                return candidate_id == selected if candidate_id is not None and selected is not None else None

            publication = record.publication
            return {
                "schema": "model_route_floor_context.v1",
                "route": route if route in {"progressive_root", "active_delta", "full_diff"} else "unknown",
                "pending": self._pending.contains_entry((file.name, file.path_pair_id, file.path_pair_name)),
                "floor_present": record.counters is not None,
                "floor_identity_match": matches(record.floor_identity),
                "publication_present": publication is not None,
                "publication_identity_match": matches(getattr(publication, "job_identity", None)),
                "floor_disposition": floor if floor in {"applied", "missing_local", "reset_stop", "reset_zero",
                                                        "invalidated", "not_called"} else "unknown",
            }
        except Exception:
            return None

    def apply_floor(self, file: ModelFile, prior: ModelFile | None = None, *, adding: bool = False) -> tuple[str, bool]:
        record = self._floors.record(file.file_id)
        floor = record.counters
        if floor is None and prior is None:
            return ("none" if adding else "not_called"), False
        provenance = record.provenance()
        if floor is None and provenance.invalidated:
            return "invalidated", False
        pending = file.file_id in self._pending
        committed = pending and provenance.committed
        stored = floor is not None
        if floor is None:
            assert prior is not None
            floor = prior.download_progress, prior.transferred_size
        decision = apply_pending_floor(file, PendingFloorEvidence(
            floor, pending, stored=stored, presentation=pending and (committed or record.overlay_sourced), committed=committed,
        ))
        if decision.action == "revoke":
            self._trace.floor(file.file_id, "reset", decision.reason, True, poll_correlation=self._correlation)
            self._clear_floor(file.file_id)
            return ("reset_stop" if decision.reason == "explicit_stop" else "reset_zero"), True
        if stored and decision.reason == "missing_local":
            self._trace.floor(file.file_id, "refused", "missing_local", True, poll_correlation=self._correlation)
            return "missing_local", False
        return ("applied" if stored and (pending or adding) else "unknown"), False

    def preserve_queue_peers(self, builder, rows, continues, same_stage):
        """A disjoint Queue retired the census, not the peer's published reading."""
        poll = self._poll
        state = poll.state
        if (poll.intake.source not in ("cached_inflight", "cached_retry")
                or state.adopted is not None or state.latest is not None or state.retry_active
                or state.expires_at is None or state.healthy_lease is None
                or datetime.now() >= state.expires_at or not self._current()):
            return
        for row in rows:
            key = row.file_id
            if (row.type is not TransferKind.SEGMENTED or row.state is not TransferStatus.State.RUNNING
                    or key in self._pending or key in self.statuses or len(poll.raw.get(key, ())) != 1
                    or poll.raw[key][0] is not row or builder.get_lftp_status(key) is not row
                    or not same_stage(builder, key) or not continues(row, False)):
                continue
            shown, job = self._model.published_file_with_job_identity(key)
            overlay = self._model.active_progress_overlay(key)
            count = row.total_transfer_state.size_local
            if (overlay is not None and shown is not None and job == (row.id, row.type.value)
                    and type(count) is int and type(overlay.transferred_size) is int
                    and count < overlay.transferred_size == shown.transferred_size
                    and (base := state.queued_preview_base(row, overlay, poll.epoch)) is not None
                    and builder.preview_regular(row, base, self._model.get_file(key), retained=overlay)):
                self.render_peers[key] = overlay, job

    def _protected(self) -> tuple[ProtectedOverlays, frozenset[str]]:
        if self._authority.read_epoch(0) != self._poll.epoch:
            return {}, frozenset()
        protected = {}
        if (self._poll.intake.source in {"cached_inflight", "inflight_empty", "cached_retry"}
                and callable(self._authority.ordinary_peers)):
            protected.update(self._authority.ordinary_peers())
        protected.update(self.render_peers)
        ordinary_peer_ids = frozenset(protected)
        for file_id in self.direct.preserve:
            try:
                file = self._model.get_file(file_id)
            except ModelError:
                continue
            if not self._authority.stopped(file.full_path, file.path_pair_id):
                protected[file_id] = self.direct.prior[file_id], self.direct.prior_jobs[file_id]
        return protected, ordinary_peer_ids

    def _pending_matches(self, file_id: str, identity: JobIdentity) -> bool:
        record = self._floors.record(file_id).publication
        return isinstance(record, PendingCompletionPublication) and record.job_identity == identity

    def _cached_mirrors(self) -> dict[str, JobIdentity]:
        return self.healthy_cached_mirrors() | self._refreshing_mirrors()

    def replace(self, operation: Callable[[], object], *, target: str | None = None) -> object:
        protected, peer_ids = self._protected()
        statuses = self.statuses
        if self.render_peers:
            # The structural input predates these exact same-job observations.
            statuses = {key: row for key, row in statuses.items() if key not in self.render_peers}
        return self._model.apply_authoritative_root_replacement(
            operation, statuses, self._authority.root_epoch,
            protected_overlays=protected, counterless_base_file_ids=peer_ids,
            cached_mirror_owners=self._cached_mirrors(),
            pending_completion_matches=self._pending_matches if self._poll.intake.fresh_healthy else None,
            target=target,
        )

    def _scan_peers(self, selected: Set[str]) -> ProtectedOverlays:
        # A partial scan has no new measurement for an unrelated running job.
        # A recent positive row can confirm its existing projection even when
        # the poll was not a complete census. It cannot grant new counters.
        poll = self._poll
        if (poll.intake.source not in {"cached_inflight", "cached_retry"} or not self._current()
                or poll.state.expires_at is None or datetime.now() > poll.state.expires_at):
            return {}
        receipt = poll.state.origin(poll.epoch)
        if receipt is None:
            return {}
        protected = {}
        original = status_rows_by_file_id(receipt.statuses)
        for key, row in unique_status_rows(original, poll.filtered).items():
            if (key in selected or row is not original[key][0] or key in self.statuses
                    or row.state is not TransferStatus.State.RUNNING or type(row.id) is not int
                    or self._authority.stopped(row.name, row.path_pair_id)):
                continue
            count = row.total_transfer_state.size_local
            overlay = self._model.active_progress_overlay(key)
            if type(count) is int and count > 0 and overlay is not None and count == overlay.transferred_size:
                protected[key] = overlay, (row.id, row.type.value)
        return protected

    def replace_scan_delta(
            self, operation: Callable[[], object], *, after_full_build: bool, selected: Set[str],
    ) -> object:
        if after_full_build:
            return self._model.apply_with_active_progress_retained(operation)
        protected = self._scan_peers(selected)
        return self._model.apply_authoritative_root_replacement(
            operation, self.statuses, self._authority.root_epoch, cached_mirror_owners=self._cached_mirrors(),
            protected_overlays=protected, confirmed_scan_peers=protected.keys(),
        )

    def _retire_quiet_mirrors(self) -> None:
        # A completed folder can have no scan diff while its peer changes.
        # Apply the same job and lifecycle checks as a structural replacement
        # before retiring its live counters, so no observer sees the old base.
        if not self._pending or not self._poll.intake.fresh_healthy or not self._current():
            return
        for key, job in self.direct.prior_jobs.items():
            if (job[1] != "mirror" or key in self._poll.raw or key not in self._pending
                    or not self._pending_matches(key, job) or self._model.active_progress_overlay(key) is None):
                continue
            root = self._model.get_file(key)
            if not self._authority.stopped(root.full_path, root.path_pair_id):
                self.replace(lambda: None, target=key)

    def _clear_rejected(self, refresh: dict[str, JobIdentity] | None = None) -> None:
        self._retire_quiet_mirrors()
        protected, ordinary_peer_ids = self._protected()
        if refresh is None:
            refresh = self._refreshing_mirrors()
        if protected or refresh:
            preserved = self._model.matching_active_progress_overlays(
                protected, self._authority.root_epoch, counterless_base_file_ids=ordinary_peer_ids,
            )
            self._model.clear_active_progress_overlays_except(preserved.union(refresh))
        else:
            self._model.clear_active_progress_overlays()

    def retire_rejected(self) -> None:
        if self.direct.clear_pending:
            self._clear_rejected()
            self.direct.clear_pending = False

    def clear_before_adoption(self, replace: Callable[[Callable[[], object]], object]) -> None:
        refresh = self._refreshing_mirrors()
        if self.direct.clear_pending or refresh:
            self._clear_rejected(refresh)
            self.direct.clear_pending = False
        else:
            replace(self._model.clear_active_progress_overlays)

    def finish_install(self, publication: StructuralRootInstall) -> bool:
        if not publication.finish():
            return False
        if callable(self._authority.refresh_command_targets):
            self._authority.refresh_command_targets()
        return True

    def reconcile_delta(
            self, builder: ModelBuilder, *, scoped_candidate: bool, annotate: Callable[[ModelFile, ModelFile], None],
            trace: bool, lineage: Callable[..., None],
    ) -> DeltaResult:
        def install(replacements: Iterable[tuple[ModelFile, ModelFile]]) -> bool:
            publication = StructuralRootInstall(self._model)

            def replace() -> None:
                for old, new in replacements:
                    annotate(new, old)
                    floor, _ = self.apply_floor(new)
                    if old != new:
                        identity = self.structural_identity(new)
                        publication.update(old, new, identity, self.floor_context(new, "active_delta", identity, floor))

            self.replace(replace)
            return self.finish_install(publication)

        direct = self.direct
        blocked = ((bool(direct.preserve) and not direct.reconcile) or direct.outcome in {"lifecycle_epoch", "job_identity"}
                   or (direct.outcome == "status_identity" and not direct.preserve) or not self._poll.intake.fresh_healthy)
        return reconcile_active_delta(
            builder, self._model, contains=self._contains, install=install,
            eligible=not direct.accepted and not scoped_candidate, blocked=blocked,
            diagnostics_only=blocked and self._poll.intake.source == "cached_retry" and trace, trace=trace, lineage=lineage,
        )

    def can_batch_peer_scan(self, builder: ModelBuilder) -> bool:
        """Let the next native poll reconcile an unrelated active scan.

        A cached poll cannot publish a delta. Keep the scan dirty for a fresh
        poll, bounded by the last accepted receipt, never by successive wakes.
        No cached observation supplies completion or publication authority.
        """
        poll = self._poll
        state = poll.state
        if (poll.intake.source not in {"cached_retry", "cached_inflight", "fresh_healthy"} or state.retry_active
                or not self._current() or state.expires_at is None or datetime.now() > state.expires_at):
            return False
        # A healthy poll may report measurements without proving absence of
        # other jobs. Only its observed rows may wait. Never use carried rows.
        receipt = state.origin(poll.epoch)
        if (receipt is None or receipt.exits
                or not 0 <= monotonic_ns() - receipt.accepted_ns <= 250_000_000):
            return False
        keys = builder.active_scan_repaint_roots(fresh=poll.intake.fresh_healthy)
        if not keys:
            return False
        rows = unique_status_rows(poll.raw, receipt.statuses)
        pending = self._pending.snapshot()
        active: dict[str | None, set[str]] = {}
        for key in keys:
            row = rows.get(key)
            if (row is None or row is not poll.raw[key][0] or row is not builder.get_lftp_status(key)
                    or row.state != TransferStatus.State.RUNNING or row.path_pair_id is None
                    or key in pending.file_ids or not self._contains(key)
                    or self._authority.stopped(row.name, row.path_pair_id)):
                return False
            active.setdefault(row.path_pair_id, set()).add(row.name)
            active.setdefault(None, set()).add(row.name)
        for pair, names in active.items():
            if any(path.split("/", 1)[0] in names for path in pending.by_pair.get(pair, ())):
                return False
        return True

    def select_build(self, inputs: BuildInputs, delta: DeltaResult, *, candidate: bool, retired: bool,
                     progressive: bool, has_pending: Callable[[], object]) -> BuildRoute:
        return inputs.select(self.direct, delta, candidate=candidate, retired=retired, progressive=progressive,
                             fresh=self._poll.intake.fresh_healthy, has_pending=has_pending)
