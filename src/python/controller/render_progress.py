"""Let the controller publish measured counters during a private full render."""

from __future__ import annotations

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
import posixpath
from threading import Event
from time import monotonic
from types import MappingProxyType
from weakref import ReferenceType, ref

from common import native_poll
from model import ActiveProgressOverlay, ModelFile
from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from . import render_costs
from .active_progress_publication import admit_direct_root_counters, status_rows_by_file_id
from .automatic_placement import regular_authority
from .lftp_operation_owner import LftpOperationOwner, LftpStatusPoll
from .lftp_status_intake import _ACTIVE_POLL_INTERVAL, positive_running_mirror_identity
from .model_builder import ModelBuilder
from .omitted_stage import _Stage, _session, confirm_peer, has_unpublished_stage, recheck_peer
from .pending_completion import PendingCompletionSnapshot
from .pending_completion_floor import regular_job_identity
from .pending_folder import MirrorRetirement
from .pending_regular import RegularRetirement
from .peer_observation import observe_render_preview
from .placement_completion import MoveBinding
from .process_wake import queue_busy
from .queue_dispatch_registry import PendingQueueDispatch
from .queue_render import QueueContinuation, QueuePollReady, QueueRender, active_generation_snapshot
from .render_admission import RenderAdmission
from .render_diagnostics import render_observations
from .split_root_progress import percent_of_root
from .stop_display_progress import queue_transfer_paths
from .storage_geometry import configured_transfers_overlap
from .transfer_status_runtime import TransferStatusRuntime


class RenderSuperseded(Exception):
    """The controller admitted a newer lifecycle while the private render ran."""


class _DiscardedQueueBuild(Exception):
    """The owner already took this render's read through normal intake."""


@dataclass(frozen=True)
class _Root:
    row: TransferStatus
    shown: ModelFile
    epoch: int
    active: TransferStatus
    initial: SystemFile | None = None
    adopted_preview: bool = False


def _disjoint_preview(model, paths, prior, statuses):
    """Validate path separation against the entire adopted membership."""
    if len(statuses) > 64:
        return False
    routes = {}
    for row in statuses:
        file = model.published_file(row.file_id)
        route = queue_transfer_paths(file, paths) if file is not None else None
        if (route is None or row.remote_path != route[0]
                or row.local_path != posixpath.dirname(route[1]).rstrip("/") + "/"):
            return False
        routes[row.file_id] = route
    own = routes.pop(prior.file_id)
    return not any(configured_transfers_overlap(own, other) for other in routes.values())


@dataclass(frozen=True, slots=True, repr=False)
class _WaitingFolder:
    """Path reservation only. A wait without a mirror cannot prove completion."""

    key: str
    name: str
    pair: str
    route: tuple[str, str, str]
    binding: MoveBinding
    session: str
    source_wait: object
    state: ModelFile.State
    covered: bool

    def blocker(self, controller, authority):
        pending = controller._pending_completions
        file = controller._Controller__model.published_file(self.key)
        if (file is None or not file.is_dir or file.parent is not None or file.file_id != self.key
                or file.full_path != self.name or file.path_pair_id != self.pair
                or not authority.contains(self.name, self.pair)):
            return "folder_scope"
        # A final tree may be complete even when this attempt has no
        # verified staging source. Coverage is a stability check here.
        if (file.state is not self.state or file.complete_local_coverage is not self.covered
                or self.state not in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED)
                or (self.state is ModelFile.State.DOWNLOADED and not self.covered)):
            return "folder_state"
        if file.final_move_pending or file.final_move_active:
            return "folder_moving"
        if (file.is_stoppable or file.current_child_active or file.explicitly_stopped
                or controller._Controller__is_explicitly_stopped(self.name, self.pair)
                or self.key in controller._Controller__pending_queues):
            return "folder_command"
        if pending.source_wait_marker(self.key) is not self.source_wait:
            return "folder_replaced"
        if (self.key in pending.folders or pending.folders.mirror(self.key) is not None
                or pending.folder_exit(self.key) is not None or pending.regular.record(self.key) is not None
                or pending.regular.stopping(self.key)):
            return "folder_owner"
        if (not self.session or self.session != controller._Controller__local_scan_process.session_token
                or authority.refreshing or type(self.binding.lifecycle_epoch) is not int
                or self.binding != authority.binding(self.key, self.pair)):
            return "folder_binding"
        if queue_transfer_paths(file, controller._placement_paths) != self.route:
            return "folder_path"
        return None


@dataclass(frozen=True, slots=True, repr=False)
class _Placements:
    snapshot: PendingCompletionSnapshot
    records: tuple[RegularRetirement, ...]
    mirrors: tuple[tuple[str, str, str, MirrorRetirement], ...]
    waiting: tuple[tuple[str, PendingQueueDispatch, int], ...]
    folders: tuple[_WaitingFolder, ...]

    def current(self, controller):
        pending = controller._pending_completions
        authority = regular_authority(controller, pending)
        queues = controller._Controller__pending_queues
        return (pending.snapshot() is self.snapshot
                and all(folder.blocker(controller, authority) is None for folder in self.folders)
                and (not self.waiting or len(queues) == len(self.waiting))
                and all(queues.get(key) is item and queues.owns_file_check(key, sequence)
                        and key not in pending
                        and not controller._Controller__is_explicitly_stopped(item.name, item.path_pair_id)
                        for key, item, sequence in self.waiting)
                and all(pending.folders.mirror(key) is retired and monotonic() < retired.deadline
                        and retired.baseline[0] == controller._Controller__local_scan_process.session_token
                        and authority.binding(key, pair) == retired.binding and authority.contains(name, pair)
                        and not controller._Controller__is_explicitly_stopped(name, pair)
                        for key, name, pair, retired in self.mirrors)
                and all(pending.regular.record(r.file_id) is r and not pending.regular.stopping(r.file_id)
                        and authority.current(r) and not controller._Controller__is_explicitly_stopped(r.name, r.pair_id)
                        for r in self.records))


@dataclass(frozen=True, slots=True)
class _PartialPreview:
    epoch: int
    session: str
    row: ReferenceType[TransferStatus]
    placements: _Placements | None = None


@dataclass(frozen=True, slots=True, repr=False)
class FolderRead:
    """One native request, its earlier membership and per-file ownership at render entry."""

    poll: LftpStatusPoll
    rows: Mapping[str, TransferStatus]
    epochs: Mapping[str, int]
    sequences: Mapping[str, int]
    masked: tuple[str, object] | None

    def confirmed_folders(self, controller, builder, transfer) -> frozenset[str]:
        """Match the exact disjoint reader again after ordinary intake has adopted it."""
        if self.masked is None or not self.poll.future.done():
            return frozenset()
        key, check = self.masked
        result = self.poll.read()
        poll = transfer.rows
        if (isinstance(result, Exception) or self.poll.epoch != poll.epoch
                or not poll.intake.fresh_healthy or poll.intake.rows is not result.statuses
                or controller._Controller__malformed_status_only_file_ids != {key}
                or any(controller.transfer_lifecycle.epoch(k) != e for k, e in self.epochs.items())):
            return frozenset()
        expiry = controller._lftp_status.expires_at
        if RenderProgress._peer_check(controller, builder, self.rows[key], poll.epoch, expiry) is not check:
            return frozenset()
        return frozenset(k for k, row in self.rows.items() if positive_running_mirror_identity(row) is not None)


@dataclass(frozen=True, slots=True)
class _ReleasedRead:
    """Scheduling hint for a poll still owned at private render release."""

    epoch: int
    session: str
    started_ns: int
    writers: tuple[tuple[str, int, int], ...]
    membership: tuple
    placements: _Placements | None

    def continuing(self, controller, current):
        # The normal consumer must have adopted precisely this positive read.
        # Binding uses the native request start, independent of optional tracing.
        positive = controller._lftp_status.positive
        if (positive is None or positive.started_ns != self.started_ns
                or positive.publication_epoch != self.epoch or positive.statuses is not current.statuses
                or positive.identities != self.membership
                or current.stage_recheck is not None or controller._Controller__pending_queues or len(self.writers) != len(current.statuses)):
            return False
        return all(row.type is TransferKind.SEGMENTED and row.state is TransferStatus.State.RUNNING
                   and (row.file_id, row.id, controller.transfer_lifecycle.epoch(row.file_id)) == identity
                   for row, identity in zip(current.statuses, self.writers, strict=True))


def _placement_blocker(controller, transfer, marker, current):
    """Keep normal placement exclusive unless the exact continuing read is proven."""
    if marker is None:
        return "no_preview"
    if marker.epoch != transfer.rows.epoch:
        return "epoch"
    if marker.session != controller._Controller__active_scan_process.session_token:
        return "scan_session"
    if current is None:
        return "origin"
    if current.staged_display:
        return "staged_display"
    placements = marker.placements
    if placements is not None and not placements.current(controller):
        return "placement_changed"
    if controller._pending_completions and placements is None:
        return "pending_completion"
    if transfer.retired_folders:
        return "retired_folder"
    if transfer.evictions is not None:
        return "eviction"
    if isinstance(marker, _ReleasedRead):
        if not marker.continuing(controller, current):
            return "writer_changed"
    elif not any(row is marker.row() for row in current.statuses):
        return "preview_changed"
    return None


def _disjoint_placements(controller, rows, *, allow_waiting=False, progress_only=False, trace=None):
    """Reserve every pending path. Only progress previews may pass an idle folder."""
    def refuse(reason):
        if trace is not None:
            trace.skip(reason)
        return None

    snapshot = controller._pending_completions.snapshot()
    paths = controller._placement_paths
    model = controller._Controller__model
    # Bound path comparisons on the controller. Larger sets retain the
    # ordinary exclusive placement pass.
    if not rows or not snapshot.file_ids or len(snapshot.file_ids) * len(rows) > 64:
        return refuse("placement_scope")
    if any(row.type is not TransferKind.SEGMENTED for row in rows):
        return refuse("placement_nonregular")
    retiring, records, mirrors, waiting, folders = [], [], [], [], []
    for key in snapshot.file_ids:
        file = model.published_file(key)
        record = controller._pending_completions.regular.record(key)
        if (file is None or not file.path_pair_id or file.explicitly_stopped
                or (route := queue_transfer_paths(file, paths)) is None):
            return refuse("retirement_path")
        if file.is_dir:
            retired = controller._pending_completions.folders.mirror(key)
            if record is not None or file.parent is not None:
                return refuse("folder_subject")
            if retired is None:
                if not progress_only:
                    return refuse("retirement_folder")
                # A dormant folder may be waiting through many polls. Keep
                # its full namespace reserved, without requiring a transfer
                # receipt from a different owner before reading this writer.
                wait = controller._pending_completions.source_wait_marker(key)
                if wait is None:
                    return refuse("folder_first_turn")
                authority = regular_authority(controller, controller._pending_completions)
                folder = _WaitingFolder(key, file.full_path, file.path_pair_id, route,
                                        authority.binding(key, file.path_pair_id),
                                        controller._Controller__local_scan_process.session_token, wait,
                                        file.state, file.complete_local_coverage)
                if (reason := folder.blocker(controller, authority)) is not None:
                    return refuse(reason)
                folders.append(folder)
            elif type(retired.binding.lifecycle_epoch) is not int:
                return refuse("folder_lifecycle")
            else:
                mirrors.append((key, file.full_path, file.path_pair_id, retired))
        else:
            if (record is None or (record.name, record.pair_id) != (file.full_path, file.path_pair_id)
                    or regular_job_identity(record.job) is None):
                return refuse("retirement_regular")
            records.append(record)
        retiring.append(route)
    queues = controller._Controller__pending_queues
    for row in rows:
        if row.state is not TransferStatus.State.RUNNING:
            item = queues.get(row.file_id)
            if (not allow_waiting or row.state is not TransferStatus.State.QUEUED or item is None
                    or len(rows) * len(queues) > 64 or not queues.owns_file_check(row.file_id, item.operation_sequence)):
                return refuse("placement_queue_owner")
            if not _disjoint_preview(model, paths, row, rows):
                return refuse("placement_queue_path")
            waiting.append((row.file_id, item, item.operation_sequence))
        file = model.published_file(row.file_id)
        if (file is None or file.is_dir or (route := queue_transfer_paths(file, paths)) is None
                or route[0] != row.remote_path or posixpath.dirname(route[1]).rstrip("/") + "/" != row.local_path):
            return refuse("placement_peer_path")
        if any(configured_transfers_overlap(route, peer) for peer in retiring):
            return refuse("placement_overlap")
    if waiting and len(waiting) != len(queues):
        return refuse("placement_queue_census")
    return _Placements(snapshot, tuple(records), tuple(mirrors), tuple(waiting), tuple(folders))


def disjoint_regular_retirement(controller, previous, rows):
    """Bind the removed job, without granting any completion or move authority."""
    if len(rows) != 1 or len(previous) != 2:
        return None
    placements = _disjoint_placements(controller, rows)
    if placements is None or len(placements.records) != 1 or placements.mirrors:
        return None
    record, = placements.records
    prior = previous.get(record.file_id, ())
    if (len(prior) != 1 or prior[0].state != TransferStatus.State.RUNNING
            or prior[0].type is not TransferKind.SEGMENTED or prior[0].id == rows[0].id
            or record.job != (prior[0].id, prior[0].type.value)):
        return None
    return placements


def measured_handoff_peer(controller, receipt, row) -> bool:
    """Only a continuing writer beside one independently verified retirement."""
    state = controller._lftp_status
    if (len(receipt.statuses) != 1 or receipt.statuses[0] is not row
            or len(receipt.staged_display) != 1 or receipt.stage_recheck is not None
            or state.latest is not receipt or state.origin(controller._Controller__progress_publication_epoch) is not receipt
            or state.retry_active or state.healthy_lease != (state.expires_at, receipt.epoch)
            or controller._Controller__pending_queues or controller._path_pair_refresh.requested
            or controller._transfer_settings.pending() or queue_busy(controller._Controller__command_queue)):
        return False
    stage, = receipt.staged_display
    if not isinstance(stage, _Stage):
        return False
    writer = stage.writer
    try:
        if writer.session != _session(controller._Controller__lftp):
            return False
    except Exception:
        return False
    if (writer.job == row.id or writer.pair != row.path_pair_id
            or stage.slots != {(row.id, row.name, True)}
            or writer.scan_session != controller._Controller__active_scan_process.session_token):
        return False
    pending = controller._pending_completions
    record = pending.regular.record(writer.key)
    if (record is None or record.job != (writer.job, TransferKind.SEGMENTED.value)
            or regular_authority(controller, pending).binding(writer.key, writer.pair) != writer.binding):
        return False
    placements = _disjoint_placements(controller, receipt.statuses)
    return placements is not None and placements.current(controller)


class RenderProgress:
    """The controller stays the sole writer and the native executor stays serial."""

    @classmethod
    def capture(cls, controller, builder, transfer, continues, *, continuation=None):
        trace = RenderAdmission(controller, transfer)
        source = transfer.rows.intake.source
        if type(builder) is not ModelBuilder or source not in ("cached_inflight", "fresh_healthy", "cached_retry"):
            trace.record("capture", "unsupported")
            return None
        owner = getattr(controller, "_Controller__lftp_owner", None)
        epoch = transfer.rows.epoch
        if not isinstance(owner, LftpOperationOwner):
            trace.record("capture", "owner_type")
            return None
        fresh = source == "fresh_healthy"
        resumed = fresh and owner.placement_turn_due
        placements = None
        released = False
        if resumed:
            # Require ordinary intake after a partial preview or a read
            # still pending when the previous private render finished.
            marker, owner.placement_preview = owner.placement_preview, None
            current = owner.status.origin(epoch)
            released = isinstance(marker, _ReleasedRead)
            placements = marker.placements if marker is not None else None
            blocker = _placement_blocker(controller, transfer, marker, current)
            if blocker is not None:
                trace.record("capture", "placement_turn", evidence={"blocked_by": blocker})
                owner.placement_turn_due = False
                return None
            owner.placement_turn_due = False
        if not isinstance(getattr(controller._get_lftp_status_snapshot, "__self__", None), TransferStatusRuntime):
            trace.record("capture", "adapter")
            return None
        receipt = owner.status.origin(epoch)
        if receipt is None:
            if source == "cached_inflight":
                lane = cls.after_queue(controller, builder, transfer, owner, continues, trace)
                if lane is not None:
                    return lane
                lane = cls._folder_read(controller, builder, transfer, owner, None, continues, trace)
                if lane is not None:
                    return lane
                startup = QueueRender.capture(controller, builder, owner, epoch, trace)
                if startup is not None:
                    return startup
            trace.record("capture", "no_origin")
            return None
        if not receipt.complete or receipt.unobserved:
            trace.record("capture", "incomplete_origin")
            return None
        if receipt.exits or not receipt.statuses or receipt.census is None:
            trace.record("capture", "owner_exit" if receipt.exits else "no_membership")
            return None
        states = receipt.membership_states(receipt.statuses, epoch)
        if states is None or any(state is None for state in states):
            trace.record("capture", "membership")
            return None
        if source == "cached_retry":
            # A scanner wake can start a full render just before the active
            # deadline. A real retry or an idle cache has no such authority.
            state = owner.status
            if (transfer.rows.intake.observation.kind != "not_due" or transfer.rows.intake.rows is not receipt.statuses
                    or state.retry_active or state.idle_authoritative or owner.placement_turn_due
                    or state.next_poll_at is None or state.next_poll_at > datetime.now() + _ACTIVE_POLL_INTERVAL
                    or controller._Controller__lftp.last_status_poll_healthy is not True):
                trace.record("capture", "cache_not_current")
                return None
        if source != "cached_inflight":
            if owner.status.latest is not receipt or owner.status.next_poll_at is None:
                trace.record("capture", "not_latest" if owner.status.latest is not receipt else "no_deadline")
                return None
            if owner.status_future is not None or owner.status.queue_refresh is not None:
                trace.record("capture", "outstanding" if owner.status_future is not None else "queue_refresh")
                return None
        elif owner.pending_read(epoch) is None:
            trace.record("capture", "no_pending")
            return None
        if (source == "cached_inflight" and continuation is None
                and controller._Controller__malformed_status_only_file_ids):
            # A masked regular row cannot be previewed. A different folder
            # can still cause normal intake to supersede the private render.
            lane = cls._folder_read(controller, builder, transfer, owner, receipt, continues, trace)
            if lane is not None:
                return lane
        roots, queued, seen, retain = {}, set(), set(), {}
        previous = status_rows_by_file_id(transfer.progress.prior)
        model = controller._Controller__model
        jobs = model.active_progress_overlay_job_identities_snapshot()
        for prior, identity in zip(receipt.statuses, receipt.census[0], strict=True):
            key = prior.file_id
            if (not prior.path_pair_id or not prior.name or "/" in prior.name or key in seen
                    or identity != (key, prior.path_pair_id, prior.remote_path, prior.local_path,
                                   prior.type, prior.state, prior.job_correlation)
                    or key in controller._pending_completions):
                trace.record("capture", "census_identity")
                return None
            seen.add(key)
            if prior.state is TransferStatus.State.QUEUED and prior.type is TransferKind.SEGMENTED:
                queued.add(key)
                trace.skip("queued")
                continue
            if positive_running_mirror_identity(prior) is not None:
                trace.skip("mirror")
                continue
            if (prior.state is not TransferStatus.State.RUNNING or prior.type is not TransferKind.SEGMENTED
                    or builder.get_lftp_status(key) is not prior):
                trace.record("capture", "unsupported_owner")
                return None
            active = prior
            shown = controller._Controller__model.published_file(key)
            if shown is None or not shown.is_stoppable or shown.is_dir or shown.state != ModelFile.State.DOWNLOADING:
                trace.skip("not_visible" if shown is None else "not_stoppable" if not shown.is_stoppable else "not_active")
                continue
            if not continues(prior, False):
                trace.skip("checkpoint")
                continue
            # A prior preview can be ahead of its structural receipt. In
            # that case prove continuity against the actual committed base.
            raw = prior.total_transfer_state
            if type(raw.size_local) is not int or type(shown.transferred_size) is not int:
                trace.skip("unmeasured")
                continue
            stage = builder.get_active_source_root(key)
            initial = stage if stage is not None and stage.size == 0 and continues(prior, True, initial=stage) else None
            if raw.size_local < shown.transferred_size:
                # Another full may start before the next native read
                # returns. Never interpret that old cached row as a reset.
                base, overlay = model.get_file(key), model.active_progress_overlay(key)
                if (fresh or jobs.get(key) != (prior.id, prior.type.value) or overlay is None
                        or overlay.transferred_size != shown.transferred_size
                        or not builder.preview_regular(prior, prior, base, retained=overlay, initial=initial)):
                    trace.skip("ahead_overlay")
                    continue
                retain[key] = overlay, jobs[key]
                shown = base
            elif raw.size_local > shown.transferred_size or (
                    resumed and jobs.get(key) == (prior.id, prior.type.value)
                    and model.get_file(key).transferred_size != raw.size_local):
                # The overlay can already show this newly adopted poll.
                # The private builder still owns the preceding base.
                # The newly stoppable writer can already have both its
                # current measurement and its matching published overlay.
                if ((released or placements is not None) and jobs.get(key) == (prior.id, prior.type.value)
                        and builder.preview_regular(prior, prior, shown, initial=initial)):
                    roots[key] = _Root(prior, shown, controller.transfer_lifecycle.epoch(key), active, initial)
                    continue
                if (jobs.get(key) != (prior.id, prior.type.value) or len(previous.get(key, ())) != 1
                        or not builder.preview_regular(prior, previous[key][0], model.get_file(key), initial=initial)):
                    trace.skip("behind_overlay")
                    continue
                prior, shown = previous[key][0], model.get_file(key)
            elif fresh and not resumed and jobs.get(key) == (prior.id, prior.type.value):
                # A cached partial preview may be the very poll now adopted.
                # Its published counters lead the builder's retained receipt.
                base = model.get_file(key)
                overlay = model.active_progress_overlay(key)
                if (type(base.transferred_size) is int and base.transferred_size < shown.transferred_size
                        and overlay is not None and overlay.transferred_size == shown.transferred_size
                        and len(previous.get(key, ())) == 1
                        and model.matching_active_progress_overlays(
                            {key: (overlay, jobs[key])}, controller.transfer_lifecycle.epoch)
                        and builder.preview_regular(prior, previous[key][0], base, initial=initial)
                        and _disjoint_preview(model, controller._placement_paths, prior, receipt.statuses)):
                    roots[key] = _Root(previous[key][0], base, controller.transfer_lifecycle.epoch(key),
                                       active, initial, adopted_preview=True)
                    continue
            roots[key] = _Root(prior, shown, controller.transfer_lifecycle.epoch(key), active, initial)
        consumed = {row.file_id for row in transfer.rows.consumed}
        # Waiting dispatches can only remain spectators. Every running
        # row still needs its own independently verified measurement.
        if (released or placements is not None) and (
                len(roots) + len(queued) != len(seen)
                or queued != ({item[0] for item in placements.waiting} if placements is not None else set())):
            trace.record("capture", "placement_turn", eligible=len(roots), evidence={"blocked_by": "partial_census"})
            return None
        if not roots and source == "cached_inflight" and continuation is None:
            lane = cls._folder_read(controller, builder, transfer, owner, receipt, continues, trace)
            if lane is not None:
                return lane
        if not roots or not (seen - queued <= consumed <= seen) or len(consumed) != len(transfer.rows.consumed):
            trace.record("capture", "no_eligible" if not roots else "consumed_mismatch", eligible=len(roots))
            return None
        lane = cls(controller, builder, transfer, owner, receipt, roots, queued, continues)
        if continuation is not None:
            lane.queue_reset = continuation.reset
        lane.resumed = resumed
        lane.placements = placements
        if placements is not None:
            lane.placement_scan = active_generation_snapshot(controller)
        lane.trace = trace
        if not lane.owner_current():
            trace.record("capture", "owner_fence", eligible=len(roots))
            return None
        # A queued command can block *new* observations, but cannot turn
        # the previous measured projection into an older cached base.
        transfer.progress.render_peers.update(retain)
        if not lane.current():
            trace.record("capture", "ingress_fence", eligible=len(roots))
            return None
        reason = "pending_read" if source == "cached_inflight" else "handoff" if lane.deadline is None else "scheduled"
        trace.record("capture", reason, eligible=len(roots),
                     evidence={"released_read": released, "disjoint": placements is not None,
                               "waiting_folders": len(placements.folders) if placements is not None else 0,
                               "covered_folders": sum(f.covered for f in placements.folders) if placements else 0}
                     if released or placements is not None else None)
        return lane

    @classmethod
    def _folder_read(cls, controller, builder, transfer, owner, receipt, continues, trace):
        """Let an unfinished folder read reach ordinary intake ahead of a cached rebuild."""
        epoch = transfer.rows.epoch
        poll = owner.pending_read(epoch)
        rows = owner.status.rows if receipt is None else receipt.statuses
        pending = controller._Controller__pending_queues
        # Bound pairwise overlap checks on the controller thread.
        if (poll is None or not rows or len(rows) > 8 or len(pending) > 8 or owner.placement_turn_due
                or transfer.retired_folders or transfer.evictions is not None
                or (receipt is None) != bool(pending)):
            return None
        # The old list proves neither membership after Queue nor completion.
        # It only identifies continuing owners that could justify giving up
        # an unpublished render if the exact pending request overtakes it.
        previous = {}
        folders = 0
        markers = controller._Controller__malformed_status_only_file_ids
        masked = None
        for row in rows:
            key = row.file_id
            if not row.path_pair_id or key in previous or key in controller._pending_completions:
                return None
            previous[key] = row
            if row.type is TransferKind.SEGMENTED and row.state is TransferStatus.State.QUEUED:
                # Queue owns a waiting command before the builder has a running row.
                if key not in pending:
                    return None
                continue
            if key in pending:
                return None
            if key in markers:
                if len(markers) != 1:
                    return None
                check = cls._peer_check(controller, builder, row, epoch, owner.status.expires_at)
                if check is None:
                    trace.skip("unbound_recheck")
                    return None
                masked = key, check
                trace.skip("peer_recheck")
            elif builder.get_lftp_status(key) is not row:
                return None
            if positive_running_mirror_identity(row) is not None:
                folders += 1
            elif row.type is not TransferKind.SEGMENTED or row.state is not TransferStatus.State.RUNNING:
                return None
        members = previous.keys() | pending.keys()
        if not folders or len(members) > 8:
            return None
        lane = cls(controller, builder, transfer, owner, receipt, {}, set(pending), continues)
        added = pending.keys() - previous.keys()
        if len(added) == 1 and not lane.bind_queue_reset(next(iter(added))):
            trace.record("capture", "missing_queue_reset")
            return None
        lane.trace = trace
        lane.folder_read = FolderRead(
            poll, MappingProxyType(previous),
            MappingProxyType({key: controller.transfer_lifecycle.epoch(key) for key in members}),
            MappingProxyType({key: item.operation_sequence for key, item in pending.items()}), masked,
        )
        if not lane.current():
            return None
        trace.record("capture", "folder_read", eligible=folders,
                     evidence={"journal_pending": lane.queue_reset is not None})
        return lane

    @staticmethod
    def _peer_check(controller, builder, row, epoch, expiry):
        scan = active_generation_snapshot(controller)
        if scan is None or scan[0] != controller._Controller__active_scan_process.session_token:
            return None
        checks = controller._Controller__updater._checkpoint_ownership
        return checks.pending_peer(row, builder.get_lftp_status(row.file_id), scan[0], scan[1], epoch,
                                   controller.transfer_lifecycle.epoch(row.file_id), expiry)

    def _markers_current(self):
        keys = self.controller._Controller__malformed_status_only_file_ids
        proof = self.folder_read
        if proof is None or proof.masked is None:
            return not keys
        key, check = proof.masked
        return (keys == {key} and self.owner.status.expires_at == self.expiry
                and self._peer_check(self.controller, self.builder, proof.rows[key], self.epoch, self.expiry) is check)

    def _folder_blocker(self, poll: LftpStatusPoll) -> str | None:
        """Cancel only the old rendering. The real consumer still owns the entire read."""
        proof = self.folder_read
        if (proof is None or proof.poll is not poll or self.discard is None or not self.current()
                or self.owner.pending_read(self.epoch) is not poll):
            return "owner"
        result = poll.read()
        if (isinstance(result, Exception) or not result.complete or not result.healthy or not result.positive
                or result.exits or result.staged_display or result.stage_recheck is not None
                or len(result.statuses) != len(result.rows) or len(result.statuses) != len(proof.epochs)):
            return "census"
        paths = self.controller._placement_paths
        seen, routes, advanced = set(), [], False
        for row, identity in zip(result.statuses, result.rows, strict=True):
            key = row.file_id
            if (key in seen or key not in proof.epochs
                    or self.controller.transfer_lifecycle.epoch(key) != proof.epochs[key]
                    or key in self.controller._pending_completions or not row.path_pair_id
                    or self.controller._Controller__is_explicitly_stopped(row.name, row.path_pair_id)
                    or identity != (key, row.path_pair_id, row.remote_path, row.local_path,
                                    row.type, row.state, row.job_correlation)):
                return "identity"
            seen.add(key)
            shown, job = self.model.published_file_with_job_identity(key)
            route = queue_transfer_paths(shown, paths) if shown is not None else None
            if (route is None or row.remote_path != route[0] or shown.explicitly_stopped
                    or row.local_path != posixpath.dirname(route[1]).rstrip("/") + "/"
                    or any(configured_transfers_overlap(route, peer) for peer in routes)):
                return "path"
            routes.append(route)
            prior = proof.rows.get(key)
            if prior is None or prior.type is TransferKind.SEGMENTED:
                if (row.type is not TransferKind.SEGMENTED or shown.is_dir
                        or row.state not in (TransferStatus.State.RUNNING, TransferStatus.State.QUEUED)
                        or key in self.dispatches and self.dispatches[key].operation_sequence != proof.sequences[key]):
                    return "queue"
                if prior is not None and (
                        prior.remote_path != row.remote_path or prior.local_path != row.local_path
                        or prior.state is TransferStatus.State.RUNNING
                        and (row.id != prior.id or row.state is not prior.state)):
                    return "peer_changed"
                continue
            raw = row.total_transfer_state
            if (job is None or positive_running_mirror_identity(row) != job
                    or positive_running_mirror_identity(prior) != job
                    or self.builder.get_lftp_status(key) is not prior or row.job_correlation != prior.job_correlation
                    or row.remote_path != prior.remote_path or row.local_path != prior.local_path
                    or not shown.is_dir or not shown.is_stoppable or shown.state != ModelFile.State.DOWNLOADING
                    or type(shown.transferred_size) is not int or type(raw.size_remote) is not int
                    or raw.size_remote != shown.remote_size or raw.size_remote != prior.total_transfer_state.size_remote
                    or type(raw.percent_local) is not int or not 0 < raw.percent_local < 100
                    or raw.size_local >= raw.size_remote
                    or raw.size_local < max(shown.transferred_size, prior.total_transfer_state.size_local)):
                return "counter"
            advanced |= raw.size_local > shown.transferred_size
        if not advanced:
            return "unchanged"
        if (not self.current() or self.owner.pending_read(self.epoch) is not poll
                or self.builder.pending_invalidation_token_ids() != self.tokens):
            return "changed"
        return None

    @classmethod
    def after_queue(cls, controller, builder, transfer, owner, continues, trace):
        """A disjoint Queue may carry a file witness, never the old census."""
        epoch = transfer.rows.epoch
        state = owner.status
        dispatches = controller._Controller__pending_queues
        if (not dispatches or state.latest is not None or state.adopted is not None
                or not state.rows or state.queue_refresh is not None
                or owner.placement_turn_due or owner.pending_read(epoch) is None):
            return None
        model = controller._Controller__model
        roots, queued = {}, set()
        for prior in state.rows:
            key = prior.file_id
            if (prior.type is not TransferKind.SEGMENTED or not prior.path_pair_id
                    or not prior.name or "/" in prior.name or key in roots or key in queued
                    or key in controller._pending_completions):
                return None
            if prior.state is TransferStatus.State.QUEUED and key in dispatches:
                queued.add(key)
                continue
            if (prior.state is not TransferStatus.State.RUNNING or key in dispatches
                    or builder.get_lftp_status(key) is not prior or not continues(prior, True)):
                return None
            shown = model.published_file(key)
            if (shown is None or not shown.is_stoppable or shown.is_dir
                    or shown.state != ModelFile.State.DOWNLOADING):
                return None
            if key in transfer.progress.render_peers:
                # The verified overlay leads the private structural base.
                overlay, job = transfer.progress.render_peers[key]
                if job != (prior.id, prior.type.value) or overlay != model.active_progress_overlay(key):
                    return None
                shown = model.get_file(key)
            elif not builder.preview_regular(prior, prior, shown):
                return None
            roots[key] = _Root(prior, shown, controller.transfer_lifecycle.epoch(key), prior)
        consumed = [row.file_id for row in transfer.rows.consumed]
        if (not roots or len(dispatches.keys() - queued) != 1 or len(set(consumed)) != len(consumed)
                or not roots.keys() <= set(consumed) <= roots.keys() | dispatches.keys()):
            return None
        lane = cls(controller, builder, transfer, owner, None, roots, set(dispatches), continues)
        target, = dispatches.keys() - queued
        if not lane.bind_queue_reset(target):
            trace.record("capture", "missing_queue_reset")
            return None
        lane.trace = trace
        if not lane.current():
            return None
        trace.record("capture", "queue_peer", eligible=len(roots))
        return lane

    def __init__(self, controller, builder, transfer, owner, receipt, roots, queued, continues):
        self.controller = controller
        self.model = controller._Controller__model
        self.builder = builder
        self.transfer = transfer
        self.owner = owner
        self.receipt = receipt
        self.epoch = transfer.rows.epoch
        self.bound = owner.pending_read(self.epoch) if receipt is None else None
        self.prior_rows = tuple(owner.status.rows) if receipt is None else ()
        self.roots = roots
        self.continues = continues
        self.refresh = controller._path_pair_refresh.generation
        self.active_session = controller._Controller__active_scan_process.session_token
        self.expiry = owner.status.expires_at
        # Starting a read clears latest. Give a newly closed writer its
        # verified handoff before a peer preview can invalidate that receipt.
        # The controller still owns the original deadline after publication.
        source = transfer.rows.intake.source
        handing_off = source == "fresh_healthy" and (
            has_unpublished_stage(receipt, self.model) or receipt.stage_recheck is not None
            or controller._pending_completions.folders.awaiting_preview(
                transfer.evictions, controller._Controller__pending_completion_progress,
            )
        )
        self.deadline = None if source == "cached_inflight" or handing_off else owner.status.next_poll_at
        self.tokens = builder.pending_invalidation_token_ids()
        self.queued = queued
        self.dispatches = dict(controller._Controller__pending_queues)
        self.partial = None
        self.queue_reset = None
        self.queue_guard = None
        self.folder_read: FolderRead | None = None
        self.queue_preview = None
        self.discard = None
        self.pool = self.discarded = None
        self.resumed = False
        self.placements = None

    def current(self):
        if not self.owner_current():
            return False
        if queue_busy(self.controller._Controller__command_queue):
            self.trace.record("fence", "command_ingress")
            return False
        return True

    def owner_current(self):
        controller, state = self.controller, self.owner.status
        epoch = self.epoch
        if self.owner.closing:
            reason = "closing"
        elif self.owner.operation_count():
            reason = "operation"
        elif controller._Controller__lftp_owner is not self.owner:
            reason = "transport"
        elif controller._Controller__active_scan_process.session_token != self.active_session:
            reason = "active_session"
        elif controller._Controller__model is not self.model or controller._Controller__model_builder is not self.builder:
            reason = "model"
        elif controller._Controller__progress_publication_epoch != epoch:
            reason = "epoch"
        elif controller._path_pair_refresh.requested or controller._path_pair_refresh.generation != self.refresh:
            reason = "refresh"
        elif controller._transfer_settings.pending():
            reason = "settings"
        elif not self.queues_current():
            reason = "queue_owner"
        elif not self._markers_current():
            reason = "malformed"
        elif state.origin(epoch) is not self.receipt:
            reason = "origin"
        elif self.receipt is None and (
                state.adopted is not None or state.latest is not None or state.expires_at != self.expiry
                or self.bound is None or self.owner.pending_read(epoch) is not self.bound
                or not state.rows or len(state.rows) != len(self.prior_rows)
                or any(row is not prior for row, prior in zip(state.rows, self.prior_rows))
                or state.queue_refresh is not None or self.owner.placement_turn_due):
            reason = "queue_read"
        elif self.placements is not None and (
                self.placement_scan is None or self.placement_scan != active_generation_snapshot(controller)
                or not self.placements.current(controller)):
            reason = "owner_fence"
        elif state.retry_active:
            reason = "retry"
        elif state.expires_at is None or datetime.now() >= state.expires_at:
            reason = "expired"
        elif state.healthy_lease != (state.expires_at, epoch if self.receipt is not None else epoch - 1):
            reason = "lease"
        else:
            return True
        self.trace.record("fence", reason)
        return False

    def bind_queue_reset(self, key):
        """Keep a single new dispatch tied to its unfinished journal work.

        The status owner can take a disjoint reading before the reply.
        Only the journal owner can complete the Queue command.
        """
        attempt = self.dispatches[key]
        if not attempt.awaiting_journal:
            return True
        resets = getattr(self.controller, "_queue_resets", None)
        reset = resets.pending.get(key) if resets is not None else None
        if reset is None:
            return False
        self.queue_reset = key, attempt.operation_sequence, reset
        return True

    def queues_current(self):
        queued = self.controller._Controller__pending_queues
        if len(queued) != len(self.dispatches):
            return False
        for key, item in queued.items():
            if key not in self.queued or self.dispatches.get(key) is not item:
                return False
            if self.queue_reset is not None and key == self.queue_reset[0]:
                # The backend accepted this root. Only already running peers
                # can publish while the controller still owns the journal.
                _, sequence, reset = self.queue_reset
                resets = getattr(self.controller, "_queue_resets", None)
                if (not item.awaiting_journal or not item.submitted_file or item.operation_sequence != sequence
                        or ModelFile.build_file_id(item.name, item.path_pair_id) != key
                        or not queued.owns(key, item) or resets is None or resets.pending.get(key) is not reset
                        or (reset.future.done() and (reset.future.cancelled() or reset.future.exception() is not None))
                        or not reset.current() or key in self.controller._pending_completions
                        or self.controller._Controller__is_explicitly_stopped(item.name, item.path_pair_id)):
                    return False
            elif not queued.owns_file_check(key, item.operation_sequence):
                return False
        return True

    def matches_queue(self, statuses):
        """Only one new dispatch may extend the exact previous set of peers."""
        if (len(statuses) != len(self.prior_rows) + 1 or any(type(row.id) is not int or row.id < 0 for row in statuses)
                or len({(row.state, row.id) for row in statuses}) != len(statuses)):
            return False
        rows = {row.file_id: row for row in statuses}
        if rows.keys() != self.queued | self.roots.keys():
            return False
        for prior in self.prior_rows:
            row = rows[prior.file_id]
            if (row.id, row.type, row.state, row.remote_path, row.local_path) != (
                    prior.id, prior.type, prior.state, prior.remote_path, prior.local_path):
                return False
        target, = self.queued - {row.file_id for row in self.prior_rows}
        waiting = rows[target]
        dispatch = self.dispatches[target]
        paths = self.controller._placement_paths
        if self.queue_reset is not None and not _disjoint_preview(self.model, paths, waiting, statuses):
            return False
        remote, stage = paths.remote(dispatch.path_pair_id), paths.stage(dispatch.path_pair_id)
        return (waiting.state in (TransferStatus.State.RUNNING, TransferStatus.State.QUEUED)
                and waiting.type is TransferKind.SEGMENTED
                and bool(remote) and bool(stage)
                and waiting.remote_path == posixpath.join(remote, dispatch.name)
                and waiting.local_path == stage.rstrip("/") + "/")

    def _owns(self, root, row):
        if root.initial is None:
            return self.continues(row, self.receipt is None or root.adopted_preview)
        return (self.builder.get_active_source_root(row.file_id) is root.initial
                and self.builder.get_local_source_root(row.file_id) is None
                and self.continues(row, True, initial=root.initial))

    def _disjoint(self, eligible, excluded):
        paths = self.controller._placement_paths
        resolved = {}
        for row in (*eligible, *excluded):
            route = queue_transfer_paths(self.roots[row.file_id].shown, paths)
            if (route is None or row.remote_path != route[0]
                    or row.local_path != posixpath.dirname(route[1]).rstrip("/") + "/"):
                return False
            resolved[row.file_id] = route
        return not any(configured_transfers_overlap(resolved[row.file_id], resolved[other.file_id])
                       for row in eligible for other in excluded)

    def observe(self, poll):
        if not self.current() or self.owner.pending_read(self.epoch) is not poll:
            self.trace.record("observe", "superseded")
            return False
        result = poll.read()
        if isinstance(result, Exception):
            self.trace.record("observe", "failed_read")
            return False
        if not result.complete or not result.healthy:
            self.trace.record("observe", "incomplete" if not result.complete else "unhealthy")
            return False
        if result.exits or not result.positive:
            self.trace.record("observe", "owner_exit" if result.exits else "not_positive")
            return False
        if result.staged_display or result.stage_recheck is not None:
            self.trace.record("observe", "stage_observation")
            return False
        if (len(result.statuses) != len(result.rows)
                or (not self.matches_queue(result.statuses) if self.receipt is None
                    else result.rows != self.receipt.census[0])):
            self.trace.record("observe", "census_changed")
            return False
        timing = self.owner.status.native_observation
        native_poll.stamp(timing, "preview_started_ns")
        accepted, eligible, excluded, seen = {}, [], [], set()
        rounded = False
        for row, identity in zip(result.statuses, result.rows, strict=True):
            key = row.file_id
            if (key in seen or key in self.controller._pending_completions
                    or identity != (key, row.path_pair_id, row.remote_path, row.local_path,
                                   row.type, row.state, row.job_correlation)):
                self.trace.record("observe", "row_identity")
                return False
            root = self.roots.get(key)
            seen.add(key)
            if root is None:
                continue
            if (self.builder.get_lftp_status(key) is not root.active or row.id != root.active.id
                    or self.controller.transfer_lifecycle.epoch(key) != root.epoch):
                self.trace.record("observe", "lifecycle")
                return False
            checkpoint = self._owns(root, row)
            if not checkpoint and (root.initial is None or not self.continues(row, False)):
                self.trace.record("observe", "checkpoint")
                return False
            raw = row.total_transfer_state
            shown, job = self.model.published_file_with_job_identity(key)
            if (shown is None or not shown.is_stoppable or shown.explicitly_stopped
                    or shown.state != ModelFile.State.DOWNLOADING or shown.remote_size != raw.size_remote
                    or type(shown.transferred_size) is not int
                    or type(shown.download_progress) is not int):
                self.trace.record("observe", "published_state")
                return False
            if (type(raw.size_local) is not int or type(raw.size_remote) is not int or type(raw.percent_local) is not int
                    or not 0 < raw.size_local < raw.size_remote or not 0 < raw.percent_local < 100
                    or raw.percent_local != raw.size_local * 100 // raw.size_remote):
                self.trace.projection(self.builder, row, root.row, root.shown)
                return False
            if job not in (None, (row.id, row.type.value)):
                self.trace.record("observe", "job_changed")
                return False
            if raw.size_local < shown.transferred_size or raw.size_local < root.active.total_transfer_state.size_local:
                self.trace.record("observe", "bytes_regression")
                return False
            percent = raw.percent_local
            if percent < shown.download_progress:
                # The PGET floor rounds whole-file bytes while the engine
                # truncates. Both counts must justify the same visible value.
                if not (percent + 1 == shown.download_progress < 100
                        and percent_of_root(shown.transferred_size, raw.size_remote) == shown.download_progress
                        and percent_of_root(raw.size_local, raw.size_remote) == shown.download_progress):
                    self.trace.record("observe", "percent_regression")
                    return False
                percent = shown.download_progress
                rounded = True
            if not checkpoint or not self.builder.preview_regular(row, root.row, root.shown, initial=root.initial):
                # This same-job reading lacks a file-local proof. Keep its
                # overlay untouched and leave this poll for ordinary intake.
                if not excluded:
                    if checkpoint:
                        self.trace.projection(self.builder, row, root.row, root.shown)
                    else:
                        self.trace.record("observe", "checkpoint")
                excluded.append(row)
                continue
            eligible.append(row)
            accepted[key] = ActiveProgressOverlay(percent, raw.size_local, raw.speed, raw.eta)
        if excluded and (not eligible or not self._disjoint(eligible, excluded)):
            return False
        admission = admit_direct_root_counters(eligible, accepted,
                                                self.model.active_progress_overlay_job_identities_snapshot())
        if admission.outcome != "accepted" or not self.current():
            self.trace.record("observe", "counter_shape" if admission.outcome != "accepted" else "publication_fence")
            return False
        jobs = admission.job_identities
        progress = self.transfer.progress
        try:
            observer = getattr(self.controller, "lock_observations", None)
            interval = observer.render_publication(timing) if observer is not None else nullcontext()
        except Exception:
            interval = nullcontext()
        with interval:
            changed, outcome = self.model.publish_active_lftp_root_counters(
                accepted, jobs, lambda key: self.current() and self._owns(self.roots[key], self.roots[key].active),
                self.controller.transfer_lifecycle.epoch, retire_omitted=False, isolate_listeners=True, require_all=True,
            )
        if outcome != "accepted":
            self.trace.record("observe", "model_rejected")
            return False
        for key in accepted:
            overlay = self.model.active_progress_overlay(key)
            if overlay is not None:
                progress.render_peers[key] = overlay, jobs[key]
                if key in changed and overlay == accepted[key]:
                    root = self.roots[key]
                    if self.receipt is None:
                        self.owner.remember_queue_preview(poll, root.active, overlay)
                    # Retain exact measurement provenance for a cached
                    # rebuild after the writer renames its temporary file.
                    if self.receipt is None or root.adopted_preview or root.row is root.active:
                        self.owner.status.remember_preview_base(root.row, root.active, overlay, self.epoch)
        if changed:
            native_poll.stamp(timing, "preview_published_ns")
        # A mirror carries child observations, and an unreadable regular
        # row may carry a reset. Leave that whole result for normal intake.
        # Leave the original engine percentage for ordinary intake.
        intact = not rounded and self.receipt is not None and len(accepted) + len(self.queued) == len(result.statuses)
        if (self.queue_guard is not None and changed and not excluded and not rounded
                and len(accepted) == len(self.roots)
                and all(row.state == TransferStatus.State.QUEUED for row in result.statuses if row.file_id in self.queued)):
            self.queue_preview = poll
        # Never chain deferrals: a resumed render cannot postpone another
        # placement opportunity, even when the next census also looks idle.
        if (not intact and not rounded and changed and self.deadline is not None and not self.resumed and not excluded
                and not self.transfer.retired_folders
                and self.transfer.evictions is None):
            measured = next(row for row in eligible if row.file_id in changed)
            placements = (_disjoint_placements(self.controller, result.statuses, allow_waiting=True,
                                                progress_only=True, trace=self.trace)
                          if self.controller._pending_completions else None)
            if placements is not None or not self.controller._pending_completions:
                self.partial = poll, _PartialPreview(self.epoch, self.active_session, ref(measured), placements)
        observe_render_preview(self.controller, timing, self.receipt, poll.correlation,
                               self.transfer.rows.intake.source, len(changed), intact, epoch=self.epoch)
        self.trace.record("observe", "continuing" if intact else "needs_intake", eligible=len(accepted))
        return intact

    def preserve_disjoint(self, transfer):
        """Only protect exact overlays retained by the command's path and lifecycle checks."""
        controller = self.controller
        if (transfer.rows.intake.source not in ("cached_inflight", "cached_retry")
                or datetime.now() >= self.expiry or controller._path_pair_refresh.requested
                or controller._path_pair_refresh.generation != self.refresh
                or controller._Controller__active_scan_process.session_token != self.active_session
                or controller._Controller__model is not self.model or self.owner.status.retry_active):
            return
        visible = self.transfer.progress.render_peers
        matches = self.model.matching_active_progress_overlays(visible, controller.transfer_lifecycle.epoch)
        for row in transfer.rows.consumed:
            key = row.file_id
            if (key in matches and key in self.roots and row is self.roots[key].active and transfer.rows.counts.get(key) == 1
                    and key not in controller._pending_completions and key not in controller._Controller__pending_queues
                    and not controller._Controller__is_explicitly_stopped(row.name, row.path_pair_id)):
                transfer.progress.render_peers[key] = visible[key]

    def finish_measurement(self, poll):
        """Only an unchanged positive census may release the original proof.

        A new job, omitted job, terminal reading, stale owner or interrupted
        read stays on the normal harvest path with no absence authority.
        No expiry, checkpoint, poll adoption or command is advanced here.
        """
        owner = self.owner
        state = owner.status
        if (self.receipt is None or not self.current() or owner.pending_read(self.epoch) is not poll
                or state.latest is not None or state.origin(self.epoch) is not self.receipt
                or owner.take_status(poll, self.epoch) != "accepted"):
            return False
        state.latest = self.receipt
        state._poll_started_ns = None
        state.native_observation = None
        self.controller._poll_trace.correlation = None
        return True

    @staticmethod
    def commands_waiting(queue):
        if not queue.mutex.acquire(False):
            return False
        try:
            return bool(queue.queue)
        finally:
            queue.mutex.release()

    def bind_render(self, renders, discarded):
        """One turn owns the worker, including a single Queue replacement."""
        if discarded is not None:
            self.pool, self.discarded = discarded.pool, discarded.abandoned
        elif renders is not None and (
                self.folder_read is not None or self.receipt is None and not self.controller._pending_completions):
            self.discard = Event()
            self.queue_guard = {
                key: (item.operation_sequence, self.controller.transfer_lifecycle.epoch(key))
                for key, item in self.dispatches.items()
            }
            self.pool = renders.enter_context(ThreadPoolExecutor(max_workers=1, thread_name_prefix="SeedSyncRender"))

    def _queue_preview_current(self, poll):
        controller = self.controller
        result = poll.read()
        if (isinstance(result, Exception) or controller._pending_completions
                or self.builder.pending_invalidation_token_ids() != self.tokens
                or not self.matches_queue(result.statuses)):
            return False
        for key, item in self.dispatches.items():
            if (self.queue_guard[key] != (item.operation_sequence, controller.transfer_lifecycle.epoch(key))
                    or controller._Controller__is_explicitly_stopped(item.name, item.path_pair_id)):
                return False
        return all(self._owns(root, root.active) for root in self.roots.values()) and self.current()

    def _between_queue_roots(self):
        if self.discard.is_set():
            raise _DiscardedQueueBuild()

    @classmethod
    def join_abandoned(cls, controller, continuation):
        """A refused preview cannot poll, but the owner can still dispatch commands."""
        future = continuation.abandoned
        superseded = False
        owner = controller._Controller__lftp_owner
        while True:
            observed = controller.process_wake_generation()
            controller.decisions.serve_pre_send()
            if not owner.closing and cls.commands_waiting(controller._Controller__command_queue):
                superseded = True
                controller._Controller__process_commands()
            if future.done():
                break
            controller.wait_for_process_wake(observed, 1.)
        future.result()
        if superseded or owner.closing:
            raise RenderSuperseded()

    def serve(self, future):
        controller, owner = self.controller, self.owner
        poll = owner.pending_read(self.epoch)
        deadline = None
        if self.deadline is not None:
            deadline = monotonic() + max(0., (self.deadline - datetime.now()).total_seconds())
        superseded = False
        while not future.done():
            observed = controller.process_wake_generation()
            controller.decisions.serve_pre_send()
            # Supersession cancels previews. It does not release a replacement
            # queued behind a held predecessor, so keep serving later commands.
            if ((not superseded or self.discarded is not None) and not owner.closing
                    and self.commands_waiting(controller._Controller__command_queue)):
                self.trace.record("serve", "command")
                superseded = True
                poll = None
                deadline = None
                controller._Controller__process_commands()
            if deadline is not None and poll is None and monotonic() >= deadline:
                deadline = None
                if (self.current() and owner.status.latest is self.receipt and owner.status_future is None
                        and owner.status.next_poll_at == self.deadline):
                    controller._get_lftp_status_snapshot()
                    poll = owner.pending_read(self.epoch)
                    self.trace.record("serve", "issued" if poll is not None else "not_submitted")
                else:
                    self.trace.record("serve", "deadline_fence")
            if poll is not None and poll.future.done():
                if self.folder_read is not None:
                    reason = self._folder_blocker(poll)
                    if reason is None and not future.done():
                        self.discard.set()
                        self.trace.record("release", "folder_poll_ready")
                        raise QueuePollReady(QueueContinuation(self.pool, future, self.queue_reset, self.folder_read))
                    self.trace.record("observe", "folder_deferred", evidence={"blocked_by": reason or "finished"})
                    poll = None
                elif deadline is None:
                    if self.observe(poll):
                        deadline = monotonic() + _ACTIVE_POLL_INTERVAL.total_seconds()
                        if self.deadline is not None:
                            if not self.finish_measurement(poll):
                                self.trace.record("serve", "handoff_refused")
                                deadline = None
                            # Leave time for the established placement pass.
                            # A late or contradictory read must be harvested
                            # normally, without another resumed preview.
                            if self.placements is not None:
                                deadline = None
                            poll = None
                    elif self.queue_preview is poll:
                        # Do not throw away short builds. If another read
                        # becomes due, the changed census needs real intake.
                        deadline = monotonic() + _ACTIVE_POLL_INTERVAL.total_seconds()
                    else:
                        poll = None
                elif monotonic() >= deadline:
                    if (not self.current() or owner.pending_read(self.epoch) is not poll
                            or future.done()):
                        poll = None
                        deadline = None
                    elif self.queue_preview is poll:
                        if self._queue_preview_current(poll) and not future.done():
                            # Leave the exact Future with its owner. Only the
                            # old private model is disposable, never the poll.
                            self.discard.set()
                            self.trace.record("release", "queue_poll_ready")
                            raise QueuePollReady(QueueContinuation(self.pool, future, self.queue_reset))
                        poll = deadline = None
                    else:
                        # Only an intact, strictly continuing sample can be
                        # followed by another read. Leave all other outcomes
                        # for normal intake and never borrow absence authority.
                        controller._get_lftp_status_snapshot()
                        if self.current() and owner.status.latest is not None:
                            controller._get_lftp_status_snapshot()
                        poll = owner.pending_read(self.epoch)
                        deadline = None
            if future.done():
                break
            timeout = max(0., deadline - monotonic()) if deadline is not None else 1.
            controller.wait_for_process_wake(observed, timeout)
        release_evidence = None
        if self.deadline is not None and owner.pending_read(self.epoch) is not None:
            # Preserve the next placement turn until ordinary intake
            # verifies the exact poll and the work still waiting.
            owner.placement_turn_due = True
            owner.placement_preview = None
            if self.partial is not None and not superseded and owner.pending_read(self.epoch) is self.partial[0]:
                owner.placement_preview = self.partial[1]
            elif (not superseded and poll is owner.pending_read(self.epoch) and self.current()
                  and self.placements is None and not controller._Controller__pending_queues
                  and self.receipt is not None
                  and owner.status._poll_started_ns is not None
                  and self.receipt.census is not None
                  and len(self.roots) == len(self.receipt.statuses) <= 64):
                # The read had no preview decision. A new submission or discard
                # clears this hint. Only normal intake can establish continuity.
                placements = (_disjoint_placements(controller, self.receipt.statuses, progress_only=True,
                                                    trace=self.trace)
                              if controller._pending_completions else None)
                if placements is not None or not controller._pending_completions:
                    owner.placement_preview = _ReleasedRead(
                        self.epoch, self.active_session, owner.status._poll_started_ns,
                        tuple((key, root.active.id, root.epoch) for key, root in self.roots.items()),
                        self.receipt.census[0], placements,
                    )
            release_evidence = {
                "poll_unobserved": poll is owner.pending_read(self.epoch),
                "placement_pending": bool(controller._pending_completions),
                "waiting": len(self.queued), "writers": len(self.roots),
                "preview_bound": owner.placement_preview is not None,
                "resumed": self.resumed,
            }
        self.trace.record("release", "superseded" if superseded else "render_finished", evidence=release_evidence)
        return superseded

    def build(self, timing, kwargs):
        controller = self.controller
        private = self.builder.fork_render()
        if self.discard is not None:
            private.between_roots = self._between_queue_roots
        check = self.receipt.stage_recheck if self.transfer.rows.intake.fresh_healthy else None
        backend = controller._Controller__lftp

        def run():
            if self.discarded is not None:
                self.discarded.result()
            with render_observations(delivery=controller.runtime_turn.render_delivery,
                                     diagnostics=controller._Controller__context.performance_diagnostics), \
                    render_costs.measure(timing):
                try:
                    candidate = private.build_model(**kwargs)
                except _DiscardedQueueBuild:
                    return None
                return candidate, check is not None and recheck_peer(backend, check)

        with (nullcontext(self.pool) if self.pool is not None else
              ThreadPoolExecutor(max_workers=1, thread_name_prefix="SeedSyncRender")) as pool:
            future = pool.submit(run)
            future.add_done_callback(lambda _: controller.wake_process())
            superseded = self.serve(future)
            model, verified = future.result()
        if (superseded or controller._Controller__lftp_owner is not self.owner
                or controller._Controller__model_builder is not self.builder
                or controller._Controller__model is not self.model
                or controller._Controller__progress_publication_epoch != self.epoch
                or self.builder.pending_invalidation_token_ids() != self.tokens):
            raise RenderSuperseded()
        self.builder.adopt_render(private)
        if check is not None and self.current() and self.owner.status.latest is self.receipt:
            confirm_peer(controller, self.receipt, verified)
        return model
