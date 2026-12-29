"""Let the controller publish measured counters during a private full render."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
from time import monotonic

from common import native_poll
from model import ActiveProgressOverlay, ModelFile
from model.transfer import TransferKind, TransferStatus

from . import render_costs
from .active_progress_publication import admit_direct_root_counters, status_rows_by_file_id
from .lftp_operation_owner import LftpOperationOwner
from .lftp_status_intake import _ACTIVE_POLL_INTERVAL, positive_running_mirror_identity
from .model_builder import ModelBuilder
from .omitted_stage import has_unpublished_stage
from .peer_observation import observe_render_preview
from .process_wake import queue_busy
from .render_diagnostics import render_observations
from .transfer_status_runtime import TransferStatusRuntime


class RenderSuperseded(Exception):
    """The controller admitted a newer lifecycle while the private render ran."""


@dataclass(frozen=True)
class _Root:
    row: TransferStatus
    shown: ModelFile
    epoch: int
    active: TransferStatus


class RenderProgress:
    """The controller stays the sole writer and the native executor stays serial."""

    @classmethod
    def capture(cls, controller, builder, transfer, continues):
        source = transfer.rows.intake.source
        if type(builder) is not ModelBuilder or source not in ("cached_inflight", "fresh_healthy", "cached_retry"):
            return None
        owner = getattr(controller, "_Controller__lftp_owner", None)
        epoch = transfer.rows.epoch
        if not isinstance(owner, LftpOperationOwner):
            return None
        fresh = source == "fresh_healthy"
        if fresh and owner.placement_turn_due:
            owner.placement_turn_due = False
            return None
        if not isinstance(getattr(controller._get_lftp_status_snapshot, "__self__", None), TransferStatusRuntime):
            return None
        receipt = owner.status.origin(epoch)
        if (receipt is None or not receipt.complete or receipt.unobserved or receipt.exits
                or not receipt.statuses or receipt.census is None):
            return None
        states = receipt.membership_states(receipt.statuses, epoch)
        if states is None or any(state is None for state in states):
            return None
        if source == "cached_retry":
            # A scanner wake can start a full render just before the active
            # deadline. A real retry or an idle cache has no such authority.
            state = owner.status
            if (transfer.rows.intake.observation.kind != "not_due" or transfer.rows.intake.rows is not receipt.statuses
                    or state.retry_active or state.idle_authoritative or owner.placement_turn_due
                    or state.next_poll_at is None or state.next_poll_at > datetime.now() + _ACTIVE_POLL_INTERVAL
                    or controller._Controller__lftp.last_status_poll_healthy is not True):
                return None
        if source != "cached_inflight":
            if (owner.status.latest is not receipt or owner.status.next_poll_at is None
                    or owner.status_future is not None or owner.status.queue_refresh is not None):
                return None
        elif owner.pending_read(epoch) is None:
            return None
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
                return None
            seen.add(key)
            if prior.state is TransferStatus.State.QUEUED and prior.type is TransferKind.SEGMENTED:
                queued.add(key)
                continue
            if positive_running_mirror_identity(prior) is not None:
                continue
            if (prior.state is not TransferStatus.State.RUNNING or prior.type is not TransferKind.SEGMENTED
                    or builder.get_lftp_status(key) is not prior):
                return None
            active = prior
            shown = controller._Controller__model.published_file(key)
            if (shown is None or not shown.is_stoppable or shown.is_dir
                    or shown.state != ModelFile.State.DOWNLOADING or not continues(prior, False)):
                continue
            # A prior preview can be ahead of its structural receipt. In
            # that case prove continuity against the actual committed base.
            raw = prior.total_transfer_state
            if type(raw.size_local) is not int or type(shown.transferred_size) is not int:
                continue
            if raw.size_local < shown.transferred_size:
                # Another full may start before the next native read
                # returns. Never interpret that old cached row as a reset.
                base, overlay = model.get_file(key), model.active_progress_overlay(key)
                if (fresh or jobs.get(key) != (prior.id, prior.type.value) or overlay is None
                        or overlay.transferred_size != shown.transferred_size
                        or not builder.preview_regular(prior, prior, base)):
                    continue
                retain[key] = overlay, jobs[key]
                shown = base
            elif raw.size_local > shown.transferred_size:
                if (jobs.get(key) != (prior.id, prior.type.value) or len(previous.get(key, ())) != 1
                        or not builder.preview_regular(prior, previous[key][0], model.get_file(key))):
                    continue
                prior, shown = previous[key][0], model.get_file(key)
            roots[key] = _Root(prior, shown, controller.transfer_lifecycle.epoch(key), active)
        consumed = {row.file_id for row in transfer.rows.consumed}
        if not roots or not (seen - queued <= consumed <= seen) or len(consumed) != len(transfer.rows.consumed):
            return None
        lane = cls(controller, builder, transfer, owner, receipt, roots, queued, continues)
        if not lane.owner_current():
            return None
        # A queued command can block *new* observations, but cannot turn
        # the previous measured projection into an older cached base.
        transfer.progress.render_peers.update(retain)
        return lane if lane.current() else None

    def __init__(self, controller, builder, transfer, owner, receipt, roots, queued, continues):
        self.controller = controller
        self.model = controller._Controller__model
        self.builder = builder
        self.transfer = transfer
        self.owner = owner
        self.receipt = receipt
        self.roots = roots
        self.continues = continues
        self.refresh = controller._path_pair_refresh.generation
        self.active_session = controller._Controller__active_scan_process.session_token
        self.expiry = owner.status.expires_at
        # Starting a read clears latest. Give a newly closed writer its
        # verified handoff before a peer preview can invalidate that receipt.
        # The controller still owns the original deadline after publication.
        source = transfer.rows.intake.source
        handing_off = source == "fresh_healthy" and has_unpublished_stage(receipt, self.model)
        self.deadline = None if source == "cached_inflight" or handing_off else owner.status.next_poll_at
        self.tokens = builder.pending_invalidation_token_ids()
        self.queued = queued
        self.dispatches = dict(controller._Controller__pending_queues)

    def current(self):
        return self.owner_current() and not queue_busy(self.controller._Controller__command_queue)

    def owner_current(self):
        controller, state = self.controller, self.owner.status
        epoch = self.receipt.epoch
        return (not self.owner.closing and not self.owner.operation_count()
                and controller._Controller__lftp_owner is self.owner
                and controller._Controller__active_scan_process.session_token == self.active_session
                and controller._Controller__model is self.model
                and controller._Controller__model_builder is self.builder
                and controller._Controller__progress_publication_epoch == epoch
                and not controller._path_pair_refresh.requested
                and controller._path_pair_refresh.generation == self.refresh
                and not controller._transfer_settings.pending()
                and self.queues_current()
                and not controller._Controller__malformed_status_only_file_ids
                and state.origin(epoch) is self.receipt and not state.retry_active
                and state.expires_at is not None and datetime.now() < state.expires_at
                and state.healthy_lease == (state.expires_at, epoch))

    def queues_current(self):
        queued = self.controller._Controller__pending_queues
        return (len(queued) == len(self.dispatches)
                and all(key in self.queued and self.dispatches.get(key) is item
                        and queued.owns_file_check(key, item.operation_sequence) for key, item in queued.items()))

    def observe(self, poll):
        if not self.current() or self.owner.pending_read(self.receipt.epoch) is not poll:
            return False
        result = poll.read()
        if (isinstance(result, Exception) or not result.complete or not result.healthy or result.exits
                or not result.positive or result.staged_display or result.rows != self.receipt.census[0]
                or len(result.statuses) != len(result.rows)):
            return False
        timing = self.owner.status.native_observation
        native_poll.stamp(timing, "preview_started_ns")
        accepted, eligible = {}, []
        for row, identity in zip(result.statuses, result.rows, strict=True):
            key = row.file_id
            if (key in accepted or key in self.controller._pending_completions
                    or identity != (key, row.path_pair_id, row.remote_path, row.local_path,
                                   row.type, row.state, row.job_correlation)):
                return False
            root = self.roots.get(key)
            if root is None:
                continue
            if (not self.continues(row, False) or self.builder.get_lftp_status(key) is not root.active
                    or self.controller.transfer_lifecycle.epoch(key) != root.epoch
                    or not self.builder.preview_regular(row, root.row, root.shown)):
                return False
            raw = row.total_transfer_state
            shown, job = self.model.published_file_with_job_identity(key)
            if (shown is None or not shown.is_stoppable or shown.explicitly_stopped
                    or shown.state != ModelFile.State.DOWNLOADING or shown.remote_size != raw.size_remote
                    or type(shown.transferred_size) is not int
                    or type(shown.download_progress) is not int or raw.percent_local < shown.download_progress
                    or job not in (None, (row.id, row.type.value)) or raw.size_local < shown.transferred_size
                    or raw.size_local < root.active.total_transfer_state.size_local):
                return False
            eligible.append(row)
            accepted[key] = ActiveProgressOverlay(raw.percent_local, raw.size_local, raw.speed, raw.eta)
        admission = admit_direct_root_counters(eligible, accepted,
                                                self.model.active_progress_overlay_job_identities_snapshot())
        if admission.outcome != "accepted" or not self.current():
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
                accepted, jobs, lambda key: self.current() and self.continues(self.roots[key].active, False),
                self.controller.transfer_lifecycle.epoch, retire_omitted=False, isolate_listeners=True, require_all=True,
            )
        if outcome != "accepted":
            return False
        for key in accepted:
            overlay = self.model.active_progress_overlay(key)
            if overlay is not None:
                progress.render_peers[key] = overlay, jobs[key]
        if changed:
            native_poll.stamp(timing, "preview_published_ns")
        # A mirror carries child observations, and an unreadable regular
        # row may carry a reset. Leave that whole result for normal intake.
        intact = len(accepted) + len(self.queued) == len(result.statuses)
        observe_render_preview(self.controller, timing, self.receipt, poll.correlation,
                               self.transfer.rows.intake.source, len(changed), intact)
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
            if (key in matches and row is self.roots[key].active and transfer.rows.counts.get(key) == 1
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
        if (not self.current() or owner.pending_read(self.receipt.epoch) is not poll
                or state.latest is not None or state.origin(self.receipt.epoch) is not self.receipt
                or owner.take_status(poll, self.receipt.epoch) != "accepted"):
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

    def serve(self, future):
        controller, owner = self.controller, self.owner
        poll = owner.pending_read(self.receipt.epoch)
        deadline = None
        if self.deadline is not None:
            deadline = monotonic() + max(0., (self.deadline - datetime.now()).total_seconds())
        superseded = False
        while not future.done():
            observed = controller.process_wake_generation()
            controller.decisions.serve_pre_send()
            if not superseded and self.commands_waiting(controller._Controller__command_queue):
                superseded = True
                poll = None
                deadline = None
                controller._Controller__process_commands()
            if deadline is not None and poll is None and monotonic() >= deadline:
                deadline = None
                if (self.current() and owner.status.latest is self.receipt and owner.status_future is None
                        and owner.status.next_poll_at == self.deadline):
                    controller._get_lftp_status_snapshot()
                    poll = owner.pending_read(self.receipt.epoch)
            if poll is not None and poll.future.done():
                if deadline is None:
                    if self.observe(poll):
                        deadline = monotonic() + _ACTIVE_POLL_INTERVAL.total_seconds()
                        if self.deadline is not None:
                            if not self.finish_measurement(poll):
                                deadline = None
                            poll = None
                    else:
                        poll = None
                elif monotonic() >= deadline:
                    if (not self.current() or owner.pending_read(self.receipt.epoch) is not poll
                            or future.done()):
                        poll = None
                        deadline = None
                    else:
                        # Only an intact, strictly continuing sample can be
                        # followed by another read. Leave all other outcomes
                        # for normal intake and never borrow absence authority.
                        controller._get_lftp_status_snapshot()
                        if self.current() and owner.status.latest is not None:
                            controller._get_lftp_status_snapshot()
                        poll = owner.pending_read(self.receipt.epoch)
                        deadline = None
            if future.done():
                break
            timeout = max(0., deadline - monotonic()) if deadline is not None else 1.
            controller.wait_for_process_wake(observed, timeout)
        if self.deadline is not None and owner.pending_read(self.receipt.epoch) is not None:
            # The next fresh full must get its entire placement opportunity.
            owner.placement_turn_due = True
        return superseded

    def build(self, timing, kwargs):
        controller = self.controller
        private = self.builder.fork_render()

        def run():
            with render_observations(delivery=controller.runtime_turn.render_delivery,
                                     diagnostics=controller._Controller__context.performance_diagnostics), \
                    render_costs.measure(timing):
                return private.build_model(**kwargs)

        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="SeedSyncRender") as pool:
            future = pool.submit(run)
            future.add_done_callback(lambda _: controller.wake_process())
            superseded = self.serve(future)
            model = future.result()
        if (superseded or controller._Controller__lftp_owner is not self.owner
                or controller._Controller__model_builder is not self.builder
                or controller._Controller__model is not self.model
                or controller._Controller__progress_publication_epoch != self.receipt.epoch
                or self.builder.pending_invalidation_token_ids() != self.tokens):
            raise RenderSuperseded()
        self.builder.adopt_render(private)
        return model
