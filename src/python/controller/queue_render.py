"""Yield an unpublished Queue render to the same owner's completed native poll."""

from concurrent.futures import Future, ThreadPoolExecutor
from typing import NamedTuple, TYPE_CHECKING
import posixpath

from model.transfer import TransferKind, TransferStatus

from . import render_costs
from .process_wake import queue_busy

if TYPE_CHECKING:
    from .render_progress import FolderRead


def active_generation_snapshot(controller):
    scanner = controller._Controller__active_scan_process
    lock = scanner.root_scan_admission_lock
    if not lock.acquire(blocking=False):
        return None
    try:
        return scanner.root_scan_authority_snapshot(None)
    finally:
        lock.release()


class QueueContinuation(NamedTuple):
    """Keep the replacement behind the abandoned fork on one turn-owned worker."""

    pool: ThreadPoolExecutor
    abandoned: Future
    reset: tuple | None
    folder_read: "FolderRead | None" = None


class QueuePollReady(Exception):
    """The controller must take the pending poll through ordinary intake once."""

    def __init__(self, discarded: QueueContinuation | None = None):
        super().__init__()
        self.discarded = discarded


class QueueRender:
    """A provisional render has no authority to adopt a post-Queue census."""

    def __init__(self, controller, builder, owner, epoch, poll, rows, dispatches, trace):
        self.controller = controller
        self.builder = builder
        self.owner = owner
        self.epoch = epoch
        self.poll = poll
        self.rows = rows
        self.dispatches = {key: (item, item.operation_sequence) for key, item in dispatches.items()}
        self.trace = trace
        self.model = controller._Controller__model
        self.tokens = builder.pending_invalidation_token_ids()
        self.refresh = controller._path_pair_refresh.generation
        self.session = controller._Controller__active_scan_process.session_token
        self.markers = frozenset(controller._Controller__malformed_status_only_file_ids)
        self.lifecycles = {key: controller.transfer_lifecycle.epoch(key) for key in rows.keys() | dispatches.keys()}

    @classmethod
    def capture(cls, controller, builder, owner, epoch, trace):
        state = owner.status
        poll = owner.pending_read(epoch)
        pending = controller._Controller__pending_queues
        if (poll is None or not pending or not state.rows or state.adopted is not None
                or state.latest is not None or owner.placement_turn_due or state.retry_active):
            return None
        rows = {r.file_id: r for r in state.rows}
        if (len(rows) != len(state.rows) or not pending.keys() - rows.keys()
                or any(r.type is not TransferKind.SEGMENTED for r in rows.values())):
            return None
        lane = cls(controller, builder, owner, epoch, poll, rows, dict(pending), trace)
        if not lane.current():
            return None
        trace.record("capture", "queue_render")
        return lane

    def _markers_current(self):
        # A repaired checkpoint needs this poll to finish reconciliation.
        # Yield the private render only. Never use a marker as preview evidence.
        if self.markers != self.controller._Controller__malformed_status_only_file_ids:
            return False
        if not self.markers:
            return True
        scan = active_generation_snapshot(self.controller)
        if scan is None or scan[0] != self.session or not self.markers <= self.rows.keys():
            return False
        checks = self.controller._Controller__updater._checkpoint_ownership
        return all(checks.recovered_for_intake(
            self.rows[key], self.session, scan[1], self.epoch, self.lifecycles[key], self.owner.status.expires_at,
        ) for key in self.markers)

    def current(self):
        controller, owner = self.controller, self.owner
        pending = controller._Controller__pending_queues
        return (owner.pending_read(self.epoch) is self.poll and not owner.operation_count()
                and controller._Controller__lftp_owner is owner and not owner.closing
                and controller._Controller__progress_publication_epoch == self.epoch
                and controller._Controller__active_scan_process.session_token == self.session
                and all(controller.transfer_lifecycle.epoch(key) == value for key, value in self.lifecycles.items())
                and controller._Controller__model is self.model and controller._Controller__model_builder is self.builder
                and self.builder.pending_invalidation_token_ids() == self.tokens
                and self._markers_current() and not controller._pending_completions
                and not controller._path_pair_refresh.requested and controller._path_pair_refresh.generation == self.refresh
                and not controller._transfer_settings.pending() and not queue_busy(controller._Controller__command_queue)
                and len(self.dispatches) == len(pending)
                and all(pending.get(key) is item and pending.owns_file_check(key, sequence)
                        for key, (item, sequence) in self.dispatches.items()))

    def ready(self):
        if not self.current():
            return False
        result = self.poll.read()
        if (isinstance(result, Exception) or not result.complete or not result.healthy or not result.positive
                or result.staged_display or result.exits or len(result.rows) != len(result.statuses)):
            return False
        paths = self.controller._placement_paths
        seen = set()
        for row, identity in zip(result.statuses, result.rows):
            key = row.file_id
            remote, stage = paths.remote(row.path_pair_id), paths.stage(row.path_pair_id)
            if (key in seen or row.type is not TransferKind.SEGMENTED or not row.path_pair_id
                    or not row.name or "/" in row.name or not remote or not stage
                    or row.remote_path != posixpath.join(remote, row.name)
                    or row.local_path != stage.rstrip("/") + "/"
                    or identity != (key, row.path_pair_id, row.remote_path, row.local_path,
                                    row.type, row.state, row.job_correlation)
                    or self.controller._Controller__is_explicitly_stopped(row.name, row.path_pair_id)):
                return False
            prior = self.rows.get(key)
            if prior is not None and prior.state is TransferStatus.State.RUNNING and (
                    prior.id != row.id or prior.state != row.state or prior.local_path != row.local_path
                    or prior.remote_path != row.remote_path):
                return False
            seen.add(key)
        return seen == self.rows.keys() | self.dispatches.keys() and self.current()

    def build(self, timing, kwargs):
        # A cancelled render must not leak its cache, counter floors or
        # scan invalidations. Keep the existing writer and root checkpoints.
        private = self.builder.fork_render()
        between = self.builder.between_roots

        def checkpoint():
            if between is not None:
                between()
            if self.poll.future.done():
                private.between_roots = between
                if self.ready():
                    self.trace.record("release", "queue_poll_ready")
                    raise QueuePollReady()

        private.between_roots = checkpoint
        with render_costs.measure(timing):
            model = private.build_model(**kwargs)
        self.builder.adopt_render(private)
        self.trace.record("release", "render_finished")
        return model
