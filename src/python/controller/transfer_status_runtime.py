"""Observe and publish one backend status poll within its publication generation."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING

from common import native_poll
from common.status import TransferIssue
from model.transfer import TransferKind, TransferStatus
from transfer.observation import only_reserved_launches

from .lftp_operation_owner import LftpOperationOwner, poll_lftp_status
from .lftp_status_intake import LftpStatusState, StatusReceipt, positive_running_mirror_identity
from .poll_trace import PollTrace

if TYPE_CHECKING:
    from .pending_completion import PendingCompletions, PendingCompletionSnapshot
    from .queue_dispatch_registry import QueueDispatchRegistry
    from common import Context
    from lftp import Lftp
    from logging import Logger
    from transfer import RcloneTransferBackend


@dataclass(frozen=True)
class StatusPollTransport:
    owner: Callable[[], LftpOperationOwner]
    backend: Callable[[], Lftp | RcloneTransferBackend]
    uses_executor: Callable[[], bool]
    submit: Callable[[Callable, tuple[int, str | None]], bool]


@dataclass(frozen=True)
class StatusPollDiagnostics:
    trace: Callable[[], PollTrace]
    context: Callable[[], Context]
    logger: Callable[[], Logger]


@dataclass(frozen=True)
class StatusPublicationFence:
    consume_change: Callable[[], bool]
    epoch: Callable[[], int]


@dataclass(frozen=True)
class CensusListeners:
    discard_child_receipts: Callable[[], None]
    observe_children: Callable[[list[TransferStatus], tuple], None]
    resolve_stops: Callable[[tuple, bool, int, bool], None]


def _active_peers(
        receipt: StatusReceipt, waiting: PendingCompletionSnapshot,
        visible: Sequence[tuple[str, str | None, str | None]], stopped: Callable[[str, str | None], bool],
        current_row: Callable[[str], TransferStatus | None],
) -> bool:
    """Recognize already consumed native jobs, never pending dispatches or new owners."""
    if (len(visible) < 2 or not waiting.file_ids or receipt.exits or receipt.census is None
            or any(not name or "/" in name for name, _, _ in waiting.entries)):
        return False
    membership = receipt.membership_states(receipt.statuses, receipt.epoch)
    if membership is None or any(state is None for state in membership):
        return False
    running = set()
    seen = set()
    regular = False
    for row, identity in zip(receipt.statuses, receipt.census[0], strict=True):
        key = row.file_id
        if (not row.path_pair_id or not row.name or "/" in row.name or key in waiting.file_ids
                or key in seen or stopped(row.name, row.path_pair_id) or current_row(key) is not row
                or identity != (key, row.path_pair_id, row.remote_path, row.local_path,
                                row.type, row.state, row.job_correlation)):
            return False
        seen.add(key)
        if row.type is TransferKind.SEGMENTED:
            if row.state is TransferStatus.State.QUEUED:
                continue
            regular = True
        elif positive_running_mirror_identity(row) is None:
            return False
        if row.state is not TransferStatus.State.RUNNING:
            return False
        running.add((row.name, row.path_pair_id, row.path_pair_name))
    return regular and len(running) == len(visible) and running == set(visible)


class TransferStatusRuntime:
    """Own in-flight poll admission, acceptance, and census delivery order."""

    def __init__(
            self, transport: StatusPollTransport, status: Callable[[], LftpStatusState],
            publication: StatusPublicationFence, listeners: CensusListeners, diagnostics: StatusPollDiagnostics,
    ) -> None:
        self._transport, self._state, self._diagnostics = transport, status, diagnostics
        self._publication, self._listeners = publication, listeners
        self._direct_receipt: StatusReceipt | None = None

    def current_launches(self, rows: list[TransferStatus]) -> bool:
        backend, state = self._transport.backend(), self._state()
        receipt = self._direct_receipt
        return (receipt is not None
                and receipt is state.latest and receipt is state.origin(self._publication.epoch())
                and receipt.statuses is rows and receipt.complete and not receipt.unobserved
                and state.healthy_lease == (state.expires_at, receipt.epoch)
                and only_reserved_launches(backend, rows))

    def take_lftp_status_poll_correlation(self) -> str | None:
        return self._diagnostics.trace().take()

    def status_authority_context(self, poll_due: bool, *, dispatch_count: Callable[[], int]) -> dict[str, object]:
        return self._transport.owner().status_observation(poll_due, dispatch_count())

    def has_current_complete_membership(self, statuses: list[TransferStatus] | None) -> bool:
        states = self._state().membership_states(statuses, self._publication.epoch())
        return states is not None and all(state is not None for state in states)

    def _publish(
            self, statuses: list[TransferStatus], healthy: bool, correlation: str | None,
            disposition: str = "accepted",
    ) -> tuple[list[TransferStatus], bool]:
        backend, context = self._transport.backend(), self._diagnostics.context()
        if disposition == "accepted":
            issue = getattr(backend, "last_transfer_issue", None)
            if isinstance(issue, TransferIssue):
                status = context.status.controller
                if status.latest_transfer_issue != issue:
                    status.latest_transfer_issue = issue
        with suppress(Exception):
            self._diagnostics.trace().snapshot(context, backend, correlation, statuses, healthy, disposition)
        return statuses, healthy

    def start_peer_poll(
            self, pending: PendingCompletions, stopped: Callable[[str, str | None], bool],
            queued: QueueDispatchRegistry, visible: Sequence[tuple[str, str | None, str | None]],
            recovered: bool, *, current_row: Callable[[str], TransferStatus | None] | None = None,
    ) -> bool:
        """Start a due read before scan intake after a slow render or during regular retirement.

        A submission cannot certify a move. Leave the scan wave intact for the
        next turn, which always runs even if the worker has not finished.
        """
        owner, state = self._transport.owner(), self._state()
        if (not self._transport.uses_executor() or owner.closing or owner.operation_count()
                or getattr(self._transport.backend(), "last_status_poll_healthy", True) is not True
                or owner.status_future is not None or state.retry_active or not state.rows):
            return False
        now, epoch = datetime.now(), self._publication.epoch()
        if state.queue_refresh is not None:
            # Confirmation fenced the pre-Queue read. Give its replacement
            # the existing single handoff before rebuilding cached peers.
            # Only normal intake can harvest it or establish membership.
            key, sequence, generation = state.queue_refresh
            dispatch = queued.get(key)
            if (generation != epoch or pending or not recovered or not visible
                    or state.next_poll_at is not None or state.expires_at is None or now >= state.expires_at
                    or dispatch is None or not dispatch.acknowledged or not dispatch.submission_started
                    or dispatch.operation_sequence != sequence or not queued.owns(key, dispatch)
                    or dispatch.job is not None or dispatch.queue_guard is not None
                    or dispatch.child_source is not None or dispatch.is_dir or not dispatch.path_pair_id
                    or stopped(dispatch.name, dispatch.path_pair_id)
                    or any(not pair or not name or "/" in name or stopped(name, pair)
                           or (name, pair) == (dispatch.name, dispatch.path_pair_id) for name, pair, _ in visible)):
                return False
            self.poll_snapshot()
            with suppress(Exception):
                native_poll.stamp(state.native_observation, "queue_refresh_ns")
            return owner.status_future is not None
        receipt = state.origin(epoch)
        if (receipt is None or receipt is not state.latest or not receipt.complete or receipt.unobserved
                or state.expires_at is None or now >= state.expires_at or state.healthy_lease != (state.expires_at, epoch)
                or state.next_poll_at is None or now < state.next_poll_at):
            return False
        waiting = pending.snapshot()
        if None in waiting.by_pair:
            return False
        # A scan can otherwise render these cached peers and immediately
        # repeat the whole build when the disjoint completion gate reopens.
        # The existing one-turn handoff always runs intake on the next turn.
        if (recovered and not queued and current_row is not None
                and _active_peers(receipt, waiting, visible, stopped, current_row)):
            self.poll_snapshot()
            return owner.status_future is not None
        if receipt is state.render_overrun:
            # A disjoint folder or an ordinary scan can also keep the
            # controller busy. Never infer ownership of nested paths here.
            if any(not name or "/" in name for name, _, _ in waiting.entries):
                return False
        elif not waiting.file_ids or any(pending.regular.record(key) is None for key in waiting.file_ids):
            return False
        # A Queue acknowledged by the backend can remain pending for an
        # entire transfer. Only overlap reads for already displayed peers
        # and a complete, unchanged census of those exact queued attempts.
        displayed = None
        if queued or not recovered:
            if (receipt is not state.render_overrun or not visible
                    or len(visible) + len(queued) != len(receipt.statuses)):
                return False
            displayed = {(name, pair) for name, pair, _ in visible}
            if queued:
                membership = receipt.membership_states(state.rows, epoch)
                if membership is None or any(value is None for value in membership):
                    return False
        seen = set()
        for row in receipt.statuses:
            if (not row.path_pair_id or row.type.is_folder
                    or not row.name or "/" in row.name or row.file_id in waiting.file_ids or row.file_id in seen
                    or stopped(row.name, row.path_pair_id)):
                return False
            if displayed is not None and row.type not in (TransferKind.SEGMENTED, TransferKind.STREAM):
                return False
            if row.state == TransferStatus.State.QUEUED:
                dispatch = queued.get(row.file_id)
                if dispatch is None or not queued.owns_file_check(row.file_id, dispatch.operation_sequence):
                    return False
            elif (row.state != TransferStatus.State.RUNNING
                  or displayed is not None and (row.name, row.path_pair_id) not in displayed):
                return False
            seen.add(row.file_id)
        self.poll_snapshot()
        return owner.status_future is not None

    def poll_snapshot(self) -> tuple[list[TransferStatus], bool] | None:
        self._publication.consume_change()
        state, trace = self._state(), self._diagnostics.trace()
        asynchronous = self._transport.uses_executor()
        if asynchronous:
            owner = self._transport.owner()
            if owner.status_future is not None:
                return self._harvest(owner, state, trace)

        state.begin_poll(asynchronous=asynchronous)
        self._direct_receipt = None
        backend = self._transport.backend()
        try:
            correlation, command_correlation, observe = trace.begin(self._diagnostics.context(), backend)
        except Exception:
            trace.correlation = correlation = command_correlation = observe = None
        poll = partial(poll_lftp_status, backend, private_census=asynchronous,
                       command_correlation=command_correlation, observe=observe)
        epoch = self._publication.epoch()
        if asynchronous:
            with suppress(Exception):
                generation = self._diagnostics.context().performance_diagnostics.observation_generation()
                if type(generation) is int:
                    state.native_observation = dict(generation=generation, submitted_ns=str(state._poll_started_ns))
                    poll = partial(native_poll.measure, poll, state.native_observation)
            if not self._transport.submit(poll, (epoch, correlation)):
                trace.correlation = None
            return None

        try:
            result = poll()
        except Exception:
            trace.correlation = None
            raise
        if self._publication.consume_change() or epoch != self._publication.epoch():
            return None
        state.latest = StatusReceipt(result.statuses, epoch, correlation,
                                     complete=result.complete, exits=result.exits if result.complete and result.healthy else ())
        if result.healthy and result.complete:
            self._direct_receipt = state.latest
        return self._publish(result.statuses, result.healthy, correlation)

    def _harvest(
            self, owner: LftpOperationOwner, state: LftpStatusState, trace: PollTrace,
    ) -> tuple[list[TransferStatus], bool] | None:
        completed = owner.completed_status()
        if self._publication.consume_change() or completed is None:
            return None
        result = completed.read()
        if self._publication.consume_change():
            return None
        correlation = completed.correlation
        epoch = self._publication.epoch()
        disposition = owner.take_status(completed, epoch)
        if disposition == "retired":
            return None
        if disposition == "accepted" and not isinstance(result, Exception):
            census = state.accept_native(result, epoch, correlation)
        else:
            state.retire()
            self._listeners.discard_child_receipts()
        if disposition == "epoch_rejected":
            self._publish([], False, correlation, disposition)
            trace.correlation = None
            return None
        if correlation != trace.correlation:
            trace.correlation = None
        if isinstance(result, Exception):
            self._diagnostics.logger().warning("Asynchronous lftp status poll failed: %s", result)
            return list(state.rows or []), False
        try:
            self._listeners.observe_children(result.statuses, census)
        except Exception:
            self._listeners.discard_child_receipts()
            self._diagnostics.logger().warning("Unable to update child receipt from status census", exc_info=True)
        try:
            self._listeners.resolve_stops(census[0], result.healthy, epoch, result.complete)
        except Exception:
            self._diagnostics.logger().warning("Unable to settle Stop from status census", exc_info=True)
        return self._publish(result.statuses, result.healthy, correlation)
