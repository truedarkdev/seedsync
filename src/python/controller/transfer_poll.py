"""Interpret one transfer poll without consulting the controller or doing I/O."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import NamedTuple

from model import ModelFile
from model.transfer import TransferExit, TransferStatus

from .active_progress_publication import status_rows_by_file_id
from .completion_retirement import CompletionEntry
from .lftp_status_intake import LftpStatusIntake, StatusReceipt
from .queue_dispatch_registry import PendingQueueDispatch
from .queue_status_reconciliation import idle_named_pairs


@dataclass(frozen=True, slots=True)
class PollScope:
    epoch: int
    prior: list[TransferStatus]
    active: set[str]
    previous: set[CompletionEntry]

    @classmethod
    def capture(cls, epoch: int, prior: list[TransferStatus],
                active: Iterable[CompletionEntry], previous: Iterable[CompletionEntry]) -> PollScope:
        previous = set(previous)
        ids = {ModelFile.build_file_id(name, pair) for name, pair, _ in (*active, *previous)}
        ids.update(row.file_id for row in prior
                   if row.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING))
        return cls(epoch, prior, ids, previous)


@dataclass(frozen=True, slots=True)
class PollMembership:
    """Raw membership can veto retirement even if a row cannot be rendered."""

    intake: LftpStatusIntake
    complete: bool
    index: dict[str, list[TransferStatus]]
    counts: dict[str, int]
    duplicates: set[str]

    @classmethod
    def capture(cls, intake: LftpStatusIntake, complete: bool) -> PollMembership:
        index = status_rows_by_file_id(intake.rows)
        counts = {key: len(rows) for key, rows in index.items()}
        return cls(intake, complete, index, counts, {key for key, count in counts.items() if count > 1})

    def filter(self, malformed: set[str], owners: Mapping[str, TransferStatus]) -> list[TransferStatus]:
        return [owners.get(row.file_id, row) for row in self.intake.rows
                if row.file_id not in malformed or row.file_id in owners]

    def idle_peers(self, shown: list[TransferStatus], configured: Mapping[str, object]) -> frozenset[str]:
        """Scope absence only to other named pairs in an intact, complete poll."""
        if not self.complete or not self.intake.fresh_healthy or self.duplicates:
            return frozenset()
        return idle_named_pairs(self.intake.rows, shown, configured)

    def exits(self, receipt: StatusReceipt | None) -> tuple[TransferExit, ...]:
        if (not self.intake.accepted_snapshot or not self.complete or receipt is None
                or receipt.statuses is not self.intake.rows or not receipt.exits):
            return ()
        active = {(row.name, row.path_pair_id) for row in self.intake.rows}
        return tuple(exit for exit in receipt.exits if (exit.name, exit.pair) not in active)


class RunningOwners(NamedTuple):
    visible: list[CompletionEntry]
    continuing: list[CompletionEntry]

    @classmethod
    def compare(cls, raw: Iterable[TransferStatus], shown: Iterable[TransferStatus],
                previous: Iterable[CompletionEntry]) -> RunningOwners:
        visible = [(row.name, row.path_pair_id, row.path_pair_name) for row in shown
                   if row.state == TransferStatus.State.RUNNING]
        hidden = {(row.name, row.path_pair_id) for row in raw if row.state == TransferStatus.State.RUNNING}
        hidden.difference_update(entry[:2] for entry in visible)
        # A filtered row can keep the prior owner alive but cannot start a job.
        continuing = visible + [entry for entry in previous if entry[:2] in hidden]
        return cls(visible, continuing)


class QueueProjection(NamedTuple):
    displayed: list[TransferStatus]
    consumed: list[TransferStatus]
    handoffs: set[CompletionEntry]
    folders: set[str]
    exits: tuple[TransferExit, ...]

    @classmethod
    def select(cls, filtered: list[TransferStatus], augmented: list[TransferStatus],
               handoffs: set[CompletionEntry], folders: set[str], exits: tuple[TransferExit, ...],
               *, final_scan: bool) -> QueueProjection:
        shown = [row for row in augmented if row.file_id not in folders] if folders else augmented
        # A fast completion retires only its own synthetic Queue. Keep the
        # engine rows and other accepted attempts in the same publication.
        consumed = shown
        if handoffs and final_scan:
            finished = {ModelFile.build_file_id(name, pair) for name, pair, _ in handoffs}
            finished.difference_update(row.file_id for row in filtered)
            consumed = [row for row in shown if row.file_id not in finished]
        return cls(shown, consumed, handoffs, folders, exits)


def idle_completions(
        poll: PollMembership, pending: Mapping[str, PendingQueueDispatch],
        reconciled: Callable[[str | None], bool] | None, covered: Callable[[str], bool] | None,
        verified: Callable[[str], bool] | None, *, idle_pairs: frozenset[str] = frozenset(),
        path_ready: Callable[[str | None, str], bool] | None = None,
        check_file: Callable[[str, PendingQueueDispatch], bool] | None = None,
) -> set[str]:
    """Hand off an unseen job only on proved absence and verified staged content."""
    proven: set[str] = set()
    if (not poll.complete or not poll.intake.fresh_healthy
            or not callable(reconciled) or not callable(covered) or not callable(verified)):
        return proven
    for key, dispatch in pending.items():
        if poll.intake.rows and (dispatch.path_pair_id not in idle_pairs or not dispatch.submission_started):
            continue
        try:
            pair_ready = reconciled(dispatch.path_pair_id)
            if (not pair_ready and check_file is not None and dispatch.awaiting_file
                    and ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == key):
                # The attempt was never seen running. A refreshed or partial
                # pair cannot substitute its old file for this fresh probe.
                if check_file(key, dispatch) is True:
                    proven.add(key)
                continue
            ready = pair_ready or (path_ready is not None
                     and ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) == key
                     and path_ready(dispatch.path_pair_id, dispatch.name))
            if ready and covered(key) is True and verified(key) is True:
                proven.add(key)
        except Exception:
            continue
    return proven
