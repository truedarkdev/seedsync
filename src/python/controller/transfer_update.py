# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Keep the poll, its accepted rows and deferred completion evidence together."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping, Sequence

from model.transfer import TransferStatus

from .completion_retirement import CompletionSnapshotEviction, RetiredJobs
from .extract.observations import ExtractionBatch
from .lftp_status_intake import LftpStatusIntake
from .scan.status_publication_trace import StatusPublication
from .transfer_progress_publication import ProgressPublication
from .validate.validate_process import ValidateStatusResult


@dataclass(frozen=True, slots=True)
class PollTraceInputs:
    active: bool
    targets: list[tuple[str, str, str | None]]
    incomplete: bool
    decision: dict[str, object]


@dataclass(frozen=True, slots=True)
class PollObservations:
    active_scan: bool
    targets: list[tuple[str, str, str | None]]
    incomplete: bool
    selected: str | None
    correlation: str | None
    decision: dict[str, object]
    roots: Callable[..., tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class TransferRows:
    """Preserve raw status ownership separately from the rows the builder may show."""

    intake: LftpStatusIntake
    epoch: int
    prior_active: set[str]
    raw_index: Mapping[str, Sequence[TransferStatus]]
    counts: Mapping[str, int]
    active_ids: set[str]
    filtered: Sequence[TransferStatus]
    displayed: Sequence[TransferStatus]
    consumed: Sequence[TransferStatus]

    def publication(self, malformed: set[str], correlation: str | None) -> StatusPublication:
        return StatusPublication(
            raw_statuses=self.intake.rows, filtered_statuses=self.filtered, consumed_statuses=self.consumed,
            raw_status_id_counts=self.counts, active_status_file_ids=self.active_ids, malformed_status_file_ids=malformed,
            status_source=self.intake.source, status_fresh=self.intake.fresh, status_healthy=self.intake.healthy,
            poll_correlation=correlation,
        )


@dataclass(frozen=True, slots=True)
class TransferUpdate:
    rows: TransferRows
    progress: ProgressPublication
    retired: RetiredJobs
    retired_folders: set[str]
    evictions: CompletionSnapshotEviction | None
    recovered: bool
    observations: PollObservations


@dataclass(frozen=True, slots=True)
class AuxiliaryResults:
    extraction: ExtractionBatch
    validation: ValidateStatusResult | None
