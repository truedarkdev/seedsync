"""Bind pending completion provenance and project its admitted progress floor."""

from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import AbstractSet, Literal, NamedTuple

from model import ActiveProgressOverlay, ModelFile
from model.transfer import TransferKind


_Counters = tuple[int | None, int | None]
_JobIdentity = tuple[int, str]
_Reason = Literal["pending", "not_pending", "missing_local", "explicit_stop", "zero_local"]
_MISSING = object()


def completion_job_identity(value: object) -> _JobIdentity | None:
    if isinstance(value, tuple) and len(value) == 2 and \
            type(value[0]) is int and value[0] >= 0 and isinstance(value[1], str) and value[1]:
        return value
    return None


def regular_job_identity(value: object) -> _JobIdentity | None:
    """Only native single-file jobs have a Stage leaf to verify after retirement."""
    job = completion_job_identity(value)
    return job if job is not None and job[1] in (TransferKind.STREAM.value, TransferKind.SEGMENTED.value) else None


def published_completion_floor_reason(file: ModelFile, file_id: str, job_type: str) -> str:
    """Classify the published row independently of the caller's job identity proof."""
    if file.explicitly_stopped:
        return "explicitly_stopped"
    if not file.local_present:
        return "not_local_present"
    if file.remote_has_transferable_content:
        # A running mirror can be terminal in the rounded presentation while
        # the raw count is still below the denominator. Preserve those bytes.
        if not (job_type == "mirror" and file.is_dir and file.full_path == file.name
                and ModelFile.build_file_id(file.name, file.path_pair_id) == file_id
                and file.state == ModelFile.State.DOWNLOADING and file.download_progress == 100
                and type(file.transferred_size) is int and type(file.remote_size) is int
                and file.remote_size > 0 and file.transferred_size * 200 >= file.remote_size * 199):
            return "transferable_remote_content"
    return "eligible" if file.download_progress == 100 else "nonterminal_progress"


class CapturedCompletionFloor(NamedTuple):
    counters: _Counters
    job_identity: _JobIdentity


@dataclass(frozen=True)
class PendingCompletionPublication:
    """One accepted presentation retained while physical completion is pending."""

    overlay: ActiveProgressOverlay
    job_identity: _JobIdentity | None
    retired_at: datetime | None = field(default=None, compare=False)


class PendingFloorProvenance(NamedTuple):
    identity: _JobIdentity | None
    floor_identity: _JobIdentity | None
    publication: PendingCompletionPublication | None
    invalidated: bool
    committed: bool


@dataclass(frozen=True)
class PendingCompletionRecord:
    counters: _Counters | None = None
    floor_identity: object = _MISSING
    overlay_sourced: bool = False
    publication: PendingCompletionPublication | None = None

    @property
    def has_floor_identity(self) -> bool:
        return self.floor_identity is not _MISSING

    @property
    def invalidated(self) -> bool:
        return self.floor_identity is None

    @property
    def has_ancestor_context(self) -> bool:
        return self.counters is not None or self.overlay_sourced or self.publication is not None or (
            self.has_floor_identity and not self.invalidated
        )

    def provenance(self) -> PendingFloorProvenance:
        receipt = self.publication if isinstance(self.publication, PendingCompletionPublication) else None
        publication_identity = completion_job_identity(receipt.job_identity) if receipt else None
        floor_identity = completion_job_identity(self.floor_identity)
        # A present identity field owns retirement provenance, even when it
        # is a tombstone or is invalid. Only absence can use the receipt.
        identity = floor_identity if self.has_floor_identity else publication_identity
        return PendingFloorProvenance(
            identity, floor_identity, receipt, self.invalidated,
            publication_identity is not None and not self.invalidated,
        )


_EMPTY_RECORD = PendingCompletionRecord()
_REPLACED_RECORD = PendingCompletionRecord(floor_identity=None)


class PendingCompletionProgress:
    """Own transient counters and provenance for each canonical pending file."""

    def __init__(self) -> None:
        self._records: dict[str, PendingCompletionRecord] = {}

    def record(self, file_id: str) -> PendingCompletionRecord:
        return self._records.get(file_id, _EMPTY_RECORD)

    def register(self, file_id: str, capture: CapturedCompletionFloor) -> None:
        counters = merge_pending_completion_counters(self.record(file_id).counters, capture.counters)
        publication = PendingCompletionPublication(
            ActiveProgressOverlay(*counters, None, None), capture.job_identity, datetime.now(),
        )
        self._records[file_id] = PendingCompletionRecord(counters, capture.job_identity, True, publication)

    def remember(self, file_id: str, counters: _Counters, *, overlay_sourced: bool) -> None:
        prior = self.record(file_id)
        if prior.invalidated:
            return
        merged = merge_pending_completion_counters(prior.counters, counters)
        publication = prior.publication
        if overlay_sourced and prior.has_floor_identity:
            retired_at = publication.retired_at if isinstance(publication, PendingCompletionPublication) else datetime.now()
            publication = PendingCompletionPublication(
                ActiveProgressOverlay(*merged, None, None), prior.floor_identity, retired_at,
            )
        self._records[file_id] = replace(
            prior, counters=merged, overlay_sourced=prior.overlay_sourced or overlay_sourced,
            publication=publication,
        )

    def clear(self, file_id: str, *, invalidate: bool = False) -> _JobIdentity | None:
        prior = self._records.pop(file_id, _EMPTY_RECORD)
        if invalidate:
            self._records[file_id] = _REPLACED_RECORD
        return prior.provenance().identity

    def clear_completed_presentation(self, file_id: str) -> None:
        """Consume the display after native placement. Prune residual fields on update."""
        if file_id in self._records:
            retained = replace(self._records[file_id], counters=None, publication=None)
            if retained == _EMPTY_RECORD:
                del self._records[file_id]
            else:
                self._records[file_id] = retained

    def prune(self, pending_file_ids: AbstractSet[str]) -> None:
        for file_id, record in tuple(self._records.items()):
            if file_id not in pending_file_ids:
                del self._records[file_id]
            elif record.publication is not None and not isinstance(record.publication, PendingCompletionPublication):
                self._records[file_id] = replace(record, publication=None)

class PendingFloorEvidence(NamedTuple):
    counters: _Counters
    pending: bool
    stored: bool = True
    presentation: bool = False
    committed: bool = False


class PendingFloorCandidate(NamedTuple):
    state: ModelFile.State
    counters: _Counters
    local_size: int | None
    remote_size: int | None
    display_size_total: int | None
    display_transferred_size: int | None
    explicitly_stopped: bool
    complete_local_coverage: bool


class PendingFloorProjection(NamedTuple):
    state: ModelFile.State
    counters: _Counters
    display_transferred_size: int | None


class PendingFloorDecision(NamedTuple):
    action: Literal["unchanged", "apply", "revoke"]
    reason: _Reason
    projection: PendingFloorProjection | None = None


def _greatest_known(previous: int | None, current: int | None) -> int | None:
    if previous is None:
        return current
    if current is None:
        return previous
    return max(previous, current)


def merge_pending_completion_counters(previous: _Counters | None, current: _Counters) -> _Counters:
    if previous is None:
        return current
    return (_greatest_known(previous[0], current[0]), _greatest_known(previous[1], current[1]))


def project_pending_completion_floor(
        candidate: PendingFloorCandidate, evidence: PendingFloorEvidence,
) -> PendingFloorDecision:
    remote_size = candidate.remote_size
    reset_reason: _Reason | None = None
    if candidate.explicitly_stopped:
        reset_reason = "explicit_stop"
    elif remote_size is not None and remote_size > 0 and candidate.local_size == 0:
        # A zero network counter is not evidence that the local file reset.
        reset_reason = "zero_local"
    if reset_reason is not None:
        return PendingFloorDecision("revoke" if evidence.stored else "unchanged", reset_reason)
    if candidate.state == ModelFile.State.DEFAULT and candidate.local_size is None:
        return PendingFloorDecision("unchanged", "missing_local")
    if not evidence.pending:
        return PendingFloorDecision("unchanged", "not_pending")

    progress, transferred = merge_pending_completion_counters(evidence.counters, candidate.counters)
    display_transferred = candidate.display_transferred_size
    if remote_size is not None:
        if transferred is not None:
            transferred = min(transferred, remote_size)
        if remote_size == 0:
            progress = None
        elif transferred is not None:
            progress = int(round(transferred * 100 / remote_size))
            # A committed publication may already have shown a coherent
            # percentage with the previous denominator. Compatibility
            # floors only carry the raw byte checkpoint across this change.
            if evidence.committed:
                progress = max(progress, evidence.counters[0] or 0)
        if candidate.display_size_total is not None:
            local_only = max(candidate.display_size_total - remote_size, 0)
            display_transferred = min((transferred or 0) + local_only, candidate.display_size_total)

    state = candidate.state
    if evidence.presentation and state == ModelFile.State.DEFAULT and (transferred or 0) > 0 and \
            not candidate.complete_local_coverage:
        state = ModelFile.State.DOWNLOADING
    return PendingFloorDecision("apply", "pending", PendingFloorProjection(
        state, (progress, transferred), display_transferred,
    ))
