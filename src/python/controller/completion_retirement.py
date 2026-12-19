"""Classify observed transfer retirements before registering pending completion."""

from collections.abc import Callable, Iterable, Mapping
from typing import NamedTuple

from model.transfer import TransferExit, TransferStatus
from model import ModelFile


CompletionEntry = tuple[str, str | None, str | None]
JobIdentity = tuple[int, str]


class CompletionSelection(NamedTuple):
    stopped: set[CompletionEntry]
    pending: dict[CompletionEntry, str]


class CompletionRetirement:
    """Compare transfer scopes across two polls, keeping display labels as metadata."""

    def __init__(
            self, previous: set[CompletionEntry], current: Iterable[CompletionEntry],
            queue_handoffs: Iterable[CompletionEntry] = (), *,
            exits: Iterable[TransferExit] = (), owners: Mapping[str, JobIdentity] | None = None,
    ) -> None:
        self.previous = previous
        self.current = set(current)
        active = {entry[:2] for entry in self.current}
        self.continuing = {entry for entry in previous if entry[:2] in active}
        self.missing = previous - self.continuing
        # A fast Queue with proven Stage custody may retire before RUNNING.
        # A running row in this same scope still owns the transfer.
        self.missing.update(entry for entry in queue_handoffs if entry[:2] not in active)
        outcomes: dict[tuple[str, str | None], TransferExit | None] = {}
        for result in exits:
            key = result.name, result.pair
            # Conflicting outcomes or multiple attempts cannot be attributed
            # by iteration order. A still-active scope owns its own fate.
            if key not in active:
                outcomes[key] = result if outcomes.get(key, result) == result else None
        if outcomes:
            missing = {entry[:2]: entry for entry in self.missing}
            for key, result in outcomes.items():
                prior = owners.get(ModelFile.build_file_id(*key)) if owners else None
                if (result is None or result.outcome != "succeeded"
                        or (prior is not None and prior != result.identity)):
                    missing.pop(key, None)
                else:
                    # A short job can finish before the first active poll.
                    missing.setdefault(key, (*key, result.pair_name))
            self.missing = set(missing.values())

    def retain_unobserved(self) -> None:
        """A partial listing can add owners but cannot retire an omitted owner."""
        self.current.update(self.missing)
        self.missing.clear()

    def select(self, is_stopped: Callable[[str, str | None], bool]) -> CompletionSelection:
        stopped = {entry for entry in self.missing if is_stopped(*entry[:2])}
        pending = {entry: ModelFile.build_file_id(*entry[:2]) for entry in self.missing - stopped}
        return CompletionSelection(stopped, pending)


class RetiredJobs(NamedTuple):
    identities: dict[str, JobIdentity]
    resolution: str
    sources: dict[str, str] | None


class CompletionSnapshotEviction(NamedTuple):
    file_ids: set[str]
    preserved_overlay_ids: set[str]
    retired_identities: dict[str, JobIdentity]


def resolve_retired_jobs(
        entries: Iterable[CompletionEntry], prior_statuses: Iterable[TransferStatus],
        read_snapshots: Callable[[set[str]], Mapping[str, JobIdentity]] | None,
        *, trace_sources: bool,
) -> RetiredJobs:
    file_ids = {ModelFile.build_file_id(name, pair) for name, pair, _ in entries}
    identities: dict[str, JobIdentity] = {}
    sources: dict[str, str] | None = {} if trace_sources else None
    for status in prior_statuses:
        if status.state != TransferStatus.State.RUNNING or type(status.id) is not int or status.id < 0:
            continue
        job_type = status.type.value
        if type(job_type) is not str:
            continue
        file_id = status.file_id
        if file_id not in file_ids:
            continue
        identities[file_id] = (status.id, job_type)
        if sources is not None:
            if job_type:
                sources[file_id] = "pre_poll_status"
            else:
                sources.pop(file_id, None)
    if read_snapshots is None:
        return RetiredJobs(identities, "snapshot_reader_unavailable", sources)
    try:
        for file_id, identity in read_snapshots(file_ids).items():
            identities.setdefault(file_id, identity)
    except Exception:
        # Failed lookup cannot authorize identity-aware snapshot eviction.
        return RetiredJobs({}, "snapshot_lookup_failed", {} if trace_sources else None)
    if sources is not None:
        for file_id in identities:
            sources.setdefault(file_id, "builder_snapshot")
    return RetiredJobs(identities, "snapshot_lookup_succeeded", sources)
