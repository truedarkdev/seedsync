"""Classify observed transfer retirements before registering pending completion."""

from collections.abc import Callable, Iterable, Mapping
from typing import NamedTuple

from lftp import LftpJobStatus
from model import ModelFile


CompletionEntry = tuple[str, str | None, str | None]
JobIdentity = tuple[int, str]


class CompletionSelection(NamedTuple):
    stopped: set[CompletionEntry]
    pending: dict[CompletionEntry, str]


class CompletionRetirement(NamedTuple):
    previous: set[CompletionEntry]
    current: set[CompletionEntry]

    def missing(self, queue_handoffs: Iterable[CompletionEntry]) -> set[CompletionEntry]:
        missing = self.previous - self.current
        # A fast Queue with proven Stage custody may retire before RUNNING.
        # Already-Final folders are settled before this handoff.
        missing.update(queue_handoffs)
        return missing

    def select(
            self, queue_handoffs: Iterable[CompletionEntry], is_stopped: Callable[[str, str | None], bool],
    ) -> CompletionSelection:
        missing = self.missing(queue_handoffs)
        stopped = {entry for entry in missing if is_stopped(entry[0], entry[1])}
        missing.difference_update(stopped)
        pending = {
            entry: ModelFile.build_file_id(entry[0], entry[1])
            for entry in missing
        }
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
        entries: Iterable[CompletionEntry], prior_statuses: Iterable[LftpJobStatus],
        read_snapshots: Callable[[set[str]], Mapping[str, JobIdentity]] | None,
        *, trace_sources: bool,
) -> RetiredJobs:
    file_ids = {ModelFile.build_file_id(name, pair) for name, pair, _ in entries}
    identities: dict[str, JobIdentity] = {}
    sources: dict[str, str] | None = {} if trace_sources else None
    for status in prior_statuses:
        if status.state != LftpJobStatus.State.RUNNING or type(status.id) is not int or status.id < 0:
            continue
        job_type = status.type.value
        if not isinstance(job_type, str):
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
