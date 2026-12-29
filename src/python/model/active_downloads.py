"""One controller-owned record per active download, independent of engine and presentation."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import TypeGuard, cast

from .file import ModelFile


Job = tuple[int, str]


@dataclass(frozen=True, slots=True)
class ActiveProgressOverlay:
    """Immutable live counters. A real zero is different from an unknown count."""

    download_progress: int | None
    transferred_size: int | None
    downloading_speed: int | None
    eta: int | None

    def following(self, prior: ActiveProgressOverlay) -> ActiveProgressOverlay:
        # A late positive sample cannot undo measured work. Always take
        # current rates, and preserve explicit resets or unknown counts.
        def counter(value: int | None, old: int | None) -> int | None:
            return max(value, old) if type(value) is int and value > 0 and type(old) is int else value

        return ActiveProgressOverlay(
            counter(self.download_progress, prior.download_progress),
            counter(self.transferred_size, prior.transferred_size),
            self.downloading_speed, self.eta,
        )


@dataclass(frozen=True, slots=True)
class ActiveDownload:
    counters: ActiveProgressOverlay
    job: Job | None
    epoch: int | None


def _valid_job(job: object) -> TypeGuard[Job]:
    if not isinstance(job, tuple):
        return False
    values = cast(tuple[object, ...], job)
    return (len(values) == 2 and type(values[0]) is int and values[0] >= 0
            and isinstance(values[1], str) and bool(values[1]))


def _valid_measurement(key: object, value: object) -> bool:
    return isinstance(key, str) and isinstance(value, ActiveProgressOverlay)


def _eligible(file: ModelFile) -> bool:
    return (file.state == ModelFile.State.DOWNLOADING and file.is_stoppable and not file.explicitly_stopped
            and file.display_size_total is None and file.display_transferred_size is None)


class ActiveDownloads:
    """The controller is the sole writer. Readers receive frozen records or detached snapshots."""

    def __init__(self) -> None:
        self._rows: dict[str, ActiveDownload] = {}

    def __iter__(self) -> Iterator[str]:
        return iter(self._rows)

    def __len__(self) -> int:
        return len(self._rows)

    def __contains__(self, key: str) -> bool:
        return key in self._rows

    def counters(self, key: str) -> ActiveProgressOverlay | None:
        row = self._rows.get(key)
        return row.counters if row else None

    def job(self, key: str) -> Job | None:
        row = self._rows.get(key)
        return row.job if row else None

    def epoch(self, key: str) -> int | None:
        row = self._rows.get(key)
        return row.epoch if row else None

    def snapshot(self, target: str | None = None) -> dict[str, ActiveDownload]:
        if target is None:
            return self._rows.copy()
        row = self._rows.get(target)
        return {target: row} if row is not None else {}

    def jobs(self, target: str | None = None) -> dict[str, Job]:
        return {key: row.job for key, row in self.snapshot(target).items() if row.job is not None}

    def discard(self, key: str) -> None:
        self._rows.pop(key, None)

    def refresh(self, key: str, counters: ActiveProgressOverlay) -> None:
        self._rows[key] = replace(self._rows[key], counters=counters)

    def replace(self, rows: Mapping[str, ActiveDownload]) -> set[str]:
        changed = self._rows.keys() - rows.keys()
        for key in changed:
            del self._rows[key]
        for key, row in rows.items():
            previous = self._rows.get(key)
            if previous != row:
                self._rows[key] = row
                if previous is None or previous.counters != row.counters or previous.job != row.job:
                    changed.add(key)
        return changed

    def restore(self, files: Mapping[str, ModelFile], counters: Mapping[str, ActiveProgressOverlay],
                jobs: Mapping[str, Job]) -> set[str]:
        return self.replace({
            key: ActiveDownload(value, job, self.epoch(key))
            for key, value in counters.items()
            if _valid_measurement(key, value)
            and _valid_job(job := jobs.get(key)) and (file := files.get(key)) is not None and _eligible(file)
        })

    def _observe(
            self, key: str, file: ModelFile | None, counters: ActiveProgressOverlay, job: Job | None,
            current: Callable[[str], bool], epoch_for: Callable[[str], object] | None,
    ) -> tuple[ActiveDownload | None, str]:
        prior = self._rows.get(key)
        if file is None or not _valid_measurement(key, counters) or not _valid_job(job):
            return None, "job_identity"
        if not callable(current) or not current(key):
            return None, "lifecycle_epoch"
        epoch = None
        if epoch_for is not None:
            try:
                epoch = epoch_for(key)
            except Exception:
                return None, "lifecycle_epoch"
            if type(epoch) is not int or (prior is not None and prior.epoch is not None and epoch != prior.epoch):
                return None, "lifecycle_epoch"
        if prior is not None and prior.job is not None and prior.job != job:
            # A late older job must never replace a newer owner. A fresh
            # replacement must first establish its own structural state.
            return (prior if job[0] <= prior.job[0] else None), "job_identity"
        if not _eligible(file):
            return None, "root_authority"
        if prior is not None and prior.job == job:
            counters = counters.following(prior.counters)
        return ActiveDownload(counters, job, epoch), "accepted"

    def observe(
            self, files: Mapping[str, ModelFile], counters: Mapping[str, ActiveProgressOverlay],
            jobs: Mapping[str, Job], current: Callable[[str], bool], epoch_for: Callable[[str], object] | None,
            *, retire_omitted: bool = True, require_all: bool = False,
    ) -> tuple[set[str], str]:
        """Resolve roots independently. Only a complete poll can retire omitted roots."""
        result = "accepted"
        accepted: dict[str, ActiveDownload] = {}
        for key, values in counters.items():
            row, outcome = self._observe(key, files.get(key), values, jobs.get(key), current, epoch_for)
            if require_all and outcome != "accepted":
                # A preview has no retirement authority. Leave every
                # committed row intact for the pending poll's real intake.
                return set(), outcome
            if result == "accepted":
                result = outcome
            if row is not None:
                accepted[key] = row
        if result != "accepted" or not retire_omitted:
            for key in self._rows.keys() - counters.keys():
                accepted[key] = self._rows[key]
        return self.replace(accepted), result
