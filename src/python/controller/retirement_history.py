"""Avoid rediscovering already checked historical records as new placement work."""

from __future__ import annotations

from dataclasses import dataclass
import os
import stat
from typing import AbstractSet, TYPE_CHECKING

from model import ModelFile
from system import SystemFile

from .automatic_placement import move_publication_binding
from .placement_paths import RetirementJournals
from .retirement_journal import marker_path

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication


@dataclass(frozen=True, eq=False)
class _Observation:
    remote: SystemFile
    local: SystemFile
    binding: tuple[object, ...]

    def matches(self, other: _Observation) -> bool:
        return self.local is other.local and self.remote is other.remote and self.binding == other.binding


class RetirementHistory:
    """One updater's checked records. Never supply a move result or grant authority."""

    def __init__(self) -> None:
        self._checked: dict[str, _Observation] = {}
        self._offered: dict[str, _Observation] = {}

    def discover(
            self, journals: object, candidate: CandidatePublication, keys: set[str], *,
            pending: AbstractSet[str], failed: AbstractSet[str], downloaded: AbstractSet[str],
    ) -> set[str]:
        self._offered.clear()
        if not isinstance(journals, RetirementJournals) or not journals.paths.config or not keys:
            self._checked.clear()
            return keys
        retained: dict[str, _Observation] = {}
        for key in keys:
            if key in pending or key in failed or not candidate.allows(key):
                continue
            row = candidate.new_model.get_file(key)
            observation = self._observe(journals, candidate, row)
            if observation is None:
                continue
            prior = self._checked.get(key)
            if prior is not None and key in downloaded and prior.matches(observation):
                retained[key] = prior
            else:
                self._offered[key] = observation
        self._checked = retained
        return keys - retained.keys()

    @staticmethod
    def _observe(journals: RetirementJournals, candidate: CandidatePublication, row: ModelFile) -> _Observation | None:
        if (row.parent is not None or row.is_dir or row.state != ModelFile.State.DOWNLOADED
                or row.explicitly_stopped or row.complete_local_coverage is not True
                or row.remote_size is None or row.remote_size != row.local_size):
            return None
        key = row.file_id
        origin, mtime = candidate.local_source(key, row)
        if origin != "final" or mtime is None:
            return None
        remote, local = candidate.source_roots(row)
        if remote is None or local is None or local.is_staging or local.is_dir or remote.is_dir:
            return None
        path = marker_path(journals.paths.config, key, "")
        try:
            entry = os.lstat(path)
        except OSError:
            return None
        if not stat.S_ISREG(entry.st_mode):
            return None
        binding = move_publication_binding(candidate.folders.controller, key, row.path_pair_id)
        return _Observation(remote, local, (
            binding, journals.paths.remote(row.path_pair_id), row.remote_size, mtime, path,
            entry.st_dev, entry.st_ino, entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns,
        ))

    def checked_local(self, key: str) -> None:
        # Only an independently confirmed Final with unverified old publication
        # reaches this path. Unknown, deferred and failed reads must run again.
        if (observation := self._offered.pop(key, None)) is not None:
            self._checked[key] = observation
