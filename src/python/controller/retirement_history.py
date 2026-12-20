"""Avoid rediscovering already checked historical records as new placement work."""

from __future__ import annotations

from dataclasses import dataclass
import os
import stat
from typing import AbstractSet, Callable, TYPE_CHECKING

from model import ModelFile
from system import SystemFile

from .automatic_move import regular_final_size
from .automatic_placement import move_publication_binding
from .placement_paths import RetirementJournals
from .retirement_journal import marker_path
from .retirement_reads import Checking, RetirementReads

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication


@dataclass(frozen=True, eq=False)
class _Observation:
    remote: SystemFile | None
    local: SystemFile
    binding: tuple[object, ...]

    def matches(self, other: _Observation) -> bool:
        return self.local is other.local and self.remote is other.remote and self.binding == other.binding


class RetirementHistory:
    """One updater's checked records. Never supply a move result or grant authority."""

    def __init__(self, wake: Callable[[], None] | None = None) -> None:
        self.reads = RetirementReads(wake) if wake is not None else None
        self._reading: dict[str, _Observation] = {}
        self._checked: dict[str, _Observation] = {}
        self._offered: dict[str, _Observation] = {}

    def discover(
            self, journals: object, candidate: CandidatePublication, keys: set[str], *,
            pending: AbstractSet[str], failed: AbstractSet[str], downloaded: AbstractSet[str],
    ) -> set[str]:
        self._offered.clear()
        for key in self._reading.keys() - keys:
            self.discard(key)
        if not isinstance(journals, RetirementJournals) or not journals.paths.config or not keys:
            self._checked.clear()
            return keys
        retained: dict[str, _Observation] = {}
        for key in keys:
            if key in pending or key in failed:
                continue
            selected = candidate.allows(key)
            prior = self._checked.get(key) if key in downloaded else None
            if not selected and prior is None:
                continue
            row = candidate.new_model.get_file(key)
            observation = self._observe(journals, candidate, row, selected=selected)
            if observation is None:
                continue
            if prior is not None and prior.matches(observation):
                retained[key] = prior
            elif selected:
                self._offered[key] = observation
        self._checked = retained
        return keys - retained.keys()

    @staticmethod
    def _observe(
            journals: RetirementJournals, candidate: CandidatePublication, row: ModelFile, *, selected: bool,
            for_read: bool = False,
    ) -> _Observation | None:
        size = regular_final_size(row, recovering=True)
        if size is None or row.explicitly_stopped:
            return None
        key = row.file_id
        remote, local = candidate.source_roots(row)
        if local is None or local.is_staging or local.is_dir or (remote is not None and remote.is_dir):
            return None
        if selected:
            origin, mtime = candidate.local_source(key, row)
            # A fresh historical check can prove the original publication
            # even without a paired scan timestamp. Cached Local proof cannot.
            if origin != "final" or (mtime is None and not for_read):
                return None
        else:
            # Peer renders lack a fresh origin. They can only retain a check
            # against the same admitted sources, binding and journal below.
            pair = row.path_pair_id
            if pair not in candidate.evidence.local_pairs or pair not in candidate.evidence.remote_pairs:
                return None
            mtime = local.mtime_ns
        path = marker_path(journals.paths.config, key, "")
        try:
            entry = os.lstat(path)
        except OSError:
            return None
        if not stat.S_ISREG(entry.st_mode):
            return None
        binding = move_publication_binding(candidate.folders.controller, key, row.path_pair_id)
        return _Observation(remote, local, (
            binding, journals.paths.remote(row.path_pair_id), size, mtime, path,
            entry.st_dev, entry.st_ino, entry.st_size, entry.st_mtime_ns, entry.st_ctime_ns,
        ))

    def confirm(
            self, journals: RetirementJournals, candidate: CandidatePublication, file: ModelFile,
            size: int, mtime: int | None,
    ) -> bool | None | Checking:
        """Consume a result only for the same scan sources, lifecycle and journal."""
        key = file.file_id
        assert self.reads is not None
        check = journals.regular_check(file.name, file.path_pair_id, size, mtime)
        observation = self._offered.get(key) or self._observe(
            journals, candidate, file, selected=True, for_read=True,
        )
        if check is None or observation is None:
            self.discard(key)
            return None
        prior = self._reading.get(key)
        if prior is not None and not prior.matches(observation):
            self.discard(key)
        result = self.reads.resolve(key, check)
        if result is Checking.PENDING:
            self._reading[key] = observation
        else:
            self._reading.pop(key, None)
            self._offered[key] = observation
        return result

    def discard(self, key: str) -> None:
        self._reading.pop(key, None)
        if self.reads is not None:
            self.reads.discard(key)

    def checked_local(self, key: str) -> None:
        # Only an independently confirmed Final with unverified old publication
        # reaches this path. Unknown, deferred and failed reads must run again.
        if (observation := self._offered.pop(key, None)) is not None:
            self._checked[key] = observation
