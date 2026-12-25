"""Avoid rediscovering already checked historical records as new placement work."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import os
from typing import AbstractSet, Callable, TYPE_CHECKING, cast

from model import Model, ModelFile
from system import SystemFile

from .automatic_move import regular_final_size
from .automatic_placement import move_publication_binding
from .placement_paths import RetirementJournals
from .retirement_directory import MarkerIndex, MarkerStamp, RetirementDirectory, marker_stamp
from .retirement_journal import marker_path
from .retirement_reads import Checking, RetirementReads

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication
    from .folder_storage import FolderStorageCheck


@dataclass(frozen=True, eq=False)
class _Observation:
    remote: SystemFile | None
    local: SystemFile
    binding: tuple[object, ...]
    marker: MarkerStamp | None = None

    def matches(self, other: _Observation) -> bool:
        return (self.local is other.local and self.remote is other.remote
                and self.binding == other.binding and self.marker == other.marker)


class RetirementHistory:
    """One updater's checked records. Never supply a move result or grant authority."""

    def __init__(self, wake: Callable[[], None] | None = None) -> None:
        self.reads = RetirementReads(wake) if wake is not None else None
        self._folder_reads = RetirementReads(wake) if wake is not None else None
        self._folders: dict[str, tuple[_Observation, datetime]] = {}
        self._directory: RetirementDirectory | None = None
        self._index: MarkerIndex | None = None
        self._reading: dict[str, _Observation] = {}
        self._checked: dict[str, _Observation] = {}
        self._offered: dict[str, _Observation] = {}

    def start(self, config: str | None, wake: Callable[[], None]) -> None:
        if isinstance(config, str) and config and self._directory is None:
            self._directory = RetirementDirectory(config, wake)

    def close(self) -> None:
        if self._directory is not None:
            self._directory.close()
        if self.reads is not None:
            self.reads.close()
        if self._folder_reads is not None:
            self._folder_reads.close()
        self._folders.clear()

    def take_ready(self) -> bool:
        changed = self._directory is not None and self._directory.take_changed()
        folder_ready = self._folder_reads is not None and self._folder_reads.take_ready()
        return (self.reads is not None and self.reads.take_ready()) or folder_ready or changed

    def folder_ready(
            self, candidate: CandidatePublication, file: ModelFile, check: FolderStorageCheck,
            remote: SystemFile, local: SystemFile,
    ) -> bool:
        """Join a physical read only to its still-current controller-owned sources."""
        key, pair = file.file_id, file.path_pair_id
        reads = self._folder_reads
        if reads is None or reads.waiting(key):
            return False
        controller = candidate.folders.controller
        expiry = controller._lftp_status.expires_at
        if not isinstance(expiry, datetime):
            return False
        tokens = controller.scan_authority.tokens
        observation = _Observation(remote, local, (
            move_publication_binding(controller, key, pair), candidate.transfer.rows.epoch,
            tokens["local"].get(pair), tokens["remote"].get(pair),
            candidate.model_builder.local_root_scan_proof_generation(key),
        ))
        prior = self._folders.pop(key, None)
        if prior is not None and (not prior[0].matches(observation) or datetime.now() > prior[1]):
            reads.discard(key)
        # resolve also compares every captured leaf, job and root, even if a
        # mutable source or configured path changed without a new scan token.
        result = reads.resolve(key, check)
        if result is Checking.PENDING:
            self._folders[key] = observation, expiry
        return result is True

    def discard_folder(self, key: str) -> None:
        if self._folders.pop(key, None) is not None and self._folder_reads is not None:
            self._folder_reads.discard(key)

    def recovering(self, journals: object, model: Model) -> set[str] | None:
        self._index = None
        if isinstance(journals, RetirementJournals) and journals.paths.config and self._directory is not None:
            self._index = self._directory.refresh(journals.paths.config)
            return journals.unsettled(model, self._index.markers)
        # One-shot callers have no subsequent controller turn to consume a scan.
        read = getattr(journals, "recovering", None)
        keys: object = read(model) if callable(read) else set[str]()
        if keys is None:
            return None
        return cast(set[str], keys) if isinstance(keys, set) else set()

    def discover(
            self, journals: object, candidate: CandidatePublication, keys: set[str], *,
            pending: AbstractSet[str], failed: AbstractSet[str], downloaded: AbstractSet[str],
    ) -> set[str]:
        self._offered.clear()
        for key in self._folders.keys() - pending:
            self.discard_folder(key)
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

    def _observe(
            self, journals: RetirementJournals, candidate: CandidatePublication, row: ModelFile, *, selected: bool,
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
        if self._index is None:
            marker = marker_stamp(path)
        else:
            marker = self._index.markers.get(os.path.basename(path)) if self._index.markers is not None else None
        if marker is None:
            return None
        binding = move_publication_binding(candidate.folders.controller, key, row.path_pair_id)
        return _Observation(remote, local, (
            binding, journals.paths.remote(row.path_pair_id), size, mtime, path,
        ), marker)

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
        result = self.reads.resolve(key, replace(check, marker=observation.marker))
        if result is Checking.PENDING:
            self._reading[key] = observation
        else:
            self._reading.pop(key, None)
            self._offered[key] = observation
        return result

    def discard(self, key: str) -> None:
        self.discard_folder(key)
        self._reading.pop(key, None)
        if self.reads is not None:
            self.reads.discard(key)

    def checked_local(self, key: str) -> None:
        # Only an independently confirmed Final with unverified old publication
        # reaches this path. Unknown, deferred and failed reads must run again.
        if (observation := self._offered.pop(key, None)) is not None:
            self._checked[key] = observation
