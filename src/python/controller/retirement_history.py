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
from .placement_completion import MoveBinding
from .retirement_directory import MarkerIndex, MarkerStamp, RetirementDirectory, marker_stamp
from .retirement_journal import marker_path
from .retirement_reads import Checking, RetirementReads
from .scan.authority import ScanToken, read_scan_token

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication
    from .folder_storage import FolderStorageCheck
    from .model_builder import ModelBuilder
    from .controller import Controller


@dataclass(frozen=True, eq=False)
class _Observation:
    remote: SystemFile | None
    local: SystemFile
    binding: tuple[object, ...]
    marker: MarkerStamp

    def matches(self, other: _Observation) -> bool:
        return (self.local is other.local and self.remote is other.remote
                and self.binding == other.binding and self.marker == other.marker)


def _same_scan_source(previous: SystemFile, current: SystemFile,
                      old: ScanToken | None, new: ScanToken | None) -> bool:
    if old == new:
        return previous is current
    # Only a later, accepted scan of the same pair and session may replace
    # a source object. Compare the whole tree once when consuming the read.
    return (old is not None and new is not None and old[0] == new[0] and old[1] < new[1]
            and (previous is current or previous == current))


@dataclass(frozen=True)
class _FolderObservation:
    remote: SystemFile
    local: SystemFile
    binding: MoveBinding
    epoch: int
    local_scan: ScanToken | None
    remote_scan: ScanToken | None
    root_generation: int | None

    def matches(self, other: _FolderObservation, builder: ModelBuilder, key: str) -> bool:
        return (self.binding == other.binding and self.epoch == other.epoch
                and ((self.local is other.local and self.root_generation == other.root_generation) or (
                    other.local_scan is not None and builder.has_current_local_root_scan_proof(
                        key, *other.local_scan, expected_source=other.local)))
                and (self.remote is other.remote or builder.get_remote_source_root(key) is other.remote)
                and _same_scan_source(self.remote, other.remote, self.remote_scan, other.remote_scan)
                and _same_scan_source(self.local, other.local, self.local_scan, other.local_scan))


@dataclass(frozen=True)
class _PendingFolder:
    source: _FolderObservation
    expires: datetime
    children: frozenset[str]


class RetirementHistory:
    """One updater's checked records. Never supply a move result or grant authority."""

    def __init__(self, wake: Callable[[], None] | None = None) -> None:
        self.reads = RetirementReads(wake) if wake is not None else None
        self._folder_reads = RetirementReads(wake) if wake is not None else None
        self._folders: dict[str, _PendingFolder] = {}
        self._next_folder = 0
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

    def take_ready(self, *, refreshing: bool = False) -> bool:
        return any(self.take_ready_signals(refreshing=refreshing))

    def take_ready_signals(self, *, refreshing: bool = False) -> tuple[bool, bool, bool]:
        """Consume directory, folder and regular signals once, including simultaneous wakes."""
        changed = self._directory is not None and self._directory.take_changed()
        # A routine in-flight poll cannot certify a disjoint folder. Leave
        # its ready signal for the poll result without rearming the wake.
        folder_ready = not refreshing and self._folder_reads is not None and self._folder_reads.take_ready()
        regular_ready = self.reads is not None and self.reads.take_ready()
        return changed, folder_ready, regular_ready

    def folder_waiting(self, key: str) -> bool:
        return self._folder_reads is not None and self._folder_reads.waiting(key)

    def reserved_folders(self, controller: Controller, builder: ModelBuilder,
                         pending: AbstractSet[str]) -> dict[str, frozenset[str]]:
        """Skip child discovery only for the unchanged whole tree held by its pending owner."""
        reserved = {}
        for key, request in self._folders.items():
            source = request.source
            pair = source.local.path_pair_id
            unresolved = getattr(controller.scans, "unresolved", None)
            if (key in pending and self.folder_waiting(key) and datetime.now() <= request.expires
                    and source.epoch == controller._Controller__progress_publication_epoch
                    and source.binding == move_publication_binding(controller, key, pair)
                    and source.local is builder.get_local_source_root(key)
                    and source.remote is builder.get_remote_source_root(key)
                    and source.root_generation == builder.local_root_scan_proof_generation(key)
                    and source.local_scan == controller.scan_authority.tokens["local"].get(pair)
                    and source.remote_scan == controller.scan_authority.tokens["remote"].get(pair)
                    and not (callable(unresolved) and unresolved(pair, source.local.name) is True)):
                reserved[key] = request.children
        return reserved

    def prepare_splits(self, controller: Controller, builder: ModelBuilder, epoch: int, files: list[ModelFile]) -> None:
        """Rotate across eligible peers. Even rejected probes spend a slot."""
        for _ in range(min(len(files), 2 - len(self._folders))):
            index = self._next_folder % len(files)
            self._next_folder = index + 1
            self.prepare_split(controller, builder, epoch, files[index])

    def prepare_split(self, controller: Controller, builder: ModelBuilder, epoch: int, file: ModelFile) -> None:
        """Start the existing read during a required render, never grant a move."""
        key = file.file_id
        # Never queue speculative reads beyond the two existing readers.
        if self._folder_reads is None or key in self._folders or len(self._folders) >= 2:
            return
        local = builder.get_local_source_root(key)
        if local is None or local.is_staging or local.has_staging_origin is not True:
            return
        remote = builder.get_remote_source_root(key)
        # Bound the extra verification on the controller. Large and nested
        # trees keep the ordinary post-render path and are walked only there.
        if remote is None or any(
                not root.has_children or len(root.children) > 64
                or any(child.is_dir for child in root.iter_children())
                for root in (local, remote)):
            return
        custody = controller._completion_custody()
        check = custody.folder_storage_check(file, remote, local, final=False)
        if check is not None:
            self._resolve_folder(controller, builder, epoch, file, check, remote, local)

    def folder_ready(
            self, candidate: CandidatePublication, file: ModelFile, check: FolderStorageCheck,
            remote: SystemFile, local: SystemFile,
    ) -> bool:
        """Join a physical read only to its still-current controller-owned sources."""
        return self._resolve_folder(candidate.folders.controller, candidate.model_builder,
                                    candidate.transfer.rows.epoch, file, check, remote, local)

    def _resolve_folder(
            self, controller: Controller, builder: ModelBuilder, epoch: int, file: ModelFile,
            check: FolderStorageCheck, remote: SystemFile, local: SystemFile,
    ) -> bool:
        key, pair = file.file_id, file.path_pair_id
        reads = self._folder_reads
        if reads is None or reads.waiting(key):
            return False
        expiry = controller._lftp_status.expires_at
        if not isinstance(expiry, datetime) or datetime.now() > expiry:
            return False
        tokens = controller.scan_authority.tokens
        observation = _FolderObservation(remote, local,
            move_publication_binding(controller, key, pair), epoch,
            read_scan_token(tokens["local"].get(pair), bounded=True),
            read_scan_token(tokens["remote"].get(pair), bounded=True),
            builder.local_root_scan_proof_generation(key),
        )
        prior = self._folders.pop(key, None)
        if prior is not None and (datetime.now() > prior.expires or
                                  not prior.source.matches(observation, builder, key)):
            reads.discard(key)
        # resolve also compares every captured leaf, job and root, even if a
        # mutable source or configured path changed without a new scan token.
        result = reads.resolve(key, check)
        if result is Checking.PENDING:
            children = frozenset(ModelFile.build_file_id("/".join(leaf.parts), pair)
                                 for leaf in check.leaves if leaf.staged)
            self._folders[key] = _PendingFolder(observation, expiry, children)
        return result is True and prior is not None and datetime.now() <= prior.expires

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
