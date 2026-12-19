"""Own name visibility indexes and scoped rendering arbitration."""

from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass
from itertools import chain
import os
from typing import List, Optional

from common.performance_diagnostics import (
    COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_CROSS_PAIR_TOUCH,
    COUNTER_PAIR_SAFETY_REJECT_DIRTY_INPUT,
    COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER,
    COUNTER_PAIR_SAFETY_REJECT_LOCAL_ROOT_ARBITRATION,
    COUNTER_PAIR_SAFETY_REJECT_ORPHAN_ACTIVE,
    COUNTER_PAIR_SAFETY_REJECT_ORPHAN_STATUS,
    COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME,
    COUNTER_PAIR_SAFETY_REJECT_UNKNOWN_AUTHORITY,
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
)
from model.transfer import TransferStatus
from model import ModelFile
from system import SystemFile

from .local_scan_sources import RootBucket, SourceBuckets
from .model_row_projection import completion_file_path


class RootVisibility:
    def __init__(self) -> None:
        self.local_paths: dict[str | None, str] = {}
        self.source_names: dict[str, int] = {}
        self.local_names: dict[tuple[str, str], int] = {}
        self._status_files: dict[str, str] = {}
        self.status_names: dict[str, int] = {}
        self._active_files: dict[str, str] = {}
        self.active_names: dict[str, int] = {}

    def clear(self) -> None:
        self.source_names.clear()
        self.local_names.clear()
        self._status_files.clear()
        self.status_names.clear()
        self._active_files.clear()
        self.active_names.clear()

    def refresh_sources(self, local: RootBucket, remote: RootBucket, statuses: Mapping[str, TransferStatus],
                        active: Mapping[str, SystemFile], has_source: Callable[[str], bool]) -> None:
        self.source_names = dict(Counter((local.get(file_id) or remote[file_id]).name
                                         for file_id in local.keys() | remote.keys()))
        self._status_files = {file_id: status.name for file_id, status in statuses.items() if not has_source(file_id)}
        self.status_names = dict(Counter(self._status_files.values()))
        self._active_files = {file_id: file.name for file_id, file in active.items() if not has_source(file_id)}
        self.active_names = dict(Counter(self._active_files.values()))

    def status_without_source(self, file_id: str, name: str | None) -> None:
        self._update_name(file_id, name, self._status_files, self.status_names)

    def active_without_source(self, file_id: str, name: str | None) -> None:
        self._update_name(file_id, name, self._active_files, self.active_names)

    @staticmethod
    def _update_name(file_id: str, name: str | None, files: dict[str, str], counts: dict[str, int]) -> None:
        previous = files.pop(file_id, None)
        if previous is not None:
            remaining = counts.get(previous, 0) - 1
            if remaining > 0:
                counts[previous] = remaining
            else:
                counts.pop(previous, None)
        if name is not None:
            files[file_id] = name
            counts[name] = counts.get(name, 0) + 1

    def local_key(
            self, local_file: SystemFile, path_pair_id: Optional[str],
    ) -> Optional[tuple[str, str]]:
        normalized_root = self.normalized_path(
            local_file, path_pair_id,
        )
        if normalized_root is None:
            return None
        return normalized_root, local_file.name

    def normalized_path(self,
                                             local_file: Optional[SystemFile],
                                             path_pair_id: Optional[str]) -> Optional[str]:
        if local_file is not None and getattr(local_file, "is_staging", False):
            return None
        resolved_root = self.local_paths.get(path_pair_id)
        if resolved_root is None:
            return None
        return os.path.normcase(os.path.normpath(resolved_root.replace("\\", "/")))

    def refresh_local(self, buckets: SourceBuckets) -> None:
        counts: dict[tuple[str, str], int] = {}
        for path_pair_id, files in buckets.items():
            for local_file in files.values():
                key = self.local_key(local_file, path_pair_id)
                if key is not None:
                    counts[key] = counts.get(key, 0) + 1
        self.local_names = counts

    def adjust_local(
            self, local_file: SystemFile, path_pair_id: Optional[str], delta: int,
    ) -> None:
        key = self.local_key(local_file, path_pair_id)
        if key is None:
            return
        count = self.local_names.get(key, 0) + delta
        if count > 0:
            self.local_names[key] = count
        else:
            self.local_names.pop(key, None)

    def pair_refusal(
            self, path_pair_id: Optional[str], local_files: dict[str, SystemFile],
            remote_files: dict[str, SystemFile], unknown_local_path_pair_ids: set[Optional[str]], *,
            previous_local: RootBucket, previous_remote: RootBucket, unknown_before: Set[str | None],
            extracted: Set[str], statuses: Mapping[str, TransferStatus], active: Mapping[str, SystemFile],
            reasons: Set[str], touched: Set[str],
    ) -> str | None:
        """Fail closed when a pair render would rely on global root identity.

        The final-pair path may replace or remove roots, so it is deliberately
        stricter than the presence-only progressive path.  Legacy marker names,
        duplicate basenames across pairs, orphan status roots, incomplete local
        coverage, ambiguous bare-name markers, and unrelated dirty inputs
        retain the normal full build; canonical cross-pair names stay scoped.
        """
        if path_pair_id is None or path_pair_id in unknown_local_path_pair_ids or \
                unknown_before.symmetric_difference(
                    unknown_local_path_pair_ids
                ).difference({path_pair_id}):
            return COUNTER_PAIR_SAFETY_REJECT_UNKNOWN_AUTHORITY
        current_local = previous_local
        current_remote = previous_remote
        old_sources = {
            file_id: current_local.get(file_id) or current_remote.get(file_id)
            for file_id in set(current_local).union(current_remote)
        }
        next_sources = {
            file_id: local_files.get(file_id) or remote_files.get(file_id)
            for file_id in set(local_files).union(remote_files)
        }
        names = {entry.name for entry in chain(old_sources.values(), next_sources.values()) if entry is not None}
        for name in names:
            # A bare marker cannot safely be assigned to this pair.  Pairless
            # root ids are also bare, so preserving the global fallback is the
            # only sound interpretation there.
            if name in extracted:
                return COUNTER_PAIR_SAFETY_REJECT_EXTRACTED_BARE_MARKER
            # Canonical source identities include the pair, so another
            # pair's source basename is safe here. Source-less status/active
            # names still lack that proven source ownership.
            if self.status_names.get(name, 0) > 0:
                return COUNTER_PAIR_SAFETY_REJECT_STATUS_ONLY_NAME
            if self.active_names.get(name, 0) > 0:
                return COUNTER_PAIR_SAFETY_REJECT_ACTIVE_ONLY_NAME
        # ``build_model`` applies a second, path-aware visibility arbitration:
        # a local-only root is hidden if a managed root shares its configured
        # local root path and basename, and local-only peers choose one winner.
        # Reusing untouched live root objects would bypass that global pass, so
        # reject whenever either the old or staged selected local bucket shares
        # an arbitration key with another pair.  The maintained count keeps
        # this proof bounded even with a large unrelated source set.
        selected_old_counts = Counter(
            key for local_file in current_local.values()
            if (key := self.local_key(local_file, path_pair_id)) is not None
        )
        selected_local_keys = selected_old_counts.keys() | {
            key for local_file in local_files.values()
            if (key := self.local_key(local_file, path_pair_id)) is not None
        }
        if any(self.local_names.get(key, 0) > selected_old_counts[key] for key in selected_local_keys):
            return COUNTER_PAIR_SAFETY_REJECT_LOCAL_ROOT_ARBITRATION
        source_ids = set(next_sources)
        if any(
                status.path_pair_id == path_pair_id and status.file_id not in source_ids
                for status in statuses.values()
        ):
            return COUNTER_PAIR_SAFETY_REJECT_ORPHAN_STATUS
        if any(
                file.path_pair_id == path_pair_id and file_id not in source_ids
                for file_id, file in active.items()
        ):
            return COUNTER_PAIR_SAFETY_REJECT_ORPHAN_ACTIVE
        allowed_reasons = {
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
            MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
        }
        if not reasons.issubset(allowed_reasons):
            return COUNTER_PAIR_SAFETY_REJECT_DIRTY_INPUT
        if not all(completion_file_path(file_id)[1] == path_pair_id for file_id in touched):
            return COUNTER_PAIR_SAFETY_REJECT_CROSS_PAIR_TOUCH
        return None

    def active_delta_safe(self, root_file_ids: Set[str], source_for: Callable[[str], SystemFile | None],
                          extracted: Set[str]) -> bool:
        names = {source.name for file_id in root_file_ids if (source := source_for(file_id)) is not None}
        return not names.intersection(extracted) or all(
            self.source_names.get(name, 0) + self.status_names.get(name, 0) + self.active_names.get(name, 0) <= 1
            for name in names
        )



@dataclass
class RenderedRoot:
    model_file: ModelFile
    normalized_local_root_path: Optional[str]
    is_local_only: bool
    seen_file_ids: set[str]


@dataclass
class RenderedRoots:
    rows: list[RenderedRoot]
    local_source_origins: dict[str, str]
    regular_final_mtimes: dict[str, int]



def visible_roots(roots: list[RenderedRoot]) -> list[RenderedRoot]:
    managed_names_by_path: defaultdict[str, set[str]] = defaultdict(set)
    local_only_root_winners: dict[tuple[str, str], RenderedRoot] = {}
    for built_root_file in roots:
        path = built_root_file.normalized_local_root_path
        if path is None:
            continue
        row = built_root_file.model_file
        if not built_root_file.is_local_only:
            managed_names_by_path[path].add(row.name)
            continue
        key = (path, row.name)
        winner = local_only_root_winners.get(key)
        if winner is None or (row.state.value, row.file_id) > (
                winner.model_file.state.value, winner.model_file.file_id):
            local_only_root_winners[key] = built_root_file

    visible_root_files: List[RenderedRoot] = []
    for built_root_file in roots:
        if built_root_file.is_local_only and (path := built_root_file.normalized_local_root_path) is not None:
            name = built_root_file.model_file.name
            if name in managed_names_by_path.get(path, ()) or local_only_root_winners[path, name] is not built_root_file:
                continue
        visible_root_files.append(built_root_file)

    return visible_root_files
