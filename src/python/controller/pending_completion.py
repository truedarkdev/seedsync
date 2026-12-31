"""Index pending completion subjects and their authority acknowledgements."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from model import ModelFile
from model.transfer import TransferExit, TransferKind

from .completion_retirement import CompletionEntry
from .pending_regular import PendingRegular
from .pending_folder import FolderHandoffs


@dataclass(frozen=True, slots=True)
class PendingCompletionSnapshot:
    entries: frozenset[CompletionEntry]
    file_ids: frozenset[str]
    targets: Mapping[CompletionEntry, str]
    by_pair: Mapping[str | None, Mapping[str, str]]


@dataclass(slots=True)
class _SnapshotCache:
    value: PendingCompletionSnapshot | None = None


class PendingCompletions:
    """Serialize edits through the controller's existing state transactions."""

    def __init__(self, entries: Iterable[CompletionEntry] = ()) -> None:
        self.regular = PendingRegular()
        self._discovered: set[str] = set()
        self.folders = FolderHandoffs()
        self._folder_exits: dict[str, TransferExit] = {}
        self._by_id: dict[str, frozenset[CompletionEntry]] = {}
        self._cache = _SnapshotCache()
        # Presence acknowledges a lifecycle pass. The flag distinguishes a
        # missing source proof from a move that may have work in progress.
        self._authority_rebuilt: dict[str, bool] = {}
        # A scheduling marker for the lifetime of a single retirement.
        # It never replaces a current source or placement acknowledgement.
        self._source_waits: dict[str, object] = {}
        self.register_retirements({entry: ModelFile.build_file_id(entry[0], entry[1]) for entry in entries})

    def __bool__(self) -> bool:
        return bool(self._by_id)

    def __contains__(self, file_id: str) -> bool:
        return file_id in self._by_id

    def contains_entry(self, entry: CompletionEntry) -> bool:
        entries = self._by_id.get(ModelFile.build_file_id(entry[0], entry[1]))
        return entries is not None and entry in entries

    def contains_scope(self, name: str, pair_id: str | None) -> bool:
        entries = self._by_id.get(ModelFile.build_file_id(name, pair_id), ())
        return any(entry[:2] == (name, pair_id) for entry in entries)

    def snapshot(self) -> PendingCompletionSnapshot:
        cache = self._cache
        if cache.value is not None:
            return cache.value
        # A diagnostic reader can run beside a persisted lifecycle edit.
        # Copy the index once and flatten only its immutable buckets.
        by_id = self._by_id.copy()
        targets = {}
        by_pair: dict[str | None, dict[str, str]] = {}
        for file_id, entries in by_id.items():
            for entry in entries:
                targets[entry] = file_id
                name, pair, _ = entry
                # Labels can differ for one logical target. Never infer the
                # pair from the encoded ID, which can itself be a legacy name.
                by_pair.setdefault(pair, {})[name] = file_id
        cache.value = PendingCompletionSnapshot(
            frozenset(targets), frozenset(by_id), MappingProxyType(targets),
            MappingProxyType({pair: MappingProxyType(paths) for pair, paths in by_pair.items()}),
        )
        return cache.value

    def discovered(self, file_id: str) -> bool:
        return file_id in self._discovered

    def add(self, entry: CompletionEntry, *, discovered: bool = False) -> None:
        file_id = ModelFile.build_file_id(entry[0], entry[1])
        if discovered and file_id not in self._by_id:
            self._discovered.add(file_id)
        entries = self._by_id.get(file_id, frozenset())
        if entry not in entries:
            self._by_id[file_id] = entries | {entry}
            self._cache = _SnapshotCache()

    def register_retirements(
            self, targets: Mapping[CompletionEntry, str], *, exits: tuple[TransferExit, ...] = (),
    ) -> None:
        """Use the canonical IDs already established by retirement selection."""
        changed: dict[str, set[CompletionEntry]] = {}
        for entry, file_id in targets.items():
            original = self._by_id.get(file_id, ())
            if entry not in original:
                if file_id not in changed:
                    changed[file_id] = set(original)
                changed[file_id].add(entry)
        if changed:
            self._by_id.update({file_id: frozenset(entries) for file_id, entries in changed.items()})
            self._cache = _SnapshotCache()
        for file_id in targets.values():
            self._discovered.discard(file_id)
            self._source_waits.pop(file_id, None)
            self.invalidate_authority(file_id)
            self.folders.discard(file_id)
            self._folder_exits.pop(file_id, None)
        # Only exits accepted by Queue reconciliation and retirement selection
        # can distinguish a finished measured folder from an omitted owner.
        for result in exits:
            key = targets.get((result.name, result.pair, result.pair_name))
            if (key is not None and result.pair and result.outcome == "succeeded"
                    and type(result.identity[0]) is int and result.identity[0] > 0
                    and result.identity[1] == TransferKind.MEASURED_FOLDER.value):
                self._folder_exits[key] = result

    def folder_exit(self, file_id: str) -> TransferExit | None:
        return self._folder_exits.get(file_id)

    def discard(self, file_id: str) -> None:
        if self._by_id.pop(file_id, None) is not None:
            self._cache = _SnapshotCache()
        self._discovered.discard(file_id)
        self._source_waits.pop(file_id, None)
        self.regular.discard(file_id)
        self.folders.discard(file_id)
        self._folder_exits.pop(file_id, None)
        self.invalidate_authority(file_id)

    def authority_rebuilt(self, file_id: str) -> bool:
        return file_id in self._authority_rebuilt

    def acknowledge_authority(self, file_id: str) -> None:
        if file_id in self._by_id:
            self._authority_rebuilt[file_id] = False

    def await_source(self, file_id: str) -> None:
        if file_id in self._authority_rebuilt:
            self._authority_rebuilt[file_id] = True
            if file_id not in self._source_waits:
                self._source_waits[file_id] = object()

    def source_wait_marker(self, file_id: str) -> object | None:
        """Has this attempt already had a turn and lacked a verified source?"""
        return self._source_waits.get(file_id)

    def awaiting_source(self, file_id: str) -> bool:
        return self._authority_rebuilt.get(file_id, False)

    def invalidate_authority(self, file_id: str) -> None:
        self._authority_rebuilt.pop(file_id, None)

    def authority_snapshot(self) -> frozenset[str]:
        return frozenset(self._authority_rebuilt)
