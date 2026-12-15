"""Zero-byte local cleanup candidates, partitioned by remote scan authority."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator

from model import ModelDiff, ModelError, ModelFile


def eligible_for_purge(
        file: ModelFile, downloaded: Callable[[str, str | None], bool],
        stopped: Callable[[str, str | None], bool], extracted: set[str],
) -> bool:
    return (not file.is_dir and file.remote_size is None and file.local_size == 0
            and file.state == ModelFile.State.DEFAULT and file.file_id not in extracted
            and not downloaded(file.full_path, file.path_pair_id) and not stopped(file.full_path, file.path_pair_id))


class AutoPurgeCandidates:
    """Hold identities only. Read the current row once when its remote scope is reconciled."""

    def __init__(self) -> None:
        self._pending: dict[str | None, set[str]] = {}

    def __bool__(self) -> bool:
        return bool(self._pending)

    def defer(self, pair: str | None, file_id: str) -> None:
        self._pending.setdefault(pair, set()).add(file_id)

    def pending(self, pair: str | None) -> frozenset[str]:
        return frozenset(self._pending.get(pair, ()))

    def snapshot(self) -> set[str]:
        return {key for group in self._pending.values() for key in group}

    def observe(self, changes: Iterable[ModelDiff], eligible: Callable[[ModelFile], bool]) -> None:
        for change in changes:
            current = getattr(change, "new_file", None)
            old = getattr(change, "old_file", None)
            if self._pending and isinstance(old, ModelFile) and (current is None or old.file_id != current.file_id):
                self._forget(old)
            if change.change in (ModelDiff.Change.ADDED, ModelDiff.Change.UPDATED) and current is not None:
                if eligible(current):
                    self.defer(current.path_pair_id, current.file_id)
                elif self._pending:
                    self._forget(current)

    def _forget(self, file: ModelFile) -> None:
        group = self._pending.get(file.path_pair_id)
        if group is not None:
            group.discard(file.file_id)
            if not group:
                del self._pending[file.path_pair_id]

    def ready(
            self, covered: Iterable[str | None], lookup: Callable[[str], ModelFile],
            eligible: Callable[[ModelFile], bool],
    ) -> Iterator[ModelFile]:
        for pair in covered:
            # Remove before dispatch. A refused command may re-enroll the same
            # identity for the next scan without being consumed on this tick.
            for key in self._pending.pop(pair, ()):
                try:
                    file = lookup(key)
                except ModelError:
                    continue
                if file.file_id == key and file.path_pair_id == pair and eligible(file):
                    yield file
