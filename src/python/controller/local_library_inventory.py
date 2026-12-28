"""Scan-owned Local library counts and per-scope freshness."""

from collections.abc import Iterable, Mapping, Set
from dataclasses import dataclass, replace
from typing import Literal

from system import SystemFile


Scope = str | None
InventoryState = Literal["waiting_for_scan", "scanning", "stale", "up_to_date"]


@dataclass(frozen=True)
class LocalInventory:
    file_count: int | None
    size: int | None
    state: InventoryState

    def with_state(self, state: InventoryState) -> "LocalInventory":
        return self if self.state == state else replace(self, state=state)


def count_regular_files(files: Iterable[SystemFile]) -> tuple[int, int]:
    """Count scan leaves rather than directory aggregate sizes."""
    count = size = 0

    def visit(file: SystemFile) -> None:
        nonlocal count, size
        if file.is_dir:
            for child in file.iter_children():
                visit(child)
        else:
            count += 1
            size += file.size

    for root in files:
        visit(root)
    return count, size


class LocalLibraryInventory:
    """Replace the revision and its copy-on-write values as one snapshot."""

    def __init__(self, initial: dict[Scope, LocalInventory] | None = None):
        self._pending_denials: set[Scope] = set()
        self._snapshot: tuple[int, dict[Scope, LocalInventory]] = (0, dict(initial or {}))

    @property
    def snapshot(self) -> tuple[int, dict[Scope, LocalInventory]]:
        return self._snapshot

    @property
    def revision(self) -> int:
        return self._snapshot[0]

    def get(self, scope: Scope) -> LocalInventory | None:
        value = self._snapshot[1].get(scope)
        # Builder decisions must still see the denial before settlement.
        if scope in self._pending_denials and value is not None:
            return value.with_state("stale")
        return value

    def _replace(self, updated: dict[Scope, LocalInventory]) -> None:
        revision, previous = self._snapshot
        if updated != previous:
            self._snapshot = revision + 1, updated

    def clear(self) -> None:
        self._pending_denials.clear()
        self._replace({})

    def begin_generation(self, enabled: Set[Scope]) -> None:
        self._replace({
            scope: value.with_state("stale" if value.state == "stale" else "scanning")
            for scope, value in self._snapshot[1].items()
            if scope in enabled
        })

    def defer_denial(self, scope: Scope) -> None:
        # Keep the last published value until this turn either admits the
        # exact readable survey or rejects it. No path authority is granted.
        self._pending_denials.add(scope)

    def finish_denials(self) -> None:
        if self._pending_denials:
            denied, self._pending_denials = self._pending_denials, set()
            self.observe(set(), set(), denied, True, set(), None, denied)

    def observe(
            self, scanned: Set[Scope], completed: Set[Scope], unknown: Set[Scope], failed: bool,
            recoverable: Set[Scope], terminal: Set[Scope] | None, access_denied: Set[Scope] = frozenset(),
    ) -> None:
        affected = set(scanned).union(completed, unknown) or {None}
        updated = dict(self._snapshot[1])
        for scope in affected:
            if scope is not None and not isinstance(scope, str):
                continue
            existing = updated.get(scope)
            terminal_failure = scope in terminal if terminal is not None else failed and scope not in recoverable
            if scope in access_denied:
                if scope in self._pending_denials:
                    continue
                state = "stale"
            elif terminal_failure:
                state = "stale" if existing is not None else "waiting_for_scan"
            elif failed and scope in recoverable:
                # A new recoverable result owns a retry. Mere progress during
                # a retry must not clear an outstanding access failure.
                state = "scanning"
            else:
                state = "stale" if existing is not None and existing.state == "stale" else "scanning"
            updated[scope] = existing.with_state(state) if existing is not None else LocalInventory(None, None, state)
        self._replace(updated)

    def complete(self, scopes: Set[Scope], sources: Mapping[Scope, Mapping[str, SystemFile]]) -> None:
        updated = dict(self._snapshot[1])
        for scope in scopes:
            if scope is None or isinstance(scope, str):
                count, size = count_regular_files(sources.get(scope, {}).values())
                updated[scope] = LocalInventory(count, size, "up_to_date")
        self._replace(updated)

    def settle_readable(self, scope: Scope, totals: tuple[int, int] | None) -> None:
        if totals is None:
            # A move or a newer scan owns the refresh. Keep the last verified
            # counts until a later traversal can account for it exactly.
            previous = self._snapshot[1].get(scope)
            value = previous.with_state("scanning") if previous else LocalInventory(None, None, "scanning")
        else:
            value = LocalInventory(*totals, "up_to_date")
        self._replace({**self._snapshot[1], scope: value})
        self._pending_denials.discard(scope)

    def add_regular_file(self, scope: Scope, size: int) -> None:
        current = self._snapshot[1][scope]
        assert current.file_count is not None and current.size is not None
        self._replace({
            **self._snapshot[1],
            scope: LocalInventory(current.file_count + 1, current.size + size, "up_to_date"),
        })
