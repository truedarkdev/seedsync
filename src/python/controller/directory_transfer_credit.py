"""Roll up eligible leaf bytes within one rendered root."""

from dataclasses import dataclass


@dataclass(slots=True)
class _Directory:
    parent: int
    owns_counter: bool
    reaches_root: bool
    leaf_bytes: int | None = None


class DirectoryTransferRollup:
    """Record direct leaf credit, then propagate it once per directory edge.

    A directory with its own counter blocks descendant credit from reaching
    either that directory or its parents. Its own counter does not roll up.
    """

    def __init__(self, *, root_owns_counter: bool) -> None:
        self._directories = [_Directory(0, root_owns_counter, reaches_root=True)]

    def add_directory(self, parent: int, *, owns_counter: bool) -> int:
        """Return the new directory index. Parents are registered before children."""
        index = len(self._directories)
        reaches_root = not owns_counter and self._directories[parent].reaches_root
        self._directories.append(_Directory(parent, owns_counter, reaches_root))
        return index

    def credit_leaf(self, directory: int, amount: int) -> bool:
        """Return whether the credit reaches the root, including its own counter barrier."""
        entry = self._directories[directory]
        entry.leaf_bytes = (entry.leaf_bytes or 0) + amount
        return entry.reaches_root

    def direct_bytes(self, directory: int) -> int | None:
        """Return accumulated direct-child credit during breadth-first rendering."""
        entry = self._directories[directory]
        return entry.leaf_bytes if not entry.owns_counter else None

    def totals(self) -> tuple[int | None, ...]:
        """Return one total per directory. None preserves its existing counter."""
        totals = [entry.leaf_bytes for entry in self._directories]
        for index in range(len(totals) - 1, 0, -1):
            entry = self._directories[index]
            amount = totals[index]
            if entry.owns_counter:
                totals[index] = None
            elif amount is not None:
                totals[entry.parent] = (totals[entry.parent] or 0) + amount
        if self._directories[0].owns_counter:
            totals[0] = None
        return tuple(totals)
