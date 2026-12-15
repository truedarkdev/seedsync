"""Scanner spellings used as evidence for transfer and placement decisions."""

from system import SystemFile


class AmbiguousScanName(Exception):
    """The displayed name does not identify a unique path on disk."""


def exact_name(node: SystemFile) -> bool:
    # Old snapshots did not distinguish a literal U+FFFD from a decoding replacement.
    return "\ufffd" not in node.name or getattr(node, "name_lossy", None) is False


def child_index(parent: SystemFile) -> dict[str, SystemFile | None]:
    """Keep ambiguous keys present so that callers cannot infer absence."""
    result = {}
    for child in parent.iter_children():
        name = child.name
        result[name] = child if name not in result and exact_name(child) else None
    return result


def lookup_child(parent: SystemFile, name: str) -> SystemFile | None:
    """Return None only for a proven absence. Avoid indexing siblings for a single lookup."""
    found = None
    for child in parent.iter_children():
        if child.name == name:
            if found is not None or not exact_name(child):
                raise AmbiguousScanName
            found = child
    return found
