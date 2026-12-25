"""Identify synthetic folder counters contradicted by a current, adopted Final scan."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Set
from typing import TYPE_CHECKING

from model import ModelFile

from .effective_local_source import has_staging_descendant
from .final_leaf_inventory import children_by_identity, exact_scan_name
from .scan.access import ScanAccess

if TYPE_CHECKING:
    from model import Model
    from system import SystemFile
    from .pending_completion import PendingCompletions
    from .pending_completion_floor import PendingCompletionProgress
    from .scan import ScannerResult
    from .transfer_update import TransferRows


def _missing_leaves(remote: SystemFile, local: SystemFile | None, path: str) -> Iterator[str]:
    """Compare only this folder. Extra Final files cannot compensate for a missing leaf."""
    if not exact_scan_name(remote) or remote.scan_incomplete:
        return
    if local is not None and (not local.is_dir or not exact_scan_name(local)
                              or local.name != remote.name or local.scan_incomplete):
        return
    observed = children_by_identity(local) if local is not None else {}
    for name, leaf in children_by_identity(remote).items():
        if leaf is None or not exact_scan_name(leaf) or leaf.scan_incomplete:
            continue
        if name in observed and observed[name] is None:
            continue  # Two entries decode to the same name.
        if leaf.is_dir:
            yield from _missing_leaves(leaf, observed.get(name), f"{path}/{name}")
        elif name not in observed:
            yield f"{path}/{name}"


def contradicted_floors(
        local: ScannerResult, rows: TransferRows, scans: ScanAccess, model: Model,
        pending: PendingCompletions, progress: PendingCompletionProgress,
        published: Set[str], current: Callable[[str, str], object | None],
) -> Iterator[str]:
    """Yield only unowned full counters with an exact previously published child now absent."""
    if not published or local.change is None or not rows.intake.healthy:
        return
    builder = scans.evidence().builder
    if builder is None:
        return
    for key in pending.snapshot().file_ids:
        floor = progress.record(key)
        if (not floor.counters or floor.counters[0] != 100 or floor.has_floor_identity
                or floor.overlay_sourced or floor.publication is not None or rows.raw_index.get(key)):
            continue
        row = model.published_file(key)
        if (not isinstance(row, ModelFile) or not row.is_dir or not row.path_pair_id or not row.remote_size
                or row.state not in (ModelFile.State.DOWNLOADED, ModelFile.State.DEFAULT)
                or row.remote_size != floor.counters[1] or row.current_child_active or row.explicitly_stopped
                or (row.path_pair_id, row.name) not in local.change.touched
                or scans.awaiting_local_scan(row) or not scans.ready(row)):
            continue
        proof = scans.proof(row, allow_reconciled=True)
        remote = builder.get_remote_source_root(key)
        if (proof is None or proof[1:] != (local.session_token, local.generation)
                or has_staging_descendant(proof[0]) or remote is None or not remote.is_dir
                or remote.name != row.name or remote.size != row.remote_size):
            continue
        for path in _missing_leaves(remote, proof[0], row.name):
            child = ModelFile.build_file_id(path, row.path_pair_id)
            if child in published and not rows.raw_index.get(child) and current(child, row.path_pair_id) is not None:
                yield key
                break
