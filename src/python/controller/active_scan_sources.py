"""Adopt active scan inputs and classify exact progress-only replacements."""

from collections.abc import Iterable, Mapping, Set
from itertools import zip_longest
from typing import NamedTuple, Optional
import os

from model.transfer import TransferStatus
from model import ModelFile
from system import SystemFile

from .recent_transfer_evidence import RecentTransferEvidence


def _same_sidecar(previous: SystemFile, current: SystemFile) -> bool:
    # Within one declared total, more covered bytes are a counter update.
    if previous.status_sidecar_ready != current.status_sidecar_ready:
        return False
    before, after = previous.status_sidecar_coverage, current.status_sidecar_coverage
    return before is after or (before is not None and after is not None and before[1] == after[1])


def _same_active_observation(previous: SystemFile | None, current: SystemFile | None) -> bool:
    """Active identity changes matter even when ordinary scan metadata compares equal."""
    if previous is current:
        return True
    if (previous is None or current is None or previous.active_stat_witness != current.active_stat_witness
            or not previous.same_entry_metadata(current)):
        return False
    if not previous.has_children:
        return not current.has_children
    for before, after in zip_longest(previous.iter_children(), current.iter_children()):
        if not _same_active_observation(before, after):
            return False
    return True


def _strict_root_match(
        previous: SystemFile, current: SystemFile,
) -> bool:
    """Accept only a root byte-counter change; all tree facts stay exact."""
    return (
        previous.name == current.name and
        previous.name_lossy == current.name_lossy and
        previous.is_dir == current.is_dir and
        previous.timestamp_created == current.timestamp_created and
        previous.timestamp_modified == current.timestamp_modified and
        previous.mtime_ns == current.mtime_ns and
        previous.path_pair_id == current.path_pair_id and
        previous.path_pair_name == current.path_pair_name and
        previous.is_staging == current.is_staging and
        previous.has_staging_collision == current.has_staging_collision and
        _same_sidecar(previous, current) and
        list(previous.iter_children()) == list(current.iter_children())
    )

def _same_tree_structure(
        previous: SystemFile, current: SystemFile,
) -> bool:
    if not (
        previous.active_stat_witness == current.active_stat_witness and
        previous.name == current.name and
        previous.name_lossy == current.name_lossy and
        previous.is_dir == current.is_dir and
        previous.timestamp_created == current.timestamp_created and
        previous.path_pair_id == current.path_pair_id and previous.path_pair_name == current.path_pair_name and
        previous.is_staging == current.is_staging and
        previous.has_staging_collision == current.has_staging_collision and
        _same_sidecar(previous, current)
    ):
        return False

    previous_children = tuple(previous.iter_children())
    current_children = tuple(current.iter_children())
    return len(previous_children) == len(current_children) and all(
        _same_tree_structure(
            previous_child, current_child,
        )
        for previous_child, current_child in zip(previous_children, current_children)
    )

def _has_counter_change(
        previous: SystemFile, current: SystemFile,
) -> bool:
    if previous.size != current.size or \
            previous.timestamp_modified != current.timestamp_modified or \
            previous.mtime_ns != current.mtime_ns:
        return True
    previous_children = tuple(previous.iter_children())
    current_children = tuple(current.iter_children())
    if len(previous_children) != len(current_children):
        return False
    return any(
        previous_child.size != current_child.size or
        previous_child.timestamp_modified != current_child.timestamp_modified or
        previous_child.mtime_ns != current_child.mtime_ns or
        _has_counter_change(
            previous_child, current_child,
        )
        for previous_child, current_child in zip(previous_children, current_children)
    )

def _tree_difference(
        previous: SystemFile, current: SystemFile,
) -> Optional[str]:
    """Classify a strict active-tree mismatch without exposing a path."""
    if previous.name != current.name or previous.is_dir != current.is_dir:
        return "type"
    if previous.path_pair_id != current.path_pair_id or \
            previous.path_pair_name != current.path_pair_name:
        return "pair"
    if previous.is_staging != current.is_staging or \
            not _same_sidecar(previous, current):
        return "sidecar"
    if previous.has_staging_collision != current.has_staging_collision:
        return "collision"
    if (previous.timestamp_created != current.timestamp_created
            or previous.active_stat_witness != current.active_stat_witness):
        return "metadata"
    previous_children = tuple(previous.iter_children())
    current_children = tuple(current.iter_children())
    if len(previous_children) != len(current_children):
        return "topology"
    for previous_child, current_child in zip(previous_children, current_children):
        difference = _tree_difference(previous_child, current_child)
        if difference is not None:
            return difference
    return None

def _mark_staging(current: SystemFile, previous: SystemFile | None = None) -> bool:
    """Mark every node and check whether just the scan repaint can wait.

    Payload writes can change size, ctime and mtime. A changed identity,
    layout or loss of measured progress must follow ordinary reconciliation.
    This check never replaces the stricter direct publication comparator.
    """
    current.is_staging = True
    if previous is None:
        for child in current.iter_children():
            _mark_staging(child)
        return False
    same = (
        previous.is_staging
        and previous.name == current.name and previous.name_lossy == current.name_lossy
        and previous.path_pair_id == current.path_pair_id and previous.path_pair_name == current.path_pair_name
        and previous.is_dir == current.is_dir and previous.size <= current.size
        and previous.active_stat_witness == current.active_stat_witness
        and previous.has_staging_origin == current.has_staging_origin
        and not (previous.scan_incomplete or current.scan_incomplete
                 or previous.has_staging_collision or current.has_staging_collision)
        and _same_sidecar(previous, current)
        and (previous.status_sidecar_coverage is None or (
            current.status_sidecar_coverage is not None
            and current.status_sidecar_coverage[0] >= previous.status_sidecar_coverage[0]))
    )
    if not current.has_children:
        return same and not previous.has_children
    prior = previous.iter_children() if same else iter(())
    for child in current.iter_children():
        if not _mark_staging(child, next(prior, None) if same else None):
            same = False
    return same and next(prior, None) is None


def collect_active_file_ids(system_file: SystemFile,
                              file_ids: set[str],
                              parent_path: Optional[str] = None,
                              path_pair_id: Optional[str] = None) -> None:
    current_path = system_file.name if parent_path is None else os.path.join(parent_path, system_file.name)
    effective_path_pair_id = system_file.path_pair_id if system_file.path_pair_id is not None else path_pair_id
    file_ids.add(ModelFile.build_file_id(current_path, effective_path_pair_id))
    for child in system_file.iter_children():
        collect_active_file_ids(child, file_ids, current_path, effective_path_pair_id)

class ActiveScanChange(NamedTuple):
    touched: set[str]
    strict_progress: bool
    deferred_roots: set[str]
    direct_failure: str | None


class ActiveScanSources:
    def __init__(self) -> None:
        self.roots: dict[str, SystemFile] = {}
        self.file_ids: set[str] = set()
        self.same_layout = False

    def adopt(self, files: Iterable[SystemFile], statuses: Mapping[str, TransferStatus],
              status_changes: Set[str], *, check_layout: bool = False,
              recent: RecentTransferEvidence | None = None) -> ActiveScanChange | None:
        roots: dict[str, SystemFile] = {}
        file_ids: set[str] = set()
        same_layout = check_layout
        for file in files:
            if file.path_pair_id is None:
                matching_pairs = {status.path_pair_id for status in statuses.values()
                                  if status.name == file.name and status.path_pair_id is not None}
                if len(matching_pairs) == 1:
                    file.path_pair_id = next(iter(matching_pairs))
            key = ModelFile.build_file_id(file.name, file.path_pair_id)
            if not _mark_staging(file, self.roots.get(key) if same_layout else None) or key in roots:
                same_layout = False
            collect_active_file_ids(file, file_ids)
            roots[key] = file
        self.same_layout = same_layout and len(roots) == len(self.roots)
        previous = self.roots
        touched = {key for key in previous.keys() | roots.keys()
                   if not _same_active_observation(previous.get(key), roots.get(key))}
        reset = {key for key, root in roots.items() if previous.get(key) is not root
                 and recent is not None and recent.dispute_fresh_zero(key, root, active=True)}
        if reset:
            self.same_layout = False
            touched.update(reset)
        if not touched:
            return None
        self.roots, self.file_ids = roots, file_ids
        if reset:
            return ActiveScanChange(touched, False, set(), "sidecar")
        if not touched.issubset(status_changes):
            return ActiveScanChange(touched, False, set(), "root_set")
        strict = touched == status_changes
        deferred = set()
        for file_id in touched:
            before, after, status = previous.get(file_id), roots.get(file_id), statuses.get(file_id)
            if before is None or after is None:
                return ActiveScanChange(touched, False, set(), "unknown")
            if status is None or status.file_id != file_id or status.state != TransferStatus.State.RUNNING:
                return ActiveScanChange(touched, False, set(), "status")
            if not _same_tree_structure(before, after):
                return ActiveScanChange(touched, False, set(), _tree_difference(before, after) or "unknown")
            strict = strict and _strict_root_match(before, after)
            if _has_counter_change(before, after):
                deferred.add(file_id)
        return ActiveScanChange(touched, strict, deferred, None)
