"""Root-relative transfer counters and disjoint, scanner-proven byte credit."""

import re
from typing import NamedTuple

from model import ModelFile
from system import SystemFile

from .retained_transfer_progress import _RecentLiveTransferSnapshot, _TransferState, normalize_download_progress


_LEGACY_PUBLICATION_TEMPORARY_NAME = re.compile(r"\.seedsync-publish-[a-z0-9_]{8}")


class SplitRootCounters(NamedTuple):
    transfer: _TransferState
    allows_scan_credit: bool


def _clamp_bytes(size: int, total: int) -> int:
    return max(0, min(size, total))


def percent_of_root(size: int, root_size: int) -> int | None:
    return int(round(size * 100 / root_size)) if root_size > 0 else None


def mirror_reports_subset(reported_total: int | None, root_size: int | None) -> bool:
    return reported_total is not None and root_size is not None and 0 <= reported_total < root_size


def transfer_with_root_bytes(
        transfer: _TransferState, root_size: int | None, size: int, *, keep_percent: bool = False,
) -> _TransferState:
    if root_size is None:
        return transfer._replace(size_local=size)
    size = _clamp_bytes(size, root_size)
    percent = transfer.percent_local if keep_percent else percent_of_root(size, root_size)
    return transfer._replace(size_local=size, size_remote=root_size, percent_local=percent)


def project_split_root_counters(
        transfer: _TransferState, root_size: int | None, matching_snapshot: _RecentLiveTransferSnapshot | None,
        *, mirror: bool, pget: bool,
) -> SplitRootCounters:
    # An intermediate PGET row can refresh rate and ETA without a new counter.
    if pget and transfer.size_local is None and transfer.percent_local is None and \
            matching_snapshot is not None and matching_snapshot.size_local is not None:
        transfer = transfer._replace(
            size_local=matching_snapshot.size_local,
            size_remote=root_size if root_size is not None else matching_snapshot.subset_size_remote,
            percent_local=matching_snapshot.percent_local,
        )
    if root_size is None or transfer.size_remote is None or transfer.size_local is None:
        return SplitRootCounters(transfer, True)

    subset_size = _clamp_bytes(transfer.size_remote, root_size)
    subset_bytes = _clamp_bytes(transfer.size_local, subset_size)
    if subset_bytes == 0:
        return SplitRootCounters(transfer._replace(size_local=0, size_remote=root_size, percent_local=0), True)
    if transfer.size_remote == root_size and (matching_snapshot is None or matching_snapshot.size_local is None):
        return SplitRootCounters(transfer, True)

    previous_floor = None
    if matching_snapshot is not None:
        previous_floor = matching_snapshot.subset_size_local if mirror else matching_snapshot.size_local
    # Only a non-MIRROR selected subset proves that omitted source bytes
    # already belong to this root. MIRROR discovers its work as it runs.
    selected_subset = not mirror and subset_size < root_size
    projected_bytes = root_size - subset_size + subset_bytes if selected_subset else subset_bytes
    return SplitRootCounters(
        transfer_with_root_bytes(
            transfer, root_size, max(projected_bytes, previous_floor or 0),
            keep_percent=transfer.size_remote == root_size and (previous_floor or 0) <= subset_bytes,
        ),
        not selected_subset,
    )


def retain_split_root_live_floor(
        transfer: _TransferState, matching_snapshot: _RecentLiveTransferSnapshot | None, *,
        use_subset_floor: bool, keep_percent_floor: bool,
) -> _TransferState:
    if matching_snapshot is None or transfer.size_local == 0 or (
            transfer.size_local is None and transfer.percent_local is None):
        return transfer
    floor = matching_snapshot.subset_size_local if use_subset_floor else matching_snapshot.size_local
    size = transfer.size_local
    if floor is not None and (size is None or size < floor):
        size = floor
    percent = transfer.percent_local
    normalized = normalize_download_progress(percent)
    percent_floor = matching_snapshot.percent_local
    if keep_percent_floor and percent_floor is not None and (normalized is None or normalized < percent_floor):
        percent = percent_floor
    return transfer._replace(size_local=size, percent_local=percent)


def split_root_stage_checkpoint_limit(
        raw_bytes: int | None, matching_snapshot: _RecentLiveTransferSnapshot | None, *,
        previous_observed: bool, final_bytes: int,
) -> int | None:
    """Return a cap for current Stage credit, or None for a first bootstrap."""
    if raw_bytes == 0 and not previous_observed:
        return None
    if matching_snapshot is None or matching_snapshot.size_local is None:
        return 0
    staged_floor = matching_snapshot.size_local - final_bytes
    subset_floor = matching_snapshot.subset_size_local
    if raw_bytes == 0 and subset_floor == 0 and staged_floor > 0:
        return staged_floor
    if raw_bytes not in (None, 0) and subset_floor is not None and staged_floor > subset_floor:
        return max(0, staged_floor)
    return 0


def add_split_root_scan_credit(
        transfer: _TransferState, root_size: int | None, *,
        final_bytes: int, checkpoint_bytes: int, verified_mirror_subset: bool,
        mirror_stage_floor: int | None = None,
) -> _TransferState:
    # Scan and status both count staged bytes, so use the larger witness once.
    staged_bytes = max(transfer.size_local or 0, checkpoint_bytes)
    if not verified_mirror_subset and final_bytes == 0 and staged_bytes == (transfer.size_local or 0):
        return transfer
    if mirror_stage_floor is None:
        root_bytes = final_bytes + staged_bytes
    else:
        # A whole-root report can already include Final. Only the independent
        # Stage witnesses can be added to Final when calculating the minimum.
        root_bytes = max(staged_bytes, final_bytes + max(mirror_stage_floor, checkpoint_bytes))
    return transfer_with_root_bytes(transfer, root_size, root_bytes, keep_percent=root_size == 0)


def apply_local_only_union_progress(
        rendered: ModelFile, remote: SystemFile | None, scanned_local: SystemFile | None,
) -> None:
    """Project disjoint Final bytes onto remote-present rendered directories."""
    if rendered.is_dir and remote is not None and scanned_local is not None:
        _project_local_only_union(scanned_local, remote, rendered)


def _project_local_only_union(
        local: SystemFile, remote: SystemFile | None, rendered: ModelFile | None,
) -> int:
    eligible = not (local.is_staging or getattr(local, "has_staging_collision", False))
    if not local.is_dir:
        if not eligible or remote is not None or _LEGACY_PUBLICATION_TEMPORARY_NAME.fullmatch(local.name):
            return 0
        return local.size
    if (not eligible and rendered is None) or (remote is not None and not remote.is_dir):
        return 0

    remote_children = {child.name: child for child in remote.iter_children()} if remote is not None else {}
    visible: dict[int, ModelFile] = {}
    local_children = local.iter_children()
    if rendered is not None:
        children = tuple(local_children)
        local_children = iter(children)
        # Visible directories resolve against the last scanner occurrence.
        # The ancestor sum still accounts for every eligible scanner entry.
        local_positions = {child.name: position for position, child in enumerate(children)}
        visible = {
            local_positions[child.name]: child for child in rendered.iter_children()
            if child.is_dir and child.name in remote_children and child.name in local_positions
        }

    total = 0
    for position, local_child in enumerate(local_children):
        rendered_child = visible.get(position)
        if eligible or rendered_child is not None:
            size = _project_local_only_union(local_child, remote_children.get(local_child.name), rendered_child)
            if eligible:
                total += size
    if total and rendered is not None and rendered.remote_has_transferable_content:
        rendered.display_size_total = (rendered.remote_size or 0) + total
        rendered.display_transferred_size = min(
            (rendered.transferred_size or 0) + total, rendered.display_size_total,
        )
    return total
