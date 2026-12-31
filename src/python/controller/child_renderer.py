"""Render descendant rows from one selected root and its admitted transfers."""

from collections.abc import Callable, Mapping, Set
from dataclasses import replace
from typing import NamedTuple, Optional

from model.transfer import TransferKind, TransferStatus
from model import ModelFile
from system import SystemFile

from .child_source_plan import ChildSourcePlan
from .child_transfer_projection import (
    RootChildTransferIndex, canonical_child_status_eligible, select_child_live_status, select_child_rendering,
)
from .directory_transfer_credit import DirectoryTransferRollup
from .file_state_policy import LeafCompletion, has_authoritative_root_bytes, is_authoritative_local_file
from .final_leaf_inventory import exact_scan_name, final_mtime_category
from .input_arbitration_witness import InputArbitrationWitness, RootInputWitness
from .lftp_status_intake import PendingMeasurement
from .model_row_projection import _RenderedTransfer, apply_path_pair_metadata, fill_model_file, is_stoppable_model_file
from .recent_transfer_evidence import RecentTransferReuse, snapshot_root_aliases
from .retained_transfer_progress import (
    LiveTransferObservation, MirrorCheckpoint, SourceVersion, _RecentLiveTransferSnapshot, _TransferState,
)
from .split_root_progress import project_transfer
from .transfer_retention import StopSource, TransferRetention, read_transfer_state, resolve_transfer_root_id


def _contradicts_final_marker(remote: SystemFile | None, local: SystemFile | None) -> bool:
    """Only opposing metadata from two observed regular leaves refutes a move."""
    if (remote is None or local is None or remote.is_dir or local.is_dir
            or remote.scan_incomplete or local.scan_incomplete or local.status_sidecar_ready
            or not is_authoritative_local_file(local) or not exact_scan_name(remote) or not exact_scan_name(local)):
        return False
    return (remote.size != local.size
            or final_mtime_category(remote.mtime_ns, local.mtime_ns) == "raw_mismatch")


class ChildMarkers(NamedTuple):
    stopped: Set[str]
    downloaded: Set[str] | None
    finalized: Set[str]


class ChildArbitration(NamedTuple):
    row: ModelFile
    file_id: str
    remote: SystemFile | None
    local: SystemFile | None
    canonical_status: TransferStatus | None
    live_status: TransferStatus | None
    transfer: _TransferState | None
    source: str


ChildObserver = Callable[[ChildArbitration], bool]


class RenderedChildren(NamedTuple):
    completion: LeafCompletion
    inherited_remote_queued_count: int | None
    seen_file_ids: set[str]


class ChildTransfers:
    def __init__(
            self, statuses: Mapping[str, TransferStatus], is_stopped: StopSource,
            retention: TransferRetention,
            checkpoint_bytes: Callable[[str, SystemFile | None, SystemFile | None, _TransferState], int],
            timestamps: Mapping[str, float],
            promote_live: Callable[[str, str, _RecentLiveTransferSnapshot, _TransferState | None], None],
    ) -> None:
        self.statuses = statuses
        self.is_stopped = is_stopped
        self.retention = retention
        self.checkpoint_bytes = checkpoint_bytes
        self.timestamps = timestamps
        self.promote_live = promote_live

    def recent(
            self, file_id: str, remote: SystemFile | None, local: SystemFile | None,
            root_remote: SystemFile | None, root_local: SystemFile | None, *,
            child_root_scope: tuple[str, tuple[str, ...]],
    ) -> RecentTransferReuse | None:
        if not self.retention.recent.has_candidate(file_id, child_root_scope[1]):
            return None
        return self.retention.recent_transfer(
            file_id, remote, local, root_remote, root_local,
            statuses=self.statuses, is_stopped=self.is_stopped, child_root_scope=child_root_scope,
        )

    def omitted_bytes(
            self, file_id: str, status: TransferStatus | None, remote: SystemFile | None, total: int | None,
            source: tuple[SystemFile | None, SystemFile | None] | None,
    ) -> int | None:
        """A missing child row is not a new measurement or evidence of completion."""
        previous = self.retention.recent.get(file_id)
        if previous is None or previous.mirror_display_source is None:
            return None
        size = previous.size_local
        if (source is not None and all(a is b for a, b in zip(source, previous.mirror_display_source, strict=True))
                and status is not None and not isinstance(status, PendingMeasurement)
                and status.type is TransferKind.FOLDER_WORK and status.state is TransferStatus.State.RUNNING
                and previous.root_file_id == status.file_id and previous.lftp_job_id == status.id
                and previous.lftp_job_type == status.type.value and previous.stage_checkpoint is None
                and not self.retention.revoked_identity(status.file_id, status.id, status.type)
                and not self.retention.revoked_identity(file_id, status.id, status.type)
                and remote is not None and not remote.is_dir and not remote.scan_incomplete and exact_scan_name(remote)
                and type(remote.mtime_ns) is int and previous.source == SourceVersion.of(remote)
                and type(size) is int and 0 < size < remote.size
                and previous.measurement is not None and previous.measurement.size_local == size
                and previous.measurement.size_remote == remote.size):
            progress = status.total_transfer_state
            if (progress is not None and type(progress.size_local) is int
                    and type(total) is int and progress.size_remote == total and size <= progress.size_local <= total):
                return size
        self.retention.recent[file_id] = replace(previous, mirror_display_source=None)
        return None

    def mirror_handoff_bytes(
            self, file_id: str, status: TransferStatus | None, remote: SystemFile | None, local: SystemFile | None,
            selected: SystemFile | None,
    ) -> int | None:
        """A child can leave a running mirror before Active reads its last checkpoint."""
        snapshot = self.retention.recent.get(file_id)
        if snapshot is None or snapshot.stage_checkpoint is None:
            return None
        stage = snapshot.stage_checkpoint
        witness, checkpoint, prior_selected = stage.witness, stage.active_bytes, stage.selected_bytes
        if stage.disputed:
            return None
        selected_bytes = MirrorCheckpoint.selected_count(selected)
        size = snapshot.size_local
        current = local.active_stat_witness if local is not None else None
        if (status is not None and not isinstance(status, PendingMeasurement)
                and status.type == TransferKind.FOLDER_WORK and status.state == TransferStatus.State.RUNNING
                and snapshot.root_file_id == status.file_id and snapshot.lftp_job_id == status.id
                and snapshot.lftp_job_type == status.type.value
                and not self.retention.revoked_identity(status.file_id, status.id, status.type)
                and not self.retention.revoked_identity(file_id, status.id, status.type)
                and remote is not None and local is not None and snapshot.source == SourceVersion.of(remote)
                and stage.accepts_selection(selected)
                and stage.owns(local) and local.is_staging and not local.has_staging_collision
                and not local.scan_incomplete and not remote.scan_incomplete and exact_scan_name(local)
                and exact_scan_name(remote) and remote.name == local.name and not local.is_dir and not remote.is_dir
                and size is not None and 0 < size < remote.size and 0 <= checkpoint <= remote.size
                and snapshot.measurement is not None and snapshot.measurement.size_local == size
                and snapshot.measurement.size_remote == remote.size):
            if local.status_sidecar_ready:
                if local.status_sidecar_coverage == (local.size, remote.size) and checkpoint <= local.size:
                    if local.size > checkpoint or selected_bytes != prior_selected:
                        self.retention.recent[file_id] = replace(
                            snapshot, stage_checkpoint=MirrorCheckpoint.bind(witness, local.size, selected),
                        )
                    return max(size, local.size)
            elif local.size == remote.size and final_mtime_category(remote.mtime_ns, local.mtime_ns) in (
                    "exact", "portable_second_match"):
                if current != witness or selected_bytes != prior_selected:
                    self.retention.recent[file_id] = replace(
                        snapshot, stage_checkpoint=MirrorCheckpoint.bind(current, checkpoint, selected),
                    )
                return max(size, checkpoint)
        # Keep the rejection until a fresh measurement can bind both
        # observations again. Dropping it would revive the old subset floor.
        self.retention.recent[file_id] = replace(snapshot, stage_checkpoint=snapshot.stage_checkpoint._replace(disputed=True))
        return None

    @staticmethod
    def _rebinds_checkpoint(
            stage: SystemFile, selected: int | None, measured: _TransferState,
            previous: _RecentLiveTransferSnapshot | None, total: int,
    ) -> bool:
        # A mirror may still write its old open inode after pathname
        # replacement. Neither matching scans nor a later byte count can
        # transfer that job's measurement to the new inode.
        if previous is None or previous.stage_checkpoint is None or not previous.stage_checkpoint.owns(stage):
            return False
        active = stage.size
        # Agreement between two reset scans alone cannot validate a repeated
        # pre-reset sample. Require agreement with the new baseline or
        # progress from a positive count that both scans have reached.
        size = measured.size_local
        if selected != active or measured.size_remote != total or size is None or not active <= size <= total:
            return False
        prior = previous.measurement
        before = prior.size_local if prior is not None else None
        return size == active or (before is not None and 0 < before <= active < size)

    def write_row(
            self, row: ModelFile, remote: SystemFile | None, local: SystemFile | None,
            transfer: _TransferState | None, *, live_observation: LiveTransferObservation | None,
            file_id: str, remote_has_content: bool, mirror_stage: SystemFile | None = None,
            reset_checkpoint: bool = False,
            display_source: tuple[SystemFile | None, SystemFile | None] | None = None,
    ) -> _RenderedTransfer:
        if transfer is not None and live_observation is not None:
            checkpoint = None
            if reset_checkpoint:
                # A missing Active scan must not erase the rejection and
                # revive the old subset floor on the next measurement.
                prior = self.retention.recent.get(file_id)
                if prior is not None and prior.stage_checkpoint is not None:
                    checkpoint = prior.stage_checkpoint._replace(disputed=True)
            if mirror_stage is not None and remote is not None and type(remote.mtime_ns) is int:
                if mirror_stage.status_sidecar_ready:
                    selected = MirrorCheckpoint.selected_count(local)
                    if not reset_checkpoint or self._rebinds_checkpoint(
                            mirror_stage, selected, live_observation.raw, prior, remote.size,
                    ):
                        checkpoint = MirrorCheckpoint.bind(mirror_stage.active_stat_witness, mirror_stage.size, local,
                                                           active=mirror_stage)
                elif (transfer.size_local and self.mirror_handoff_bytes(
                        file_id, live_observation.status, remote, mirror_stage, local,
                ) is not None):
                    # A final measured row can arrive after the sidecar left.
                    # Preserve the already verified association with that inode.
                    checkpoint = self.retention.recent[file_id].stage_checkpoint
            snapshot = self.retention.recent.record(
                file_id, live_observation.file_id, transfer, live_observation.raw,
                live_observation.status.id, live_observation.status.type.value,
                self.retention.revoked, merge_matching_subset_floor=not reset_checkpoint, resolve_root_alias=False,
                source=SourceVersion.of(remote) if remote is not None else None, stage_checkpoint=checkpoint,
            )
            if snapshot is not None:
                if (display_source is not None and checkpoint is None
                        and live_observation.raw.size_local == snapshot.size_local):
                    snapshot = replace(snapshot, mirror_display_source=display_source)
                    self.retention.recent[file_id] = snapshot
                self.promote_live(file_id, live_observation.file_id, snapshot, live_observation.raw)
        return fill_model_file(row, remote, local, transfer, remote_has_content=remote_has_content,
                               downloaded_timestamp=self.timestamps.get(file_id))


class ChildRenderer:
    def __init__(self, markers: ChildMarkers, transfers: ChildTransfers) -> None:
        self.markers = markers
        self.transfers = transfers
        self.settled_rows = 0

    def render(
        self,
        root_model_file: ModelFile,
        sources: ChildSourcePlan,
        status: Optional[TransferStatus],
        root_owns_counter: bool,
        *, root_file_id: str,
        settled: tuple[ModelFile, set[str]] | None = None,
        input_witness: InputArbitrationWitness | None = None,
        root_witness: RootInputWitness | None = None,
        check_stage_bytes: bool = False,
        observer: ChildObserver | None = None,
    ) -> RenderedChildren:
        remote, local = sources.remote, sources.local
        if (settled is not None and (remote is None or root_model_file.complete_local_coverage) and status is None
                and not root_owns_counter and not check_stage_bytes
                and root_model_file.state == ModelFile.State.DEFAULT):
            children = _settled_children(root_model_file, settled, sources, input_witness, root_witness, observer)
            if remote is not None:
                self.settled_rows += len(children.seen_file_ids)
            return children
        input_credit = root_witness.credit if root_witness is not None else None
        directory_rollup = None
        directory_rows: list[ModelFile] = []
        omitted_input_leaves = 0
        inherited_remote_queued_child_count = 0
        seen_file_ids: set[str] = set()
        downloaded_files = self.markers.downloaded
        pair_id, pair_name = root_model_file.path_pair_id, root_model_file.path_pair_name
        root_transfers = None
        root_has_status = status is not None
        recent_child_scope: tuple[str, tuple[str, ...]] | None = None
        root_active = root_model_file.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)
        check_rendered_completion = root_model_file.state == ModelFile.State.DEFAULT and remote is not None
        remote_leaves_downloaded = None
        stage_leaf_bytes_complete = True if check_stage_bytes else None
        if (remote or local) and status is not None and status.state == TransferStatus.State.RUNNING and \
                not self.transfers.is_stopped(status.file_id, remote, local, status):
            root_transfers = RootChildTransferIndex(status)
        parent_index = -1
        for child in sources:
            if directory_rollup is None:
                directory_rollup = DirectoryTransferRollup(root_owns_counter=root_owns_counter)
                directory_rows.append(root_model_file)
            _directory_index = child.parent_index
            if _directory_index != parent_index:
                parent_index = _directory_index
                parent = directory_rows[parent_index]
                verified_unique = parent.child_count == 0 and child.plain_sibling_names
            _remote_child, _local_child, _is_dir = child.remote, child.local, child.is_dir
            _child_file_id, _child_full_path = child.file_id, child.full_path
            _ancestor_has_staging_collision = child.ancestor_collision
            _child_model_file = ModelFile(child.name, _is_dir)
            apply_path_pair_metadata(_child_model_file, pair_id, pair_name)
            parent.add_child(_child_model_file, _verified_unique=verified_unique)
            seen_file_ids.add(_child_file_id)
            _child_is_stopped = _child_file_id in self.markers.stopped
            _child_model_file.explicitly_stopped = _child_is_stopped
            finalized = _child_file_id in self.markers.finalized
            replaced = finalized and not _ancestor_has_staging_collision and _contradicts_final_marker(
                _remote_child, _local_child,
            )
            if replaced:
                # The earlier size-only coverage walk includes this leaf.
                ancestor: ModelFile | None = parent
                while ancestor is not None:
                    ancestor.complete_local_coverage = False
                    ancestor = ancestor.parent
            _child_model_file.complete_local_coverage = not replaced and not _ancestor_has_staging_collision and \
                sources.covers_remote(_remote_child, _local_child)

            _child_status = self.transfers.statuses.get(_child_file_id)
            canonical = None
            if not _child_is_stopped and _child_status is not None and \
                    canonical_child_status_eligible(_child_status, root_has_status=root_has_status) and \
                    not self.transfers.is_stopped(_child_status.file_id, remote, local, _child_status):
                canonical = _child_status
            live = select_child_live_status(
                canonical, root_transfers if not _child_is_stopped else None, _child_full_path,
            )
            _child_live_status = live.status
            observation = None
            if live.has_current_transfer:
                assert _child_live_status is not None
                observation = LiveTransferObservation(
                    _child_live_status, _child_live_status.file_id, read_transfer_state(live.raw_transfer),
                )
            _child_current_transfer_state = observation.raw if observation is not None else None
            _child_recent_transfer_state = None
            if (_child_current_transfer_state is None and not root_has_status and _child_status is None
                    and self.transfers.retention.recent):
                # The root names are fixed for the traversal. The store
                # itself can change as individual children promote snapshots.
                if recent_child_scope is None:
                    snapshot_root_id = resolve_transfer_root_id(_child_file_id, remote, local)
                    recent_child_scope = (snapshot_root_id, tuple(snapshot_root_aliases(snapshot_root_id)))
                recent_child = self.transfers.recent(
                    _child_file_id, _remote_child, _local_child, remote, local, child_root_scope=recent_child_scope,
                )
                if recent_child is not None:
                    _child_recent_transfer_state = recent_child.transfer
            rendering = select_child_rendering(
                live, recent=_child_recent_transfer_state is not None, is_dir=_is_dir,
                local_complete=(
                    not replaced and _remote_child is not None and _local_child is not None and
                    is_authoritative_local_file(_local_child) and _local_child.size >= _remote_child.size
                ),
                remote_present=_remote_child is not None, root_active=root_active,
                root_has_status=root_has_status, explicitly_stopped=_child_is_stopped,
            )
            _child_model_file.state = rendering.state
            _child_arbitration_source = rendering.source

            # A selected Local root or merged copy can lack Active's inode
            # identity. Keep it as the display source and bind only progress
            # evidence to the exact live scanner path.
            mirror_stage = None
            if (root_transfers is not None and _child_status is None and not finalized
                    and status is not None and status.type == TransferKind.FOLDER_WORK
                    and (observation is not None or _child_file_id in self.transfers.retention.recent)):
                mirror_stage = sources.mirror_stage(child)
            reset_checkpoint = False
            if observation is not None and not _ancestor_has_staging_collision and not _is_dir:
                previous = (self.transfers.retention.recent.get(_child_file_id) or
                            self.transfers.retention.stopped.get(_child_file_id))
                if (observation.status.type == TransferKind.FOLDER_WORK and previous is not None
                        and previous.root_file_id == observation.file_id
                        and previous.lftp_job_id == observation.status.id
                        and previous.lftp_job_type == observation.status.type.value
                        and previous.stage_checkpoint is not None
                        and previous.stage_checkpoint.regressed(mirror_stage, _local_child)):
                    # A fresh measurement still counts. Neither a retained
                    # subset floor nor a lagging scan may inflate it.
                    reset_checkpoint = True
                    previous = None
                _child_current_transfer_state = project_transfer(
                    observation.raw, _remote_child, _local_child, previous,
                    observation.status.id, observation.status.type,
                    self.transfers.checkpoint_bytes(_child_file_id, _remote_child, _local_child, observation.raw),
                )
            display_source = None
            if (root_transfers is not None and status is not None and status.type is TransferKind.FOLDER_WORK
                    and root_owns_counter and not isinstance(status, PendingMeasurement)
                    and _child_status is None and not _is_dir and not _child_is_stopped and not finalized
                    and not _ancestor_has_staging_collision and remote is not None and not remote.scan_incomplete
                    and (observation is not None or _child_file_id in self.transfers.retention.recent)):
                display_source = sources.mirror_display_source(root_file_id, child, mirror_stage)
            transfer = self.transfers.write_row(
                _child_model_file,
                _remote_child,
                _local_child,
                _child_current_transfer_state or _child_recent_transfer_state,
                live_observation=observation,
                file_id=_child_file_id,
                remote_has_content=sources.has_remote_content(_remote_child), mirror_stage=mirror_stage,
                reset_checkpoint=reset_checkpoint, display_source=display_source,
            )
            if observation is None and _child_file_id in self.transfers.retention.recent:
                # The root already owns the aggregate. Keep the prior child
                # count out of coverage, directory credit and action decisions.
                omitted = rendering.source == "queued_by_root_state"
                held = self.transfers.omitted_bytes(
                    _child_file_id, status if omitted else None, _remote_child, root_model_file.remote_size, display_source,
                )
                if held is not None:
                    _child_model_file.transferred_size = held
            # Select one display count before the existing directory barriers.
            # A retired counter cannot supply speed, ETA or completion proof.
            # The last verification row may have an offset but no measured bytes.
            counterless = (rendering.source == "live_status" and observation is not None
                           and observation.raw.size_local is None and observation.raw.percent_local is None)
            if (rendering.source == "queued_by_root_state" or counterless) and self.transfers.retention.recent:
                eligible = (mirror_stage is not None and (not counterless or
                            observation.raw.size_remote in (None, _remote_child.size)))
                retained = self.transfers.mirror_handoff_bytes(
                    _child_file_id, status if eligible else None, _remote_child, mirror_stage, _local_child,
                )
                if retained is not None and retained > (_child_model_file.transferred_size or 0):
                    _child_model_file.transferred_size = retained
                    transfer = _RenderedTransfer(False, retained)
            if transfer.leaf_bytes is not None:
                reaches_root = directory_rollup.credit_leaf(_directory_index, transfer.leaf_bytes)
                if input_credit is not None and reaches_root:
                    input_credit.descendant(
                        root_file_id, transfer.leaf_bytes, transfer.owns_counter, root_owns_counter,
                    )
            # A successful child finalization persists an exact child
            # identity before its staging entry is retired.  The raw
            # child view can subsequently contain only the active
            # sibling tree, so preserve that completed leaf's lifecycle
            # presentation without promoting its parent directory.
            _child_model_file.final_move_succeeded = finalized and not replaced
            if not replaced and not _child_model_file.is_dir and \
                    _child_model_file.state == ModelFile.State.DEFAULT and \
                    downloaded_files is not None and _child_file_id in downloaded_files and \
                    (_child_model_file.final_move_succeeded or
                     (has_authoritative_root_bytes(
                          _local_child, _remote_child,
                      ) if _remote_child is not None else
                      is_authoritative_local_file(_local_child))):
                _child_model_file.state = ModelFile.State.DOWNLOADED
            check_downloaded = check_rendered_completion and remote_leaves_downloaded is not False
            if (check_downloaded or stage_leaf_bytes_complete is True) and not _is_dir and \
                    (remote_size := _child_model_file.remote_size) is not None:
                if check_downloaded:
                    remote_leaves_downloaded = _child_model_file.state == ModelFile.State.DOWNLOADED
                if stage_leaf_bytes_complete is True:
                    local_size = _child_model_file.local_size
                    stage_leaf_bytes_complete = local_size is not None and local_size >= remote_size
            _child_model_file.is_stoppable = is_stoppable_model_file(
                _child_model_file,
                _local_child,
                _child_current_transfer_state,
                _child_live_status,
            )
            if input_witness is not None and _remote_child is not None and not _remote_child.is_dir:
                if root_witness is not None and input_witness.has_leaf_slots:
                    # This parent is still rendering its direct children. Their credit is already
                    # known, while contributions from deeper directories have yet to be visited.
                    input_witness.record_leaf(
                        root_witness, _remote_child, _child_model_file,
                        ancestor_bytes=directory_rollup.direct_bytes(_directory_index),
                    )
                else:
                    omitted_input_leaves += 1
            if observer is not None and observer(ChildArbitration(
                _child_model_file, _child_file_id, _remote_child, _local_child, _child_status,
                _child_live_status, _child_current_transfer_state, _child_arbitration_source,
            )):
                inherited_remote_queued_child_count += 1
            if child.descendant_index is not None:
                index = directory_rollup.add_directory(_directory_index, owns_counter=transfer.owns_counter)
                assert index == child.descendant_index
                directory_rows.append(_child_model_file)
        if directory_rollup is not None:
            for directory, amount in zip(directory_rows, directory_rollup.totals()):
                if amount is not None:
                    directory.transferred_size = amount
        if input_witness is not None:
            input_witness.omit_leaves(omitted_input_leaves)
        return RenderedChildren(
            LeafCompletion(remote_leaves_downloaded, stage_leaf_bytes_complete),
            min(inherited_remote_queued_child_count, 2**31 - 1)
            if observer is not None and root_model_file.is_dir else None,
            seen_file_ids,
        )


def _settled_children(
    root: ModelFile, settled: tuple[ModelFile, set[str]], sources: ChildSourcePlan,
    witness: InputArbitrationWitness | None, target: RootInputWitness | None, observer: ChildObserver | None,
) -> RenderedChildren:
    """Reattach a detached, scan-only subtree. Never install a cached root or its completion decision."""
    template, ids = settled
    for row in template.iter_children():
        root.add_child(row, _verified_unique=True)
    root.is_extractable = template.is_extractable
    if sources.remote is None:
        # No Remote leaves, transfer counters or completion evidence can
        # come from this unmarked Local-only projection.
        return RenderedChildren(LeafCompletion(None, None), 0 if observer is not None else None, ids)
    # LocalRender checked both complete trees and all child identities.
    # None are active, stopped or retained, so there is no child transfer
    # arbitration to report. Recount credit from current Remote leaves.
    complete = None
    total = None
    direct = None
    last_parent = None
    for parent, row, remote in sources.settled_leaves(root):
        complete = complete is not False and row.state == ModelFile.State.DOWNLOADED
        if last_parent is not parent:
            last_parent, direct = parent, None
        if row.transferred_size is not None:
            total = (total or 0) + row.transferred_size
            direct = (direct or 0) + row.transferred_size
            if target is not None and target.credit is not None:
                target.credit.descendant(target.file_id, row.transferred_size, False, False)
        if witness is not None:
            if target is not None and witness.has_leaf_slots:
                witness.record_leaf(target, remote, row, ancestor_bytes=direct)
            else:
                witness.omit_leaves(1)
    if total is not None:
        root.transferred_size = total
    return RenderedChildren(
        LeafCompletion(complete, None), 0 if observer is not None else None, ids,
    )
