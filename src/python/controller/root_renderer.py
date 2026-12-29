"""Render a selected source root and its descendant rows."""

from collections.abc import Callable, Mapping, Set
from typing import NamedTuple
import re

from model.transfer import TransferStatus
from model import ModelFile
from system import SystemFile

from .child_renderer import ChildObserver, ChildRenderer
from . import render_costs
from .child_source_plan import ChildSourcePlan
from .effective_local_source import effective_local_covers_completion
from .file_state_policy import (
    RootCompletionProjection, credit_independent_stage_placement, settle_root_completion, stage_completion_eligible,
)
from .final_leaf_inventory import matches_portable_final_identity
from .input_arbitration_witness import InputArbitrationWitness, RootInputWitness
from .model_row_projection import _RenderedTransfer, apply_path_pair_metadata, estimate_eta, is_stoppable_model_file
from .retained_transfer_progress import LiveTransferObservation
from .root_render_plan import RootRenderInput
from .root_transfer_selection import RootTransferSelection
from .split_root_progress import apply_local_only_union_progress
from .staging_leaf_proof import has_staging_ambiguity_descendant
from .startup_resume import SavedFolderQueueStatus
from .transfer_retention import TransferRetention, read_transfer_state


_RETIREMENT_CLAIM_NAME = re.compile(r"\.seedsync-retire-[0-9a-f]{48}")


class RootLocalFacts(NamedTuple):
    scanned: SystemFile | None
    stopped: bool
    unknown: bool
    child_owned: bool
    move_pending: bool
    downloaded: Set[str] | None
    active: bool
    published: SystemFile | None = None

    def already_placed(self, selected: RootRenderInput) -> bool:
        """Match a committed move to its old Stage scan for presentation only."""
        key, remote, local, status = selected
        # A pair refresh can outlive this file's move. The receipt is bound
        # to its own scan fence and is retired by newer Local evidence.
        final = self.published
        return (final is not None and remote is not None and local is not None and local is self.scanned
                and status is None and not (self.active or self.stopped or self.child_owned)
                and key in (self.downloaded or ()) and not local.is_dir and local.is_staging
                and not (local.has_staging_collision or local.status_sidecar_ready)
                and local.name == final.name == remote.name
                and local.path_pair_id == final.path_pair_id == remote.path_pair_id
                and local.size == final.size and local.mtime_ns == final.mtime_ns
                and matches_portable_final_identity(remote, final))


class RootRenderResult(NamedTuple):
    row: ModelFile
    local_origin: str
    final_mtime: int | None
    retain_independent_stage: bool
    seen_file_ids: set[str]
    hidden_reason: str | None
    transfer: RootTransferSelection
    completion: RootCompletionProjection
    inherited_remote_queued_child_count: int | None
    witness: RootInputWitness | None

    @property
    def arbitration_source(self) -> str:
        return self.completion.arbitration_source or self.transfer.source


class RootRenderer:
    def __init__(self, children: ChildRenderer, active_sources: Mapping[str, SystemFile],
                 retention: TransferRetention, current_source: Callable[[str, SystemFile], bool]) -> None:
        self.children = children
        self.active_sources = active_sources
        self.retention = retention
        self._current_source = current_source
        self._costs = render_costs.current()

    def render(
            self, selected: RootRenderInput, facts: RootLocalFacts,
            choose_transfer: Callable[[RootRenderInput, ModelFile, LiveTransferObservation | None, bool | None],
                                      RootTransferSelection],
            fill_row: Callable[[ModelFile, RootRenderInput, RootTransferSelection, LiveTransferObservation | None, bool],
                               _RenderedTransfer],
            apply_lifecycle: Callable[[ModelFile, SystemFile | None], None],
            verify_stage: Callable[[], bool], *,
            settled_children: tuple[ModelFile, set[str]] | None = None, witness: InputArbitrationWitness | None = None,
            observe_completion: Callable[[ChildSourcePlan, ModelFile, RootCompletionProjection], None] | None = None,
            observe_child: ChildObserver | None = None,
    ) -> RootRenderResult:
        if self._costs is not None:
            self._costs.end_lookup()
        file_id, remote, local, status = selected
        # Child placement can leave only empty Stage directories. After a
        # verified download these cannot stand in for a removed Final payload.
        if (remote is not None and remote.is_dir and remote.size > 0
                and local is not None and local is facts.scanned and status is None
                and not (facts.stopped or facts.active or facts.child_owned or facts.unknown)
                and file_id in (facts.downloaded or ()) and empty_staging_directory_tree(local)):
            local = None
            selected = selected._replace(local=None)
        shape = selected.shape()
        row = ModelFile(shape.name, shape.is_dir)
        row.explicitly_stopped = facts.stopped
        apply_path_pair_metadata(row, shape.pair_id, shape.pair_name)

        root_witness = witness.begin_root(file_id, remote, local) if witness is not None else None
        sources = ChildSourcePlan(remote, local, root_path=shape.name, pair_id=shape.pair_id,
                                  active=self.active_sources, observe_coverage=observe_completion is not None)
        origin, collided = sources.local_origin()
        collision_coverage = None
        if collided:
            observer = witness.split_observer(file_id) if witness is not None else None
            collision_coverage = effective_local_covers_completion(
                remote, local, terminal_collision=True,
                collision_leaf_observer=observer.cached_collision if observer is not None else None,
            )
        row.complete_local_coverage = sources.covers_remote(remote, local)
        if (not collided and local is not None and local.is_dir and local.has_staging_origin is True
                and row.complete_local_coverage
                and not has_staging_ambiguity_descendant(local, candidate_final_provenance=True)):
            origin = "final"

        observation = None
        if status is not None and status.state == TransferStatus.State.RUNNING:
            observation = LiveTransferObservation(status, status.file_id, read_transfer_state(status.total_transfer_state))
        transfer = choose_transfer(selected, row, observation, collision_coverage)
        row.state = transfer.state
        root_credit = fill_row(row, selected, transfer, observation, sources.has_remote_content(remote))
        if root_witness is not None and root_witness.credit is not None:
            root_witness.credit.live = root_credit.owns_counter
            root_witness.credit.root_bytes = row.transferred_size if root_credit.owns_counter else None
        if self._costs is not None and shape.is_dir:
            self._costs.split("folder")
        children = self.children.render(
            row, sources, status, root_credit.owns_counter, root_file_id=file_id,
            settled=settled_children if origin == "final" and transfer.displayed is None else None,
            input_witness=witness, root_witness=root_witness, observer=observe_child,
            check_stage_bytes=stage_completion_eligible(
                remote, local, has_status=status is not None, explicitly_stopped=facts.stopped,
            ),
        )
        if self._costs is not None and shape.is_dir:
            self._costs.children(selected, facts, settled_children, children.seen_file_ids, row.complete_local_coverage)
        estimate_eta(row)
        completion = settle_root_completion(
            row, remote, local, children.completion,
            has_status=status is not None, has_retained_transfer=transfer.retained is not None,
            downloaded_marker=remote is None and row.file_id in (facts.downloaded or ()),
            has_recent_transfer=lambda: self.retention.resolve_recent(file_id, row.file_id)[1] is not None,
        )
        if completion.evict_live_transfer:
            self.retention.discard_completed(file_id, status.file_id if status is not None else row.file_id)
        if observe_completion is not None:
            observe_completion(sources, row, completion)
        independent_placement = credit_independent_stage_placement(
            row, remote, staged=origin == "staging",
            placement_blocked=status is not None or facts.child_owned or facts.move_pending,
            verify_stage=verify_stage,
        )
        if isinstance(status, SavedFolderQueueStatus) and not facts.stopped:
            if transfer.retained is None:
                row.transferred_size = None
                row.download_progress = None
        else:
            apply_local_only_union_progress(row, remote, facts.scanned)
        apply_lifecycle(row, local)
        final_mtime = None
        if (row.state == ModelFile.State.DOWNLOADED and origin == "final"
                and local is not None and type(local.mtime_ns) is int):
            if remote is not None and row.complete_local_coverage and matches_portable_final_identity(remote, local):
                final_mtime = local.mtime_ns
            elif (remote is None and local is facts.scanned and not local.is_dir and status is None
                  and not (facts.stopped or facts.active) and file_id in (facts.downloaded or ())):
                # A remote removal leaves the independently scanned Final.
                # This timestamp can confirm history, never remote coverage.
                final_mtime = local.mtime_ns
        keep_stage = completion.mark_pending_placement(
            row, staged=origin == "staging" and not facts.already_placed(selected), independent=independent_placement,
        )
        row.is_stoppable = is_stoppable_model_file(row, local, transfer.current, status)
        if (row.state == ModelFile.State.QUEUED and status is not None and status.fresh_queue_size is not None
                and status.fresh_queue_size == row.remote_size and facts.scanned is None and not facts.child_owned):
            row.fresh_queue = True
        hidden_reason = self._hidden_reason(row, selected, facts)
        if self._costs is not None:
            self._costs.row(shape.is_dir)
        return RootRenderResult(
            row=row, local_origin=origin, final_mtime=final_mtime, retain_independent_stage=keep_stage,
            seen_file_ids=children.seen_file_ids, hidden_reason=hidden_reason, transfer=transfer, completion=completion,
            inherited_remote_queued_child_count=children.inherited_remote_queued_count, witness=root_witness,
        )

    def _hidden_reason(self, row: ModelFile, selected: RootRenderInput, facts: RootLocalFacts) -> str | None:
        key, remote, local, status = selected
        if status is None and local is None and not row.remote_has_transferable_content:
            return "remote_empty_tree"
        if (remote is None and status is None and local is not None and local is facts.scanned
                and not (facts.stopped or facts.active or facts.child_owned or facts.move_pending)
                and row.state == ModelFile.State.DEFAULT and not row.is_stoppable
                and _RETIREMENT_CLAIM_NAME.fullmatch(local.name) is not None
                and not (local.name_lossy or local.scan_incomplete)
                and empty_staging_directory_tree(local)
                # The pair overlay can still describe the preceding scan at
                # startup. Only exact current root proof can bridge that gap.
                and (not facts.unknown or self._current_source(key, local))):
            return "empty_staging_retirement"
        return None


def empty_staging_directory_tree(local: SystemFile) -> bool:
    if not local.is_staging or local.size != 0:
        return False
    pending = [local]
    while pending:
        entry = pending.pop()
        if not entry.is_dir or not entry.is_staging or entry.has_staging_collision:
            return False
        pending.extend(entry.iter_children())
    return True
