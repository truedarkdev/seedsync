"""Decide root completion and lifecycle state from already selected inputs."""

from collections.abc import Callable
from enum import Enum, auto
from typing import NamedTuple

from model import ModelError, ModelFile
from system import SystemFile

from .effective_local_source import effective_local_covers_completion, staged_source_covers_completion
from .staging_leaf_proof import verified_complete_transfer_tree


_State = ModelFile.State


class LeafCompletion(NamedTuple):
    downloaded: bool | None
    # None means Stage completion was not admitted. False is evidence of a short leaf.
    stage: bool | None


class RootCompletion(Enum):
    NONE = auto()
    INCOMPLETE_CHILDREN = auto()
    LOCAL = auto()
    FINAL_DURING_DOWNLOAD = auto()
    STAGE_AFTER_STATUS_LOSS = auto()
    SCAN_ONLY_STAGE = auto()
    TRUSTED_SPLIT = auto()

    @property
    def completed(self) -> bool:
        return self not in (RootCompletion.NONE, RootCompletion.INCOMPLETE_CHILDREN)


def is_authoritative_local_file(local: SystemFile | None) -> bool:
    return local is not None and not getattr(local, "is_staging", False) and \
        not getattr(local, "has_staging_collision", False)


def has_authoritative_root_bytes(local: SystemFile | None, remote: SystemFile | None) -> bool:
    return local is not None and remote is not None and is_authoritative_local_file(local) and \
        local.size >= remote.size


def stage_completion_eligible(remote: SystemFile | None, local: SystemFile | None, *,
                              has_status: bool, explicitly_stopped: bool) -> bool:
    return not has_status and not explicitly_stopped and staged_source_covers_completion(remote, local)


def running_completion(
        remote: SystemFile | None, local: SystemFile | None, stage_complete: bool | None,
        has_recent_transfer: Callable[[], bool],
) -> RootCompletion:
    if has_authoritative_root_bytes(local, remote) and effective_local_covers_completion(remote, local):
        return RootCompletion.FINAL_DURING_DOWNLOAD
    if stage_complete is True and has_recent_transfer():
        return RootCompletion.STAGE_AFTER_STATUS_LOSS
    return RootCompletion.NONE


def idle_completion(
        remote: SystemFile | None, local: SystemFile | None, leaves: LeafCompletion, *,
        retained_stop: bool, downloaded_marker: bool,
        verify_split: Callable[[SystemFile, SystemFile], bool],
) -> RootCompletion:
    if remote is not None and not remote.is_dir and not retained_stop and \
            is_authoritative_local_file(local) and effective_local_covers_completion(remote, local):
        return RootCompletion.LOCAL
    # Failed Stage evidence takes precedence over ordinary directory completion.
    if leaves.stage is not None:
        return RootCompletion.SCAN_ONLY_STAGE if leaves.stage else RootCompletion.NONE
    if remote is None:
        if local is not None and not local.is_dir and downloaded_marker and is_authoritative_local_file(local):
            return RootCompletion.LOCAL
    elif remote.is_dir:
        if leaves.downloaded is None or local is None:
            return RootCompletion.INCOMPLETE_CHILDREN
        if verify_split(remote, local):
            return RootCompletion.TRUSTED_SPLIT
        if leaves.downloaded and effective_local_covers_completion(remote, local):
            return RootCompletion.LOCAL
        return RootCompletion.INCOMPLETE_CHILDREN
    return RootCompletion.NONE


class RootCompletionProjection(NamedTuple):
    initial_state: _State
    completion: RootCompletion
    arbitration_source: str | None
    evict_live_transfer: bool

    def mark_pending_placement(self, row: ModelFile, *, staged: bool, independent: bool) -> bool:
        """Publish the pending phase and say whether to retain independent Stage proof."""
        keep_independent = independent and row.state == _State.DEFAULT
        scan_only = (
            self.arbitration_source == "staging_completion_without_live_status"
            and staged and row.state == _State.DOWNLOADED
            and row.complete_local_coverage and not row.final_move_succeeded
        )
        if keep_independent or scan_only:
            row.final_move_pending = True
        return keep_independent


def settle_root_completion(
        row: ModelFile, remote: SystemFile | None, local: SystemFile | None, leaves: LeafCompletion, *,
        has_status: bool, has_retained_transfer: bool, downloaded_marker: bool,
        has_recent_transfer: Callable[[], bool],
) -> RootCompletionProjection:
    """Settle completion against selected scan inputs and the already rendered children."""
    initial = row.state
    completion = RootCompletion.NONE
    if initial == _State.DOWNLOADING:
        completion = running_completion(remote, local, leaves.stage, has_recent_transfer)
    elif initial == _State.DEFAULT:
        completion = idle_completion(
            remote, local, leaves,
            retained_stop=row.explicitly_stopped and has_retained_transfer,
            downloaded_marker=downloaded_marker,
            verify_split=lambda source, candidate: verified_complete_transfer_tree(source, candidate) is not None,
        )
    if completion.completed:
        row.state = _State.DOWNLOADED
    remote_size = row.remote_size
    positive_total = remote_size is not None and remote_size > 0
    evict_live = completion in (RootCompletion.FINAL_DURING_DOWNLOAD, RootCompletion.STAGE_AFTER_STATUS_LOSS)
    if row.state == _State.DOWNLOADED and (positive_total or evict_live or completion is RootCompletion.SCAN_ONLY_STAGE):
        row.transferred_size = remote_size
        row.download_progress = 100 if positive_total else None
        row.downloading_speed = None
        row.eta = None

    if completion is RootCompletion.FINAL_DURING_DOWNLOAD:
        source = "suppressed_by_authoritative_local_completion"
    elif completion is RootCompletion.STAGE_AFTER_STATUS_LOSS:
        source = "suppressed_by_staging_completion_after_live_status_lost"
    elif completion is RootCompletion.SCAN_ONLY_STAGE or (
        completion is RootCompletion.TRUSTED_SPLIT and not has_status and not row.explicitly_stopped
    ):
        source = "staging_completion_without_live_status"
    else:
        source = None
    return RootCompletionProjection(initial, completion, source, evict_live)


def credit_independent_stage_placement(
        row: ModelFile, remote: SystemFile | None, *, staged: bool,
        placement_blocked: bool, verify_stage: Callable[[], bool],
) -> bool:
    """Keep 100% Stage progress visible while independent children await placement."""
    if (placement_blocked or not staged or row.state != _State.DEFAULT or row.explicitly_stopped
            or not row.complete_local_coverage or not row.remote_has_transferable_content
            or remote is None or not remote.is_dir or not verify_stage()):
        return False
    row.transferred_size = remote.size
    row.download_progress = 100
    return True


def rejected_root_promotion(
        initial: _State, completion: RootCompletion, *, explicitly_stopped: bool,
) -> str:
    if explicitly_stopped:
        return "explicit_stop"
    if initial is _State.QUEUED:
        return "queued"
    if completion is RootCompletion.INCOMPLETE_CHILDREN:
        return "child_incomplete"
    if initial is _State.DOWNLOADING:
        return "completion_unproven"
    return "not_eligible"


def persisted_download_state(state: _State, *, local_present: bool, local_unknown: bool,
                             downloaded_marker: bool) -> _State:
    if state is _State.DEFAULT and not local_present and not local_unknown and downloaded_marker:
        return _State.DELETED
    return state


class ExtractWarning(Enum):
    LOCAL_MISSING = auto()
    INCOMPATIBLE_STATE = auto()


def extraction_state(state: _State, *, is_dir: bool, local_present: bool,
                     active_is_dir: bool | None, verified_marker: bool) -> tuple[_State, ExtractWarning | None]:
    if active_is_dir is not None:
        if active_is_dir != is_dir:
            raise ModelError("Mismatch in is_dir between file and extract status")
        if not local_present:
            return state, ExtractWarning.LOCAL_MISSING
        if state in (_State.DEFAULT, _State.DOWNLOADED):
            return _State.EXTRACTING, None
        return state, ExtractWarning.INCOMPATIBLE_STATE
    if state is _State.DOWNLOADED and verified_marker:
        return _State.EXTRACTED, None
    return state, None


_VALIDATION_ELIGIBLE = frozenset({
    _State.DEFAULT, _State.DOWNLOADED, _State.EXTRACTED, _State.VALIDATING, _State.VALIDATED, _State.CORRUPT,
})


def terminal_state(state: _State, validation: _State | None, *,
                   both_sizes_present: bool, move_failed: bool) -> tuple[_State, bool]:
    """Return the state and whether to publish the validation metadata."""
    apply_validation = validation is not None and both_sizes_present and state in _VALIDATION_ELIGIBLE
    if move_failed:
        return _State.MOVE_FAILED, apply_validation
    if apply_validation:
        return validation, True
    return state, False
