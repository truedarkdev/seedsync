"""Decide root completion and lifecycle state from already selected inputs."""

from collections.abc import Callable
from enum import Enum, auto
from typing import NamedTuple

from model import ModelError, ModelFile
from system import SystemFile

from .effective_local_source import effective_local_covers_completion, staged_source_covers_completion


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
