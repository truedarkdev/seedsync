"""Choose a Queue route from the resolved model and current admission evidence."""

from __future__ import annotations

from enum import Enum, auto
from typing import Callable

from model import ModelFile


class QueueRoute(Enum):
    ALREADY_ACCEPTED = auto()
    REMOTE_MISSING = auto()
    REMOTE_EMPTY = auto()
    NEEDS_SCAN = auto()
    NESTED_DIRECTORY = auto()
    COLLISION_PREFLIGHT = auto()


def plan_queue(
        file: ModelFile, *, already_active: bool, already_dispatched: bool,
        stop_boundary: bool, retry_after_ambiguity: bool, auto_queue: bool,
        local_root_proven: bool, path_pair_reconciled: Callable[[str | None], bool],
) -> QueueRoute:
    if already_dispatched or (already_active and not stop_boundary and not retry_after_ambiguity):
        return QueueRoute.ALREADY_ACCEPTED
    if file.remote_size is None:
        return QueueRoute.REMOTE_MISSING
    if not file.remote_has_transferable_content:
        return QueueRoute.REMOTE_EMPTY
    if file.is_dir:
        # Manual Queue requires scan authority. AutoQueue has already selected
        # the same model authority within this controller turn.
        if not auto_queue and not path_pair_reconciled(file.path_pair_id) and not local_root_proven:
            return QueueRoute.NEEDS_SCAN
        if file.full_path != file.name:
            return QueueRoute.NESTED_DIRECTORY
    return QueueRoute.COLLISION_PREFLIGHT
