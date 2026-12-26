"""Verify a queued native file when its transfer finished between status polls."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Literal

from .scan.access import ScanAccess

if TYPE_CHECKING:
    from .model_builder import ModelBuilder
    from .pending_regular import PendingRegular, RegularAuthority
    from .queue_dispatch_registry import PendingQueueDispatch


FileCheck = Literal["unavailable", "stopped", "source_unknown", "source_changed", "awaiting_probe",
                    "staging_mismatch", "verified"]


def check_unseen_file(
        key: str, dispatch: PendingQueueDispatch, access: ScanAccess | None, builder: ModelBuilder,
        pending: PendingRegular, authority: RegularAuthority, stopped: Callable[[str, str | None], bool],
) -> FileCheck:
    """Require the submitted source and an independent fresh read of both physical paths."""
    pair, name = dispatch.path_pair_id, dispatch.name
    if not pair or not isinstance(access, ScanAccess) or not access.remote_present(pair, name):
        return "unavailable"
    if stopped(name, pair):
        return "stopped"
    if dispatch.requested_source is None:
        return "source_unknown"
    if dispatch.requested_source != builder.get_remote_resume_source_identity(name, pair):
        return "source_changed"
    source = pending.check_queue(key, name, pair, dispatch.operation_sequence, authority)
    if source is None:
        return "awaiting_probe"
    return "verified" if builder.has_verified_pending_regular_source(key, source) is True else "staging_mismatch"
