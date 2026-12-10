"""Persisted marker changes shared by automatic and manual placement."""

from __future__ import annotations

from enum import Enum, auto

from .controller_persist import ControllerPersist


class DownloadCompletion(Enum):
    LOCAL = auto()              # No verified staging move
    PLACED = auto()             # Verified Final publication
    ALREADY_PLACED = auto()     # Manual completion with the prior move marker intact


def commit_terminal_markers(
        persist: ControllerPersist, file_id: str, outcome: DownloadCompletion,
) -> bool:
    """Record one terminal result and report whether it inserted Downloaded."""
    if outcome is DownloadCompletion.PLACED:
        persist.final_move_succeeded_file_names.add(file_id)
    elif outcome is DownloadCompletion.LOCAL:
        persist.final_move_succeeded_file_names.discard(file_id)
    if outcome is not DownloadCompletion.LOCAL:
        persist.resume_source_identities.pop(file_id, None)
    inserted = file_id not in persist.downloaded_file_names
    persist.downloaded_file_names.add(file_id)
    return inserted
