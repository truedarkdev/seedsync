"""Retain display credit for saved-folder dispatches until their exact job advances."""

from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass, replace
from typing import Optional

from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from .model_row_projection import completion_file_path
from .transfer_retention import read_transfer_state


@dataclass(frozen=True)
class StartupFolderProgress:
    source: SystemFile
    fingerprint: str
    stage_bytes: int
    queued_final_bytes: int = 0
    counted_stage_bytes: int = 0
    job_id: Optional[int] = None
    positive_counter_seen: bool = False
    accepted_successor: Optional[SystemFile] = None

    def matches_source(self, source: Optional[SystemFile]) -> bool:
        return source is not None and (source is self.source or source is self.accepted_successor)



class StartupFolderProgresses:
    def __init__(self) -> None:
        self.entries: dict[str, StartupFolderProgress] = {}

    def install(
            self, file_id: str, source: SystemFile, fingerprint: str, stage_bytes: int, *, queued_final_bytes: int,
            current: SystemFile | None, stopped: bool, counted_stage_bytes: int = 0,
    ) -> bool:
        """Retain display-only bytes from the verified saved-folder dispatch."""
        if stage_bytes + queued_final_bytes > 0 and current is source and not stopped:
            self.entries[file_id] = StartupFolderProgress(
                source, fingerprint, stage_bytes, queued_final_bytes, counted_stage_bytes,
            )
            return True
        return False

    def has_final_bytes(self) -> bool:
        return any(progress.queued_final_bytes for progress in self.entries.values())

    def revoke_final_bytes(self, changed_roots: set[tuple[Optional[str], str]]) -> set[str]:
        revoked = set()
        for file_id, progress in self.entries.items():
            if progress.queued_final_bytes and (progress.source.path_pair_id, progress.source.name) in changed_roots:
                self.entries[file_id] = replace(progress, queued_final_bytes=0)
                revoked.add(file_id)
        return revoked

    def rebind(
            self, accepted_root: Callable[[Optional[str], str], Optional[tuple[SystemFile, str]]],
            current_for: Callable[[str], SystemFile | None],
    ) -> list[str]:
        gone: list[str] = []
        for file_id, progress in tuple(self.entries.items()):
            receipt = accepted_root(completion_file_path(file_id)[1], progress.source.name)
            if receipt is None:
                continue
            source, fingerprint = receipt
            if fingerprint != progress.fingerprint:
                del self.entries[file_id]
                gone.append(file_id)
                continue
            current = current_for(file_id)
            if progress.matches_source(current):
                self.entries[file_id] = replace(
                    progress, source=current, accepted_successor=source,
                )
        return gone

    def confirm_job(self, file_id: str, status: TransferStatus) -> bool:
        progress = self.entries.get(file_id)
        if progress is not None and progress.job_id is None and status.file_id == file_id and \
                status.type == TransferKind.FOLDER_WORK and status.state == TransferStatus.State.RUNNING:
            self.entries[file_id] = replace(progress, job_id=status.id)
            return True
        return False

    def discard(self, file_id: str) -> bool:
        return self.entries.pop(file_id, None) is not None

    def observe_jobs(self, statuses: Mapping[str, TransferStatus], ambiguous: Set[str]) -> tuple[list[str], set[str]]:
        gone: list[str] = []
        retired_recent: set[str] = set()
        for file_id, progress in tuple(self.entries.items()):
            status = statuses.get(file_id)
            if file_id in ambiguous or (
                    progress.job_id is not None and (status is None or status.state != TransferStatus.State.RUNNING)) or (
                    status is not None and status.type != TransferKind.FOLDER_WORK):
                del self.entries[file_id]
                gone.append(file_id)
                continue
            if status is None or progress.job_id is None:
                continue
            raw = read_transfer_state(status.total_transfer_state).size_local
            if progress.job_id != status.id or (raw == 0 and progress.positive_counter_seen):
                del self.entries[file_id]
                gone.append(file_id)
                retired_recent.add(file_id)
            elif not progress.positive_counter_seen and raw is not None and raw > 0:
                self.entries[file_id] = replace(
                    progress, positive_counter_seen=True, queued_final_bytes=0,
                )
        return gone, retired_recent
