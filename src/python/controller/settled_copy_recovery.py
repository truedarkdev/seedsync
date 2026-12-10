"""Own verified v2 copy completion from the placement lane through projection."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import errno
from typing import Callable, ContextManager

from model import ModelFile

from . import retirement_journal
from .controller_persist import ControllerPersist
from .move_copy_ownership import MoveCopyAttempt
from .placement_boundary import PlacementFence
from .placement_completion import DownloadCompletion, commit_terminal_markers
from .retirement_journal import PreparedCopyRecovery


@dataclass(frozen=True)
class CopyRecoveryPaths:
    source: str
    final: str
    journal: str
    roots: tuple[str, str]
    context: list


@dataclass(frozen=True)
class CopyRecoverySource:
    job_identity: tuple[int, str] | None
    remote_size: int | None
    remote_modified_at: datetime | None

    def matches(self, file: ModelFile, job_identity: tuple[int, str] | None) -> bool:
        return (file.is_dir and not file.explicitly_stopped and job_identity == self.job_identity
                and file.remote_size == self.remote_size and file.remote_modified_timestamp == self.remote_modified_at)


class SettledCopyRecovery:
    """Commit durable state once, then release the current projection to Controller."""

    def __init__(self) -> None:
        self._ready: dict[str, PlacementFence] = {}
        self._closed = False

    @property
    def projection_due(self) -> bool:
        return bool(self._ready)

    def check(
            self, lane: MoveCopyAttempt, key: tuple[object, ...], paths: CopyRecoveryPaths,
            accept: Callable[[PreparedCopyRecovery], bool],
            install: Callable[[PreparedCopyRecovery, Callable[[], None]], ContextManager[None]],
            layout_is_disjoint: Callable[[], bool],
            publish: Callable[[PreparedCopyRecovery], bool] | None,
    ) -> PreparedCopyRecovery | None:
        if self._closed:
            raise OSError(errno.EAGAIN, "copy recovery is closed", paths.journal)

        def read() -> PreparedCopyRecovery | None:
            proof = retirement_journal.prepare_copy_recovery(
                paths.source, paths.final, paths.journal, paths.context, paths.roots,
                accept, install, layout_is_disjoint, detach_settled_confirmation=publish is not None,
            )
            if proof is None or not proof.detached_confirmation:
                return proof
            assert publish is not None
            verified = proof.confirm_bounded(layout_is_disjoint)
            if verified is None:
                return None
            if not verified:
                raise OSError(errno.EAGAIN, "copy recovery Final changed before publication", paths.final)
            if not publish(proof):
                raise retirement_journal.CopyRecoveryPermitUnavailable(
                    errno.EAGAIN, "copy recovery authority changed", paths.journal,
                )
            return replace(proof, published=True)

        future = lane.check_copy_recovery(key, read)
        if future is None:
            raise OSError(errno.EAGAIN, "copy retirement proof pending", paths.journal)
        try:
            return future.result()
        except retirement_journal.CopyRecoveryPermitUnavailable:
            lane.check_copy_recovery(key, read)
            raise

    def commit(self, persist: ControllerPersist, fence: PlacementFence, completed_at: Callable[[], datetime]) -> bool:
        file_id = fence.child_id
        if self._closed or file_id in persist.final_move_succeeded_file_names:
            return False
        if file_id not in persist.downloaded_timestamps:
            persist.downloaded_timestamps[file_id] = completed_at().timestamp()
        persist.display_progress_floors.pop(file_id, None)
        persist.extracted_file_names.discard(file_id)
        persist.move_failure_counts.pop(file_id, None)
        commit_terminal_markers(persist, file_id, DownloadCompletion.PLACED)
        self._ready[file_id] = fence
        return True

    def take_projection(self, persist: ControllerPersist) -> tuple[PlacementFence, ...]:
        ready, self._ready = self._ready, {}
        return tuple(fence for file_id, fence in ready.items()
                     if fence.is_current() and file_id in persist.final_move_succeeded_file_names)

    def close(self) -> None:
        self._closed = True
        self._ready.clear()
