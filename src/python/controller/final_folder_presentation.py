"""Retain an already published terminal folder across stale Local input."""

from dataclasses import dataclass
from datetime import datetime
from typing import AbstractSet, Callable, Optional, Protocol

from model import ModelFile
from system import SystemFile

MoveBinding = tuple[object, object, object, object]
MoveFence = tuple[Optional[str], str, int, int]
CurrentMoveBinding = Callable[[str, Optional[str]], Optional[MoveBinding]]


class LocalMoveScans(Protocol):
    @property
    def session_token(self) -> Optional[str]: ...

    def awaits_post_move_scan(self, pair_id: Optional[str], root_name: str, generation: int, token: int) -> bool: ...

    def has_root_move_invalidation(self, path_pair_id: Optional[str], root_name: str) -> bool: ...

    def completed_pair_token(self, pair_id: Optional[str]) -> Optional[tuple[str, int]]: ...


@dataclass(frozen=True, slots=True)
class CompletedFolderMove:
    fence: MoveFence
    binding: MoveBinding


@dataclass(slots=True)
class _HeldFolder:
    remote: SystemFile
    local: Optional[SystemFile]
    remote_size: Optional[int]
    remote_mtime: Optional[datetime]
    session: str
    move: CompletedFolderMove
    withheld: bool = False


def _published_folder_complete(file: object, file_id: str) -> bool:
    return (
        isinstance(file, ModelFile) and file.file_id == file_id and file.parent is None and file.is_dir
        and file.state == ModelFile.State.DOWNLOADED and file.complete_local_coverage
        and file.remote_present and not file.explicitly_stopped
    )


class FinalFolderPresentationHolds:
    """Single-writer presentation state. Scans and placement keep their own authority."""

    def __init__(self) -> None:
        self.__held: dict[str, _HeldFolder] = {}

    def __bool__(self) -> bool:
        return bool(self.__held)

    def __contains__(self, file_id: str) -> bool:
        return file_id in self.__held

    def selected_keys(self, file_ids: AbstractSet[str]) -> set[tuple[Optional[str], str]]:
        return {held.move.fence[:2] for file_id, held in self.__held.items() if file_id in file_ids}

    def record_completed(
        self, file_id: str, published: Optional[ModelFile], remote: Optional[SystemFile],
        local: Optional[SystemFile], move: CompletedFolderMove, scans: LocalMoveScans,
    ) -> None:
        session = scans.session_token
        if (session and scans.awaits_post_move_scan(*move.fence)
                and isinstance(remote, SystemFile) and remote.is_dir
                and published is not None and _published_folder_complete(published, file_id)):
            self.__held[file_id] = _HeldFolder(
                remote, local, published.remote_size, published.remote_modified_timestamp, session, move,
            )

    @staticmethod
    def __current(
        file_id: str, held: _HeldFolder,
        scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding,
    ) -> bool:
        pair_id, root_name, generation, _ = held.move.fence
        if (current_binding(file_id, pair_id) != held.move.binding
                or scans is None or scans.session_token != held.session):
            return False
        if scans.awaits_post_move_scan(*held.move.fence):
            return True
        if not held.withheld or scans.has_root_move_invalidation(pair_id, root_name):
            return False
        # A root-only scan can release the move fence before the old Local
        # source is replaced. A completed post-move pair ends that hold.
        completed = scans.completed_pair_token(pair_id)
        return completed is None or completed[1] <= generation

    def retire(self, scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding) -> bool:
        rebuild = False
        for file_id, held in tuple(self.__held.items()):
            if not self.__current(file_id, held, scans, current_binding):
                del self.__held[file_id]
                rebuild = rebuild or held.withheld
        return rebuild

    def should_keep(
        self, old: ModelFile, candidate: ModelFile, published: Optional[ModelFile],
        remote: Optional[SystemFile], local: Optional[SystemFile], *,
        scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding, explicitly_stopped: bool,
    ) -> bool:
        file_id = candidate.file_id
        held = self.__held.get(file_id)
        if (held is None or candidate.state != ModelFile.State.DEFAULT or not candidate.is_dir
                or candidate.parent is not None or not candidate.remote_present or candidate.complete_local_coverage
                or candidate.explicitly_stopped or explicitly_stopped
                or remote is not held.remote or local is not held.local
                or candidate.remote_size != held.remote_size or candidate.remote_modified_timestamp != held.remote_mtime
                or not _published_folder_complete(old, file_id) or not _published_folder_complete(published, file_id)
                or not self.__current(file_id, held, scans, current_binding)):
            return False
        held.withheld = True
        return True
