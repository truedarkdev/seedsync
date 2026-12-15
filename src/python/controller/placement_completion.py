"""Terminal placement markers and verified Final publication receipts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
import os
import stat
from typing import NamedTuple

from common import Constants
from system import SystemFile

from .controller_persist import ControllerPersist
from .placement_manifest import TreeManifest


class MoveBinding(NamedTuple):
    lifecycle_epoch: int | None
    refresh_generation: int | None
    final_root: str | None
    staging_root: str | None


class MoveFence(NamedTuple):
    pair_id: str | None
    name: str
    generation: int
    token: int


@dataclass(frozen=True, slots=True)
class MovePublicationScope:
    fence: MoveFence
    binding: MoveBinding


@dataclass(frozen=True, slots=True)
class FinalPublicationReceipt:
    """Verified Final metadata retained until Local can represent the move."""

    scope: MovePublicationScope
    source: SystemFile
    completed_at: datetime

    @classmethod
    def capture(
        cls, scope: MovePublicationScope, published: object, completed_at: datetime,
        scanner_session: str | None, *, directory: bool, pair_name: str | None,
        manifest: TreeManifest | None, require_pending_regular: bool, pending_regular: object,
    ) -> FinalPublicationReceipt | None:
        if not isinstance(published, os.stat_result) or not scanner_session:
            return None
        if require_pending_regular and (
            not isinstance(pending_regular, SystemFile) or pending_regular.size != published.st_size
            or pending_regular.mtime_ns != published.st_mtime_ns
        ):
            return None
        name = scope.fence.name
        if directory and stat.S_ISDIR(published.st_mode):
            source = _folder_source(name, manifest)
            if source is None:
                return None
        elif not directory and stat.S_ISREG(published.st_mode):
            source = SystemFile(
                name, published.st_size, False,
                time_created=datetime.fromtimestamp(getattr(published, "st_birthtime", published.st_ctime)),
                time_modified=datetime.fromtimestamp(published.st_mtime),
                mtime_ns=published.st_mtime_ns, has_staging_origin=False,
            )
        else:
            return None
        source.path_pair_id = scope.fence.pair_id
        source.path_pair_name = pair_name
        return cls(scope, source, completed_at)


def _folder_source(name: str, manifest: TreeManifest | None) -> SystemFile | None:
    if not manifest or manifest[0][:2] != (".", stat.S_IFDIR):
        return None
    children_by_path: dict[str, list[SystemFile]] = {}
    for relative, kind, _, size, mtime_ns, _ in reversed(manifest):
        if not isinstance(relative, str) or type(size) is not int or type(mtime_ns) is not int:
            return None
        directory = kind == stat.S_IFDIR
        basename = name if relative == "." else os.path.basename(relative)
        if (not directory and kind != stat.S_IFREG) or basename.endswith(
            (".lftp-pget-status", Constants.LFTP_TEMP_FILE_SUFFIX),
        ):
            return None
        children = children_by_path.pop(relative, [])
        source = SystemFile(
            basename, sum(child.size for child in children) if directory else size, directory,
            time_modified=datetime.fromtimestamp(mtime_ns / 1_000_000_000) if mtime_ns >= 0 else None,
            mtime_ns=mtime_ns if mtime_ns >= 0 else None, has_staging_origin=False,
        )
        for child in reversed(children):
            source.add_child(child)
        if relative == ".":
            return source if not children_by_path else None
        children_by_path.setdefault(os.path.dirname(relative) or ".", []).append(source)
    return None


class DownloadCompletion(Enum):
    LOCAL = auto()              # No verified staging move
    PLACED = auto()             # Verified Final publication
    ALREADY_PLACED = auto()     # Manual completion with the prior move marker intact


class PlacementHistory(Enum):
    RETAIN = auto()
    RECORD = auto()
    PROJECT = auto()


@dataclass(frozen=True, slots=True)
class PlacementCompletion:
    marker: DownloadCompletion
    history: PlacementHistory
    request_scans: bool

    @classmethod
    def retry(cls, *, published: bool, already_final: bool) -> PlacementCompletion:
        return cls(DownloadCompletion.PLACED if published else DownloadCompletion.ALREADY_PLACED,
                   PlacementHistory.RETAIN if already_final else PlacementHistory.RECORD, request_scans=True)

    @classmethod
    def durable_publication(cls, *, project_history: bool) -> PlacementCompletion:
        return cls(DownloadCompletion.PLACED, PlacementHistory.PROJECT if project_history else PlacementHistory.RETAIN,
                   request_scans=False)

    @property
    def published(self) -> bool:
        return self.marker is DownloadCompletion.PLACED

    @property
    def rescan_local(self) -> bool:
        return self.request_scans and self.history is not PlacementHistory.RETAIN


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
