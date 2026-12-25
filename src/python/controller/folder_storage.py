"""Read-only placement evidence for one folder while other transfers run."""

from __future__ import annotations

from dataclasses import dataclass
import os
from typing import Callable, NamedTuple

from model.transfer import TransferKind, TransferStatus

from .queue_staging import FolderLeaf, folder_leaves_current
from .storage_geometry import MountRoots, retry_root_layout_is_disjoint, safe_local_candidate


class PeerTarget(NamedTuple):
    pair: str
    job: int
    kind: TransferKind
    state: TransferStatus.State
    remote: str
    stage: str
    relative: str
    target: str

    def current(self) -> bool:
        expected = safe_local_candidate(self.stage, self.relative)
        target = self.target
        if target.endswith("/"):
            target = os.path.join(target, os.path.basename(self.relative))
        return expected is not None and ".." not in target.split("/") and os.path.normpath(target) == expected


class QueuedTarget(NamedTuple):
    pair: str
    name: str
    sequence: int
    directory: bool
    remote: str
    stage: str
    final: str

    def current(self) -> bool:
        return all(safe_local_candidate(root, self.name) is not None for root in (self.stage, self.final))


@dataclass(frozen=True)
class FolderStorageCheck:
    """Only immutable inputs cross to the worker. A positive read is never a placement permit."""

    name: str
    stage: str
    final: str
    other_roots: tuple[str | None, ...]
    peers: tuple[PeerTarget, ...]
    queued: tuple[QueuedTarget, ...]
    leaves: tuple[FolderLeaf, ...]
    mounts: Callable[[], MountRoots]

    def read(self) -> bool:
        try:
            return (folder_leaves_current(self.stage, self.final, self.leaves)
                    and all(peer.current() for peer in self.peers)
                    and all(peer.current() for peer in self.queued)
                    and retry_root_layout_is_disjoint(self.name, self.stage, self.final, self.other_roots,
                                                       self.mounts()))
        except (OSError, ValueError, TypeError, OverflowError):
            return False
