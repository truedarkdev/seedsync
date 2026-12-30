"""Fence transfer replacement and revoke custody of the same root."""

from __future__ import annotations

from collections.abc import Callable, MutableMapping
from dataclasses import dataclass
import json
from typing import TYPE_CHECKING

from model import Model, ModelFile
from .render_admission import RenderAdmission

if TYPE_CHECKING:
    from .stop_display_progress import StopDisplayProgress


ScopeFilter = Callable[[str], bool]


def lifecycle_members(file_id: str) -> ScopeFilter:
    """Match the exact root or descendants in the same legacy or pair scope."""
    prefix = file_id + "/"
    scoped = None
    if file_id.startswith("["):
        try:
            root = json.loads(file_id)
        except (ValueError, RecursionError):
            root = None
        if isinstance(root, list) and len(root) == 2 and isinstance(root[1], str):
            scoped = root[0], root[1] + "/"

    def belongs(child_id: str) -> bool:
        if child_id == file_id or child_id.startswith(prefix):
            return True
        if scoped is None or not child_id.startswith("["):
            return False
        try:
            child = json.loads(child_id)
        except (ValueError, RecursionError):
            return False
        return (isinstance(child, list) and len(child) == 2 and child[0] == scoped[0]
                and isinstance(child[1], str) and child[1].startswith(scoped[1]))

    return belongs


@dataclass(frozen=True)
class TransferProgressFence:
    model: Callable[[], Model]
    floors: Callable[[], MutableMapping]
    evict: Callable[[set[str]], None]
    stop_display: Callable[[], StopDisplayProgress | None]
    queue_peers: Callable[[ModelFile, Callable[[str], int], bool, RenderAdmission | None], set[str]]
    retire_status: Callable[[set[str]], None]
    transition: Callable[[str, bool], None] | None = None
    evict_queued: Callable[[str, int], None] | None = None
    observe_queue: Callable[[], RenderAdmission] | None = None


class TransferLifecycle:
    """Own canonical file epochs and the order in which old evidence is revoked."""

    def __init__(
            self, progress: TransferProgressFence, *,
            discard_root_evidence: tuple[Callable[[str], None], ...],
            invalidate_child_evidence: tuple[Callable[[ScopeFilter], None], ...],
    ) -> None:
        self.epochs: dict[str, int] = {}
        self._progress = progress
        self._discard_root_evidence = discard_root_evidence
        self._invalidate_child_evidence = invalidate_child_evidence

    def epoch(self, file_id: str) -> int:
        return self.epochs.get(file_id, 0)

    def advance(
            self, file_id: str, *, explicit_stop: bool = False, queued_file: ModelFile | None = None,
            queue_sequence: int | None = None,
    ) -> None:
        for discard in self._discard_root_evidence:
            discard(file_id)
        progress = self._progress
        progress.floors().pop(file_id, None)
        resuming = queued_file is not None and queued_file.is_dir and queued_file.explicitly_stopped
        if progress.transition is not None and (explicit_stop or resuming):
            progress.transition(file_id, explicit_stop)
        elif (not explicit_stop and queued_file is not None and not queued_file.is_dir
              and queue_sequence is not None and progress.evict_queued is not None):
            progress.evict_queued(file_id, queue_sequence)
        else:
            progress.evict({file_id})
        display = progress.stop_display()
        peers: set[str] = set()
        model = progress.model()
        target = model.published_file(file_id) if explicit_stop else queued_file
        trace = None
        if isinstance(target, ModelFile):
            # Stop and Queue revoke only overlapping ownership. Each
            # disjoint peer must match its own published job and epoch.
            queued = not explicit_stop and queue_sequence is not None
            if queued and progress.observe_queue is not None:
                trace = progress.observe_queue()
            peers.update(progress.queue_peers(target, self.epoch, queued, trace))
        selected = len(peers)
        if display is not None:
            peers = display.prepare(file_id, explicit_stop=explicit_stop, peers=peers)
        if trace is not None and (selected or trace.skips):
            trace.record("queue", "retain_peers", eligible=len(peers), evidence={"custody_veto": selected - len(peers)})
        if explicit_stop:
            model.withdraw_folder_progress_for_stop(file_id, self.epoch(file_id))
        if peers:
            model.clear_active_progress_overlays_except(peers)
        else:
            model.clear_active_progress_overlays()
        progress.retire_status(peers)
        self.epochs[file_id] = self.epoch(file_id) + 1

        belongs = lifecycle_members(file_id)
        for invalidate in self._invalidate_child_evidence:
            invalidate(belongs)


def read_lifecycle_epochs(controller: object) -> dict[str, int]:
    """Supply the current lifecycle to status and render consumers."""
    lifecycle = getattr(controller, "transfer_lifecycle", None)
    if isinstance(lifecycle, TransferLifecycle):
        return lifecycle.epochs
    return getattr(controller, "_Controller__transfer_lifecycle_epochs", {})
