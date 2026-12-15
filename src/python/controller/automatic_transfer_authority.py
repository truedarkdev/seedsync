"""Read the current evidence for automatic transfer and Remote deletion."""

from __future__ import annotations

from collections.abc import Callable, Collection
from contextlib import AbstractContextManager
from dataclasses import dataclass
import os

from model import ModelFile

from .placement_paths import PlacementPaths


@dataclass(frozen=True)
class AutomaticTransferAuthority:
    roots: Callable[[], PlacementPaths]
    completed_moves: Callable[[], Collection[str]]
    current_moves: Callable[[], Collection[str]]
    generation: Callable[[], int]
    file_epoch: Callable[[str], int]
    explicitly_stopped: Callable[[str, str | None], bool]
    stopped_ids: Callable[[], Collection[str]]
    completion_ids: Callable[[], Collection[str]]
    pending_dispatches: Callable[[], Collection[str]]
    work_lock: Callable[[], AbstractContextManager | None]

    def remote_delete_eligible(self, file: ModelFile) -> bool:
        """Require final publication proof before deleting staged remote data."""
        roots = self.roots()
        pair_id = file.path_pair_id
        staging_root = roots.stage(pair_id)
        if pair_id is None:
            final_root = roots.legacy_final
        else:
            pair = roots.pairs.get(pair_id)
            final_root = pair.local_path if pair is not None else None
        try:
            same_root = (isinstance(staging_root, str) and isinstance(final_root, str) and
                         os.path.normcase(os.path.realpath(staging_root)) == os.path.normcase(os.path.realpath(final_root)))
        except OSError:
            same_root = False
        return same_root or file.file_id in self.completed_moves()

    def current_final_publication(self, file: ModelFile) -> bool:
        return file.file_id in self.current_moves()

    def lifecycle_token(self, file: ModelFile) -> tuple[int, int]:
        return self.generation(), self.file_epoch(file.file_id)

    def is_stopped(self, file_id: str) -> bool:
        return file_id in self.stopped_ids()

    def owns_incomplete(self, file: ModelFile) -> bool:
        """Accept only pending completions with no current Queue or Stop."""
        if (not isinstance(file, ModelFile) or not file.is_dir or file.state != ModelFile.State.DEFAULT
                or self.explicitly_stopped(file.full_path, file.path_pair_id)
                or file.file_id not in self.completion_ids()):
            return False
        lock = self.work_lock()
        if lock is None:
            return True
        with lock:
            return file.file_id not in self.pending_dispatches()
