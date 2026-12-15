# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Keep placement admission, supersession and release on a single reservation table."""

from __future__ import annotations

from typing import Optional
from threading import Lock

# my libs
from .placement_boundary import (
    ManualRetryMove as _ManualRetryMove,
)
from .placement_commands import (
    PlacementCommandScope, retry_paths_overlap,
)
from .pair_work import pair_path
from .retry_root_proof import (
    RootProofAuthority,
)
from .errors import ModelPageBusyError as ModelPageBusyError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID,
)


class MoveReservations:
    """Fence overlapping logical scopes. Never hold the lock during filesystem work."""

    def __init__(self) -> None:
        self.lock = Lock()
        self.entries: dict[str, object] = {}

    @staticmethod
    def scope(owner: object) -> Optional[RootProofAuthority]:
        if isinstance(owner, _ManualRetryMove):
            return owner.authority
        return owner if isinstance(owner, RootProofAuthority) else None

    def root_overlaps(self, authority: RootProofAuthority, file_id: str) -> bool:
        target = authority.target
        path = pair_path(file_id, target.pair_id)
        if path is None:
            return False
        return any(retry_paths_overlap(path, name) for name in target.logical_scopes)

    def overlaps(self, owner: object, file_id: str) -> bool:
        if isinstance(owner, PlacementCommandScope):
            return owner.overlaps_path(file_id)
        scope = self.scope(owner)
        return scope is not None and self.root_overlaps(scope, file_id)

    def copy_markers(self) -> tuple[PlacementCommandScope, ...]:
        with self.lock:
            return tuple(owner for owner in self.entries.values()
                         if isinstance(owner, PlacementCommandScope))

    def reserve(self, file_id: str, *,
                              root_proof: Optional[RootProofAuthority | _ManualRetryMove[object]] = None,
                              ) -> Optional[object]:
        # Lock order is model_lock -> move_attempt_lock.
        requested_scope = self.scope(root_proof)
        with self.lock:
            if file_id in self.entries or any(
                    self.overlaps(token, file_id)
                    or requested_scope is not None and self.root_overlaps(requested_scope, other_id)
                    for other_id, token in self.entries.items()):
                return None
            token = root_proof if root_proof is not None else object()
            self.entries[file_id] = token
            return token

    def supersede(self, file_id: str) -> None:
        with self.lock:
            for token in self.entries.values():
                scope = self.scope(token)
                if scope is not None and self.root_overlaps(scope, file_id):
                    scope.invalidated.set()

    def release(self, file_id: str, token: object) -> None:
        with self.lock:
            if self.entries.get(file_id) is token:
                del self.entries[file_id]
            elif (scope := self.scope(token)) is not None:
                # The read completed after the reservation was replaced.
                scope.invalidated.set()

    def manual(self) -> tuple[_ManualRetryMove[object], ...]:
        with self.lock:
            return tuple(owner for owner in self.entries.values()
                         if isinstance(owner, _ManualRetryMove))
