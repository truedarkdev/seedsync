"""Controller-owned dispatch claims and published relocation reservations."""

from __future__ import annotations

from itertools import chain
import json
from threading import Lock
from typing import TYPE_CHECKING, Iterable, Mapping

from common import PathPairError

if TYPE_CHECKING:
    from common import PathPair
    from .path_pair_runtime import PathPairRelocation


def scoped_id(file_id: object) -> tuple[str, str] | None:
    if isinstance(file_id, str) and file_id.lstrip().startswith("["):
        try:
            row = json.loads(file_id)
        except (ValueError, RecursionError):
            return None
        if isinstance(row, list) and len(row) == 2 and isinstance(row[0], str):
            # A damaged path still owns its pair. The empty path overlaps every scope.
            return row[0], row[1] if isinstance(row[1], str) else ""
    return None


def pair_path(file_id: object, pair_id: str | None) -> str | None:
    scoped = scoped_id(file_id)
    if scoped is None:
        return file_id if pair_id is None and isinstance(file_id, str) else None
    return scoped[1] if scoped[0] == pair_id else None


class PairWork:
    """Reserve an idle pair or register its work, never both.

    Only the controller may accept a reservation or begin a dispatch.
    A configuration writer may release its reservation after activation.
    """

    def __init__(self) -> None:
        self.dispatching: set[str] = set()
        self.extracting: set[str] = set()
        self.validating: set[str] = set()
        self._moves: dict[str, PathPairRelocation] = {}
        self._reservations = Lock()

    def pending(self) -> bool:
        return bool(self.dispatching or self.extracting or self.validating)

    def owners(self, ignore_dispatch: str | None = None) -> Iterable[str]:
        return chain(self.extracting, self.validating, (key for key in self.dispatching if key != ignore_dispatch))

    def finish_workers(self, extracted: set[str], validated: set[str]) -> None:
        self.extracting.difference_update(extracted)
        self.validating.difference_update(validated)

    def reserved(self, pair_id: str | None) -> bool:
        return pair_id is not None and pair_id in self._moves

    def begin_dispatch(self, file_id: str, pair_id: str | None, drain: set[str]) -> bool:
        if self.reserved(pair_id):
            return False
        self.dispatching.add(file_id)
        drain.add(file_id)
        return True

    def require_idle(self, pair: PathPair, busy: set[str]) -> None:
        if busy or any(pair_path(key, pair.id) is not None for key in self.owners()):
            raise PathPairError(f"Path pair '{pair.name}' is busy; wait for active work to finish before relocating")

    def reserve(self, pair: PathPair, current: PathPair | None, proof: PathPairRelocation, busy: set[str]) -> None:
        self.require_idle(pair, busy)
        if current is None or not current.enabled or current.local_path != proof.old_path:
            raise PathPairError("Enabled path pair relocation directory identity changed during preflight")
        with self._reservations:
            if self.reserved(pair.id):
                raise PathPairError(f"Path pair '{pair.name}' is already being relocated")
            self._moves = {**self._moves, pair.id: proof}

    def release(self, pair_id: str) -> None:
        with self._reservations:
            self._moves = {key: proof for key, proof in self._moves.items() if key != pair_id}

    def verify(self, pairs: Mapping[str, PathPair]) -> None:
        for key, proof in self._moves.items():
            proof.verify_activation(pairs.get(key))
