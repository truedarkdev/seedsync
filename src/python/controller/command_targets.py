"""Publish immutable command identities independently of the live model."""

from __future__ import annotations

import os
from dataclasses import dataclass
from types import MappingProxyType
from typing import Callable, Mapping

from model import Model, ModelError, ModelFile
from model.model import ModelFileCommandIdentity as Identity
from .model_query import ModelPageCursorError, resolve_scoped_model_file, scoped_file_path


@dataclass(frozen=True)
class CommandTargets:
    generation: int | None
    ordered: tuple[Identity, ...]
    by_id: Mapping[str, Identity | None]

    @classmethod
    def publish(cls, generation: int | None, ordered: tuple[Identity, ...]) -> CommandTargets:
        unique: dict[str, Identity | None] = {}
        for row in ordered:
            key = row[0]
            unique[key] = None if key in unique else row
        return cls(generation, ordered, MappingProxyType(unique))

    def select(self, file_id: str | None) -> tuple[Identity, ...]:
        if file_id is None:
            return self.ordered
        match = self.by_id.get(file_id)
        return () if match is None else (match,)

    def additions(self, additions: Model, live: Model) -> tuple[Identity, ...] | None:
        """Splice only prevalidated named roots into descending publication order."""
        if self.generation != live.structure_generation:
            return None
        inserted = additions.rendered_command_identities(limit=64)
        if not inserted:
            return None

        def root_id(identity: Identity) -> str:
            file_id, _, pair_id = identity
            if pair_id is None:
                raise ModelPageCursorError("Detached commands require a path-pair identity")
            path = scoped_file_path(pair_id, file_id)
            return ModelFile.build_file_id(path.split(os.sep, 1)[0], pair_id)

        try:
            branches: dict[str, list[Identity]] = {}
            for identity in inserted:
                branches.setdefault(root_id(identity), []).append(identity)
            at: dict[int, list[Identity]] = {}
            for root, branch in branches.items():
                low, high = 0, len(self.ordered)
                while low < high:
                    position = (low + high) // 2
                    current = root_id(self.ordered[position])
                    if current == root:
                        return None
                    if current > root:
                        low = position + 1
                    else:
                        high = position
                at.setdefault(low, []).extend(branch)
        except ModelPageCursorError:
            return None
        merged = []
        applied = 0
        for index, branch in sorted(at.items()):
            merged.extend(self.ordered[applied:index])
            merged.extend(branch)
            applied = index
        merged.extend(self.ordered[applied:])
        return tuple(merged)

    def resolve(self, model: Model, file_id: str) -> ModelFile | None:
        try:
            return model.get_file(file_id)
        except ModelError:
            pass
        if isinstance(model, Model) and self.generation == model.structure_generation:
            row = self.by_id.get(file_id)
            if row is not None and row[2]:
                try:
                    return resolve_scoped_model_file(model, row[2], file_id)
                except (ModelPageCursorError, RecursionError):
                    pass
        # Preserve the original lookup order for legacy and ambiguous paths.
        frontier = list(model.iter_files_by_id())
        while frontier:
            file = frontier.pop()
            if file.file_id == file_id:
                return file
            frontier.extend(file.get_children())
        return None


EMPTY_TARGETS = CommandTargets.publish(None, ())



class CommandTargetPublication:
    """Replace identity snapshots atomically after model mutation."""

    def __init__(self, current: Callable[[], Model]) -> None:
        self._current = current
        self._snapshot = EMPTY_TARGETS
        self._revision: object | None = None

    def identities(self, file_id: str | None = None) -> tuple[Identity, ...]:
        return self._snapshot.select(file_id)

    def additions(self, additions: Model, live: Model) -> tuple[Identity, ...] | None:
        return self._snapshot.additions(additions, live)

    def install(self, identities: tuple[Identity, ...]) -> None:
        model = self._current()
        self._snapshot = CommandTargets.publish(model.structure_generation, identities)
        self._revision = model.command_revision

    def refresh(self) -> None:
        model = self._current()
        if self._revision is model.command_revision:
            prior = self._snapshot
            self._snapshot = CommandTargets(model.structure_generation, prior.ordered, prior.by_id)
            return
        identities = model.rendered_command_identities(reuse_committed=True)
        assert identities is not None
        self.install(identities)

    def resolve(self, file_id: str) -> ModelFile | None:
        return self._snapshot.resolve(self._current(), file_id)
