"""Logical scopes that can supersede an in-flight placement."""

import json
import re
from dataclasses import dataclass


_CHILD_ACTIONS = frozenset({"STOP", "DELETE_LOCAL", "DELETE_REMOTE", "QUEUE"})
_RETRY_ACTIONS = _CHILD_ACTIONS | {"EXTRACT", "VALIDATE"}
_AUTOMATIC_CONTROL_ACTIONS = _CHILD_ACTIONS - {"QUEUE"}


def command_affects_transfer_paths(command: object) -> bool:
    return getattr(getattr(command, "action", None), "name", None) in _CHILD_ACTIONS


def _retry_path_parts(path: object) -> tuple[str, ...] | None:
    if not isinstance(path, str) or not path or re.match(r"[a-zA-Z]:", path) or any(ord(char) < 32 for char in path):
        return None
    components = path.replace("\\", "/").split("/")
    if any(not part or part in (".", "..") or part.endswith((" ", ".")) for part in components):
        return None
    return tuple(part.casefold() for part in components)


def _retry_parts_overlap(left: tuple[str, ...] | None, right: tuple[str, ...] | None) -> bool:
    if left is None or right is None:
        return True
    length = min(len(left), len(right))
    return left[:length] == right[:length]


def retry_paths_overlap(name: object, scope: str) -> bool:
    return _retry_parts_overlap(_retry_path_parts(name), _retry_path_parts(scope))


class ScopedOwnerOverlap:
    """Match path-scoped owner IDs using one normalized requested scope."""

    def __init__(self, pair_id: str | None, names: tuple[str, ...], *, include_unscoped: bool = False):
        self._pair_id = pair_id
        self._scopes = tuple(_retry_path_parts(name) for name in names)
        self._include_unscoped = include_unscoped

    def __call__(self, file_id: object) -> bool:
        if not isinstance(file_id, str):
            return False
        if file_id.lstrip().startswith("["):
            try:
                scoped = json.loads(file_id)
            except ValueError:
                scoped = None
            if isinstance(scoped, list) and len(scoped) == 2 and scoped[0] == self._pair_id:
                return self._overlaps(scoped[1])
        return self._include_unscoped and not file_id.startswith("[") and self._overlaps(file_id)

    def _overlaps(self, path: object) -> bool:
        parts = _retry_path_parts(path)
        return any(_retry_parts_overlap(parts, scope) for scope in self._scopes)


@dataclass(frozen=True, slots=True)
class _CommandPath:
    name: str
    pair_id: str | None = None
    scoped: bool = False
    original: str | None = None

    @classmethod
    def decode(cls, value: object) -> "_CommandPath | None":
        if not isinstance(value, str):
            return None
        try:
            parsed = json.loads(value)
        except ValueError:
            parsed = None
        if isinstance(parsed, list) and len(parsed) == 2:
            pair_id, name = parsed
            if isinstance(name, str) and (pair_id is None or isinstance(pair_id, str)):
                return cls(name, pair_id, scoped=True, original=value)
            return None
        return cls(value)


@dataclass(frozen=True, slots=True)
class PlacementCommand:
    action: str | None
    filename: object
    delete_identity: object
    paths: tuple[_CommandPath, ...]
    automatic_paths: tuple[_CommandPath, ...]

    @classmethod
    def capture(cls, action: str | None, filename: object, delete_identity: object) -> "PlacementCommand":
        values = () if action not in _RETRY_ACTIONS else (
            (filename,) if filename == delete_identity else (filename, delete_identity)
        )
        decoded = tuple((value, _CommandPath.decode(value)) for value in values)
        paths = tuple(path for _, path in decoded if path is not None)
        automatic_paths = () if action not in _AUTOMATIC_CONTROL_ACTIONS else tuple(
            path if path is not None else _CommandPath(value)
            for value, path in decoded if isinstance(value, str)
        )
        return cls(action, filename, delete_identity, paths, automatic_paths)

    @classmethod
    def observe(cls, command: object) -> "PlacementCommand":
        captured = getattr(command, "placement_command", None)
        if isinstance(captured, cls):
            return captured
        return cls.capture(getattr(getattr(command, "action", None), "name", None),
                           getattr(command, "filename", None), getattr(command, "delete_identity", None))


@dataclass(frozen=True, slots=True)
class AutomaticPlacementScope:
    """The selected path and aliases protected from Stop and Delete."""

    pair_id: str | None
    paths: tuple[str, ...]
    identities: frozenset[str]

    def overlaps(self, command: object) -> bool:
        if getattr(getattr(command, "action", None), "name", None) not in _AUTOMATIC_CONTROL_ACTIONS:
            return False
        for path in PlacementCommand.observe(command).automatic_paths:
            original = path.original or path.name
            if original in self.identities:
                return True
            relative = path.name if path.scoped and path.pair_id == self.pair_id else original
            if any(relative == name or relative.startswith(name.rstrip("/") + "/")
                   or name.startswith(relative.rstrip("/") + "/") for name in self.paths):
                return True
        return False


@dataclass(frozen=True, slots=True)
class PlacementCommandScope:
    root: str
    child: str
    pair_id: str | None
    retry_paths: tuple[tuple[str, ...] | None, ...] | None = None

    @classmethod
    def retry(cls, name: str, pair_id: str | None, logical_scopes: tuple[str, ...]) -> "PlacementCommandScope":
        return cls(name, name, pair_id, tuple(_retry_path_parts(path) for path in logical_scopes))

    def overlaps(self, command: PlacementCommand) -> bool:
        if command.action not in (_CHILD_ACTIONS if self.retry_paths is None else _RETRY_ACTIONS):
            return False
        return any(self._overlaps_path(path) for path in command.paths)

    def overlaps_path(self, identity: object) -> bool:
        path = _CommandPath.decode(identity)
        return path is not None and self._overlaps_path(path)

    def _overlaps_path(self, path: _CommandPath) -> bool:
        if path.scoped and path.pair_id != self.pair_id:
            return False
        if self.retry_paths is not None:
            parts = _retry_path_parts(path.name)
            return any(_retry_parts_overlap(parts, scope) for scope in self.retry_paths)
        return (path.name == self.root or path.name == self.child or
                self.child.startswith(path.name.rstrip("/") + "/"))
