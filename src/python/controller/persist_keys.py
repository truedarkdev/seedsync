# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Persist key construction and parsing helpers."""

from __future__ import annotations

import json
from typing import AbstractSet, Iterable, cast
import uuid

from model import ModelFile


# ASCII Unit Separator is a safe composite-key delimiter for file names.
KEY_SEP = "\x1f"


def persist_key(pair_id: str | None, name: str) -> str:
    """Build a namespaced persist key.

    The default pair keeps the bare file name. Path-pair-aware keys use the
    ASCII Unit Separator so the pair id and file name stay unambiguous.
    """
    return f"{pair_id}{KEY_SEP}{name}" if pair_id else name


def strip_persist_key(key: str, pair_id: str | None) -> str:
    """Strip a pair-specific prefix from a persist key.

    Both the unit-separator encoding and the legacy colon separator
    remain accepted so previously persisted keys can still be read.
    """
    if not pair_id:
        return key
    for sep in (KEY_SEP, ":"):
        prefix = f"{pair_id}{sep}"
        if key.startswith(prefix):
            return key[len(prefix) :]
    return key


def canonical_scoped_parts(key: object) -> tuple[str, str] | None:
    """Return one exact encoded pair and path without interpreting legacy data."""
    if not isinstance(key, str) or not key.startswith("["):
        return None
    try:
        parts = json.loads(key)
    except (ValueError, RecursionError):
        return None
    if not isinstance(parts, list):
        return None
    values = cast(list[object], parts)
    if len(values) != 2:
        return None
    pair_id, path = values
    if isinstance(pair_id, str) and isinstance(path, str) and key == ModelFile.build_file_id(path, pair_id):
        return pair_id, path
    return None


def legacy_scoped_parts(key: str) -> tuple[str, str] | None:
    """Recognize the two previous scoped formats at the migration boundary."""
    if KEY_SEP in key:
        pair_id, path = key.split(KEY_SEP, 1)
        return (pair_id, path) if pair_id else None
    # A colon is otherwise a legal part of a default filename.
    if len(key) > 37 and key[36] == ":":
        try:
            uuid.UUID(key[:36])
        except ValueError:
            pass
        else:
            return key[:36], key[37:]
    return None


def model_marker_parts(key: object, enabled_pair_ids: AbstractSet[str]) -> tuple[str | None, str] | None:
    scoped = canonical_scoped_parts(key)
    if scoped is not None:
        return scoped if scoped[0] in enabled_pair_ids else None
    return (None, key) if not enabled_pair_ids and isinstance(key, str) else None


def model_marker_ids(keys: Iterable[str], enabled_pair_ids: AbstractSet[str]) -> set[str]:
    return {key for key in keys if model_marker_parts(key, enabled_pair_ids) is not None}


def stale_marker_ids(markers: set[str], active_ids: set[str], pending_ids: AbstractSet[str],
                     enabled_pair_ids: AbstractSet[str]) -> set[str]:
    """Retire missing model history after the caller has proved scan authority."""
    stale: set[str] = set()
    for marker in markers:
        scoped = canonical_scoped_parts(marker)
        if scoped is not None and scoped[0] not in enabled_pair_ids:
            # Keep canonical history for disabled pairs.
            continue
        if (scoped is None and enabled_pair_ids) or (marker not in active_ids and marker not in pending_ids):
            # Pre-migration keys cannot be matched to a live scoped basename.
            stale.add(marker)
    return stale


def has_persist_marker(markers: AbstractSet[str], path: str, pair_id: str | None) -> bool:
    return bool(markers) and ModelFile.build_file_id(path, pair_id) in markers


def marker_paths_for_pair(keys: Iterable[str], pair_id: str | None) -> set[str]:
    """Project exact scoped paths, keeping the recovery caller's raw default paths."""
    if pair_id is None:
        return set(keys)
    return {parts[1] for key in keys if (parts := canonical_scoped_parts(key)) is not None and parts[0] == pair_id}


def discard_stopped_subtree(markers: set[str], path: str, pair_id: str | None) -> int:
    """Remove only unambiguous markers for the selected root and its descendants."""
    prefix = path + "/"
    cleared = 0
    for marker in tuple(markers):
        if pair_id is None:
            relative = None if marker.startswith("[") else marker
        else:
            scoped = canonical_scoped_parts(marker)
            relative = scoped[1] if scoped is not None and scoped[0] == pair_id else None
        if relative is not None and (relative == path or relative.startswith(prefix)) and \
                "\\" not in relative and "\x00" not in relative and \
                all(component not in ("", ".", "..") for component in relative.split("/")):
            markers.discard(marker)
            cleared += 1
    return cleared
