"""Bounded diagnostic samples from a single update. No authority or model writes."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from itertools import chain, islice
from typing import TYPE_CHECKING

from model import ModelFile
from system import SystemFile

from .authority import read_scan_token, scan_baseline

if TYPE_CHECKING:
    from .publication import ScanPublicationInput

SCAN_ROOT_LIMIT = 16
_UPDATE_ROOT_LIMIT = 8
Root = tuple[str, str | None]


def _failed_roots(result: object, intents: object) -> Iterable[Root]:
    # Failed scans have no completed pair set. A deferred intent can identify
    # a failed root only within its own session and after its rescan baseline.
    failures = getattr(result, "_scan_failure_tokens_by_pair", None)
    if not isinstance(intents, Mapping) or not isinstance(failures, dict):
        return
    session = getattr(result, "session_token", None)
    for intent in intents.values():
        if getattr(intent, "phase", None) not in ("initial_rescan", "rescan"):
            continue
        file_id = getattr(intent, "file_id", None)
        pair = getattr(intent, "path_pair_id", None)
        if not isinstance(file_id, str) or not file_id or not isinstance(pair, str):
            continue
        local = scan_baseline(getattr(intent, "rescan_generations", None), "local")
        baseline = read_scan_token(local, nonempty=False, bounded=True)
        token = read_scan_token(failures.get(pair), nonempty=False, bounded=True)
        if baseline and token and token[0] == session == baseline[0] and token[1] > baseline[1]:
            yield file_id, pair


def sample_local_roots(scan: ScanPublicationInput, progressive: bool, intents: object) -> tuple[Root, ...]:
    result = scan.result
    if result is None:
        return ()
    if getattr(result, "failed", False):
        return tuple(islice(_failed_roots(result, intents), SCAN_ROOT_LIMIT))
    pairs = getattr(result, "scanned_path_pair_ids", None)
    if not isinstance(pairs, (set, frozenset)):
        return ()
    keys: Iterable[tuple[str | None, str]]
    if progressive:
        keys = scan.touched_keys()
    else:
        files = getattr(result, "files", None)
        if not isinstance(files, (list, tuple)):
            return ()
        keys = ((root.path_pair_id, root.name) for root in files if isinstance(root, SystemFile))
    selected: dict[str, str | None] = {}
    for pair, name in keys:
        if pair in pairs and isinstance(name, str) and name:
            selected.setdefault(ModelFile.build_file_id(name, pair), pair)
            if len(selected) > SCAN_ROOT_LIMIT:  # One extra identity signals omission to the scan join.
                break
    return tuple(selected.items())


def sample_update_roots(
        *sources: object, final_pairs: Collection[str | None] | None, local: Iterable[SystemFile], remote: Iterable[SystemFile],
) -> tuple[str, ...]:
    """Take the first distinct IDs in priority order, visiting inventory only to fill gaps."""
    selected: dict[str, None] = {}
    for source in sources:
        if not isinstance(source, Iterable) or isinstance(source, (str, bytes, Mapping)):
            continue
        for file_id in source:
            if isinstance(file_id, str):
                selected[file_id] = None
                if len(selected) == _UPDATE_ROOT_LIMIT:
                    return tuple(selected)
    if final_pairs:
        for root in chain(local, remote):
            if root.path_pair_id in final_pairs:
                selected[ModelFile.build_file_id(root.name, root.path_pair_id)] = None
                if len(selected) == _UPDATE_ROOT_LIMIT:
                    break
    return tuple(selected)
