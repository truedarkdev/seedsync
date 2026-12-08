"""Scheduling policy for independently finalizable staging leaves."""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable
from dataclasses import dataclass

from lftp import LftpJobStatus
from model import ModelFile


@dataclass(frozen=True)
class ChildFinalizationCandidate:
    root_name: str
    relative_path: str
    path_pair_id: str | None
    child_name: str
    file_id: str

    @classmethod
    def from_root_id(cls, root_file_id: str, relative_path: str) -> ChildFinalizationCandidate:
        try:
            parsed = json.loads(root_file_id)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, list) and len(parsed) == 2 and all(isinstance(part, str) for part in parsed):
            path_pair_id, root_name = parsed
        else:
            path_pair_id, root_name = None, root_file_id
        child_name = root_name + "/" + relative_path
        return cls(root_name, relative_path, path_pair_id, child_name, ModelFile.build_file_id(child_name, path_pair_id))


def normalize_child_candidates(candidates: object) -> tuple[ChildFinalizationCandidate, ...]:
    """Keep ordered, valid candidates even when the provider includes a bad row."""
    if not isinstance(candidates, tuple):
        return ()
    return tuple(
        ChildFinalizationCandidate.from_root_id(row[0], row[1])
        for row in candidates
        if isinstance(row, (tuple, list)) and len(row) == 2
        and isinstance(row[0], str) and isinstance(row[1], str)
    )


def active_child_transfers(statuses: Iterable[LftpJobStatus]) -> list[LftpJobStatus]:
    return [
        status for status in statuses
        if getattr(status, "type", None) in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET)
        and getattr(status, "state", None) in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING)
    ]


@dataclass(frozen=True)
class ChildFinalizationAuthority:
    accepted: bool
    reason: str


_PAIR_AUTHORITY_REASONS = {
    (True, True): "reconciled_both_sides",
    (False, True): "local_unreconciled",
    (True, False): "remote_unreconciled",
    (False, False): "local_and_remote_unreconciled",
}


def child_finalization_authority(
        *, local: bool, remote: bool, retired_resume: bool, active_leaf: bool,
) -> ChildFinalizationAuthority:
    accepted = remote and (local or retired_resume)
    if accepted and active_leaf:
        return ChildFinalizationAuthority(False, "active_leaf_transfer")
    return ChildFinalizationAuthority(accepted, _PAIR_AUTHORITY_REASONS[(local, remote)])


def child_batch_candidates(
        candidates: Iterable[ChildFinalizationCandidate], active_file_ids: set[str],
        existing_pairs: Collection[str],
) -> dict[str, list[tuple[str, str]]]:
    """Select the first two eligible leaves per new scoped batch."""
    selected: dict[str, list[tuple[str, str]]] = {}
    for candidate in candidates:
        pair_id = candidate.path_pair_id
        if pair_id is None or pair_id in existing_pairs or candidate.file_id in active_file_ids:
            continue
        children = selected.setdefault(pair_id, [])
        if len(children) < 2:
            children.append((candidate.root_name, candidate.relative_path))
    return selected
