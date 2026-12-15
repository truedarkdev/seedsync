"""Presentation evidence while a finished mirror waits for its local scan."""

from __future__ import annotations

import os
import stat
from enum import Enum, auto

from model import ModelError, ModelFile


class FolderEvidence(Enum):
    UNKNOWN = auto()
    ABSENT = auto()
    STAGED = auto()

    @classmethod
    def read(cls, file, resolve):
        """Only positive absence of both paths permits forgetting a missing folder."""
        if not callable(resolve):
            return cls.UNKNOWN
        paths = resolve(file.full_path, file.path_pair_id)
        if not isinstance(paths, tuple) or len(paths) != 4:
            return cls.UNKNOWN
        try:
            staged = os.lstat(paths[2])
        except FileNotFoundError:
            pass
        except OSError:
            return cls.UNKNOWN
        else:
            return cls.STAGED if stat.S_ISDIR(staged.st_mode) else cls.UNKNOWN
        try:
            os.lstat(paths[3])
        except FileNotFoundError:
            return cls.ABSENT
        except OSError:
            pass
        return cls.UNKNOWN


def waiting_folder(file: ModelFile) -> bool:
    return (
        file.parent is None and file.is_dir and file.state == ModelFile.State.DEFAULT
        and not file.explicitly_stopped and not file.complete_local_coverage
        and file.local_size is not None and file.remote_size is not None
        and 0 < file.local_size < file.remote_size
    )


def staged_partial_folders(candidate, pending_ids, allowed, resolve) -> set[str]:
    """Collect only positive presentation evidence before locking the live model."""
    staged = set()
    for file_id in pending_ids:
        if not allowed(file_id):
            continue
        try:
            file = candidate.get_file(file_id)
        except ModelError:
            continue
        if waiting_folder(file) and FolderEvidence.read(file, resolve) is FolderEvidence.STAGED:
            staged.add(file_id)
    return staged


def retains_activity(previous, current, evidence, staged_partial, stopped) -> bool:
    """Never infer success, speed, or move authority from a terminal counter."""
    if (previous is None or current is None or previous.state != ModelFile.State.DOWNLOADING
            or current.explicitly_stopped or current.remote_size is None or current.remote_size != previous.remote_size):
        return False
    if evidence is not FolderEvidence.STAGED and not (
        staged_partial and waiting_folder(current)
        and previous.transferred_size == previous.remote_size
        and current.remote_modified_timestamp == previous.remote_modified_timestamp
    ):
        return False
    return not stopped(current.full_path, current.path_pair_id)
