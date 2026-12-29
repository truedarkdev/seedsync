# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Apply saved progress to the same Queue dispatch until its source changes."""

from __future__ import annotations

from copy import copy
from dataclasses import dataclass, replace
from typing import Callable, Optional

from model.transfer import TransferKind, TransferStatus
from model import Model, ModelError, ModelFile

from .model_builder import ModelBuilder
from .queue_dispatch_registry import (
    PendingQueueDispatch,
    QueueDispatchRegistry,
)
from .startup_resume import (
    FolderResumeProgress,
    SavedFolderQueueStatus,
    SavedFolderRequest,
    VerifiedSavedFolderProgress,
)


@dataclass(frozen=True)
class PendingQueueProgress:
    """Present unacknowledged Queue work and invalidate saved bytes when evidence changes."""

    pending: QueueDispatchRegistry
    builder: ModelBuilder
    model: Model
    request: Callable[[ModelFile], SavedFolderRequest | None]
    sessions: Callable
    accepted: Callable

    def publish(
        self,
        file_id: str,
        dispatch: PendingQueueDispatch,
        resume: FolderResumeProgress,
    ) -> None:
        source = self.builder.get_remote_source_root(file_id)
        if source is not resume.source:
            accepted = self.accepted(dispatch.path_pair_id, dispatch.name)
            if accepted is None or accepted[0] is not source or accepted[1] != resume.fingerprint:
                return
        progress = self.current(file_id, dispatch)
        self.builder.set_startup_folder_progress(
            file_id,
            source,
            resume.fingerprint,
            resume.stage_bytes,
            counted_stage_bytes=resume.counted_stage_bytes,
            queued_final_bytes=progress.final_bytes if progress is not None else 0,
        )

    def published_intent(self, key: str, sequence: int) -> ModelFile | None:
        """Match a competing turn's pristine Queue projection to this exact confirmation."""
        dispatch = self.pending.get(key)
        if (type(sequence) is not int or sequence <= 0 or dispatch is None or dispatch.job is not None
                or not dispatch.submission_started or not dispatch.path_pair_id
                or dispatch.is_dir or dispatch.child_source is not None or dispatch.queue_guard is not None
                or dispatch.fresh_queue_size is None or dispatch.operation_sequence != sequence
                or not self.pending.owns(key, dispatch) or "/" in dispatch.name
                or ModelFile.build_file_id(dispatch.name, dispatch.path_pair_id) != key):
            return None
        status = self.builder.get_lftp_status(key)
        if (type(status) is not TransferStatus or status.state != TransferStatus.State.QUEUED
                or status.type is not TransferKind.SEGMENTED or status.id != -sequence
                or status.file_id != key or status.fresh_queue_size != dispatch.fresh_queue_size):
            return None
        shown, job = self.model.published_file_with_job_identity(key)
        if (shown is None or shown.file_id != key or job is not None or not shown.fresh_queue or shown.is_dir
                or shown.state != ModelFile.State.QUEUED or shown.remote_size != dispatch.fresh_queue_size
                or shown.local_present or shown.explicitly_stopped or shown.current_child_active
                or shown.transferred_size or shown.download_progress or shown.display_transferred_size):
            return None
        return shown

    def overlay(
        self,
        statuses: list[TransferStatus],
        stopped: Callable,
        pair: Callable,
    ) -> list[TransferStatus]:
        """Make accepted queue intent visible before LFTP can acknowledge its prompt."""
        result = list(statuses)
        seen = set()
        for index, row in enumerate(statuses):
            key = row.file_id
            seen.add(key)
            dispatch = self.pending.get(key)
            if dispatch is None or dispatch.fresh_queue_size is None:
                continue
            if row.state == TransferStatus.State.RUNNING:
                # The dispatch can outlive launch while its journal settles.
                dispatch.fresh_queue_size = None
            elif (row.type.is_folder == dispatch.is_dir
                  and (dispatch.job is None or dispatch.job == (row.id, row.type.value))):
                # Keep the engine poll intact for reconciliation.
                result[index] = copy(row)
                result[index].fresh_queue_size = dispatch.fresh_queue_size
        for file_id, dispatch in self.pending.items():
            if file_id in seen or stopped(dispatch.name, dispatch.path_pair_id):
                continue
            if dispatch.startup_folder_recovery:
                progress = self.current(file_id, dispatch)
                status = SavedFolderQueueStatus(dispatch.operation_sequence, dispatch.name, progress)
            else:
                status = TransferStatus(
                    -dispatch.operation_sequence,
                    TransferKind.FOLDER_WORK if dispatch.is_dir else TransferKind.SEGMENTED,
                    TransferStatus.State.QUEUED,
                    dispatch.name,
                )
                status.fresh_queue_size = dispatch.fresh_queue_size
            status.path_pair_id = dispatch.path_pair_id
            path_pair = pair(dispatch.path_pair_id)
            status.path_pair_name = path_pair.name if path_pair is not None else None
            result.append(status)
        return result

    def current(
        self,
        file_id: str,
        dispatch: PendingQueueDispatch,
    ) -> VerifiedSavedFolderProgress | None:
        progress = dispatch.startup_folder_verified_progress
        if progress is None:
            return None
        if dispatch.path_pair_id is None and self.builder.get_local_source_root(file_id) is not progress.local:
            dispatch.startup_folder_verified_progress = None
            return None
        try:
            file = self.model.get_file(file_id)
        except ModelError:
            return None
        current = self.request(file)
        if (
            current is None
            or not progress.request.matches_binding(current)
            or progress.request.scans != self.sessions()
        ):
            dispatch.startup_folder_verified_progress = None
            return None
        # A new scan can temporarily lose its completed token while the same
        # exact Remote source, physical proof and scanner sessions still stand.
        if current.scans is None:
            return progress if current.source.source is progress.request.source.source else None
        if current.source.source is not progress.request.source.source:
            progress = replace(progress, request=current)
            dispatch.startup_folder_verified_progress = progress
        return progress

    def revoke(self, changed_roots: set[tuple[Optional[str], str]]) -> None:
        if not changed_roots:
            return
        for dispatch in self.pending.values():
            if dispatch.startup_folder_recovery and (dispatch.path_pair_id, dispatch.name) in changed_roots:
                dispatch.startup_folder_source_changed = True
                dispatch.startup_folder_verified_progress = None
        self.builder.revoke_changed_startup_folder_final_progress(changed_roots)
