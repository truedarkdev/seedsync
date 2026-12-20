# Copyright 2017, Inderpreet Singh, All rights reserved.

import logging
import copy
import os
import secrets
from abc import ABC, abstractmethod
from bisect import bisect_left, bisect_right, insort
from dataclasses import dataclass
from itertools import islice
from typing import AbstractSet, Callable, Dict, Iterable, Iterator, Optional, Set
from threading import Lock

# my libs
from common.completion_trace import completion_boolean, completion_counter
from common import AppError
from .download_snapshot import DownloadSnapshot
from .file import ModelFile


ModelFileCommandIdentity = tuple[str, str, Optional[str]]


class ModelError(AppError):
    """
    Exception indicating a model error
    """
    pass


@dataclass(frozen=True)
class ActiveProgressOverlay:
    """Immutable, live-only presentation facts for one canonical root."""
    download_progress: Optional[int]
    transferred_size: Optional[int]
    downloading_speed: Optional[int]
    eta: Optional[int]


@dataclass(frozen=True)
class _AuthoritativeRootReplacement:
    protected: Set[str]
    continuing_mirrors: Dict[str, tuple[int, str]]
    physical_base_fallbacks: Dict[str, int]


class IModelListener(ABC):
    """
    Interface to listen to model events
    """
    @abstractmethod
    def file_added(self, file: ModelFile) -> None:
        """
        Event indicating a file was added to the model
        :param file:
        :return:
        """
        pass

    @abstractmethod
    def file_removed(self, file: ModelFile) -> None:
        """
        Event indicating that the given file was removed from the model
        :param file:
        :return:
        """
        pass

    @abstractmethod
    def file_updated(self, old_file: ModelFile, new_file: ModelFile) -> None:
        """
        Event indicating that the given file was updated
        :param old_file:
        :param new_file:
        :return:
        """
        pass


class VersionOnlyModelListener(IModelListener):
    """Subscribe to committed versions without receiving recursive file snapshots."""

    def file_added(self, file: ModelFile) -> None: pass
    def file_removed(self, file: ModelFile) -> None: pass
    def file_updated(self, old_file: ModelFile, new_file: ModelFile) -> None: pass


@dataclass
class _PreparedOwnerAdditions:
    owner: "Model"
    fence: tuple
    shape: "Model"
    published: dict[str, ModelFile]
    scope_versions: dict[str | None, int]
    notifications: tuple[tuple[ModelFile, ModelFile, int, int], ...]
    committed: bool = False
    dispatched: bool = False


class Model:
    """
    Represents the entire state of lftp
    """
    def __init__(self, pending_startup_folders: Iterable[str] = ()):
        self.logger = logging.getLogger("Model")
        self.__files_by_id: Dict[str, ModelFile] = {}
        self.__ordered_file_ids: list[str] = []
        self.__pairless_root_count = 0
        self.__file_ids_by_name: Dict[str, Set[str]] = {}
        self.__listeners: list[IModelListener] = []
        self.__listeners_lock = Lock()
        # This is deliberately owned by the mutation boundary, rather than by
        # an individual renderer.  Consumers can use it to reject a page whose
        # cursor was produced from an older model without retaining a tree.
        self.__version = 0
        self.__structure_generation = 0
        self.__command_revision: object | None = None
        # Share immutable command tuples only. Never retain a replaced file tree.
        self.__command_branches: dict[str, tuple[ModelFileCommandIdentity, ...]] = {}
        self.__scope_versions: Dict[Optional[str], int] = {}
        self.__tree_file_count = 0
        # Scoped publication may reuse roots only if their render overlay
        # matches the replacement roots' persisted timestamp snapshot.
        self.__downloaded_timestamp_overlay_generation = 0
        self.__version_publication_callback: Optional[Callable[[int, int], None]] = None
        # Authoritative scans own ModelFile topology and lifecycle state.  This
        # copy-on-write map owns only fresh LFTP presentation values.
        self.__active_progress_overlays: Dict[str, ActiveProgressOverlay] = {}
        # Kept with the live-only values so a later status can never be
        # mistaken for a continuation of a cleared LFTP job.
        self.__active_progress_overlay_job_identities: Dict[str, tuple[int, str]] = {}
        # The controller owns lifecycle advancement, but the Model owns the
        # browser-facing projection.  Bind each admitted counter to both so a
        # root replacement can retain only the exact still-live transfer.
        self.__active_progress_overlay_lifecycle_epochs: Dict[str, int] = {}
        self.__authoritative_root_replacement: Optional[_AuthoritativeRootReplacement] = None
        self.__suppress_active_progress_clear = 0
        self.__pending_legacy_overlay_corrections: Dict[str, ModelFile] = {}
        # Transport must not combine a queued base ModelFile with whichever
        # live overlay happens to exist when an SSE writer eventually runs.
        # Keep the effective root record materialized at the same mutation
        # boundary as its version notification.  These snapshots are runtime
        # publication state only; scans remain authoritative for ModelFiles.
        self.__published_files_by_id: Dict[str, ModelFile] = {}
        self.__downloads: DownloadSnapshot | None = None
        self.__pending_startup_folders = set(pending_startup_folders)
        self.__startup_folder_generation = 0
        # A materialized root can outlive its live overlay while the updater
        # hands an LFTP retirement to completion reconciliation.  Bind that
        # committed projection to the exact overlay identity only at the
        # replacement boundary that retires the overlay; never infer an
        # identity from a later base/root rebuild.
        self.__published_file_job_identities: Dict[str, tuple[int, str]] = {}
        self.__retiring_progress_overlay_job_identities: Dict[str, tuple[int, str]] = {}
        self.__completion_provenance_trace_enabled: Optional[Callable[[str], bool]] = None
        self.__completion_provenance_trace_recorder: Optional[
            Callable[..., None]
        ] = None

    def set_completion_provenance_diagnostics(
            self,
            enabled: Optional[Callable[[str], bool]],
            recorder: Optional[Callable[..., None]],
    ) -> None:
        """Install transient, fail-isolated completion provenance diagnostics."""
        self.__completion_provenance_trace_enabled = enabled if callable(enabled) else None
        self.__completion_provenance_trace_recorder = recorder if callable(recorder) else None

    def __completion_provenance_trace_is_enabled(self, level: str) -> bool:
        enabled = self.__completion_provenance_trace_enabled
        if not callable(enabled):
            return False
        try:
            return enabled(level) is True
        except Exception:
            return False

    def __record_completion_provenance_transition(
            self,
            file_id: str,
            reason: str,
            previous_identity: Optional[tuple[int, str]],
            identity: Optional[tuple[int, str]],
            level: str,
            publication_snapshot: Optional[dict[str, object]] = None,
            gate_checked: bool = False,
    ) -> None:
        if not gate_checked and not self.__completion_provenance_trace_is_enabled(level):
            return
        recorder = self.__completion_provenance_trace_recorder
        if not callable(recorder):
            return
        try:
            if publication_snapshot is None:
                recorder(file_id, reason, previous_identity, identity, level)
            else:
                recorder(file_id, reason, previous_identity, identity, level, publication_snapshot)
        except Exception:
            return

    def __refresh_published_file(
            self, file: ModelFile,
            structural_job_identity: Optional[tuple[int, str]] = None,
            *, caller: str,
            publication_context: Optional[dict[str, object]] = None,
            completion_progress: Optional[ActiveProgressOverlay] = None,
    ) -> ModelFile:
        """Materialize one immutable-effective root for asynchronous readers."""
        # Progress pulses can be frequent and roots may have very large trees.
        # Publication is intentionally shallow for the scoped hot path.
        # Legacy callbacks use a separate full-tree freeze only for lifecycle
        # events, never for per-pulse overlay publication.
        previous_published = self.__published_files_by_id.get(file.file_id)
        previous_identity = self.__published_file_job_identities.get(file.file_id)
        identity = self.__active_progress_overlay_job_identities.get(file.file_id)
        identity_source = "active"
        if identity is None:
            if isinstance(structural_job_identity, tuple) and len(structural_job_identity) == 2 and \
                    type(structural_job_identity[0]) is int and structural_job_identity[0] >= 0 and \
                    structural_job_identity[1] == "mirror" and file.parent is None and \
                    file.is_dir and file.state == ModelFile.State.DOWNLOADING and \
                    file.is_stoppable and not file.explicitly_stopped:
                identity = structural_job_identity
                identity_source = "structural"
            else:
                identity = self.__retiring_progress_overlay_job_identities.get(file.file_id)
                identity_source = "retiring"
        debug_preserve_enabled = (
            self.__completion_provenance_trace_is_enabled("debug")
            if previous_identity is not None and identity is None else False
        )
        published = ModelFile(file.name, file.is_dir)
        published.state = file.state
        published.remote_size = file.remote_size
        published.local_size = file.local_size
        published.remote_present = file.remote_present
        published.local_present = file.local_present
        published.remote_has_transferable_content = file.remote_has_transferable_content
        published.transferred_size = file.transferred_size
        published.display_size_total = file.display_size_total
        published.display_transferred_size = file.display_transferred_size
        published.download_progress = file.download_progress
        published.downloading_speed = file.downloading_speed
        published.eta = file.eta
        published.is_extractable = file.is_extractable
        published.is_stoppable = file.is_stoppable
        published.current_child_active = file.current_child_active
        published.explicitly_stopped = file.explicitly_stopped
        published.complete_local_coverage = file.complete_local_coverage
        published.resume_checkpoint_present = file.resume_checkpoint_present
        if file.local_created_timestamp is not None:
            published.local_created_timestamp = file.local_created_timestamp
        if file.local_modified_timestamp is not None:
            published.local_modified_timestamp = file.local_modified_timestamp
        if file.remote_created_timestamp is not None:
            published.remote_created_timestamp = file.remote_created_timestamp
        if file.remote_modified_timestamp is not None:
            published.remote_modified_timestamp = file.remote_modified_timestamp
        published.downloaded_timestamp = file.downloaded_timestamp
        published.validation_progress = file.validation_progress
        published.validation_error = file.validation_error
        published.corrupt_chunks = file.corrupt_chunks
        published.final_move_succeeded = file.final_move_succeeded
        published.final_move_pending = file.final_move_pending
        published.final_move_active = file.final_move_active
        published.path_pair_id = file.path_pair_id
        published.path_pair_name = file.path_pair_name
        overlay = self.__active_progress_overlays.get(file.file_id)
        progress = overlay or completion_progress
        if progress is not None:
            published.download_progress = progress.download_progress
            published.transferred_size = progress.transferred_size
            published.downloading_speed = progress.downloading_speed
            published.eta = progress.eta
        if file.state != ModelFile.State.DEFAULT or file.explicitly_stopped:
            self.__remove_startup_folder_queue(file.file_id)
        self.__project_startup_folder_queue(published)
        # One selected, diagnostic-only materialization reference.  Identity
        # comparison at projection prevents attribution to a replacement object.
        selected = None
        try:
            if os.environ.get("SEEDSYNC_PRIVATE_TERMINAL_JOIN") == "1":
                from controller import private_observation
                selected = private_observation.terminal_target()
            if selected is not None and selected[0] == file.file_id:
                if not hasattr(self, "_Model__private_publication_ref"):
                    self.__private_publication_ref = secrets.token_hex(12)
                from common.breadcrumb_trace import opaque_trace_correlation
                job_ref = None
                if isinstance(identity, tuple) and len(identity) == 2 and \
                        type(identity[0]) is int and isinstance(identity[1], str):
                    job_ref = "lftp-job:" + opaque_trace_correlation(
                        "lftp.job.v1|{}|{}".format(identity[0], identity[1]))
                publication_source = "overlay" if overlay is not None else "base"
                if completion_progress is not None and overlay is None:
                    publication_source = "pending_completion"
                self.__private_selected_publication = (published, {
                    "model_ref": self.__private_publication_ref,
                    "materialization_ref": secrets.token_hex(12),
                    "process_ref": opaque_trace_correlation("model-api-completion-process"),
                    "source": publication_source,
                    "job": job_ref,
                    "job_source": identity_source if job_ref is not None else "unavailable",
                    "lifecycle_epoch": self.__active_progress_overlay_lifecycle_epochs.get(file.file_id),
                    "base_state": getattr(file.state, "name", None),
                    "effective_state": getattr(published.state, "name", None),
                    "base_progress": file.download_progress,
                    "base_transferred_size": file.transferred_size,
                    "effective_progress": published.download_progress,
                    "effective_transferred_size": published.transferred_size,
                    "caller": caller,
                })
        except Exception:
            pass
        if isinstance(identity, tuple) and len(identity) == 2 and \
                type(identity[0]) is int and identity[0] >= 0 and \
                isinstance(identity[1], str) and identity[1]:
            self.__published_file_job_identities[file.file_id] = identity
            if identity_source == "retiring":
                self.__record_completion_provenance_transition(
                    file.file_id, "retiring_identity_published", previous_identity, identity, "info",
                )
            elif previous_identity != identity:
                self.__record_completion_provenance_transition(
                    file.file_id, "identity_bound", previous_identity, identity, "info",
                )
        elif previous_published == published and previous_identity is not None:
            # An equal effective snapshot is the same committed publication,
            # even when a routine model rebuild no longer has the transient
            # overlay that originally established its provenance.  Keep the
            # retirement identity until the controller consumes it at an
            # explicit completion/reset boundary.  A changed publication
            # still drops it below, so stale identity can never authorize a
            # different rendered root.
            self.__published_file_job_identities[file.file_id] = previous_identity
            if debug_preserve_enabled:
                self.__record_completion_provenance_transition(
                    file.file_id, "equal_publication_preserved", previous_identity,
                    previous_identity, "debug",
                )
        else:
            self.__published_file_job_identities.pop(file.file_id, None)
            if previous_identity is not None:
                self.__record_completion_provenance_transition(
                    file.file_id, "changed_unbound_publication", previous_identity, None, "info",
                )
        self.__published_files_by_id[file.file_id] = published
        if previous_published is not None and \
                file.parent is None and \
                (previous_published.state == ModelFile.State.DOWNLOADING or (
                    previous_published.state == ModelFile.State.DOWNLOADED and
                    isinstance(selected, tuple) and len(selected) == 3 and
                    selected[0] == file.file_id and selected[1] == file.path_pair_id and
                    selected[2] == file.full_path
                )) and \
                published.state == ModelFile.State.DEFAULT and \
                self.__completion_provenance_trace_is_enabled("info") and \
                callable(self.__completion_provenance_trace_recorder):
            try:
                def state_name(value: object) -> str | None:
                    return value.name.lower() if isinstance(value, ModelFile.State) else None

                identity_is_valid = isinstance(identity, tuple) and len(identity) == 2 and \
                    type(identity[0]) is int and identity[0] >= 0 and \
                    isinstance(identity[1], str) and bool(identity[1])
                snapshot = {
                    "schema": "model_published_snapshot_transition.v1",
                    "caller": caller,
                    "basis": identity_source if identity_is_valid and
                        identity_source in {"active", "structural", "retiring"} else "base",
                    "raw_state": state_name(file.state),
                    "before_state": state_name(previous_published.state),
                    "after_state": state_name(published.state),
                    "before_download_progress": completion_counter(previous_published.download_progress, 100),
                    "after_download_progress": completion_counter(published.download_progress, 100),
                    "before_display_transferred_size": completion_counter(previous_published.display_transferred_size),
                    "after_display_transferred_size": completion_counter(published.display_transferred_size),
                    "before_display_size_total": completion_counter(previous_published.display_size_total),
                    "after_display_size_total": completion_counter(published.display_size_total),
                    "before_local_size": completion_counter(previous_published.local_size),
                    "after_local_size": completion_counter(published.local_size),
                    "before_coverage": completion_boolean(previous_published.complete_local_coverage),
                    "after_coverage": completion_boolean(published.complete_local_coverage),
                    "explicit_stop": completion_boolean(published.explicitly_stopped),
                    "overlay_present": overlay is not None,
                }
                if publication_context is not None:
                    snapshot["publication_context"] = publication_context
                self.__record_completion_provenance_transition(
                    file.file_id, "published_state_rollback", previous_identity,
                    identity if identity_is_valid else None, "info",
                    publication_snapshot=snapshot, gate_checked=True,
                )
            except Exception:
                pass
        return published

    def private_selected_publication(self, file_id: str) -> Optional[dict[str, object]]:
        """Diagnostic materialization facts for the exact published object."""
        try:
            item = getattr(self, "_Model__private_selected_publication", None)
            if isinstance(item, tuple) and len(item) == 2 and \
                    self.__published_files_by_id.get(file_id) is item[0]:
                return dict(item[1])
        except Exception:
            pass
        return None

    def start_download_snapshots(self) -> None:
        """Attach readers once under writer ownership, never to a private build."""
        if self.__downloads is None:
            self.__downloads = DownloadSnapshot.capture(
                self.__version, self.__scope_versions,
                ((self.__files_by_id[key], row) for key, row in self.__published_files_by_id.items()),
            )

    @property
    def downloads(self) -> DownloadSnapshot | None:
        return self.__downloads

    def published_file(self, file_id: str) -> Optional[ModelFile]:
        """Return the model-owned effective root published at its last revision.

        Callers must hold the controller model lock.  The returned object is a
        private immutable-by-convention transport snapshot, never a live root.
        """
        return self.__published_files_by_id.get(file_id)

    def published_file_with_job_identity(
            self, file_id: str,
    ) -> tuple[Optional[ModelFile], Optional[tuple[int, str]]]:
        """Return a published root and its provenance from one lock scope.

        Callers must hold the controller model lock.  Keeping the snapshot and
        identity read in one Model operation prevents completion reconciliation
        from pairing values from different publication boundaries.
        """
        return (
            self.__published_files_by_id.get(file_id),
            self.__published_file_job_identities.get(file_id),
        )

    def published_file_job_identity(self, file_id: str) -> Optional[tuple[int, str]]:
        """Return the identity bound when the effective root was committed.

        The binding is publication provenance, not a claim about the current
        base root.  It is present only when the corresponding snapshot was
        committed while an admitted live overlay (or its immediate retirement
        replacement) established that exact LFTP identity.
        """
        return self.__published_file_job_identities.get(file_id)

    def clear_published_file_job_identity_if_matches(
            self, file_id: str, expected_job_identity: tuple[int, str],
    ) -> bool:
        """Forget provenance only when it still belongs to one job identity.

        A successful terminal/no-diff completion or an explicit reset consumes
        the one retirement handoff represented by this identity.  The
        browser-facing snapshot remains available until the next publication.
        """
        if self.__published_file_job_identities.get(file_id) != expected_job_identity:
            return False
        self.__published_file_job_identities.pop(file_id, None)
        self.__record_completion_provenance_transition(
            file_id, "identity_consumed", expected_job_identity, None, "info",
        )
        return True

    def clear_published_file_job_identity_if_replaced(
            self, file_id: str, replacement_job_identity: tuple[int, str],
    ) -> bool:
        """Revoke older publication provenance when a newer job is observed."""
        current_identity = self.__published_file_job_identities.get(file_id)
        if not isinstance(current_identity, tuple) or len(current_identity) != 2 or \
                type(current_identity[0]) is not int or current_identity[0] < 0 or \
                not isinstance(current_identity[1], str) or not current_identity[1] or \
                not isinstance(replacement_job_identity, tuple) or \
                len(replacement_job_identity) != 2 or \
                type(replacement_job_identity[0]) is not int or \
                replacement_job_identity[0] < 0 or \
                not isinstance(replacement_job_identity[1], str) or \
                not replacement_job_identity[1]:
            return False
        if current_identity == replacement_job_identity or \
                replacement_job_identity[0] < current_identity[0]:
            return False
        self.__published_file_job_identities.pop(file_id, None)
        self.__record_completion_provenance_transition(
            file_id, "identity_replaced", current_identity, None, "info",
        )
        return True

    def __full_effective_file(self, file: ModelFile) -> ModelFile:
        """Freeze a recursive legacy callback record outside the hot path."""
        published = file.detached_snapshot()
        overlay = self.__active_progress_overlays.get(file.file_id)
        if overlay is not None:
            published.download_progress = overlay.download_progress
            published.transferred_size = overlay.transferred_size
            published.downloading_speed = overlay.downloading_speed
            published.eta = overlay.eta
        self.__project_startup_folder_queue(published)
        return published

    def __project_startup_folder_queue(self, file: ModelFile) -> None:
        if file.is_dir and file.state == ModelFile.State.DEFAULT and not file.explicitly_stopped and \
                not (file.complete_local_coverage or file.final_move_active or file.final_move_succeeded) and \
                file.file_id in self.__pending_startup_folders:
            file.state = ModelFile.State.QUEUED
            # The saved intent is a Queue request, with no transfer counter
            # until the current source and staged prefix have been verified.
            file.transferred_size = None
            file.download_progress = None
            file.display_transferred_size = None
            file.display_size_total = None

    def has_startup_folder_queue(self, file_id: str) -> bool:
        return file_id in self.__pending_startup_folders

    def __remove_startup_folder_queue(self, file_id: str) -> None:
        if file_id in self.__pending_startup_folders:
            self.__pending_startup_folders.remove(file_id)
            self.__startup_folder_generation += 1

    def retire_startup_folder_queue(self, file_id: str) -> None:
        """Publish the current scan state when a saved request cannot resume."""
        if file_id not in self.__pending_startup_folders:
            return
        file = self.__files_by_id.get(file_id)
        published = self.__published_files_by_id.get(file_id)
        corrected = file is not None and published is not None and file.state != published.state
        old_legacy = self.__full_effective_file(file) if corrected and self.__file_listeners() else None
        self.__remove_startup_folder_queue(file_id)
        if corrected:
            self.__refresh_published_file(file, caller="startup_folder_queue_retired")
            global_version, scope_version = self.__advance_version(file)
            if old_legacy is not None:
                self.__notify_legacy_publication_change(old_legacy, self.__full_effective_file(file))
            self.__notify_versioned_change(file, global_version, scope_version)

    @property
    def version(self) -> int:
        return self.__version

    @property
    def file_count(self) -> int:
        """O(1) root-file cardinality for local diagnostics."""
        return len(self.__files_by_id)

    @property
    def tree_file_count(self) -> int:
        return self.__tree_file_count

    @property
    def downloaded_timestamp_overlay_generation(self) -> int:
        return self.__downloaded_timestamp_overlay_generation

    def set_downloaded_timestamp_overlay_generation(self, value: int) -> None:
        self.__downloaded_timestamp_overlay_generation = value if type(value) is int and value >= 0 else 0

    def set_tree_file_count(self, value: int) -> None:
        self.__tree_file_count = value if type(value) is int and value >= 0 else 0

    @property
    def listener_count(self) -> int:
        """O(1) current listener cardinality without exposing listeners."""
        with self.__listeners_lock:
            return len(self.__listeners)

    @property
    def structure_generation(self) -> int:
        return self.__structure_generation

    def scope_version(self, path_pair_id: Optional[str]) -> int:
        """Version for one path-pair; unrelated pair mutations do not advance it."""
        return self.__scope_versions.get(path_pair_id, 0)

    def has_root_file(self, file_id: str) -> bool:
        return file_id in self.__files_by_id

    def has_pairless_roots(self) -> bool:
        return self.__pairless_root_count != 0

    def retain_unpublished_move_pending(self, file_id: str, pending: bool) -> None:
        """Preserve the native move phase even when publication fails."""
        file = self.get_file(file_id)
        if file.final_move_pending != pending:
            file.final_move_pending = pending
            self.__structure_generation += 1
            if self.__downloads is not None:
                # The ordinary replacement failed, but the committed phase
                # must still have its own revision for readers to agree.
                version, scope = self.__advance_version(file)
                self.__notify_versioned_change(file, version, scope, isolated_failures=[0])

    def iter_files(self) -> Iterator[ModelFile]:
        """Read-only live root iterator; callers hold the controller model lock."""
        return iter(self.__files_by_id.values())

    def iter_file_items(self) -> Iterator[tuple[str, ModelFile]]:
        """Read live roots and their indexed IDs in insertion order under the model lock."""
        return iter(self.__files_by_id.items())

    def iter_files_by_id(self) -> Iterator[ModelFile]:
        """Stable canonical root order without allocating/sorting a snapshot."""
        return (self.__files_by_id[file_id] for file_id in self.__ordered_file_ids)

    @property
    def command_revision(self) -> object:
        """Identity of the ordered command paths, independent of progress and row versions."""
        if self.__command_revision is None:
            self.__command_revision = object()
        return self.__command_revision

    @staticmethod
    def __same_command_paths(old: ModelFile, new: ModelFile) -> bool:
        # Equal ordered names and scopes imply equal full paths down the tree.
        # Reused mutable objects and custom child traversal require a fresh index.
        pending = [(old, new)]
        while pending:
            before, after = pending.pop()
            if (before is after or type(before) is not ModelFile or type(after) is not ModelFile
                    or before.name != after.name or before.path_pair_id != after.path_pair_id
                    or before.child_count != after.child_count):
                return False
            if before.child_count:
                pending.extend(zip(before.iter_children(), after.iter_children()))
        return True

    def rendered_command_identities(
            self, *, limit: int | None = None, reuse_committed: bool = False,
    ) -> tuple[ModelFileCommandIdentity, ...] | None:
        """Capture rendered identities in the command layer's established order."""
        if limit is not None and len(self.__ordered_file_ids) > limit:
            return None
        identities: list[ModelFileCommandIdentity] = []
        seen: set[str] = set()
        # Only the command publisher reads committed branches. Ad hoc callers
        # and bounded additions always validate the exact current tree.
        reuse = reuse_committed and limit is None
        for index in reversed(range(len(self.__ordered_file_ids))):
            key = self.__ordered_file_ids[index]
            branch = self.__command_branches.get(key) if reuse else None
            if branch is not None:
                identities.extend(branch)
                continue
            root = self.__files_by_id[key]
            cacheable = reuse and type(root) is ModelFile and root.child_count > 0
            start = len(identities)
            frontier = [root]
            while frontier:
                file = frontier.pop()
                file_id = file.file_id
                if limit is not None:
                    if (len(identities) + 1 + index + len(frontier) + file.child_count > limit or file_id in seen
                            or file_id != ModelFile.build_file_id(file.full_path, file.path_pair_id)):
                        return None
                    seen.add(file_id)
                identities.append((file_id, file.name, file.path_pair_id))
                if type(file) is not ModelFile:
                    cacheable = False
                    frontier.extend(file.get_children())
                elif file.child_count:
                    frontier.extend(file.iter_children())
            if cacheable:
                self.__command_branches[key] = tuple(identities[start:])
        return tuple(identities)

    def scoped_root_page(
            self, path_pair_id: Optional[str], limit: int, after_id: Optional[str],
    ) -> tuple[int, list[tuple[str, ModelFile]], bool]:
        """Read a bounded identity page under the controller model lock."""
        ids = self.__ordered_file_ids
        files = self.__files_by_id
        if path_pair_id is None:
            lower, upper = 0, len(ids)
            total = self.__pairless_root_count
            all_match = total == upper
        else:
            # Scoped JSON IDs share the prefix ending in the path's opening quote.
            prefix = ModelFile.build_file_id("", path_pair_id)[:-2]
            lower = bisect_left(ids, prefix)
            upper = bisect_left(ids, prefix[:-1] + chr(ord(prefix[-1]) + 1), lo=lower)
            all_match = self.__pairless_root_count == 0
            # Legacy IDs are plain filenames and may resemble a scoped JSON ID.
            total = upper - lower if all_match else sum(
                files[ids[index]].path_pair_id == path_pair_id for index in range(lower, upper)
            )
        if total == 0:
            return 0, [], False
        start = lower if after_id is None else bisect_right(ids, after_id, lower, upper)
        limit = max(0, limit)
        keys = (ids[index] for index in range(start, upper))
        rows = ((key, files[key]) for key in keys)
        page = list(islice((row for row in rows if all_match or row[1].path_pair_id == path_pair_id), limit + 1))
        return total, page[:limit], len(page) > limit

    @classmethod
    def compose_candidate(
            cls, live_model: "Model", removed_file_ids: Set[str], replacement_files: Iterable[ModelFile],
            tree_file_count: int, downloaded_timestamp_overlay_generation: Optional[int] = None,
    ) -> "Model":
        """Build an unobserved candidate reusing untouched live root objects.

        The updater holds its model lock while composing this short-lived
        transaction input.  Deliberately bypassing ``add_file`` preserves the
        live model's listeners and versions until the normal diff/lifecycle
        path decides which selected roots to publish.
        """
        if downloaded_timestamp_overlay_generation is not None and \
                live_model.downloaded_timestamp_overlay_generation != downloaded_timestamp_overlay_generation:
            raise ModelError("Cannot reuse roots rendered with a stale downloaded timestamp overlay")
        candidate = cls()
        candidate.logger = live_model.logger
        candidate.set_downloaded_timestamp_overlay_generation(
            live_model.downloaded_timestamp_overlay_generation
            if downloaded_timestamp_overlay_generation is None else downloaded_timestamp_overlay_generation
        )
        for file in live_model.iter_files():
            if file.file_id not in removed_file_ids:
                candidate.__insert_candidate_file(file)
        for file in replacement_files:
            candidate.__insert_candidate_file(file)
        candidate.set_tree_file_count(tree_file_count)
        return candidate

    def __owner_addition_fence(self) -> tuple:
        return (self.__version, self.__structure_generation, self.__downloaded_timestamp_overlay_generation,
                self.__startup_folder_generation,
                tuple(self.__active_progress_overlays.items()),
                tuple(self.__active_progress_overlay_lifecycle_epochs.items()),
                tuple(self.__active_progress_overlay_job_identities.items()),
                self.__authoritative_root_replacement is not None, self.__suppress_active_progress_clear,
                bool(self.__retiring_progress_overlay_job_identities))

    def prepare_owner_additions(
            self, rendered: "Model", selected: frozenset[str], expected_timestamp_generation: int,
    ) -> Optional[_PreparedOwnerAdditions]:
        """Prepare bounded, independently covered new local roots without notification."""
        if (not selected or len(selected) > 8 or len(self.__active_progress_overlays) > 16
                or self.__retiring_progress_overlay_job_identities or self.__authoritative_root_replacement is not None
                or self.__suppress_active_progress_clear or
                self.__downloaded_timestamp_overlay_generation != expected_timestamp_generation
                or rendered.__downloaded_timestamp_overlay_generation != expected_timestamp_generation
                or selected.intersection(self.__files_by_id)
                or rendered.__files_by_id.keys() != selected):
            return None
        roots = tuple(rendered.__files_by_id[key] for key in sorted(selected))
        if any(root.parent is not None or root.path_pair_id is None for root in roots):
            return None
        count = 0
        work = list(roots)
        while work:
            file = work.pop()
            count += 1
            if (type(file) is not ModelFile or not file.local_present or file.remote_present or file.remote_has_transferable_content
                    or file.final_move_pending or file.final_move_succeeded or file.explicitly_stopped
                    or file.is_stoppable or count + len(work) + file.child_count > 64):
                return None
            work.extend(file.iter_children())
        if rendered.tree_file_count != count:
            return None
        # The existing lifecycle pass needs a prospective root index. Share
        # unaffected trees and copy only their indexing containers.
        shape = Model()
        shape.logger = self.logger
        shape.set_downloaded_timestamp_overlay_generation(expected_timestamp_generation)
        shape.__files_by_id = dict(self.__files_by_id)
        shape.__ordered_file_ids = list(self.__ordered_file_ids)
        shape.__file_ids_by_name = dict(self.__file_ids_by_name)
        shape.__pairless_root_count = self.__pairless_root_count
        shape.set_tree_file_count(self.__tree_file_count + count)
        roots = copy.deepcopy(roots)
        normalizer = Model(root.file_id for root in roots if self.has_startup_folder_queue(root.file_id))
        published: dict[str, ModelFile] = {}
        scope_versions: dict[str | None, int] = {}
        notifications: list[tuple[ModelFile, ModelFile, int, int]] = []
        for name in {root.name for root in roots}:
            shape.__file_ids_by_name[name] = set(self.__file_ids_by_name.get(name, ()))
        for offset, root in enumerate(roots, 1):
            shape.__insert_candidate_file(root)
            normalizer.add_file(root)
            published[root.file_id] = normalizer.__published_files_by_id[root.file_id]
            scope_version = scope_versions.get(root.path_pair_id, self.scope_version(root.path_pair_id)) + 1
            scope_versions[root.path_pair_id] = scope_version
            notifications.append((root, normalizer.__full_effective_file(root), self.__version + offset, scope_version))
        return _PreparedOwnerAdditions(self, self.__owner_addition_fence(), shape, published,
                                       scope_versions, tuple(notifications))

    def owner_additions_current(self, prepared: _PreparedOwnerAdditions) -> bool:
        return (prepared.owner is self and not prepared.committed and len(self.__active_progress_overlays) <= 16
                and prepared.fence == self.__owner_addition_fence())

    def install_prevalidated_owner_additions(self, prepared: _PreparedOwnerAdditions) -> None:
        """Owner-only install after both preparations pass under the same locks."""
        self.__files_by_id = prepared.shape.__files_by_id
        self.__ordered_file_ids = prepared.shape.__ordered_file_ids
        self.__file_ids_by_name = prepared.shape.__file_ids_by_name
        self.__tree_file_count = prepared.shape.__tree_file_count
        self.__published_files_by_id.update(prepared.published)
        self.__scope_versions.update(prepared.scope_versions)
        self.__version = prepared.notifications[-1][2]
        snapshot = self.__downloads
        if snapshot is not None:
            for file, _, version, scope_version in prepared.notifications:
                snapshot = snapshot.apply(file, prepared.published[file.file_id], version, scope_version)
            self.__downloads = snapshot
        self.__structure_generation += len(prepared.notifications) + 1
        self.__command_revision = None
        prepared.committed = True

    def dispatch_owner_additions(self, prepared: _PreparedOwnerAdditions) -> Optional[dict[str, int]]:
        """Dispatch once after paired commit. Observer failure cannot undo publication."""
        if prepared.owner is not self or not prepared.committed or prepared.dispatched:
            return None
        prepared.dispatched = True
        legacy_failures = version_failures = 0
        scoped_failures = [0]
        for root, legacy, global_version, scope_version in prepared.notifications:
            callback = self.__version_publication_callback
            if callable(callback):
                try:
                    callback(global_version, scope_version)
                except Exception:
                    version_failures += 1
            with self.__listeners_lock:
                listeners = tuple(self.__listeners)
            for listener in listeners:
                try:
                    listener.file_added(legacy)
                except Exception:
                    legacy_failures += 1
            self.__notify_versioned_change(root, global_version, scope_version, isolated_failures=scoped_failures)
        return {"version_hook": version_failures, "legacy": legacy_failures, "scoped": scoped_failures[0]}

    def add_unpublished_candidate_root(self, file: ModelFile) -> None:
        """Insert a private render root while preserving its build version."""
        self.__insert_candidate_file(file)
        self.__advance_version(file)

    def __insert_candidate_file(self, file: ModelFile) -> None:
        """Insert a root reference without notifications/version mutation."""
        file_id = file.file_id
        if file_id in self.__files_by_id:
            raise ModelError("Duplicate root while composing model candidate")
        self.__command_revision = None
        self.__files_by_id[file_id] = file
        self.__pairless_root_count += file.path_pair_id is None
        self.__structure_generation += 1
        insort(self.__ordered_file_ids, file_id)
        self.__file_ids_by_name.setdefault(file.name, set()).add(file_id)

    def __notify_versioned_change(
            self, file: ModelFile, global_version: int, scope_version: int,
            *, isolated_failures: Optional[list[int]] = None,
    ) -> None:
        """Notify optional lightweight listeners after a model mutation.

        The historic IModelListener contract transports ModelFile instances.
        New scoped web listeners intentionally consume only this primitive
        identity/version notification so a slow browser cannot retain models.
        """
        scope_id = file.path_pair_id
        file_id = file.file_id
        with self.__listeners_lock:
            listeners = list(self.__listeners)
        for listener in listeners:
            try:
                callback = getattr(listener, "model_version_changed", None)
                if callable(callback):
                    callback(scope_version, scope_id, file_id)
            except Exception:
                if isolated_failures is None:
                    raise
                isolated_failures[0] += 1
            # Optional additive atomic callback. Scoped consumers must receive
            # both captured versions before publishing event availability.
            try:
                publication_callback = getattr(listener, "model_version_published", None)
                if callable(publication_callback):
                    publication_callback(scope_version, global_version, scope_id, file_id)
            except Exception:
                if isolated_failures is None:
                    raise
                isolated_failures[0] += 1

    def __notify_legacy_publication_change(
            self, old_file: Optional[ModelFile], new_file: ModelFile,
    ) -> None:
        """Send legacy consumers the same committed projection as scoped ones."""
        if old_file is None:
            return
        for listener in self.__file_listeners():
            listener.file_updated(old_file, new_file)

    def __notify_legacy_overlay_correction_if_needed(
            self, file_id: str, file: Optional[ModelFile],
    ) -> None:
        """Correct only a queued retained-overlay lifecycle replacement."""
        # A later healthy status can replace the live overlay before the
        # replacement lifecycle settles.  That is still active progress, not
        # the terminal/base correction the queued legacy record requires.
        if file_id in self.__active_progress_overlays:
            return
        old_file = self.__pending_legacy_overlay_corrections.pop(file_id, None)
        if old_file is not None and file is not None:
            self.__notify_legacy_publication_change(old_file, self.__full_effective_file(file))

    def __publish_overlay_change(
            self, file_id: str, file: Optional[ModelFile], *, caller: str,
            publication_context: Optional[dict[str, object]] = None,
    ) -> None:
        """Publish the committed projection before notifying either listener."""
        if file is None:
            self.__notify_legacy_overlay_correction_if_needed(file_id, None)
            return
        self.__refresh_published_file(file, caller=caller, publication_context=publication_context)
        global_version, scope_version = self.__advance_version(file)
        self.__notify_legacy_overlay_correction_if_needed(file_id, file)
        self.__notify_versioned_change(file, global_version, scope_version)

    def notify_summary_changed(self) -> None:
        """Wake compact-summary listeners without inventing a file mutation.

        Scan inventory freshness is derived alongside the model source graph,
        but an empty or failed scan may not change a visible root.  Summary
        listeners still need one bounded wake-up for that state transition.
        """
        with self.__listeners_lock:
            listeners = list(self.__listeners)
        for listener in listeners:
            callback = getattr(listener, "model_summary_changed", None)
            if callable(callback):
                callback()

    def __advance_version(self, file: ModelFile) -> tuple[int, int]:
        self.__version += 1
        scope_id = file.path_pair_id
        self.__scope_versions[scope_id] = self.scope_version(scope_id) + 1
        global_version = self.__version
        scope_version = self.__scope_versions[scope_id]
        if self.__downloads is not None:
            self.__downloads = self.__downloads.apply(
                file, self.__published_files_by_id.get(file.file_id), global_version, scope_version,
            )
        callback = self.__version_publication_callback
        if callable(callback):
            try:
                callback(global_version, scope_version)
            except Exception:
                pass
        return global_version, scope_version

    def set_version_publication_callback(
            self, callback: Optional[Callable[[int, int], None]],
    ) -> None:
        """Set one transient, best-effort callback before listener dispatch."""
        self.__version_publication_callback = callback if callable(callback) else None


    def active_progress_overlay(self, file_id: str) -> Optional[ActiveProgressOverlay]:
        return self.__active_progress_overlays.get(file_id)

    def single_active_progress_owner(self) -> Optional[tuple[str, ActiveProgressOverlay]]:
        """Return the sole owned counter when an empty poll has no row to identify it."""
        if len(self.__active_progress_overlay_job_identities) != 1:
            return None
        key = next(iter(self.__active_progress_overlay_job_identities))
        overlay = self.__active_progress_overlays.get(key)
        return None if overlay is None else (key, overlay)

    def active_progress_overlays_snapshot(self) -> Dict[str, ActiveProgressOverlay]:
        """Return a value snapshot for an atomic replacement transaction."""
        return dict(self.__active_progress_overlays)

    def active_progress_overlay_job_identities_snapshot(self) -> dict[str, tuple[int, str]]:
        """Return the live overlay job identities for one updater transaction."""
        return dict(self.__active_progress_overlay_job_identities)

    def matching_active_progress_overlays(
            self, snapshots: Dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]],
            lifecycle_epoch_for: Callable[[str], object],
            *, counterless_base_file_ids: AbstractSet[str] = frozenset(),
            continuing_mirror_file_ids: AbstractSet[str] = frozenset(),
    ) -> Set[str]:
        """Check already-authorized older-row protection at the next Model boundary."""
        matched: Set[str] = set()
        for file_id, (overlay, identity) in snapshots.items():
            file = self.__files_by_id.get(file_id)
            epoch = self.__active_progress_overlay_lifecycle_epochs.get(file_id)
            continuing_mirror = file_id in continuing_mirror_file_ids and identity[1] == "mirror"
            try:
                current_epoch = lifecycle_epoch_for(file_id)
            except Exception:
                continue
            if file is not None and type(epoch) is int and type(current_epoch) is int and epoch == current_epoch and \
                    self.__active_progress_overlays.get(file_id) == overlay and \
                    self.__active_progress_overlay_job_identities.get(file_id) == identity and \
                    self.__published_file_job_identities.get(file_id) == identity and \
                    self.__candidate_can_retain_active_projection(
                        file, allow_empty_local=True, max_progress=100,
                        bound_counters=overlay if continuing_mirror or file_id in counterless_base_file_ids else None,
                        allow_zero_base_counters=continuing_mirror,
                    ):
                matched.add(file_id)
        return matched

    def apply_with_active_progress_retained(
            self,
            operation: Callable[[], object],
            retire_file_ids: Optional[Set[str]] = None,
            *, pending_completion_ids: AbstractSet[str] = frozenset(),
    ) -> object:
        """Apply a replacement mutation without publishing an interim base.

        ModelUpdater uses this only after it has admitted the same live job
        for restoration across an authoritative replacement.  The normal
        mutation methods still own their notifications; their publication
        snapshots retain admitted overlays until the explicit restore or
        retirement decision immediately following the replacement.  Selected
        roots in ``retire_file_ids`` are removed before the operation so a
        replacement cannot publish their stale live projection while unrelated
        roots remain retained. An unchanged root awaiting verified placement
        keeps its admitted counters without a live transfer rate.
        """
        retired_file_ids = {
            file_id for file_id in (retire_file_ids or set())
            if isinstance(file_id, str)
        }
        retained_before = {
            file_id: self.__full_effective_file(file)
            for file_id in self.__active_progress_overlays
            if (file := self.__files_by_id.get(file_id)) is not None
        } if self.__active_progress_overlays and self.__file_listeners() else {}
        pending_before = {
            file_id: (self.__files_by_id.get(file_id), overlay)
            for file_id in pending_completion_ids
            if (overlay := self.__active_progress_overlays.get(file_id)) is not None
        }
        for file_id in retired_file_ids:
            identity = self.__active_progress_overlay_job_identities.get(file_id)
            if identity is not None:
                self.__retiring_progress_overlay_job_identities[file_id] = identity
            self.__active_progress_overlays.pop(file_id, None)
            self.__active_progress_overlay_job_identities.pop(file_id, None)
            self.__active_progress_overlay_lifecycle_epochs.pop(file_id, None)
            self.__pending_legacy_overlay_corrections.pop(file_id, None)
        self.__suppress_active_progress_clear += 1
        try:
            return operation()
        finally:
            self.__suppress_active_progress_clear -= 1
            for file_id in sorted(retired_file_ids):
                file = self.__files_by_id.get(file_id)
                if file is None:
                    continue
                previous_published = self.__published_files_by_id.get(file_id)
                completion_progress = None
                pending = pending_before.get(file_id)
                if (pending is not None and pending[0] is file and not file.explicitly_stopped
                        and file.state == ModelFile.State.DOWNLOADING):
                    overlay = pending[1]
                    completion_progress = ActiveProgressOverlay(
                        overlay.download_progress, overlay.transferred_size, None, None,
                    )
                new_published = self.__refresh_published_file(
                    file, caller="apply_with_active_progress_retained",
                    completion_progress=completion_progress,
                )
                if previous_published is not None and previous_published == new_published:
                    continue
                global_version, scope_version = self.__advance_version(file)
                self.__notify_versioned_change(file, global_version, scope_version)
            for file_id, old_file in retained_before.items():
                if file_id in self.__active_progress_overlays and file_id in self.__files_by_id:
                    self.__pending_legacy_overlay_corrections[file_id] = old_file
            for file_id in retired_file_ids:
                self.__retiring_progress_overlay_job_identities.pop(file_id, None)

    def apply_authoritative_root_replacement(
            self,
            operation: Callable[[], object],
            statuses_by_file_id: Dict[str, object],
            lifecycle_epoch_for: Callable[[str], object],
            *,
            protected_overlays: Optional[Dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]]] = None,
            counterless_base_file_ids: AbstractSet[str] = frozenset(),
            cached_mirror_owners: Optional[Dict[str, tuple[int, str]]] = None,
            pending_completion_matches: Optional[Callable[[str, tuple[int, str]], bool]] = None,
    ) -> object:
        """Apply reconciliation without letting a same-job root regress.

        Scans/builders own the candidate ModelFile.  This Model boundary owns
        whether its already-published progress projection survives that
        candidate.  A missing, stopped, queued, reset, invalid active root,
        replacement, or epoch mismatch retires the projection before the
        candidate is visible.
        """
        protected = self.matching_active_progress_overlays(
            protected_overlays or {}, lifecycle_epoch_for, counterless_base_file_ids=counterless_base_file_ids,
        )
        retire: Set[str] = set()
        pending_retirements: Set[str] = set()
        continuing_mirrors: Dict[str, tuple[int, str]] = {}
        for file_id, identity in self.__active_progress_overlay_job_identities.items():
            status = statuses_by_file_id.get(file_id)
            status_id = getattr(status, "id", None)
            status_type = getattr(getattr(status, "type", None), "value", None)
            status_identity = (status_id, status_type) if type(status_id) is int and \
                isinstance(status_type, str) else None
            transfer = getattr(status, "total_transfer_state", None)
            byte_count = getattr(transfer, "size_local", None)
            percent = getattr(transfer, "percent_local", None)
            # A large live transfer can publish positive bytes while its
            # integer percentage still rounds to zero.
            reset = byte_count <= 0 if type(byte_count) is int else type(percent) is int and percent <= 0
            state = getattr(status, "state", None)
            running = getattr(state, "name", None) == "RUNNING"
            if file_id in protected:
                # Only a missing filtered row or the independently admitted
                # older counterless owner may fall back to the current overlay.
                if status is None or (
                    running and type(status_id) is int and 0 <= status_id < identity[0]
                    and status_type == identity[1] and byte_count is None and percent is None
                ):
                    continue
                protected.discard(file_id)
            try:
                epoch = lifecycle_epoch_for(file_id)
            except Exception:
                epoch = None
            stored_epoch = self.__active_progress_overlay_lifecycle_epochs.get(file_id)
            # A bounded cached row can confirm the existing overlay's owner
            # while a poll is pending. It cannot establish a new projection.
            if (status is None and cached_mirror_owners is not None and identity[1] == "mirror"
                    and cached_mirror_owners.get(file_id) == identity
                    and self.__published_file_job_identities.get(file_id) == identity
                    and type(stored_epoch) is int and type(epoch) is int and stored_epoch == epoch):
                continuing_mirrors[file_id] = identity
                continue
            if status_identity != identity or not running or reset or \
                    (stored_epoch is not None and (
                        type(epoch) is not int or stored_epoch != epoch
                    )):
                retire.add(file_id)
                if (status is None and identity[1] == "mirror" and type(stored_epoch) is int
                        and epoch == stored_epoch and pending_completion_matches is not None
                        and pending_completion_matches(file_id, identity)):
                    pending_retirements.add(file_id)
            elif (status_type == "mirror" and type(stored_epoch) is int and epoch == stored_epoch
                  and type(byte_count) is int and byte_count > 0):
                continuing_mirrors[file_id] = identity
        # A post-replacement overlay can only be refreshed from a supplied
        # status. Capture those roots even if the operation adds an overlay.
        roots_before_replacement = {
            file_id: self.__files_by_id.get(file_id) for file_id in statuses_by_file_id
        }
        previous_replacement = self.__authoritative_root_replacement
        self.__authoritative_root_replacement = _AuthoritativeRootReplacement(protected, continuing_mirrors, {
            file_id: previous.transferred_size for file_id in retire
            if statuses_by_file_id.get(file_id) is None and (previous := self.__files_by_id.get(file_id)) is not None
            and type(previous.transferred_size) is int and previous.transferred_size >= 0
        })
        try:
            result = self.apply_with_active_progress_retained(operation, retire, pending_completion_ids=pending_retirements)
        finally:
            self.__authoritative_root_replacement = previous_replacement
        # Counters are continuity state; rate metadata is an observation of
        # the current status/candidate.  Keep the former monotonic while
        # publishing the latter from this replacement atomically.
        for file_id, overlay in tuple(self.__active_progress_overlays.items()):
            if file_id in retire or file_id in protected:
                continue
            status = statuses_by_file_id.get(file_id)
            file = self.__files_by_id.get(file_id)
            if status is None or file is None:
                continue
            identity = self.__active_progress_overlay_job_identities.get(file_id)
            continuing_mirror = identity is not None and identity == continuing_mirrors.get(file_id)
            previous = roots_before_replacement.get(file_id)
            if previous is not file and not self.__replacement_can_retain_active_projection(
                    previous, file, continuing_mirror=continuing_mirror):
                if isinstance(identity, tuple):
                    self.clear_active_progress_overlay_if_job_identity_matches(
                        file_id, identity,
                    )
                continue
            transfer = getattr(status, "total_transfer_state", None)
            speed = getattr(file, "downloading_speed", None)
            eta = getattr(file, "eta", None)
            if speed is None:
                speed = getattr(transfer, "speed", None)
            if eta is None:
                eta = getattr(transfer, "eta", None)
            candidate_progress = getattr(file, "download_progress", None)
            candidate_transferred = getattr(file, "transferred_size", None)
            progress = overlay.download_progress
            transferred = overlay.transferred_size
            if type(candidate_progress) is int and candidate_progress > 0 and \
                    (type(progress) is not int or candidate_progress > progress):
                progress = candidate_progress
            if type(candidate_transferred) is int and candidate_transferred > 0 and \
                    (type(transferred) is not int or candidate_transferred > transferred):
                transferred = candidate_transferred
            refreshed = ActiveProgressOverlay(progress, transferred, speed, eta)
            if refreshed == overlay:
                continue
            self.__active_progress_overlays[file_id] = refreshed
            self.__publish_overlay_change(file_id, file, caller="apply_authoritative_root_replacement")
        return result

    @staticmethod
    def __candidate_can_retain_active_projection(
            file: ModelFile, *, allow_empty_local: bool = False, max_progress: int = 99,
            bound_counters: Optional[ActiveProgressOverlay] = None, allow_zero_base_counters: bool = False,
    ) -> bool:
        """Require a replacement root to retain a live LFTP projection."""
        if file.state != ModelFile.State.DOWNLOADING or \
                file.is_stoppable is not True or file.explicitly_stopped or \
                file.display_size_total is not None or \
                file.display_transferred_size is not None or \
                file.complete_local_coverage:
            return False

        progress = file.download_progress
        transferred = file.transferred_size
        if bound_counters is not None and (
                progress is None and transferred is None or
                allow_zero_base_counters and progress in (0, None) and transferred in (0, None)):
            # A proven live owner can have counters before the base model
            # has reconciled the same transfer's folder data.
            progress = bound_counters.download_progress
            transferred = bound_counters.transferred_size
        local_size = file.local_size
        remote_size = file.remote_size
        if type(local_size) is int and local_size <= 0 and not (allow_empty_local and local_size == 0):
            return False
        if progress is not None and (
                type(progress) is not int or not 0 <= progress <= max_progress
        ):
            return False
        if transferred is not None and (
                type(transferred) is not int or transferred < 0 or
                (type(remote_size) is int and transferred > remote_size)
        ):
            return False
        progress_valid = type(progress) is int and 0 <= progress <= max_progress
        transferred_valid = type(transferred) is int and transferred >= 0 and (
            remote_size is None or
            type(remote_size) is int and transferred <= remote_size
        )
        if not progress_valid and not transferred_valid:
            return False
        return (progress_valid and progress > 0) or (transferred_valid and transferred > 0)

    def __replacement_can_retain_active_projection(
            self, previous: Optional[ModelFile], file: ModelFile, *,
            protected: bool = False, continuing_mirror: bool = False,
    ) -> bool:
        if previous is not None and (protected or continuing_mirror) and (
                previous.is_dir != file.is_dir or previous.remote_size != file.remote_size or
                previous.remote_present and not file.remote_present):
            return False
        same_empty_local = previous is not None and previous.local_size == 0 and (
            protected or continuing_mirror and previous.is_dir and file.is_dir
        )
        return self.__candidate_can_retain_active_projection(
            file, allow_empty_local=same_empty_local, max_progress=100 if protected else 99,
            bound_counters=self.__active_progress_overlays.get(file.file_id) if continuing_mirror else None,
            allow_zero_base_counters=continuing_mirror,
        )

    def __prepare_root_replacement(self, file: ModelFile) -> None:
        """Apply the current replacement's base and overlay decisions before publication."""
        replacement = self.__authoritative_root_replacement
        if replacement is None:
            return
        file_id = file.file_id
        fallback = replacement.physical_base_fallbacks.get(file_id)
        if file.transferred_size is None and fallback is not None and type(file.local_size) is int and file.local_size >= fallback:
            file.transferred_size = fallback
        if file_id not in self.__active_progress_overlays:
            return
        confirmed_job = replacement.continuing_mirrors.get(file_id)
        continuing_mirror = confirmed_job is not None and \
            self.__active_progress_overlay_job_identities.get(file_id) == confirmed_job
        if not self.__replacement_can_retain_active_projection(
                self.__files_by_id.get(file_id), file, protected=file_id in replacement.protected,
                continuing_mirror=continuing_mirror,
        ):
            self.__active_progress_overlays.pop(file_id, None)
            self.__active_progress_overlay_job_identities.pop(file_id, None)
            self.__active_progress_overlay_lifecycle_epochs.pop(file_id, None)

    def clear_active_progress_overlays(
            self, *, publication_context: Optional[dict[str, object]] = None,
            publication_file_id: Optional[str] = None,
    ) -> None:
        """Discard live-only values and publish each affected root's base state."""
        if self.__suppress_active_progress_clear:
            return
        removed_file_ids = set(self.__active_progress_overlays)
        self.__active_progress_overlays = {}
        self.__active_progress_overlay_job_identities = {}
        self.__active_progress_overlay_lifecycle_epochs = {}
        for file_id in sorted(removed_file_ids):
            self.__publish_overlay_change(
                file_id, self.__files_by_id.get(file_id), caller="clear_active_progress_overlays",
                publication_context=publication_context if file_id == publication_file_id else None,
            )

    def withdraw_folder_progress_for_stop(self, file_id: str, lifecycle_epoch: int) -> None:
        """Revoke a running folder's overlay without republishing its old base."""
        published, owner = self.published_file_with_job_identity(file_id)
        overlay = self.__active_progress_overlays.get(file_id)
        if (published is None or published.state != ModelFile.State.DOWNLOADING or
                not published.is_dir or not published.is_stoppable or published.explicitly_stopped or
                owner is None or owner[1] != "mirror" or
                self.__active_progress_overlay_job_identities.get(file_id) != owner or
                self.__active_progress_overlay_lifecycle_epochs.get(file_id) != lifecycle_epoch or
                overlay is None or type(overlay.transferred_size) is not int or overlay.transferred_size <= 0 or
                published.transferred_size != overlay.transferred_size):
            return
        self.__active_progress_overlays.pop(file_id)
        self.__active_progress_overlay_job_identities.pop(file_id)
        self.__active_progress_overlay_lifecycle_epochs.pop(file_id)
        self.clear_published_file_job_identity_if_matches(file_id, owner)
        # Scoped readers can still read the last committed projection. The
        # normal stopped-row mutation will replace it with current scan evidence.
        self.__pending_legacy_overlay_corrections.pop(file_id, None)

    def clear_active_progress_overlays_except(self, preserved_file_ids: Set[str]) -> set[str]:
        """Clear only live projections outside one protected root set.

        The updater holds the Model lock while calling this method.  A stale
        status for one root must not retire a newer projection for another
        root in the same status poll.
        """
        preserved = {
            file_id for file_id in preserved_file_ids
            if isinstance(file_id, str)
        }
        removed_file_ids = set(self.__active_progress_overlays).difference(preserved)
        for file_id in removed_file_ids:
            self.__active_progress_overlays.pop(file_id, None)
            self.__active_progress_overlay_job_identities.pop(file_id, None)
            self.__active_progress_overlay_lifecycle_epochs.pop(file_id, None)
        for file_id in sorted(removed_file_ids):
            self.__publish_overlay_change(
                file_id, self.__files_by_id.get(file_id), caller="clear_active_progress_overlays_except",
            )
        return removed_file_ids

    def restore_active_progress_overlays(
            self,
            overlays: Dict[str, ActiveProgressOverlay],
            job_identities: Dict[str, tuple[int, str]],
    ) -> set[str]:
        """Restore protected live projections after an unrelated reconciliation.

        Only roots that still satisfy the direct-projection authority fence are
        restored.  The updater holds the Model lock while calling this method.
        """
        normalized: dict[str, ActiveProgressOverlay] = {}
        normalized_identities: dict[str, tuple[int, str]] = {}
        for file_id, overlay in overlays.items():
            identity = job_identities.get(file_id)
            file = self.__files_by_id.get(file_id)
            if not isinstance(file_id, str) or not isinstance(overlay, ActiveProgressOverlay) or \
                    not isinstance(identity, tuple) or len(identity) != 2 or \
                    type(identity[0]) is not int or identity[0] < 0 or \
                    not isinstance(identity[1], str) or not identity[1] or \
                    file is None or file.state != ModelFile.State.DOWNLOADING or \
                    not file.is_stoppable or file.explicitly_stopped or \
                    file.display_size_total is not None or file.display_transferred_size is not None:
                continue
            normalized[file_id] = overlay
            normalized_identities[file_id] = identity
        changed_root_ids = set(self.__active_progress_overlays).union(normalized)
        changed = {
            file_id for file_id in changed_root_ids
            if self.__active_progress_overlays.get(file_id) != normalized.get(file_id) or
            self.__active_progress_overlay_job_identities.get(file_id) != normalized_identities.get(file_id)
        }
        self.__active_progress_overlays = normalized
        self.__active_progress_overlay_job_identities = normalized_identities
        self.__active_progress_overlay_lifecycle_epochs = {
            file_id: self.__active_progress_overlay_lifecycle_epochs[file_id]
            for file_id in normalized if file_id in self.__active_progress_overlay_lifecycle_epochs
        }
        for file_id in sorted(changed):
            self.__publish_overlay_change(
                file_id, self.__files_by_id.get(file_id), caller="restore_active_progress_overlays",
            )
        return changed

    def clear_active_progress_overlay_if_job_identity_matches(
            self, file_id: str, job_identity: tuple[int, str],
    ) -> bool:
        """Clear one stale projection when it still belongs to ``job_identity``.

        The updater holds the Model lock while calling this method.  The
        identity fence makes replacement-job cleanup safe if a later
        publication has already installed a different root projection.
        """
        if self.__active_progress_overlay_job_identities.get(file_id) != job_identity:
            return False
        if file_id not in self.__active_progress_overlays:
            return False
        self.__active_progress_overlays.pop(file_id, None)
        self.__active_progress_overlay_job_identities.pop(file_id, None)
        self.__active_progress_overlay_lifecycle_epochs.pop(file_id, None)
        self.__publish_overlay_change(
            file_id, self.__files_by_id.get(file_id), caller="clear_active_progress_overlay_if_job_identity_matches",
        )
        return True

    def replace_active_progress_overlays(
            self, overlays: Dict[str, ActiveProgressOverlay], changed_root_ids: Set[str],
    ) -> set[str]:
        """Atomically replace live-only progress and notify scoped readers.

        Ordinary progress pulses intentionally do not call the legacy
        ``file_updated`` contract: that path requires recursive immutable
        records.  A retained-overlay lifecycle retirement is the exception
        and emits one corrective full-tree update through the clear path.
        """
        normalized = {
            file_id: overlay for file_id, overlay in overlays.items()
            if isinstance(file_id, str) and isinstance(overlay, ActiveProgressOverlay)
        }
        changed = {
            file_id for file_id in changed_root_ids
            if file_id in self.__files_by_id and
            self.__active_progress_overlays.get(file_id) != normalized.get(file_id)
        }
        self.__active_progress_overlays = normalized
        self.__active_progress_overlay_job_identities = {}
        self.__active_progress_overlay_lifecycle_epochs = {}
        for file_id in sorted(changed):
            self.__publish_overlay_change(
                file_id, self.__files_by_id[file_id], caller="replace_active_progress_overlays",
            )
        return changed

    def publish_active_lftp_root_counters(
            self, overlays: Dict[str, ActiveProgressOverlay],
            job_identities: Dict[str, tuple[int, str]],
            lifecycle_epoch_matches: Callable[[str], bool],
            lifecycle_epoch_for: Optional[Callable[[str], object]] = None,
    ) -> tuple[set[str], str]:
        """Publish fresh LFTP counters only onto already-authoritative roots.

        This is intentionally narrower than general overlay replacement.  It
        cannot establish download state, actions, topology, or display-union
        values; a failed admission clears the projection and leaves those
        concerns to the normal model reconciliation path.
        """
        normalized: dict[str, ActiveProgressOverlay] = {}
        normalized_identities: dict[str, tuple[int, str]] = {}
        identity_mismatches: dict[str, tuple[int, str]] = {}
        identity_rejected = False
        for file_id, overlay in overlays.items():
            identity = job_identities.get(file_id)
            file = self.__files_by_id.get(file_id)
            if not isinstance(file_id, str) or not isinstance(overlay, ActiveProgressOverlay) or \
                    not isinstance(identity, tuple) or len(identity) != 2 or \
                    type(identity[0]) is not int or not isinstance(identity[1], str) or \
                    identity[0] < 0 or not identity[1] or file is None:
                self.clear_active_progress_overlays()
                return set(), "job_identity"
            if not callable(lifecycle_epoch_matches) or not lifecycle_epoch_matches(file_id):
                self.clear_active_progress_overlays()
                return set(), "lifecycle_epoch"
            try:
                lifecycle_epoch = lifecycle_epoch_for(file_id) if callable(lifecycle_epoch_for) else None
            except Exception:
                lifecycle_epoch = None
            if callable(lifecycle_epoch_for) and type(lifecycle_epoch) is not int:
                self.clear_active_progress_overlays()
                return set(), "lifecycle_epoch"
            previous_epoch = self.__active_progress_overlay_lifecycle_epochs.get(file_id)
            if previous_epoch is not None and lifecycle_epoch is not None and previous_epoch != lifecycle_epoch:
                self.clear_active_progress_overlays()
                return set(), "lifecycle_epoch"
            previous_identity = self.__active_progress_overlay_job_identities.get(file_id)
            if previous_identity is not None and previous_identity != identity:
                identity_rejected = True
                # LFTP job ids are monotonic within the controller lifecycle.
                # A newer replacement must retire the old projection; an
                # older late row must leave the newer projection untouched.
                if identity[0] > previous_identity[0]:
                    identity_mismatches[file_id] = previous_identity
                continue
            if file.state != ModelFile.State.DOWNLOADING or not file.is_stoppable or \
                    file.explicitly_stopped or file.display_size_total is not None or \
                    file.display_transferred_size is not None:
                self.clear_active_progress_overlays()
                return set(), "root_authority"
            prior_overlay = self.__active_progress_overlays.get(file_id)
            if previous_identity == identity and prior_overlay is not None:
                # A delayed positive counter from the same live job must not
                # repaint an already-published root backwards.  Zero and
                # None remain explicit reset/unknown values; rate metadata is
                # intentionally always taken from the incoming status.
                progress = overlay.download_progress
                if type(progress) is int and progress > 0 and \
                        type(prior_overlay.download_progress) is int:
                    progress = max(progress, prior_overlay.download_progress)
                transferred_size = overlay.transferred_size
                if type(transferred_size) is int and transferred_size > 0 and \
                        type(prior_overlay.transferred_size) is int:
                    transferred_size = max(transferred_size, prior_overlay.transferred_size)
                overlay = ActiveProgressOverlay(
                    progress, transferred_size, overlay.downloading_speed, overlay.eta,
                )
            normalized[file_id] = overlay
            normalized_identities[file_id] = identity

        if identity_rejected:
            for file_id, previous_identity in sorted(identity_mismatches.items()):
                self.clear_active_progress_overlay_if_job_identity_matches(
                    file_id, previous_identity,
                )
            return set(), "job_identity"

        changed_root_ids = set(self.__active_progress_overlays).union(normalized)
        changed = {
            file_id for file_id in changed_root_ids
            if self.__active_progress_overlays.get(file_id) != normalized.get(file_id) or
            self.__active_progress_overlay_job_identities.get(file_id) != normalized_identities.get(file_id)
        }
        self.__active_progress_overlays = normalized
        self.__active_progress_overlay_job_identities = normalized_identities
        next_epochs: Dict[str, int] = {}
        if callable(lifecycle_epoch_for):
            for file_id in normalized:
                try:
                    epoch = lifecycle_epoch_for(file_id)
                except Exception:
                    continue
                if type(epoch) is int:
                    next_epochs[file_id] = epoch
        self.__active_progress_overlay_lifecycle_epochs = next_epochs
        for file_id in sorted(changed):
            self.__publish_overlay_change(
                file_id, self.__files_by_id.get(file_id), caller="publish_active_lftp_root_counters",
            )
        return changed, "accepted"

    def set_base_logger(self, base_logger: logging.Logger) -> None:
        self.logger = base_logger.getChild("Model")

    @staticmethod
    def __format_file_for_log(file: ModelFile) -> str:
        path_pair_id = getattr(file, "path_pair_id", None)
        if path_pair_id:
            return "{} [{}]".format(file.name, path_pair_id[:8])
        return file.name

    def __file_listeners(self) -> tuple[IModelListener, ...]:
        with self.__listeners_lock:
            return tuple(item for item in self.__listeners if not isinstance(item, VersionOnlyModelListener))

    def add_listener(self, listener: IModelListener) -> None:
        with self.__listeners_lock:
            if listener not in self.__listeners:
                self.__listeners.append(listener)

    def discard_listener(self, listener: IModelListener) -> bool:
        with self.__listeners_lock:
            if listener not in self.__listeners:
                return False
            self.__listeners.remove(listener)
            return True

    def remove_listener(self, listener: IModelListener) -> None:
        if not self.discard_listener(listener):
            self.logger.error("LftpModel: listener does not exist!")

    def add_file(
            self, file: ModelFile,
            *, structural_job_identity: Optional[tuple[int, str]] = None,
    ) -> None:
        """
        Add a file to the model
        :param file:
        :return:
        """
        self.clear_active_progress_overlays()
        self.logger.debug("LftpModel: Adding file '{}'".format(self.__format_file_for_log(file)))
        file_id = file.file_id
        if file_id in self.__files_by_id:
            raise ModelError("File already exists in the model")
        self.__command_revision = None
        self.__files_by_id[file_id] = file
        self.__pairless_root_count += file.path_pair_id is None
        self.__structure_generation += 1
        insort(self.__ordered_file_ids, file_id)
        if file.name not in self.__file_ids_by_name:
            self.__file_ids_by_name[file.name] = set()
        self.__file_ids_by_name[file.name].add(file_id)
        self.__refresh_published_file(
            self.__files_by_id[file_id], structural_job_identity, caller="add_file",
        )
        listeners = self.__file_listeners()
        legacy_published = self.__full_effective_file(self.__files_by_id[file_id]) if listeners else None
        global_version, scope_version = self.__advance_version(file)
        if legacy_published is not None:
            for listener in listeners:
                listener.file_added(legacy_published)
        self.__notify_versioned_change(self.__files_by_id[file_id], global_version, scope_version)

    def __resolve_file_id(self, identifier: str) -> str:
        if identifier in self.__files_by_id:
            return identifier
        matching_ids = self.__file_ids_by_name.get(identifier)
        if not matching_ids:
            raise ModelError("File does not exist in the model")
        if len(matching_ids) > 1:
            raise ModelError("File lookup is ambiguous in the model")
        return next(iter(matching_ids))

    def remove_file(self, filename: str) -> None:
        """
        Remove the file from the model
        :param filename:
        :return:
        """
        self.clear_active_progress_overlays()
        file_id = self.__resolve_file_id(filename)
        file = self.__files_by_id[file_id]
        published = self.__published_files_by_id.get(file_id) or self.__refresh_published_file(
            file, caller="remove_file",
        )
        listeners = self.__file_listeners()
        legacy_published = self.__full_effective_file(file) if listeners else None
        self.logger.debug("LftpModel: Removing file '{}'".format(self.__format_file_for_log(file)))
        self.__command_revision = None
        self.__command_branches.pop(file_id, None)
        del self.__files_by_id[file_id]
        self.__pairless_root_count -= file.path_pair_id is None
        self.__structure_generation += 1
        self.__ordered_file_ids.remove(file_id)
        self.__file_ids_by_name[file.name].remove(file_id)
        if not self.__file_ids_by_name[file.name]:
            del self.__file_ids_by_name[file.name]
        self.__published_files_by_id.pop(file_id, None)
        removed_identity = self.__published_file_job_identities.pop(file_id, None)
        if removed_identity is not None:
            self.__record_completion_provenance_transition(
                file_id, "published_root_removed", removed_identity, None, "info",
            )
        # A suppressed replacement can remove the root before its retained
        # overlay reaches a clear path.  It must never attach to a later root
        # that reuses the same canonical identity.
        self.__active_progress_overlays.pop(file_id, None)
        self.__active_progress_overlay_job_identities.pop(file_id, None)
        self.__active_progress_overlay_lifecycle_epochs.pop(file_id, None)
        self.__pending_legacy_overlay_corrections.pop(file_id, None)
        global_version, scope_version = self.__advance_version(file)
        if legacy_published is not None:
            for listener in listeners:
                listener.file_removed(legacy_published)
        self.__notify_versioned_change(file, global_version, scope_version)

    def update_file(
            self, file: ModelFile,
            *, structural_job_identity: Optional[tuple[int, str]] = None,
            publication_context: Optional[dict[str, object]] = None,
    ) -> None:
        """
        Update an already existing file
        :param file:
        :return:
        """
        self.__prepare_root_replacement(file)
        self.clear_active_progress_overlays(
            publication_context=publication_context,
            publication_file_id=file.file_id,
        )
        self.logger.debug("LftpModel: Updating file '{}'".format(self.__format_file_for_log(file)))
        file_id = file.file_id
        if file_id not in self.__files_by_id:
            raise ModelError("File does not exist in the model")
        old_file = self.__files_by_id[file_id]
        old_published = self.__published_files_by_id.get(file_id) or self.__refresh_published_file(
            old_file, caller="update_file_previous", publication_context=publication_context,
        )
        listeners = self.__file_listeners()
        legacy_old_published = self.__full_effective_file(old_file) if listeners else None
        new_file = file
        if (self.__command_revision is not None or file_id in self.__command_branches) and not self.__same_command_paths(
                old_file, new_file):
            self.__command_branches.pop(file_id, None)
            self.__command_revision = None
        self.__files_by_id[file_id] = new_file
        self.__pairless_root_count += (new_file.path_pair_id is None) - (old_file.path_pair_id is None)
        self.__structure_generation += 1
        self.__refresh_published_file(
            new_file, structural_job_identity, caller="update_file_candidate",
            publication_context=publication_context,
        )
        legacy_new_published = self.__full_effective_file(new_file) if listeners else None
        global_version, scope_version = self.__advance_version(new_file)
        if legacy_old_published is not None and legacy_new_published is not None:
            for listener in listeners:
                listener.file_updated(legacy_old_published, legacy_new_published)
        self.__notify_versioned_change(new_file, global_version, scope_version)

    def get_file(self, name: str) -> ModelFile:
        """
        Returns a copy of the file of the given name
        :param name:
        :return:
        """
        return self.__files_by_id[self.__resolve_file_id(name)]

    def get_file_item(self, identifier: str) -> tuple[str, ModelFile]:
        """Return the indexed identity and live root after one resolution."""
        file_id = self.__resolve_file_id(identifier)
        return file_id, self.__files_by_id[file_id]

    def get_file_names(self) -> Set[str]:
        return set(self.__file_ids_by_name.keys())

    def get_file_ids(self) -> Set[str]:
        return set(self.__files_by_id.keys())
