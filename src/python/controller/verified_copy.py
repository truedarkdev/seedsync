"""Prepare, verify and retire a single cross-device publication."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import ExitStack
import errno
from functools import partial
import os
import stat
import sys
from typing import Callable, cast

from . import placement_publication as fs, retirement_journal
from .move_copy_ownership import MoveCopyAdmission
from .placement_manifest import verify_published_tree
from .placement_scratch import ScratchCopy
from .placement_namespace import file_stamp
from .placement_strategy import MovePublicationDeferred, PublicationAttempt
from .private_move_copy import PreparedMoveCopy
from .retry_root_proof import RetryStageCopy, RetryStageRename


class VerifiedCopy:
    """Hold only this attempt's scratch state, including detached verification."""

    def __init__(self, attempt: PublicationAttempt):
        self.attempt = attempt
        self.src, self.dst, self.parent = attempt.source, attempt.destination, attempt.parent
        self.tracker, self.verifier = attempt.tracker, attempt.verifier
        self.owner = cast(fs.PreparedCopyPlacement | None, attempt.copy if attempt.prepared_root is not None else None)
        self.prepared: PreparedMoveCopy | None = None
        self.temporary: str | None = None
        self.scratch: ScratchCopy | None = None
        self.consumed = False
        self.created = self.detached = self.directory_fallback = False
        self.worker_final: os.stat_result | None = None
        self.observe("reserve_start", operation="reserve", side="destination_parent")
        stage = attempt.captured
        self.witness = stage.witness if isinstance(stage, RetryStageCopy) else retirement_journal.source_tree_witness(self.src)
        if file_stamp(self.witness.root_stat) != file_stamp(attempt.identity):
            raise MovePublicationDeferred()
        if isinstance(stage, RetryStageRename):
            fs.require_retry_stage_rename(self.src, self.dst, stage)
        self.on_worker = isinstance(stage, RetryStageCopy) and sys.platform.startswith("linux")

    def observe(self, phase: str, error: BaseException | None = None, *,
                operation: str | None = None, side: str = "destination") -> None:
        fs.record_publication(self.tracker, self.src, self.dst, self.parent, phase, error,
                               temporary_path=self.temporary, temporary_created=self.created, operation=operation, side=side)

    def publish(self) -> None:
        with ExitStack() as anchors:
            self._run(anchors)

    def _run(self, anchors: ExitStack) -> None:
        failed = True
        try:
            self._prepare(anchors)
            self.created = True
            self.observe("create_temporary", side="destination_parent")
            self.observe("copy", side="temporary")
            assert self.temporary is not None
            if self.prepared is not None:
                self.manifest = self.prepared.manifest
            else:
                assert self.scratch is not None
                self.manifest = self.scratch.manifest
                self.scratch.require_current()
            self.settle_verified_copy(self._publish_temporary())
            failed = False
        finally:
            if self.prepared is None:
                scratch = self.scratch
                fs.clean_scratch(self.tracker, self.src, self.dst, self.parent,
                                 scratch.payload if scratch and not self.consumed else None,
                                 scratch.root if scratch else None, scratch.tree if scratch else None, self.created, failed)
            elif not self.detached:
                assert self.owner is not None
                self.owner.finish_prepared_copy()

    def _prepare(self, anchors: ExitStack) -> None:
        try:
            if self.owner is not None:
                self._prepare_owned(self.owner)
                return
            copy = partial(fs.copy_to_publish_temporary, self.src, self.parent, anchors=anchors)
            if self.tracker is not None:
                copy = partial(copy, mutation_tracker=self.tracker, destination_path=self.dst)
            lane = self.attempt.copy
            result = copy() if lane is None else lane.copy_private(copy)
            if not isinstance(result, ScratchCopy):
                raise MovePublicationDeferred()
            self.scratch = result
            self.temporary = result.payload.path
        except MovePublicationDeferred:
            raise
        except BaseException as error:
            fs.record_publication(self.tracker, self.src, self.dst, self.parent,
                                   "create_temporary", error, side="destination_parent")
            raise

    def _prepare_owned(self, owner: fs.PreparedCopyPlacement) -> None:
        stage, root = self.attempt.captured, self.attempt.prepared_root
        assert root is not None
        self.admission = MoveCopyAdmission(
            self.src, self.dst, root, self.witness, stage.final_parent if stage else os.lstat(root),
            source_mount_check=fs.reject_nested_mounts_or_reparse_points if self.on_worker else None,
        )
        copy_file = fs.copy_regular_file_to_temporary
        if stat.S_ISDIR(self.witness.root_stat.st_mode):
            if not self.on_worker:
                fs.reject_nested_mounts_or_reparse_points(self.src)
        else:
            copy_file = partial(copy_file, follow_source_descriptor=True)
        try:
            self.prepared = owner.prepare_copy(self.admission, copy_file)
        except OSError as error:
            if isinstance(error, (FileNotFoundError, BlockingIOError)) or error.errno == errno.EAGAIN:
                raise MovePublicationDeferred() from error
            raise
        if self.prepared is None:
            raise MovePublicationDeferred()
        self.temporary = self.prepared.path
        self._dispatch_prepared()
        if self.on_worker and fs.has_linux_mountpoint_at_or_below(self.src):
            raise OSError(errno.EXDEV, "mounted path appeared before copy publication", self.src)
        owner.bind_prepared_source(self.prepared_source_current)

    def prepared_source_current(self) -> bool:
        owner, payload, admission = self.owner, self.prepared, self.admission
        assert owner is not None and payload is not None
        try:
            return (owner.verify_prepared_copy() is True
                    and (fs.same_path_identity(payload.path, payload.identity) if self.directory_fallback else payload.is_current())
                    and fs.same_path_identity(admission.parent, admission.parent_stat)
                    and owner.private_copy_root(self.src, self.dst, self.attempt.identity.st_mode) == admission.parent
                    and admission.stage_is_current() and self._roots_current())
        except OSError:
            return False

    def _roots_current(self) -> bool:
        binding = self.attempt.retirement
        return binding is None or retirement_journal.roots_proof(self.src, self.dst, binding.roots) == self.attempt.roots

    def _dispatch_prepared(self) -> None:
        binding = self.attempt.retirement
        defer = getattr(self.verifier, "defer_prepared_publication", None)
        assert self.prepared is not None
        if (self.on_worker and binding is not None and binding.path is not None and self.tracker is not None
                and self.prepared.tree_identity is not None and callable(defer)
                and getattr(self.verifier, "prepared_publication_rejection", None) is None):
            self.manifest = self.prepared.manifest
            defer(self.dst, self.tracker, self.publish_and_verify, self._settle_worker)
            self.detached = True
            raise MovePublicationDeferred()

    def publish_and_verify(self, parent_fd: int, scratch_fd: int, permit: fs.CopyPublicationPermit,
                        remember_final: Callable[[os.stat_result], None]) -> bytes:
        # The descendant proof and rename must share this worker turn.
        if not self.admission.stage_is_current():
            raise MovePublicationDeferred()
        if fs.has_linux_mountpoint_at_or_below(self.src):
            raise OSError(errno.EXDEV, "mounted path appeared before copy publication", self.src)
        if not permit(partial(self._rename_worker, parent_fd, scratch_fd, remember_final)):
            raise fs.UnpublishedCopyRetry()
        assert self.tracker is not None and self.worker_final is not None
        self.tracker.mutated()
        self.observe("publish")
        return self._verify_bound(parent_fd, self.worker_final)

    def _rename_worker(self, parent_fd: int, scratch_fd: int, remember_final: Callable[[os.stat_result], None]) -> None:
        payload = self.prepared
        assert payload is not None
        src = f"/proc/self/fd/{scratch_fd}/payload"
        dst = os.path.join(f"/proc/self/fd/{parent_fd}", os.path.basename(self.dst))
        try:
            current_roots = self._roots_current()
        except OSError as error:
            raise MovePublicationDeferred() from error
        if (not fs.same_path_identity(self.parent, os.fstat(parent_fd))
                or not fs.same_path_identity(self.parent, self.admission.parent_stat)
                or not payload.is_current(src) or not current_roots):
            raise MovePublicationDeferred()
        unavailable = fs.strict_placement_rename(src, dst)
        if unavailable is not None:
            if retirement_journal.path_exists(dst):
                raise FileExistsError(errno.EEXIST, "destination appeared during publication", self.dst)
            raise fs.UnpublishedCopyRetry(unavailable) from unavailable
        observed = os.lstat(dst)
        if not os.path.samestat(payload.identity, observed):
            raise OSError(errno.EAGAIN, "prepared directory changed during publication", self.dst)
        self.worker_final = observed
        remember_final(observed)

    def _verify_bound(self, parent_fd: int, published: os.stat_result) -> bytes:
        parent = f"/proc/self/fd/{parent_fd}"
        fs.sync_directory_if_supported(parent)
        assert self.prepared is not None and self.prepared.tree_identity is not None
        return verify_published_tree(os.path.join(parent, os.path.basename(self.dst)), published,
                                        self.manifest, self.prepared.tree_identity)

    def _snapshot(self, future: Future[bytes]) -> bytes:
        try:
            return future.result()
        except BaseException as error:
            self.observe("verify", error)
            raise

    def _settle_worker(self, future: Future[bytes]) -> None:
        snapshot = self._snapshot(future)
        binding = self.attempt.retirement
        assert self.worker_final is not None and self.verifier is not None and binding is not None and binding.path is not None

        def retire(begin: Callable[[], bool]) -> bytes:
            self.settle_verified_copy(self.worker_final, snapshot, begin)
            return snapshot

        self.verifier.defer_prepared_retirement(self.src, binding.path, retire)

    def _publish_temporary(self) -> os.stat_result | None:
        assert self.temporary is not None
        try:
            unavailable = getattr(self.verifier, "prepared_publication_rejection", None)
            if unavailable is None:
                unavailable = fs.attempt_no_replace(self._rename_temporary, self.attempt.boundary)
            if unavailable is not None:
                self._publish_reserved(self.temporary)
            elif self.tracker is not None:
                self.tracker.mutated()
        except OSError as error:
            self.observe("publish", error)
            raise
        # A successful publication consumed this private name. Never reclaim
        # a later occupant, even if subsequent verification fails.
        self.consumed = True
        self.observe("publish")
        if unavailable is not None:
            return None
        try:
            return self._verify_renamed(self.temporary)
        except OSError as error:
            self.observe("verify", error)
            raise

    def _rename_temporary(self) -> OSError | None:
        assert self.temporary is not None
        if self.scratch is not None:
            # The permit can arrive after the preparation checks. Recheck the
            # entry inside it without walking a tree under the command lock.
            self.scratch.payload.require_current()
        return fs.strict_placement_rename(self.temporary, self.dst)

    def _publish_reserved(self, path: str) -> None:
        if self.scratch is not None:
            self.scratch.require_current()
        if self.prepared is not None and stat.S_ISDIR(self.prepared.identity.st_mode):
            if not self.prepared.is_current():
                raise MovePublicationDeferred()
            # Detaching children changes metadata. Continue checking the owned inode.
            self.directory_fallback = True
        fs.publish_temporary_no_replace(path, self.dst, self.tracker, self.attempt.boundary, expected_manifest=self.manifest)

    def _verify_renamed(self, path: str) -> os.stat_result:
        if not os.path.lexists(self.dst) or os.path.lexists(path):
            raise OSError(errno.EIO, "temporary publication did not reach the expected final state", self.dst)
        published = os.lstat(self.dst)
        if (self.attempt.retirement and self.verifier is not None and self.prepared is not None
                and self.prepared.tree_identity is not None and self.tracker is not None):
            if not os.path.samestat(self.prepared.identity, published):
                raise OSError(errno.EAGAIN, "prepared directory changed during publication", self.dst)
            if self.verifier.defer_final_verification(
                    self.dst, published, self.tracker, lambda fd: self._verify_bound(fd, published),
                    lambda future: self.settle_verified_copy(published, self._snapshot(future))):
                self.detached = True
                raise MovePublicationDeferred()
        fs.sync_final_parent_and_verify(self.dst, published, self.manifest,
                                         changed="final target changed during native publication")
        return published

    def settle_verified_copy(self, published: os.stat_result | None, snapshot: bytes | None = None,
                begin: Callable[[], bool] | None = None) -> None:
        if published is not None and self.tracker is not None:
            self.tracker.capture_destination(self.dst, published, self.manifest if self.attempt.boundary is not None else None)
        self.observe("verify")
        self.temporary = None
        metrics: dict[str, int | None] | None = None
        diagnostics: dict[str, object] | None = None
        if self.tracker is not None and self.tracker.publication_diagnostics_enabled():
            metrics, diagnostics = {}, {"retirement_failure_phase": "none"}
        failure = None
        try:
            with fs.MoveMutationTracker.retirement_phase(diagnostics, "outer_source_recheck", metrics=metrics):
                if retirement_journal.source_tree_snapshot(self.src) != self.witness.snapshot:
                    raise OSError(errno.EAGAIN, "staging source changed during publication", self.src)
            self._authorize_retirement(begin, snapshot)
            self._retire(snapshot, metrics, diagnostics)
        except BaseException as error:
            failure = error
            raise
        finally:
            if self.tracker is not None:
                self.tracker.record_publication(
                    "remove_source", "remove_source", "source", failure, source_path=self.src,
                    destination_parent_path=self.parent, destination_path=self.dst, temporary_created=self.created,
                    publication_metrics=metrics, retirement_diagnostics=diagnostics,
                )

    def _authorize_retirement(self, begin: Callable[[], bool] | None, snapshot: bytes | None) -> None:
        if begin is not None:
            if fs.has_linux_mountpoint_at_or_below(self.src):
                raise OSError(errno.EXDEV, "mounted path appeared before Stage retirement", self.src)
            if not begin():
                raise fs.CopyRetirementRetry()
        elif snapshot is not None:
            assert self.verifier is not None
            if not self.verifier.run_if_scope_current():
                raise MovePublicationDeferred()

    def _retire(self, snapshot: bytes | None, metrics: dict[str, int | None] | None,
                diagnostics: dict[str, object] | None) -> None:
        cleanup = getattr(self.attempt.copy, "cleanup_private", None)
        binding = self.attempt.retirement
        journal, context, roots = (binding.path, binding.context, binding.roots) if binding else (None, None, None)
        fs.remove_published_source(
            self.src, self.witness.root_stat, self.witness.claim_snapshot, publication_metrics=metrics,
            cleanup_private=cleanup if callable(cleanup) else None, retirement_diagnostics=diagnostics,
            verified_destination=self.dst if binding else None, retirement_journal_path=journal,
            retirement_context=context, retirement_roots=roots, expected_root_authority=self.attempt.roots,
            expected_final_snapshot=snapshot,
        )
        if binding and fs.settle_retirement_journal(self.src, self.dst, journal, context, roots) is not True:
            raise OSError(errno.EAGAIN, "source retirement remains pending", self.src)
        with fs.MoveMutationTracker.retirement_phase(diagnostics, "caller_parent_sync", metrics=metrics):
            fs.sync_directory_if_supported(os.path.dirname(self.src))
