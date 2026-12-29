"""Decide pending completion readiness and wake only newly actionable roots."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Set
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from common.breadcrumb_trace import trace_session_digest
from model.transfer import TransferStatus
from model import Model, ModelFile

from . import private_observation
from .completion_trace import CompletionTrace
from .scan import root_proof
from .scan.scanner_process import ScannerProcess
from .pending_completion import PendingCompletions
from .pending_completion_floor import PendingFloorProvenance
from .pending_completion_proof import (
    CompletionAuthority, CompletionBlocker, CompletionScope, LocalCompletionProof, LocalScanCohort, RegularSourceProof,
    describe_local_completion_proof, pending_completion_subject, read_local_completion_root,
)

if TYPE_CHECKING:
    from .model_builder import ModelBuilder
    from .scan.progressive import _ProgressiveScanAccumulator


@dataclass(frozen=True, slots=True)
class CompletionPoll:
    healthy: bool
    active: set[str]
    unscoped: set[str]
    between_empty_polls: bool = False

    @classmethod
    def capture(cls, healthy: bool, rows: Iterable[TransferStatus], *, between_empty_polls: bool = False) -> CompletionPoll:
        active, unscoped = set(), set()
        for row in rows:
            if row.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING):
                if isinstance(key := row.file_id, str):
                    active.add(key)
                if row.path_pair_id is None and isinstance(row.name, str):
                    unscoped.add(row.name)
        return cls(healthy, active, unscoped, between_empty_polls)


@dataclass(frozen=True, slots=True)
class CompletionGate:
    """One update's scan coverage and poll. Reread live proofs on every decision."""

    poll: CompletionPoll
    local: Set[str | None]
    remote: Set[str | None]
    builder: ModelBuilder
    scans: Callable[[], tuple[object, _ProgressiveScanAccumulator | None]]
    provenance: Callable[[str], PendingFloorProvenance]
    receipt: Callable[[str], dict[str, object] | None]
    ownership_clear: Callable[[ModelFile], bool] | None
    idle: Callable[[], bool]
    trace: CompletionTrace
    correlation: str | None
    remote_covered: Callable[[ModelFile], bool] | None = None
    discovered_regular: Callable[[ModelFile], bool] | None = None

    def current_scan(self) -> tuple[LocalScanCohort | None, _ProgressiveScanAccumulator | None]:
        process, accumulator = self.scans()
        cohort = LocalScanCohort.bind(getattr(process, "session_token", None), getattr(process, "generation", None))
        return cohort, accumulator

    def read(self, file: ModelFile, file_id: str, *, journal_recovery: bool = False,
             ) -> tuple[CompletionAuthority, RegularSourceProof | None]:
        pair = file.path_pair_id
        regular = None

        def witness() -> RegularSourceProof:
            # One proof per decision. Never carry it across a wake or a mutation.
            nonlocal regular
            if regular is None:
                receipt = self.receipt(file_id)
                regular = RegularSourceProof(receipt, receipt is not None and
                    self.builder.has_verified_pending_regular_source(file_id, receipt["root"]) is True)
            return regular

        def regular_peer() -> dict[str, object] | None:
            if pair is None:
                return None
            proof = witness()
            if proof.verified and callable(self.ownership_clear) and self.ownership_clear(file) is True:
                return proof.receipt
            return None

        remote = pair in self.remote or (self.remote_covered is not None and self.remote_covered(file) is True)

        def folder_peer() -> bool:
            # Even a reconciled pair may have a newer request for this root.
            # A partial pair already went through this check in authorize().
            return (pair is not None and callable(self.ownership_clear)
                    and (pair not in self.local or self._local_root(file, file_id, witness))
                    and self.ownership_clear(file) is True)

        idle = self.idle()
        # A completed read can wake the controller before its next scheduled
        # poll. Only the scoped folder path can recheck the still-live lease.
        eligible = self.poll.healthy or (file.is_dir and not idle and self.poll.between_empty_polls)
        scope = CompletionScope(
            pair in self.local, remote, eligible, idle,
            file_id in self.poll.active, pair is not None and file.name in self.poll.unscoped,
        )
        decision = scope.authorize(lambda: self._local_root(file, file_id, witness), regular_peer,
                                   journal_recovery=journal_recovery,
                                   read_folder_peer=folder_peer if file.is_dir else None)
        return decision, regular

    def _local_root(self, file: ModelFile, file_id: str, witness: Callable[[], RegularSourceProof]) -> bool:
        try:
            if file.full_path != file.name or ModelFile.build_file_id(file.full_path, file.path_pair_id) != file_id:
                return False
            process, accumulator = self.scans()
            if file.is_dir and file.path_pair_id is not None and isinstance(process, ScannerProcess):
                # Without a pair census, a partially applied directory merge
                # cannot be recovered from a leaf receipt. Let each verified
                # child retain its own fence until the folder is all in Final.
                split = getattr(self.builder, "has_split_staging_leaves", None)
                if file.path_pair_id not in self.local and callable(split) and split(file_id) is True:
                    return False
                # A completed child changed the folder. Its old scan cannot
                # start a competing whole-folder move while the recheck runs.
                awaiting = getattr(accumulator, "awaits_child_refresh", None)
                if callable(awaiting) and awaiting(file.path_pair_id, file.name) is True:
                    return False
                # Queue and finish must agree on the latest scan covering this folder.
                # A scan of another pair advances the process but not this root.
                remote = set(self.remote)
                if file.path_pair_id not in remote and self.remote_covered is not None and self.remote_covered(file):
                    remote.add(file.path_pair_id)
                return root_proof.assess(
                    file, self.builder, process, accumulator, remote_pairs=remote, local_pairs=self.local,
                ).proof is not None
            cohort = LocalScanCohort.bind(getattr(process, "session_token", None), getattr(process, "generation", None))
            if cohort is None:
                return False
            if not file.is_dir:
                if witness().verified:
                    return True
                # A cold discovery has no retired job. Its own current census
                # can stand in for the pair, never for a live transfer receipt.
                if self.discovered_regular is not None and self.discovered_regular(file):
                    return True
            provenance = None if file.is_dir is True else self.provenance(file_id)
            proof = read_local_completion_root(file, file_id, cohort, self.builder, accumulator, provenance)
        except Exception:
            return False
        if proof.regular_reason is not None:
            self._observe_root(file_id, cohort, proof)
        return proof.allowed

    def _observe_root(self, file_id: str, cohort: LocalScanCohort, proof: LocalCompletionProof) -> None:
        try:
            selected = private_observation.terminal_target()
            if selected is None or selected[0] != file_id:
                return
            with private_observation.observe_phase(file_id, "terminal_regular_gate"):
                retired, observed = proof.retired_at, proof.observed_at
                private_observation.emit_terminal(file_id, "regular_gate", {
                    "poll": self.correlation, "decision": "allowed" if proof.allowed else "held",
                    "reason": proof.regular_reason, "session": trace_session_digest(cohort.session),
                    "generation": cohort.generation, "retirement_known": isinstance(retired, datetime),
                    "retired_wall_us": str(int(retired.timestamp() * 1_000_000))
                    if isinstance(retired, datetime) else None,
                    "observation_wall_us": str(int(observed.timestamp() * 1_000_000))
                    if isinstance(observed, datetime) else None,
                    "builder_object_match": proof.builder_match,
                }, deduplicate=True)
        except Exception:
            # Optional selection and time conversion cannot reject valid evidence.
            return

    def _observe_wake(
            self, file_id: str, reason: str | None, file: ModelFile | None, *, retained: bool = False,
    ) -> None:
        try:
            if not self.trace.enabled():
                return
        except Exception:
            return
        details = {
            "schema": "pending_completion_authority_wake.v1",
            "decision": "blocked" if reason else "wake_allowed",
            "reason": reason or "authority_available",
        }
        if retained:
            details["retained_check"] = True
        if file is not None and (reason == "local_scope_unreconciled" or
                                 (reason is None and file.path_pair_id not in self.local)):
            try:
                process, accumulator = self.scans()
                details.update(describe_local_completion_proof(
                    file, file_id, process, self.builder, accumulator, self.provenance(file_id).publication,
                ))
            except Exception:
                pass
        try:
            self.trace.record(file_id, "pending_completion_authority_wake", details)
        except Exception:
            return

    def unchanged_wait(self, pending: PendingCompletions, file: ModelFile,
                       stopped: Callable[[str, str | None], bool], *, refreshing: bool = False) -> bool:
        """A disjoint poll cannot supply missing bytes. This never authorizes placement."""
        key = file.file_id
        missing, waiting = not file.complete_local_coverage, pending.awaiting_source(key)
        unchanged = (missing or waiting) if refreshing else (missing and waiting)
        return (
            unchanged and file.is_dir and file.path_pair_id is not None
            and bool(self.poll.active) and key not in self.poll.active
            and file.name not in self.poll.unscoped and not file.explicitly_stopped
            and not stopped(file.full_path, file.path_pair_id)
        )

    def needs_rebuild(self, pending: PendingCompletions, model: Model, covered: Set[str | None] | None,
                      stopped: Callable[[str, str | None], bool],
                      take_ready: Callable[[str | None, str], bool] | None, *, refreshing: bool = False,
                      prepare_folders: Callable[[list[ModelFile]], None] | None = None) -> bool:
        """Consume every ready signal, including roots covered by an existing pair build."""
        wake = set()
        folders = []
        for file_id in pending.snapshot().file_ids:
            file = pending_completion_subject(pending, model, file_id)
            keep_acknowledgement = False
            if file is None:
                reason = "model_missing"
            else:
                waiting_folder = (file.is_dir and file.path_pair_id is not None and not file.explicitly_stopped
                                  and file_id not in self.poll.active and file.name not in self.poll.unscoped)
                if (waiting_folder and self.poll.active and (self.poll.healthy or self.poll.between_empty_polls)
                        and not self.idle()):
                    process, _ = self.scans()
                    if isinstance(process, ScannerProcess):
                        process.allow_completion(file.path_pair_id)
                authority, _ = self.read(file, file_id)
                if (waiting_folder and authority.blocker in (CompletionBlocker.LOCAL, CompletionBlocker.REMOTE)
                        and file.name == file.full_path):
                    # The prior observation can expire while Remote refreshes.
                    # Revisit early in the next covering traversal, after explicit requests.
                    with suppress(Exception):
                        process, _ = self.scans()
                        if type(process) is ScannerProcess and not stopped(file.full_path, file.path_pair_id):
                            process.prefer_pending_folder(file.path_pair_id, file.name)
                reason = authority.blocker.value[0] if authority.blocker is not None else None
                if authority.blocker is CompletionBlocker.POLL:
                    keep_acknowledgement = self.unchanged_wait(pending, file, stopped, refreshing=refreshing)
                if reason is None and stopped(file.full_path, file.path_pair_id):
                    reason = "explicit_stop"
            if reason is not None:
                if not keep_acknowledgement:
                    pending.invalidate_authority(file_id)
                self._observe_wake(file_id, reason, file,
                                   retained=keep_acknowledgement and pending.authority_rebuilt(file_id))
                continue
            assert file is not None
            ready = callable(take_ready) and take_ready(file.path_pair_id, file_id) is True
            if not pending.authority_rebuilt(file_id) or ready:
                self._observe_wake(file_id, None, file)
                wake.add(file_id)
                if (prepare_folders is not None and authority.folder_peer and file.is_dir
                        and not file.explicitly_stopped and (not covered or file.path_pair_id not in covered)):
                    folders.append(file)
        if folders and prepare_folders is not None:
            prepare_folders(folders)
        if wake and covered:
            # Use the current membership because a proof read can retire a root.
            by_pair = pending.snapshot().by_pair
            for pair in covered:
                wake.difference_update(by_pair.get(pair, {}).values())
        return bool(wake)
