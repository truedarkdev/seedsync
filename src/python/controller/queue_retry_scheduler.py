"""Coordinate deferred folder Queue on exact scanner and collision receipts."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial
import time
from typing import TYPE_CHECKING, Callable, Iterable, Mapping, Protocol

from model import Model, ModelFile

from . import queue_scan_trace
from .command import Command
from .command_reply import CommandReply
from .queue_command import QueueReplies
from .model_query import ModelPageCursorError, model_scope_id, resolve_scoped_model_file, scoped_file_path
from .queue_readiness import QueueReadiness, StagingWaitEvidence
from .queue_retry import (
    DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetirement, DeferredQueueRetries, InitialScanHandoff,
    InitialScanWait, is_recoverable_initial_local_failure,
)
from .queue_trace import QueueTrace, readiness_fields
from .scan.authority import external_scan_failure_reason
from .scan.queue_rescan import QueueScanBlocked, QueueScanFailed

if TYPE_CHECKING:
    from logging import Logger
    from queue import Queue
    from .collision_work import CollisionWork, QueueClaimBinding


class AuthorityObservation(Protocol):
    def __call__(self, file_id: object, *, event: str, side: str, outcome: str) -> object: ...


@dataclass(frozen=True)
class QueueRetryScheduler:
    # DeferredQueueOwner is the sole registry. This scheduler joins its
    # receipts to the selected scanner and native claim before a retry enters.
    intents: DeferredQueueOwner
    ingress: Queue[Command]
    model: Model
    collisions: CollisionWork
    parked_writes: Iterable[str]
    logger: Logger
    trace: QueueTrace
    resolve_paths: Callable[[str, str | None], tuple[str, str, str, str] | None]
    readiness: QueueReadiness
    complete_stop: Callable[[DeferredQueueIntent], None]
    stopped: Callable[[str, str | None], bool]
    timeout: Callable[[], float]
    interval: float
    wake: Callable[[], None]
    trace_authority: AuthorityObservation
    replies: QueueReplies

    def _record_request(
            self, intent: DeferredQueueIntent, outcome: str, reason: str, joined: Mapping[str, object] | None = None,
    ) -> None:
        origin = getattr(intent.command, "origin", "manual")
        fields = readiness_fields(
            "rescan_request", origin="auto_queue" if origin == "auto_queue" else "manual",
            outcome=outcome, reason=reason,
        )
        if joined is not None:
            fields.update(joined_local_scan="local" in joined, joined_remote_scan="remote" in joined)
        fields["ready"] = False
        self.trace.record(intent.file_id, "queue_rescan_readiness", fields)

    def request_scan(
            self, intent: DeferredQueueIntent, phase: str = "rescan", *, join_active: bool = True,
    ) -> bool:
        """Request new authority where an initial Queue cannot join current work."""
        if intent.rescan_requested:
            return intent.rescan_generations is not None
        scans = self.readiness.scope(intent.path_pair_id)
        manual = phase == "initial_rescan" and getattr(intent.command, "origin", "manual") == "manual"
        plan = scans.plan(join=join_active and manual)
        if plan is None:
            self._record_request(intent, "rejected", "scoped_rescan_token_unknown")
            return False
        intent.rescan_generations, intent.joined_rescan_tokens = plan.baselines, plan.joined
        if "local" not in plan.joined:
            self.readiness.invalidate("local", intent.path_pair_id)
        if "remote" not in plan.joined:
            self.readiness.invalidate("remote", intent.path_pair_id)
        try:
            root = scoped_file_path(model_scope_id(intent.path_pair_id), intent.file_id) if manual else None
            scans.request(plan, first=root)
        except Exception:
            self.logger.debug("Queue collision scoped rescan request failed", exc_info=True)
            intent.abort_scan_request()
            self._record_request(intent, "rejected", "scoped_rescan_request_failed")
            return False
        initial_timeout = self.timeout() if phase == "initial_rescan" else 0.0
        intent.accept_scan_request(phase, initial_timeout)
        if plan.joined:
            intent.track_joined_waiters()
        self._record_request(intent, "pending", "scoped_rescan_requested", plan.joined)
        return True

    def retire(
            self, intent: DeferredQueueIntent | None, reason: str, error_code: int = 409, *, reply: bool = False,
            bound_claim: QueueClaimBinding | None = None,
    ) -> DeferredQueueRetirement:
        if intent is None:
            return DeferredQueueRetirement.RETIRED
        retirement = self.intents.retire(
            intent, reason, error_code, partial(self.collisions.restore_queue, resolve_paths=self.resolve_paths,
                                               bound=bound_claim),
        )
        if retirement is not DeferredQueueRetirement.RETIRED:
            return retirement
        if intent.prepared_collision_claim is not None and self.readiness.coverage is not None:
            pair = intent.path_pair_id
            name = scoped_file_path(model_scope_id(pair), intent.file_id)
            self.readiness.coverage.restored(pair, name.split("/", 1)[0])
        if reason != "stopped" and intent.stop_settlement is not None:
            intent.stop_settlement.settle(self.logger, False, "Stop was superseded", 409)
        self.trace_authority(
            intent.file_id, event="intent_terminal", side="none", outcome="terminal",
        )
        self.trace.decision(intent.file_id, intent.trace_origin, "rejected", reason)
        if reply:
            self.notify_failure(intent, reason, error_code)
        return retirement

    def notify_failure(
            self, target: Command | DeferredQueueIntent, reason: str, error_code: int = 409,
            *, waiters: tuple[Command, ...] | None = None,
    ) -> None:
        commands = self.intents.take_replies(self.ingress, (target,), waiters=waiters) \
            if isinstance(target, DeferredQueueIntent) else (target,)
        reply = CommandReply(f"Queue preflight cancelled: {reason}", error_code)
        for command in commands:
            self.replies.deliver(reply, command)

    def retire_for_refresh(self) -> None:
        intents = self.intents
        reason = "path_pair_refresh"
        for group in intents.refresh_groups():
            retired = []
            try:
                for intent in group:
                    if self.retire(intent, reason) is DeferredQueueRetirement.RETIRED:
                        retired.append(intent)
            finally:
                for command in intents.take_replies(self.ingress, retired):
                    self.notify_failure(command, reason)

    def staging_ready(self, intent: DeferredQueueIntent, file: ModelFile) -> bool:
        if intent.initial_scan_deadline.hard_expired():
            self.settle_deadline(intent, InitialScanWait.EXPIRED)
            return False
        evidence = self.readiness.staging_scan(intent, file)
        if evidence in (StagingWaitEvidence.SCOPE_CHANGED, StagingWaitEvidence.OWNERSHIP_CHANGED):
            self.retire(intent, evidence.value, reply=True)
            return False
        deadline = intent.initial_scan_deadline.wait(self.timeout(), ready=evidence is StagingWaitEvidence.READY)
        if deadline is InitialScanWait.READY:
            return True
        if deadline is not InitialScanWait.PENDING:
            self.settle_deadline(intent, deadline)
        return False

    def scan_handoff(
            self, intent: DeferredQueueIntent, file: ModelFile | None = None, *,
            allow_recoverable_local_root_proof: bool = False, advance: bool = False,
            dispatch_reservation: Callable[[], bool] | None = None,
    ) -> InitialScanHandoff | None:
        initial = advance and intent.phase == "initial_rescan"
        prove = isinstance(file, ModelFile) and intent.command.origin == "manual" and (initial or allow_recoverable_local_root_proof)
        scans, evidence = self.readiness.observe(intent, file, prove, initial)
        result = scans.handoff(
            intent, evidence, initial_timeout=self.timeout() if initial else None,
            reserve=dispatch_reservation,
        )
        now = time.monotonic()
        live, expired = (True, None) if dispatch_reservation is not None and isinstance(result, InitialScanHandoff) \
            else intent.expire_joined_waiters(now)
        if not live:
            self.settle_deadline(intent, InitialScanWait.EXPIRED, expired_waiter_cutoff=now)
        elif isinstance(result, QueueScanFailed):
            if result.retry and self.request_scan(intent, phase="initial_rescan", join_active=False):
                intent.rescan_failure_reason = None
            else:
                reason = external_scan_failure_reason(result.reason)
                if self.retire(intent, reason) is DeferredQueueRetirement.RETIRED:
                    if self._trace_enabled():
                        proof = {}
                        if prove and is_recoverable_initial_local_failure(result.reason):
                            try:
                                self.readiness.fresh_root(file, intent, proof)
                            except Exception:
                                pass
                        queue_scan_trace.record_rejection(self.logger, intent, result.reason, proof)
                    self.notify_failure(intent, reason)
        elif isinstance(result, QueueScanBlocked) and advance:
            if result.wait is not InitialScanWait.PENDING:
                self.settle_deadline(intent, result.wait)
            else:
                if initial and intent.joined_rescan_tokens:
                    # Either scanner can supersede its receipt before the other
                    # finishes. Keep the reservation checks and explicit wakes.
                    scans.allow_handoff()
                proof_file = file if intent.phase == "rescan" or is_recoverable_initial_local_failure(intent.rescan_failure_reason) else None
                self._record_wait(intent, result, file=proof_file)
        if expired is not None:
            self.notify_failure(expired, "initial_scan_authority_deadline")
            # A callback may enqueue Stop or a fresh Queue before the next admission.
            self.wake()
            return None
        if live and isinstance(result, InitialScanHandoff):
            self._record_ready(intent, selected_root=result.selected_root)
            return result
        return None

    def _record_ready(self, intent: DeferredQueueIntent, *, selected_root: bool) -> None:
        self.trace.record(intent.file_id, "queue_rescan_readiness", readiness_fields(
            "rescan_ready", origin=intent.trace_origin, outcome="ready",
            reason="authoritative_local_root" if selected_root else "authoritative_scoped_scan",
            local_scope_basis="selected_root" if selected_root else "pair", ready=True,
        ))
        self.trace_authority(
            intent.file_id,
            event="readiness",
            side="both",
            outcome="ready",
        )

    def _record_wait(
            self, intent: DeferredQueueIntent, observation: QueueScanBlocked | Mapping[str, object], *, file: ModelFile | None = None,
    ) -> None:
        if not self._trace_enabled():
            return
        try:
            if not intent.due_for_wait_trace():
                return
            details = queue_scan_trace.wait_fields(intent, observation, self.collisions.claim)
            if file is not None:
                proof: dict[str, object] = {}
                try:
                    self.readiness.fresh_root(file, intent, proof)
                    details["fresh_root_proof"] = proof
                except Exception:
                    pass
            self.trace.record(intent.file_id, "queue_rescan_readiness", details)
        except Exception:
            # Optional observations cannot change admission or retry state.
            pass

    def _trace_enabled(self) -> bool:
        try:
            return self.trace.readiness_enabled()
        except Exception:
            return False

    def settle_deadline(
            self, intent: DeferredQueueIntent, wait: InitialScanWait, *, expired_waiter_cutoff: float | None = None,
    ) -> None:
        intents = self.intents
        if not intents.start_deadline_settlement(intent, wait, self.interval):
            return
        grace = wait is InitialScanWait.GRACE
        reason = "awaiting_scan_publication" if grace else "initial_scan_authority_deadline"
        self.trace.record(intent.file_id, "queue_rescan_readiness", readiness_fields(
            "rescan_deadline_grace" if grace else "rescan_deadline", origin=intent.trace_origin,
            outcome="pending" if grace else "timeout", reason=reason, ready=False,
        ))
        if grace:
            return
        # Snapshot old waiters before callbacks, which can synchronously
        # enqueue a new attempt. A retained claim still has to be restored.
        waiters = intents.detach_expired(self.ingress, intent, expired_waiter_cutoff)
        self.retire(intent, reason)
        intent.initial_scan_deadline.clear()
        self.notify_failure(intent, reason, waiters=waiters)

    def prepare(self) -> DeferredQueueRetries:
        """Put only ready intents back into the normal command flow."""
        retries = DeferredQueueRetries(self.intents, self.ingress)
        for intent in retries:
            if intent.file_id in self.parked_writes:
                continue
            if intent.stop_requested:
                # Restoration may complete on a later turn, but this intent
                # is terminal for Queue admission and must never re-enqueue.
                stop = intent.stop_settlement
                if stop is not None and stop.expired(time.monotonic()):
                    stop.settle(self.logger, False, "Queue stop is waiting for collision cleanup", 409)
                reason, error_code = intent.queue_failure
                if self.retire(
                        intent, "stopped" if stop is not None else reason, error_code,
                ) is DeferredQueueRetirement.RETIRED:
                    self.complete_stop(intent)
                continue
            try:
                deferred_file = resolve_scoped_model_file(
                    self.model, model_scope_id(intent.path_pair_id), intent.file_id, require_unique=True,
                )
            except ModelPageCursorError:
                self.retire(intent, "file_missing", 404, reply=True)
                continue
            if retries.stop_queued(intent):
                continue
            try:
                if self.stopped(deferred_file.full_path, intent.path_pair_id) and \
                        not intent.stop_marker_at_defer:
                    self.retire(intent, "stopped", reply=True)
                    continue
            except Exception:
                self.retire(intent, "stop_state_unknown", reply=True)
                continue
            handoff, phase = None, intent.phase
            if intent.staging_scan_wait is not None:
                if not self.staging_ready(intent, deferred_file):
                    continue
            elif phase in ("initial_rescan", "rescan"):
                handoff = self.scan_handoff(
                    intent, deferred_file, allow_recoverable_local_root_proof=phase == "rescan", advance=True,
                )
                if handoff is None:
                    continue
            elif phase == "collision" and self.collisions.waiting_for_queue(intent):
                self._record_wait(intent, {"reason": "comparison_pending", "proof": "unknown"})
                continue

            if retries.ready(intent, phase, handoff):
                self.trace_authority(
                    intent.file_id,
                    event="intent_reenqueued",
                    side="local" if intent.staging_scan_wait is not None else "both",
                    outcome="reenqueued",
                )
        return retries
