# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Correlate one pending decision with its move result."""

from __future__ import annotations

from itertools import islice
from typing import Optional, TYPE_CHECKING

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest

from . import private_observation
from .completion_trace import CompletionTrace

from .update_scans import UpdateScans
from .transfer_update import TransferUpdate
from .render_choice import RebuildEvidence

from dataclasses import dataclass
from .render_choice import RenderChoice

if TYPE_CHECKING:
    from .controller import Controller


@dataclass
class PendingObservation:
    """Optional evidence for one selected completion. Never grants move authority."""

    controller: Controller
    transfer: TransferUpdate
    trace: CompletionTrace
    target: Optional[tuple]
    file_id: Optional[str]
    join: Optional[dict[str, object]]

    @classmethod
    def begin(cls, controller: Controller, scan_wave: UpdateScans, choice: RenderChoice,
              evidence: RebuildEvidence, transfer: TransferUpdate, trace: CompletionTrace) -> PendingObservation:
        pending_completions = controller._pending_completions
        selected_pending = private_observation.terminal_target()
        selected_pending_id = selected_pending[0] if selected_pending is not None else None
        selected_pending_join: Optional[dict[str, object]] = None
        if selected_pending is not None:
            try:
                selected_id, selected_pair, selected_name = selected_pending
                remote_process = getattr(controller, "_Controller__remote_scan_process", None)
                accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
                fences = getattr(accumulator, "_ProgressiveScanAccumulator__move_invalidations_by_root", None)
                selected_fences = fences.get((selected_pair, selected_name), {}) if isinstance(fences, dict) else None
                fence_entries = islice(selected_fences.values(), 32) if isinstance(selected_fences, dict) else ()
                fence_states = sorted({entry[1] for entry in fence_entries if isinstance(entry, tuple) and len(entry) == 3
                                       and entry[1] in ("pending", "committed", "confirmed_delete")})
                remote_session = getattr(remote_process, "session_token", None)
                remote_generation = getattr(remote_process, "generation", None)
                selected_pending_join = {
                    "poll": transfer.observations.correlation,
                    "pending_present": private_observation.contains_pending(
                        selected_pending, pending_completions.snapshot().entries,
                    ),
                    "full_build": choice.route.required,
                    "candidate_scope": "global" if choice.pair.build is None else
                        "selected" if choice.pair.build.path_pair_id == selected_pair else "other_pair",
                    "local_reconciled": selected_pair in evidence.local_pairs,
                    "remote_reconciled": selected_pair in evidence.remote_pairs,
                    "local_session": trace_session_digest(evidence.session),
                    "local_session_known": isinstance(evidence.session, str) and bool(evidence.session),
                    "local_generation": evidence.generation if type(evidence.generation) is int else None,
                    "remote_session": trace_session_digest(remote_session),
                    "remote_session_known": isinstance(remote_session, str) and bool(remote_session),
                    "remote_generation": remote_generation if type(remote_generation) is int else None,
                    "local_scan_known": scan_wave.drain.local is not None,
                    "remote_scan_known": scan_wave.drain.remote is not None,
                    "local_scan_unknown": selected_pair in getattr(scan_wave.drain.local, "unknown_path_pair_ids", set())
                        if scan_wave.drain.local is not None else None,
                    "remote_scan_unknown": selected_pair in getattr(scan_wave.drain.remote, "unknown_path_pair_ids", set())
                        if scan_wave.drain.remote is not None else None,
                    "poll_healthy": transfer.rows.intake.healthy,
                    "poll_fresh": transfer.rows.intake.fresh,
                    "idle_authoritative": bool(getattr(getattr(controller, "_lftp_status", None), "idle_authoritative", False)),
                    "active_exact_owner": selected_id in evidence.poll.active,
                    "active_unscoped_owner": selected_name in evidence.poll.unscoped,
                    "fence_known": isinstance(selected_fences, dict),
                    "fence_count": len(selected_fences) if isinstance(selected_fences, dict) else None,
                    "fence_states": fence_states,
                    "fence_states_truncated": len(selected_fences) > 32 if isinstance(selected_fences, dict) else None,
                    "diff_visited": False, "candidate_visited": False, "pre_admitted": False,
                    "authority_visited": False, "move_visited": False,
                    "events": [], "events_truncated": False,
                }
                private_observation.emit_terminal(selected_id, "pending_scope", selected_pending_join, deduplicate=True)
            except Exception:
                private_observation.incomplete(selected_id, "terminal_pending_scope")
                selected_pending_join = None

        return cls(controller, transfer, trace, selected_pending, selected_pending_id, selected_pending_join)

    def event(self, file_id: str, stage: str, decision: str, reason: str,
                               proof_source: str, move_result: str = "not_attempted") -> None:
        if self.join is None or file_id != self.file_id:
            return
        with private_observation.observe_phase(file_id, "terminal_pending_event"):
            events = self.join["events"]
            if not isinstance(events, list):
                raise ValueError("invalid pending event state")
            event = {"stage": stage, "decision": decision, "reason": reason,
                     "proof_source": proof_source, "move_result": move_result}
            if event not in events:
                if len(events) < 16:
                    events.append(event)
                else:
                    self.join["events_truncated"] = True

    def decision(self,
            file_id: str, stage: str, decision: str, reason: str,
            proof_source: str, move_result: str = "not_attempted",
    ) -> None:
        self.event(file_id, stage, decision, reason, proof_source, move_result)
        try:
            if not self.trace.enabled():
                return
            self.trace.record(
                file_id,
                "pending_completion_move_decision",
                {
                    "schema": "pending_completion_move_decision.v1",
                    "stage": stage,
                    "decision": decision,
                    "reason": reason,
                    "proof_source": proof_source,
                    "move_result": move_result,
                },
                poll_correlation=self.transfer.observations.correlation,
            )
        except Exception:
            # Diagnostic emission is optional and cannot affect the
            # existing completion predicate or move outcome.
            return

    def result(self, file_id: str, move_result: object) -> None:
        try:
            selected = self.join is not None and file_id == self.file_id
            if not selected and not self.trace.enabled():
                return
            move_result_name = getattr(move_result, "name", "unknown").lower()
            move_result_values = {
                "completed": ("result", "move_completed", "completed"),
                "already_completed": ("result", "move_already_completed", "already_completed"),
                "deferred": ("result", "move_deferred", "deferred"),
                "failed": ("result", "move_failed", "failed"),
                "no_move_applicable": ("result", "move_no_applicable", "no_move_applicable"),
                "conflict": ("result", "move_conflict", "conflict"),
            }
            decision, reason, bounded_result = move_result_values.get(
                move_result_name, ("result", "move_deferred", "unknown"),
            )
            self.decision(
                file_id, "move", decision, reason, "move_result", bounded_result,
            )
        except Exception:
            # Result classification is diagnostic-only; preserve the
            # move's actual result if its optional projection fails.
            return

    def proof(self, file_id: str, path: str,
                                       evaluated_proof: object = None) -> None:
        """Describe the selected branch using existing evaluated evidence only."""
        if self.join is None or file_id != self.file_id:
            return
        with private_observation.observe_phase(file_id, "terminal_completion_proof_path"):
            record = self.controller._pending_completions.regular.record(file_id)
            proof = evaluated_proof if isinstance(evaluated_proof, dict) else None
            job = record.job if record is not None else None
            job_ref = None
            if isinstance(job, tuple) and len(job) == 2 and type(job[0]) is int and \
                    isinstance(job[1], str):
                job_ref = "lftp-job:" + opaque_trace_correlation(
                    "lftp.job.v1|{}|{}".format(job[0], job[1]))
            process = getattr(self.controller, "_Controller__active_scan_process", None)
            private_observation.emit_terminal(file_id, "completion_proof_path", {
                "path": path, "poll": self.transfer.observations.correlation,
                "retirement_present": record is not None,
                "retired_at": record.retired_at.isoformat() if record is not None else None,
                "job": job_ref,
                "lifecycle": record.lifecycle if record is not None else None,
                "request_present": self.controller._pending_completions.regular.requested(record),
                "stored_proof_present": self.controller._pending_completions.regular.has_proof(file_id),
                "proof_evaluated": path != "journal",
                "proof_current": proof is not None if path != "journal" else None,
                "proof_session": trace_session_digest(proof.get("scan_session")) if proof else None,
                "proof_generation": proof.get("scan_generation") if proof and
                    type(proof.get("scan_generation")) is int else None,
                "active_session": trace_session_digest(getattr(process, "session_token", None)),
                "active_generation": getattr(process, "generation", None) if
                    type(getattr(process, "generation", None)) is int else None,
            }, deduplicate=True)

    def finish(self, controller: Controller) -> None:
        pending_completions = controller._pending_completions
        selected_pending = self.target
        selected_pending_join = self.join
        if selected_pending_join is not None and selected_pending is not None:
            selected_pending_id = selected_pending[0]
            with private_observation.observe_phase(selected_pending_id, "terminal_pending_outcome"):
                selected_pending_join["pending_after"] = private_observation.contains_pending(
                    selected_pending, pending_completions.snapshot().entries,
                )
                selected_pending_join["move_reserved"] = selected_pending_id in getattr(
                    controller, "_Controller__move_attempt_reservations", set())
                private_observation.emit_terminal(selected_pending_id, "pending_outcome", selected_pending_join, deduplicate=True)
