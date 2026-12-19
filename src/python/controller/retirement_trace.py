"""Describe transfer retirement without participating in completion decisions."""

from __future__ import annotations

from collections.abc import Container, Iterable, Mapping
from dataclasses import dataclass
from enum import Enum

from model.transfer import TransferStatus
from model import ModelFile

from .completion_retirement import CompletionEntry
from .scan.scanner_process import _scan_pair_trace_token


class Outcome(Enum):
    BLOCKED = ("completion_retirement_blocked", "blocked", "completion_detection_not_authoritative")
    RUNNING = ("completion_retirement_not_detected", "no_retirement", "still_active")
    STOPPED = ("completion_retirement_excluded", "excluded", "explicit_stop")
    PENDING = ("completion_pending_registered", "pending", "lftp_job_finished")


def _states(rows: Iterable[TransferStatus]) -> dict[str, str]:
    result = {}
    for row in rows:
        file_id = getattr(row, "file_id", None)
        if not isinstance(file_id, str):
            continue
        state = getattr(row, "state", None)
        if state == TransferStatus.State.RUNNING:
            label = "running"
        elif state == TransferStatus.State.QUEUED:
            label = "queued"
        else:
            label = "other" if isinstance(state, TransferStatus.State) else "unknown"
        if result.setdefault(file_id, label) != label:
            result[file_id] = "mixed"
    return result


def status_membership(
        previous: Iterable[CompletionEntry], consumed: Iterable[CompletionEntry],
        raw: Iterable[TransferStatus], filtered: Iterable[TransferStatus], displayed: Iterable[TransferStatus],
        pending: Container[str], duplicate_ids: Container[str],
) -> dict[str, dict[str, object]]:
    active = {entry[:2] for entry in consumed}
    selected = {ModelFile.build_file_id(*entry[:2]) for entry in previous if entry[:2] in active}
    if not selected:
        return {}
    raw = tuple(raw)
    running = {row.file_id for row in raw if getattr(row, "file_id", None) in duplicate_ids
               and row.state == TransferStatus.State.RUNNING and (row.name, row.path_pair_id) in active}
    before, after, visible = _states(raw), _states(filtered), _states(displayed)
    return {
        file_id: {
            "raw_status_state": before.get(file_id, "absent"),
            "post_filter_status_state": after.get(file_id, "absent"),
            "displayed_status_state": visible.get(file_id, "absent"),
            "pending_dispatch_member": file_id in pending,
            "raw_duplicate_member": file_id in duplicate_ids,
            "duplicate_retained_running": file_id in running,
            "completion_consumed_running": True,
        } for file_id in selected
    }


@dataclass(frozen=True, slots=True)
class Poll:
    authoritative: bool
    fresh: bool
    healthy: bool
    source: str

    def details(self, outcome: Outcome, previous: bool, current: bool) -> dict[str, object]:
        _, decision, reason = outcome.value
        return {
            "poll_fresh": self.fresh, "poll_healthy": self.healthy, "poll_source": self.source,
            "previous_active": previous, "current_active": current, "decision": decision, "reason": reason,
        }

    def breadcrumb(
            self, outcome: Outcome, activity: dict[str, object], stopped: bool,
            pair: str | None, membership: Mapping[str, object] | None,
    ) -> dict[str, object]:
        pending = outcome is Outcome.PENDING
        excluded = outcome is Outcome.STOPPED
        details = {
            **activity, "poll_eligible": self.authoritative, "marker_observed": stopped,
            "local_scan_forced": pending, "retirement_cause": activity["reason"],
            "pending_transition": "registered" if pending else "cleared" if excluded else "retained",
            "physical_proof": "unknown", "explicit_stop": stopped,
            "terminal_outcome": "stopped" if stopped else "unknown" if excluded else "deferred",
            "scan_health": "requested" if pending else "unknown", "scan_freshness": "unknown",
        }
        if pending:
            details["registration_source"] = "lftp_job_finished"
            details["scan_pair_ref"] = _scan_pair_trace_token(pair)
        if outcome is Outcome.RUNNING:
            details["status_membership"] = {
                "schema": "completion_status_membership.v1",
                "provenance_available": isinstance(membership, Mapping),
                "raw_status_state": "unknown", "post_filter_status_state": "unknown",
                "displayed_status_state": "unknown", "pending_dispatch_member": False,
                "raw_duplicate_member": False, "duplicate_retained_running": False,
                "completion_consumed_running": False,
                **(membership if isinstance(membership, Mapping) else {}),
            }
        return details
