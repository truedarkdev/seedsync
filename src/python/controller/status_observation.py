"""Shape bounded diagnostic observations independently of transfer authority."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import re

from lftp import LFTP_STATUS_POLL_FAILURE_REASONS, LftpJobStatusParserError
from model.transfer import TransferStatus

COUNT_LIMIT = 128
WARNING_OUTCOMES = frozenset({
    "fresh_unhealthy", "unhealthy_empty", "cached_unhealthy",
    "cached_error", "error_empty", "cached_retry", "retry_empty",
})
_PARSER_OUTCOMES = frozenset({"complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted"})
_INFLIGHT = {"cached_inflight", "inflight_empty"}
_FIELDS = ("bytes", "percent", "speed", "eta")


def failure_reason(backend: object, error: BaseException | None = None) -> str:
    reason = getattr(backend, "last_status_poll_failure_reason", None)
    if reason in LFTP_STATUS_POLL_FAILURE_REASONS:
        return reason
    if isinstance(error, LftpJobStatusParserError):
        return "parser_error"
    return "command_error" if error is not None else "unhealthy_snapshot"


def trace_level(source: str, healthy: bool) -> str:
    if source in _INFLIGHT:
        return "debug"
    return "warning" if source in WARNING_OUTCOMES or not healthy else "debug"


def _parser_outcome(backend: object, source: str) -> str:
    if source in {"fresh_healthy", "fresh_unhealthy", "error_empty", "unhealthy_empty"}:
        outcome = getattr(backend, "last_status_parse_outcome", None)
        if isinstance(outcome, str) and outcome in _PARSER_OUTCOMES:
            return outcome
    return "not_attempted"


def record_sample(status: object) -> dict[str, object]:
    shape = getattr(status, "record_shape", None)
    presence = getattr(status, "record_field_presence", None)
    job = getattr(status, "job_correlation", None)
    if not isinstance(job, str) or not re.fullmatch(r"lftp-job:[a-f0-9]{16}", job):
        job = "unknown"
    return {
        "record_shape": shape if shape in ("at", "got") else "none",
        "job_correlation": job,
        **{"record_has_" + key: isinstance(presence, Mapping) and presence.get(key) is True for key in _FIELDS},
    }


def _row_counts(statuses: Sequence[object]) -> dict[str, object]:
    active = 0
    shapes = dict.fromkeys(("at", "got", "none"), 0)
    fields = dict.fromkeys(_FIELDS, 0)
    samples = []
    for row in statuses:
        if getattr(row, "state", None) in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING):
            active += 1
        if len(samples) < 16:
            sample = record_sample(row)
            samples.append(sample)
            shapes[sample["record_shape"]] += 1
            for key in fields:
                fields[key] += int(sample["record_has_" + key])
        if active == COUNT_LIMIT:
            break
    return {"active_count": active, "record_shape_counts": shapes,
            "record_presence_counts": fields, "record_samples": samples}


@dataclass(frozen=True, slots=True)
class StatusObservation:
    source: str
    fresh: bool
    healthy: bool
    poll: str | None
    epoch: int | None
    raw_count: int | None

    def details(self, statuses: Sequence[object], backend: object, cache: object,
                reason: str | None, error: BaseException | None) -> dict[str, object]:
        count = min(len(statuses), COUNT_LIMIT)
        outcome = "inflight" if self.source in _INFLIGHT else self.source
        if outcome == "fresh_healthy" and count == 0:
            outcome = "fresh_healthy_empty"
        if reason is None:
            if outcome == "inflight":
                reason = "inflight"
            elif outcome in {"cached_retry", "retry_empty"}:
                reason = "retry_pending"
            elif not self.healthy:
                reason = failure_reason(backend, error)
        retry = getattr(cache, "retry_active", False) is True
        details = {
            "schema": "lftp_status_authority.v1", "phase": "status_inlet", "outcome": outcome,
            "parser_outcome": _parser_outcome(backend, self.source), "source": self.source,
            "fresh": bool(self.fresh), "healthy": bool(self.healthy) and not (self.source == "cached_retry" and retry),
            "status_count": count, "cache_present": bool(getattr(cache, "rows", None))
            or getattr(cache, "expires_at", None) is not None,
            "retry_active": retry, "idle_authoritative": getattr(cache, "idle_authoritative", False) is True,
            "failure_reason": reason, **_row_counts(statuses),
        }
        if self.poll is not None:
            details["poll_correlation"] = self.poll
        if type(self.raw_count) is int and self.raw_count >= 0:
            details.update(raw_status_count=min(self.raw_count, COUNT_LIMIT), filtered_status_count=count)
        if type(self.epoch) is int and self.epoch >= 0:
            details["lifecycle_epoch"] = self.epoch
        return details
