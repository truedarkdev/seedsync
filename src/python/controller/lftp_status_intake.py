"""Decide which LFTP status observation an updater tick can use."""

from datetime import datetime, timedelta
from typing import Literal, NamedTuple, Sequence

from lftp.job_status import LftpJobStatus


LftpStatusSource = Literal[
    "cached_error", "cached_idle", "cached_inflight", "cached_retry", "cached_unhealthy",
    "error_empty", "fresh_healthy", "fresh_unhealthy", "inflight_empty", "retry_empty", "unhealthy_empty",
]
_PollReason = Literal[
    "manual_retry_claim", "active_scan_lftp_transition", "no_idle_authority", "cadence_due", "unhealthy_cached_status",
]
_ObservationKind = Literal[
    "not_due", "inflight", "healthy", "unhealthy", "incomplete_membership", "error", "legacy_stop",
]
_IntakeAction = Literal["keep", "wait", "accept", "retry_status", "retry_error"]

# Running owners use a fixed-rate cadence anchored at the adopted poll.
_ACTIVE_POLL_INTERVAL = timedelta(milliseconds=100)
_FIRST_ACTIVE_RETRY = timedelta(seconds=5)
_REPEATED_ACTIVE_RETRY = timedelta(seconds=10)


class LftpStatusPollRequest(NamedTuple):
    due: bool
    reason: _PollReason


def select_status_poll_request(
        now: datetime, *, manual_refresh: bool, scan_wake: bool, idle_authoritative: bool,
        next_poll_at: datetime | None, has_cached_rows: bool, backend_healthy: bool, retry_active: bool,
) -> LftpStatusPollRequest:
    if manual_refresh:
        return LftpStatusPollRequest(True, "manual_retry_claim")
    if scan_wake:
        return LftpStatusPollRequest(True, "active_scan_lftp_transition")
    if next_poll_at is None and not idle_authoritative:
        return LftpStatusPollRequest(True, "no_idle_authority")
    if next_poll_at is not None and now >= next_poll_at:
        return LftpStatusPollRequest(True, "cadence_due")
    return LftpStatusPollRequest(
        has_cached_rows and not backend_healthy and not retry_active, "unhealthy_cached_status",
    )


class LftpStatusObservation(NamedTuple):
    kind: _ObservationKind
    polled_rows: list[LftpJobStatus] | None = None
    completed: bool = False
    error: Exception | None = None
    legacy_healthy: bool = True


class LftpStatusIntake(NamedTuple):
    source: LftpStatusSource
    action: _IntakeAction
    rows: list[LftpJobStatus]
    observation: LftpStatusObservation

    @property
    def fresh(self) -> bool:
        return self.source in ("fresh_healthy", "fresh_unhealthy", "unhealthy_empty", "error_empty")

    @property
    def healthy(self) -> bool:
        if self.observation.kind == "legacy_stop":
            return self.observation.legacy_healthy
        return self.source in ("fresh_healthy", "cached_idle", "cached_retry")

    @property
    def fresh_healthy(self) -> bool:
        return self.source == "fresh_healthy" and self.healthy

    @property
    def accepted_snapshot(self) -> bool:
        return self.observation.completed and self.fresh_healthy


def select_status_intake(
        observation: LftpStatusObservation, cached: list[LftpJobStatus] | None, *, idle_authoritative: bool,
) -> LftpStatusIntake:
    kind = observation.kind
    rows = observation.polled_rows if observation.polled_rows is not None else []
    if kind == "not_due":
        source = "cached_retry" if cached else "cached_idle" if idle_authoritative else "retry_empty"
        return LftpStatusIntake(source, "keep", cached if cached else [], observation)
    if kind == "inflight":
        # Select the source before the updater filters explicitly stopped rows.
        return LftpStatusIntake("cached_inflight" if cached else "inflight_empty", "wait", list(cached or ()), observation)
    if kind == "healthy":
        return LftpStatusIntake("fresh_healthy", "accept", rows, observation)
    if kind == "legacy_stop":
        return LftpStatusIntake("fresh_healthy", "keep", rows, observation)
    if kind == "error":
        return LftpStatusIntake("cached_error" if cached else "error_empty", "retry_error",
                                cached if cached else [], observation)
    source = "cached_unhealthy" if cached else "fresh_unhealthy" if rows else "unhealthy_empty"
    return LftpStatusIntake(source, "retry_status", cached if cached else rows, observation)


def accepted_status_poll_deadline(finished_at: datetime, rows: Sequence[LftpJobStatus]) -> datetime | None:
    if any(row.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING) for row in rows):
        return finished_at + _ACTIVE_POLL_INTERVAL
    return None


def status_retry_delay(
        finished_at: datetime, configured_seconds: int, *, alive_until: datetime | None,
        cached: Sequence[LftpJobStatus], retry_active: bool, repeat_from_healthy_cache: bool,
) -> timedelta:
    # Retry fast while a previously observed running owner is still current.
    # Repeated fast retries require healthy cache provenance through the next attempt.
    delay = timedelta(seconds=configured_seconds)
    if alive_until is None or alive_until <= finished_at or not any(
            row.state == LftpJobStatus.State.RUNNING for row in cached):
        return delay
    if not retry_active:
        return min(delay, _FIRST_ACTIVE_RETRY)
    if repeat_from_healthy_cache and alive_until > finished_at + _REPEATED_ACTIVE_RETRY:
        return min(delay, _REPEATED_ACTIVE_RETRY)
    return delay
