"""Decide which LFTP status observation an updater tick can use."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Literal, NamedTuple, Sequence

from lftp import LftpError, LftpJobStatusParserError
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

# Running owners use a fixed-rate cadence anchored at the adopted poll.
_ACTIVE_POLL_INTERVAL = timedelta(milliseconds=100)
_FIRST_ACTIVE_RETRY = timedelta(seconds=5)
_REPEATED_ACTIVE_RETRY = timedelta(seconds=10)


class LftpStatusPollRequest(NamedTuple):
    due: bool
    reason: _PollReason


class LftpStatusObservation(NamedTuple):
    kind: _ObservationKind
    polled_rows: list[LftpJobStatus] | None = None
    completed: bool = False
    finished_at: datetime | None = None
    error: Exception | None = None

    @property
    def settled(self) -> bool:
        # A failed read can schedule a retry without returning a snapshot.
        return self.completed or self.error is not None


def observe_status_poll(
        read_snapshot: Callable[[], tuple[list[LftpJobStatus], bool] | None],
        clock: Callable[[], datetime], *,
        verify_native_empty: Callable[[list[LftpJobStatus]], bool] | None = None,
) -> LftpStatusObservation:
    snapshot = None
    rows = None
    try:
        snapshot = read_snapshot()
        if snapshot is None:
            return LftpStatusObservation("inflight")
        rows, healthy = snapshot
        if not healthy:
            kind = "unhealthy"
        elif not rows and verify_native_empty is not None and verify_native_empty(rows) is not True:
            kind = "incomplete_membership"
        else:
            kind = "healthy"
        return LftpStatusObservation(kind, rows, True, clock())
    except StopIteration:
        return LftpStatusObservation("legacy_stop", rows, snapshot is not None)
    except (LftpError, LftpJobStatusParserError) as error:
        return LftpStatusObservation("error", rows, snapshot is not None, error=error)


class LftpStatusIntake(NamedTuple):
    source: LftpStatusSource
    rows: list[LftpJobStatus]
    observation: LftpStatusObservation
    retry_delay: timedelta | None = None
    recovered: bool = False

    @property
    def fresh(self) -> bool:
        return self.source in ("fresh_healthy", "fresh_unhealthy", "unhealthy_empty", "error_empty")

    @property
    def healthy(self) -> bool:
        return self.source in ("fresh_healthy", "cached_idle", "cached_retry")

    @property
    def fresh_healthy(self) -> bool:
        return self.source == "fresh_healthy"

    @property
    def accepted_snapshot(self) -> bool:
        return self.observation.completed and self.fresh_healthy


@dataclass
class LftpStatusState:
    """Keep poll deadlines and adopted status together on the Controller turn."""

    rows: list[LftpJobStatus] | None = field(default_factory=list)
    idle_authoritative: bool = False
    next_poll_at: datetime | None = None
    expires_at: datetime | None = None
    retry_active: bool = False
    retry_seconds: int = 1
    max_age_seconds: int = 3
    healthy_lease: tuple[datetime | None, int] | None = None

    def configure(self, interval_ms: int) -> None:
        self.retry_seconds = max(1, int(interval_ms / 1000))
        self.max_age_seconds = self.retry_seconds * 3

    def refresh_at(self, deadline: datetime | None = None) -> None:
        self.idle_authoritative = False
        self.next_poll_at = deadline

    def request(self, now: datetime, *, manual_refresh: bool, scan_wake: bool,
                backend_healthy: bool) -> LftpStatusPollRequest:
        if manual_refresh:
            return LftpStatusPollRequest(True, "manual_retry_claim")
        if scan_wake:
            return LftpStatusPollRequest(True, "active_scan_lftp_transition")
        if self.next_poll_at is None and not self.idle_authoritative:
            return LftpStatusPollRequest(True, "no_idle_authority")
        if self.next_poll_at is not None and now >= self.next_poll_at:
            return LftpStatusPollRequest(True, "cadence_due")
        return LftpStatusPollRequest(
            bool(self.rows) and not backend_healthy and not self.retry_active, "unhealthy_cached_status",
        )

    def consume(self, observation: LftpStatusObservation, epoch: int, *, current_epoch: int,
                is_stopped: Callable[[str, str | None], bool] | None = None) -> LftpStatusIntake:
        if observation.settled and epoch != current_epoch:
            observation = LftpStatusObservation("inflight")
        kind = observation.kind
        cached = self.rows
        rows = observation.polled_rows if observation.polled_rows is not None else []
        if kind == "not_due":
            source = "cached_retry" if cached else "cached_idle" if self.idle_authoritative else "retry_empty"
            return LftpStatusIntake(source, cached or [], observation)
        if kind == "inflight":
            # A filtered cache cannot establish absence or change its provenance.
            source = "cached_inflight" if cached else "inflight_empty"
            rows = [row for row in cached if not is_stopped(row.name, row.path_pair_id)] \
                if cached and callable(is_stopped) else list(cached or ())
            self.refresh_at()
            return LftpStatusIntake(source, rows, observation)
        if kind == "legacy_stop":
            return LftpStatusIntake("fresh_healthy", rows, observation)

        finished_at = observation.finished_at
        assert finished_at is not None
        expiry = finished_at + timedelta(seconds=self.max_age_seconds)
        if kind == "healthy":
            recovered = self.retry_active
            self.rows, self.expires_at = rows, expiry
            self.healthy_lease = (expiry, epoch)
            self.idle_authoritative = not rows
            self.retry_active = False
            self.next_poll_at = accepted_status_poll_deadline(finished_at, rows)
            return LftpStatusIntake("fresh_healthy", rows, observation, recovered=recovered)

        if kind == "error":
            source, rows = ("cached_error" if cached else "error_empty"), cached or []
        else:
            source = "cached_unhealthy" if cached else "fresh_unhealthy" if rows else "unhealthy_empty"
            rows = cached or rows
        retry = status_retry_delay(
            finished_at, self.retry_seconds, alive_until=self.expires_at if kind != "error" else None,
            cached=cached or (), retry_active=self.retry_active,
            repeat_from_healthy_cache=self.healthy_lease == (self.expires_at, current_epoch),
        )
        if source == "fresh_unhealthy":
            self.rows, self.expires_at = rows, expiry
        self.retry_active = True
        self.refresh_at(finished_at + retry)
        return LftpStatusIntake(source, rows, observation, retry_delay=retry)


def accepted_status_poll_deadline(finished_at: datetime, rows: Sequence[LftpJobStatus]) -> datetime | None:
    if any(row.state in (LftpJobStatus.State.QUEUED, LftpJobStatus.State.RUNNING) for row in rows):
        return finished_at + _ACTIVE_POLL_INTERVAL
    return None


def positive_running_mirror_identity(status: object) -> tuple[int, str] | None:
    """Return the identity of a running MIRROR with a positive native counter."""
    if (isinstance(status, LftpJobStatus) and status.type is LftpJobStatus.Type.MIRROR
            and status.state is LftpJobStatus.State.RUNNING and type(status.id) is int and status.id >= 0):
        transferred = getattr(status.total_transfer_state, "size_local", None)
        if type(transferred) is int and transferred > 0:
            return status.id, status.type.value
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
