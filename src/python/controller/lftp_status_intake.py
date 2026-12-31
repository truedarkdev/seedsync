"""Decide which LFTP status observation an updater tick can use."""

from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import time
from typing import Callable, Iterator, Literal, NamedTuple, Sequence, get_args

from lftp import LftpError, LftpJobStatusParserError
from model import ActiveProgressOverlay
from model.transfer import TransferExit, TransferKind, TransferPoll as LftpStatusResult, TransferStatus


LftpStatusSource = Literal[
    "cached_error", "cached_idle", "cached_inflight", "cached_retry", "cached_unhealthy",
    "error_empty", "fresh_healthy", "fresh_unhealthy", "inflight_empty", "retry_empty", "unhealthy_empty",
]
LFTP_STATUS_SOURCES = frozenset(get_args(LftpStatusSource))
_PollReason = Literal[
    "manual_retry_claim", "active_scan_lftp_transition", "no_idle_authority", "cadence_due", "unhealthy_cached_status",
]
_ObservationKind = Literal[
    "not_due", "inflight", "healthy", "unhealthy", "incomplete_membership", "error", "legacy_stop",
]

# Running owners use a fixed-rate cadence anchored at the adopted poll.
_ACTIVE_POLL_INTERVAL = timedelta(milliseconds=100)
_FIRST_ACTIVE_RETRY = timedelta(milliseconds=250)
_REPEATED_ACTIVE_RETRY = timedelta(seconds=1)
_UNCONFIRMED_RETRY = timedelta(seconds=5)


class PendingMeasurement(TransferStatus):
    """Keep the job visible while waiting for a sample for its new source."""

    __slots__ = ("_previous",)

    def __init__(self, row: TransferStatus):
        super().__init__(row.id, row.type, row.state, row.name, row.remote_path, row.local_path)
        self.path_pair_id, self.path_pair_name = row.path_pair_id, row.path_pair_name
        self._previous = row.total_transfer_state

    @staticmethod
    def accept(row: TransferStatus, prior: TransferStatus | None) -> TransferStatus:
        if (isinstance(prior, PendingMeasurement) and row.id == prior.id and row.type == prior.type
                and row.state == prior.state and row.total_transfer_state is prior._previous):
            return prior
        return row


class LftpStatusPollRequest(NamedTuple):
    due: bool
    reason: _PollReason


class LftpStatusObservation(NamedTuple):
    kind: _ObservationKind
    polled_rows: list[TransferStatus] | None = None
    completed: bool = False
    finished_at: datetime | None = None
    error: Exception | None = None

    @property
    def settled(self) -> bool:
        # A failed read can schedule a retry without returning a snapshot.
        return self.completed or self.error is not None


def observe_status_poll(
        read_snapshot: Callable[[], tuple[list[TransferStatus], bool] | None],
        clock: Callable[[], datetime], *,
        verify_native_empty: Callable[[list[TransferStatus]], bool] | None = None,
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
    rows: list[TransferStatus]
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


@dataclass(frozen=True)
class PositiveStatusRows:
    statuses: list[TransferStatus]
    identities: tuple
    publication_epoch: int
    accepted_ns: int = field(default_factory=lambda: time.monotonic_ns())
    started_ns: int | None = None


@dataclass(frozen=True, slots=True, eq=False)
class StatusReceipt:
    """One accepted poll. Keep native membership bound to the exact returned list."""

    statuses: list[TransferStatus]
    epoch: int
    poll: str | None
    census: tuple | None = None
    accepted_ns: int = field(default_factory=lambda: time.monotonic_ns())

    exits: tuple[TransferExit, ...] = ()
    complete: bool = True
    unobserved: tuple[TransferStatus, ...] = ()
    staged_display: tuple[object, ...] = field(default=(), compare=False, repr=False)
    stage_recheck: object | None = field(default=None, compare=False, repr=False)

    def membership_states(self, statuses: list[TransferStatus] | None, epoch: int) -> Iterator[TransferStatus.State | None] | None:
        census = self.census
        if (self.epoch != epoch or self.statuses is not statuses or not isinstance(statuses, list)
                or not isinstance(census, tuple) or len(census) != 5 or census[1] is not True
                or census[2] is not True or census[3:] != (epoch, self.poll)):
            return None
        rows = census[0]
        if not isinstance(rows, tuple) or len(rows) != len(statuses):
            return None
        return (row[5] if isinstance(row, tuple) and len(row) == 7
                and row[0] == status.file_id and row[5] is status.state else None for row, status in zip(rows, statuses))


@dataclass(frozen=True, slots=True)
class PeerLease:
    """An omitted job may keep its own overlay until the original poll expires."""

    epoch: int
    expires: datetime
    jobs: dict[str, tuple[int, str]]


class _PreviewBase(NamedTuple):
    prior: TransferStatus
    active: TransferStatus
    overlay: ActiveProgressOverlay
    epoch: int
    expiry: datetime


@dataclass
class LftpStatusState:
    """Keep poll deadlines and adopted status together on the Controller turn."""

    rows: list[TransferStatus] | None = field(default_factory=list)
    idle_authoritative: bool = False
    next_poll_at: datetime | None = None
    expires_at: datetime | None = None
    retry_active: bool = False
    retry_seconds: int = 1
    max_age_seconds: int = 3
    healthy_lease: tuple[datetime | None, int] | None = None

    latest: StatusReceipt | None = None
    adopted: StatusReceipt | None = None
    positive: PositiveStatusRows | None = None
    peers: PeerLease | None = None
    _poll_started_ns: int | None = None
    render_overrun: StatusReceipt | None = None
    queue_refresh: tuple[str, int, int] | None = None
    native_observation: dict | None = field(default=None, repr=False, compare=False)
    _preview_bases: dict[str, _PreviewBase] = field(default_factory=dict, repr=False, compare=False)

    def remember_preview_base(self, prior: TransferStatus, active: TransferStatus, overlay: ActiveProgressOverlay,
                              epoch: int) -> None:
        """Bind the displayed measurement to its structural input and original deadline."""
        origin = epoch if self.adopted is not None else epoch - 1
        if self.expires_at is not None and self.healthy_lease == (self.expires_at, origin):
            self._preview_bases[active.file_id] = _PreviewBase(prior, active, overlay, epoch, self.expires_at)

    def measured_preview(self, active: TransferStatus, epoch: int) -> ActiveProgressOverlay | None:
        """Return existing counters only while the same poll still owns them."""
        witness = self._preview_bases.get(active.file_id)
        if (witness is not None and witness.active is active and witness.epoch == epoch
                and self.expires_at == witness.expiry and self.healthy_lease == (witness.expiry, epoch)):
            return witness.overlay
        return None

    def preview_base(self, active: TransferStatus, overlay: ActiveProgressOverlay) -> TransferStatus:
        witness = self._preview_bases.get(active.file_id)
        if witness is not None and witness.active is active and witness.overlay is overlay:
            return witness.prior
        return active

    def queued_preview_base(self, active: TransferStatus, overlay: ActiveProgressOverlay,
                            epoch: int) -> TransferStatus | None:
        # A second Queue can arrive before the first poll is adopted. Only
        # its exact surviving overlay can cross that cached rebuild.
        if self.healthy_lease == (self.expires_at, epoch - 1):
            return self.preview_base(active, overlay)
        witness = self._preview_bases.get(active.file_id)
        if (witness is not None and witness.epoch == epoch - 1 and witness.expiry == self.expires_at
                and self.healthy_lease == (witness.expiry, witness.epoch - 1)
                and witness.active is active and witness.overlay is overlay):
            return witness.prior
        return None

    @property
    def census(self) -> tuple | None:
        return self.latest.census if self.latest is not None else None

    def begin_poll(self, *, asynchronous: bool) -> None:
        self.queue_refresh = None
        self.native_observation = None
        self._poll_started_ns = time.monotonic_ns()
        self.render_overrun = None
        # Positive evidence can still support peer progress during a pending
        # poll. Absence of a job requires a new complete native census.
        self.latest = None
        if not asynchronous:
            self.positive = None

    def _carry(self, keys: set[str], prior: int, epoch: int) -> PeerLease | None:
        expiry = self.expires_at
        if not keys:
            return None
        if expiry is not None and self.healthy_lease == (expiry, prior):
            jobs: dict[str, tuple[int, str]] = {}
            seen: set[str] = set()
            for row in self.rows or ():
                key = row.file_id
                if key in seen:
                    jobs.pop(key, None)
                elif key in keys and (identity := positive_running_mirror_identity(row)) is not None:
                    jobs[key] = identity
                seen.add(key)
        elif self.peers is not None and self.peers.epoch == prior:
            expiry = self.peers.expires
            jobs = {key: job for key, job in self.peers.jobs.items() if key in keys}
        else:
            return None
        return PeerLease(epoch, expiry, jobs) if jobs else None

    def retire(self, *, epoch: int = 0, peers: set[str] | None = None) -> None:
        self.queue_refresh = None
        self.native_observation = None
        self._poll_started_ns = None
        self.render_overrun = None
        self.peers = self._carry(peers or set(), epoch - 1, epoch)
        if self._preview_bases:
            self._preview_bases = {key: base for key, base in self._preview_bases.items()
                                   if peers and key in peers and base.epoch == epoch - 1 and base.expiry == self.expires_at}
        self.latest = self.positive = self.adopted = None

    def accept_native(self, result: LftpStatusResult, epoch: int, poll: str | None) -> tuple[tuple[tuple[object, ...], ...], bool, bool, int, str | None]:
        census = (result.rows if result.complete else (), result.healthy, result.complete, epoch, poll)
        self._preview_bases.clear()
        started, self._poll_started_ns = self._poll_started_ns, None
        self.positive = (PositiveStatusRows(result.statuses, result.rows, epoch, started_ns=started)
                         if result.healthy is True and result.positive is True else None)
        self.latest = StatusReceipt(result.statuses, epoch, poll, census, complete=result.complete,
                                    staged_display=result.staged_display if result.healthy else (),
                                    stage_recheck=result.stage_recheck if result.complete and result.healthy else None,
                                    exits=result.exits if result.complete and result.healthy else ())
        return census

    def membership_states(self, statuses: list[TransferStatus] | None, epoch: int) -> Iterator[TransferStatus.State | None] | None:
        receipt = self.latest
        return receipt.membership_states(statuses, epoch) if receipt is not None else None

    def origin(self, epoch: int) -> StatusReceipt | None:
        receipt = self.adopted
        if receipt is None or receipt.statuses is not self.rows or receipt.epoch != epoch:
            return None
        return receipt

    def refreshing_current(self, intake: LftpStatusIntake, epoch: int, current_epoch: int, now: datetime) -> bool:
        """A routine refresh can preserve scheduling decisions, never authorize placement."""
        return (
            intake.source == "cached_inflight" and epoch == current_epoch
            and not self.retry_active and self.expires_at is not None and now <= self.expires_at
            and self.healthy_lease == (self.expires_at, epoch) and self.origin(epoch) is not None
        )

    def known_rows(self, epoch: int) -> list[TransferStatus]:
        receipt = self.origin(epoch)
        if receipt is not None and receipt.unobserved:
            return [*receipt.statuses, *receipt.unobserved]
        return list(self.rows or ())

    def include_unobserved(
            self, rows: list[TransferStatus], epoch: int, malformed: set[str],
            stopped: Callable[[str, str | None], bool],
    ) -> list[TransferStatus]:
        receipt = self.origin(epoch)
        if receipt is None or not receipt.unobserved:
            return rows
        shown = {row.file_id for row in rows}
        return [*rows, *(row for row in receipt.unobserved if row.file_id not in shown
                         and row.file_id not in malformed and not stopped(row.name, row.path_pair_id))]

    def can_observe_absence(self, intake: LftpStatusIntake, epoch: int) -> bool:
        if intake.fresh_healthy:
            receipt = self.origin(epoch)
            # Direct adapters return an atomic listing. A native census may
            # positively identify a running job while still omitting others.
            return receipt is None or receipt.complete
        return intake.healthy and self.idle_authoritative and not self.retry_active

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
                is_stopped: Callable[[str, str | None], bool] | None = None,
                awaiting_file: bool = False) -> LftpStatusIntake:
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
        if (kind == "healthy" and not rows and self.latest is not None
                and self.latest.statuses is rows and not self.latest.complete):
            kind = "incomplete_membership"
            observation = observation._replace(kind=kind)
        if kind == "healthy":
            recovered = self.retry_active
            receipt = self.latest
            if receipt is not None and receipt.statuses is rows and receipt.epoch == epoch:
                if not receipt.complete:
                    # Preserve omitted owners separately. A partial response
                    # cannot refresh their samples or settle their jobs.
                    observed = {row.file_id for row in rows}
                    omitted = tuple(row for row in self.known_rows(epoch) if row.file_id not in observed
                                    and not (is_stopped and is_stopped(row.name, row.path_pair_id)))
                    receipt = replace(receipt, unobserved=omitted)
                self.adopted = receipt
            else:
                self.adopted = None
            omitted_ids: set[str] = {row.file_id for row in self.adopted.unobserved} if self.adopted else set()
            self.peers = self._carry(omitted_ids, epoch, epoch)
            self.rows, self.expires_at = rows, expiry
            complete = self.adopted is None or self.adopted.complete
            self.healthy_lease = (expiry, epoch) if complete else None
            self.idle_authoritative = complete and not rows
            self.retry_active = False
            self.next_poll_at = accepted_status_poll_deadline(finished_at, rows)
            return LftpStatusIntake("fresh_healthy", rows, observation, recovered=recovered)

        if kind == "error":
            source, rows = ("cached_error" if cached else "error_empty"), cached or []
        else:
            source = "cached_unhealthy" if cached else "fresh_unhealthy" if rows else "unhealthy_empty"
            rows = cached or rows
        current_lease = self.healthy_lease == (self.expires_at, current_epoch)
        retry = status_retry_delay(
            finished_at, self.retry_seconds, alive_until=self.expires_at if current_lease or kind != "error" else None,
            cached=cached or (), retry_active=self.retry_active, current_lease=current_lease,
        )
        if awaiting_file and kind == "incomplete_membership" and not rows and not cached:
            # An ambiguous first empty reply cannot retire an accepted Queue.
            # Ask for a new census promptly without treating it as idle.
            retry = min(retry, _REPEATED_ACTIVE_RETRY if self.retry_active else _FIRST_ACTIVE_RETRY)
        if source == "fresh_unhealthy":
            self.rows, self.expires_at = rows, expiry
        self.retry_active = True
        self.refresh_at(finished_at + retry)
        return LftpStatusIntake(source, rows, observation, retry_delay=retry)


def accepted_status_poll_deadline(finished_at: datetime, rows: Sequence[TransferStatus]) -> datetime | None:
    if any(row.state in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING) for row in rows):
        return finished_at + _ACTIVE_POLL_INTERVAL
    return None


def positive_running_mirror_identity(status: object) -> tuple[int, str] | None:
    """Return the identity of a running MIRROR with a positive native counter."""
    if (isinstance(status, TransferStatus) and status.type is TransferKind.FOLDER_WORK
            and status.state is TransferStatus.State.RUNNING and type(status.id) is int and status.id >= 0):
        transferred = getattr(status.total_transfer_state, "size_local", None)
        if type(transferred) is int and transferred > 0:
            return status.id, status.type.value
    return None


def status_retry_delay(
        finished_at: datetime, configured_seconds: int, *, alive_until: datetime | None,
        cached: Sequence[TransferStatus], retry_active: bool, current_lease: bool,
) -> timedelta:
    # Retry fast while a previously observed running owner is still current.
    # Repeated fast retries require healthy cache provenance through the next attempt.
    delay = timedelta(seconds=configured_seconds)
    if alive_until is None or alive_until <= finished_at or not any(
            row.state == TransferStatus.State.RUNNING for row in cached):
        return delay
    if not current_lease:
        return delay if retry_active else min(delay, _UNCONFIRMED_RETRY)
    interval = _REPEATED_ACTIVE_RETRY if retry_active else _FIRST_ACTIVE_RETRY
    return min(delay, interval) if alive_until > finished_at + interval else delay
