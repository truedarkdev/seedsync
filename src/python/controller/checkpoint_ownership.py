"""Preserve an active file's ownership without trusting a damaged checkpoint."""

from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Callable, Iterable, Mapping, Sequence

from model.transfer import TransferKind, TransferStatus
from model import Model, ModelFile
from system import SystemFile

from .live_progress_projection import active_counter
from .scan import ScannerResult
from .placement_paths import PlacementPaths
from .queue_render import active_generation_snapshot
from .stop_display_progress import queue_transfer_paths
from .storage_geometry import configured_transfers_overlap


_UNHEALTHY = {"cached_unhealthy", "fresh_unhealthy", "error_empty", "unhealthy_empty", "cached_error"}
_CACHED = {"cached_inflight", "cached_retry"}


def _identity(status: TransferStatus) -> tuple[int, str] | None:
    if (isinstance(status, TransferStatus) and status.state == TransferStatus.State.RUNNING
            and status.type in (TransferKind.STREAM, TransferKind.SEGMENTED)
            and type(status.id) is int and status.id >= 0):
        return status.id, status.type.value
    return None


@dataclass(frozen=True, slots=True)
class _InitialZero:
    generation: int
    stage: SystemFile
    witness: tuple
    remote_path: str
    local_path: str


@dataclass(frozen=True, slots=True)
class _Witness:
    job: tuple[int, str]
    lifecycle_epoch: int
    publication_epoch: int
    session: str
    expiry: datetime
    # Preview evidence never participates in checkpoint or command authority.
    measured: bool = field(default=False, compare=False)
    initial: _InitialZero | None = field(default=None, compare=False, repr=False)
    active_identity: tuple | None = field(default=None, compare=False, repr=False)
    awaiting_stage: tuple[int, str, str, int, int] | None = field(default=None, compare=False, repr=False)


@dataclass(slots=True)
class _Recheck:
    owner: _Witness
    requested_at: datetime
    scan_generation: int
    recovered: bool = False
    projection: TransferStatus | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class CheckpointScope:
    session: str | None
    generation: int | None
    epoch: int
    lifecycles: dict[str, int]
    expiry: datetime | None
    retry: bool
    now: datetime
    active: Iterable[tuple[str, str | None, str | None]]
    markers: set[str]
    stopped: Callable[[str, str | None], bool] | None

    def current(self) -> bool:
        return (type(self.session) is str and bool(self.session) and type(self.epoch) is int
                and isinstance(self.lifecycles, dict) and isinstance(self.expiry, datetime)
                and self.expiry.tzinfo is None and self.expiry > self.now)

    def accepted(self) -> set[str]:
        return {ModelFile.build_file_id(name, pair) for name, pair, _ in self.active}

    def owner(self, row: TransferStatus) -> _Witness | None:
        identity = _identity(row)
        lifecycle = self.lifecycles.get(row.file_id, 0)
        if identity is None or type(lifecycle) is not int or self.stopped is None:
            return None
        try:
            if self.stopped(row.name, row.path_pair_id):
                return None
        except Exception:
            return None
        return _Witness(identity, lifecycle, self.epoch, self.session, self.expiry)

    def witnesses(self, rows: Sequence[TransferStatus], counts: Mapping[str, int], poll_epoch: int) -> dict[str, _Witness]:
        if not rows or self.epoch != poll_epoch or not self.current():
            return {}
        accepted = self.accepted()
        return {key: witness for row in rows if (key := row.file_id) in accepted and key not in self.markers
                and counts.get(key) == 1 and (witness := self.owner(row)) is not None}


class CheckpointOwnership:
    """Track ordered scan evidence and commit ownership only after a successful update."""

    def __init__(self) -> None:
        self._session = None
        self._generation = -1
        self.rechecks: dict[str, _Recheck] = {}
        self._committed: dict[str, _Witness] = {}
        self._pending: dict[str, _Witness] | None = None

    def pending_peer(self, row, projection, session, generation, epoch, lifecycle, expiry) -> _Recheck | None:
        """Identify a masked peer for scheduling. Never lend its counters or retire its check."""
        check = self.rechecks.get(row.file_id)
        job = _identity(row)
        if (check is None or job is None or row.type is not TransferKind.SEGMENTED
                or projection is None or projection is not check.projection or _identity(projection) != job
                or projection.file_id != row.file_id or projection.total_transfer_state.size_local is not None
                or projection.local_path != row.local_path or projection.remote_path != row.remote_path
                or session != self._session or generation != self._generation
                or check.owner.expiry <= datetime.now()
                or check.owner != _Witness(job, lifecycle, epoch, session, expiry)):
            return None
        return check

    def recovered_for_intake(self, row, session, generation, epoch, lifecycle, expiry) -> bool:
        """Only ordinary intake can retire the marker or commit a repaired writer."""
        check = self.rechecks.get(row.file_id)
        job = _identity(row)
        return (check is not None and check.recovered and job is not None
                and session == self._session and generation == self._generation
                and check.scan_generation < generation and check.owner.expiry > datetime.now()
                and check.owner == _Witness(job, lifecycle, epoch, session, expiry))

    def stage(self, scope: CheckpointScope, rows: Sequence[TransferStatus], counts: Mapping[str, int],
              epoch: int, source: str, fresh: bool, *, builder=None) -> None:
        if fresh:
            self._pending = scope.witnesses(rows, counts, epoch)
            if not self._pending or builder is None:
                return
            for row in rows:
                key = row.file_id
                if key in self._pending and row.type is TransferKind.SEGMENTED:
                    self._pending[key] = self._measured(scope, self._pending[key], row, builder)
        elif source in _UNHEALTHY:
            self._pending = {}
        elif source in _CACHED and builder is not None and self._committed:
            # The Active scanner may deliver the first measurement between
            # native polls. Bind that leaf on successful adoption only,
            # retaining the original session, job and expiration.
            for row in rows:
                key = row.file_id
                owner = self._committed.get(key)
                if (owner is None or owner.active_identity is not None or row.type is not TransferKind.SEGMENTED
                        or (owner.measured and owner.awaiting_stage is None)
                        or counts.get(key) != 1 or scope.epoch != epoch or not self.continues(scope, row)):
                    continue
                raw = row.total_transfer_state
                if owner.measured:
                    # The first native count can precede the first scan.
                    # Bind only that exact job and its next positive leaf.
                    checkpoint = active_counter(builder.get_active_source_root(key))
                    if (self._session != scope.session
                            or owner.awaiting_stage != (self._generation, row.remote_path, row.local_path,
                                                        raw.size_local, raw.size_remote)
                            or checkpoint is None or checkpoint[1] != raw.size_remote
                            or checkpoint[0] > raw.size_local or key not in scope.accepted()):
                        continue
                elif raw.size_local is not None:
                    continue
                candidate = self._from_active(builder, key, owner)
                if candidate is not owner:
                    if self._pending is None:
                        self._pending = self._committed.copy()
                    self._pending[key] = candidate

    def _from_active(self, builder, key, owner):
        stage = builder.get_active_source_root(key)
        if active_counter(stage) is None or builder.get_local_source_root(key) is not None:
            return owner
        return replace(owner, active_identity=self._active_identity(builder, key), awaiting_stage=None)

    def _measured(self, scope, owner, row, builder):
        """Bind the first positive reading to its already scanned temporary leaf once."""
        key, raw = row.file_id, row.total_transfer_state
        previous = self._committed.get(key)
        positive = type(raw.size_local) is int and raw.size_local > 0
        if positive:
            owner = replace(owner, active_identity=self._active_identity(builder, key))
        partial = positive and type(raw.size_remote) is int and raw.size_local < raw.size_remote
        if previous is not None and previous.measured:
            initial = previous.initial
            if (not partial or initial is None or previous.expiry <= scope.now
                    or previous != replace(owner, expiry=previous.expiry)
                    or (row.local_path, row.remote_path) != (initial.local_path, initial.remote_path)
                    or initial.generation != scope.generation or initial.stage is not builder.get_active_source_root(key)
                    or builder.get_local_source_root(key) is not None):
                initial = None
            return replace(owner, measured=True, initial=initial)
        if not positive:
            return self._from_active(builder, key, owner) if raw.size_local is None else owner
        initial = None
        stage = builder.get_active_source_root(key)
        if (partial and row.local_path and row.remote_path and self._session == scope.session
                and self._generation > 0 and scope.generation in (self._generation, self._generation + 1)
                and type(raw.percent_local) is int and 0 < raw.percent_local < 100
                and raw.percent_local == raw.size_local * 100 // raw.size_remote
                and stage is None and builder.get_local_source_root(key) is None):
            return replace(owner, measured=True, awaiting_stage=(
                self._generation + 1, row.remote_path, row.local_path, raw.size_local, raw.size_remote,
            ))
        if (partial and row.local_path and row.remote_path and self._session == scope.session
                and self._generation == scope.generation and self._generation > 0
                and stage is not None and stage.is_staging and not stage.is_dir and stage.size == 0
                and stage.status_sidecar_ready and stage.status_sidecar_coverage == (0, raw.size_remote)
                and stage.active_stat_witness and stage.active_stat_witness[3:] == (1, "temporary_ctime")
                and not stage.scan_incomplete and not stage.has_staging_collision and not stage.name_lossy
                and builder.get_local_source_root(key) is None):
            initial = _InitialZero(self._generation, stage, stage.active_stat_witness, row.remote_path, row.local_path)
        return replace(owner, measured=True, initial=initial)

    @staticmethod
    def _active_identity(builder, key):
        stage = builder.get_active_source_root(key)
        if stage is None:
            return None
        witness = stage.active_stat_witness
        # A writer may advance ctime, but not change inode, link count or site.
        return witness[:2] + witness[3:] if witness else ()

    def renamed_temporary(self, key: str, stage: SystemFile) -> bool:
        """Match a single writer's existing checkpoint, without granting new scan authority."""
        owner = self._committed.get(key)
        witness = stage.active_stat_witness
        return (owner is not None and owner.measured and witness is not None
                and witness[3:] == (1, "named_ctime") and not stage.status_sidecar_ready
                and stage.status_sidecar_coverage is None and not stage.is_dir
                and stage.is_staging and not stage.has_staging_collision
                and not stage.scan_incomplete and not stage.name_lossy
                and owner.active_identity == (*witness[:2], 1, "temporary_ctime"))

    def same_queue_stage(self, builder, key):
        previous = self._committed.get(key)
        return (previous is not None and previous.active_identity != ()
                and previous.active_identity == self._active_identity(builder, key))

    def corroborated_counter(self, scope: CheckpointScope, row: TransferStatus, builder, scanner) -> bool | None:
        """Confirm the measurement without increasing it. None means Active has not returned yet."""
        key, raw = row.file_id, row.total_transfer_state
        if (self._session != scope.session or self._generation <= 0 or key not in scope.accepted()
                or not self.same_queue_stage(builder, key) or not self.continues(scope, row)
                or builder.get_local_source_root(key) is not None):
            return False
        prior = builder.get_active_source_root(key)
        if active_counter(prior) is None:
            return False
        current, pending = scanner.unread_active_leaf(row.path_pair_id, row.name, self._session, self._generation + 1)
        if pending:
            return None
        # Active marks staging at adoption. Only inspect the queued input.
        return (current is not None and current.active_stat_witness == prior.active_stat_witness
                and not (current.name_lossy or current.scan_incomplete or current.has_staging_collision)
                and current.status_sidecar_ready and type(current.size) is int
                and current.status_sidecar_coverage == (current.size, raw.size_remote)
                and type(raw.size_local) is int and type(raw.size_remote) is int
                and prior.size <= raw.size_local <= current.size < raw.size_remote)

    def queue_peer_denial(self, scope: CheckpointScope, peer: ModelFile, controller, builder) -> str | None:
        """A newer scan admission alone cannot contradict an existing measurement."""
        key = peer.file_id
        state = controller._lftp_status
        receipt = state.origin(scope.epoch)
        preview = None
        if receipt is None:
            # A second Queue can supersede the first Queue's measured preview
            # before intake. It can keep those exact bytes under the old lease.
            preview = controller._Controller__lftp_owner.discarded_queue_preview(key, scope.epoch)
            if (preview is None or state.latest is not None or state.adopted is not None
                    or not state.rows or preview[1] is not controller._Controller__model.active_progress_overlay(key)):
                return "receipt"
        elif not receipt.complete or receipt.unobserved or receipt.exits:
            return "receipt"
        if state.healthy_lease != (scope.expiry, scope.epoch - 1 if preview is not None else scope.epoch):
            return "lease"
        if key in controller._pending_completions:
            return "completion"
        if builder.get_local_source_root(key) is not None:
            return "local_present"
        if not controller.scans.remote_covered(peer):
            return "remote_unknown"
        if controller.scans.resume_blocked(peer.path_pair_id, peer.full_path):
            evidence = controller.scans.evidence()
            if evidence.local_scan is None or evidence.progressive is None:
                return "access_denied"
            denial = evidence.progressive.queue_peer_refresh_denial(
                peer.path_pair_id, peer.full_path, evidence.local_scan.session_token)
            if denial is not None:
                return denial
        if controller.scans.awaiting_local_scan(peer):
            return "move_invalidation"
        stage = builder.get_active_source_root(key)
        if stage is None or not stage.active_stat_witness or stage.active_stat_witness[3:] != (1, "temporary_ctime"):
            return "stage"
        row = builder.get_lftp_status(key)
        rows = [item for item in state.rows if item.file_id == key]
        if preview is not None:
            if preview[0] is not row:
                return "row"
            scan = active_generation_snapshot(controller)
            if scan is None or scan[:2] != (scope.session, self._generation):
                return "scan_owner"
        if row is None or row.type is not TransferKind.SEGMENTED or len(rows) != 1 or rows[0] is not row:
            return "row"
        # Retention is scoped to the already adopted leaf. New credit still
        # requires the scanner's current generation at the preview boundary.
        if self._session != scope.session or self._generation <= 0 or key not in scope.accepted():
            return "scan_owner"
        if not self.same_queue_stage(builder, key) or not self.continues(scope, row):
            return "checkpoint"
        model = controller._Controller__model
        overlay = model.active_progress_overlay(key)
        count = row.total_transfer_state.size_local
        if (overlay is None or type(count) is not int or type(overlay.transferred_size) is not int
                or not count < overlay.transferred_size == peer.transferred_size):
            return "counter"
        if model.published_file_job_identity(key) != (row.id, row.type.value):
            return "job"
        base = state.preview_base(row, overlay)
        if base is not row:
            scan = active_generation_snapshot(controller)
            if scan is None or scan[0] != scope.session:
                return "scan_owner"
            if scan[1] != self._generation:
                # Another writer can change in an unread scan. Only retain
                # this peer when the next result confirms its exact leaf.
                current, _ = controller._Controller__active_scan_process.unread_active_leaf(
                    row.path_pair_id, row.name, scope.session, self._generation + 1)
                if (current is None or current.active_stat_witness != stage.active_stat_witness
                        or current.scan_incomplete or current.name_lossy or current.has_staging_collision
                        or not current.status_sidecar_ready or current.size != stage.size
                        or current.status_sidecar_coverage != stage.status_sidecar_coverage):
                    return "scan_owner"
        if not builder.preview_regular(row, base, model.get_file(key), retained=overlay):
            return "projection"
        return None

    def finish(self, success: bool) -> None:
        if not success:
            self._committed.clear()
        elif self._pending is not None:
            self._committed = self._pending
        self._pending = None

    def continues(self, scope: CheckpointScope, row: TransferStatus, require_current_scan: bool = False,
                  *, initial: SystemFile | None = None) -> bool:
        """Check the last committed owner without refreshing its lifetime."""
        key = row.file_id
        previous = self._committed.get(key)
        if require_current_scan and (self._session != scope.session or self._generation <= 0
                                     or self._generation != scope.generation or key not in scope.accepted()):
            return False
        if (previous is None or key in self.rechecks or key in scope.markers or not scope.current()
                or scope.retry or previous.expiry <= scope.now):
            return False
        if initial is not None:
            start = previous.initial
            if (not require_current_scan or start is None or start.generation != scope.generation
                    or initial is not start.stage or initial.active_stat_witness != start.witness
                    or row.remote_path != start.remote_path or row.local_path != start.local_path):
                return False
        owner = scope.owner(row)
        return owner is not None and previous == replace(owner, expiry=previous.expiry)

    def carry_queue_peers(self, target: ModelFile, model: Model, roots: PlacementPaths,
                          scope: CheckpointScope, rows: Sequence[TransferStatus], previous_epoch: int) -> None:
        """A disjoint Queue retires the poll, not the peer's need for a checkpoint scan."""
        if (not rows or not (self._committed or self.rechecks) or scope.retry is not False or not scope.current()
                or scope.epoch != previous_epoch + 1):
            return
        destination = queue_transfer_paths(target, roots)
        if destination is None:
            return
        accepted = scope.accepted()
        counts = Counter(row.file_id for row in rows)
        for row in rows:
            key = row.file_id
            if key not in accepted or counts[key] != 1 or key == target.file_id:
                continue
            check = self.rechecks.get(key)
            prior = check.owner if check is not None else self._committed.get(key)
            if prior is None or prior.publication_epoch != previous_epoch or (owner := scope.owner(row)) is None:
                continue
            peer = model.published_file(key)
            if peer is None or peer.is_dir or peer.state != ModelFile.State.DOWNLOADING:
                continue
            if prior.expiry != owner.expiry:
                # Intake can renew the status lease before Queue supersedes
                # the render that would commit its checkpoint. Carry only the
                # surviving measured peer, under its original shorter lease.
                overlay = model.active_progress_overlay(key)
                count = row.total_transfer_state.size_local
                if (check is not None or key in scope.markers or not scope.now < prior.expiry < owner.expiry
                        or row.type is not TransferKind.SEGMENTED or not prior.active_identity
                        or prior.active_identity[2:] != (1, "temporary_ctime")
                        or model.published_file_job_identity(key) != prior.job or overlay is None
                        or type(count) is not int or type(overlay.transferred_size) is not int
                        or not count < overlay.transferred_size == peer.transferred_size):
                    continue
                owner = replace(owner, expiry=prior.expiry)
            if replace(prior, publication_epoch=scope.epoch) != owner:
                continue
            source = queue_transfer_paths(peer, roots)
            if source is None or configured_transfers_overlap(destination, source):
                continue
            # Keep the original deadline, job, scanner session and root epoch.
            # No counters are restored until reconcile sees a newer valid scan.
            if check is not None:
                check.owner = owner
            else:
                self._committed[key] = replace(owner, active_identity=prior.active_identity)

    def presentation(self, scope: CheckpointScope, rows: Sequence[TransferStatus], filtered: Sequence[TransferStatus],
                     counts: Mapping[str, int], epoch: int, source: str, fresh: bool) -> set[str]:
        if not rows or scope.retry is not False or not scope.current() or not (fresh or source in _CACHED):
            return set()
        owners = scope.witnesses(filtered, counts, epoch) if fresh else self._committed
        if not owners:
            return set()
        # A synthetic or duplicate row cannot claim an accepted job.
        accepted = owners.keys() if fresh else scope.accepted()
        occurrences = Counter(row.file_id for row in rows)
        return {key for row in rows if (key := row.file_id) in owners and key in accepted and key not in scope.markers
                and occurrences[key] == 1 and counts.get(key) == 1 and _identity(row) == owners[key].job
                and (fresh or scope.owner(row) == owners[key])}

    def _ordered(self, scope: CheckpointScope, scan: ScannerResult | None) -> bool:
        if scope.session != self._session:
            self._session, self._generation = scope.session, -1
        if (isinstance(scan, ScannerResult) and type(scope.session) is str and scope.session
                and scan.session_token == scope.session and type(scope.generation) is int
                and type(scan.generation) is int and 0 < scan.generation <= scope.generation
                and self._generation < scan.generation):
            self._generation = scan.generation
            return True
        return False

    def reconcile(self, scope: CheckpointScope, prior: Sequence[TransferStatus],
                  current: Mapping[str, Sequence[TransferStatus]], previous_markers: set[str],
                  scan: ScannerResult | None, source: str, fresh: bool) -> dict[str, TransferStatus]:
        ordered = self._ordered(scope, scan)
        if not scope.markers and not self.rechecks:
            return {}
        if source in _UNHEALTHY or scope.retry is True or not scope.current() or not (fresh or source in _CACHED):
            self.rechecks.clear()
            return {}
        valid = (ordered and scan.failed is False and isinstance(scan.scan_started_at, datetime)
                 and scan.scan_started_at.tzinfo is None and scan.scan_started_at <= scope.now)
        new = scope.markers - previous_markers
        if new and valid:
            prior_jobs = {}
            for row in prior:
                if (key := row.file_id) in new:
                    prior_jobs[key] = None if key in prior_jobs else _identity(row)
            for key in new & scope.accepted():
                rows = current.get(key, ())
                owner = scope.owner(rows[0]) if len(rows) == 1 else None
                if owner is not None and owner.job == prior_jobs.get(key) and (fresh or self._committed.get(key) == owner):
                    self.rechecks[key] = _Recheck(owner, scope.now, scan.generation)

        # A scan can repair many checkpoints. Inspect its files at most once.
        ready = None
        invalid = set(scan.malformed_status_only_file_ids) if valid and self.rechecks else set()
        replacements = {}
        for key, check in tuple(self.rechecks.items()):
            rows = current.get(key, ())
            owner = check.owner
            if (key not in scope.markers or scope.session != owner.session or scope.epoch != owner.publication_epoch
                    or scope.lifecycles.get(key, 0) != owner.lifecycle_epoch):
                del self.rechecks[key]
                continue
            if len(rows) != 1 or _identity(rows[0]) != owner.job:
                if fresh:
                    del self.rechecks[key]
                continue
            row = rows[0]
            witness = scope.owner(row)
            if witness is None or (not fresh and witness != owner):
                del self.rechecks[key]
                continue
            check.owner = witness
            if scan is not None:
                check.recovered = False
                if (valid and scan.generation > check.scan_generation and scan.scan_started_at > check.requested_at
                        and key not in invalid):
                    if ready is None:
                        ready = {ModelFile.build_file_id(item.name, item.path_pair_id) for item in scan.files
                                 if isinstance(item, SystemFile) and item.status_sidecar_ready is True}
                    check.recovered = key in ready
            if fresh and check.recovered:
                scope.markers.discard(key)
                del self.rechecks[key]
                continue
            replacement = TransferStatus(row.id, row.type, row.state, row.name, row.remote_path, row.local_path)
            replacement.path_pair_id, replacement.path_pair_name = row.path_pair_id, row.path_pair_name
            check.projection = replacement
            replacements[key] = replacement
        return replacements
