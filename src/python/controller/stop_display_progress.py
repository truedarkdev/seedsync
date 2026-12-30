"""Retain separately witnessed peer progress across transfer turnover."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import posixpath
from threading import get_ident
from time import monotonic_ns

from lftp import LftpError
from model.transfer import TransferKind, TransferStatus
from model import ActiveProgressOverlay, Model, ModelFile

from .lftp_status_intake import LftpStatusState, PositiveStatusRows
from .model_builder import ModelBuilder
from .placement_paths import PlacementPaths
from .scan.authority import ScanToken
from .scan.scanner_process import ScannerProcess
from .queue_command import transfer_relative_path
from .storage_geometry import configured_transfer_paths, configured_transfers_overlap


@dataclass(frozen=True)
class StopPeerFences:
    status: LftpStatusState
    publication_epoch: Callable[[], int]
    scanner: Callable[[str], ScannerProcess | None]
    tokens: Callable[[str], Mapping[str | None, ScanToken]]
    generation: Callable[[], tuple[int, int, int]]
    file_epoch: Callable[[str], int]
    completing: Callable[[str], bool]
    stopped: Callable[[str, str | None], bool]


@dataclass(frozen=True)
class _AcceptedStatuses:
    rows: list[TransferStatus]
    publication_epoch: int
    accepted_ns: int


@dataclass(frozen=True)
class _StopPeerProgress:
    file_id: str
    path_pair_id: str
    job: tuple[int, str]
    overlay: ActiveProgressOverlay
    accepted: _AcceptedStatuses
    source_tokens: tuple
    custody: tuple
    command_sequence: int
    path_generation: int
    collision_epoch: int


def _peer_scan_tokens(authority: StopPeerFences, path_pair_id: str):
    tokens = []
    for side in ("local", "remote"):
        scanner = authority.scanner(side)
        lock = getattr(scanner, "root_scan_admission_lock", None)
        if lock is None or not lock.acquire(blocking=False):
            return None
        try:
            source = scanner.root_scan_authority_snapshot(path_pair_id)
            accepted = authority.tokens(side).get(path_pair_id)
            if source is None or accepted is None or accepted[0] != source[0] or not source[2] <= accepted[1] <= source[1]:
                return None
            tokens.append(accepted)
        finally:
            lock.release()
    return tuple(tokens)

def _prepare_stop_peer(authority: StopPeerFences, model, builder, stopped_id, accepted, jobs, *, allow_counterless_base=False):
    by_id = {row.file_id: row for row in accepted.rows}
    if by_id.keys() != jobs.keys():
        return None
    peer_id, = jobs.keys() - {stopped_id}
    peer = by_id[peer_id]
    stopped = by_id[stopped_id]
    if not all(row.type is TransferKind.FOLDER_WORK and row.state is TransferStatus.State.RUNNING
               and (row.id, row.type.value) == jobs[row.file_id] for row in (peer, stopped)):
        return None
    for paths in ((peer.remote_path, stopped.remote_path), (peer.local_path, stopped.local_path)):
        if not all(isinstance(path, str) and posixpath.isabs(path) for path in paths):
            return None
        normalized = tuple(map(posixpath.normpath, paths))
        if posixpath.commonpath(normalized) in normalized:
            return None
    pair = peer.path_pair_id
    if (pair is None or pair in builder.unknown_local_path_pair_ids_snapshot()
            or authority.completing(peer_id)):
        return None
    peer_custody = builder.active_staging_custody(peer_id)
    stopped_custody = builder.active_staging_custody(stopped_id)
    if (peer_custody is None or stopped_custody is None
            or not {witness[:2] for _, witness in peer_custody}.isdisjoint(
                witness[:2] for _, witness in stopped_custody)):
        return None
    overlay = model.active_progress_overlays_snapshot().get(peer_id)
    source_tokens = _peer_scan_tokens(authority, pair)
    if overlay is None or source_tokens is None:
        return None
    current = model.matching_active_progress_overlays(
        {peer_id: (overlay, jobs[peer_id])},
        lambda key: authority.file_epoch(key),
        counterless_base_file_ids={peer_id} if allow_counterless_base else frozenset(),
    )
    if current:
        return _StopPeerProgress(
            peer_id, pair, jobs[peer_id], overlay, accepted, source_tokens, peer_custody,
            *authority.generation(),
        )
    return None

def _current_stop_peer(authority: StopPeerFences, model, builder, witness, *, allow_counterless_base=False):
    """Validate the existing carry until a new status poll or a changed authority."""
    if (witness is None or witness.accepted.rows is not authority.status.rows
            or (witness.command_sequence, witness.path_generation, witness.collision_epoch) != authority.generation()
            or not 0 <= monotonic_ns() - witness.accepted.accepted_ns < 1_000_000_000):
        return {}
    key = witness.file_id
    if (not model.has_root_file(key) or authority.completing(key)
            or _peer_scan_tokens(authority, witness.path_pair_id) != witness.source_tokens
            or builder.active_staging_custody(key) != witness.custody
            or witness.path_pair_id in builder.unknown_local_path_pair_ids_snapshot()):
        return {}
    root = model.get_file(key)
    overlay = {key: (witness.overlay, witness.job)}
    if (authority.stopped(root.full_path, root.path_pair_id)
            or not model.matching_active_progress_overlays(
                overlay, lambda file_id: authority.file_epoch(file_id),
                counterless_base_file_ids={key} if allow_counterless_base else frozenset(),
            )):
        return {}
    return overlay

class OrdinaryStopPeerProgress:
    """Keep one independently witnessed peer display on the ordinary Stop path."""

    def __init__(self, authority: StopPeerFences):
        self._authority = authority
        self._owner_thread = get_ident()
        self._accepted = None
        self._scan = None
        self._last_custody: dict[str, tuple] = {}
        self._witness = None
        self._replaced: dict[str, int] = {}
        self._positive: PositiveStatusRows | None = None

    def accept_status(self, statuses, evidence: PositiveStatusRows | None):
        self.invalidate()
        authority = self._authority
        epoch = authority.publication_epoch()
        if (get_ident() != self._owner_thread or evidence is None or evidence.publication_epoch != epoch
                or statuses is not evidence.statuses or statuses is not authority.status.rows
                or not isinstance(statuses, list) or len(evidence.identities) != len(statuses)):
            return
        self._positive = evidence
        if len(statuses) != 2:
            return
        for row, status in zip(evidence.identities, statuses, strict=True):
            transfer = getattr(status, "total_transfer_state", None)
            if (not isinstance(status, TransferStatus) or type(status.id) is not int or status.id < 0
                    or status.type is not TransferKind.FOLDER_WORK or status.state is not TransferStatus.State.RUNNING
                    or type(getattr(transfer, "size_local", None)) is not int or transfer.size_local <= 0
                    or type(getattr(transfer, "percent_local", None)) is not int or transfer.percent_local <= 0
                    or row != (status.file_id, status.path_pair_id, status.remote_path, status.local_path,
                               status.type, status.state, status.job_correlation)):
                return
        if statuses[0].file_id != statuses[1].file_id and statuses[0].id != statuses[1].id:
            self._accepted = _AcceptedStatuses(statuses, epoch, monotonic_ns())

    def accept_active_scan(self, scanner, result):
        # A failed scan revokes permission to carry progress. Keep the last
        # valid identities only to detect replacements across the gap.
        self._scan = None
        if (get_ident() != self._owner_thread or result.failed or not isinstance(result.session_token, str)
                or not result.session_token or type(result.generation) is not int or result.generation < 0):
            return
        custody = {}
        incomplete = set()
        for root in result.files:
            file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
            identities = ModelBuilder.scanned_staging_custody(root)
            if identities is None or file_id in custody or file_id in incomplete:
                # One incomplete subtree cannot hide another root's replacement.
                incomplete.add(file_id)
                custody.pop(file_id, None)
                continue
            custody[file_id] = identities
        observed = monotonic_ns()
        # A matching builder and scan can both describe a replacement.
        # New members and checkpoint updates are normal during a mirror.
        for key in custody.keys() & self._last_custody.keys():
            before = self._last_custody[key]
            current = dict(custody[key])
            if any(current.get(path, ())[:2] != stat[:2] for path, stat in before):
                self._replaced[key] = observed
        # A missing root cannot establish continuity. Remember its last valid
        # comparison while the job remains in the poll without granting custody.
        active = {row.file_id for row in self._authority.status.rows or ()}
        self._last_custody = {key: prior for key, prior in self._last_custody.items() if key in active}
        self._last_custody.update(custody)
        self._replaced = {key: when for key, when in self._replaced.items() if key in self._last_custody}
        self._scan = (scanner, result.session_token, result.generation, observed, custody)

    def _contradicted(self, model, builder):
        # A delayed response may have been collected before the replacement.
        # Rebind only on a later poll confirming this exact job and overlay.
        rejected = set(self._replaced)
        positive = self._positive
        if (not rejected or positive is None or positive.started_ns is None
                or positive.statuses is not self._authority.status.rows
                or not 0 <= monotonic_ns() - positive.accepted_ns < 1_000_000_000
                or positive.publication_epoch != self._authority.publication_epoch()):
            return rejected
        seen = set()
        for row, status in zip(positive.identities, positive.statuses, strict=True):
            key = status.file_id
            if key not in self._replaced:
                continue
            if key in seen:
                rejected.add(key)
                continue
            seen.add(key)
            overlay = model.active_progress_overlay(key)
            size = status.total_transfer_state.size_local
            if (positive.started_ns > self._replaced[key] and status.state is TransferStatus.State.RUNNING
                    and row == (key, status.path_pair_id, status.remote_path, status.local_path,
                                status.type, status.state, status.job_correlation)
                    and self._custody_matches(builder, (key,))
                    and model.published_file_job_identity(key) == (status.id, status.type.value)
                    and type(size) is int and size > 0 and overlay is not None and size == overlay.transferred_size):
                rejected.discard(key)
        return rejected

    def _active_scan_current(self):
        scan = self._scan
        if scan is None or not 0 <= monotonic_ns() - scan[3] < 1_000_000_000:
            return False
        scanner, session, generation, _observed, _custody = scan
        if scanner is not self._authority.scanner("active"):
            return False
        lock = scanner.root_scan_admission_lock
        if not lock.acquire(blocking=False):
            return False
        try:
            current = scanner.root_scan_authority_snapshot(None)
            return current is not None and current[0] == session and current[2] <= generation <= current[1]
        finally:
            lock.release()

    def prepare(self, model, builder, stopped_id, peers):
        self._witness = None
        accepted = self._accepted
        self._accepted = None
        authority = self._authority
        current_scan = self._active_scan_current()
        replaced = self._contradicted(model, builder) if current_scan else set(self._replaced)
        # A disjoint path cannot override contradictory staging evidence.
        peers = peers - replaced
        if current_scan:
            peers = {key for key in peers if key not in self._scan[4] or self._custody_matches(builder, (key,))}
        if stopped_id is None:
            # Queue shares the custody veto but cannot create a Stop witness.
            self.invalidate()
            return peers
        if (get_ident() != self._owner_thread or accepted is None or not current_scan or len(self._scan[4]) > 2
                or accepted.rows is not authority.status.rows
                or accepted.publication_epoch != authority.publication_epoch()
                or not 0 <= monotonic_ns() - accepted.accepted_ns < 1_000_000_000):
            return peers
        jobs = {row.file_id: (row.id, row.type.value) for row in accepted.rows}
        if (stopped_id in jobs and replaced.isdisjoint(jobs)
                and all(model.published_file_job_identity(key) == job for key, job in jobs.items())
                and self._custody_matches(builder, jobs)):
            self._witness = _prepare_stop_peer(
                authority, model, builder, stopped_id, accepted, jobs, allow_counterless_base=True,
            )
        if self._witness is not None:
            peers.add(self._witness.file_id)
        return peers

    def overlays(self, model, builder):
        witness = self._witness
        authority = self._authority
        result = {}
        if (get_ident() == self._owner_thread and witness is not None
                and authority.publication_epoch() == witness.accepted.publication_epoch + 1
                and self._active_scan_current() and self._custody_matches(builder, (witness.file_id,))):
            result = _current_stop_peer(authority, model, builder, witness, allow_counterless_base=True)
        if not result:
            self._witness = None
        return result

    def _custody_matches(self, builder, file_ids):
        latest = self._scan[4]
        # The builder must have adopted the same membership as the latest scan.
        return all(file_id in latest and latest[file_id] == builder.active_staging_custody(file_id)
                   for file_id in file_ids)

    def invalidate(self):
        self._accepted = self._witness = None
        self._positive = None


class StopDisplayProgress:
    """Fail closed if a pending status or scan observation loses its authority."""

    def __init__(
            self, fences: StopPeerFences, *, native: Callable[[], bool],
            model: Callable[[], Model], builder: Callable[[], ModelBuilder],
    ) -> None:
        self.fences, self._native, self._model, self._builder = fences, native, model, builder
        self.witness: OrdinaryStopPeerProgress | None = None

    def accept_status(self, statuses: list[TransferStatus] | None) -> None:
        if not self._native():
            return
        evidence = self.fences.status.positive
        if self.witness is None:
            if evidence is None:
                return
            self.witness = OrdinaryStopPeerProgress(self.fences)
        try:
            self.witness.accept_status(statuses, evidence)
        except Exception:
            self.witness.invalidate()

    def accept_scan(self, result: object) -> None:
        if self.witness is not None:
            try:
                self.witness.accept_active_scan(self.fences.scanner("active"), result)
            except Exception:
                self.witness.invalidate()

    def overlays(self) -> dict:
        if self.witness is not None:
            try:
                return self.witness.overlays(self._model(), self._builder())
            except Exception:
                self.witness.invalidate()
        return {}

    def prepare(self, file_id: str, *, explicit_stop: bool, peers: set[str]) -> set[str]:
        if self.witness is not None:
            try:
                return self.witness.prepare(self._model(), self._builder(), file_id if explicit_stop else None, peers)
            except Exception:
                self.witness.invalidate()
                return set()
        return peers


def queue_transfer_paths(root: ModelFile, roots: PlacementPaths) -> tuple[str, str, str] | None:
    """Resolve the configured transfer namespaces without touching storage."""
    pair_id = root.path_pair_id
    pair = roots.pairs.get(pair_id) if pair_id else None
    if (pair is None and (pair_id is not None or roots.pairs)
            or pair is not None and not getattr(pair, "enabled", False)):
        return None
    try:
        relative = transfer_relative_path(root)
    except LftpError:
        return None
    return configured_transfer_paths(
        relative, roots.legacy_remote if pair is None else pair.remote_path, roots.stage(pair_id),
        roots.legacy_final if pair is None else pair.local_path,
    )


def queue_progress_peers(
        file: ModelFile, model: Model, roots: PlacementPaths, ready: Callable[[ModelFile], bool],
        epoch: Callable[[str], int],
        witnessed: Callable[[str, tuple[int, str], ActiveProgressOverlay], bool] | None = None,
        denial: Callable[[ModelFile], str | None] | None = None, trace=None,
) -> set[str]:
    overlays = model.active_progress_overlays_snapshot()
    if not isinstance(overlays, dict) or not overlays:
        return set()

    target = queue_transfer_paths(file, roots)
    if target is None:
        if trace is not None:
            trace.skip("target_path")
        return set()
    jobs = model.active_progress_overlay_job_identities_snapshot()
    snapshots: dict[str, tuple[ActiveProgressOverlay, tuple[int, str]]] = {}
    for file_id, overlay in overlays.items():
        peer = model.published_file(file_id)
        if peer is None or file_id not in jobs:
            if trace is not None:
                trace.skip("missing_owner")
            continue
        if not ready(peer) and (reason := denial(peer) if denial is not None else "not_ready") is not None:
            if trace is not None:
                trace.skip(reason)
            continue
        source = queue_transfer_paths(peer, roots)
        if source is not None and not configured_transfers_overlap(target, source):
            snapshots[file_id] = (overlay, jobs[file_id])
        elif trace is not None:
            trace.skip("peer_path" if source is None else "overlap")
    continuing = {key for key, (overlay, job) in snapshots.items()
                  if witnessed is not None and witnessed(key, job, overlay) is True}
    retained = model.matching_active_progress_overlays(
        snapshots, epoch, counterless_base_file_ids=snapshots.keys(), continuing_mirror_file_ids=continuing,
    )
    if trace is not None:
        for key in snapshots.keys() - retained:
            trace.skip("model_binding")
    return retained
