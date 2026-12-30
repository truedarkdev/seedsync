"""Presentation evidence while a finished mirror waits for its local scan."""

from __future__ import annotations

import os
import stat
from enum import Enum, auto
from itertools import islice
from time import monotonic
from typing import Callable, NamedTuple, Protocol

from model import ModelError, ModelFile
from model.transfer import FOLDER_KINDS, TransferCounters, TransferKind
from system import SystemFile

from .final_leaf_inventory import children_by_identity, exact_scan_name, matches_portable_final_identity
from .pending_completion_floor import completion_job_identity
from .placement_completion import MoveBinding
from .scan.authority import ScanToken, read_scan_token
from .split_root_progress import percent_of_root
from .staging_leaf_proof import matches_staging_leaf_metadata, verified_complete_transfer_tree


class FolderScans(Protocol):
    def current_root_scan_source_with_proof(
            self, path_pair_id: str | None, root_name: str,
    ) -> tuple[SystemFile, str, int] | None: ...

    def completed_pair_token(self, pair_id: str | None) -> ScanToken | None: ...


class MirrorRetirement(NamedTuple):
    identity: tuple[int, str]
    baseline: ScanToken
    binding: MoveBinding
    source: tuple[str, str] | None
    custody: tuple | None
    deadline: float
    stage_adopted: bool = False

    def matches_source(self, remote: SystemFile | None, scans, scanner) -> bool:
        """A routine refresh can retain a known source for display only."""
        if (remote is None or self.source is None or monotonic() >= self.deadline
                or scans is None or scanner is None or self.source[0] != scanner.session_token
                or self.source[0] != scans.session_token or remote.scan_incomplete):
            return False
        pair, name = remote.path_pair_id, remote.name
        if scans.failure_pending(pair, name) or scans.has_root_move_invalidation(pair, name):
            return False
        accepted = scans.accepted_root_source(pair, name)
        if accepted is None or accepted[0] is not remote or accepted[1] != self.source[1]:
            return False
        key = pair, name
        visible, observed = scans.select_roots({key})
        return visible.get(key) is remote and observed.get(key, remote) is remote


class UnscannedChildren(NamedTuple):
    row: ModelFile
    directory: tuple[int, int, int]
    measured: dict[str, TransferCounters]


class FolderHandoffs:
    """Bridge the last running poll to Local verification, never to placement."""

    def __init__(self) -> None:
        self._waiting: dict[str, tuple[str, str | None, ScanToken, float]] = {}
        self._mirrors: dict[str, MirrorRetirement] = {}
        self._unscanned: dict[str, UnscannedChildren] = {}

    def unscanned(self, row: ModelFile) -> UnscannedChildren | None:
        entry = self._unscanned.get(row.file_id)
        return entry if entry is not None and entry.row is row else None

    def remember_unscanned(self, row: ModelFile, directory: tuple[int, int, int],
                           measurements: dict[str, TransferCounters]) -> None:
        # A stale candidate cannot renew the wait. Only a published object
        # can become the exact input of the next replacement.
        self._unscanned[row.file_id] = UnscannedChildren(row, directory, measurements)

    def mirror(self, file_id: str) -> MirrorRetirement | None:
        return self._mirrors.get(file_id)

    def awaiting_preview(self, evictions, progress) -> bool:
        """Only the retiring turn can offer the last measured mirror and its children."""
        if evictions is None or not self._mirrors:
            return False
        for key in evictions.file_ids:
            retired = self._mirrors.get(key)
            if (retired is None or key not in self._waiting or not retired.custody
                    or evictions.retired_identities.get(key) != retired.identity):
                continue
            owner = progress.record(key).provenance()
            if owner.committed and owner.identity == retired.identity:
                return True
        return False

    def __contains__(self, file_id: str) -> bool:
        return file_id in self._waiting

    def discard(self, file_id: str) -> None:
        self._unscanned.pop(file_id, None)
        self._waiting.pop(file_id, None)
        self._mirrors.pop(file_id, None)

    def awaits_scan(
            self, file_id: str, origin: str, *, prior_final: Callable[[str, int], bool] | None = None,
    ) -> bool:
        waiting = self._waiting.get(file_id)
        if waiting is None:
            return False
        # A mirror may create Stage after Final was scanned. The caller has
        # already found Stage on disk. Bridge only the exact old directory
        # until Local adopts the next visit, never an unrelated Final row.
        return origin == "staging" or (
            origin == "final" and prior_final is not None and prior_final(*waiting[2]) is True
        )

    def retains_move(self, previous: ModelFile, current: ModelFile, *, anchored: bool = False) -> bool:
        """A child can still own the next rename when the scan wait ends."""
        return ((anchored or current.file_id in self._waiting) and previous.final_move_active
                and previous.state == current.state == ModelFile.State.DOWNLOADING
                and not (current.current_child_active or current.is_stoppable or previous.is_stoppable)
                and current.downloading_speed is None and current.eta is None
                and type(previous.local_size) is int and type(current.local_size) is int
                and 0 < previous.local_size <= current.local_size)

    def retire(self, file_id: str, name: str, pair: str | None, job: object, scanner: object,
               binding: MoveBinding | None = None, *, remote_scans=None, builder=None) -> None:
        self._unscanned.pop(file_id, None)
        self._mirrors.pop(file_id, None)
        identity = completion_job_identity(job)
        if identity is None or identity[1] not in {kind.value for kind in FOLDER_KINDS}:
            return
        token = read_scan_token((getattr(scanner, "session_token", None), getattr(scanner, "generation", None)),
                                bounded=True)
        if token is not None:
            deadline = monotonic() + 60
            self._waiting[file_id] = (name, pair, token, deadline)
            if identity[1] == TransferKind.FOLDER_WORK.value and binding is not None:
                source = None
                if isinstance(getattr(remote_scans, "session_token", None), str):
                    accepted = remote_scans.accepted_root_source(pair, name)
                    if accepted is not None:
                        source = remote_scans.session_token, accepted[1]
                capture = getattr(builder, "active_staging_custody", None)
                custody = capture(file_id) if callable(capture) else None
                self._mirrors[file_id] = MirrorRetirement(identity, token, binding, source, custody, deadline)

    def reconcile(
            self, session: object, generation: object, scans: FolderScans | None,
            adopted: Callable[[str], SystemFile | None],
    ) -> bool:
        """Wake a rebuild even if the new scan confirms identical partial bytes."""
        if not self._waiting:
            return False
        now = monotonic()
        changed = False
        for key, (name, pair, (run, baseline), deadline) in tuple(self._waiting.items()):
            if session == run and type(generation) is int and generation >= baseline and now < deadline:
                if generation == baseline or scans is None:
                    continue
                root = scans.current_root_scan_source_with_proof(pair, name)
                token = root[1:] if root is not None else scans.completed_pair_token(pair)
                if token is None or token[0] != run or not baseline < token[1] <= generation:
                    continue
                # A progressive scan can report the new tree one turn before
                # settle_sources adopts it. The intervening row is still old.
                if adopted(key) is not (root[0] if root is not None else None):
                    continue
                retired = self._mirrors.get(key)
                if retired is not None and root is not None and (root[0].is_staging or root[0].has_staging_origin):
                    # A later missing or empty scan does not settle the move.
                    self._mirrors[key] = retired._replace(stage_adopted=True)
            # The wake is consumed once. Keep the original scanner floor
            # until retirement is revoked, replaced or settled.
            self._waiting.pop(key)
            self._unscanned.pop(key, None)
            changed = True
        return changed


class FolderEvidence(Enum):
    UNKNOWN = auto()
    ABSENT = auto()
    STAGED = auto()

    @classmethod
    def read(cls, file, resolve):
        return cls.inspect(file, resolve)[0]

    @classmethod
    def inspect(cls, file, resolve) -> tuple[FolderEvidence, tuple[int, int, int] | None]:
        """Only positive absence of both paths permits forgetting a missing folder."""
        if not callable(resolve):
            return cls.UNKNOWN, None
        paths = resolve(file.full_path, file.path_pair_id)
        if not isinstance(paths, tuple) or len(paths) != 4:
            return cls.UNKNOWN, None
        try:
            staged = os.lstat(paths[2])
        except FileNotFoundError:
            pass
        except OSError:
            return cls.UNKNOWN, None
        else:
            if stat.S_ISDIR(staged.st_mode):
                return cls.STAGED, (staged.st_dev, staged.st_ino, staged.st_ctime_ns)
            return cls.UNKNOWN, None
        try:
            os.lstat(paths[3])
        except FileNotFoundError:
            return cls.ABSENT, None
        except OSError:
            pass
        return cls.UNKNOWN, None


def waiting_folder(file: ModelFile) -> bool:
    return (
        file.parent is None and file.is_dir and file.state == ModelFile.State.DEFAULT
        and not file.explicitly_stopped and not file.complete_local_coverage
        and file.local_size is not None and file.remote_size is not None
        and 0 < file.local_size < file.remote_size
    )


def _moving_bytes(row: ModelFile, remote: SystemFile, local: SystemFile) -> int:
    """Count each unambiguous scanned leaf once, independently of job counters."""
    total = 0
    pending = [(row, remote, local)]
    while pending:
        row, remote, local = pending.pop()
        if (row.explicitly_stopped or row.name != remote.name or row.name != local.name
                or row.is_dir != remote.is_dir or row.is_dir != local.is_dir
                or not exact_scan_name(remote) or not exact_scan_name(local)
                or local.has_staging_collision or local.scan_incomplete or remote.scan_incomplete
                or row.remote_size != remote.size or row.local_size != local.size):
            continue
        if row.is_dir:
            sources, observed = children_by_identity(remote), children_by_identity(local)
            for child in row.iter_children():
                source, match = sources.get(child.name), observed.get(child.name)
                if source is not None and match is not None:
                    pending.append((child, source, match))
        elif local.status_sidecar_ready:
            # A sparse file length or a map for another total is not progress.
            if (local.is_staging and row.resume_checkpoint_present and 0 < local.size < remote.size
                    and local.status_sidecar_coverage == (local.size, remote.size)):
                total += local.size
        else:
            matches = matches_staging_leaf_metadata if local.is_staging else matches_portable_final_identity
            if matches(remote, local):
                total += remote.size
    return total


def credit_moving_checkpoint(row: ModelFile, remote: SystemFile | None, local: SystemFile | None) -> None:
    """A released mirror floor does not erase independently observed sibling bytes."""
    if (not row.final_move_active or not waiting_folder(row) or row.current_child_active or row.is_stoppable
            or remote is None or local is None or remote.path_pair_id != row.path_pair_id
            or local.path_pair_id != row.path_pair_id):
        return
    amount = _moving_bytes(row, remote, local)
    if (row.transferred_size or 0) < amount < remote.size:
        row.transferred_size = amount
        if row.display_size_total is not None:
            row.display_transferred_size = amount + max(0, row.display_size_total - remote.size)


def staged_partial_folders(candidate, pending_ids, allowed, resolve) -> set[str]:
    """Collect only positive presentation evidence before locking the live model."""
    staged = set()
    for file_id in pending_ids:
        if not allowed(file_id):
            continue
        try:
            file = candidate.get_file(file_id)
        except ModelError:
            continue
        if waiting_folder(file) and FolderEvidence.read(file, resolve) is FolderEvidence.STAGED:
            staged.add(file_id)
    return staged


def _matches_child_reading(previous: ModelFile, raw: TransferCounters) -> bool:
    size, total = previous.transferred_size, previous.remote_size
    if type(size) is not int or type(total) is not int or not 0 < size < total:
        return False
    if raw.size_local is not None:
        return type(raw.size_local) is int and raw.size_local == size and raw.size_remote == total
    # A speed-only line can follow the last measured count before the
    # first scan. Keep only the same job's published byte projection.
    return (raw.size_remote is None and raw.percent_local is None and type(raw.speed) is int and raw.speed > 0
            and previous.download_progress == percent_of_root(size, total))


def unscanned_mirror_children(old: ModelFile, new: ModelFile, measured: dict[str, TransferCounters]) -> ModelFile | None:
    """Keep matching partial readings from the last running mirror."""
    if (not 0 < old.child_count < 64 or old.child_count != new.child_count
            or any(c.is_dir for c in old.iter_children()) or any(c.is_dir for c in new.iter_children())):
        return None
    before = {child.file_id: child for child in old.iter_children()}
    row = new.detached_snapshot()
    retained = False
    for child in row.iter_children():
        previous = before.get(child.file_id)
        raw = measured.get(child.name)
        if (previous is None or raw is None or previous.state != ModelFile.State.DOWNLOADING
                or child.state != ModelFile.State.DEFAULT or child.transferred_size is not None
                or child.download_progress is not None or not child.remote_present or not previous.remote_present
                or previous.local_present or child.local_present or child.explicitly_stopped or previous.explicitly_stopped
                or child.current_child_active or child.complete_local_coverage or child.final_move_succeeded
                or child.remote_modified_timestamp != previous.remote_modified_timestamp
                or child.remote_modified_timestamp is None or child.remote_size != previous.remote_size
                or not _matches_child_reading(previous, raw)
                or type(previous.download_progress) is not int or not 0 < previous.download_progress < 100):
            continue
        child.state = previous.state
        child.transferred_size = previous.transferred_size
        child.download_progress = previous.download_progress
        retained = True
    return row if retained else None


def retain_queued_measurement(old: ModelFile, row: ModelFile, custody: tuple) -> None:
    """Keep the same byte-based projection when a retired zero scan replays a rounded-down percent."""
    if old.child_count >= 64 or row.child_count >= 64:
        return
    before = {child.name: child for child in old.iter_children()}
    measured = {path for path, _ in custody}
    if len(before) != old.child_count:
        return
    for child in row.iter_children():
        prior = before.get(child.name)
        if (prior is not None and (child.name,) in measured
                and prior.state == ModelFile.State.QUEUED and prior.download_progress is None
                and child.state == ModelFile.State.DOWNLOADING and child.download_progress is not None
                and not (prior.is_dir or child.is_dir or prior.explicitly_stopped or child.explicitly_stopped)
                and child.file_id == prior.file_id and child.remote_size == prior.remote_size
                and child.remote_modified_timestamp == prior.remote_modified_timestamp
                and child.local_size == prior.local_size == 0
                and child.local_created_timestamp == prior.local_created_timestamp
                and child.local_modified_timestamp == prior.local_modified_timestamp
                and child.transferred_size == prior.transferred_size and child.transferred_size
                and child.remote_size and child.transferred_size < child.remote_size
                and (200 * child.transferred_size + child.remote_size) // (2 * child.remote_size)
                > child.download_progress):
            child.download_progress = None


def credit_retired_children(row: ModelFile, remote: SystemFile | None, local: SystemFile) -> str:
    """Return matching Stage leaves to the ordinary scan-only projection."""
    if (remote is None or row.child_count >= 64 or local.size != row.local_size or remote.size != row.remote_size
            or remote.path_pair_id != row.path_pair_id or local.path_pair_id != row.path_pair_id
            or len(tuple(islice(local.iter_children(), 64))) >= 64
            or verified_complete_transfer_tree(remote, local) is None):
        return "local_mismatch"
    changed = unmatched = False
    sources, observed = children_by_identity(remote), children_by_identity(local)
    for child in row.iter_children():
        if (child.is_dir or child.state != ModelFile.State.DOWNLOADING or child.is_stoppable
                or child.explicitly_stopped or not child.complete_local_coverage or child.final_move_succeeded
                or child.downloading_speed is not None or child.eta is not None):
            continue
        source, staged = sources.get(child.name), observed.get(child.name)
        if (source is None or staged is None or not staged.is_staging or staged.is_dir
                or child.remote_size != source.size or child.local_size != staged.size
                or child.remote_modified_timestamp != source.timestamp_modified
                or child.local_modified_timestamp != staged.timestamp_modified
                or child.local_created_timestamp != staged.timestamp_created):
            unmatched = True
            continue
        child.state = ModelFile.State.DEFAULT
        child.transferred_size = child.download_progress = None
        changed = True
    if unmatched:
        return "partial_credit" if changed else "child_row_mismatch"
    return "credited" if changed else "no_matching_measurement"


def verified_active_mirror(
        custody: tuple | None, file: ModelFile, remote: SystemFile | None, active: SystemFile | None,
) -> bool:
    return active_mirror_decision(custody, file, remote, active) == "verified"


def active_mirror_decision(
        custody: tuple | None, file: ModelFile, remote: SystemFile | None, active: SystemFile | None,
) -> str:
    """Compare a bounded flat mirror against the writer's original Stage membership."""
    if (active is None or remote is None or remote.path_pair_id != file.path_pair_id
            or active.size != remote.size or remote.size != file.remote_size or not remote.is_dir
            or active.name != file.name or active.path_pair_id != file.path_pair_id):
        return "active_root_mismatch"
    if not custody or custody[0][0] != () or custody[0][1][-1] != "named_ctime":
        return "missing_custody"
    if active.active_stat_witness != custody[0][1]:
        current = active.active_stat_witness
        return "directory_attributes" if current and current[:2] == custody[0][1][:2] else "directory_identity"
    children = tuple(islice(active.iter_children(), 64))
    if (not children or len(children) == 64 or len(tuple(islice(remote.iter_children(), 64))) != len(children)):
        return "child_inventory"
    observed = {}
    for child in children:
        witness = child.active_stat_witness
        if (not child.active_named_payload or child.is_dir or witness is None
                or witness[3:] != (1, "named_ctime") or child.status_sidecar_ready):
            return "unverified_payload"
        observed[(child.name,)] = witness[:3]
    for path, witness in custody[1:]:
        current = observed.get(path)
        if current != witness[:3]:
            return "child_attributes" if current and current[:2] == witness[:2] else "child_identity"
    if active.is_staging:
        return "verified" if verified_complete_transfer_tree(remote, active) is not None else "active_metadata"
    # Staging flags are set at adoption. Never mutate the queued input.
    staged = active.copy(children=[child.copy(is_staging=True) for child in children], is_staging=True)
    return "verified" if verified_complete_transfer_tree(remote, staged) is not None else "active_metadata"


def retains_activity(
        previous: ModelFile | None, current: ModelFile | None, evidence: FolderEvidence,
        staged_partial: bool, stopped: Callable[[str, str | None], bool], *, awaiting_scan: bool = False,
) -> bool:
    """Never infer success, speed, or move authority from a terminal counter."""
    if (previous is None or current is None or previous.state != ModelFile.State.DOWNLOADING
            or current.explicitly_stopped or current.remote_size is None or current.remote_size != previous.remote_size):
        return False
    if evidence is not FolderEvidence.STAGED and not (
        staged_partial and waiting_folder(current)
        and (previous.transferred_size == previous.remote_size or (
            awaiting_scan and type(previous.transferred_size) is int
            and 0 < previous.transferred_size < current.remote_size
        ))
        and current.remote_modified_timestamp == previous.remote_modified_timestamp
    ):
        return False
    return not stopped(current.full_path, current.path_pair_id)
