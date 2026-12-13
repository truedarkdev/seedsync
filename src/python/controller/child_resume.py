"""Own explicit child Queue authority beneath a stopped parent."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime
from time import monotonic
import posixpath

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from lftp import LftpJobStatus
from model import ModelFile

from .placement_commands import PlacementCommand, PlacementCommandScope
from .queue_dispatch_registry import PendingQueueDispatch, QueueDispatchRegistry


CensusRoots = dict[str | None, tuple[str, str]]
CensusInventory = dict[tuple[str | None, str], list[LftpJobStatus]]
ScanToken = tuple[str, int]
_MAX_RESUMES = 1024
_RESUME_MAX_AGE = 3600


def child_census_inventory(statuses: object, roots: CensusRoots) -> CensusInventory | None:
    """Index a complete raw census; unknown path ownership is not absence."""
    if not isinstance(statuses, list) or not isinstance(roots, dict):
        return None
    inventory: CensusInventory = {}
    for status in statuses:
        if not isinstance(status, LftpJobStatus) or type(status.id) is not int or status.id < 0 or \
                status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR) or \
                status.state not in (LftpJobStatus.State.RUNNING, LftpJobStatus.State.QUEUED):
            return None
        remote, local = status.remote_path, status.local_path
        if not isinstance(remote, str) or not posixpath.isabs(remote) or \
                not isinstance(local, str) or not posixpath.isabs(local):
            return None
        remote, local = posixpath.normpath(remote), posixpath.normpath(local)
        try:
            owners = [key for key, (rr, _) in roots.items()
                      if posixpath.commonpath((remote, rr)) == rr]
            if len(owners) != 1 or owners[0] != status.path_pair_id:
                return None
            rr, sr = roots[owners[0]]
            local_owners = [key for key, (_, staging) in roots.items()
                            if posixpath.commonpath((local, staging)) == staging]
            if local_owners != owners or posixpath.commonpath((local, sr)) != sr:
                return None
            relative = posixpath.relpath(remote, rr)
        except (TypeError, ValueError):
            return None
        if status.file_id != ModelFile.build_file_id(relative, owners[0]):
            return None
        inventory.setdefault((owners[0], relative), []).append(status)
    return inventory


def _child_census_matches_from_inventory(inventory: CensusInventory, child: str, pair_id: str | None) -> list[LftpJobStatus]:
    matches = list(inventory.get((pair_id, child), ()))
    parts = child.split("/")
    for index in range(1, len(parts)):
        matches.extend(status for status in inventory.get((pair_id, "/".join(parts[:index])), ())
                       if status.type == LftpJobStatus.Type.MIRROR)
    return matches


def child_census_matches(statuses: object, roots: CensusRoots, child: str, pair_id: str | None) -> list[LftpJobStatus] | None:
    if pair_id not in roots:
        return None
    inventory = child_census_inventory(statuses, roots)
    return None if inventory is None else _child_census_matches_from_inventory(inventory, child, pair_id)


def _scan_token(token: object) -> bool:
    return (isinstance(token, tuple) and len(token) == 2 and type(token[0]) is str and bool(token[0])
            and type(token[1]) is int)


@dataclass(frozen=True, slots=True)
class ChildQueueSource:
    scope: PlacementCommandScope
    identity: tuple[int, int]
    parent_epoch: int
    refresh_generation: int

    @classmethod
    def capture(cls, file: ModelFile, origin: str, identity: tuple[int, int] | None,
                stopped: Callable[[str, str | None], bool], epochs: dict[str, int],
                generation: int) -> "ChildQueueSource | None":
        if file.is_dir or origin != "manual" or identity is None or "/" not in file.full_path:
            return None
        root, pair = file.full_path.split("/", 1)[0], file.path_pair_id
        if not stopped(root, pair):
            return None
        scope = PlacementCommandScope(root, file.full_path, pair)
        return cls(scope, identity, epochs.get(ModelFile.build_file_id(root, pair), 0), generation)


@dataclass(frozen=True)
class ChildResumeControls:
    sequence: int
    parent_epoch: int
    refresh_generation: int
    parent_stopped: bool
    child_stopped: bool
    queue_pending: bool

    def admits(self, dispatch: PendingQueueDispatch) -> bool:
        source = dispatch.child_source
        return (source is not None and self.sequence == dispatch.operation_sequence and self.parent_stopped
                and self.parent_epoch == source.parent_epoch and self.refresh_generation == source.refresh_generation)


@dataclass(frozen=True)
class ChildResumeEvidence:
    controls: ChildResumeControls
    statuses: object
    census: object
    status_expiry: datetime | None
    publication_epoch: int
    status_healthy: bool
    pair_local: bool
    pair_remote: bool
    local_token: ScanToken | None
    remote_token: ScanToken | None
    scanner: ScanToken


@dataclass(eq=False)
class ChildResume:
    scope: PlacementCommandScope
    dispatch: PendingQueueDispatch
    source_identity: tuple[int, int]
    scan_floor: ScanToken
    job: tuple[int, str] | None = None
    phase: str = "admitted"
    retired_at: datetime | None = None

    def expired(self, now: float) -> bool:
        return now - self.dispatch.accepted_at_monotonic > _RESUME_MAX_AGE

@dataclass(frozen=True)
class ChildResumeReceipt:
    resume: ChildResume
    evidence: ChildResumeEvidence
    retired_at: datetime
    scan_source: tuple[object, datetime]


@dataclass(frozen=True)
class ChildResumeGrant:
    receipt: ChildResumeReceipt
    is_current: Callable[[], bool]

    def allows(self, source_matches: Callable[[tuple[int, int]], bool]) -> bool:
        try:
            return source_matches(self.receipt.resume.source_identity) and self.is_current()
        except Exception:
            return False


class ChildResumeOwner:
    """The Controller serializes use with its existing transfer authority locks."""

    def __init__(self) -> None:
        self._accepted: dict[str, ChildResume] = {}
        self._statuses: object = None
        self._census: object = None

    def __iter__(self) -> Iterator[str]:
        return iter(self._accepted)

    def get(self, file_id: str) -> ChildResume | None:
        return self._accepted.get(file_id)

    def clear(self) -> None:
        self._accepted.clear()
        self._statuses = None
        self._census = None

    def accept(
        self, file_id: str, scope: PlacementCommandScope, dispatch: PendingQueueDispatch,
        pending: QueueDispatchRegistry, controls: ChildResumeControls,
        local: ScanToken | None, remote: ScanToken | None, read_root_floor: Callable[[], ScanToken | None],
    ) -> None:
        source = dispatch.child_source
        if (source is None or type(source.parent_epoch) is not int or source.scope != scope or
                not controls.admits(dispatch) or
                scope.child != dispatch.name or scope.pair_id != dispatch.path_pair_id or
                file_id != ModelFile.build_file_id(scope.child, scope.pair_id) or not pending.owns(file_id, dispatch) or
                not _scan_token(remote)):
            return
        # A local pair acknowledgement may be missing while its exact parent scan is usable.
        floor = local if local is not None else read_root_floor()
        if floor is None or not _scan_token(floor):
            return
        resume = ChildResume(scope, dispatch, source.identity, floor)
        now = monotonic()
        if resume.expired(now):
            return
        oldest = None
        for key, candidate in tuple(self._accepted.items()):
            if candidate.expired(now):
                del self._accepted[key]
            elif oldest is None or candidate.dispatch.accepted_at_monotonic < oldest[1]:
                oldest = key, candidate.dispatch.accepted_at_monotonic
        if oldest is not None and len(self._accepted) >= _MAX_RESUMES and file_id not in self._accepted:
            del self._accepted[oldest[0]]
        self._accepted[file_id] = resume

    def observe_census(
        self, statuses: object, census: tuple,
        read_roots: Callable[[], CensusRoots], sequence: Callable[[str], int],
    ) -> None:
        if not self._accepted:
            self._statuses = self._census = None
            return
        roots = read_roots() if census[1] is True and census[2] is True else {}
        inventory = child_census_inventory(statuses, roots) if roots else None
        if inventory is None:
            self.clear()
            return
        self._statuses = statuses
        self._census = census
        now = monotonic()
        for file_id, resume in tuple(self._accepted.items()):
            scope = resume.scope
            if (scope.pair_id not in roots or sequence(file_id) != resume.dispatch.operation_sequence or
                    resume.expired(now) or not self._observe_job(
                        resume, _child_census_matches_from_inventory(inventory, scope.child, scope.pair_id),
                    )):
                self.consume(file_id, resume)

    @staticmethod
    def _observe_job(resume: ChildResume, matches: list[LftpJobStatus]) -> bool:
        if not matches:
            if resume.phase == "running":
                resume.phase, resume.retired_at = "retired", datetime.now()
            return True
        if resume.phase == "retired" or len(matches) != 1:
            return False
        status = matches[0]
        if status.type not in (LftpJobStatus.Type.GET, LftpJobStatus.Type.PGET):
            return False
        job = status.id, status.type.value
        if resume.job is not None and resume.job != job:
            return False
        if status.state == LftpJobStatus.State.RUNNING:
            resume.phase = "running"
        elif resume.phase == "running":
            return False
        resume.job = job
        return True

    def retired(self, file_id: str, scope: PlacementCommandScope) -> bool:
        resume = self.get(file_id)
        return resume is not None and resume.scope == scope and resume.phase == "retired" and not resume.expired(monotonic())

    def _current(self, file_id: str, resume: ChildResume, evidence: ChildResumeEvidence, now: datetime) -> bool:
        census = evidence.census
        return (self.get(file_id) is resume and resume.phase == "retired" and resume.retired_at is not None and
                not resume.expired(monotonic()) and evidence.controls.admits(resume.dispatch) and
                not evidence.controls.child_stopped and not evidence.controls.queue_pending and
                evidence.statuses is not None and self._statuses is evidence.statuses and
                evidence.status_healthy and self._census is census and isinstance(census, tuple) and len(census) == 5 and
                isinstance(census[0], tuple) and census[1] is True and census[2] is True and
                census[3] == evidence.publication_epoch and isinstance(evidence.status_expiry, datetime) and
                now <= evidence.status_expiry and evidence.pair_remote and _scan_token(evidence.remote_token))

    @staticmethod
    def _scan(
        resume: ChildResume, evidence: ChildResumeEvidence, now: datetime,
        read_scan: Callable[[ScanToken, bool], tuple[object, datetime] | None],
    ) -> tuple[object, datetime] | None:
        token = evidence.scanner
        if (not _scan_token(token) or token[0] != resume.scan_floor[0] or token[1] <= resume.scan_floor[1] or
                (evidence.pair_local and evidence.local_token != token)):
            return None
        source = read_scan(token, not evidence.pair_local)
        if (isinstance(source, tuple) and len(source) == 2 and isinstance(source[1], datetime) and
                source[1].tzinfo is None and resume.retired_at < source[1] <= now):
            return source
        return None

    def authorize(
        self, file_id: str, scope: PlacementCommandScope, observe: Callable[[], ChildResumeEvidence],
        read_scan: Callable[[ScanToken, bool], tuple[object, datetime] | None],
        read_remote: Callable[[], tuple[int, int] | None], candidate_matches: Callable[[], bool],
        read_trace: Callable[[], object] | None = None,
    ) -> ChildResumeGrant | None:
        resume = self.get(file_id)
        grant, decision = None, "rejected"
        try:
            if resume is not None and resume.scope == scope:
                evidence, now = observe(), datetime.now()
                if self._current(file_id, resume, evidence, now) and read_remote() == resume.source_identity:
                    source = self._scan(resume, evidence, now, read_scan)
                    if source is not None and candidate_matches():
                        receipt = ChildResumeReceipt(resume, evidence, resume.retired_at, source)
                        grant = ChildResumeGrant(receipt, lambda: self.current(file_id, receipt, observe(), read_scan))
                        decision = "accepted"
        except Exception:
            decision = "unknown"
        try:
            trace = read_trace() if read_trace is not None else None
            if breadcrumb_effectively_enabled(trace, "finalization.child", "info"):
                record = getattr(trace, "record", None)
                if callable(record):
                    correlation = "child:" + opaque_trace_correlation(file_id)
                    record("controller", "child_resume_authority", {
                        "schema": "child_resume_authority.v1", "receipt_phase": resume.phase if resume else "missing",
                        "decision": decision,
                    }, stage="finalization_child", event_type="state_transition", category="finalization.child",
                       level="info", corr_id=correlation, flow_id=correlation, trace_scope="flow",
                       file_id=None, path_pair_id=None, path_pair_name=None)
        except Exception:
            pass
        return grant

    def current(
        self, file_id: str, receipt: ChildResumeReceipt, evidence: ChildResumeEvidence,
        read_scan: Callable[[ScanToken, bool], tuple[object, datetime] | None],
    ) -> bool:
        resume, saved = receipt.resume, receipt.evidence
        now = datetime.now()
        if (not self._current(file_id, resume, evidence, now) or resume.retired_at != receipt.retired_at or
                evidence.statuses is not saved.statuses or evidence.census is not saved.census or
                evidence.status_expiry != saved.status_expiry or evidence.publication_epoch != saved.publication_epoch or
                evidence.local_token != saved.local_token or evidence.remote_token != saved.remote_token or
                evidence.scanner != saved.scanner or evidence.pair_local != saved.pair_local):
            return False
        source = self._scan(resume, evidence, now, read_scan)
        return source is not None and source[0] is receipt.scan_source[0] and source[1] == receipt.scan_source[1]

    def consume(self, file_id: str, resume: ChildResume) -> None:
        if self.get(file_id) is resume:
            del self._accepted[file_id]

    def invalidate_lifecycle(self, belongs: Callable[[str], bool]) -> None:
        for file_id in tuple(self._accepted):
            if belongs(file_id):
                del self._accepted[file_id]

    def revoke(
        self, pending: QueueDispatchRegistry, ingress: tuple[str, object, object],
        resolved: tuple[str, str | None] | None,
    ) -> None:
        path, pair = resolved if resolved is not None else (None, None)
        prefix = path.rstrip("/") + "/" if path is not None else None
        command = None

        def matches(dispatch: PendingQueueDispatch) -> bool:
            nonlocal command
            child = dispatch.name
            if dispatch.child_source is not None:
                if command is None:
                    command = PlacementCommand.capture(*ingress)
                if dispatch.child_source.scope.overlaps(command):
                    return True
            return (prefix is not None and dispatch.path_pair_id == pair and isinstance(child, str) and
                    (child == path or child.startswith(prefix)))

        for file_id, resume in tuple(self._accepted.items()):
            if matches(resume.dispatch):
                self.consume(file_id, resume)
                resume.dispatch.child_source = None
        for dispatch in pending.values():
            if matches(dispatch):
                dispatch.child_source = None
