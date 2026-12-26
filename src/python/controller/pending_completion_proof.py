"""Read scoped scan evidence and decide whether pending completion may proceed."""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Callable, Mapping, NamedTuple, TYPE_CHECKING

from model import Model, ModelError, ModelFile
from system import SystemFile

from .pending_completion import PendingCompletions
from .pending_completion_floor import PendingCompletionPublication, PendingFloorProvenance, regular_job_identity
from .persist_keys import canonical_scoped_parts
from .scan.authority import datetime_strictly_after
from .scan.progressive import _ProgressiveScanAccumulator

if TYPE_CHECKING:
    from .model_builder import ModelBuilder, _AuthoritativePairBuild


class CompletionBlocker(Enum):
    LOCAL = ("local_scope_unreconciled", "local_scope_unreconciled", "local_scan_scope")
    REMOTE = ("remote_scope_unreconciled", "remote_scope_unreconciled", "remote_scan_scope")
    POLL = ("lftp_status_poll_unhealthy", "poll_unhealthy", "lftp_status")
    IDLE = ("lftp_idle_status_unauthoritative", "idle_unauthoritative", "lftp_status")
    EXACT_OWNER = ("exact_active_lftp_owner", "active_exact_owner", "lftp_status")
    UNSCOPED_OWNER = ("unscoped_active_lftp_owner", "active_unscoped_owner", "lftp_status")


class CompletionAuthority(NamedTuple):
    blocker: CompletionBlocker | None
    peer_proof: dict[str, object] | None = None
    folder_peer: bool = False


class RegularSourceProof(NamedTuple):
    receipt: dict[str, object] | None
    verified: bool


class CompletionRoute(Enum):
    ORDINARY = "ordinary"
    REGULAR = "independent"
    PEER = "peer"
    JOURNAL = "journal"
    FINAL_FOLDER = "final_folder"


class CompletionPlacement(NamedTuple):
    route: CompletionRoute | None
    reason: str
    proof: str
    regular_receipt: dict[str, object] | None = None


def pending_completion_subject(pending: PendingCompletions, model: Model, file_id: str) -> ModelFile | None:
    if file_id not in pending:
        return None
    try:
        file = model.get_file(file_id)
    except ModelError:
        return None
    # A bare Model lookup may resolve a same-name root from another pair.
    return file if isinstance(file, ModelFile) and file.file_id == file_id and pending.contains_scope(
        file.full_path, file.path_pair_id,
    ) else None


@dataclass(frozen=True, slots=True)
class CompletionCandidateSources:
    builder: "ModelBuilder"
    pair_build: "_AuthoritativePairBuild | None"
    local_scope: Mapping[str, object]

    def _selected_pair(self, file_id: str) -> "_AuthoritativePairBuild | None":
        if self.pair_build is None:
            return None
        parts = canonical_scoped_parts(file_id)
        return self.pair_build if parts is not None and parts[0] == self.pair_build.path_pair_id else None

    def complete_coverage(self, file_id: str) -> bool:
        pair = self._selected_pair(file_id)
        if pair is not None:
            return file_id in pair.complete_local_coverage_file_ids
        return self.builder.has_complete_local_coverage(file_id, **self.local_scope)

    def placement(
            self, pending: PendingCompletions, file_id: str, authority: CompletionAuthority,
            regular: RegularSourceProof | None, receipt: dict[str, object] | None, *, recovering: bool,
            final_folder: bool = False, unchanged_wait: bool = False,
    ) -> CompletionPlacement:
        if authority.blocker is not None:
            # A full render can revisit the negative check retained by the
            # scheduler. Losing it here would schedule another full render as
            # soon as the outstanding poll returns, without any new file proof.
            if not (unchanged_wait and authority.blocker is CompletionBlocker.POLL
                    and not recovering and pending.awaiting_source(file_id)):
                pending.invalidate_authority(file_id)
            _, reason, proof = authority.blocker.value
            return CompletionPlacement(None, reason, proof)
        # A candidate can acknowledge scope authority before its physical
        # source is complete. A later source change can wake it again.
        pending.acknowledge_authority(file_id)
        if recovering:
            return CompletionPlacement(CompletionRoute.JOURNAL, "retirement_journal", "retirement_recovery")
        if final_folder:
            return CompletionPlacement(CompletionRoute.FINAL_FOLDER, "final_verified", "final_folder")
        if authority.peer_proof is not None:
            route = CompletionRoute.PEER
        elif self.pair_build is None and (
                regular.verified if regular is not None else receipt is not None and
                self.builder.has_verified_pending_regular_source(file_id, receipt["root"]) is True):
            route = CompletionRoute.REGULAR
        else:
            if not self._verified_staging(file_id):
                pending.await_source(file_id)
                return CompletionPlacement(None, "staging_identity_unverified", "staging_remote_identity")
            if not self.complete_coverage(file_id):
                return CompletionPlacement(None, "local_coverage_incomplete", "complete_local_coverage")
            route = CompletionRoute.ORDINARY
        return CompletionPlacement(route, "staging_authorized", "staging_remote_identity", receipt)

    def _verified_staging(self, file_id: str) -> bool:
        pair = self._selected_pair(file_id)
        if pair is not None:
            check = getattr(self.builder, "has_verified_complete_staging_remote_identity_for_authoritative_pair", None)
            return callable(check) and check(file_id, pair) is True
        check = getattr(self.builder, "has_verified_complete_staging_remote_identity", None)
        return callable(check) and check(file_id, **self.local_scope) is True


TERMINAL_COMPLETION_STATES = (ModelFile.State.DOWNLOADED, ModelFile.State.EXTRACTED, ModelFile.State.DELETED)


class CompletionDiff(Enum):
    INACTIVE = "not_pending"
    STOPPED = "explicitly_stopped"
    FOLDER_WAITING = "folder_local_evidence_pending"
    LOCAL_MISSING = "discarded_missing_local"
    EVIDENCE_MISSING = "completion_evidence_missing"
    TERMINAL = "terminal_state"
    LOCAL_BYTES = "complete_local_coverage"

    @classmethod
    def classify(
            cls, file: ModelFile, prior: ModelFile | None, *, reserved: bool, stopped: bool,
            folder_waiting: bool, recovering: bool,
    ) -> "CompletionDiff":
        if stopped:
            return cls.STOPPED
        if file.state in TERMINAL_COMPLETION_STATES:
            return cls.TERMINAL
        if reserved:
            return cls.LOCAL_BYTES
        if folder_waiting:
            return cls.FOLDER_WAITING
        if file.state == ModelFile.State.DEFAULT and file.local_size is None and not recovering:
            return cls.LOCAL_MISSING
        if (prior is not None and prior.remote_size is not None and file.local_size is not None
                and file.local_size >= prior.remote_size):
            return cls.LOCAL_BYTES
        return cls.EVIDENCE_MISSING


class CompletionScope(NamedTuple):
    local_reconciled: bool
    remote_reconciled: bool
    poll_healthy: bool
    globally_idle: bool
    exact_active_owner: bool
    unscoped_active_owner: bool

    def authorize(
            self, read_local_root: Callable[[], bool],
            read_regular_peer: Callable[[], dict[str, object] | None],
            *, journal_recovery: bool, read_folder_peer: Callable[[], bool] | None = None,
    ) -> CompletionAuthority:
        # A current root can stand in for Local pair coverage only after
        # Remote reconciled the exact same pair, including the legacy scope.
        if not (self.local_reconciled or self.remote_reconciled and read_local_root()):
            return CompletionAuthority(CompletionBlocker.LOCAL)
        if not self.remote_reconciled:
            return CompletionAuthority(CompletionBlocker.REMOTE)
        if not self.poll_healthy:
            return CompletionAuthority(CompletionBlocker.POLL)
        peer_proof = None
        if not self.globally_idle:
            if journal_recovery:
                return CompletionAuthority(CompletionBlocker.IDLE)
            # A folder still needs the ordinary full-tree or rediscovered
            # Final proof. Only a regular file can use the receipt shortcut.
            if read_folder_peer is not None:
                if not read_folder_peer():
                    return CompletionAuthority(CompletionBlocker.IDLE)
            elif (peer_proof := read_regular_peer()) is None:
                return CompletionAuthority(CompletionBlocker.IDLE)
        if self.exact_active_owner:
            return CompletionAuthority(CompletionBlocker.EXACT_OWNER)
        if self.unscoped_active_owner:
            return CompletionAuthority(CompletionBlocker.UNSCOPED_OWNER)
        return CompletionAuthority(None, peer_proof, not self.globally_idle and read_folder_peer is not None)


class LocalScanCohort(NamedTuple):
    session: str
    generation: int

    @classmethod
    def bind(cls, session: object, generation: object) -> "LocalScanCohort | None":
        if type(session) is str and session and type(generation) is int and generation >= 0:
            return cls(session, generation)
        return None


class LocalCompletionProof(NamedTuple):
    allowed: bool = False
    regular_reason: str | None = None
    retired_at: datetime | None = None
    observed_at: datetime | None = None
    builder_match: bool | None = None


class ActiveCheckpoints(NamedTuple):
    timestamp: datetime | None
    sidecar_ids: frozenset[str]

    @classmethod
    def from_scan(cls, scan: object) -> "ActiveCheckpoints":
        timestamp = getattr(scan, "timestamp", None)
        if not isinstance(timestamp, datetime) or bool(getattr(scan, "failed", False)):
            return cls(None, frozenset())
        return cls(timestamp, frozenset(
            ModelFile.build_file_id(getattr(file, "name", ""), getattr(file, "path_pair_id", None))
            for file in getattr(scan, "files", ()) if bool(getattr(file, "status_sidecar_ready", False))
        ))

    def covers(self, file_id: str, retired_at: datetime | None) -> bool:
        return self.timestamp is not None and file_id in self.sidecar_ids and (
            not isinstance(retired_at, datetime) or self.timestamp > retired_at
        )


def read_local_completion_root(
        file: ModelFile, file_id: str, cohort: LocalScanCohort,
        builder: "ModelBuilder", accumulator: object, provenance: PendingFloorProvenance | None,
) -> LocalCompletionProof:
    """Use the bound Local object for MIRROR scope and physical PGET observation."""
    if file.is_dir is True:
        checker = getattr(builder, "has_current_local_root_scan_proof", None)
        return LocalCompletionProof(callable(checker) and checker(file_id, *cohort) is True)
    assert provenance is not None
    publication, identity = provenance.publication, regular_job_identity(provenance.identity)
    retired_at = publication.retired_at if publication is not None else None
    if publication is None or not isinstance(retired_at, datetime) or identity is None or \
            identity != publication.job_identity:
        return LocalCompletionProof(False, "retirement_identity_unavailable_or_mismatch", retired_at)
    if not isinstance(accumulator, _ProgressiveScanAccumulator):
        return LocalCompletionProof(False, "accumulator_unavailable", retired_at)
    observed = accumulator.current_regular_root_observation(file.path_pair_id, file.name, *cohort)
    if observed is None:
        return LocalCompletionProof(False, "current_observation_unavailable", retired_at)
    root, observed_at = observed
    if datetime_strictly_after(observed_at, retired_at) is not True:
        return LocalCompletionProof(False, "observation_not_after_retirement", retired_at, observed_at)
    if root.status_sidecar_ready or root.has_staging_collision:
        return LocalCompletionProof(False, "sidecar_or_collision", retired_at, observed_at)
    match = builder.has_current_regular_local_root_source(file_id, root) is True
    return LocalCompletionProof(match, "accepted" if match else "builder_object_mismatch", retired_at, observed_at, match)


def has_mirror_checkpoint(
        file: ModelFile, file_id: str, retired_at: datetime, cohort: LocalScanCohort,
        builder: "ModelBuilder", accumulator: _ProgressiveScanAccumulator,
) -> bool:
    """Check a fresh MIRROR source plus its exact current Remote counterpart."""
    source = accumulator.current_root_scan_source_with_started_at(file.path_pair_id, file.name, *cohort)
    if source is None:
        return False
    root, started_at = source
    try:
        if not root.is_dir or started_at <= retired_at or \
                builder.has_current_local_root_scan_proof(file_id, *cohort, expected_source=root) is not True:
            return False
    except (AttributeError, TypeError, ValueError):
        return False

    def resumable(node: SystemFile, remote: ModelFile, relative: str) -> bool:
        if node.has_staging_collision:
            return False
        if node.is_dir:
            if not remote.is_dir:
                return False
            remote_children = {}
            for child in remote.iter_children():
                if child.remote_present:
                    remote_children[child.name] = child if child.name not in remote_children else None
            return any(
                resumable(child, peer, relative + "/" + child.name if relative else child.name)
                for child in node.iter_children() if (peer := remote_children.get(child.name)) is not None
            )
        return not remote.is_dir and remote.remote_present and type(remote.remote_size) is int and \
            type(node.size) is int and 0 <= node.size < remote.remote_size and \
            node.is_staging and node.status_sidecar_ready and builder.is_remote_leaf_path(file_id, relative)

    return resumable(root, file, "")


_UNAVAILABLE = object()


def _observe(owner: object, read: str, *args, **kwargs):
    try:
        return getattr(owner, read)(*args, **kwargs)
    except Exception:
        return _UNAVAILABLE


def _bounded_generation(value: object) -> bool:
    return type(value) is int and 0 <= value <= 2**63 - 1


def _scan_alignment(
        file: ModelFile, file_id: str, process: object, builder: object, accumulator: object,
        publication: PendingCompletionPublication | None,
) -> tuple[dict[str, object], LocalScanCohort | None, object]:
    details: dict[str, object] = {
        "process_generation": None, "effective_work_floor": None, "builder_proof_generation": None,
        "accumulator_root_generation": None, "accumulator_root_present": None,
        "root_run_matches_process": None, "builder_source_matches_accumulator": None, "root_start_known": None,
        "publication_retired_known": None, "root_vs_work_floor": "unknown", "root_start_vs_retired": "unknown",
        "request_baseline_known": None, "root_start_vs_request": "unknown",
    }
    pair, name = file.path_pair_id, file.name
    process_session, floor = None, None
    snapshot = _observe(process, "root_scan_authority_snapshot", pair)
    if isinstance(snapshot, tuple) and len(snapshot) == 3:
        session, generation, work_floor = snapshot
        if LocalScanCohort.bind(session, generation) and _bounded_generation(generation) and _bounded_generation(work_floor):
            process_session, floor = session, work_floor
            details.update(process_generation=generation, effective_work_floor=floor)
    generation = _observe(builder, "local_root_scan_proof_generation", file_id)
    if _bounded_generation(generation):
        details["builder_proof_generation"] = generation
    retired_at = publication.retired_at if publication is not None else None
    if publication is not None:
        details["publication_retired_known"] = isinstance(retired_at, datetime)
    source = _observe(accumulator, "current_root_scan_source_with_proof", pair, name)
    if source is None:
        details.update(accumulator_root_present=False, root_start_known=False)
    if not isinstance(source, tuple) or len(source) != 3:
        return details, None, _UNAVAILABLE
    root, session, generation = source
    cohort = LocalScanCohort.bind(session, generation)
    if cohort is None or not _bounded_generation(generation) or not isinstance(root, SystemFile) or \
            not root.is_dir or (root.path_pair_id, root.name) != (pair, name):
        return details, None, _UNAVAILABLE

    details.update(accumulator_root_present=True, accumulator_root_generation=generation)
    if process_session is not None:
        details["root_run_matches_process"] = session == process_session
        if session == process_session:
            details["root_vs_work_floor"] = "at_or_above" if generation >= floor else "below"
    comparisons = _observe(builder, "local_root_scan_proof_comparison_details", file_id, *cohort, expected_source=root)
    if isinstance(comparisons, dict):
        relation = comparisons.get("builder"), comparisons.get("expected")
        if relation == ("match", "match") or "mismatch" in relation:
            details["builder_source_matches_accumulator"] = relation == ("match", "match")
    started_at = _observe(accumulator, "current_root_scan_source_started_at", pair, name, *cohort)
    if started_at is not _UNAVAILABLE:
        details["root_start_known"] = isinstance(started_at, datetime)
    if isinstance(started_at, datetime) and isinstance(retired_at, datetime):
        try:
            details["root_start_vs_retired"] = "before" if started_at < retired_at else \
                "equal" if started_at == retired_at else "after"
        except (TypeError, ValueError):
            pass
    return details, cohort, started_at


def describe_local_completion_proof(
        file: ModelFile, file_id: str, process: object, builder: object, accumulator: object,
        publication: PendingCompletionPublication | None,
) -> dict[str, object]:
    """Bounded observations for the wake envelope. Decisions never consume these fields."""
    details: dict[str, object] = dict.fromkeys((
        "local_root_proof_shape", "local_root_proof_inputs_known", "local_root_proof_checker_available",
        "local_root_proof_result", "local_root_scan_start_relation",
    ), "unknown")
    try:
        name, path, pair = file.name, file.full_path, file.path_pair_id
        if type(name) is not str or not name or type(path) is not str or not path or \
                (pair is not None and (type(pair) is not str or not pair)) or ModelFile.build_file_id(path, pair) != file_id:
            return details
        is_dir = file.is_dir
        if is_dir is False:
            details["local_root_proof_shape"] = "non_directory"
        elif is_dir is True and path == name:
            details["local_root_proof_shape"] = "directory_root"
            alignment, root_cohort, started_at = _scan_alignment(file, file_id, process, builder, accumulator, publication)
            details["local_scan_alignment"] = alignment
        else:
            return details
        session, generation = getattr(process, "session_token", None), getattr(process, "generation", None)
        cohort = LocalScanCohort.bind(session, generation)
        if cohort is not None:
            details["local_root_proof_inputs_known"] = True
        checker = getattr(builder, "has_current_local_root_scan_proof", _UNAVAILABLE)
        if checker is _UNAVAILABLE:
            return details
        details["local_root_proof_checker_available"] = callable(checker)
        if not callable(checker):
            return details
        checks = _observe(builder, "local_root_scan_proof_comparison_details", file_id, session, generation)
        if isinstance(checks, dict):
            details["local_root_proof_checks"] = checks
        if is_dir is True and cohort is not None:
            result = checker(file_id, *cohort)
            if type(result) is bool:
                details["local_root_proof_result"] = result
            if isinstance(accumulator, _ProgressiveScanAccumulator) and (
                    root_cohort != cohort or started_at is _UNAVAILABLE):
                started_at = _observe(accumulator, "current_root_scan_source_started_at", pair, name, *cohort)
            retired_at = publication.retired_at if publication is not None else None
            if isinstance(started_at, datetime) and isinstance(retired_at, datetime):
                details["local_root_scan_start_relation"] = "before" if started_at <= retired_at else "after"
    except Exception:
        pass
    return details
