"""Read the scanner and source evidence for one selected Queue scope."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from functools import partial
from typing import TYPE_CHECKING, Callable, Protocol

from model import ModelFile
from . import queue_scan_trace
from .scan import ScannerProcess
from .scan import ScannerProcess
from .scan.authority import ScanToken, read_scan_token
from .scan.queue_rescan import QueueScanEvidence, ScopedQueueScan

if TYPE_CHECKING:
    from model import Model
    from system import SystemFile
    from .folder_commands import FolderResumeStore
    from .model_builder import ModelBuilder
    from .placement_paths import PlacementPaths
    from .queue_retry import DeferredQueueIntent
    from .scan.progressive import _ProgressiveScanAccumulator
    from .scan.access import ScanAccess


class QueueLocalProof(Protocol):
    def __call__(self, file: ModelFile, *, allow_reconciled: bool = False) -> tuple[SystemFile, str, int] | None: ...


class FreshQueueRoot(Protocol):
    def __call__(self, file: ModelFile | None, intent: DeferredQueueIntent,
                 diagnostic: dict[str, object] | None = None) -> bool: ...


class MissingQueueRoot(Protocol):
    def __call__(self, file: ModelFile, *, probe: bool = False) -> ScanToken | None: ...


class StagingScopeClear(Protocol):
    def __call__(self, name: str, pair_id: str | None, file_id: str, leaves: tuple, *,
                 coalescing: bool = False, own_dispatch: bool = False) -> bool: ...


class StagingWaitEvidence(Enum):
    SCOPE_CHANGED = "staging_scope_changed"
    OWNERSHIP_CHANGED = "staging_ownership_changed"
    READY = "ready"
    PENDING = "pending"


@dataclass
class QueueAccess:
    """One selected path, checked at admission and again before transport."""

    file: ModelFile
    origin: str
    coverage: ScanAccess
    missing: MissingQueueRoot
    require_absence: bool = False

    def blocked(self, *, probe: bool = True) -> bool:
        file = self.file
        if file.is_dir or self.origin != "manual":
            return self.coverage.blocked(file, "remote" if file.is_dir and self.origin != "auto_queue" else None)
        if self.coverage.blocked(file, "remote"):
            return True
        if not self.require_absence and not self.coverage.blocked(file, "local"):
            return False
        # A refresh supersedes a partial census before the next result can
        # describe this file. Require direct no-follow proof for a fresh root
        # even if a scan finishes between admission and transport.
        self.require_absence = True
        return self.coverage.awaiting_local_scan(file) or self.missing(file, probe=probe) is None


@dataclass(frozen=True)
class QueueScanState:
    local: ScannerProcess | None
    remote: ScannerProcess | None
    tokens: Mapping[str, Mapping[str | None, ScanToken]]
    local_ready: set[str | None]
    remote_ready: set[str | None]
    publication: Mapping[str, object] | None
    remote_successors: _ProgressiveScanAccumulator | None


@dataclass(frozen=True)
class QueueReadiness:
    read: Callable[[], QueueScanState]
    folders: Callable[[], FolderResumeStore]
    model: Model
    builder: ModelBuilder
    paths: Callable[[], PlacementPaths]
    local_proof: QueueLocalProof
    has_local_proof: Callable[[ModelFile], bool]
    fresh_root: FreshQueueRoot
    missing_root: MissingQueueRoot
    invalidate: Callable[[str, str | None], None]
    reconciled: Callable[[str | None], bool]
    staging_scope_clear: StagingScopeClear
    census_current: Callable[[], bool]
    coverage: ScanAccess | None = None

    def observe(
            self, intent: DeferredQueueIntent, file: ModelFile | None, prove: bool, initial: bool,
    ) -> tuple[ScopedQueueScan, QueueScanEvidence]:
        ready = False
        with suppress(Exception):
            ready = self.reconciled(intent.path_pair_id)
        scans = self.read()
        pair = intent.path_pair_id
        tokens = scans.tokens
        remote = pair in scans.remote_ready
        if (not remote and self.coverage is not None and isinstance(file, ModelFile)
                and file.path_pair_id == pair and file.file_id == intent.file_id):
            proof = self.coverage.observation("remote", pair, file.full_path)
            if proof is not None and proof.state == "present":
                tokens = {**tokens, "remote": {pair: proof.token}}
                remote = True
                ready = pair in scans.local_ready
        return ScopedQueueScan(pair, scans.local, scans.remote, tokens), QueueScanEvidence(
            file if isinstance(file, ModelFile) else None, ready,
            remote, self.local_proof,
            partial(self.fresh_root, file, intent) if prove else None,
            (lambda: self.missing_root(file, probe=False) is not None) if initial and prove else None,
            self.coverage.local_directory_receipt(file) if (
                prove and not ready and intent.phase == "initial_rescan" and self.coverage is not None
                and isinstance(file, ModelFile) and file.path_pair_id == pair and file.file_id == intent.file_id) else None,
        )

    def scope(self, pair_id: str | None) -> ScopedQueueScan:
        scans = self.read()
        return ScopedQueueScan(pair_id, scans.local, scans.remote, scans.tokens)

    def staging_scan(self, intent: DeferredQueueIntent, file: ModelFile) -> StagingWaitEvidence:
        wait = intent.staging_scan_wait
        assert wait is not None
        scanner = self.read().local
        current = scanner.root_scan_authority_snapshot(intent.path_pair_id) if scanner is not None else None
        folders = self.folders()
        if current is None or current[0] != wait.scan_floor[0] or current[1] < wait.scan_floor[1] or \
                file.file_id != intent.file_id or folders.paths_for(file.path_pair_id) != wait.paths or \
                folders.endpoint() != wait.endpoint or \
                not wait.plan.covers_source(*folders.selected_remote(file)):
            return StagingWaitEvidence.SCOPE_CHANGED
        if not self.staging_scope_clear(file.full_path, file.path_pair_id, file.file_id, wait.plan.leaves,
                                                coalescing=True):
            return StagingWaitEvidence.OWNERSHIP_CHANGED
        proof = self.local_proof(file, allow_reconciled=True)
        ready = (proof is not None and proof[1] == wait.scan_floor[0] and proof[2] >= wait.scan_floor[1] and
                 self.census_current())
        return StagingWaitEvidence.READY if ready else StagingWaitEvidence.PENDING

    def collision_remote(self, root: str, pair_id: str | None) -> tuple[ScanToken | None, str | None]:
        scans = self.read()
        if pair_id not in scans.remote_ready:
            return None, None
        tokens = scans.tokens
        token = read_scan_token(tokens.get("remote", {}).get(pair_id), nonempty=False)
        scanner = scans.remote
        if token is None or (isinstance(scanner, ScannerProcess) and scanner.session_token != token[0]):
            return None, None
        progress = scans.remote_successors
        accepted = progress.accepted_root_source(pair_id, root) if progress is not None else None
        file_id = ModelFile.build_file_id(root, pair_id)
        fingerprint = accepted[1] if accepted is not None and accepted[0] is self.builder.get_remote_source_root(file_id) else None
        return token, fingerprint

    def defer_details(self, file: ModelFile, local_root_proven: bool) -> dict[str, object]:
        """Return bounded, identity-free scan readiness evidence."""
        scans = self.read()
        unknown_local_overlay: bool | None = False
        unknown_snapshotter = getattr(
            self.builder,
            "unknown_local_path_pair_ids_snapshot", None,
        )
        if callable(unknown_snapshotter):
            try:
                unknown_snapshot = unknown_snapshotter()
                if isinstance(unknown_snapshot, (set, frozenset, list, tuple)):
                    unknown_local_overlay = file.path_pair_id in unknown_snapshot
                else:
                    unknown_local_overlay = None
            except Exception:
                unknown_local_overlay = None
        return queue_scan_trace.initial_wait_fields(
            file.path_pair_id in scans.local_ready,
            file.path_pair_id in scans.remote_ready,
            local_root_proven, unknown_local_overlay, file.path_pair_id in self.paths().pairs,
            scans.publication,
            self.model.version,
        )
