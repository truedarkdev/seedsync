"""Filesystem producer contract shared by all scan engines and consumers."""

import logging
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Callable, List, NamedTuple, Optional

from common import AppError
from system import SystemFile
from .coverage import PartialInventory, TraversalGaps


class Traversal(NamedTuple):
    gaps: TraversalGaps
    roots: list[SystemFile]
    namespace: frozenset[str]
    unchanged: dict[str, str] | None = None


class ScannerError(AppError):
    """
    Indicates a scanner error

    Args:
        recoverable: indicates scans can be retried
    """
    def __init__(self,
                 message: str,
                 recoverable: bool = False,
                 files: Optional[List[SystemFile]] = None,
                 failure_origin: Optional[dict[str, object]] = None,
                 failed_local_namespace_by_pair: Optional[dict[Optional[str], frozenset[str]]] = None,
                 local_access_denied_pairs: Optional[set[str | None]] = None,
                 partial: dict[str | None, Traversal] | None = None,
                 vanished_stage: dict[str, str] | None = None):
        super().__init__(message)
        self.recoverable = recoverable
        self.files = files
        # LocalScanner supplies only a fixed, path-free diagnostic projection.
        # Keep it transient on the failure object; it is never scan authority.
        self.failure_origin = failure_origin
        self.failed_local_namespace_by_pair = failed_local_namespace_by_pair or {}
        self.partial = partial or {}
        self.local_access_denied_pairs = set(local_access_denied_pairs or ())
        self.vanished_stage = vanished_stage or {}


class IScanner(ABC):
    """
    Interface to scan the system.
    This hides the scanning implementation from the scanner process.
    """
    source: str | None = None

    @abstractmethod
    def scan(self) -> List[SystemFile]:
        """Scan system"""
        pass

    @abstractmethod
    def set_base_logger(self, base_logger: logging.Logger) -> None:
        pass

    def pop_malformed_status_only_file_ids(self) -> List[str]:
        return []

    def pop_managed_extract_file_ids(self) -> List[str]:
        return []

    def scanned_path_pair_ids(self) -> set[str | None]:
        """Roots covered by a successful scan; empty roots still count."""
        return {None}

    def failed_path_pair_ids(self) -> set[str | None]:
        """Path pairs whose current generation ended in a recoverable error."""
        return set()

    def set_progress_callback(self, callback: Optional["ScanProgressCallback"]) -> None:
        """Receive bounded manifest/root/completion events during a scan."""
        # Optional for legacy scanners.  Concrete scanners override this hook.
        return None

    def set_accepted_root_fingerprints(self, fingerprints: dict[str | None, dict[str, str]]) -> None:
        """Optional remote-only hint; absence must retain full-stream behavior."""
        return None


ScanProgressCallback = Callable[..., None]


class InventoryChange(NamedTuple):
    """Affected source revisions and root keys captured at the drain boundary."""

    revisions: tuple[tuple[str | None, int], ...]
    touched: frozenset[tuple[str | None, str]]
    committed: frozenset[tuple[str | None, str]]


class LocalNamespace(NamedTuple):
    """Complete top-level names even when a descendant was unreadable."""
    generation: int
    names: frozenset[str]
    started_at: Optional[datetime]


class ScannerResult:
    """
    Results of a system scan
    """
    @property
    def only_local_skips(self) -> bool:
        """Localized gaps retain command fences but need no aggregate warning."""
        return (bool(self.partial) and self.unknown_path_pair_ids == self.partial.keys()
                and self.unknown_path_pair_ids <= self.local_access_denied_pairs)

    def __init__(self,
                 timestamp: datetime,
                 files: List[SystemFile],
                 malformed_status_only_file_ids: Optional[List[str]] = None,
                 managed_extract_file_ids: Optional[List[str]] = None,
                 scanned_path_pair_ids: Optional[set[str | None]] = None,
                 failed: bool = False,
                 error_message: str | None = None,
                 generation: int = 0,
                 is_progress: bool = False,
                 root_names: Optional[set[str]] = None,
                 completed_path_pair_ids: Optional[set[str | None]] = None,
                 is_scan_final: bool = True,
                 unknown_path_pair_ids: Optional[set[str | None]] = None,
                 session_token: Optional[str] = None,
                 is_full_snapshot: bool = False,
                 full_snapshot_path_pair_ids: Optional[set[str | None]] = None,
                 is_targeted_scan: bool = False,
                 unchanged_root_fingerprints: Optional[dict[str, str]] = None,
                 unchanged_root_fingerprints_by_pair: Optional[dict[str | None, dict[str, str]]] = None,
                 duration_aggregates: Optional[dict[str, dict[str, float | int]]] = None,
                 duration_aggregate_token: Optional[tuple[str, int, int]] = None,
                 recoverable_failure_path_pair_ids: Optional[set[str | None]] = None,
                 terminal_failure_path_pair_ids: Optional[set[str | None]] = None,
                 root_scan_outcomes_by_pair: Optional[
                     dict[str | None, dict[str, tuple[bool, bool]]]
                 ] = None,
                 scan_started_at: Optional[datetime] = None,
                 failure_origin: Optional[dict[str, object]] = None,
                 diagnostic_terminal_source: Optional[dict[str, object]] = None,
                 regular_root_observed_at_by_pair: Optional[dict[str | None, dict[str, datetime]]] = None,
                 pending_regular_proofs: Optional[dict[str, dict[str, object]]] = None,
                 diagnostic_sidecar: Optional[dict[str, object]] = None,
                 failed_local_namespace_by_pair: Optional[dict[Optional[str], frozenset[str]]] = None,
                 local_access_denied_pairs: Optional[set[str | None]] = None,
                 source: str | None = None, producer: str | None = None,
                 partial: dict[str | None, Traversal] | None = None,
                 child_refresh_token: int | None = None,
                 vanished_stage: dict[str, str] | None = None):
        self.child_refresh_token = child_refresh_token
        self.vanished_stage = vanished_stage or {}
        self.change: InventoryChange | None = None
        self.source = source
        self.producer = producer
        # The builder consumes standing membership. Command and recovery checks use only fresh files.
        self.active_snapshot: tuple[SystemFile, ...] | None = None
        self.active_read_finished_ns: int | None = None
        self.timestamp = timestamp
        self.files = files
        self.malformed_status_only_file_ids = [] if malformed_status_only_file_ids is None else malformed_status_only_file_ids
        self.managed_extract_file_ids = [] if managed_extract_file_ids is None else managed_extract_file_ids
        self.scanned_path_pair_ids = {None} if scanned_path_pair_ids is None else scanned_path_pair_ids
        self.failed = failed
        self.error_message = error_message
        self.generation = generation
        self.is_progress = is_progress
        self.root_names = root_names
        self.completed_path_pair_ids: set[str | None] = set() if completed_path_pair_ids is None else completed_path_pair_ids
        self.is_scan_final = is_scan_final
        self.unknown_path_pair_ids: set[str | None] = set() if unknown_path_pair_ids is None else unknown_path_pair_ids
        self.session_token = session_token
        self.is_full_snapshot = is_full_snapshot
        self.full_snapshot_path_pair_ids: set[str | None] = set() if full_snapshot_path_pair_ids is None else full_snapshot_path_pair_ids
        self.is_targeted_scan = is_targeted_scan
        self.unchanged_root_fingerprints = {} if unchanged_root_fingerprints is None else unchanged_root_fingerprints
        self.unchanged_root_fingerprints_by_pair = {} if unchanged_root_fingerprints_by_pair is None \
            else unchanged_root_fingerprints_by_pair
        self.duration_aggregates = duration_aggregates
        self.duration_aggregate_token = duration_aggregate_token
        # Appended for positional compatibility with downstream result readers.
        self.recoverable_failure_path_pair_ids: set[str | None] = set() if recoverable_failure_path_pair_ids is None \
            else recoverable_failure_path_pair_ids
        # ``None`` preserves legacy direct-result terminal fallback. The
        # progressive accumulator supplies concrete transient evidence.
        self.terminal_failure_path_pair_ids = terminal_failure_path_pair_ids
        self.partial = partial or {}
        self.local_access_denied_pairs = set(local_access_denied_pairs or ())
        self.root_scan_outcomes_by_pair = {} if root_scan_outcomes_by_pair is None \
            else root_scan_outcomes_by_pair
        self.scan_started_at = scan_started_at
        self.failure_origin = failure_origin
        self.diagnostic_terminal_source = diagnostic_terminal_source
        self.regular_root_observed_at_by_pair = regular_root_observed_at_by_pair or {}
        self.pending_regular_proofs = pending_regular_proofs or {}
        self.diagnostic_sidecar = diagnostic_sidecar
        self.admitted_partial: dict[str | None, PartialInventory] = {}
        self.admitted_local_namespaces: dict[Optional[str], LocalNamespace] = {}
        self.failed_local_namespace_by_pair = failed_local_namespace_by_pair or {}
