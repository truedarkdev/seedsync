"""Turn a scanner run into one stream of observations on any transport."""

from contextlib import suppress
from datetime import datetime
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, cast

from common.breadcrumb_trace import breadcrumb_effectively_enabled, trace_session_digest
from common.performance_diagnostics import FixedDurationRecorder
from system import SystemFile
from .contract import IScanner, ScannerError, ScannerResult
from .staging_origin import StageRun
from .producer_trace import (
    BreadcrumbEmitter, record_root_shape_breadcrumb, record_scan_breadcrumb,
    scan_failure_origin_fields, scanner_side, terminal_failure_lineage, terminal_source_for_progress,
)


def _failed_scan_path_pair_ids(scanner: IScanner,
                               scan_target_path_pair_ids: Optional[set[str]]) -> set[str | None]:
    """Return authoritative scope for a recoverable scan failure.

    A targeted generation's selected IDs are known at the process boundary,
    even when a legacy scanner leaves its failure scope at the default
    ``{None}``. Preserve explicit string IDs from scanners that can report a
    narrower subset; use the selected target set only when no such IDs exist.
    Full scans retain the unscoped ``None`` marker for existing reconciliation
    behavior.
    """
    failed_ids = getattr(scanner, "failed_path_pair_ids", scanner.scanned_path_pair_ids)()
    explicit_failed_ids: set[str | None] = {
        path_pair_id for path_pair_id in failed_ids
        if isinstance(path_pair_id, str)
    }
    if explicit_failed_ids:
        return explicit_failed_ids
    if scan_target_path_pair_ids:
        return set(scan_target_path_pair_ids)
    return {None}


@dataclass(slots=True)
class _PairStream:
    """One engine worker contributes to one pair at a time."""

    roots: list[SystemFile] = field(default_factory=list[SystemFile])
    hints: dict[str, str] = field(default_factory=dict[str, str])
    outcomes: dict[str, tuple[bool, bool]] = field(default_factory=dict[str, tuple[bool, bool]])
    observed: dict[str, datetime] = field(default_factory=dict[str, datetime])

    def append(self, batch: "_PairStream") -> None:
        self.roots.extend(batch.roots)
        self.hints.update(batch.hints)
        self.outcomes.update(batch.outcomes)
        self.observed.update(batch.observed)


@dataclass(slots=True)
class _ScanRun:
    scanner: IScanner
    publish: Callable[[ScannerResult], None]
    targets: set[str] | None
    generation: int
    session: str
    trace: BreadcrumbEmitter | None
    flow_id: str
    streams: dict[str | None, _PairStream] = field(default_factory=dict[str | None, _PairStream])
    started: datetime = field(default_factory=datetime.now)
    started_ns: int = field(default_factory=time.monotonic_ns)

    @property
    def source(self) -> str | None:
        source = getattr(self.scanner, "source", None)
        return source if type(source) is str else None

    def progress(
            self, files: list[SystemFile], path_pair_id: str | None, path_pair_name: str | None,
            root_names: set[str] | None, complete: bool,
            unchanged_root_fingerprints: dict[str, str] | None = None,
            root_scan_outcomes: dict[str, tuple[bool, bool]] | None = None,
            regular_root_observed_at: dict[str, datetime] | None = None,
    ) -> None:
        for root in files:
            root.path_pair_id = path_pair_id
            root.path_pair_name = path_pair_name
        batch = _PairStream(files, unchanged_root_fingerprints or {}, root_scan_outcomes or {},
                            regular_root_observed_at or {})
        stream = self.streams.setdefault(path_pair_id, _PairStream())
        stream.append(batch)
        result = self.pair_result(path_pair_id, batch, complete, snapshot=False)
        result.root_names = None if root_names is None else set(root_names)
        result.diagnostic_terminal_source = terminal_source_for_progress(
            self.scanner, path_pair_id, files, root_names, complete, self.session, self.generation, self.targets,
        )
        self.publish(result)
        if complete:
            # Finalize this pair without iterating any other worker's live stream.
            self.publish(self.pair_result(path_pair_id, stream, True, snapshot=True))
        if files:
            self.shape(files, complete, "scanner_process_progress")

    def pair_result(self, pair: str | None, stream: _PairStream, complete: bool, *, snapshot: bool) -> ScannerResult:
        hints = dict(stream.hints)
        return ScannerResult(
            datetime.now(), list(stream.roots), scanned_path_pair_ids={pair}, generation=self.generation,
            producer=self.source, is_progress=True, completed_path_pair_ids={pair} if complete else set(),
            is_scan_final=snapshot, is_full_snapshot=snapshot,
            full_snapshot_path_pair_ids={pair} if snapshot else set(),
            is_targeted_scan=self.targets is not None, session_token=self.session,
            unchanged_root_fingerprints=hints, unchanged_root_fingerprints_by_pair={pair: hints} if hints else {},
            regular_root_observed_at_by_pair={pair: dict(stream.observed)} if stream.observed else {},
            root_scan_outcomes_by_pair={pair: dict(stream.outcomes)} if stream.outcomes else {},
            scan_started_at=self.started,
        )

    def shape(self, files: list[SystemFile], complete: bool, phase: str) -> None:
        side = scanner_side(self.scanner)
        if side in ("local", "remote"):
            record_root_shape_breadcrumb(
                self.trace, files, complete, "unknown", "scanner_process", scanner_side=side,
                generation=self.generation, session_token=self.session, progressive=bool(self.streams)
                or phase == "scanner_process_progress", phase=phase, flow_id=self.flow_id,
            )

    def record(self, files: list[SystemFile], error: ScannerError | None = None) -> None:
        record_scan_breadcrumb(
            self.scanner, self.trace, self.flow_id, "scan_failed" if error else "scan_completed",
            lambda: {
                "file_count": len(files), "targeted": self.targets is not None,
                "scanner_side": scanner_side(self.scanner),
                "progress": bool(self.streams), "failed": error is not None,
                "generation": self.generation, "session_digest": trace_session_digest(self.session),
                "monotonic_ms": int(time.monotonic_ns() / 1_000_000),
                **(scan_failure_origin_fields(error) if error else {}),
            }, "failure" if error else "state_transition",
        )

    def aggregate(self, files: list[SystemFile], pairs: set[str | None], **fields: Any) -> ScannerResult:
        return ScannerResult(
            self.started, files, self.scanner.pop_malformed_status_only_file_ids(),
            self.scanner.pop_managed_extract_file_ids(), pairs, generation=self.generation,
            producer=self.source, is_targeted_scan=self.targets is not None, session_token=self.session, scan_started_at=self.started,
            regular_root_observed_at_by_pair={p: dict(s.observed) for p, s in self.streams.items() if s.observed},
            root_scan_outcomes_by_pair={p: dict(s.outcomes) for p, s in self.streams.items() if s.outcomes},
            **fields,
        )

    def success(self, files: list[SystemFile]) -> ScannerResult:
        proofs: object = None
        sidecar: object = None
        with suppress(Exception):
            reader = getattr(self.scanner, "pop_pending_regular_proofs", None)
            proofs = reader() if callable(reader) else None
        try:
            reader = getattr(self.scanner, "pop_private_sidecar_observation", None)
            sidecar = reader() if callable(reader) else None
        except Exception:
            sidecar = {"state": "omitted"}
        pairs = self.scanner.scanned_path_pair_ids()
        completed: set[str | None] = pairs if self.streams else set()
        result = self.aggregate(
            files, pairs, is_progress=bool(self.streams), completed_path_pair_ids=completed,
            is_full_snapshot=bool(self.streams), full_snapshot_path_pair_ids=completed,
            unchanged_root_fingerprints_by_pair={p: s.hints for p, s in self.streams.items() if s.hints},
            pending_regular_proofs=cast(dict[str, dict[str, object]], proofs) if isinstance(proofs, dict) else None,
            diagnostic_sidecar=cast(dict[str, object], sidecar) if isinstance(sidecar, dict) else None,
        )
        return result

    def failure(self, error: ScannerError) -> ScannerResult:
        if not error.recoverable:
            self.record(error.files or [], error)
            raise error
        pairs = _failed_scan_path_pair_ids(self.scanner, self.targets)
        single = getattr(self.scanner, "path_pair_id", None)
        if pairs == {None} and isinstance(single, str) and single in error.partial:
            pairs = {single}
        # Only a finished traversal has scoped facts. A transport failure never does.
        for pair, traversal in error.partial.items():
            for root in traversal.roots:
                root.path_pair_id = pair
        return self.aggregate(
            [] if self.streams else error.files or [], pairs, failed=True, error_message=str(error),
            is_progress=bool(self.streams or pairs), unknown_path_pair_ids=pairs,
            recoverable_failure_path_pair_ids=pairs or {None},
            failure_origin=scan_failure_origin_fields(error) or None,
            partial=error.partial, failed_local_namespace_by_pair=error.failed_local_namespace_by_pair,
            local_access_denied_pairs=error.local_access_denied_pairs,
            vanished_stage=error.vanished_stage,
            diagnostic_terminal_source=terminal_failure_lineage(
                self.scanner, self.session, self.generation, self.targets, self.started_ns),
        )


def execute_scan(
        scanner: IScanner, publish: Callable[[ScannerResult], None], *,
        scan_target_path_pair_ids: set[str] | None, generation: int, session_token: str,
        breadcrumb_trace: BreadcrumbEmitter | None, flow_id: str,
        duration_recorder: FixedDurationRecorder | None = None, performance_diagnostics_generation: int = 0,
) -> ScannerResult:
    """Emit each observation once, including the final aggregate, before tracing delivery."""
    setter = getattr(scanner, "set_scan_target_path_pair_ids", None)
    breadcrumb_setter = getattr(scanner, "set_breadcrumb_trace", None)
    stage_setter = getattr(scanner, "set_stage_run", None)
    try:
        if callable(stage_setter) and breadcrumb_trace is not None:
            with suppress(Exception):
                if breadcrumb_effectively_enabled(breadcrumb_trace, "scan.authority", "warning"):
                    selected = next(("selected_" + name.replace("-", "_") for name in (
                        "queue-local", "transfer-retirement", "placed-child",
                    ) if flow_id == f"{name}:{generation}"), None)
                    stage_setter(StageRun(breadcrumb_trace, generation, trace_session_digest(session_token),
                                          scan_target_path_pair_ids is not None, selected))
        if callable(breadcrumb_setter):
            with suppress(Exception):
                breadcrumb_setter(breadcrumb_trace)
        if callable(setter):
            setter(scan_target_path_pair_ids)
        run = _ScanRun(scanner, publish, scan_target_path_pair_ids, generation, session_token, breadcrumb_trace, flow_id)
        scanner.set_progress_callback(run.progress)
        failure = None
        try:
            result = run.success(scanner.scan())
        except ScannerError as error:
            failure = error
            result = run.failure(error)
        if duration_recorder is not None:
            with suppress(Exception):
                result.duration_aggregates = duration_recorder.snapshot()
                result.duration_aggregate_token = (session_token, generation, performance_diagnostics_generation)
        # A wake can name a pair even when the engine always enumerates all
        # demand. Only an engine accepting a scope can return a targeted census.
        if not callable(setter) and not failure and result.scanned_path_pair_ids == {None}:
            result.is_targeted_scan = False
        publish(result)
        if failure is None:
            run.shape(result.files, True, "scanner_process_return")
        run.record(result.files, failure)
        return result
    finally:
        scanner.set_progress_callback(None)
        if callable(stage_setter):
            with suppress(Exception):
                stage_setter(None)
        if callable(breadcrumb_setter):
            with suppress(Exception):
                breadcrumb_setter(None)
        if callable(setter):
            setter(None)
