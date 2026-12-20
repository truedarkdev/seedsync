"""Validate a selected root against scanner, model and rescan evidence."""

from __future__ import annotations

from collections.abc import Callable, Collection
from typing import TYPE_CHECKING, NamedTuple

from model import ModelFile
from system import SystemFile

from .authority import PairId, ScanToken, bounded_generation, generation_order, read_scan_token, scan_baseline

if TYPE_CHECKING:
    from ..model_builder import ModelBuilder
    from ..queue_retry import DeferredQueueIntent
    from .progressive import _ProgressiveScanAccumulator
    from .scanner_process import ScannerProcess


Proof = tuple[SystemFile, str, int]
Diagnostic = dict[str, object] | None


def valid_snapshot(snapshot: object) -> bool:
    """Check both generations before using scanner identity, including for absent roots."""
    return (isinstance(snapshot, tuple) and len(snapshot) == 3 and
            type(snapshot[0]) is str and bool(snapshot[0]) and
            type(snapshot[1]) is int and snapshot[1] >= 0 and type(snapshot[2]) is int and snapshot[2] >= 0)


def _record(diagnostic: Diagnostic, **facts: object) -> None:
    if diagnostic is not None:
        try:
            diagnostic.update(facts)
        except Exception:
            pass


def _observe_source(diagnostic: Diagnostic, accumulator, file: ModelFile) -> None:
    # The companion reader is optional. Only the authoritative read supplies a source.
    try:
        reader = getattr(type(accumulator), "current_root_scan_source_with_proof_diagnostic", None)
        if callable(reader):
            _, facts = reader(accumulator, file.path_pair_id, file.name)
            if isinstance(facts, dict) and isinstance(gate := facts.get("root_proof_gate"), dict):
                _record(diagnostic, root_proof_gate=gate)
    except Exception:
        pass


class RootCheck(NamedTuple):
    proof: Proof | None = None
    wait_floor: ScanToken | None = None


def assess(file: ModelFile, builder: ModelBuilder | None, scanner: ScannerProcess | None,
            accumulator: _ProgressiveScanAccumulator | None, *, remote_pairs: set[PairId] | frozenset[PairId] | None,
            local_pairs: Collection[PairId] = (), diagnostic: Diagnostic = None) -> RootCheck:
    """Accept only the builder's exact source from the current run and work interval."""
    def reject(reason: str, result: str = "rejected", *, wait_floor: ScanToken | None = None) -> RootCheck:
        _record(diagnostic, result=result, reason=reason)
        return RootCheck(wait_floor=wait_floor)

    if not file.is_dir or file.full_path != file.name:
        return reject("root_shape")
    pair = file.path_pair_id
    ready = isinstance(remote_pairs, (set, frozenset)) and pair in remote_pairs
    _record(diagnostic, remote_ready=ready)
    if not ready:
        return reject("remote_not_ready")
    try:
        unknown = getattr(builder, "unknown_local_path_pair_ids_snapshot", None)
        checker = getattr(builder, "has_current_local_root_scan_proof", None)
        if not callable(unknown) or not callable(checker):
            return reject("builder_reader_unavailable", "unknown")
        pairs = unknown()
        if not isinstance(pairs, (set, frozenset, list, tuple)):
            return reject("overlay_unknown_unavailable", "unknown")
        overlay = pair in pairs
        _record(diagnostic, overlay_unknown=overlay)
        if not overlay and pair not in local_pairs:
            return reject("overlay_not_unknown")
        snapshotter = getattr(scanner, "root_scan_authority_snapshot", None)
        reader = getattr(accumulator, "current_root_scan_source_with_proof", None)
        if not callable(snapshotter) or not callable(reader):
            return reject("scan_reader_unavailable", "unknown")
        snapshot = snapshotter(pair)
        valid = valid_snapshot(snapshot)
        if valid and diagnostic is not None:
            _record(diagnostic, process_generation=bounded_generation(snapshot[1]),
                    effective_work_floor=bounded_generation(snapshot[2]))
        source = reader(pair, file.name)
        if diagnostic is not None:
            _observe_source(diagnostic, accumulator, file)
        if not valid:
            return reject("scan_snapshot_unknown", "unknown")
        if source is None:
            _record(diagnostic, source_present=False)
            return reject("source_absent")
        if not isinstance(source, tuple) or len(source) != 3 or not isinstance(source[0], SystemFile):
            return reject("source_shape_unknown", "unknown")
        root, session, generation = source
        run, latest, floor = snapshot
        if diagnostic is not None:
            gen = bounded_generation(generation)
            _record(diagnostic, source_present=True, run_matches_current=type(session) is str and session == run, root_generation=gen,
                    root_vs_work_floor="unknown" if gen is None or bounded_generation(floor) is None else
                    "at_or_above" if gen >= floor else "below",
                    root_vs_process_generation="unknown" if gen is None or bounded_generation(latest) is None else
                    "at_or_below" if gen <= latest else "ahead")
        if type(session) is not str or session != run:
            return reject("run_mismatch")
        if type(generation) is not int:
            return reject("source_shape_unknown", "unknown")
        if generation < floor:
            return reject("below_work_floor", wait_floor=(run, floor))
        if generation > latest:
            return reject("ahead_of_process")
        matches = checker(file.file_id, session, generation, expected_source=root) is True
        _record(diagnostic, builder_proof_matches_source=matches)
        if not matches:
            return reject("builder_proof_mismatch")
        _record(diagnostic, result="accepted", reason="accepted")
        return RootCheck(proof=(root, session, generation))
    except Exception:
        return reject("inspection_error", "unknown")


def fresh(file: ModelFile, intent: DeferredQueueIntent, read_current: Callable[[ModelFile, Diagnostic], Proof | None],
          missing: Callable[..., ScanToken | None], reconciled: Callable[[PairId], bool],
          diagnostic: Diagnostic = None) -> bool:
    """Require newer evidence, except a fresh absence check revalidated before dispatch."""
    def reject(reason: str) -> bool:
        _record(diagnostic, result="rejected", reason=reason)
        return False

    shape = (isinstance(file, ModelFile) and file.file_id == intent.file_id and
             file.path_pair_id == intent.path_pair_id and file.is_dir and file.full_path == file.name)
    _record(diagnostic, root_shape_ok=shape)
    if not shape:
        return reject("root_shape")
    baseline = read_scan_token(scan_baseline(intent.rescan_generations, "local"))
    if baseline is None or baseline[1] < 0:
        return reject("baseline_unavailable")
    proof = read_current(file, diagnostic)
    token = proof[1:] if proof is not None else None
    if proof is None and intent.phase == "initial_rescan":
        token = missing(file, probe=True)
    if token is None:
        return False
    if diagnostic is not None:
        relation = generation_order(token[1], baseline[1]) if (
            bounded_generation(token[1]) is not None and bounded_generation(baseline[1]) is not None
        ) else "unknown"
        _record(diagnostic, run_matches_baseline=token[0] == baseline[0], generation_vs_baseline=relation)
    if token[0] != baseline[0]:
        return reject("baseline_run_mismatch")
    if token[1] <= baseline[1]:
        if (proof is not None or token[1] != baseline[1] or intent.joined_rescan_tokens or
                intent.rescan_failure_reason is not None or reconciled(file.path_pair_id) or
                token != missing(file, probe=False)):
            return reject("baseline_not_newer")
    _record(diagnostic, result="accepted", reason="accepted")
    return True
