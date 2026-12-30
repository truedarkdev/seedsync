# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Per-pair progressive scan evidence and inventory reconciliation."""

from __future__ import annotations

from datetime import datetime
from dataclasses import dataclass, field
from contextlib import suppress
from typing import Callable, Mapping, Optional, Sequence

from common.breadcrumb_trace import trace_session_digest
from model import ModelFile
from scan_fs import stream_root_fingerprint
from system import SystemFile

from ..final_leaf_inventory import matches_portable_final_identity, resolve_scan_path
from .authority import PairId, ScanSide, bounded_generation, datetime_strictly_after
from .inventory import DirectoryRefresh, Generation, Inventory, RootKey, SourceFacts
from .contract import InventoryChange, LocalNamespace, ScannerResult
from .coverage import PartialInventory


_SCAN_MARKER_TRACE_SCHEMA = "scan_unchanged_root_marker.v1"
_SCAN_MARKER_TRACE_COUNT_LIMIT = 4096
_SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT = 8


def _valid_outcome(value: object) -> bool:
    return type(value) is tuple and len(value) == 2 and type(value[0]) is bool and type(value[1]) is bool


def _bounded_scan_marker_count(value: object) -> int:
    if type(value) is not int:
        return 0
    return max(0, min(value, _SCAN_MARKER_TRACE_COUNT_LIMIT))


@dataclass(slots=True)
class _Drain:
    configured_ids: set[str]
    explicitly_completed_ids: set[str]
    incomplete_before_drain: set[str]
    malformed: list[str] = field(default_factory=list[str])
    managed: list[str] = field(default_factory=list[str])
    failed: bool = False
    full_snapshot_completed: set[PairId] = field(default_factory=set[PairId])
    recoverable: set[PairId] = field(default_factory=set[PairId])
    terminal: set[PairId] = field(default_factory=set[PairId])
    error_message: str | None = None
    completed: set[PairId] = field(default_factory=set[PairId])
    touched: set[PairId] = field(default_factory=set[PairId])
    diagnostic_root_outcomes: dict[PairId, dict[str, tuple[bool, bool]]] = field(
        default_factory=dict[PairId, dict[str, tuple[bool, bool]]])
    diagnostic_root_outcomes_omitted: set[PairId] = field(default_factory=set[PairId])
    failure_origin_candidates: list[tuple[PairId, int, dict[str, object]]] = field(
        default_factory=list[tuple[PairId, int, dict[str, object]]])
    failed_local_namespaces: dict[PairId, LocalNamespace] = field(default_factory=dict[PairId, LocalNamespace])
    newest_generation: int = 0


@dataclass(frozen=True, slots=True)
class _Observation:
    event: ScannerResult
    pair: PairId
    roots: list[SystemFile]
    full: bool
    authoritative: bool

    def supersedes_move(self, generation: int, completed: datetime | None) -> bool:
        return self.authoritative and self.event.generation > generation and (
            completed is None or datetime_strictly_after(self.event.scan_started_at, completed) is True
        )


class _ProgressiveScanAccumulator:
    """Admit one engine stream into the updater's shared per-pair inventory."""

    def __init__(self, *, retain_remote_fingerprints: bool = True, inventory: Inventory | None = None) -> None:
        self.inventory = inventory if inventory is not None else Inventory()
        self.side: ScanSide = "remote" if retain_remote_fingerprints else "local"
        self.__session_token: Optional[str] = None
        self.__retain_remote_fingerprints = retain_remote_fingerprints
        self.__root_scan_outcomes_by_pair: dict[
            Optional[str], tuple[int, dict[str, tuple[tuple[bool, bool], Optional[datetime]]]]
        ] = {}
        self.__recoverable_incomplete_pairs: set[Optional[str]] = set()
        # Membership fences commands until reconciliation. Only the recorded
        # generation can attribute its own inventory failure to access denial.
        self.__local_denial_generations: dict[PairId, int] = {}
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys: set[tuple[Optional[str], str]] = set()
        self.__last_committed_changed_keys: set[tuple[Optional[str], str]] = set()
        self.__last_final_comparison_proven_pairs: set[Optional[str]] = set()
        self.__last_scan_marker_trace: tuple[dict[str, object], ...] = ()
        self.__last_root_shape_trace: Optional[dict[str, int]] = None
        self.__move_invalidations_by_root: dict[
            tuple[Optional[str], str], dict[int, tuple[int, str, Optional[datetime]]]
        ] = {}
        self.__completed_children: dict[int, str] = {}
        self.__next_move_invalidation_token = 0
        self.__fence_diagnostic_enabled: Optional[Callable[[], bool]] = None
        self.__fence_diagnostic_recorder: Optional[Callable] = None

    def _source(self, key: PairId) -> SourceFacts:
        pair = self.inventory.pairs.get(key)
        return pair.side(self.side) if pair is not None else SourceFacts()

    @property
    def __scans(self) -> dict[PairId, Generation]:
        return {key: scan for key, pair in self.inventory.pairs.items()
                if (scan := pair.side(self.side).scan) is not None}

    @property
    def __committed_by_pair(self) -> dict[PairId, dict[str, SystemFile]]:
        return {key: pair.side(self.side).committed for key, pair in self.inventory.pairs.items()
                if pair.side(self.side).committed_once}

    @property
    def __authoritative_by_pair(self) -> dict[PairId, dict[str, SystemFile | None]]:
        return {key: pair.side(self.side).authority for key, pair in self.inventory.pairs.items()
                if pair.side(self.side).authority}

    @property
    def __incomplete_pairs(self) -> set[PairId]:
        return {key for key, pair in self.inventory.pairs.items()
                if pair.side(self.side).coverage in ("partial", "failed")}

    @property
    def __completed_pairs(self) -> set[PairId]:
        return {key for key, pair in self.inventory.pairs.items() if pair.side(self.side).coverage == "complete"}

    def set_fence_diagnostic_callbacks(self, enabled: Callable[[], bool], recorder: Callable) -> None:
        """Attach observation only; scanner authority remains in this accumulator."""
        self.__fence_diagnostic_enabled = enabled
        self.__fence_diagnostic_recorder = recorder

    def __fence_diagnostics_enabled(self) -> bool:
        try:
            return self.__fence_diagnostic_enabled is not None and bool(self.__fence_diagnostic_enabled())
        except Exception:
            return False

    def __record_fence_disposition(self, key, captured_generation, basis, event=None) -> None:
        try:
            if not self.__fence_diagnostics_enabled() or self.__fence_diagnostic_recorder is None:
                return
            pair_id, root_name = key
            generation = getattr(event, "generation", None)
            started_at = getattr(event, "scan_started_at", None)
            root = next((file for file in event.files
                         if file.name == root_name and self.__pair_for_file(file, event) == pair_id), None) \
                if event is not None else None
            outcomes = getattr(event, "root_scan_outcomes_by_pair", {})
            pair_outcomes = outcomes.get(pair_id) if isinstance(outcomes, dict) else None
            outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
            generation_known = type(generation) is int and generation >= 0
            captured_known = type(captured_generation) is int and captured_generation >= 0
            started_ms = int(started_at.timestamp() * 1000) if isinstance(started_at, datetime) else None
            started_known = type(started_ms) is int and started_ms >= 0
            self.__fence_diagnostic_recorder(pair_id, root_name, {
                "schema": "confirmed_delete_fence_disposition.v1",
                "decision": "reset" if basis == "session_reset" else "released",
                "release_basis": basis,
                "captured_generation": captured_generation if captured_known else None,
                "captured_generation_known": captured_known,
                "event_generation": generation if generation_known else None,
                "event_generation_known": generation_known,
                "local_scan_binding_known": isinstance(self.__session_token, str) and bool(self.__session_token),
                "scan_started_at_ms": started_ms if started_known else None,
                "scan_started_at_known": started_known,
                "root_present": isinstance(root, SystemFile) if event is not None else None,
                "root_final_complete": outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2 and type(outcome[0]) is bool else None,
                "root_staging_complete": outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2 and type(outcome[1]) is bool else None,
                "root_is_dir": root.is_dir if isinstance(root, SystemFile) else None,
                "root_size": root.size if isinstance(root, SystemFile) and type(root.size) is int and root.size >= 0 else None,
            })
        except Exception:
            pass

    def __record_move_root_lifecycle(
            self, key: RootKey, phase: str, captured_generation: int, *,
            completed_at: Optional[datetime] = None, event: ScannerResult | None = None,
            scan_started_after_completion: Optional[bool] = None,
            root_present: Optional[bool] = None,
            root_final_complete: Optional[bool] = None,
            root_staging_complete: Optional[bool] = None,
            protection_reason: Optional[str] = None,
            root_protected: Optional[bool] = None,
    ) -> None:
        """Record bounded facts for one exact move-invalidation lifecycle phase."""
        try:
            if not self.__fence_diagnostics_enabled() or self.__fence_diagnostic_recorder is None:
                return
            pair_id, root_name = key
            generation = getattr(event, "generation", None)
            generation = generation if type(generation) is int and 0 <= generation <= 2**63 - 1 else None
            captured_known = type(captured_generation) is int and 0 <= captured_generation <= 2**63 - 1
            pair_id, root_name = key
            event_session = getattr(event, "session_token", None)
            scan_started_at = getattr(event, "scan_started_at", None)
            scan_started_ms = int(scan_started_at.timestamp() * 1000) \
                if isinstance(scan_started_at, datetime) else None
            outcomes = getattr(event, "root_scan_outcomes_by_pair", None)
            pair_outcomes = outcomes.get(pair_id) if isinstance(outcomes, dict) else None
            outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
            full_pairs = getattr(event, "full_snapshot_path_pair_ids", None)
            scanned_pairs = getattr(event, "scanned_path_pair_ids", None)
            completed_pairs = getattr(event, "completed_path_pair_ids", None)
            unknown_pairs = getattr(event, "unknown_path_pair_ids", None)
            pair_member = lambda values: pair_id in values if isinstance(values, (set, frozenset)) else None
            full = getattr(event, "is_full_snapshot", None)
            targeted = getattr(event, "is_targeted_scan", None)
            scan_final = getattr(event, "is_scan_final", None)
            scan_failed = getattr(event, "failed", None)
            outcome_known = isinstance(outcome, tuple) and len(outcome) == 2 and \
                type(outcome[0]) is bool and type(outcome[1]) is bool
            self.__fence_diagnostic_recorder(pair_id, root_name, {
                "message": "move_root_invalidation_lifecycle",
                "schema": "move_root_invalidation_lifecycle.v1",
                "phase": phase,
                "protection_reason": protection_reason if protection_reason in {
                    "move_pending", "confirmed_delete", "pre_move_generation",
                    "scan_incomplete", "scan_start_not_after_completion", "healthy_full_snapshot",
                    "root_incomplete", "root_absent", "unknown",
                } else None,
                "root_protected": root_protected if type(root_protected) is bool else None,
                "captured_generation": captured_generation if captured_known else None,
                "event_generation": generation,
                "completion_known": isinstance(completed_at, datetime),
                "scan_instance_digest": (
                    trace_session_digest(event_session)
                    if isinstance(event_session, str) and event_session else None
                ),
                "scan_instance_matches_accumulator": (
                    event_session == self.__session_token
                    if isinstance(event_session, str) and isinstance(self.__session_token, str) else None
                ),
                "scan_started_at_ms": scan_started_ms if type(scan_started_ms) is int and scan_started_ms >= 0 else None,
                "scan_started_after_completion": (
                    scan_started_after_completion
                    if type(scan_started_after_completion) is bool else None
                ),
                "scan_full": full if type(full) is bool else None,
                "scan_final": scan_final if type(scan_final) is bool else None,
                "scan_failed": scan_failed if type(scan_failed) is bool else None,
                "scan_pair_full_snapshot": pair_member(full_pairs),
                "scan_pair_completed": pair_member(completed_pairs),
                "scan_pair_unknown": pair_member(unknown_pairs),
                "root_present": root_present if type(root_present) is bool else None,
                "root_final_complete": (
                    root_final_complete if type(root_final_complete) is bool else
                    outcome[0] if outcome_known else None
                ),
                "root_staging_complete": (
                    root_staging_complete if type(root_staging_complete) is bool else
                    outcome[1] if outcome_known else None
                ),
            })
        except Exception:
            # Optional lifecycle evidence cannot alter scan or move authority.
            pass

    def set_session_token(self, session_token: Optional[str]) -> None:
        """Bind active evidence to the current scanner process identity."""
        if not isinstance(session_token, str) or not session_token:
            return
        if self.__session_token == session_token:
            return
        if self.__session_token is None:
            # An eager move fence can precede the scanner's first emitted
            # event. Bind that first session without discarding its token.
            self.__session_token = session_token
            return
        reset_fences = ()
        if self.__fence_diagnostics_enabled():
            try:
                reset_fences = [(key, generation) for key, entries in self.__move_invalidations_by_root.items()
                                for generation, status, _ in entries.values() if status == "confirmed_delete"]
            except Exception:
                pass
        self.__session_token = session_token
        self.inventory.reset(self.side)
        self.__recoverable_incomplete_pairs.clear()
        self.__local_denial_generations.clear()
        self.__root_scan_outcomes_by_pair.clear()
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys.clear()
        self.__last_committed_changed_keys.clear()
        self.__last_final_comparison_proven_pairs.clear()
        self.__last_root_shape_trace = None
        self.__move_invalidations_by_root.clear()
        self.__completed_children.clear()
        for key, generation in reset_fences:
            self.__record_fence_disposition(key, generation, "session_reset")

    @property
    def session_token(self) -> Optional[str]:
        """Return the scanner process identity currently bound to this state."""
        return self.__session_token

    def __apply_drain_failure_truth(
            self,
            recoverable_path_pair_ids: set[Optional[str]],
            terminal_path_pair_ids: set[Optional[str]],
    ) -> None:
        """Commit one drain's concrete retry evidence after terminal precedence."""
        terminal_ids = set(terminal_path_pair_ids)
        if None in terminal_ids:
            # Anonymous terminal evidence applies to every still-incomplete
            # concrete pair, but never to a pair completed in this drain; it
            # also clears any retained anonymous retry classification itself.
            terminal_ids.update(
                path_pair_id for path_pair_id in self.__incomplete_pairs
                if path_pair_id is not None
            )
        self.__recoverable_incomplete_pairs.update(recoverable_path_pair_ids)
        self.__recoverable_incomplete_pairs.difference_update(terminal_ids)
        self.__recoverable_incomplete_pairs.intersection_update(self.__incomplete_pairs)

    def __resolve_failure_path_pair_ids(
            self,
            path_pair_ids: set[Optional[str]],
            configured_path_pair_ids: set[str],
            explicitly_completed_path_pair_ids: set[str],
            incomplete_path_pair_ids: set[str],
    ) -> set[Optional[str]]:
        """Replace anonymous failure evidence at the accumulator boundary.

        A failure without a pair identity belongs to existing incomplete
        concrete work first.  If no such work exists, it covers configured
        scopes that did not complete in this drain.  ``None`` remains only
        for the no-configuration legacy path.
        """
        resolved = set(path_pair_ids)
        if None not in resolved or not configured_path_pair_ids:
            return resolved
        incomplete = incomplete_path_pair_ids - explicitly_completed_path_pair_ids
        resolved.discard(None)
        resolved.update(incomplete or (
            configured_path_pair_ids - explicitly_completed_path_pair_ids
        ))
        return resolved

    def has_move_invalidations(self) -> bool:
        return bool(self.__move_invalidations_by_root)

    def has_pair_move_invalidations(self, path_pair_id: str) -> bool:
        return any(pair_id == path_pair_id for pair_id, _ in self.__move_invalidations_by_root)

    def has_root_move_invalidation(self, path_pair_id: Optional[str], root_name: str) -> bool:
        return bool(self.__move_invalidations_by_root.get((path_pair_id, root_name)))

    def awaits_child_refresh(self, pair: str, root: str) -> bool:
        return any(token in self.__completed_children
                   for token in self.__move_invalidations_by_root.get((pair, root), ()))

    def child_refresh_token(self, pair: str, root: str) -> tuple[int, int] | None:
        """Bind a recheck to a completed child and its own traversal or vanished Stage root."""
        entries = self.__move_invalidations_by_root.get((pair, root))
        source = self._source(pair)
        scan = source.scan
        if not entries or self.side != "local" or scan is None:
            return None
        if scan.failed:
            if source.coverage != "failed" or scan.vanished_stage != root or root not in source.committed:
                return None
        elif (source.coverage != "partial" or root not in scan.files
                or scan.files[root] is not source.authority.get(root)):
            return None
        for token, (_, status, completed) in entries.items():
            if status != "committed" or completed is None or token not in self.__completed_children:
                return None
        return scan.generation, max(entries)

    def _accept_child_refresh(self, observation: _Observation) -> bool:
        event, pair = observation.event, observation.pair
        if (not pair or event.failed or event.is_scan_final or event.is_full_snapshot
                or event.producer != "local" or event.session_token != self.__session_token
                or type(event.child_refresh_token) is not int or not event.is_targeted_scan
                or event.scanned_path_pair_ids != {pair} or event.completed_path_pair_ids
                or len(observation.roots) != 1 or not isinstance(event.scan_started_at, datetime)):
            return False
        root, = observation.roots
        key = pair, root.name
        if (root.path_pair_id != pair or not root.is_dir or root.name_lossy or root.scan_incomplete
                or root.has_staging_collision or event.root_scan_outcomes_by_pair != {pair: {root.name: (True, True)}}
                or not _valid_outcome(event.root_scan_outcomes_by_pair[pair][root.name])
                or self.child_refresh_token(*key) != (event.generation, event.child_refresh_token)):
            return False
        entries = self.__move_invalidations_by_root[key]
        if any(captured > event.generation or datetime_strictly_after(event.scan_started_at, completed) is not True
               for captured, _, completed in entries.values()):
            return False
        source = self._source(pair)
        scan = source.scan
        assert scan is not None
        if scan.failed:
            # A sibling observed the Stage directory before this placement
            # removed it. A fresh read may prove only the committed children.
            original = source.committed[root.name]
            for token in entries:
                path = tuple(self.__completed_children[token].split("/")[1:])
                staged, _ = resolve_scan_path(original, path)
                final, _ = resolve_scan_path(root, path)
                if (staged is None or not staged.is_staging or staged.has_staging_collision
                        or staged.status_sidecar_ready or final is None or final.status_sidecar_ready
                        or not matches_portable_final_identity(staged, final)):
                    return False
        else:
            previous = scan.refreshes.get(root.name)
            original = previous.original if previous is not None else scan.files[root.name]
        scan.refreshes[root.name] = DirectoryRefresh(original, root, event.scan_started_at)
        for token, (captured, _, completed) in entries.items():
            self.__completed_children.pop(token, None)
            self.__record_move_root_lifecycle(key, "released", captured, completed_at=completed, event=event,
                                              scan_started_after_completion=True, root_present=True,
                                              root_final_complete=True, root_staging_complete=True)
        del self.__move_invalidations_by_root[key]
        return True

    def has_pending_root_move(self, pair_id: Optional[str], root_name: str, token: int) -> bool:
        entry = self.__move_invalidations_by_root.get((pair_id, root_name), {}).get(token)
        return entry is not None and entry[1] == "pending"

    def committed_root_move(self, pair_id: str, root_name: str, token: int) -> tuple[int, datetime] | None:
        entries = self.__move_invalidations_by_root.get((pair_id, root_name), {})
        entry = entries.get(token)
        if len(entries) == 1 and entry is not None and entry[1] == "committed" and entry[2] is not None:
            return entry[0], entry[2]
        return None

    def partial_move_generation(self, pair_id: str, root_name: str, move: tuple[int, datetime]) -> int | None:
        """A newer, fully observed Final root may precede the rest of the pair."""
        if self.has_root_move_invalidation(pair_id, root_name) or self._source(pair_id).coverage != "partial":
            return None
        generation, session = self.__generation(pair_id), self.__session_token
        if session is None or generation is None or generation < move[0]:
            return None
        scan = self._source(pair_id).scan
        if generation == move[0] and (scan is None or root_name not in scan.refreshes):
            return None
        observed = self.current_root_scan_source_with_started_at(pair_id, root_name, session, generation)
        if observed is None or datetime_strictly_after(observed[1], move[1]) is not True:
            return None
        root = observed[0]
        return generation if root.is_dir and not root.is_staging else None

    def awaits_folder_scan(self, pair_id: PairId, root_name: str, generation: int, token: int) -> bool:
        """A committed folder may have earlier child receipts awaiting the same scan.

        This qualifies a display hold only. Physical operations still require
        the single committed move checked by awaits_post_move_scan.
        """
        entries = self.__move_invalidations_by_root.get((pair_id, root_name), {})
        move = entries.get(token)
        if (move is None or move[:2] != (generation, "committed") or move[2] is None
                or token in self.__completed_children):
            return False
        for other, (captured, state, completed) in entries.items():
            if other == token:
                continue
            if (other > token or captured > generation or state != "committed" or completed is None
                    or other not in self.__completed_children or datetime_strictly_after(completed, move[2]) is not False):
                return False
        return True

    def awaits_post_move_scan(
        self, pair_id: Optional[str], root_name: str, generation: int, token: int,
        completed_at: Optional[datetime] = None, *, allow_released: bool = False,
    ) -> bool:
        """Check the sole committed fence, optionally after its scan release."""
        entries = self.__move_invalidations_by_root.get((pair_id, root_name), {})
        if not entries:
            return allow_released
        entry = entries.get(token)
        return (len(entries) == 1 and entry is not None and entry[:2] == (generation, "committed")
                and entry[2] is not None and (completed_at is None or entry[2] == completed_at))

    def release_absent_move(self, pair: PairId, name: str, generation: int, token: int, completed: datetime) -> None:
        """Only release the exact committed move superseded by a current namespace."""
        if self.awaits_post_move_scan(pair, name, generation, token, completed):
            del self.__move_invalidations_by_root[pair, name]
            self.__completed_children.pop(token, None)
            self.__record_move_root_lifecycle(
                (pair, name), "released", generation, completed_at=completed,
                scan_started_after_completion=True, root_present=False,
            )

    def __confirmed_delete_generation(self, pair_id: Optional[str], root_name: str) -> Optional[int]:
        invalidations = self.__move_invalidations_by_root.get((pair_id, root_name))
        if invalidations:
            for generation, status, _ in invalidations.values():
                if status == "confirmed_delete":
                    return generation
        return None

    def begin_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, generation: int,
    ) -> Optional[int]:
        """Register one physical-move attempt against its captured generation."""
        if not isinstance(root_name, str) or not root_name or not isinstance(generation, int):
            return None
        self.__next_move_invalidation_token += 1
        token = self.__next_move_invalidation_token
        key = (path_pair_id, root_name)
        self._source(path_pair_id).regular.pop(root_name, None)
        self.inventory.pair(path_pair_id).revision += 1
        self.__move_invalidations_by_root.setdefault(key, {})[token] = (generation, "pending", None)
        self.__record_move_root_lifecycle(key, "created", generation)
        return token

    def pre_move_fallback(
            self, pair: PairId, current: SystemFile, session: str, generation: int, token: int,
    ) -> SystemFile | None:
        """Return the committed root a protected full snapshot can restore."""
        name = current.name
        if (self.side != "local" or not session or session != self.__session_token
                or not self.refreshing(pair) or self.access_denied(pair, name)
                or self.__generation(pair) != generation
                or self.__move_invalidations_by_root.get((pair, name)) != {token: (generation, "pending", None)}):
            return None
        source = self._source(pair)
        if (source.authority.get(name) is not current or source.scan.files.get(name) is not current
                or current.path_pair_id != pair):
            return None
        previous = source.committed.get(name)
        if previous is not None and previous.name == name and previous.path_pair_id == pair:
            return previous
        return None

    def finish_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, token: int, mutated: bool,
            completed_at: Optional[datetime] = None, *, child_path: str | None = None,
    ) -> None:
        """Commit a mutated move or cancel only its exact no-mutation attempt."""
        key = (path_pair_id, root_name)
        entries = self.__move_invalidations_by_root.get(key)
        if entries is None or token not in entries:
            return
        self.inventory.pair(path_pair_id).revision += 1
        generation, _, _ = entries[token]
        if mutated:
            entries[token] = (
                generation, "committed", completed_at if isinstance(completed_at, datetime) else None,
            )
            if child_path is not None:
                self.bind_completed_child(path_pair_id, root_name, token, child_path)
            self.__record_move_root_lifecycle(
                key, "committed", generation,
                completed_at=completed_at if isinstance(completed_at, datetime) else None,
            )
        else:
            entries.pop(token, None)
            self.__completed_children.pop(token, None)
            self.__record_move_root_lifecycle(key, "cancelled", generation)
            if not entries:
                self.__move_invalidations_by_root.pop(key, None)

    def bind_completed_child(self, pair: PairId, root: str, token: int, path: str) -> None:
        entry = self.__move_invalidations_by_root.get((pair, root), {}).get(token)
        if entry is not None and entry[1] == "committed" and entry[2] is not None and path.startswith(root + "/"):
            self.__completed_children[token] = path

    def _settle_scoped_moves(self, survey: PartialInventory, event: ScannerResult, protected: set[str]) -> None:
        """Clear only a completed leaf whose fresh, unambiguous Final entry was observed."""
        for name in tuple(protected):
            key = survey.pair, name
            entries = self.__move_invalidations_by_root.get(key)
            if not entries:
                continue
            for token, (generation, status, completed) in list(entries.items()):
                path = self.__completed_children.get(token)
                if (not path or status != "committed" or event.generation <= generation
                        or datetime_strictly_after(event.scan_started_at, completed) is not True):
                    continue
                proof = survey.observe(path)
                row = proof.entry if proof is not None else None
                if row is None or row.is_dir or row.is_staging or row.has_staging_collision or row.status_sidecar_ready:
                    continue
                del entries[token]
                del self.__completed_children[token]
                self.__record_move_root_lifecycle(
                    key, "released", generation, completed_at=completed, event=event,
                    scan_started_after_completion=True, root_present=True,
                )
            if not entries:
                del self.__move_invalidations_by_root[key]
                protected.remove(name)

    def confirm_local_deletion(
            self, path_pair_id: Optional[str], root_name: str,
            relative_path_segments: tuple[str, ...], generation: int, session_token: str,
    ) -> bool:
        """Prune accepted local roots and fence their pre-delete scan source."""
        if not isinstance(root_name, str) or not root_name or type(generation) is not int or \
                generation < 0 or not isinstance(session_token, str) or not session_token or \
                any(not isinstance(segment, str) or not segment or segment in (".", "..")
                    for segment in relative_path_segments):
            return False
        self.set_session_token(session_token)
        key = (path_pair_id, root_name)
        self._source(path_pair_id).regular.pop(root_name, None)
        entries = self.__move_invalidations_by_root.setdefault(key, {})
        for token, (captured_generation, status, _) in entries.items():
            if status == "confirmed_delete":
                entries[token] = (max(captured_generation, generation), status, None)
                break
        else:
            self.__next_move_invalidation_token += 1
            entries[self.__next_move_invalidation_token] = (generation, "confirmed_delete", None)

        self.prune_confirmed_local_deletion(path_pair_id, root_name, relative_path_segments)
        return True

    def prune_confirmed_local_deletion(
            self, path_pair_id: Optional[str], root_name: str,
            relative_path_segments: tuple[str, ...],
    ) -> None:
        """Prune existing local scan snapshots without adding a fence."""
        if not isinstance(root_name, str) or not root_name or \
                any(not isinstance(segment, str) or not segment or segment in (".", "..")
                    for segment in relative_path_segments):
            return

        def prune_root(files: dict[str, SystemFile]) -> None:
            root = files.get(root_name)
            if root is None:
                return
            updated = root.without_confirmed_path(relative_path_segments)
            if updated is None:
                files.pop(root_name, None)
            else:
                files[root_name] = updated

        pair = self.inventory.pair(path_pair_id)
        pair.revision += 1
        source = pair.side(self.side)
        prune_root(source.committed)
        if source.last_partial is not None:
            source.last_partial = dict(source.last_partial)
            prune_root(source.last_partial)
        if source.scan is not None:
            prune_root(source.scan.files)
        prune_root(source.authority)
        source.fingerprints.pop(root_name, None)
        self.__last_touched_keys.add((path_pair_id, root_name))

    @staticmethod
    def __pair_for_file(file: SystemFile, result: ScannerResult) -> Optional[str]:
        if isinstance(file.path_pair_id, str) or file.path_pair_id is None:
            return file.path_pair_id
        ids = list(result.scanned_path_pair_ids)
        return ids[0] if len(ids) == 1 else None

    @staticmethod
    def __legacy_result_as_progress_snapshot(event: ScannerResult) -> Optional[ScannerResult]:
        """Make legacy evidence explicit when it shares a progressive drain."""
        failed = bool(event.failed)
        selected_ids = set(event.scanned_path_pair_ids)
        unknown_ids = set(event.unknown_path_pair_ids)
        if not selected_ids:
            # Explicit unknown evidence is more precise than the legacy
            # empty-scan fallback.  In particular, do not broaden a failed
            # targeted scan from pair B to every configured scope later.
            if unknown_ids:
                selected_ids = set(unknown_ids)
            elif bool(getattr(event, "is_targeted_scan", False)) and not failed:
                return None
            else:
                selected_ids = {None}
        if failed and not unknown_ids:
            unknown_ids = set(selected_ids)
        return ScannerResult(
            event.timestamp,
            event.files,
            event.malformed_status_only_file_ids,
            event.managed_extract_file_ids,
            selected_ids,
            failed=failed,
            error_message=event.error_message,
            generation=event.generation,
            is_progress=True,
            root_names=event.root_names,
            completed_path_pair_ids=set() if failed else set(selected_ids),
            is_scan_final=not failed,
            unknown_path_pair_ids=unknown_ids,
            session_token=event.session_token,
            is_full_snapshot=not failed,
            full_snapshot_path_pair_ids=set() if failed else set(selected_ids),
            is_targeted_scan=event.is_targeted_scan,
            recoverable_failure_path_pair_ids=set(
                getattr(event, "recoverable_failure_path_pair_ids", set()) or set()
            ),
            terminal_failure_path_pair_ids=getattr(
                event, "terminal_failure_path_pair_ids", None,
            ),
            local_access_denied_pairs=event.local_access_denied_pairs.intersection(selected_ids),
            root_scan_outcomes_by_pair=getattr(event, "root_scan_outcomes_by_pair", None),
            scan_started_at=getattr(event, "scan_started_at", None),
            failure_origin=getattr(event, "failure_origin", None),
        )

    @staticmethod
    def __is_authoritative_completion(event: ScannerResult, pair_id: Optional[str]) -> bool:
        """Return whether one event can replace a pair's committed authority."""
        return (
            not event.failed
            and bool(getattr(event, "is_full_snapshot", False))
            and pair_id in set(getattr(event, "full_snapshot_path_pair_ids", set()))
            and pair_id in event.completed_path_pair_ids
            and pair_id not in event.unknown_path_pair_ids
        )

    def __generation(self, pair_id: Optional[str]) -> Optional[int]:
        scan = self._source(pair_id).scan
        return scan.generation if scan is not None else None

    def __authoritative_completed_pair_ids_after(
            self, events: Sequence[ScannerResult],
    ) -> set[str]:
        """Mirror accepted completion state for anonymous-failure resolution.

        This deliberately shares the event-loop admission predicate.  A newer
        generation or accepted failure revokes an earlier completion before
        anonymous evidence is attributed.
        """
        generation_by_pair: dict[str, int] = {}
        completed: set[str] = set()
        for event in events:
            generation = int(getattr(event, "generation", 0))
            for pair_id in set(event.scanned_path_pair_ids).union(event.completed_path_pair_ids):
                if not isinstance(pair_id, str):
                    continue
                previous_generation = generation_by_pair.get(pair_id)
                if previous_generation is None:
                    previous_generation = self.__generation(pair_id) or 0
                if generation < previous_generation:
                    continue
                if generation > previous_generation:
                    generation_by_pair[pair_id] = generation
                    completed.discard(pair_id)
                if event.failed:
                    completed.discard(pair_id)
                elif self.__is_authoritative_completion(event, pair_id):
                    completed.add(pair_id)
        return completed

    @staticmethod
    def __unchanged_marker_maps(
            event: ScannerResult,
    ) -> list[tuple[Optional[str], dict[str, str]]]:
        """Return marker maps without exporting any of their identities."""
        by_pair = getattr(event, "unchanged_root_fingerprints_by_pair", None)
        if isinstance(by_pair, dict) and by_pair:
            return [
                (pair_id, value)
                for pair_id, value in by_pair.items()
                if isinstance(value, dict)
            ]
        markers = getattr(event, "unchanged_root_fingerprints", None)
        if not isinstance(markers, dict) or not markers:
            return []
        pair_ids = getattr(event, "scanned_path_pair_ids", set())
        pair_ids = set(pair_ids) if isinstance(pair_ids, set) else set()
        pair_id = next(iter(pair_ids)) if len(pair_ids) == 1 else None
        return [(pair_id, markers)]

    def __scan_marker_generation_relation(
            self, generation: object, reference_generations: Optional[Sequence[int]],
    ) -> str:
        if type(generation) is not int or not reference_generations:
            return "unknown"
        relations = {
            "older" if generation < reference else
            "same" if generation == reference else
            "newer"
            for reference in reference_generations
            if type(reference) is int
        }
        if len(relations) != 1:
            return "mixed" if relations else "unknown"
        return next(iter(relations))

    @staticmethod
    def __matches_retained_marker(
            name: object, fingerprint: object, committed: Mapping[str, SystemFile], fingerprints: Mapping[str, str],
    ) -> bool:
        return isinstance(name, str) and isinstance(fingerprint, str) and name in committed and \
            fingerprints.get(name) == fingerprint

    def __build_scan_marker_trace(
            self, events: Sequence[ScannerResult], session_reset: bool,
    ) -> tuple[dict[str, object], ...]:
        """Build only bounded, fixed-enum marker provenance while tracing is on."""
        reference_generations = tuple(scan.generation for scan in self.__scans.values())
        accepted_hint_count = _bounded_scan_marker_count(sum(
            len(fingerprints)
            for fingerprints in self.accepted_root_fingerprints().values()
            if isinstance(fingerprints, dict)
        ))
        accepted_hint_present = accepted_hint_count > 0
        traces: list[dict[str, object]] = []
        for event in events:
            marker_maps = self.__unchanged_marker_maps(event)
            marker_count = _bounded_scan_marker_count(sum(
                len(markers) for _, markers in marker_maps
            ))
            if marker_count < 1:
                continue
            incoming_session = getattr(event, "session_token", None)
            accumulator_session = self.__session_token
            if isinstance(accumulator_session, str) and isinstance(incoming_session, str):
                session_relation = "same" if accumulator_session == incoming_session else "different"
            elif isinstance(accumulator_session, str):
                session_relation = "incoming_missing"
            elif isinstance(incoming_session, str):
                session_relation = "accumulator_unbound"
            else:
                session_relation = "both_missing"

            mismatch_count = 0
            if session_relation == "same":
                for pair_id, markers in marker_maps:
                    committed = self._source(pair_id).committed
                    fingerprints = self._source(pair_id).fingerprints
                    for name, fingerprint in markers.items():
                        if not self.__matches_retained_marker(name, fingerprint, committed, fingerprints):
                            mismatch_count += 1
            elif session_relation != "same":
                # A marker from another scanner session was rejected by the
                # admission filter; it is not evidence of a digest mismatch.
                mismatch_count = 0

            generation_relation = self.__scan_marker_generation_relation(
                getattr(event, "generation", None), reference_generations,
            )
            generation_class = {
                "older": "stale",
                "same": "current",
                "newer": "future",
                "mixed": "mixed",
                "unknown": "unknown",
            }[generation_relation]
            applied_after_reset = bool(session_reset and session_relation == "same")
            outcome = (
                "stale_session_rejected" if session_relation != "same" else
                "digest_mismatch" if mismatch_count else
                "marker_accepted"
            )
            traces.append({
                "schema": _SCAN_MARKER_TRACE_SCHEMA,
                # Do not use ``session`` in public field names: trace
                # sanitization correctly treats it as credential-shaped and
                # would hide this safe, already-digested provenance. These
                # names remain bounded state, never raw process identity.
                "stream_binding": session_relation,
                "accumulator_stream_digest": trace_session_digest(accumulator_session),
                "incoming_stream_digest": trace_session_digest(incoming_session),
                "generation_relation": generation_relation,
                "generation_class": generation_class,
                "accepted_hint_present": accepted_hint_present,
                "accepted_hint_count": accepted_hint_count,
                "marker_count": marker_count,
                "mismatch_count": _bounded_scan_marker_count(mismatch_count),
                "marker_after_rebind": applied_after_reset,
                "outcome": outcome,
            })
        return tuple(traces)

    def scan_marker_trace(self) -> tuple[dict[str, object], ...]:
        """Return the most recent gated marker provenance for the scan boundary."""
        return tuple(dict(details) for details in self.__last_scan_marker_trace)

    def root_shape_trace(self) -> dict[str, int]:
        """Return bounded admission/protection counts from the latest gated apply."""
        return dict(self.__last_root_shape_trace or {})


    def apply(
            self,
            events: Sequence[ScannerResult],
            configured_path_pair_ids: Optional[set[str]] = None,
            *,
            scoped_result: bool = False,
            scan_marker_trace_enabled: bool = False,
            scan_marker_session_reset: bool = False,
            root_shape_trace_enabled: bool = False,
            terminal_observer: Optional[Callable[..., object]] = None,
            authoritative_pair_observer: Optional[Callable[[Optional[str], object, set[str]], None]] = None,
    ) -> Optional[ScannerResult]:
        self.__last_touched_keys = set()
        self.__last_committed_changed_keys.clear()
        self.__last_final_comparison_proven_pairs = set()
        self.__last_scan_marker_trace = ()
        self.__last_root_shape_trace = None
        root_shape_trace = self._shape_trace(len(events)) if root_shape_trace_enabled else None
        accepted, progressive = self._admit_session(
            events, scan_marker_trace_enabled, scan_marker_session_reset, root_shape_trace, terminal_observer,
        )
        if not accepted:
            self.__last_root_shape_trace = root_shape_trace
            return None
        drain = _Drain(
            {key for key in configured_path_pair_ids or () if type(key) is str},
            self.__authoritative_completed_pair_ids_after(accepted),
            {key for key in self.__incomplete_pairs if isinstance(key, str)},
        )
        for event in accepted:
            self._apply_event(event, drain, root_shape_trace, terminal_observer, authoritative_pair_observer)
        return self._finish_drain(drain, accepted, progressive, scoped_result, root_shape_trace)

    @staticmethod
    def _shape_trace(count: int) -> dict[str, int]:
        return {
            "incoming_event_count": count,
            "admitted_event_count": 0,
            "full_snapshot_event_count": 0,
            "stale_rejected_event_count": 0,
            "protected_root_count": 0,
            "working_root_count_pre_full_snapshot_clear": 0,
            "working_root_count_post_full_snapshot_clear": 0,
            "committed_root_count": 0,
            "visible_root_count": 0,
        }

    def _admit_session(
            self, events: Sequence[ScannerResult], scan_marker_trace_enabled: bool, scan_marker_session_reset: bool,
            root_shape_trace: dict[str, int] | None, terminal_observer: Callable[..., object] | None,
    ) -> tuple[list[ScannerResult], bool]:
        if not events:
            return [], False
        if self.__session_token is None:
            session_token = next(
                (getattr(event, "session_token", None) for event in events
                 if isinstance(getattr(event, "session_token", None), str)),
                None,
            )
            self.set_session_token(session_token)
        if scan_marker_trace_enabled:
            # Build provenance before session admission can discard a stale
            # handoff row, but after the current process session is bound so
            # the relation describes the authority that rejected the row.
            with suppress(Exception):
                self.__last_scan_marker_trace = self.__build_scan_marker_trace(events, scan_marker_session_reset)
        admitted: list[ScannerResult] = []
        progressive = False
        for event in events:
            if self.__session_token is not None and event.session_token != self.__session_token:
                if terminal_observer is not None:
                    with suppress(Exception):
                        terminal_observer(event, None, "session_rejected", None)
                continue
            if bounded_generation(event.generation) is None:
                continue
            normalized = event if event.is_progress else self.__legacy_result_as_progress_snapshot(event)
            if normalized is not None:
                admitted.append(normalized)
                progressive |= event.is_progress
        if root_shape_trace is not None:
            root_shape_trace["admitted_event_count"] = len(admitted)
            root_shape_trace["full_snapshot_event_count"] = sum(event.is_full_snapshot for event in admitted)
        return admitted, progressive

    def _apply_event(
            self, event: ScannerResult, drain: _Drain, root_shape_trace: dict[str, int] | None,
            terminal_observer: Callable[..., object] | None,
            authoritative_pair_observer: Callable[[PairId, object, set[str]], None] | None,
    ) -> None:
        raw_ids = set(event.scanned_path_pair_ids)
        if event.failed:
            raw_ids.update(event.unknown_path_pair_ids)
            raw_ids.update(
                getattr(event, "recoverable_failure_path_pair_ids", set()) or set()
            )
        ids = self.__resolve_failure_path_pair_ids(
            raw_ids, drain.configured_ids, drain.explicitly_completed_ids, drain.incomplete_before_drain,
        )
        if not ids:
            ids.add(None)
        roots: dict[PairId, list[SystemFile]] = {}
        for file in event.files:
            key = self.__pair_for_file(file, event)
            if key is None and len(ids) == 1:
                key = next(iter(ids))
            if key in ids:
                roots.setdefault(key, []).append(file)
        if event.files and not roots and not event.failed:
            # A wholly foreign payload cannot establish absence in the declared scope.
            return
        stale = False
        for pair_id in ids:
            # The traversal receipt survives a dropped progress chunk.
            traversal = event.partial.get(pair_id) if event.failed else None
            observation = _Observation(
                event, pair_id, traversal.roots if traversal is not None else roots.get(pair_id, []),
                event.is_full_snapshot and pair_id in event.full_snapshot_path_pair_ids,
                self.__is_authoritative_completion(event, pair_id),
            )
            if self._superseded(observation):
                stale = True
                if terminal_observer is not None:
                    with suppress(Exception):
                        terminal_observer(event, pair_id, "stale_rejected", set())
                continue
            if event.child_refresh_token is not None:
                if not self._accept_child_refresh(observation):
                    continue
            else:
                scan = self._source(pair_id).scan
                if scan is not None and scan.generation == event.generation and scan.refreshes:
                    # Inline Local reuses its exact initial object in later pair and
                    # aggregate snapshots. Never replace a different observation.
                    rows = [updated.current if (updated := scan.refreshes.get(row.name)) is not None
                            and updated.original is row else row for row in observation.roots]
                    observation = _Observation(event, pair_id, rows, observation.full, observation.authoritative)
            self._apply_pair(observation, ids, drain, root_shape_trace, terminal_observer, authoritative_pair_observer)
        if stale:
            if root_shape_trace is not None:
                root_shape_trace["stale_rejected_event_count"] += 1
        else:
            drain.malformed.extend(event.malformed_status_only_file_ids)
            drain.managed.extend(event.managed_extract_file_ids)

    def _superseded(self, observation: _Observation) -> bool:
        source = self._source(observation.pair)
        if source.scan is None:
            return False
        generation = observation.event.generation
        if generation == source.scan.generation and source.scan.partial is not None:
            # A terminal partial census seals the generation, including against late success.
            return True
        return generation < source.scan.generation or (
            generation == source.scan.generation and source.coverage == "complete"
            and not observation.event.failed and not observation.authoritative
        )

    def _apply_pair(
            self, observation: _Observation, ids: set[PairId], drain: _Drain,
            root_shape_trace: dict[str, int] | None, terminal_observer: Callable[..., object] | None,
            authoritative_pair_observer: Callable[[PairId, object, set[str]], None] | None,
    ) -> None:
        event, pair_id = observation.event, observation.pair
        generation = event.generation
        pair = self.inventory.pair(pair_id)
        source = pair.side(self.side)
        scan = source.scan
        protected = self._protected_roots(observation)
        if root_shape_trace is not None:
            root_shape_trace["protected_root_count"] += len(protected)
        if terminal_observer is not None:
            with suppress(Exception):
                terminal_observer(event, pair_id, "admitted", set(protected))
        if authoritative_pair_observer is not None and observation.authoritative:
            authoritative_pair_observer(pair_id, event.scan_started_at, protected)
        pair.revision += 1
        if scan is None or generation > scan.generation:
            previous = source.committed
            scan = source.begin(generation)
            drain.failed_local_namespaces.pop(pair_id, None)
            drain.full_snapshot_completed.discard(pair_id)
            drain.completed.discard(pair_id)
            self.__root_scan_outcomes_by_pair.pop(pair_id, None)
            if root_shape_trace is not None:
                drain.diagnostic_root_outcomes[pair_id] = {}
            drain.diagnostic_root_outcomes_omitted.discard(pair_id)
            for root_name in protected:
                previous_file = previous.get(root_name)
                if previous_file is not None:
                    source.authority[root_name] = previous_file
        drain.touched.add(pair_id)
        drain.newest_generation = max(drain.newest_generation, generation)
        if not event.failed and observation.roots:
            self.__session_has_progressive_evidence = True
        with suppress(Exception):
            self._observe_outcomes(observation, ids, drain, root_shape_trace is not None)
        self._admit_outcomes(observation, protected)
        if event.failed:
            self._fail_pair(observation, ids, drain, source, scan, protected)
        else:
            self._apply_roots(observation, drain, source, scan, protected, root_shape_trace)

    def _observe_outcomes(self, observation: _Observation, ids: set[PairId], drain: _Drain,
                          root_shape_trace_enabled: bool) -> None:
        event, pair_id = observation.event, observation.pair
        generation = event.generation
        event_diagnostic_outcomes = event.root_scan_outcomes_by_pair.get(pair_id) if root_shape_trace_enabled else None
        if event_diagnostic_outcomes:
            bounded_outcomes = drain.diagnostic_root_outcomes.setdefault(pair_id, {})
            for root_name, outcome in event_diagnostic_outcomes.items():
                if type(root_name) is not str or not root_name or not _valid_outcome(outcome):
                    continue
                file_id = ModelFile.build_file_id(root_name, pair_id)
                retained_outcome_count = sum(
                    len(outcomes) for outcomes in drain.diagnostic_root_outcomes.values()
                )
                if file_id not in bounded_outcomes and \
                        retained_outcome_count >= _SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT:
                    drain.diagnostic_root_outcomes_omitted.add(pair_id)
                    continue
                bounded_outcomes[file_id] = outcome
        if event.failed:
            origin = event.failure_origin
            raw_failure_ids = event.recoverable_failure_path_pair_ids | (event.terminal_failure_path_pair_ids or set())
            if origin is not None and len(ids) == 1 and pair_id in raw_failure_ids and \
                    type(getattr(event, "session_token", None)) is str and \
                    getattr(event, "session_token", None) == self.__session_token:
                drain.failure_origin_candidates.append((pair_id, generation, dict(origin)))

    def _admit_outcomes(self, observation: _Observation, protected: set[str]) -> None:
        event, pair_id = observation.event, observation.pair
        generation = event.generation
        pair_outcomes = event.root_scan_outcomes_by_pair.get(pair_id)
        if pair_outcomes:
            current_generation, current_outcomes = self.__root_scan_outcomes_by_pair.get(
                pair_id, (generation, {}),
            )
            if current_generation != generation:
                current_outcomes = {}
            event_roots = {file.name: file for file in observation.roots}
            scan = self._source(pair_id).scan
            for root_name, role_outcomes in pair_outcomes.items():
                if type(root_name) is not str or root_name not in event_roots or not _valid_outcome(role_outcomes):
                    continue
                scan_started_at = getattr(event, "scan_started_at", None)
                refresh = scan.refreshes.get(root_name) if scan is not None else None
                # A move fence keeps the earlier inventory in place. Keep
                # traversal coverage, but never date those retained bytes
                # with a scan whose root will be skipped by _admit_roots.
                if root_name in protected:
                    scan_started_at = None
                elif refresh is not None and event_roots[root_name] is refresh.current:
                    scan_started_at = refresh.started
                current_outcomes[root_name] = (
                    role_outcomes, scan_started_at if isinstance(scan_started_at, datetime) else None,
                )
                self.__last_touched_keys.add((pair_id, root_name))
            self.__root_scan_outcomes_by_pair[pair_id] = (generation, current_outcomes)

    def _fail_pair(self, observation: _Observation, ids: set[PairId], drain: _Drain, source: SourceFacts,
                   scan: Generation, protected_root_names: set[str]) -> None:
        event, pair_id = observation.event, observation.pair
        generation = event.generation
        drain.failed_local_namespaces.pop(pair_id, None)
        if event.is_scan_final and not event.is_full_snapshot and \
                pair_id in event.scanned_path_pair_ids and pair_id in event.unknown_path_pair_ids and \
                pair_id in event.recoverable_failure_path_pair_ids and \
                isinstance(self.__session_token, str) and type(event.generation) is int and generation > 0:
            namespace = event.failed_local_namespace_by_pair.get(pair_id)
            if isinstance(namespace, frozenset):
                drain.failed_local_namespaces[pair_id] = LocalNamespace(generation, namespace, event.scan_started_at)
        if ids == {None} and not drain.configured_ids:
            # Legacy pre-manifest transport failures have no
            # concrete scope.  Retain inventory but force fresh
            # full-root hints for every existing pair.
            for inventory_pair in self.inventory.pairs.values():
                inventory_pair.side(self.side).fingerprints.clear()
        traversal = event.partial.get(pair_id)
        if traversal is not None and traversal.roots is not observation.roots:
            traversal = traversal._replace(roots=observation.roots)
        if traversal is not None and traversal.unchanged:
            hints = traversal.unchanged
            if self.side != "remote" or not all(
                    self.__matches_retained_marker(name, digest, source.committed, source.fingerprints)
                    for name, digest in hints.items()):
                traversal = None
            else:
                traversal = traversal._replace(roots=traversal.roots + [source.committed[name] for name in hints])
        # Any recoverable failed generation may have been caused
        # by a malformed/unsupported hinted stream before marker
        # evidence reached this accumulator. Preserve committed
        # tree authority, but force the next scan to send full
        # roots by dropping only this pair's derived hints.
        source.fail()
        scan.vanished_stage = None
        if (self.side == "local" and event.producer == "local" and pair_id
                and event.is_scan_final and not event.is_full_snapshot and event.is_targeted_scan
                and event.unknown_path_pair_ids == event.recoverable_failure_path_pair_ids == {pair_id}
                and not event.local_access_denied_pairs and traversal is None):
            scan.vanished_stage = event.vanished_stage.get(pair_id)
        drain.completed.discard(pair_id)
        for root_name in protected_root_names:
            previous_file = self._source(pair_id).committed.get(root_name)
            if previous_file is not None:
                source.authority[root_name] = previous_file
        working = scan.files
        root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
        if root_evidence is not None and root_evidence[0] == generation:
            for root_name, outcome_and_start in root_evidence[1].items():
                if outcome_and_start[0] == (True, True) and root_name in working:
                    source.authority[root_name] = working[root_name]
        if (traversal is not None and event.is_scan_final and not event.is_full_snapshot
                and pair_id in event.scanned_path_pair_ids and pair_id in event.unknown_path_pair_ids
                and pair_id in event.recoverable_failure_path_pair_ids and generation > 0
                and isinstance(self.__session_token, str) and self.__session_token
                and (self.side == "remote" or pair_id in drain.failed_local_namespaces)):
            previous = source.last_partial if source.last_partial is not None else source.committed
            if self.side == "local" and protected_root_names and self.__completed_children:
                observed = PartialInventory.admit(
                    pair_id, self.side, (self.__session_token, generation), traversal.gaps,
                    traversal.roots, traversal.namespace, {}, set(),
                )
                if observed is not None:
                    self._settle_scoped_moves(observed, event, protected_root_names)
            survey = PartialInventory.admit(
                pair_id, self.side, (self.__session_token, generation), traversal.gaps,
                traversal.roots, traversal.namespace, previous, protected_root_names, event.scan_started_at,
                count_readable=pair_id in event.local_access_denied_pairs,
            )
            if survey is not None:
                scan.partial = survey
                source.last_partial = survey.roots
                self.__session_has_progressive_evidence = True
                for name, row in survey.roots.items():
                    if name not in protected_root_names and not survey.gaps.overlaps((name,)):
                        source.authority[name] = row
        drain.failed = True
        event_recoverable_ids = self.__resolve_failure_path_pair_ids(
            set(getattr(
                event, "recoverable_failure_path_pair_ids", set(),
            ) or set()),
            drain.configured_ids,
            drain.explicitly_completed_ids,
            drain.incomplete_before_drain,
        ).intersection(ids)
        if pair_id in event_recoverable_ids:
            drain.recoverable.add(pair_id)
        else:
            drain.terminal.add(pair_id)
        if pair_id in event.local_access_denied_pairs:
            self.__local_denial_generations[pair_id] = generation
        drain.error_message = event.error_message

    def _apply_roots(self, observation: _Observation, drain: _Drain, source: SourceFacts, scan: Generation,
                     protected_root_names: set[str], root_shape_trace: dict[str, int] | None) -> None:
        event, pair_id = observation.event, observation.pair
        full_snapshot = observation.full
        working = scan.files
        previous_committed = source.committed
        previous_fingerprints = source.fingerprints
        retained_fingerprints: dict[str, str] = {}
        comparison_proven = source.committed_once
        if full_snapshot:
            # The final aggregate is lossless even when intermediate
            # queue events were dropped. Rebuild this pair from it;
            # failed generations never carry this flag.
            if root_shape_trace is not None:
                # The effective working set is committed roots plus this generation's overlay.
                root_shape_trace["working_root_count_pre_full_snapshot_clear"] += (
                    len(previous_committed) + sum(name not in previous_committed for name in working)
                )
            working.clear()
            for root_name in protected_root_names:
                previous_file = previous_committed.get(root_name)
                if previous_file is not None:
                    working[root_name] = previous_file
                    source.authority[root_name] = previous_file
            if root_shape_trace is not None:
                root_shape_trace["working_root_count_post_full_snapshot_clear"] += len(working)
        unchanged_by_pair = getattr(event, "unchanged_root_fingerprints_by_pair", {})
        unchanged_fingerprints = (
            unchanged_by_pair.get(pair_id, {}) if isinstance(unchanged_by_pair, dict)
            else getattr(event, "unchanged_root_fingerprints", {})
        )
        if full_snapshot and isinstance(unchanged_fingerprints, dict):
            invalid_marker = False
            for name, fingerprint in unchanged_fingerprints.items():
                if not self.__matches_retained_marker(
                        name, fingerprint, previous_committed, previous_fingerprints,
                ):
                    invalid_marker = True
                    continue
                working[name] = previous_committed[name]
                retained_fingerprints[name] = fingerprint
                source.authority[name] = previous_committed[name]
            if invalid_marker:
                # A marker without model-owned matching authority is
                # never evidence of presence. Keep the last committed
                # model and clear only this pair's derived transport
                # hints so the next scan must return full roots. A
                # successful full snapshot derives fresh hints again.
                source.fail()
                drain.completed.discard(pair_id)
                drain.failed = True
                drain.terminal.add(pair_id)
                drain.error_message = "Remote unchanged-root fingerprint did not match committed authority"
                return
        self._admit_roots(observation, source, working, protected_root_names)
        if not observation.authoritative:
            return
        drain.full_snapshot_completed.add(pair_id)
        drain.failed_local_namespaces.pop(pair_id, None)
        for name in working:
            source.authority.setdefault(name, None)
        changed_names = source.commit(working)
        # Ownership moves to committed. Future progress is a fresh overlay, including
        # when the same generation sends its aggregate after the per-pair snapshot.
        scan.files = {}
        committed_changes = {(pair_id, name) for name in changed_names}
        self.__last_touched_keys.update(committed_changes)
        self.__last_committed_changed_keys.update(committed_changes)
        if self.__retain_remote_fingerprints:
            source.fingerprints = {
                name: (
                    retained_fingerprints[name]
                    if name in retained_fingerprints and file is previous_committed.get(name)
                    else stream_root_fingerprint(file)
                )
                for name, file in working.items()
            }
        if comparison_proven:
            self.__last_final_comparison_proven_pairs.add(pair_id)
        drain.completed.add(pair_id)
        self.__recoverable_incomplete_pairs.discard(pair_id)
        self.__local_denial_generations.pop(pair_id, None)
        self._release_moves(observation)

    def _admit_roots(self, observation: _Observation, source: SourceFacts,
                     working: dict[str, SystemFile], protected_root_names: set[str]) -> None:
        event, pair_id, pair_files = observation.event, observation.pair, observation.roots
        generation, full_snapshot = event.generation, observation.full
        previous_committed, previous_fingerprints = source.committed, source.fingerprints
        pair_outcomes = event.root_scan_outcomes_by_pair.get(pair_id)
        observed_pair = event.regular_root_observed_at_by_pair.get(pair_id, {})
        for file in pair_files:
            if file.name in protected_root_names:
                continue
            previous_file = (
                previous_committed.get(file.name)
                if full_snapshot else source.visible(file.name)
            )
            changed = previous_file != file
            # A different folder can cause a whole pair to be republished.
            # Keep the accepted Remote directory for an identical tree so
            # existing Queue guards stay bound. Local proof is scan-specific.
            if (not changed and self.__retain_remote_fingerprints and file.is_dir and previous_file is not None
                    and previous_file is previous_committed.get(file.name)
                    and file.name in previous_fingerprints):
                file = previous_file
            working[file.name] = file
            # This event's outcome and time belong only to this admitted
            # object. Protected or earlier-generation objects never inherit it.
            root_key = (pair_id, file.name)
            source.regular.pop(file.name, None)
            observed_at = observed_pair.get(file.name)
            if isinstance(file, SystemFile) and not file.is_dir and not event.failed and \
                    isinstance(pair_outcomes, dict) and pair_outcomes.get(file.name) == (True, True) and \
                    isinstance(observed_at, datetime) and isinstance(self.__session_token, str) and \
                    not self.__move_invalidations_by_root.get(root_key):
                source.regular[file.name] = (
                    file, self.__session_token, generation, observed_at,
                )
            root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
            root_outcome_and_start = root_evidence[1].get(file.name) if root_evidence is not None and \
                root_evidence[0] == generation else None
            if root_evidence is not None and root_outcome_and_start is not None and \
                    (pair_outcomes is None or file.name not in pair_outcomes):
                root_evidence[1][file.name] = (root_outcome_and_start[0], None)
                root_outcome_and_start = root_evidence[1][file.name]
            if root_outcome_and_start is None or root_outcome_and_start[0] == (True, True):
                source.authority[file.name] = file
            else:
                source.authority.pop(file.name, None)
            # A new progressive generation starts from committed
            # authority.  An unchanged periodic chunk must refresh
            # that standing source without re-rendering its root.
            if changed:
                self.__last_touched_keys.add((pair_id, file.name))

    def _release_moves(self, observation: _Observation) -> None:
        if not self.__move_invalidations_by_root:
            return
        event, pair_id = observation.event, observation.pair
        pair_outcomes = event.root_scan_outcomes_by_pair.get(pair_id)
        started_at = event.scan_started_at
        event_root_objects = {file.name: file for file in observation.roots}
        for key, entries in list(self.__move_invalidations_by_root.items()):
            if key[0] != pair_id:
                continue
            for token, (captured_generation, status, completed_at) in list(entries.items()):
                if status == "committed" and observation.supersedes_move(captured_generation, completed_at):
                    entries.pop(token, None)
                    self.__completed_children.pop(token, None)
                    if self.__fence_diagnostics_enabled():
                        root = event_root_objects.get(key[1])
                        outcome = pair_outcomes.get(key[1]) if isinstance(pair_outcomes, dict) else None
                        started_after_move = None
                        started_after_move = datetime_strictly_after(started_at, completed_at)
                        self.__record_move_root_lifecycle(
                            key, "released", captured_generation,
                            completed_at=completed_at, event=event,
                            scan_started_after_completion=started_after_move,
                            root_present=isinstance(root, SystemFile),
                            root_final_complete=(
                                outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2
                                and type(outcome[0]) is bool else None
                            ),
                            root_staging_complete=(
                                outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2
                                and type(outcome[1]) is bool else None
                            ),
                        )
            if not entries:
                self.__move_invalidations_by_root.pop(key, None)

    def _protected_roots(self, observation: _Observation) -> set[str]:
        if not self.__move_invalidations_by_root:
            return set()
        event, pair_id = observation.event, observation.pair
        generation, started_at = event.generation, event.scan_started_at
        pair_outcomes = event.root_scan_outcomes_by_pair.get(pair_id)
        healthy_post_move_snapshot = observation.authoritative
        event_root_objects = {file.name: file for file in observation.roots}
        event_root_names = event_root_objects.keys()
        entries_for_pair = [
            (key, entries) for key, entries in self.__move_invalidations_by_root.items()
            if key[0] == pair_id
        ]
        for key, entries in entries_for_pair:
            root_name = key[1]
            for token, (captured_generation, status, completed_at) in list(entries.items()):
                if status != "confirmed_delete" or generation <= captured_generation:
                    continue
                has_current_root = pair_outcomes is not None and \
                    pair_outcomes.get(root_name) == (True, True) and root_name in event_root_names
                if has_current_root or healthy_post_move_snapshot:
                    entries.pop(token, None)
                    self.__completed_children.pop(token, None)
                    self.__record_fence_disposition(
                        key, captured_generation,
                        "current_root" if has_current_root else "healthy_full_snapshot", event,
                    )
            # A complete exact-root result can supersede a committed
            # move fence even when another pair or the whole scan has
            # not completed. Keep the established full-snapshot path
            # below unchanged, and fail closed when move/scan timing
            # or source identity is unavailable.
            outcome = pair_outcomes.get(root_name) if pair_outcomes is not None else None
            if (not healthy_post_move_snapshot and not event.failed
                    and _valid_outcome(outcome) and outcome == (True, True)):
                root = event_root_objects.get(root_name)
                if isinstance(root, SystemFile) and root.name == root_name and \
                        self.__pair_for_file(root, event) == pair_id:
                    for token, (captured_generation, status, completed_at) in list(entries.items()):
                        if status != "committed" or generation <= captured_generation or \
                                not isinstance(completed_at, datetime):
                            continue
                        started_after_move = datetime_strictly_after(started_at, completed_at)
                        if started_after_move is True:
                            entries.pop(token, None)
                            self.__completed_children.pop(token, None)
                            self.__record_move_root_lifecycle(
                                key, "released", captured_generation,
                                completed_at=completed_at, event=event,
                                scan_started_after_completion=True,
                                root_present=True, root_final_complete=True,
                                root_staging_complete=True,
                            )
            if not entries:
                self.__move_invalidations_by_root.pop(key, None)
        protected_root_names: set[str] = set()
        for (invalid_pair_id, root_name), entries in self.__move_invalidations_by_root.items():
            if invalid_pair_id != pair_id:
                continue
            protected_entry = next((
                entry for entry in entries.values()
                if entry[1] != "committed" or not observation.supersedes_move(entry[0], entry[2])
            ), None)
            is_protected = protected_entry is not None
            if is_protected:
                protected_root_names.add(root_name)
            if self.__fence_diagnostics_enabled():
                self._observe_protection(observation, root_name, event_root_objects.get(root_name),
                                         protected_entry or next(iter(entries.values()), None), is_protected)
        for protected_name in protected_root_names:
            self._source(pair_id).regular.pop(protected_name, None)
        return protected_root_names

    def _observe_protection(
            self, observation: _Observation, root_name: str, root: SystemFile | None,
            entry: tuple[int, str, datetime | None] | None, is_protected: bool,
    ) -> None:
        if entry is None:
            return
        event, pair_id = observation.event, observation.pair
        generation, started_at = event.generation, event.scan_started_at
        pair_outcomes = event.root_scan_outcomes_by_pair.get(pair_id)
        healthy_post_move_snapshot = observation.authoritative
        with suppress(Exception):
            captured_generation, status, completed_at = entry
            if status == "confirmed_delete":
                protection_reason = "confirmed_delete"
            elif status == "pending":
                protection_reason = "move_pending"
            elif generation <= captured_generation:
                protection_reason = "pre_move_generation"
            elif not healthy_post_move_snapshot:
                protection_reason = "scan_incomplete"
            elif is_protected:
                protection_reason = "scan_start_not_after_completion"
            else:
                protection_reason = "healthy_full_snapshot"
            outcome = pair_outcomes.get(root_name) if isinstance(pair_outcomes, dict) else None
            self.__record_move_root_lifecycle(
                (pair_id, root_name), "protected" if is_protected else "evaluated",
                captured_generation,
                completed_at=completed_at if isinstance(completed_at, datetime) else None,
                event=event,
                scan_started_after_completion=datetime_strictly_after(started_at, completed_at),
                root_present=isinstance(root, SystemFile),
                root_final_complete=(
                    outcome[0] if isinstance(outcome, tuple) and len(outcome) == 2
                    and type(outcome[0]) is bool else None
                ),
                root_staging_complete=(
                    outcome[1] if isinstance(outcome, tuple) and len(outcome) == 2
                    and type(outcome[1]) is bool else None
                ),
                protection_reason=protection_reason,
                root_protected=is_protected,
            )

    def _finish_drain(
            self, drain: _Drain, accepted: list[ScannerResult], had_progress_event: bool,
            scoped_result: bool, root_shape_trace: dict[str, int] | None,
    ) -> ScannerResult | None:
        latest = accepted[-1]
        if not drain.touched and not drain.failed and not drain.completed:
            if root_shape_trace is not None:
                root_shape_trace["committed_root_count"] = sum(
                    len(files) for files in self.__committed_by_pair.values()
                )
                root_shape_trace["visible_root_count"] = root_shape_trace["committed_root_count"]
                self.__last_root_shape_trace = root_shape_trace
            return None
        # The updater resolves standing roots from the inventory. Only compatibility
        # consumers of direct apply() need a materialized all-pair result every tick.
        if scoped_result and had_progress_event:
            visible = self.snapshot_for_pairs(drain.completed)
            if drain.touched - drain.completed:
                visible.update(self.select_roots(self.__last_touched_keys)[0])
        else:
            visible = self.snapshot()
        self.__apply_drain_failure_truth(
            drain.recoverable,
            drain.terminal,
        )
        published_incomplete = set(self.__incomplete_pairs)
        if drain.configured_ids:
            published_incomplete.discard(None)
        failed_generations = {
            pair_id: scan.generation for pair_id, scan in self.__scans.items()
            if scan.failed and pair_id in published_incomplete
        }
        terminal_failure_path_pair_ids = set(failed_generations).difference(self.__recoverable_incomplete_pairs)
        aggregate_full_snapshot_path_pair_ids = drain.completed.intersection(drain.full_snapshot_completed)
        aggregate_is_full_snapshot = bool(drain.completed) and \
            not published_incomplete and not drain.failed and \
            aggregate_full_snapshot_path_pair_ids == drain.completed
        if root_shape_trace is not None:
            root_shape_trace["committed_root_count"] = sum(
                len(files) for files in self.__committed_by_pair.values()
            )
            root_shape_trace["visible_root_count"] = len(visible)
            self.__last_root_shape_trace = root_shape_trace
        result = ScannerResult(
            latest.timestamp,
            list(visible.values()),
            malformed_status_only_file_ids=sorted(set(drain.malformed)),
            managed_extract_file_ids=sorted(set(drain.managed)),
            scanned_path_pair_ids=drain.completed,
            # A multi-pair scan may complete healthy pairs while another pair
            # fails.  Publish the healthy incremental view and reserve the
            # failed flag for an all-unknown update so callers do not discard
            # unrelated progress.
            failed=drain.failed and not drain.completed,
            # Retain retry evidence through ordinary later progress until a
            # full completion or terminal failure resolves that same pair.
            recoverable_failure_path_pair_ids=(
                self.__recoverable_incomplete_pairs.intersection(published_incomplete)
            ),
            terminal_failure_path_pair_ids=terminal_failure_path_pair_ids,
            local_access_denied_pairs={
                pair for pair, generation in failed_generations.items()
                if self.__local_denial_generations.get(pair) == generation
            },
            error_message=drain.error_message,
            generation=drain.newest_generation,
            # The aggregate is the result consumed by ModelUpdater's
            # authority-token recorder. Preserve the process session fence
            # across aggregation so a real scoped scan can be acknowledged.
            session_token=self.__session_token,
            # Legacy snapshots are aggregated internally but must retain
            # their source publication mode so a normal full scan cannot
            # permanently opt the controller into progressive joint mode.
            is_progress=had_progress_event,
            completed_path_pair_ids=drain.completed,
            unknown_path_pair_ids=published_incomplete,
            is_scan_final=bool(drain.completed) and not published_incomplete and not drain.failed,
            is_full_snapshot=aggregate_is_full_snapshot,
            full_snapshot_path_pair_ids=(
                aggregate_full_snapshot_path_pair_ids if aggregate_is_full_snapshot else set()
            ),
            is_targeted_scan=any(
                bool(getattr(event, "is_targeted_scan", False)) for event in accepted
            ),
        )
        result.change = InventoryChange(
            tuple((key, self.inventory.pairs[key].revision) for key in drain.touched),
            frozenset(self.__last_touched_keys), frozenset(self.__last_committed_changed_keys),
        )
        self._attach_evidence(result, drain, terminal_failure_path_pair_ids, published_incomplete, failed_generations)
        return result

    def _attach_evidence(
            self, result: ScannerResult, drain: _Drain, terminal_failure_path_pair_ids: set[PairId],
            published_incomplete: set[PairId], failed_generations: dict[PairId, int],
    ) -> None:
        result.failure_origin = (drain.failure_origin_candidates[0][2]
                                 if len(drain.failure_origin_candidates) == 1 and
                                 self.__generation(drain.failure_origin_candidates[0][0]) ==
                                 drain.failure_origin_candidates[0][1] and
                                 (terminal_failure_path_pair_ids.union(
                                     self.__recoverable_incomplete_pairs.intersection(published_incomplete)
                                 ) == {drain.failure_origin_candidates[0][0]}) else None)
        # Keep a bounded current-drain diagnostic view separate from the
        # accumulator's authoritative root map and its admission rules.
        result.diagnostic_root_scan_outcomes_by_pair = drain.diagnostic_root_outcomes
        result.diagnostic_root_scan_outcomes_omitted_by_pair = drain.diagnostic_root_outcomes_omitted
        # ``generation`` is an aggregate display value for compatibility,
        # but a mixed drain may complete pairs from different generations.
        # Keep the exact authority token for each completed pair on this
        # runtime result so Queue fencing cannot advance an untouched pair.
        result._scan_authority_tokens_by_pair = {
            pair_id: (self.__session_token, generation)
            for pair_id in drain.completed
            for generation in (self.__generation(pair_id),)
            if isinstance(self.__session_token, str) and type(generation) is int
        }
        # ``failed`` and ``generation`` describe the whole drain.  Keep the
        # exact current failed generation for each pair alongside that
        # aggregate so a newer incomplete event for one pair cannot make an
        # older failure look fresh to Queue. Each scan drops its failure when
        # its own pair advances.
        result._scan_failure_tokens_by_pair = {
            path_pair_id: (self.__session_token, generation)
            for path_pair_id, generation in failed_generations.items()
            if isinstance(self.__session_token, str)
            and type(generation) is int and 0 <= generation <= 2**63 - 1
        }
        result.admitted_partial = {
            pair: survey for pair in drain.touched
            if (survey := self.partial_inventory(pair)) is not None
        }
        result.admitted_local_namespaces = {
            pair_id: proof for pair_id, proof in drain.failed_local_namespaces.items()
            if pair_id in self.__recoverable_incomplete_pairs
        }

    def snapshot(self) -> dict[tuple[Optional[str], str], SystemFile]:
        return self.snapshot_for_pairs(None)

    def snapshot_for_pairs(
            self, pair_ids: Optional[set[Optional[str]]],
    ) -> dict[tuple[Optional[str], str], SystemFile]:
        selected = self.inventory.pairs.keys() if pair_ids is None else pair_ids
        visible: dict[RootKey, SystemFile] = {}
        for pair_id in selected:
            source = self._source(pair_id)
            visible.update(((pair_id, name), file) for name, file in source.committed.items())
            if source.scan is not None and not source.scan.failed:
                visible.update(((pair_id, name), file) for name, file in source.scan.files.items())
        return visible

    def authority(self) -> dict[RootKey, SystemFile | None]:
        return self.authority_for_pairs(None)

    def authority_for_pairs(self, pair_ids: set[PairId] | None) -> dict[RootKey, SystemFile | None]:
        selected = self.inventory.pairs.keys() if pair_ids is None else pair_ids
        return {(pair_id, name): file for pair_id in selected
                for name, file in self._source(pair_id).authority.items()}

    def select_roots(self, keys: set[RootKey]) -> tuple[dict[RootKey, SystemFile], dict[RootKey, SystemFile | None]]:
        visible: dict[RootKey, SystemFile] = {}
        authority: dict[RootKey, SystemFile | None] = {}
        for key in keys:
            pair_id, name = key
            source = self._source(pair_id)
            root = source.visible(name)
            if root is not None:
                visible[key] = root
            if name in source.authority:
                authority[key] = source.authority[name]
        return visible, authority

    def standing_directory(self, root: SystemFile) -> tuple[SystemFile, bool] | None:
        """Return the healthy scan cut and whether this directory still awaits a new observation."""
        pair, name = root.path_pair_id, root.name
        source = self._source(pair)
        if (self.side != "local" or not root.is_dir or root.scan_incomplete or self.access_denied(pair, name)
                or self.has_root_move_invalidation(pair, name) or source.failure_pending):
            return None
        if source.coverage == "complete":
            observed = source.committed.get(name)
        elif self.refreshing(pair):
            if name not in source.authority:
                return (root, True) if source.committed.get(name) is root and source.visible(name) is root else None
            observed = source.authority[name]
        else:
            return None
        if (observed is not None and observed.is_dir and observed.path_pair_id == pair and observed.name == name
                and not observed.scan_incomplete and source.visible(name) is observed):
            return observed, False
        return None

    def standing_stage_checkpoint(self, checkpoint: SystemFile, verified: SystemFile) -> bool:
        """Check a Moving display only. Pair-wide command fences still apply."""
        pair, name = checkpoint.path_pair_id, checkpoint.name
        source = self._source(pair)
        if (self.side != "local" or self._incomplete_root(pair, name)
                or self.has_root_move_invalidation(pair, name)):
            return False
        if pair not in self.__local_denial_generations:
            return (not source.failure_pending and source.visible(name) is checkpoint
                    and source.authority.get(name, checkpoint) is checkpoint)

        # A partial traversal admits readable leaves individually. Its
        # committed fallback is not the source the builder used for them.
        survey = self.partial_inventory(pair)
        if survey is not None:
            admitted = survey.observe(name)
            if admitted is None or admitted.root is None or source.authority.get(name) is not admitted.root:
                return False
            if admitted.root is checkpoint:
                return True
            leaf = admitted.root
        else:
            scan = source.scan
            if (scan is None or scan.failed or source.coverage != "partial" or source.last_partial is None
                    or source.last_partial.get(name) is not checkpoint):
                return False
            if name not in source.authority:
                # Only bridge the immediate successor before it visits this leaf.
                return name not in scan.files and self.__local_denial_generations[pair] == scan.generation - 1
            observed = self.current_regular_root_observation(pair, name, self.__session_token, scan.generation)
            if observed is None or source.visible(name) is not observed[0]:
                return False
            leaf, _ = observed
        # The next scan can already have verified the full Stage while
        # the builder still holds the partial checkpoint from its predecessor.
        # The Active probe carries the pair ID without its display name.
        return (not leaf.is_dir and leaf.is_staging and not leaf.status_sidecar_ready
                and not (leaf.has_staging_collision or leaf.scan_incomplete or leaf.name_lossy)
                and (verified.path_pair_id, verified.name) == (pair, name)
                and leaf.size == verified.size and leaf.mtime_ns == verified.mtime_ns
                and leaf.timestamp_created is not None and leaf.timestamp_created == verified.timestamp_created)

    def refreshing_final(self, pair: PairId, expected: SystemFile) -> bool:
        """A newer manifest displaced a matching Final before pair adoption."""
        source = self._source(pair)
        # A new manifest clears working roots but does not heal a failed
        # traversal. Never fall back to committed data over negative evidence.
        if (self.side != "local" or not self.refreshing(pair) or expected.is_dir
                or self._incomplete_root(pair, expected.name) or self.has_root_move_invalidation(pair, expected.name)
                or (expected.name in source.authority and source.authority[expected.name] is None)
                or type(expected.mtime_ns) is not int or expected.timestamp_created is None
                or expected.path_pair_id != pair):
            return False
        for root in (source.committed.get(expected.name), source.visible(expected.name)):
            if (root is None or root.path_pair_id != pair or root.name != expected.name
                    or root.is_dir or root.is_staging or root.has_staging_origin or root.has_staging_collision
                    or root.status_sidecar_ready or root.scan_incomplete or root.name_lossy
                    or root.size != expected.size or root.mtime_ns != expected.mtime_ns
                    or root.timestamp_created != expected.timestamp_created):
                return False
        return True

    def has_authoritative_presence(self, root: SystemFile | None) -> bool:
        """Check the exact accepted object without asserting a complete pair."""
        return root is not None and not self.has_root_move_invalidation(root.path_pair_id, root.name) and (
            self._source(root.path_pair_id).authority.get(root.name) is root
        )

    def current_root_scan_sources(self, *, max_outcomes=None):
        """Return current-session accepted roots, or unknown if bounded work is exhausted."""
        if not isinstance(self.__session_token, str):
            return {}
        sources: dict[str, tuple[SystemFile, str, int]] = {}
        if max_outcomes is not None and len(self.__root_scan_outcomes_by_pair) > max_outcomes:
            return None
        outcome_count = 0
        for pair_id, (generation, outcomes) in self.__root_scan_outcomes_by_pair.items():
            outcome_count += len(outcomes)
            if max_outcomes is not None and outcome_count > max_outcomes:
                return None
            if self.__generation(pair_id) != generation:
                continue
            authoritative_roots = self._source(pair_id).authority
            for root_name, outcome_and_start in outcomes.items():
                if self.__confirmed_delete_generation(pair_id, root_name) is not None:
                    continue
                current_root = authoritative_roots.get(root_name)
                if outcome_and_start[0] == (True, True) and isinstance(current_root, SystemFile):
                    sources[ModelFile.build_file_id(root_name, pair_id)] = (
                        current_root, self.__session_token, generation,
                    )
        return sources

    def regular_trace_inputs(
            self, pair_id: PairId, root_name: str,
    ) -> tuple[tuple[SystemFile, str, int, datetime] | None, SystemFile | None]:
        source = self._source(pair_id)
        return source.regular.get(root_name), source.authority.get(root_name)

    def current_regular_root_observation(
            self, pair_id: Optional[str], root_name: str, session: object, generation: object,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Return only a current, unfenced observation bound to its admitted object."""
        key = (pair_id, root_name)
        proof = self._source(pair_id).regular.get(root_name)
        if not isinstance(proof, tuple) or len(proof) != 4 or \
                not isinstance(session, str) or not session or type(generation) is not int or \
                session != self.__session_token or generation != self.__generation(pair_id) or \
                proof[1] != session or proof[2] != generation or self.__move_invalidations_by_root.get(key):
            return None
        root, _, _, started_at = proof
        if not isinstance(root, SystemFile) or root.is_dir or root.name != root_name or \
                root.path_pair_id != pair_id or not isinstance(started_at, datetime) or \
                self._source(pair_id).authority.get(root_name) is not root:
            return None
        return root, started_at

    def current_root_scan_source_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[datetime]:
        """Return timing only for the exact current accepted root outcome."""
        observation = self.current_root_scan_source_with_started_at(
            path_pair_id, root_name, expected_session, expected_generation,
        )
        return observation[1] if observation is not None else None

    def current_root_scan_source_with_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Read one accepted root and its true start without an inventory walk."""
        if not isinstance(root_name, str) or not root_name or \
                not isinstance(expected_session, str) or not expected_session or \
                type(expected_generation) is not int or expected_generation < 0 or \
                expected_session != self.__session_token or \
                self.__generation(path_pair_id) != expected_generation:
            return None
        evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
        if evidence is None or evidence[0] != expected_generation:
            return None
        outcome_and_start = evidence[1].get(root_name)
        if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2 or \
                outcome_and_start[0] != (True, True):
            return None
        if self.__confirmed_delete_generation(path_pair_id, root_name) is not None:
            return None
        current_root = self._source(path_pair_id).authority.get(root_name)
        started_at = outcome_and_start[1]
        if isinstance(current_root, SystemFile) and isinstance(started_at, datetime):
            return current_root, started_at
        return None

    @staticmethod
    def __record_current_root_scan_source_gate(
            diagnostic: dict[str, object], gate: str, *,
            active_generation: object = None, outcome_generation: object = None,
            root_final_complete: object = None, root_staging_complete: object = None,
            confirmed_delete_generation: object = None,
            source_root_present: object = None, source_root_matches: object = None,
    ) -> None:
        try:
            diagnostic["root_proof_gate"] = {
                "gate": gate,
                "active_generation": bounded_generation(active_generation),
                "outcome_generation": bounded_generation(outcome_generation),
                "root_final_complete": root_final_complete if type(root_final_complete) is bool else None,
                "root_staging_complete": root_staging_complete if type(root_staging_complete) is bool else None,
                "confirmed_delete_generation": bounded_generation(confirmed_delete_generation),
                "source_root_present": source_root_present if type(source_root_present) is bool else None,
                "source_root_matches": source_root_matches if type(source_root_matches) is bool else None,
            }
        except Exception:
            # Optional observation cannot change source authority.
            pass

    def progressing_local_root(self, pair: PairId, name: str) -> tuple[SystemFile, str, int] | None:
        """Only a live Local traversal may supply an early, fully visited directory."""
        if (self.side != "local" or self._source(pair).coverage != "partial"
                or self.has_root_move_invalidation(pair, name)):
            return None
        return self.current_root_scan_source_with_proof(pair, name)

    def current_root_scan_source_with_proof(
            self, path_pair_id: Optional[str], root_name: str,
    ) -> Optional[tuple[SystemFile, str, int]]:
        """Return one accepted root's exact source and pair-scoped proof token."""
        return self.__current_root_scan_source_with_proof(path_pair_id, root_name, None)

    def current_root_scan_source_with_proof_diagnostic(
            self, path_pair_id: Optional[str], root_name: str,
    ) -> tuple[Optional[tuple[SystemFile, str, int]], dict[str, object]]:
        """Return the same O(1) proof read plus bounded rejection facts."""
        diagnostic: dict[str, object] = {}
        source = self.__current_root_scan_source_with_proof(path_pair_id, root_name, diagnostic)
        try:
            gate_facts = diagnostic.get("root_proof_gate")
            if isinstance(gate_facts, dict) and (
                    gate_facts.get("source_root_present") is None
                    or gate_facts.get("source_root_matches") is None):
                root = self._source(path_pair_id).authority.get(root_name)
                present = root is not None
                matches = isinstance(root, SystemFile) and root.is_dir and root.name == root_name and \
                    root.path_pair_id == path_pair_id
                gate_facts["source_root_present"] = present
                gate_facts["source_root_matches"] = matches
        except Exception:
            # Optional source-shape observation cannot change the proof result.
            pass
        return source, diagnostic

    def __current_root_scan_source_with_proof(
            self, path_pair_id: Optional[str], root_name: str,
            diagnostic: Optional[dict[str, object]],
    ) -> Optional[tuple[SystemFile, str, int]]:
        generation = outcome_generation = delete_generation = None
        root_outcome = source_present = source_matches = None
        gate = "invalid_root"
        try:
            if not isinstance(root_name, str) or not root_name:
                return None
            generation = self.__generation(path_pair_id)
            if type(generation) is not int or generation < 0:
                gate = "no_active_generation"
                return None
            evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
            if evidence is None:
                gate = "no_current_outcome"
                return None
            outcome_generation, outcomes = evidence
            if outcome_generation != generation:
                gate = "outcome_generation_mismatch"
                return None
            outcome_and_start = outcomes.get(root_name)
            if outcome_and_start is None:
                gate = "root_outcome_missing"
                return None
            if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2:
                gate = "root_outcome_invalid"
                return None
            root_outcome = outcome_and_start[0]
            if root_outcome != (True, True):
                gate = "root_incomplete"
                return None
            delete_generation = self.__confirmed_delete_generation(path_pair_id, root_name)
            if delete_generation is not None:
                gate = "confirmed_delete"
                return None
            root = self._source(path_pair_id).authority.get(root_name)
            source_present = root is not None
            source_matches = isinstance(root, SystemFile) and root.is_dir and root.name == root_name and \
                root.path_pair_id == path_pair_id
            if not source_matches:
                gate = "source_shape" if source_present else "source_absent"
                return None
            gate = "accepted"
            return root, self.__session_token, generation
        finally:
            if diagnostic is not None:
                final_complete, staging_complete = (
                    root_outcome if type(root_outcome) is tuple and len(root_outcome) == 2 else (None, None)
                )
                self.__record_current_root_scan_source_gate(
                    diagnostic, gate, active_generation=generation, outcome_generation=outcome_generation,
                    root_final_complete=final_complete, root_staging_complete=staging_complete,
                    confirmed_delete_generation=delete_generation, source_root_present=source_present,
                    source_root_matches=source_matches,
                )

    def current_root_scan_proofs(self) -> dict[str, tuple[str, int]]:
        """Return proof tokens only for roots with accepted current source data."""
        return {
            file_id: (session_token, generation)
            for file_id, (root, session_token, generation) in self.current_root_scan_sources().items()
            if root.is_dir
        }

    def incomplete_pairs(self) -> set[Optional[str]]:
        return set(self.__incomplete_pairs)

    def refreshing(self, pair_id: PairId) -> bool:
        pair = self.inventory.pairs.get(pair_id)
        if pair is None:
            return False
        source = pair.side(self.side)
        return source.committed_once and source.coverage == "partial" and not source.failure_pending

    def pair_scan_membership(self, pair_id: str) -> tuple[bool, bool]:
        """Observe completed and incomplete membership for one pair."""
        coverage = self._source(pair_id).coverage
        return coverage == "complete", coverage in ("partial", "failed")

    def _incomplete_root(self, pair_id: PairId, path: str) -> bool:
        # A root result can be drained before the terminal traversal. Its
        # negative evidence takes effect immediately on this root alone.
        evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
        if evidence is None or evidence[0] != self.__generation(pair_id):
            return False
        outcome = evidence[1].get(path.split("/", 1)[0])
        return outcome is not None and outcome[0] != (True, True)

    def access_denied(self, pair_id: PairId, path: str) -> bool:
        return pair_id in self.__local_denial_generations or self._incomplete_root(pair_id, path)

    def queue_peer_refresh_denial(self, pair: PairId, name: str, session: str) -> str | None:
        """Only classify an existing counter. Never supply coverage or authorize a resume."""
        source = self._source(pair)
        scan = source.scan
        if (self.side != "local" or not session or session != self.__session_token
                or scan is None or scan.failed or source.coverage != "partial"
                or self.__local_denial_generations.get(pair) != scan.generation - 1
                or scan.previous_gaps is None or source.last_partial is None):
            return "access_denied"
        if scan.previous_gaps.overlaps((name,)) or self._incomplete_root(pair, name):
            return "local_gap_overlap"
        if name in source.last_partial or name in source.authority or name in scan.files:
            return "access_denied"
        return None

    def failure_pending(self, pair_id: PairId, path: str) -> bool:
        return self._source(pair_id).failure_pending or self._incomplete_root(pair_id, path)

    def partial_inventory(self, pair_id: PairId) -> PartialInventory | None:
        scan = self._source(pair_id).scan
        if (scan is not None and scan.failed and scan.partial is not None and
                scan.partial.token == (self.__session_token, scan.generation)):
            return scan.partial
        return None

    def completed_pair_token(self, pair_id: PairId) -> Optional[tuple[str, int]]:
        generation = self.__generation(pair_id)
        if (isinstance(self.__session_token, str) and type(generation) is int and generation >= 0
                and self._source(pair_id).coverage == "complete"):
            return self.__session_token, generation
        return None

    def completed_pair_root(self, pair_id: str, name: str, token: tuple[str, int]) -> SystemFile | None:
        """Return the exact retained root of a still-complete source generation."""
        if self.completed_pair_token(pair_id) != token:
            return None
        return self._source(pair_id).authority.get(name)

    def completed_pairs(self) -> set[Optional[str]]:
        return set(self.__completed_pairs)

    def final_comparison_proven_pairs(self) -> set[Optional[str]]:
        """Return final pairs compared against prior accumulator authority."""
        return set(self.__last_final_comparison_proven_pairs)

    def has_session_progressive_evidence(self) -> bool:
        """Return whether this session supplied non-empty scan evidence."""
        return self.__session_has_progressive_evidence

    def touched_keys(self) -> set[tuple[Optional[str], str]]:
        """Return only root identities changed by the most recent drain."""
        return set(self.__last_touched_keys)

    def committed_changed_keys(self) -> set[tuple[Optional[str], str]]:
        """Return changes between complete accepted snapshots in the latest drain."""
        return set(self.__last_committed_changed_keys)

    def accepted_root_source(self, pair_id: Optional[str], name: str) -> Optional[tuple[SystemFile, str]]:
        """Return the admitted full-snapshot object and its existing fingerprint."""
        if not self._source(pair_id).committed_once:
            return None
        root = self._source(pair_id).committed.get(name)
        fingerprint = self._source(pair_id).fingerprints.get(name)
        return (root, fingerprint) if root is not None and fingerprint is not None else None

    def accepted_root_fingerprints(self) -> dict[Optional[str], dict[str, str]]:
        """Return only digests derived from accepted full-snapshot roots."""
        return {key: dict(source.fingerprints) for key, pair in self.inventory.pairs.items()
                if (source := pair.side(self.side)).committed_once and source.fingerprints}

    def lifecycle_trace_counts(self) -> dict[str, int]:
        """Return bounded aggregate state for opt-in lifecycle diagnostics."""
        return {
            "accumulator_working_root_count": sum(len(scan.files) for scan in self.__scans.values()),
            "accumulator_committed_root_count": sum(
                len(files) for files in self.__committed_by_pair.values()
            ),
            "accumulator_authoritative_root_count": sum(
                len(files) for files in self.__authoritative_by_pair.values()
            ),
            "accumulator_touched_root_count": len(self.__last_touched_keys),
        }

    def lifecycle_trace_transition_token(self) -> tuple[object, ...]:
        """Compare authority transitions locally without exporting identities."""
        return (
            frozenset((pair_id, scan.generation) for pair_id, scan in self.__scans.items()),
            frozenset(self.__completed_pairs),
            frozenset(self.__incomplete_pairs),
            frozenset(self.__recoverable_incomplete_pairs),
            frozenset((scan.generation, pair_id) for pair_id, scan in self.__scans.items() if scan.failed),
        )
