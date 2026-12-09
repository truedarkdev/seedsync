# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Per-pair progressive scan evidence and inventory reconciliation."""

from __future__ import annotations

from datetime import datetime
from typing import Callable, Mapping, Optional, Sequence

from common.breadcrumb_trace import trace_session_digest
from model import ModelFile
from scan_fs import stream_root_fingerprint
from system import SystemFile

from ..model_builder import ModelBuilder
from .authority import datetime_strictly_after
from .scanner_process import ScannerResult


_SCAN_MARKER_TRACE_SCHEMA = "scan_unchanged_root_marker.v1"
_SCAN_MARKER_TRACE_COUNT_LIMIT = 4096
_SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT = 8


def _bounded_scan_marker_count(value: object) -> int:
    if type(value) is not int:
        return 0
    return max(0, min(value, _SCAN_MARKER_TRACE_COUNT_LIMIT))


class _ProgressiveScanAccumulator:
    """Reconcile manifest/root events without exposing unknown absence."""

    def __init__(self, *, retain_remote_fingerprints: bool = True) -> None:
        self.__session_token: Optional[str] = None
        self.__committed_by_pair: dict[Optional[str], dict[str, SystemFile]] = {}
        # A completed pair may be intentionally empty.  Keep that authority
        # separate from the file map so a later empty full snapshot can be
        # proven unchanged without confusing it with a fresh accumulator.
        self.__committed_pairs: set[Optional[str]] = set()
        # Only the remote transport can elide unchanged roots. Derive its
        # fingerprints from committed trees and clear them on session changes.
        # Local scans publish full roots and require no wire serialization.
        self.__retain_remote_fingerprints = retain_remote_fingerprints
        self.__committed_root_fingerprints: dict[Optional[str], dict[str, str]] = {}
        self.__working: dict[int, dict[Optional[str], dict[str, SystemFile]]] = {}
        self.__manifests: dict[int, dict[Optional[str], Optional[set[str]]]] = {}
        self.__active_generation: dict[Optional[str], int] = {}
        self.__failed_pairs: set[tuple[int, Optional[str]]] = set()
        self.__authoritative_by_pair: dict[Optional[str], dict[str, Optional[SystemFile]]] = {}
        # Accepted regular-root evidence binds timing to the exact admitted object.
        self.__regular_root_observations: dict[tuple[Optional[str], str], tuple[SystemFile, str, int, datetime]] = {}
        self.__root_scan_outcomes_by_pair: dict[
            Optional[str], tuple[int, dict[str, tuple[tuple[bool, bool], Optional[datetime]]]]
        ] = {}
        self.__incomplete_pairs: set[Optional[str]] = set()
        self.__recoverable_incomplete_pairs: set[Optional[str]] = set()
        self.__completed_pairs: set[Optional[str]] = set()
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys: set[tuple[Optional[str], str]] = set()
        self.__last_final_comparison_proven_pairs: set[Optional[str]] = set()
        self.__last_scan_marker_trace: tuple[dict[str, object], ...] = ()
        self.__last_root_shape_trace: Optional[dict[str, int]] = None
        self.__move_invalidations_by_root: dict[
            tuple[Optional[str], str], dict[int, tuple[int, str, Optional[datetime]]]
        ] = {}
        self.__next_move_invalidation_token = 0
        self.__fence_diagnostic_enabled: Optional[Callable[[], bool]] = None
        self.__fence_diagnostic_recorder: Optional[Callable] = None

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
            self, key, phase: str, captured_generation: int, *,
            completed_at: Optional[datetime] = None, event=None,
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
        self.__working.clear()
        self.__manifests.clear()
        self.__active_generation.clear()
        self.__committed_by_pair.clear()
        self.__committed_pairs.clear()
        self.__failed_pairs.clear()
        self.__incomplete_pairs.clear()
        self.__recoverable_incomplete_pairs.clear()
        self.__authoritative_by_pair.clear()
        self.__root_scan_outcomes_by_pair.clear()
        self.__regular_root_observations.clear()
        self.__completed_pairs.clear()
        self.__committed_root_fingerprints.clear()
        self.__session_has_progressive_evidence = False
        self.__last_touched_keys.clear()
        self.__last_final_comparison_proven_pairs.clear()
        self.__last_root_shape_trace = None
        self.__move_invalidations_by_root.clear()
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
                if path_pair_id is not None and path_pair_id not in self.__completed_pairs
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

    def begin_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, generation: int,
    ) -> Optional[int]:
        """Register one physical-move attempt against its captured generation."""
        if not isinstance(root_name, str) or not root_name or not isinstance(generation, int):
            return None
        self.__next_move_invalidation_token += 1
        token = self.__next_move_invalidation_token
        key = (path_pair_id, root_name)
        self.__regular_root_observations.pop(key, None)
        self.__move_invalidations_by_root.setdefault(key, {})[token] = (generation, "pending", None)
        self.__record_move_root_lifecycle(key, "created", generation)
        return token

    def finish_root_invalidation(
            self, path_pair_id: Optional[str], root_name: str, token: int, mutated: bool,
            completed_at: Optional[datetime] = None,
    ) -> None:
        """Commit a mutated move or cancel only its exact no-mutation attempt."""
        key = (path_pair_id, root_name)
        entries = self.__move_invalidations_by_root.get(key)
        if entries is None or token not in entries:
            return
        generation, _, _ = entries[token]
        if mutated:
            entries[token] = (
                generation, "committed", completed_at if isinstance(completed_at, datetime) else None,
            )
            self.__record_move_root_lifecycle(
                key, "committed", generation,
                completed_at=completed_at if isinstance(completed_at, datetime) else None,
            )
        else:
            entries.pop(token, None)
            self.__record_move_root_lifecycle(key, "cancelled", generation)
            if not entries:
                self.__move_invalidations_by_root.pop(key, None)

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
        self.__regular_root_observations.pop(key, None)
        entries = self.__move_invalidations_by_root.setdefault(key, {})
        for token, (captured_generation, status, _) in entries.items():
            if status == "confirmed_delete":
                entries[token] = (max(captured_generation, generation), status, None)
                break
        else:
            self.__next_move_invalidation_token += 1
            entries[self.__next_move_invalidation_token] = (generation, "confirmed_delete", None)

        self.__committed_by_pair.setdefault(path_pair_id, {})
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
            updated = ModelBuilder.prune_confirmed_local_deletion(
                root, relative_path_segments,
            )
            if updated is None:
                files.pop(root_name, None)
            else:
                files[root_name] = updated

        committed = self.__committed_by_pair.get(path_pair_id)
        if committed is not None:
            prune_root(committed)
        for generation_files in self.__working.values():
            pair_files = generation_files.get(path_pair_id)
            if pair_files is not None:
                prune_root(pair_files)
        authoritative = self.__authoritative_by_pair.get(path_pair_id)
        if authoritative is not None:
            prune_root(authoritative)
        fingerprints = self.__committed_root_fingerprints.get(path_pair_id)
        if fingerprints is not None:
            fingerprints.pop(root_name, None)
            if not fingerprints:
                self.__committed_root_fingerprints.pop(path_pair_id, None)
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

    def __authoritative_completed_pair_ids_after(
            self, events: Sequence[ScannerResult],
    ) -> set[str]:
        """Mirror accepted completion state for anonymous-failure resolution.

        This deliberately shares the event-loop admission predicate.  A newer
        generation or accepted failure revokes an earlier completion before
        anonymous evidence is attributed.
        """
        generation_by_pair = dict(self.__active_generation)
        completed: set[str] = set()
        for event in events:
            generation = int(getattr(event, "generation", 0))
            for pair_id in set(event.scanned_path_pair_ids).union(event.completed_path_pair_ids):
                if not isinstance(pair_id, str):
                    continue
                previous_generation = generation_by_pair.get(pair_id, -1)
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
        reference_generations = tuple(self.__active_generation.values())
        accepted_hint_count = _bounded_scan_marker_count(sum(
            len(fingerprints)
            for fingerprints in self.__committed_root_fingerprints.values()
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
                    committed = self.__committed_by_pair.get(pair_id, {})
                    fingerprints = self.__committed_root_fingerprints.get(pair_id, {})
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
            scan_marker_trace_enabled: bool = False,
            scan_marker_session_reset: bool = False,
            root_shape_trace_enabled: bool = False,
            terminal_observer: Optional[Callable] = None,
            publication_observer: Optional[Callable] = None,
    ) -> Optional[ScannerResult]:
        self.__last_touched_keys = set()
        self.__last_final_comparison_proven_pairs = set()
        self.__last_scan_marker_trace = ()
        root_shape_trace: Optional[dict[str, int]] = None
        if root_shape_trace_enabled:
            root_shape_trace = {
                "incoming_event_count": len(events),
                "admitted_event_count": 0,
                "full_snapshot_event_count": 0,
                "stale_rejected_event_count": 0,
                "protected_root_count": 0,
                "working_root_count_pre_full_snapshot_clear": 0,
                "working_root_count_post_full_snapshot_clear": 0,
                "committed_root_count": 0,
                "visible_root_count": 0,
            }
        self.__last_root_shape_trace = None
        if not events:
            return None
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
            self.__last_scan_marker_trace = self.__build_scan_marker_trace(
                events, scan_marker_session_reset,
            )
        if self.__session_token is not None:
            if terminal_observer is not None:
                for event in events:
                    if getattr(event, "session_token", None) != self.__session_token:
                        try:
                            terminal_observer(event, None, "session_rejected", None)
                        except Exception:
                            pass
            events = [
                event for event in events
                if getattr(event, "session_token", None) == self.__session_token
            ]
            if root_shape_trace is not None:
                root_shape_trace["admitted_event_count"] = len(events)
            if not events:
                self.__last_root_shape_trace = root_shape_trace
                return None
        elif root_shape_trace is not None:
            root_shape_trace["admitted_event_count"] = len(events)
        # Generations are owned by path pair, not by an entire queue drain.
        # A targeted refresh of A can validly overtake a queued full snapshot
        # for untouched B; the per-pair comparison inside the event loop
        # rejects only evidence superseded for that same pair.
        accepted = list(events)
        newest_generation = max((int(getattr(event, "generation", 0)) for event in accepted), default=0)
        if not accepted:
            self.__last_root_shape_trace = root_shape_trace
            return None
        had_progress_event = any(getattr(event, "is_progress", False) for event in accepted)
        accepted = [
            event if event.is_progress else self.__legacy_result_as_progress_snapshot(event)
            for event in accepted
        ]
        accepted = [event for event in accepted if event is not None]
        if not accepted:
            self.__last_root_shape_trace = root_shape_trace
            return None
        if root_shape_trace is not None:
            root_shape_trace["full_snapshot_event_count"] = sum(
                bool(getattr(event, "is_full_snapshot", False)) for event in accepted
            )
        configured_ids = {
            pair_id for pair_id in (configured_path_pair_ids or set())
            if isinstance(pair_id, str)
        }
        explicitly_completed_ids = self.__authoritative_completed_pair_ids_after(accepted)
        incomplete_before_drain = {
            pair_id for pair_id in self.__incomplete_pairs if isinstance(pair_id, str)
        }
        if any(
            not event.failed and bool(event.files)
            for event in accepted
        ):
            self.__session_has_progressive_evidence = True
        latest = accepted[-1]
        malformed: list[str] = []
        managed: list[str] = []
        failed = False
        full_snapshot_completed: set[Optional[str]] = set()
        drain_recoverable_path_pair_ids: set[Optional[str]] = set()
        drain_terminal_path_pair_ids: set[Optional[str]] = set()
        error_message: Optional[str] = None
        completed: set[Optional[str]] = set()
        touched: set[Optional[str]] = set()
        diagnostic_root_outcomes: dict[Optional[str], dict[str, tuple[bool, bool]]] = {}
        diagnostic_root_outcomes_omitted: set[Optional[str]] = set()
        failure_origin_candidates: list[tuple[Optional[str], int, dict[str, object]]] = []
        failed_local_namespaces: dict[Optional[str], tuple[int, frozenset[str]]] = {}
        for event in accepted:
            event_stale_rejected = False
            malformed.extend(event.malformed_status_only_file_ids)
            managed.extend(event.managed_extract_file_ids)
            generation = int(getattr(event, "generation", 0))
            raw_ids = set(event.scanned_path_pair_ids)
            if event.failed:
                raw_ids.update(event.unknown_path_pair_ids)
                raw_ids.update(
                    getattr(event, "recoverable_failure_path_pair_ids", set()) or set()
                )
            ids = self.__resolve_failure_path_pair_ids(
                raw_ids, configured_ids, explicitly_completed_ids, incomplete_before_drain,
            )
            if not ids:
                ids = {None}
            for pair_id in ids:
                full_snapshot_ids = set(getattr(event, "full_snapshot_path_pair_ids", set()))
                full_snapshot = bool(getattr(event, "is_full_snapshot", False)) \
                    and pair_id in full_snapshot_ids
                healthy_post_move_snapshot = self.__is_authoritative_completion(event, pair_id)
                started_at = getattr(event, "scan_started_at", None)

                def full_scan_supersedes_move(captured_generation: int, completed_at: Optional[datetime]) -> bool:
                    # The next scanner generation can start while a move is still copying.
                    return healthy_post_move_snapshot and generation > captured_generation and (
                        completed_at is None or datetime_strictly_after(started_at, completed_at) is True
                    )

                previous_generation = self.__active_generation.get(pair_id, -1)
                event_outcomes = getattr(event, "root_scan_outcomes_by_pair", {})
                pair_outcomes = event_outcomes.get(pair_id) if isinstance(event_outcomes, dict) else None
                event_root_names = set()
                event_root_objects = {}
                for file in event.files:
                    if self.__pair_for_file(file, event) != pair_id:
                        continue
                    event_root_names.add(file.name)
                    if isinstance(file, SystemFile) and isinstance(file.name, str):
                        event_root_objects[file.name] = file
                entries_for_pair = [
                    (key, entries) for key, entries in self.__move_invalidations_by_root.items()
                    if key[0] == pair_id
                ]
                for key, entries in entries_for_pair:
                    root_name = key[1]
                    for token, (captured_generation, status, completed_at) in list(entries.items()):
                        if status != "confirmed_delete" or generation <= captured_generation or \
                                generation < previous_generation:
                            continue
                        has_current_root = isinstance(pair_outcomes, dict) and \
                            pair_outcomes.get(root_name) == (True, True) and \
                            root_name in event_root_names
                        if has_current_root or healthy_post_move_snapshot:
                            entries.pop(token, None)
                            self.__record_fence_disposition(
                                key, captured_generation,
                                "current_root" if has_current_root else "healthy_full_snapshot", event,
                            )
                    # A complete exact-root result can supersede a committed
                    # move fence even when another pair or the whole scan has
                    # not completed. Keep the established full-snapshot path
                    # below unchanged, and fail closed when move/scan timing
                    # or source identity is unavailable.
                    if not healthy_post_move_snapshot and not event.failed and \
                            generation >= previous_generation and isinstance(pair_outcomes, dict) and \
                            isinstance(pair_outcomes.get(root_name), tuple) and \
                            len(pair_outcomes[root_name]) == 2 and \
                            pair_outcomes[root_name][0] is True and pair_outcomes[root_name][1] is True:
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
                                    self.__record_move_root_lifecycle(
                                        key, "released", captured_generation,
                                        completed_at=completed_at, event=event,
                                        scan_started_after_completion=True,
                                        root_present=True, root_final_complete=True,
                                        root_staging_complete=True,
                                    )
                    if not entries:
                        self.__move_invalidations_by_root.pop(key, None)
                protected_root_names = set()
                for (invalid_pair_id, root_name), entries in self.__move_invalidations_by_root.items():
                    if invalid_pair_id != pair_id:
                        continue
                    protected_entry = next((
                        entry for entry in entries.values()
                        if entry[1] != "committed" or not full_scan_supersedes_move(entry[0], entry[2])
                    ), None)
                    is_protected = protected_entry is not None
                    if is_protected:
                        protected_root_names.add(root_name)
                    if self.__fence_diagnostics_enabled():
                        try:
                            diagnostic_entry = protected_entry or next(iter(entries.values()), None)
                            if diagnostic_entry is not None:
                                captured_generation, status, completed_at = diagnostic_entry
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
                                root = event_root_objects.get(root_name)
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
                        except Exception:
                            pass
                for protected_name in protected_root_names:
                    self.__regular_root_observations.pop((pair_id, protected_name), None)
                if root_shape_trace is not None:
                    root_shape_trace["protected_root_count"] += len(protected_root_names)
                if generation < previous_generation:
                    event_stale_rejected = True
                    if terminal_observer is not None:
                        try:
                            terminal_observer(event, pair_id, "stale_rejected", protected_root_names)
                        except Exception:
                            pass
                    continue
                if terminal_observer is not None:
                    try:
                        terminal_observer(event, pair_id, "admitted", protected_root_names)
                    except Exception:
                        pass
                if publication_observer is not None:
                    publication_observer(event, pair_id, protected_root_names)
                if generation > previous_generation:
                    self.__active_generation[pair_id] = generation
                    failed_local_namespaces.pop(pair_id, None)
                    full_snapshot_completed.discard(pair_id)
                    self.__incomplete_pairs.add(pair_id)
                    self.__completed_pairs.discard(pair_id)
                    completed.discard(pair_id)
                    for old_generation in list(self.__working):
                        if old_generation < generation:
                            self.__working[old_generation].pop(pair_id, None)
                            self.__manifests.get(old_generation, {}).pop(pair_id, None)
                            self.__failed_pairs.discard((old_generation, pair_id))
                            if not self.__working[old_generation]:
                                self.__working.pop(old_generation, None)
                            if not self.__manifests.get(old_generation):
                                self.__manifests.pop(old_generation, None)
                    previous = dict(self.__committed_by_pair.get(pair_id, {}))
                    self.__working.setdefault(generation, {})[pair_id] = previous
                    self.__manifests.setdefault(generation, {})[pair_id] = None
                    self.__failed_pairs.discard((generation, pair_id))
                    self.__authoritative_by_pair.pop(pair_id, None)
                    self.__root_scan_outcomes_by_pair.pop(pair_id, None)
                    self.__regular_root_observations = {
                        key: proof for key, proof in self.__regular_root_observations.items() if key[0] != pair_id
                    }
                    if root_shape_trace_enabled:
                        diagnostic_root_outcomes[pair_id] = {}
                    diagnostic_root_outcomes_omitted.discard(pair_id)
                    for root_name in protected_root_names:
                        previous_file = previous.get(root_name)
                        if previous_file is not None:
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                touched.add(pair_id)
                raw_diagnostic_outcomes = getattr(event, "root_scan_outcomes_by_pair", {}) \
                    if root_shape_trace_enabled else {}
                event_diagnostic_outcomes = raw_diagnostic_outcomes.get(pair_id) \
                    if isinstance(raw_diagnostic_outcomes, dict) else None
                if isinstance(event_diagnostic_outcomes, dict):
                    bounded_outcomes = diagnostic_root_outcomes.setdefault(pair_id, {})
                    for root_name, outcome in event_diagnostic_outcomes.items():
                        if not isinstance(root_name, str) or not root_name or \
                                not isinstance(outcome, tuple) or len(outcome) != 2 or \
                                any(type(value) is not bool for value in outcome):
                            continue
                        file_id = ModelFile.build_file_id(root_name, pair_id)
                        retained_outcome_count = sum(
                            len(outcomes) for outcomes in diagnostic_root_outcomes.values()
                        )
                        if file_id not in bounded_outcomes and \
                                retained_outcome_count >= _SELECTED_ROOT_OUTCOME_DIAGNOSTIC_LIMIT:
                            diagnostic_root_outcomes_omitted.add(pair_id)
                            continue
                        bounded_outcomes[file_id] = outcome
                if event.failed:
                    origin = getattr(event, "failure_origin", None)
                    raw_failure_ids = set(getattr(event, "recoverable_failure_path_pair_ids", set()) or set())
                    raw_failure_ids.update(getattr(event, "terminal_failure_path_pair_ids", set()) or set())
                    if isinstance(origin, dict) and len(ids) == 1 and pair_id in raw_failure_ids and \
                            type(getattr(event, "session_token", None)) is str and \
                            getattr(event, "session_token", None) == self.__session_token:
                        failure_origin_candidates.append((pair_id, generation, dict(origin)))
                outcome_maps = getattr(event, "root_scan_outcomes_by_pair", {})
                pair_outcomes = outcome_maps.get(pair_id) if isinstance(outcome_maps, dict) else None
                if isinstance(pair_outcomes, dict) and pair_outcomes:
                    current_generation, current_outcomes = self.__root_scan_outcomes_by_pair.get(
                        pair_id, (generation, {}),
                    )
                    if current_generation != generation:
                        current_outcomes = {}
                    event_root_names = {
                        file.name for file in event.files
                        if self.__pair_for_file(file, event) == pair_id
                    }
                    for root_name, role_outcomes in pair_outcomes.items():
                        if not isinstance(root_name, str) or root_name not in event_root_names or \
                                not isinstance(role_outcomes, tuple) or len(role_outcomes) != 2 or \
                                any(type(value) is not bool for value in role_outcomes):
                            continue
                        scan_started_at = getattr(event, "scan_started_at", None)
                        current_outcomes[root_name] = (
                            role_outcomes, scan_started_at if isinstance(scan_started_at, datetime) else None,
                        )
                        self.__last_touched_keys.add((pair_id, root_name))
                    self.__root_scan_outcomes_by_pair[pair_id] = (generation, current_outcomes)
                if event.failed:
                    failed_local_namespaces.pop(pair_id, None)
                    if event.is_scan_final and not event.is_full_snapshot and \
                            pair_id in event.scanned_path_pair_ids and pair_id in event.unknown_path_pair_ids and \
                            pair_id in event.recoverable_failure_path_pair_ids and \
                            isinstance(self.__session_token, str) and type(event.generation) is int and generation > 0:
                        namespace = event.failed_local_namespace_by_pair.get(pair_id)
                        if isinstance(namespace, frozenset):
                            failed_local_namespaces[pair_id] = (generation, namespace)
                    if ids == {None} and not configured_ids:
                        # Legacy pre-manifest transport failures have no
                        # concrete scope.  Retain inventory but force fresh
                        # full-root hints for every existing pair.
                        self.__committed_root_fingerprints.clear()
                    # Any recoverable failed generation may have been caused
                    # by a malformed/unsupported hinted stream before marker
                    # evidence reached this accumulator. Preserve committed
                    # tree authority, but force the next scan to send full
                    # roots by dropping only this pair's derived hints.
                    self.__committed_root_fingerprints.pop(pair_id, None)
                    self.__failed_pairs.add((generation, pair_id))
                    self.__authoritative_by_pair.pop(pair_id, None)
                    self.__completed_pairs.discard(pair_id)
                    completed.discard(pair_id)
                    for root_name in protected_root_names:
                        previous_file = self.__committed_by_pair.get(pair_id, {}).get(root_name)
                        if previous_file is not None:
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                    working = self.__working.get(generation, {}).get(pair_id, {})
                    root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
                    if root_evidence is not None and root_evidence[0] == generation:
                        for root_name, outcome_and_start in root_evidence[1].items():
                            if outcome_and_start[0] == (True, True) and root_name in working:
                                self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = working[root_name]
                    failed = True
                    event_recoverable_ids = self.__resolve_failure_path_pair_ids(
                        set(getattr(
                            event, "recoverable_failure_path_pair_ids", set(),
                        ) or set()),
                        configured_ids,
                        explicitly_completed_ids,
                        incomplete_before_drain,
                    ).intersection(ids)
                    drain_recoverable_path_pair_ids.update(event_recoverable_ids)
                    drain_terminal_path_pair_ids.update(ids - event_recoverable_ids)
                    error_message = event.error_message
                    self.__incomplete_pairs.add(pair_id)
                    continue
                working = self.__working.setdefault(generation, {}).setdefault(pair_id, {})
                previous_committed = self.__committed_by_pair.get(pair_id, {})
                previous_fingerprints = self.__committed_root_fingerprints.get(pair_id, {})
                retained_fingerprints: dict[str, str] = {}
                comparison_proven = pair_id in self.__committed_pairs
                if full_snapshot:
                    # The final aggregate is lossless even when intermediate
                    # queue events were dropped. Rebuild this pair from it;
                    # failed generations never carry this flag.
                    if root_shape_trace is not None:
                        root_shape_trace["working_root_count_pre_full_snapshot_clear"] += len(working)
                    working.clear()
                    for root_name in protected_root_names:
                        previous_file = previous_committed.get(root_name)
                        if previous_file is not None:
                            working[root_name] = previous_file
                            self.__authoritative_by_pair.setdefault(pair_id, {})[root_name] = previous_file
                    if root_shape_trace is not None:
                        root_shape_trace["working_root_count_post_full_snapshot_clear"] += len(working)
                manifest = getattr(event, "root_names", None)
                if manifest is not None:
                    self.__manifests.setdefault(generation, {})[pair_id] = set(manifest)
                    # Progress manifests are bounded/lossy transport hints.
                    # They can establish that a root is present, but must not
                    # establish that a previously committed root is absent.
                    # Only the lossless aggregate below may replace a pair.
                    if full_snapshot:
                        authoritative_pair = self.__authoritative_by_pair.setdefault(pair_id, {})
                        for name in self.__committed_by_pair.get(pair_id, {}):
                            if name in protected_root_names:
                                continue
                            if name not in manifest:
                                authoritative_pair[name] = None
                            else:
                                authoritative_pair.pop(name, None)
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
                        self.__authoritative_by_pair.setdefault(pair_id, {})[name] = previous_committed[name]
                    if invalid_marker:
                        # A marker without model-owned matching authority is
                        # never evidence of presence. Keep the last committed
                        # model and clear only this pair's derived transport
                        # hints so the next scan must return full roots. A
                        # successful full snapshot derives fresh hints again.
                        self.__committed_root_fingerprints.pop(pair_id, None)
                        self.__failed_pairs.add((generation, pair_id))
                        self.__incomplete_pairs.add(pair_id)
                        failed = True
                        drain_terminal_path_pair_ids.add(pair_id)
                        error_message = "Remote unchanged-root fingerprint did not match committed authority"
                        continue
                observed_maps = getattr(event, "regular_root_observed_at_by_pair", {})
                observed_pair = observed_maps.get(pair_id, {}) if isinstance(observed_maps, dict) else {}
                for file in event.files:
                    file_pair = self.__pair_for_file(file, event)
                    if file_pair != pair_id and len(ids) > 1:
                        continue
                    if file.name in protected_root_names:
                        continue
                    previous_file = (
                        previous_committed.get(file.name)
                        if full_snapshot else working.get(file.name)
                    )
                    working[file.name] = file
                    # This event's outcome and time belong only to this admitted
                    # object. Protected or earlier-generation objects never inherit it.
                    root_key = (pair_id, file.name)
                    self.__regular_root_observations.pop(root_key, None)
                    observed_at = observed_pair.get(file.name) if isinstance(observed_pair, dict) else None
                    if isinstance(file, SystemFile) and not file.is_dir and not event.failed and \
                            isinstance(pair_outcomes, dict) and pair_outcomes.get(file.name) == (True, True) and \
                            isinstance(observed_at, datetime) and isinstance(self.__session_token, str) and \
                            not self.__move_invalidations_by_root.get(root_key):
                        self.__regular_root_observations[root_key] = (
                            file, self.__session_token, generation, observed_at,
                        )
                    root_evidence = self.__root_scan_outcomes_by_pair.get(pair_id)
                    root_outcome_and_start = root_evidence[1].get(file.name) if root_evidence is not None and \
                        root_evidence[0] == generation else None
                    if root_outcome_and_start is not None and \
                            (not isinstance(pair_outcomes, dict) or file.name not in pair_outcomes):
                        root_evidence[1][file.name] = (root_outcome_and_start[0], None)
                        root_outcome_and_start = root_evidence[1][file.name]
                    if root_outcome_and_start is None or root_outcome_and_start[0] == (True, True):
                        self.__authoritative_by_pair.setdefault(pair_id, {})[file.name] = file
                    else:
                        self.__authoritative_by_pair.get(pair_id, {}).pop(file.name, None)
                    # A new progressive generation starts from committed
                    # authority.  An unchanged periodic chunk must refresh
                    # that standing source without re-rendering its root.
                    if previous_file != file:
                        self.__last_touched_keys.add((pair_id, file.name))
                if full_snapshot:
                    full_snapshot_completed.add(pair_id)
                    self.__manifests.setdefault(generation, {})[pair_id] = set(working)
                # A progressive completion marker can arrive after earlier
                # root batches were evicted from the bounded queue.  Do not
                # let it complete a pair or prove absence; the same scan's
                # lossless full snapshot is the authority boundary.
                if healthy_post_move_snapshot:
                    failed_local_namespaces.pop(pair_id, None)
                    manifest_names = self.__manifests.get(generation, {}).get(pair_id)
                    if manifest_names is not None:
                        for name in list(working):
                            if name not in manifest_names:
                                working.pop(name, None)
                        for name in manifest_names:
                            self.__authoritative_by_pair.setdefault(pair_id, {}).setdefault(name, None)
                    self.__last_touched_keys.update(
                        (pair_id, name)
                        for name in set(previous_committed).union(working)
                        if previous_committed.get(name) != working.get(name)
                    )
                    for name, file in working.items():
                        self.__committed_by_pair.setdefault(pair_id, {})[name] = file
                    for name in [name for name in self.__committed_by_pair.get(pair_id, {}) if name not in working]:
                        self.__committed_by_pair[pair_id].pop(name, None)
                        self.__authoritative_by_pair.get(pair_id, {}).pop(name, None)
                    if self.__retain_remote_fingerprints:
                        self.__committed_root_fingerprints[pair_id] = {
                            name: (
                                retained_fingerprints[name]
                                if name in retained_fingerprints and file is previous_committed.get(name)
                                else stream_root_fingerprint(file)
                            )
                            for name, file in working.items()
                        }
                    if comparison_proven:
                        self.__last_final_comparison_proven_pairs.add(pair_id)
                    self.__committed_pairs.add(pair_id)
                    completed.add(pair_id)
                    self.__incomplete_pairs.discard(pair_id)
                    self.__recoverable_incomplete_pairs.discard(pair_id)
                    self.__completed_pairs.add(pair_id)
                    for key, entries in list(self.__move_invalidations_by_root.items()):
                        if key[0] != pair_id:
                            continue
                        for token, (captured_generation, status, completed_at) in list(entries.items()):
                            if status == "committed" and full_scan_supersedes_move(captured_generation, completed_at):
                                entries.pop(token, None)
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

            if event_stale_rejected and root_shape_trace is not None:
                root_shape_trace["stale_rejected_event_count"] += 1

        if not touched and not failed and not completed:
            if root_shape_trace is not None:
                root_shape_trace["committed_root_count"] = sum(
                    len(files) for files in self.__committed_by_pair.values()
                )
                root_shape_trace["visible_root_count"] = root_shape_trace["committed_root_count"]
                self.__last_root_shape_trace = root_shape_trace
            return None
        visible = self.snapshot()
        self.__apply_drain_failure_truth(
            drain_recoverable_path_pair_ids,
            drain_terminal_path_pair_ids,
        )
        published_incomplete = set(self.__incomplete_pairs)
        if configured_ids:
            published_incomplete.discard(None)
        terminal_failure_path_pair_ids = {
            path_pair_id
            for generation, path_pair_id in self.__failed_pairs
            if self.__active_generation.get(path_pair_id) == generation
            and path_pair_id in published_incomplete
        }.difference(self.__recoverable_incomplete_pairs)
        aggregate_full_snapshot_path_pair_ids = completed.intersection(full_snapshot_completed)
        aggregate_is_full_snapshot = bool(completed) and \
            not published_incomplete and not failed and \
            aggregate_full_snapshot_path_pair_ids == completed
        if root_shape_trace is not None:
            root_shape_trace["committed_root_count"] = sum(
                len(files) for files in self.__committed_by_pair.values()
            )
            root_shape_trace["visible_root_count"] = len(visible)
            self.__last_root_shape_trace = root_shape_trace
        result = ScannerResult(
            latest.timestamp,
            list(visible.values()),
            malformed_status_only_file_ids=sorted(set(malformed)),
            managed_extract_file_ids=sorted(set(managed)),
            scanned_path_pair_ids=completed,
            # A multi-pair scan may complete healthy pairs while another pair
            # fails.  Publish the healthy incremental view and reserve the
            # failed flag for an all-unknown update so callers do not discard
            # unrelated progress.
            failed=failed and not completed,
            # Retain retry evidence through ordinary later progress until a
            # full completion or terminal failure resolves that same pair.
            recoverable_failure_path_pair_ids=(
                self.__recoverable_incomplete_pairs.intersection(published_incomplete)
            ),
            terminal_failure_path_pair_ids=terminal_failure_path_pair_ids,
            error_message=error_message,
            generation=newest_generation,
            # The aggregate is the result consumed by ModelUpdater's
            # authority-token recorder. Preserve the process session fence
            # across aggregation so a real scoped scan can be acknowledged.
            session_token=self.__session_token,
            # Legacy snapshots are aggregated internally but must retain
            # their source publication mode so a normal full scan cannot
            # permanently opt the controller into progressive joint mode.
            is_progress=had_progress_event,
            completed_path_pair_ids=completed,
            unknown_path_pair_ids=published_incomplete,
            is_scan_final=bool(completed) and not published_incomplete and not failed,
            is_full_snapshot=aggregate_is_full_snapshot,
            full_snapshot_path_pair_ids=(
                aggregate_full_snapshot_path_pair_ids if aggregate_is_full_snapshot else set()
            ),
            is_targeted_scan=any(
                bool(getattr(event, "is_targeted_scan", False)) for event in accepted
            ),
        )
        result.failure_origin = (failure_origin_candidates[0][2]
                                 if len(failure_origin_candidates) == 1 and
                                 self.__active_generation.get(failure_origin_candidates[0][0]) ==
                                 failure_origin_candidates[0][1] and
                                 (terminal_failure_path_pair_ids.union(
                                     self.__recoverable_incomplete_pairs.intersection(published_incomplete)
                                 ) == {failure_origin_candidates[0][0]}) else None)
        # Keep a bounded current-drain diagnostic view separate from the
        # accumulator's authoritative root map and its admission rules.
        result.diagnostic_root_scan_outcomes_by_pair = diagnostic_root_outcomes
        result.diagnostic_root_scan_outcomes_omitted_by_pair = diagnostic_root_outcomes_omitted
        # ``generation`` is an aggregate display value for compatibility,
        # but a mixed drain may complete pairs from different generations.
        # Keep the exact authority token for each completed pair on this
        # runtime result so Queue fencing cannot advance an untouched pair.
        result._scan_authority_tokens_by_pair = {
            pair_id: (self.__session_token, generation)
            for pair_id in completed
            for generation in (self.__active_generation.get(pair_id),)
            if isinstance(self.__session_token, str) and type(generation) is int
        }
        # ``failed`` and ``generation`` describe the whole drain.  Keep the
        # exact current failed generation for each pair alongside that
        # aggregate so a newer incomplete event for one pair cannot make an
        # older failure look fresh to Queue.  __failed_pairs is already
        # session-scoped and drops failures when that pair advances.
        result._scan_failure_tokens_by_pair = {
            path_pair_id: (self.__session_token, generation)
            for generation, path_pair_id in self.__failed_pairs
            if path_pair_id in published_incomplete
            and self.__active_generation.get(path_pair_id) == generation
            and isinstance(self.__session_token, str)
            and type(generation) is int and 0 <= generation <= 2**63 - 1
        }
        result._failed_local_namespaces = {
            pair_id: proof for pair_id, proof in failed_local_namespaces.items()
            if pair_id in self.__recoverable_incomplete_pairs
        }
        return result

    def snapshot(self) -> dict[tuple[Optional[str], str], SystemFile]:
        return self.snapshot_for_pairs(None)

    def snapshot_for_pairs(
            self, pair_ids: Optional[set[Optional[str]]],
    ) -> dict[tuple[Optional[str], str], SystemFile]:
        visible: dict[tuple[Optional[str], str], SystemFile] = {
            (pair_id, name): file
            for pair_id, files in self.__committed_by_pair.items()
            if pair_ids is None or pair_id in pair_ids
            for name, file in files.items()
        }
        for generation, pair_maps in self.__working.items():
            for pair_id, files in pair_maps.items():
                if pair_ids is not None and pair_id not in pair_ids:
                    continue
                if self.__active_generation.get(pair_id) != generation:
                    continue
                if (generation, pair_id) in self.__failed_pairs:
                    continue
                for name, file in files.items():
                    visible[(pair_id, name)] = file
        return visible

    def authority(self) -> dict[tuple[Optional[str], str], Optional[SystemFile]]:
        return self.authority_for_pairs(None)

    def authority_for_pairs(
            self, pair_ids: Optional[set[Optional[str]]],
    ) -> dict[tuple[Optional[str], str], Optional[SystemFile]]:
        return {
            (pair_id, name): file
            for pair_id, files in self.__authoritative_by_pair.items()
            if pair_ids is None or pair_id in pair_ids
            for name, file in files.items()
        }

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
            if self.__active_generation.get(pair_id) != generation:
                continue
            authoritative_roots = self.__authoritative_by_pair.get(pair_id, {})
            for root_name, outcome_and_start in outcomes.items():
                invalidations = self.__move_invalidations_by_root.get((pair_id, root_name), {})
                if any(status == "confirmed_delete" for _, status, _ in invalidations.values()):
                    continue
                current_root = authoritative_roots.get(root_name)
                if outcome_and_start[0] == (True, True) and isinstance(current_root, SystemFile):
                    sources[ModelFile.build_file_id(root_name, pair_id)] = (
                        current_root, self.__session_token, generation,
                    )
        return sources

    def current_regular_root_observation(
            self, pair_id: Optional[str], root_name: str, session: object, generation: object,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Return only a current, unfenced observation bound to its admitted object."""
        key = (pair_id, root_name)
        proof = self.__regular_root_observations.get(key)
        if not isinstance(proof, tuple) or len(proof) != 4 or \
                not isinstance(session, str) or not session or type(generation) is not int or \
                session != self.__session_token or generation != self.__active_generation.get(pair_id) or \
                proof[1] != session or proof[2] != generation or self.__move_invalidations_by_root.get(key):
            return None
        root, _, _, started_at = proof
        if not isinstance(root, SystemFile) or root.is_dir or root.name != root_name or \
                root.path_pair_id != pair_id or not isinstance(started_at, datetime) or \
                self.__authoritative_by_pair.get(pair_id, {}).get(root_name) is not root:
            return None
        return root, started_at

    def current_root_scan_source_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[datetime]:
        """Return timing only for the exact current accepted root outcome."""
        if not isinstance(root_name, str) or not root_name or \
                not isinstance(expected_session, str) or not expected_session or \
                type(expected_generation) is not int or expected_generation < 0 or \
                expected_session != self.__session_token or \
                self.__active_generation.get(path_pair_id) != expected_generation:
            return None
        evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
        if evidence is None or evidence[0] != expected_generation:
            return None
        outcome_and_start = evidence[1].get(root_name)
        if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2 or \
                outcome_and_start[0] != (True, True):
            return None
        if any(status == "confirmed_delete" for _, status, _ in
               self.__move_invalidations_by_root.get((path_pair_id, root_name), {}).values()):
            return None
        current_root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        started_at = outcome_and_start[1]
        return started_at if isinstance(current_root, SystemFile) and isinstance(started_at, datetime) else None

    def current_root_scan_source_with_started_at(
            self, path_pair_id: Optional[str], root_name: str,
            expected_session: str, expected_generation: int,
    ) -> Optional[tuple[SystemFile, datetime]]:
        """Read one accepted root and its true start without an inventory walk."""
        started_at = self.current_root_scan_source_started_at(
            path_pair_id, root_name, expected_session, expected_generation,
        )
        if started_at is None:
            return None
        root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        return (root, started_at) if isinstance(root, SystemFile) else None

    @staticmethod
    def __record_current_root_scan_source_gate(
            diagnostic: dict[str, object], gate: str, *,
            active_generation: object = None, outcome_generation: object = None,
            root_final_complete: object = None, root_staging_complete: object = None,
            confirmed_delete_generation: object = None,
            source_root_present: object = None, source_root_matches: object = None,
    ) -> None:
        def bounded_generation(value: object) -> Optional[int]:
            return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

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
                root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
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
        if not isinstance(root_name, str) or not root_name:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(diagnostic, "invalid_root")
            return None
        generation = self.__active_generation.get(path_pair_id)
        if type(generation) is not int or generation < 0:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(diagnostic, "no_active_generation")
            return None
        evidence = self.__root_scan_outcomes_by_pair.get(path_pair_id)
        if evidence is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "no_current_outcome", active_generation=generation,
                )
            return None
        if evidence[0] != generation:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "outcome_generation_mismatch", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        outcome_and_start = evidence[1].get(root_name)
        if outcome_and_start is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_outcome_missing", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        if not isinstance(outcome_and_start, tuple) or len(outcome_and_start) != 2:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_outcome_invalid", active_generation=generation,
                    outcome_generation=evidence[0],
                )
            return None
        final_complete = None
        staging_complete = None
        if diagnostic is not None:
            root_outcome = outcome_and_start[0]
            if isinstance(root_outcome, tuple) and len(root_outcome) == 2:
                final_complete = root_outcome[0] if type(root_outcome[0]) is bool else None
                staging_complete = root_outcome[1] if type(root_outcome[1]) is bool else None
        else:
            root_outcome = outcome_and_start[0]
        if root_outcome != (True, True):
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "root_incomplete", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                )
            return None
        if diagnostic is None:
            confirmed_delete = any(status == "confirmed_delete" for _, status, _ in
                                   self.__move_invalidations_by_root.get((path_pair_id, root_name), {}).values())
            delete_generation = None
        else:
            delete_generation = None
            confirmed_delete = False
            for captured_generation, status, _ in self.__move_invalidations_by_root.get(
                    (path_pair_id, root_name), {}).values():
                if status == "confirmed_delete":
                    confirmed_delete = True
                    delete_generation = captured_generation
                    break
        if confirmed_delete:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "confirmed_delete", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                    confirmed_delete_generation=delete_generation,
                )
            return None
        root = self.__authoritative_by_pair.get(path_pair_id, {}).get(root_name)
        if root is None:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "source_absent", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                        source_root_present=False, source_root_matches=False,
                )
            return None
        source_matches = isinstance(root, SystemFile) and root.is_dir and root.name == root_name and \
            root.path_pair_id == path_pair_id
        if not source_matches:
            if diagnostic is not None:
                self.__record_current_root_scan_source_gate(
                    diagnostic, "source_shape", active_generation=generation,
                    outcome_generation=evidence[0], root_final_complete=final_complete,
                    root_staging_complete=staging_complete,
                    source_root_present=True, source_root_matches=False,
                )
            return None
        if diagnostic is not None:
            self.__record_current_root_scan_source_gate(
                diagnostic, "accepted", active_generation=generation,
                outcome_generation=evidence[0], root_final_complete=final_complete,
                root_staging_complete=staging_complete, source_root_present=True,
                source_root_matches=True,
            )
        return root, self.__session_token, generation

    def current_root_scan_proofs(self) -> dict[str, tuple[str, int]]:
        """Return proof tokens only for roots with accepted current source data."""
        return {
            file_id: (session_token, generation)
            for file_id, (root, session_token, generation) in self.current_root_scan_sources().items()
            if root.is_dir
        }

    def incomplete_pairs(self) -> set[Optional[str]]:
        return set(self.__incomplete_pairs)

    def completed_pair_token(self, pair_id) -> Optional[tuple[str, int]]:
        generation = self.__active_generation.get(pair_id)
        if (isinstance(self.__session_token, str) and type(generation) is int and generation >= 0
                and pair_id in self.__completed_pairs and pair_id not in self.incomplete_pairs()):
            return self.__session_token, generation
        return None

    def completed_pair_root(self, pair_id: str, name: str, token: tuple[str, int]) -> SystemFile | None:
        """Return the exact retained root of a still-complete source generation."""
        if self.completed_pair_token(pair_id) != token:
            return None
        return self.__authoritative_by_pair.get(pair_id, {}).get(name)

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

    def accepted_root_source(self, pair_id: Optional[str], name: str) -> Optional[tuple[SystemFile, str]]:
        """Return the admitted full-snapshot object and its existing fingerprint."""
        if pair_id not in self.__committed_pairs:
            return None
        root = self.__committed_by_pair.get(pair_id, {}).get(name)
        fingerprint = self.__committed_root_fingerprints.get(pair_id, {}).get(name)
        return (root, fingerprint) if root is not None and fingerprint is not None else None

    def accepted_root_fingerprints(self) -> dict[Optional[str], dict[str, str]]:
        """Return only digests derived from accepted full-snapshot roots."""
        return {
            pair_id: dict(fingerprints)
            for pair_id, fingerprints in self.__committed_root_fingerprints.items()
            if pair_id in self.__committed_pairs
        }

    def lifecycle_trace_counts(self) -> dict[str, int]:
        """Return bounded aggregate state for opt-in lifecycle diagnostics."""
        return {
            "accumulator_working_root_count": sum(
                len(files) for pair_maps in self.__working.values() for files in pair_maps.values()
            ),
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
            frozenset(self.__active_generation.items()),
            frozenset(self.__completed_pairs),
            frozenset(self.__incomplete_pairs),
            frozenset(self.__recoverable_incomplete_pairs),
            frozenset(self.__failed_pairs),
        )
