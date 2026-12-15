"""Bounded observation of the input and rendered evidence in one Builder pass."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass
from enum import Enum
import time
from typing import Protocol

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from common.root_progress_trace import RootProgressTrace
from system import SystemFile

from .effective_local_source import RetainedSourceEvidence, SplitSourceEvidence
from .final_leaf_inventory import matches_portable_final_identity


_CATEGORY = "scan.authority"
_SCHEMA = "model_input_arbitration.v1"
_FILL_STATES = {"queued", "downloading", "default", "downloaded", "move_failed"}
_LEAF_LIMIT = 8
_ACTIVE_ROOT_LIMIT = 4
_EXPLICIT_ROOT_LIMIT = 8


class RenderedInput(Protocol):
    file_id: str
    state: Enum
    local_present: bool
    remote_present: bool
    local_size: int | None
    remote_size: int | None
    transferred_size: int | None
    remote_has_transferable_content: bool
    parent: RenderedInput | None


@dataclass(frozen=True, slots=True)
class InputWitnessSources:
    local: Callable[[str], SystemFile | None]
    active: Mapping[str, SystemFile]
    proofs: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class InputWitnessTelemetry:
    cycle: Mapping[str, object]
    numeric: RootProgressTrace | None
    status: Callable[[str], object]
    deferred_roots: Set[str]
    cache_present: bool


@dataclass(frozen=True, slots=True)
class _SourceIdentity:
    local_object: str | None
    session: str | None
    proof_bound: bool | None
    generation: int | None

    @classmethod
    def observe(cls, local: SystemFile | None, proof: object) -> _SourceIdentity:
        local_object = _object_ref(local) if isinstance(local, SystemFile) else None
        if (not isinstance(proof, tuple) or len(proof) != 3 or not isinstance(proof[0], str)
                or not proof[0] or not isinstance(proof[2], SystemFile)):
            return cls(local_object, None, None, None)
        bound = proof[2] is local
        generation = proof[1] if bound and type(proof[1]) is int and proof[1] >= 0 else None
        return cls(local_object, trace_session_digest(proof[0]), bound, generation)

    def details(self) -> dict[str, object]:
        return {"lo": self.local_object, "ps": self.session, "pb": self.proof_bound}


@dataclass(slots=True)
class NumericInputCredit:
    root_file_id: str
    root_bytes: int | None = None
    live: bool | None = None
    live_descendant_bytes: int = 0
    nonlive_descendant_bytes: int = 0
    blocked_descendant_bytes: int = 0

    def descendant(self, ancestor: str, amount: int, live: bool, blocked: bool) -> None:
        if ancestor != self.root_file_id:
            return
        try:
            if blocked:
                self.blocked_descendant_bytes += amount
            elif live:
                self.live_descendant_bytes += amount
            else:
                self.nonlive_descendant_bytes += amount
        except Exception:
            pass

    def details(self) -> dict[str, object]:
        return {"live_credit": self.live, "live_root_bytes": self.root_bytes,
                "live_descendant_bytes": self.live_descendant_bytes,
                "nonlive_descendant_bytes": self.nonlive_descendant_bytes,
                "blocked_descendant_bytes": self.blocked_descendant_bytes}


@dataclass(frozen=True, slots=True)
class _SourceSelection:
    reason: str
    split: SplitSourceEvidence = SplitSourceEvidence()
    retained: RetainedSourceEvidence = RetainedSourceEvidence()

    def guards(self) -> dict[str, object]:
        return {"sd": self.split.staging_descendant, "cd": self.split.collision_descendant,
                "sv": self.split.strict_final_leaf, "lce": self.retained.local_authoritative,
                "sga": self.retained.local_size_ge_active, "rn": self.retained.remote_indicates_newer}


@dataclass(frozen=True, slots=True)
class RootInputWitness:
    file_id: str
    digest: str
    identity: _SourceIdentity
    selection: str
    source_selection: _SourceSelection
    source_inputs: dict[str, object]
    credit: NumericInputCredit | None

    def context(self) -> dict[str, object]:
        generation = self.identity.generation
        return {"root_id": self.digest, "input_scope": "root", "selection": self.selection,
                "local_proof_generation": generation, "local_proof_generation_known": generation is not None,
                "active_generation_known": False}


def _object_ref(source: SystemFile) -> str:
    return opaque_trace_correlation(f"system-root-object|{id(source)}")


def _decimal(value: object) -> str | None:
    return str(value) if type(value) is int else None


def _boolean(value: object) -> bool | None:
    return value if type(value) is bool else None


def _scan_tick(raw: object) -> dict[str, object] | None:
    if (not isinstance(raw, dict) or type(raw.get("p")) is not bool
            or raw.get("m") not in ("legacy", "progressive") or type(raw.get("na")) is not bool):
        return None
    session = raw.get("s")
    if not isinstance(session, str) or len(session) != 12 or any(char not in "0123456789abcdef" for char in session):
        session = None
    generation = raw.get("g")
    if type(generation) is not int or not 0 <= generation <= 2**63 - 1:
        generation = None
    return {"p": raw["p"], "m": raw["m"], "s": session, "g": generation,
            **{name: raw.get(name) if type(raw.get(name)) is bool else None for name in ("pr", "f", "fa", "fu")},
            "na": raw["na"]}


@dataclass(frozen=True, slots=True)
class _SplitLeafObserver:
    root_file_id: str
    facts: dict[tuple[str, int], dict[str, object]]

    def split_leaf(self, remote: SystemFile, local: SystemFile, strict_verified: bool) -> None:
        if local.is_staging and not local.has_staging_collision:
            return
        self._capture(
            remote, local, "split_candidate_local_staging" if local.is_staging else "split_candidate_local",
            "leaf" if local.has_staging_collision else "unknown", strict_verified,
        )

    def cached_collision(self, remote: SystemFile, local: SystemFile, collision_path: bool) -> None:
        if collision_path:
            self._capture(
                remote, local, "cached_effective_input", "leaf" if local.has_staging_collision else "ancestor",
                None,
            )

    def _capture(
            self, remote: SystemFile, local: SystemFile, provenance: str, collision: str, strict: bool | None,
    ) -> None:
        key = self.root_file_id, id(remote)
        if len(self.facts) >= _LEAF_LIMIT or key in self.facts:
            return
        local_mtime, remote_mtime = _decimal(local.mtime_ns), _decimal(remote.mtime_ns)
        self.facts[key] = {
            "local_present": True, "local_size": _decimal(local.size),
            "local_mtime_ns": local_mtime, "local_mtime_known": local_mtime is not None,
            "remote_size": _decimal(remote.size), "remote_mtime_ns": remote_mtime,
            "remote_mtime_known": remote_mtime is not None, "strict_verified": strict,
            "portable_queue_exclusion_match": matches_portable_final_identity(remote, local) if strict is not None else None,
            "provenance": provenance, "local_object_ref": _object_ref(local), "local_is_staging": local.is_staging,
            "local_has_staging_origin": _boolean(local.has_staging_origin),
            "local_has_staging_collision": local.has_staging_collision, "local_collision_scope": collision,
        }

    def merged_leaf(self, remote: SystemFile, active: SystemFile, active_matches_remote: bool) -> None:
        prior = self.facts.get((self.root_file_id, id(remote)))
        if prior is not None:
            prior.update({
                "active_present": True, "active_matches_remote_identity": active_matches_remote,
                "active_object_ref": _object_ref(active), "active_size": _decimal(active.size),
                "active_mtime_ns": _decimal(active.mtime_ns), "active_is_staging": active.is_staging,
                "active_has_staging_origin": _boolean(active.has_staging_origin),
                "active_has_staging_collision": active.has_staging_collision,
            })


class InputArbitrationWitness:
    """Keep the per-build cohort, source and credit observations, and row budget."""

    def __init__(
            self, emitter: object, targets: object, sources: InputWitnessSources, telemetry: InputWitnessTelemetry,
    ) -> None:
        self._emitter = emitter
        self._sources = sources
        self._telemetry = telemetry
        self._targets: dict[str, None] = {}
        if isinstance(targets, (tuple, list, set, frozenset)):
            for file_id in targets:
                if isinstance(file_id, str):
                    self._targets[file_id] = None
                    if len(self._targets) == _EXPLICIT_ROOT_LIMIT:
                        break
        self._explicit = bool(self._targets)
        self._root_limit = _EXPLICIT_ROOT_LIMIT if self._explicit else _ACTIVE_ROOT_LIMIT
        self._correlation = "input-arbitration:" + opaque_trace_correlation(str(time.monotonic_ns()))
        self._selection: dict[str, _SourceSelection] = {}
        self._split_facts: dict[tuple[str, int], dict[str, object]] = {}
        self._root_rows = 0
        self._root_omissions = 0
        self._leaf_rows = 0
        self._leaf_omissions = 0

    @property
    def needs_active_targets(self) -> bool:
        return not self._explicit and len(self._targets) < self._root_limit

    def observe_active_target(self, file_id: str) -> None:
        if self.needs_active_targets:
            self._targets[file_id] = None

    def selection(self, file_id: str, reason: str, split: SplitSourceEvidence = SplitSourceEvidence(),
                  retained: RetainedSourceEvidence = RetainedSourceEvidence()) -> None:
        if file_id in self._targets:
            if retained.empty_stage_retention == "selected":
                split, retained = SplitSourceEvidence(), RetainedSourceEvidence()
            self._selection[file_id] = _SourceSelection(reason, split, retained)

    def split_observer(self, file_id: str) -> _SplitLeafObserver | None:
        return _SplitLeafObserver(file_id, self._split_facts) if file_id in self._targets else None

    def _select_numeric(self, digest: str) -> None:
        if self._telemetry.numeric is not None:
            self._telemetry.numeric.select_numeric_subject(digest)

    def begin_root(
            self, file_id: str, remote: SystemFile | None, selected: SystemFile | None,
    ) -> RootInputWitness | None:
        if self._root_rows >= self._root_limit or (self._targets and file_id not in self._targets):
            return None
        try:
            digest = opaque_trace_correlation(file_id)
            self._select_numeric(digest)
            local = self._sources.local(file_id)
            active = self._sources.active.get(file_id)
            selection = ("absent" if selected is None else "local" if selected is local else
                         "active" if selected is active else "split" if local is not None and active is not None else "unknown")
            inputs = {
                "lp": local is not None, "lb": local.size if local is not None else None,
                "ls": local.is_staging if local is not None else None,
                "ap": active is not None, "ab": active.size if active is not None else None,
                "as": active.is_staging if active is not None else None,
                "rp": remote is not None, "rb": remote.size if remote is not None else None,
                "rd": remote.is_dir if remote is not None else None,
            }
            observed = self._selection.get(file_id)
            if observed is None:
                observed = _SourceSelection(
                    "local_selected" if local is not None else "active_selected" if active is not None else "absent",
                )
            return RootInputWitness(
                file_id, digest, _SourceIdentity.observe(local, self._sources.proofs.get(file_id)), selection,
                observed, inputs, NumericInputCredit(file_id) if self._telemetry.numeric is not None else None,
            )
        except Exception:
            return None

    def record_cached_sources(self) -> None:
        for file_id in self._targets:
            try:
                digest = opaque_trace_correlation(file_id)
                self._select_numeric(digest)
                identity = _SourceIdentity.observe(self._sources.local(file_id), self._sources.proofs.get(file_id))
                self._emit_source(digest, digest, identity)
            except Exception:
                continue

    def _emit_source(self, root_id: str, subject_id: str, identity: _SourceIdentity) -> None:
        try:
            details = {"schema": _SCHEMA, "phase": "root_source", "subject_kind": "root",
                       "root_id": root_id, "subject_id": subject_id, "p": identity.details()}
            tick = _scan_tick(self._telemetry.cycle.get("local_scan_tick"))
            if tick is not None:
                details["local_scan_tick"] = tick
            self._emit(details)
        except Exception:
            pass

    def record_root(self, root: RootInputWitness | None, row: RenderedInput) -> None:
        if root is None or self._root_rows >= self._root_limit:
            self._root_omissions += 1
            return
        self._root_rows += 1
        try:
            file_id = row.file_id
            subject_id = root.digest if file_id == root.file_id else opaque_trace_correlation(file_id)
            self._emit_source(root.digest, subject_id, root.identity)
        except Exception:
            return
        self._record_numeric(root, row, file_id, "builder")
        try:
            self._emit({
                "schema": _SCHEMA, **root.context(), "selection_reason": root.source_selection.reason,
                "selection_guards": root.source_selection.guards(), "source_inputs": root.source_inputs,
                "phase": "root_fill", "subject_kind": "root", "subject_id": subject_id,
                **self._presence(row),
            })
        except Exception:
            pass

    @property
    def has_leaf_slots(self) -> bool:
        return self._leaf_rows < _LEAF_LIMIT

    def omit_leaves(self, count: int) -> None:
        self._leaf_omissions += count

    def record_leaf(self, root: RootInputWitness, remote: SystemFile, row: RenderedInput, *,
                    ancestor_bytes: int | None = None) -> None:
        """Record the leaf and its parent's byte counter at this observation."""
        if not self.has_leaf_slots:
            self.omit_leaves(1)
            return
        self._leaf_rows += 1
        try:
            file_id = row.file_id
            self._record_numeric(root, row, file_id, "builder_leaf", ancestor_bytes=ancestor_bytes)
            candidate = self._split_facts.pop((root.file_id, id(remote)), None)
            details = {"schema": _SCHEMA, **(root.context() if candidate is None else {"root_id": root.digest}),
                       "phase": "remote_leaf_fill", "subject_kind": "remote_leaf",
                       "subject_id": opaque_trace_correlation(file_id), **self._presence(row)}
            if candidate is None:
                state = row.state.name.lower()
                details.update({"filled_transferred_size": row.transferred_size,
                                "filled_state": state if state in _FILL_STATES else "unknown",
                                "filled_remote_transferable": row.remote_has_transferable_content})
            else:
                details["split_candidate"] = candidate
            self._emit(details)
        except Exception:
            pass

    @staticmethod
    def _presence(row: RenderedInput) -> dict[str, object]:
        return {"filled_local_present": row.local_present, "filled_remote_present": row.remote_present,
                "filled_local_size": row.local_size, "filled_remote_size": row.remote_size}

    def _record_numeric(self, root: RootInputWitness, row: RenderedInput, file_id: str, phase: str, *,
                        ancestor_bytes: int | None = None) -> None:
        telemetry = self._telemetry
        if telemetry.numeric is None or root.credit is None:
            return
        try:
            raw = getattr(telemetry.status(file_id), "total_transfer_state", None)
            if ancestor_bytes is None and (parent := row.parent) is not None:
                ancestor_bytes = parent.transferred_size
            cycle = telemetry.cycle
            telemetry.numeric.record_numeric(root.digest, phase, {
                **cycle.get("input_provenance", {}),
                "overlay_deferred": file_id in telemetry.deferred_roots,
                "builder_cache_present": telemetry.cache_present,
                "status_bytes": getattr(raw, "size_local", None), "status_total": getattr(raw, "size_remote", None),
                "selected_bytes": row.transferred_size, "local_bytes": row.local_size, "remote_bytes": row.remote_size,
                "ancestor_bytes": ancestor_bytes,
                "poll_correlation": cycle.get("lftp_poll_correlation"),
                "status_source": cycle.get("lftp_status_source"),
                "status_fresh": cycle.get("lftp_status_fresh"),
                "status_healthy": cycle.get("lftp_status_healthy"),
                **root.credit.details(),
            })
        except Exception:
            pass

    def finish(self) -> None:
        self._emit({"schema": _SCHEMA, "phase": "summary", "subject_kind": "summary",
                    "root_rows_sampled": self._root_rows, "root_rows_omitted": self._root_omissions,
                    "remote_leaf_rows_sampled": self._leaf_rows, "remote_leaf_rows_omitted": self._leaf_omissions})

    def _emit(self, details: dict[str, object]) -> None:
        try:
            self._emitter.record(
                "model_builder", "input_arbitration_witness", details,
                category=_CATEGORY, corr_id=self._correlation, flow_id=self._correlation, level="info",
                stage="model_builder_input_arbitration", event_type="diagnostic", trace_scope="flow",
            )
        except Exception:
            pass
