"""Optional pair, root and status evidence for a settled scan publication."""

from __future__ import annotations

from heapq import nsmallest
import time
from typing import Mapping

from common.breadcrumb_trace import opaque_trace_correlation, trace_session_digest
from model import ModelError

from .authority_state import scan_read
from .authority_trace import (
    matching_scan_publication, record_remote_root_membership, record_scan_join, select_remote_root_joins,
)
from .progressive import _ProgressiveScanAccumulator
from .status_publication_trace import StatusPublication


_PAIR_LIMIT = 8
_COVERAGE_FIELDS = ("scanned", "completed", "unknown")
_COLLECTION_TYPES = (set, frozenset, list, tuple)


def _result_pair_ids(scan):
    coverage = []
    for field in _COVERAGE_FIELDS:
        values = getattr(scan, f"{field}_path_pair_ids", None)
        if isinstance(values, (set, frozenset)):
            coverage.append(values)
        else:
            coverage.append({pair for pair in values if isinstance(pair, str) and pair}
                            if isinstance(values, (list, tuple)) else ())
    return coverage


def _membership(values, pair):
    if isinstance(values, _COLLECTION_TYPES):
        try:
            return pair in values
        except Exception:
            pass
    return "unknown"


def _generation(scan):
    if scan is not None:
        try:
            return int(getattr(scan, "generation", 0))
        except (TypeError, ValueError):
            pass
    return None


class _PairSide:
    def __init__(self, controller, side, scan, coverage):
        self._session_digests = {}
        process = getattr(controller, f"_Controller__{side}_scan_process", None)
        process_session = getattr(process, "session_token", None)
        scan_session = getattr(scan, "session_token", None)
        session = scan_session if isinstance(scan_session, str) else process_session
        self.scan_digest = self._digest(session) if isinstance(session, str) else None
        self.process_digest = self._digest(process_session) if isinstance(process_session, str) and process_session \
            else "unknown"
        self.generation = _generation(scan)
        self.coverage = coverage
        self.reconciliation = scan_read(controller, side, f"_Controller__reconciled_{side}_path_pair_ids")
        self.reconciled = self.reconciliation
        if not isinstance(self.reconciled, (set, frozenset)):
            try:
                self.reconciled = {value for value in self.reconciliation if isinstance(value, str)}
            except TypeError:
                self.reconciled = set()
        self.healthy = getattr(controller, f"_Controller__last_{side}_reconciliation_healthy", None)
        self.accumulator = getattr(controller, f"_Controller__progressive_{side}_scan_state", None)
        tokens = scan_read(controller, "tokens", "_Controller__scan_authority_tokens", None)
        tokens = tokens.get(side) if isinstance(tokens, dict) else None
        self.tokens = tokens if isinstance(tokens, dict) else {}

    def _digest(self, session: str) -> str:
        if session not in self._session_digests:
            self._session_digests[session] = trace_session_digest(session)
        return self._session_digests[session]

    def pair_fields(self, side, pair):
        return {
            f"{side}_scan_digest": self.scan_digest,
            f"{side}_generation": self.generation,
            **{f"{side}_{field}": pair in ids for field, ids in zip(_COVERAGE_FIELDS, self.coverage)},
            f"{side}_reconciled": pair in self.reconciled,
            f"{side}_healthy": self.healthy,
        }

    def standing_fields(self, pair):
        generation = identity = completed = incomplete = "unknown"
        try:
            token = self.tokens.get(pair)
            if (isinstance(token, tuple) and len(token) == 2 and isinstance(token[0], str)
                    and token[0] and type(token[1]) is int):
                generation, identity = token[1], self._digest(token[0])
        except Exception:
            pass
        if isinstance(self.accumulator, _ProgressiveScanAccumulator):
            try:
                completed, incomplete = self.accumulator.pair_scan_membership(pair)
            except Exception:
                pass
        return generation, identity, self.process_digest, completed, incomplete


def _record_pairs(emitter, controller, local_scan, remote_scan, authority, effective_local, builder_unknown):
    local_coverage, remote_coverage = _result_pair_ids(local_scan), _result_pair_ids(remote_scan)
    all_pairs = {
        pair for covered in (*local_coverage, *remote_coverage) for pair in covered if isinstance(pair, str) and pair
    }
    if not all_pairs:
        return {}
    local = _PairSide(controller, "local", local_scan, local_coverage)
    remote = _PairSide(controller, "remote", remote_scan, remote_coverage)
    total = len(all_pairs)
    correlations = {pair: opaque_trace_correlation("scan-pair|" + pair) for pair in nsmallest(_PAIR_LIMIT, all_pairs)}
    for index, (pair, correlation) in enumerate(correlations.items()):
        record_scan_join(emitter, "scan_pair_join", {
            "schema": "scan_pair_join.v1",
            "target_correlation": correlation,
            "outcome": authority.get("outcome"),
            "reason": authority.get("reason"),
            "publication_id": authority.get("publication_id"),
            **local.pair_fields("local", pair),
            **remote.pair_fields("remote", pair),
            "pair_index": index,
            "pair_total": total,
            "pair_truncated": total > _PAIR_LIMIT,
            "captured_monotonic_ns": time.monotonic_ns(),
            # Keep the ordered scalars one collection level below details.
            "standing_scan": [
                "scan_pair_standing_authority.v1",
                *local.standing_fields(pair),
                *remote.standing_fields(pair),
                _membership(local.reconciliation, pair),
                _membership(remote.reconciliation, pair),
                _membership(effective_local, pair),
                _membership(builder_unknown, pair),
            ],
        }, correlation)
    return correlations


def _model_root_codes(controller, authority, roots):
    codes = {}
    try:
        with matching_scan_publication(controller, authority) as model:
            if model is not None:
                for row in roots:
                    try:
                        root = model.get_file(row.model_file_id)
                        remote_present = getattr(root, "remote_present", None)
                        if type(remote_present) is bool:
                            codes[row.key] = "r" if remote_present else "l"
                    except (KeyError, ModelError):
                        codes[row.key] = "m"
                    except Exception:
                        continue
    except Exception:
        pass
    return codes


def _debug_failure(controller, message):
    try:
        logger = getattr(controller, "logger", None)
        if logger is not None:
            logger.debug(message, exc_info=True)
    except Exception:
        pass


class ScanPublicationTrace:
    """Observe the outcome and sampled sources without owning scan authority."""

    def __init__(self, emitter):
        self._emitter = emitter

    def record(
            self, controller, local_scan, remote_scan, authority: Mapping[str, object], *,
            effective_local_reconciled_ids=None, builder_unknown_local_ids=None,
            remote_scoped_snapshot=None, remote_filtered_snapshot=None,
            progressive_delta_keys=None, reconciled_remote_roots=None, model_builder=None,
            statuses: StatusPublication | None = None,
    ) -> None:
        emitter = self._emitter
        if emitter is None:
            return
        try:
            enabled = getattr(emitter, "is_effectively_enabled", None)
            if callable(enabled) and not enabled("scan.pair_join", "info"):
                return
            pairs = _record_pairs(
                emitter, controller, local_scan, remote_scan, authority,
                effective_local_reconciled_ids, builder_unknown_local_ids,
            )
            if not pairs:
                return
            if isinstance(remote_scoped_snapshot, Mapping):
                root_total = len(remote_scoped_snapshot)
                roots = select_remote_root_joins(remote_scoped_snapshot, pairs)
                if roots:
                    record_remote_root_membership(
                        emitter, authority, pairs, roots, root_total,
                        filtered=remote_filtered_snapshot, delta=progressive_delta_keys,
                        reconciled=reconciled_remote_roots,
                        builder_lookup=getattr(model_builder, "get_remote_source_root", None),
                        model_codes=_model_root_codes(controller, authority, roots),
                        remote_authority=scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", None),
                    )
            if statuses is not None:
                try:
                    statuses.record(emitter, controller, authority, model_builder)
                except Exception:
                    _debug_failure(controller, "Ignoring status publication join breadcrumb failure")
        except Exception:
            _debug_failure(controller, "Ignoring scan pair join breadcrumb failure")
