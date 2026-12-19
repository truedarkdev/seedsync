"""Observe publication and lifecycle input joins without publishing model state."""

from collections.abc import Callable, Mapping
import json
import os
import time
from typing import Optional

from common.breadcrumb_trace import opaque_trace_correlation
from model.transfer import TransferStatus
from model import Model, ModelError, ModelFile
from system import SystemFile

from .model_render_trace import ModelRenderTrace, state_category
from .model_row_projection import completion_file_path
from .recent_transfer_evidence import find_snapshot
from .retained_transfer_progress import _RecentLiveTransferSnapshot
from .transfer_retention import TransferRetention, resolve_transfer_root_id


_LIFECYCLE_COMPLETION_OUTCOMES = frozenset({"completed", "already_completed"})
SourceLookup = Callable[[str], SystemFile | None]


class LifecyclePublicationTrace:
    def __init__(self, trace: ModelRenderTrace) -> None:
        self.trace = trace

    def local_flow_details(
            self, file_id: str, source_lookup: SourceLookup, *, local_scan_snapshot: object, local_scan_authority: object,
            local_pair_authority_tokens: object, local_completed_pair_ids: object,
            local_incomplete_pair_ids: object, local_process_session: object,
            local_process_generation: object,
            local_accumulator_session: object, pre_poll_file_ids: object,
    ) -> dict[str, object]:
        """Join one lifecycle marker to current local input and bucket facts."""
        path_pair_id = None
        root_name = file_id
        canonical_root_id = False
        try:
            decoded_id = json.loads(file_id)
            if isinstance(decoded_id, list) and len(decoded_id) == 2 and \
                    isinstance(decoded_id[0], str) and isinstance(decoded_id[1], str):
                path_pair_id, root_name = decoded_id
            canonical_root_id = bool(root_name) and "/" not in root_name and "\\" not in root_name and \
                ModelFile.build_file_id(root_name, path_pair_id) == file_id
        except (TypeError, ValueError):
            pass
        root_key = (path_pair_id, root_name)
        source = local_scan_snapshot.get(root_key) \
            if canonical_root_id and isinstance(local_scan_snapshot, dict) else None
        authority_source = local_scan_authority.get(root_key) \
            if canonical_root_id and isinstance(local_scan_authority, dict) else None
        input_state = "unknown"
        authority_state = "unknown"
        authority_entry = "unknown"
        input_generation = None
        pair_token = local_pair_authority_tokens.get(path_pair_id) \
            if isinstance(local_pair_authority_tokens, dict) else None
        pair_complete = path_pair_id in local_completed_pair_ids \
            if isinstance(local_completed_pair_ids, (set, frozenset)) else None
        pair_incomplete = path_pair_id in local_incomplete_pair_ids \
            if isinstance(local_incomplete_pair_ids, (set, frozenset)) else None
        if canonical_root_id and isinstance(local_scan_authority, dict):
            if root_key in local_scan_authority:
                authority_entry = "known_none" if authority_source is None else (
                    "present" if isinstance(authority_source, SystemFile) and
                    authority_source.name == root_name and authority_source.path_pair_id == path_pair_id
                    else "malformed"
                )
            elif pair_complete is True and pair_incomplete is False:
                authority_entry = "absent_complete"
            elif pair_incomplete is True:
                authority_entry = "absent_incomplete"
            else:
                authority_entry = "absent_unknown"
        source_member = isinstance(source, SystemFile) and source.name == root_name and \
            source.path_pair_id == path_pair_id
        pair_completed = pair_complete is True and pair_incomplete is False
        if canonical_root_id and source_member:
            input_state = "member"
        elif canonical_root_id and pair_completed and isinstance(local_scan_snapshot, dict) and \
                root_key not in local_scan_snapshot:
            input_state = "no_member"
        if canonical_root_id:
            sessions_current = isinstance(local_process_session, str) and bool(local_process_session) and \
                isinstance(local_accumulator_session, str) and bool(local_accumulator_session) and \
                local_process_session == local_accumulator_session and \
                isinstance(pair_token, tuple) and len(pair_token) == 2 and \
                pair_token[0] == local_process_session and type(pair_token[1]) is int and pair_token[1] >= 0 and \
                type(local_process_generation) is int and pair_token[1] == local_process_generation
            source_authority_current = isinstance(local_scan_snapshot, dict) and \
                isinstance(local_scan_authority, dict) and (
                    source_member and authority_source is source or
                    root_key not in local_scan_snapshot and root_key not in local_scan_authority
                )
            if sessions_current and pair_completed and source_authority_current:
                authority_state = "accepted_current"
                input_generation = pair_token[1]
        pre_poll_selected = file_id in pre_poll_file_ids \
            if isinstance(pre_poll_file_ids, (set, frozenset)) else None
        bucket_state = "unknown"
        if canonical_root_id:
            try:
                bucket_file = source_lookup(file_id)
                bucket_state = "no_member" if bucket_file is None else (
                    "member" if isinstance(bucket_file, SystemFile) and
                    bucket_file.name == root_name and bucket_file.path_pair_id == path_pair_id else "unknown"
                )
            except Exception:
                bucket_state = "unknown"
        return {
            "local_flow_schema": "exact_local_flow_join.v1",
            "local_flow_pre_poll_selected": pre_poll_selected,
            "local_flow_input": input_state,
            "local_flow_basis": authority_state,
            "local_flow_input_entry": authority_entry,
            "local_flow_pair_complete": pair_complete,
            "local_flow_pair_incomplete": pair_incomplete,
            "local_flow_generation": input_generation,
            "local_flow_bucket": bucket_state,
        }

    def candidate(
            self, candidate: Model, build_kind: str, *, source_lookup: SourceLookup,
            downloaded: set[str] | None, finalized: set[str], local_scan_snapshot: object = None,
            local_scan_authority: object = None, local_pair_authority_tokens: object = None,
            local_completed_pair_ids: object = None, local_incomplete_pair_ids: object = None,
            local_process_session: object = None, local_accumulator_session: object = None,
            local_process_generation: object = None,
            pre_poll_file_ids: object = None,
            current_process_final_publication_file_ids: object = None,
            live: Optional[Model] = None,
    ) -> set[str]:
        """Trace global-marker subjects before a candidate reaches the live model."""
        if not self.trace.lifecycle_enabled("lifecycle.persist", "info"):
            return set()
        subject_ids = set(downloaded or ()) | finalized
        for file_id in tuple(subject_ids):
            try:
                candidate_file = candidate.get_file(file_id)
            except ModelError:
                self.trace.persist_file("model_candidate", file_id, {
                    "selected_root_ref": opaque_trace_correlation(file_id),
                    "candidate_state": "absent",
                    "build_kind": build_kind,
                    "adoption_kind": "pending",
                    "candidate_version": candidate.version,
                    "live_version": getattr(live, "version", None),
                    **self.local_flow_details(
                        file_id, source_lookup,
                        local_scan_snapshot=local_scan_snapshot,
                        local_scan_authority=local_scan_authority,
                        local_pair_authority_tokens=local_pair_authority_tokens,
                        local_completed_pair_ids=local_completed_pair_ids,
                        local_incomplete_pair_ids=local_incomplete_pair_ids,
                        local_process_session=local_process_session,
                        local_process_generation=local_process_generation,
                        local_accumulator_session=local_accumulator_session,
                        pre_poll_file_ids=pre_poll_file_ids,
                    ),
                })
                continue
            self.trace.persist_row("model_candidate", candidate_file, {
                "selected_root_ref": opaque_trace_correlation(file_id),
                "candidate_state": state_category(candidate_file),
                "candidate_local_size": self._uint63(candidate_file.local_size),
                "candidate_complete_local_coverage": candidate_file.complete_local_coverage
                if type(candidate_file.complete_local_coverage) is bool else None,
                "current_process_final_publication": (
                    file_id in current_process_final_publication_file_ids
                    if isinstance(current_process_final_publication_file_ids, (set, frozenset)) else None
                ),
                "build_kind": build_kind,
                "adoption_kind": "pending",
                "candidate_version": candidate.version,
                "live_version": getattr(live, "version", None),
                **self.local_flow_details(
                    file_id, source_lookup,
                    local_scan_snapshot=local_scan_snapshot,
                    local_scan_authority=local_scan_authority,
                    local_pair_authority_tokens=local_pair_authority_tokens,
                    local_completed_pair_ids=local_completed_pair_ids,
                    local_incomplete_pair_ids=local_incomplete_pair_ids,
                    local_process_session=local_process_session,
                    local_process_generation=local_process_generation,
                    local_accumulator_session=local_accumulator_session,
                    pre_poll_file_ids=pre_poll_file_ids,
                ),
            })
        return subject_ids

    def live_publication(
            self, candidate: Model, live: Model, subject_ids: set[str],
            build_kind: str, adoption_kind: str, *, source_lookup: SourceLookup, local_scan_snapshot: object = None,
            local_scan_authority: object = None, local_pair_authority_tokens: object = None,
            local_completed_pair_ids: object = None, local_incomplete_pair_ids: object = None,
            local_process_session: object = None, local_accumulator_session: object = None,
            local_process_generation: object = None,
            pre_poll_file_ids: object = None,
            current_process_final_publication_file_ids: object = None,
    ) -> None:
        """Trace the resulting live state for the same ephemeral candidate subjects."""
        if not self.trace.lifecycle_enabled("lifecycle.persist", "info"):
            return
        for file_id in subject_ids:
            candidate_state = "absent"
            live_state = "absent"
            candidate_file = None
            try:
                candidate_file = candidate.get_file(file_id)
                candidate_state = state_category(candidate_file)
            except ModelError:
                pass
            try:
                live_file = live.get_file(file_id)
                live_state = state_category(live_file)
            except ModelError:
                live_file = None
            live_scope_version = None
            live_local_size = None
            live_child_count = None
            if live_file is not None:
                try:
                    live_scope_version = self._uint63(
                        live.scope_version(live_file.path_pair_id),
                    )
                except Exception:
                    pass
                try:
                    live_local_size = self._uint63(live_file.local_size)
                except Exception:
                    pass
                try:
                    live_child_count = self._uint63(live_file.child_count)
                except Exception:
                    pass
            self.trace.persist_file("model_live_publication", file_id, {
                "selected_root_ref": opaque_trace_correlation(file_id),
                "candidate_state": candidate_state,
                "live_state": live_state,
                "candidate_local_size": (
                    self._uint63(candidate_file.local_size)
                    if isinstance(candidate_file, ModelFile) else None
                ),
                "candidate_complete_local_coverage": (
                    candidate_file.complete_local_coverage
                    if isinstance(candidate_file, ModelFile) and
                    type(candidate_file.complete_local_coverage) is bool else None
                ),
                "current_process_final_publication": (
                    file_id in current_process_final_publication_file_ids
                    if isinstance(current_process_final_publication_file_ids, (set, frozenset)) else None
                ),
                "live_complete_local_coverage": (
                    live_file.complete_local_coverage
                    if isinstance(live_file, ModelFile) and type(live_file.complete_local_coverage) is bool else None
                ),
                "build_kind": build_kind,
                "adoption_kind": adoption_kind,
                "candidate_version": candidate.version,
                "live_version": live.version,
                "scope_version": live_scope_version,
                "local_size": live_local_size,
                "child_count": live_child_count,
                **self.local_flow_details(
                    file_id, source_lookup,
                    local_scan_snapshot=local_scan_snapshot,
                    local_scan_authority=local_scan_authority,
                    local_pair_authority_tokens=local_pair_authority_tokens,
                    local_completed_pair_ids=local_completed_pair_ids,
                    local_incomplete_pair_ids=local_incomplete_pair_ids,
                    local_process_session=local_process_session,
                    local_process_generation=local_process_generation,
                    local_accumulator_session=local_accumulator_session,
                    pre_poll_file_ids=pre_poll_file_ids,
                ),
            })

    @staticmethod
    def _uint63(value: object) -> Optional[int]:
        """Keep live publication shape facts finite without coercing booleans."""
        return value if type(value) is int and 0 <= value <= 2**63 - 1 else None

    def completed(
            self, file_id: str, completion_outcome: str,
            current_process_final_publication: bool, *,
            downloaded: set[str] | None, finalized: set[str], cached_model: Model | None,
            statuses: Mapping[str, TransferStatus], retention: TransferRetention,
            local_lookup: SourceLookup, remote_lookup: SourceLookup,
    ) -> None:
        """Record raw post-finalization inputs without inferring a winner."""
        if not self.trace.lifecycle_enabled("lifecycle.persist", "info"):
            return
        if not isinstance(file_id, str) or completion_outcome not in _LIFECYCLE_COMPLETION_OUTCOMES:
            return
        try:
            downloaded_marker_present = downloaded is not None and \
                file_id in downloaded
        except Exception:
            downloaded_marker_present = False
        try:
            final_move_marker_present = file_id in finalized
        except Exception:
            final_move_marker_present = False
        details: dict[str, object] = {
            "completion_outcome": completion_outcome,
            "arbitration_source": "unresolved",
            "direct_child_status_observed": "unknown",
            "root_status_observed": False,
            "root_status_state": "absent",
            "root_status_active_child_match": False,
            "root_status_active_child_state": "not_observed",
            "snapshot_candidate_present": False,
            "downloaded_marker_present": downloaded_marker_present,
            "final_move_marker_present": final_move_marker_present,
            "current_process_final_publication": current_process_final_publication is True,
            "built_model_state": "unknown",
        }
        try:
            details.update(self._status_observations(file_id, statuses))
        except Exception:
            pass
        try:
            snapshot = self._snapshot_candidate(file_id, retention, local_lookup, remote_lookup)
            details["snapshot_candidate_present"] = snapshot is not None
            if snapshot is not None:
                try:
                    updated_at_ns = getattr(snapshot, "updated_at_ns", None)
                    if type(updated_at_ns) is int and updated_at_ns > 0:
                        age_ms = (time.monotonic_ns() - updated_at_ns) // 1_000_000
                        details["snapshot_age_ms"] = max(0, min(age_ms, 2_147_483_647))
                except Exception:
                    pass
        except Exception:
            pass
        try:
            if cached_model is not None:
                details["built_model_state"] = state_category(cached_model.get_file(file_id))
        except Exception:
            pass
        try:
            self.trace.persist_file(
                "completion_finalized_arbitration", file_id, details,
            )
        except Exception:
            # Diagnostics must never affect the completion or publication path.
            try:
                self.trace.logger.debug("Ignoring lifecycle completion arbitration failure", exc_info=True)
            except Exception:
                pass

    def _snapshot_candidate(
            self, file_id: str, retention: TransferRetention, local_lookup: SourceLookup, remote_lookup: SourceLookup,
    ) -> Optional[_RecentLiveTransferSnapshot]:
        """Read one pure-resolved snapshot candidate without judging eligibility."""
        remote = remote_lookup(file_id)
        local = local_lookup(file_id)
        root_file_id = resolve_transfer_root_id(file_id, remote, local)
        for snapshots in (
                retention.recent,
                retention.stopped,
        ):
            _, snapshot = find_snapshot(
                snapshots, file_id, root_file_id,
            )
            if snapshot is not None:
                return snapshot
        return None

    @staticmethod
    def _status_state(status: Optional[TransferStatus]) -> str:
        if status is None:
            return "absent"
        try:
            if status.state == TransferStatus.State.RUNNING:
                return "running"
            if status.state == TransferStatus.State.QUEUED:
                return "queued"
        except Exception:
            pass
        return "unknown"

    def _status_observations(self, file_id: str, statuses: Mapping[str, TransferStatus]) -> dict[str, object]:
        """Capture direct/root status observations without selecting authority."""
        child_path, child_pair_id = completion_file_path(file_id)
        direct_status = statuses.get(file_id)
        observations: dict[str, object] = {
            "direct_child_status_observed": self._status_state(direct_status),
        }
        if not isinstance(child_path, str):
            return observations
        for status in statuses.values():
            if status.file_id == file_id or status.path_pair_id != child_pair_id:
                continue
            root_path = status.name
            if not isinstance(root_path, str) or not child_path.startswith(root_path + os.sep):
                continue
            observations["root_status_observed"] = True
            observations["root_status_state"] = self._status_state(status)
            child_status_path = "/".join(child_path.split(os.sep)[1:])
            try:
                active_paths = status.get_active_file_transfer_states()
            except Exception:
                continue
            if any(active_name == child_status_path for active_name, _ in active_paths):
                observations["root_status_active_child_match"] = True
                observations["root_status_active_child_state"] = observations["root_status_state"]
            break
        return observations
