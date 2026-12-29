"""Optional rendering receipts, bounded signature history and publication epochs."""

from copy import copy
import json
import time
from logging import Logger
from typing import Dict, Optional, cast

from common.breadcrumb_trace import BreadcrumbTraceEmitter, model_trace_enabled as _breadcrumb_effectively_enabled
from common.breadcrumb_trace import opaque_trace_correlation
from model import ModelFile

from .root_decision_trace import TraceSignatureHistory
from .render_diagnostics import coalesce_key, defer_publication, record_render


def state_category(model_file: ModelFile) -> str:
    state = getattr(model_file, "state", None)
    name = getattr(state, "name", None)
    return name.lower() if isinstance(name, str) else "unknown"


class ModelRenderTrace:
    def __init__(self, logger: Logger) -> None:
        self.logger = logger
        self.cycle_id: int | None = None
        self.context: dict[str, object] = {}
        self.emitter: BreadcrumbTraceEmitter | None = None
        self.signatures = TraceSignatureHistory()
        self._lifecycle_enabled = False
        self._publication_enabled = False
        self._publication_epoch = 0
        self.build_kind = "full"

    def fork(self, logger: Logger) -> "ModelRenderTrace":
        """Keep a partial candidate's observations independent of the live trace."""
        branch = copy(self)
        branch.logger = logger
        branch.context = dict(self.context)
        branch.signatures = TraceSignatureHistory(self.signatures)
        branch.build_kind = "partial_candidate"
        return branch

    def set_emitter(self, emitter: Optional[BreadcrumbTraceEmitter]) -> None:
        """Attach the shared opt-in bounded breadcrumb emitter."""
        if emitter is not self.emitter:
            self._publication_enabled = False
            for signature_key in [
                    key for key in self.signatures
                    if key[1] == "remote_publication"
            ]:
                self.signatures.pop(signature_key, None)
            for signature_key in [
                    key for key in self.signatures
                    if key[0].startswith("local-source-adoption:")
            ]:
                self.signatures.pop(signature_key, None)
        self.emitter = emitter

    def set_cycle_context(self, context: Optional[dict[str, object]]) -> None:
        self.context = dict(context or {})

    def lifecycle_enabled(
            self, category: str = "model.lifecycle", level: str = "info",
    ) -> bool:
        emitter = self.emitter
        if emitter is None:
            self._lifecycle_enabled = False
            return False
        try:
            enabled = _breadcrumb_effectively_enabled(emitter, category, level)
        except Exception:
            enabled = False
        if enabled and not self._lifecycle_enabled:
            self.signatures.clear()
        self._lifecycle_enabled = enabled
        return enabled

    def presentation_enabled(self) -> bool:
        """Read the presentation category gate without changing trace state."""
        emitter = self.emitter
        if emitter is None:
            return False
        effective = getattr(emitter, "is_effectively_enabled", None)
        if not callable(effective):
            return False
        try:
            return effective("model.presentation", "info") is True
        except Exception:
            return False

    def publication_enabled(self) -> bool:
        """Require an explicit policy rule for bounded per-file diagnostics."""
        emitter = self.emitter
        if emitter is None:
            enabled = False
        elif not _breadcrumb_effectively_enabled(emitter, "model.publication", "info"):
            enabled = False
        else:
            configured = getattr(emitter, "is_explicitly_configured", None)
            try:
                enabled = callable(configured) and configured("model.publication") is True
            except Exception:
                enabled = False
        if enabled and not self._publication_enabled:
            self._publication_epoch += 1
            for signature_key in [
                    key for key in self.signatures
                    if key[1] == "remote_publication"
            ]:
                self.signatures.pop(signature_key, None)
        self._publication_enabled = enabled
        return enabled

    def queue_exclusion(
            self, file_id: str, details: dict[str, object],
    ) -> None:
        """Emit one bounded, identity-free Queue exclusion decision."""
        if not self.lifecycle_enabled("queue.exclusion", "info"):
            return
        breadcrumb = self.emitter
        if breadcrumb is None:
            return
        correlation = "fractional-mtime:{}".format(opaque_trace_correlation(file_id))
        try:
            breadcrumb.record(
                "model_builder",
                "queue_exclusion_decision",
                details,
                stage="queue_exclusion",
                event_type="diagnostic",
                category="queue.exclusion",
                level="info",
                corr_id=correlation,
                trace_scope="flow",
            )
        except Exception:
            self.logger.debug("Ignoring Queue exclusion breadcrumb failure", exc_info=True)

    @staticmethod
    def _visible_state(model_file: ModelFile) -> str:
        """Mirror the web presentation arbitration for diagnostic comparison."""
        if model_file.local_present and not model_file.remote_has_transferable_content:
            return "local_only"
        has_display_union = model_file.display_size_total is not None and \
            model_file.display_transferred_size is not None
        has_complete_display_union = model_file.display_size_total is not None and \
            model_file.display_transferred_size is not None and \
            model_file.display_size_total > 0 and \
            model_file.display_transferred_size >= model_file.display_size_total
        progress_total = model_file.display_size_total if has_display_union else model_file.remote_size
        progress_transferred = model_file.display_transferred_size \
            if has_display_union else model_file.transferred_size
        has_complete_progress = model_file.complete_local_coverage and \
            (not has_display_union or has_complete_display_union) and \
            not model_file.explicitly_stopped
        has_retained_progress = (
            model_file.remote_has_transferable_content
            and (progress_total or 0) > 0
            and ((progress_transferred or 0) > 0 or (model_file.download_progress or 0) > 0)
        )
        if model_file.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADED) and \
                model_file.explicitly_stopped and not model_file.final_move_succeeded:
            return "stopped"
        if model_file.state == ModelFile.State.DEFAULT:
            if has_complete_progress:
                return "downloaded"
            if has_retained_progress:
                return "stopped"
        if model_file.state == ModelFile.State.DOWNLOADED and model_file.final_move_succeeded:
            return "move_succeeded"
        return state_category(model_file)

    def presentation_anomaly(self, model_file: ModelFile) -> None:
        """Emit identity-free evidence for a raw/visible or root/child split."""
        if not self.presentation_enabled():
            return

        child_counts = {
            "total": 0,
            "remote_only": 0,
            "local_only": 0,
            "both": 0,
            "downloaded_presentation": 0,
            "local_only_presentation": 0,
        }
        root_remote_present = bool(model_file.remote_present)
        root_local_present = bool(model_file.local_present)
        child_presence_split = False
        max_children = 256
        for index, child in enumerate(model_file.iter_child_presentations()):
            if index >= max_children:
                break
            child_counts["total"] += 1
            child_remote_present = bool(child.remote_present)
            child_local_present = bool(child.local_present)
            if child_remote_present and child_local_present:
                child_counts["both"] += 1
            elif child_remote_present:
                child_counts["remote_only"] += 1
            elif child_local_present:
                child_counts["local_only"] += 1
            child_presence_split |= (
                child_remote_present != root_remote_present or
                child_local_present != root_local_present
            )
            child_visible_state = self._visible_state(child)
            if child_visible_state == "downloaded":
                child_counts["downloaded_presentation"] += 1
            elif child_visible_state == "local_only":
                child_counts["local_only_presentation"] += 1

        derived_visible_state = self._visible_state(model_file)
        raw_state = state_category(model_file)
        if raw_state == derived_visible_state and not child_presence_split:
            return

        details: dict[str, object] = {
            "schema": "model_builder.model_presentation.v1",
            "version": 1,
            "raw_state": raw_state,
            "derived_visible_state": derived_visible_state,
            "presence": {
                "remote_present": root_remote_present,
                "local_present": root_local_present,
                "root_child_split": child_presence_split,
            },
            "transferable": bool(model_file.remote_has_transferable_content),
            "coverage": bool(model_file.complete_local_coverage),
            "stopped": bool(model_file.explicitly_stopped),
            "child_counts": child_counts,
        }
        try:
            breadcrumb = self.emitter
            if breadcrumb is not None:
                record_render(
                    breadcrumb,
                    "model_presentation_anomaly",
                    details,
                    stage="model_presentation",
                    event_type="diagnostic",
                    category="model.presentation",
                    level="info",
                    corr_id=opaque_trace_correlation(model_file.file_id),
                    trace_scope="flow",
                )
        except Exception:
            self.logger.debug("Ignoring model presentation breadcrumb failure", exc_info=True)

    def persist_row(
            self, event: str, model_file: ModelFile, details: dict[str, object],
    ) -> None:
        """Emit deduplicated generic persist-arbitration evidence under the shared gate."""
        self.persist_file(event, model_file.file_id, details)

    def persist_file(
            self, event: str, file_id: str, details: dict[str, object],
    ) -> None:
        """Retain a subject's opaque correlation even when a candidate lost it."""
        if not self.lifecycle_enabled("lifecycle.persist", "info"):
            return
        try:
            signature_details = details
            if event in ("model_candidate", "model_live_publication"):
                if defer_publication(self.emitter, event, file_id, details):
                    return
                signature_details = {
                    key: value for key, value in details.items()
                    if key not in ("candidate_version", "live_version")
                }
            signature = json.dumps(signature_details, sort_keys=True, default=str)
            signature_key = (file_id, event)
            if self.signatures.get(signature_key) == "retained:" + signature:
                self.signatures.move_to_end(signature_key)
                return
            breadcrumb = self.emitter
            if breadcrumb is not None:
                outcome = record_render(
                    breadcrumb, event, {**details, "monotonic_ms": int(time.monotonic_ns() / 1_000_000)},
                    stage="persist_authority", event_type="diagnostic",
                    category="lifecycle.persist", level="info",
                    corr_id=opaque_trace_correlation(file_id), trace_scope="flow",
                    _coalesce_key=coalesce_key(
                        event, "persist_authority", opaque_trace_correlation(file_id), signature_details,
                    ),
                )
                # Enqueued signatures are bounded bookkeeping only; they are
                # never used to suppress retry. The collector coalesces them
                # using the private opaque key above.
                self._remember_signature(signature_key, signature, outcome == "retained")
                return
            self._remember_signature(signature_key, signature, True)
        except Exception:
            self.logger.debug("Ignoring lifecycle persist breadcrumb failure", exc_info=True)

    def begin_cycle(self, cycle_id: int) -> None:
        self.cycle_id = cycle_id
        self.context = {}

    def cycle_event(self, event: str, payload: dict[str, object]) -> None:
        if not self.lifecycle_enabled():
            return
        resolved_identity = payload.get("resolved_identity")
        resolved_identity_dict = cast(Dict[object, object], resolved_identity) \
            if isinstance(resolved_identity, dict) else None
        file_id_value = payload.get("file_id")
        if not isinstance(file_id_value, str) and resolved_identity_dict is not None:
            file_id_value = resolved_identity_dict.get("file_id")
        file_id = file_id_value if isinstance(file_id_value, str) else None
        if file_id is None:
            return
        trace_payload: dict[str, object] = {
            "cycle": self.cycle_id,
            "event": event,
            "context": dict(self.context),
        }
        trace_payload.update(payload)
        signature_payload = dict(trace_payload)
        signature_payload.pop("cycle", None)
        try:
            signature = json.dumps(signature_payload, sort_keys=True, default=str)
        except Exception:
            signature = repr(signature_payload)
        signature_key = (file_id, event)
        previous_signature = self.signatures.get(signature_key)
        if previous_signature == "retained:" + signature:
            # Keep recently used keys near the tail while preserving one
            # signature per canonical file/event pair.
            self.signatures.move_to_end(signature_key)
            return
        breadcrumb = self.emitter
        if breadcrumb is not None:
            final_model = payload.get("final_model")
            details: dict[str, object] = {
                "event": event,
                "cycle": self.cycle_id,
                "file_id": file_id,
                "context": dict(self.context),
                "update_context": payload.get(
                    "update_context",
                    dict(self.context),
                ),
            }
            safe_detail_keys = (
                "model_source",
                "update_context",
                "snapshot_source",
                "recent_snapshot_present",
                "retained_snapshot_present",
                "resolved_identity",
                "raw_lftp_status",
                "matched_local",
                "local_freshness",
                "local_data_role",
                "local_size_apparent",
                "local_size_allocated",
                "presence",
                "arbitration_source",
                "stopped",
                "inherited_remote_queued_child_count",
            )
            for key in safe_detail_keys:
                if key in payload:
                    details[key] = payload[key]
            if isinstance(final_model, dict):
                details["final_model"] = final_model
            try:
                breadcrumb_stage = {
                    "arbitration": "model_arbitration",
                    "no_rebuild": "model_no_rebuild",
                    "target_not_rendered": "model_target_not_rendered",
                }.get(event, "model_trace")
                outcome = breadcrumb.record(
                    "model_builder",
                    "stop_resume_trace",
                    details,
                    stage=breadcrumb_stage,
                    event_type="diagnostic",
                    category="model.lifecycle",
                    level="info",
                    corr_id="stop-resume:{}:{}".format(
                        file_id,
                        self.cycle_id,
                    ),
                    file_id=file_id,
                    trace_scope="flow",
                    _coalesce_key=opaque_trace_correlation(signature),
                )
                self._remember_signature(signature_key, signature, outcome == "retained")
            except Exception:
                self.logger.debug("Ignoring stop/resume breadcrumb emission failure", exc_info=True)

    def _remember_signature(
            self, signature_key: tuple[str, str], signature: str, retained: bool,
    ) -> None:
        """Bound signature bookkeeping; only retained entries suppress retries."""
        self.signatures.remember(signature_key, signature, retained)

    def publication(
            self, file_id: str, model_file: ModelFile, result: str, reason: str,
    ) -> None:
        """Bounded, opaque evidence for a final model visibility decision."""
        if not self.publication_enabled():
            return
        details = {
            "schema": "model.remote_publication.v1",
            "pair_scope": "scoped" if model_file.path_pair_id else "unscoped",
            "remote": "present" if model_file.remote_present else "absent",
            "local": "present" if model_file.local_present else "absent",
            "transferable": bool(model_file.remote_has_transferable_content),
            "snapshot_kind": "model",
            "snapshot_provenance": self.build_kind,
            "trace_epoch": self._publication_epoch,
            "result": result,
            "reason": reason,
            "remote_decision": "suppressed" if result == "suppressed" else
            "retained" if model_file.remote_present else "dropped",
        }
        signature = json.dumps(details, sort_keys=True)
        signature_key = (file_id, "remote_publication")
        if self.signatures.get(signature_key) == "retained:" + signature:
            return
        try:
            outcome = self.emitter.record(
                "model_builder", "remote_publication", details,
                stage="model_remote_publication", event_type="diagnostic",
                category="model.publication", level="info",
                corr_id=opaque_trace_correlation(file_id), trace_scope="flow",
                _coalesce_key=coalesce_key(
                    "remote_publication", "model_remote_publication", opaque_trace_correlation(file_id), details,
                ),
            )
            self._remember_signature(signature_key, signature, outcome == "retained")
        except Exception:
            self.logger.debug("Ignoring remote publication breadcrumb failure", exc_info=True)

    def reused_local_rows(self, count: int) -> None:
        """A reused scan-only folder has no new lifecycle decision to report."""
        try:
            if self.emitter is not None and self.publication_enabled():
                record_render(
                    self.emitter, "local_folders_reused", {"count": count, "build": self.build_kind},
                    stage="model_remote_publication", event_type="diagnostic", category="model.publication",
                    level="info", corr_id="model_build", trace_scope="aggregate",
                )
        except Exception:
            self.logger.debug("Ignoring folder reuse breadcrumb failure", exc_info=True)

    def published_root(self, root_file: ModelFile) -> None:
        """Record the root that survived final visibility arbitration."""
        if not self.publication_enabled():
            return
        self.publication(
            self._publication_identity(root_file), root_file,
            "published", "visible_model",
        )

    @staticmethod
    def _publication_identity(model_file: ModelFile) -> str:
        """Rebuild the canonical identity without invoking ModelFile's hot property."""
        full_path = model_file.full_path
        if model_file.path_pair_id is None:
            return full_path
        return json.dumps([model_file.path_pair_id, full_path], separators=(",", ":"))
