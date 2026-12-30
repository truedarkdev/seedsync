"""Track pending render inputs and admit exact root-only rebuilds."""

from collections import Counter
from collections.abc import Callable, Mapping, Set
from typing import Optional

from common.performance_diagnostics import (
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
    MODEL_BUILDER_INVALIDATION_CLEAR,
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
    MODEL_BUILDER_INVALIDATION_EXPLICIT,
    MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES,
    MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
    MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
    MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS,
    MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES,
    MODEL_BUILDER_INVALIDATION_REMOTE_FILES,
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS,
    MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES,
)
from model.transfer import TransferStatus
from model import ModelFile

from .live_progress_projection import known_roots
from .model_row_projection import completion_file_path


# Diagnostics expose only these generic classes, never the invalidation
# constants themselves.  The order below is the stable precedence exported by
# ``active_transfer_delta_diagnostics``.
_ACTIVE_TRANSFER_DELTA_REJECTION_CATEGORY_ORDER = (
    "scan", "lifecycle", "status", "root_identity", "ambiguity", "authority", "overlay", "unknown",
)
_ACTIVE_TRANSFER_DELTA_STATUS_MATCH_KEYS = frozenset({
    "raw_status_match", "filtered_status_match", "canonical_match",
    "file_id_match", "pair_match",
})
INVALIDATION_CATEGORIES = {
    MODEL_BUILDER_INVALIDATION_LOCAL_FILES: "scan",
    MODEL_BUILDER_INVALIDATION_REMOTE_FILES: "scan",
    MODEL_BUILDER_INVALIDATION_LOCAL_ROOT_PATHS: "scan",
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES: "status",
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES: "status",
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS: "lifecycle",
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_EXTRACT_STATUSES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_MOVE_FAILED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_FINAL_MOVE_SUCCEEDED_FILES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_VALIDATION_STATUSES: "lifecycle",
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS: "overlay",
    MODEL_BUILDER_INVALIDATION_UNKNOWN_LOCAL_PAIRS: "unknown",
    MODEL_BUILDER_INVALIDATION_CLEAR: "authority",
    MODEL_BUILDER_INVALIDATION_EXPLICIT: "authority",
}



ACTIVE_INPUTS = frozenset({
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
    MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
    MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
})

class RenderInvalidations:
    def __init__(self) -> None:
        self.reasons: set[str] = set()
        self.tokens: dict[int, tuple[str, frozenset[str] | None]] = {}
        self.next_token = 0
        self.status_touched: set[str] = set()
        self.active_touched: set[str] = set()
        self.status_regressed: set[str] = set()
        self.selector_failure: str | None = None
        self.missing_status_match: dict[str, bool] | None = None
        self.overlay_admission = "not_attempted"
        self.strict_progress: set[str] = set()
        self.direct_progress: set[str] = set()
        self.direct_failure: str | None = None
        self.deferred_active: set[str] = set()
        self.blocked_active: set[str] = set()
        self.structural_blocked_active: set[str] = set()

    def add(
            self,
            counter: str,
            touched_lftp_root_file_ids: Optional[Set[str]] = None,
            touched_active_root_file_ids: Optional[Set[str]] = None,
            affected_file_ids: Optional[Set[str]] = None,
    ) -> int:
        self.reasons.add(counter)
        if counter == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES and touched_lftp_root_file_ids:
            self.status_touched.update(touched_lftp_root_file_ids)
        if counter == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES and touched_active_root_file_ids:
            self.active_touched.update(touched_active_root_file_ids)
        self.next_token += 1
        token = self.next_token
        if affected_file_ids is None:
            if counter == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES:
                affected_file_ids = touched_lftp_root_file_ids
            elif counter == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES:
                affected_file_ids = touched_active_root_file_ids
        self.tokens[token] = (
            counter,
            None if affected_file_ids is None else frozenset(affected_file_ids),
        )
        return token

    def current_for(self, revision: int, roots: Set[str]) -> bool:
        """Only a provably disjoint progress update may cross a prepared render."""
        if revision == self.next_token:
            return True
        for token in range(revision + 1, self.next_token + 1):
            event = self.tokens.get(token)
            if event is None or event[0] != MODEL_BUILDER_INVALIDATION_LFTP_STATUSES or not event[1]:
                return False
            for key in event[1]:
                path, pair = completion_file_path(key)
                if (not path or key in roots or ModelFile.build_file_id(path.split("/")[0], pair) in roots):
                    return False
        return True

    def consume(self, consumed: Set[int]) -> None:
        for token in consumed:
            self.tokens.pop(token, None)
        self.reasons.clear()
        self.status_touched.clear()
        self.active_touched.clear()
        for reason, ids in self.tokens.values():
            self.reasons.add(reason)
            if ids and reason == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES:
                self.status_touched.update(ids)
            if ids and reason == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES:
                self.active_touched.update(ids)
        self.status_regressed.intersection_update(self.status_touched)
        self.selector_failure = None
        self.missing_status_match = None

    def consume_overlay(self, *, preserve_active_scan: bool) -> None:
        """Consume projected status changes, retaining any deferred scan work."""
        if preserve_active_scan:
            # The root-only projection consumes the LFTP status snapshot, but
            # it does not render the active scan tree. Keep the active scan
            # dirty so a later topology/lifecycle change still reaches the
            # authoritative reconciliation path. Coalesce repeated active
            # cadence tokens: the latest scan supersedes earlier counter/mtime
            # observations while the source remains in the same safe shape.
            remaining_tokens = {
                token: event for token, event in self.tokens.items()
                if event[0] != MODEL_BUILDER_INVALIDATION_LFTP_STATUSES
            }
            active_tokens = {
                token: event for token, event in remaining_tokens.items()
                if event[0] == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES
            }
            if active_tokens:
                latest_active_token = max(active_tokens)
                remaining_tokens = {
                    token: event for token, event in remaining_tokens.items()
                    if event[0] != MODEL_BUILDER_INVALIDATION_ACTIVE_FILES
                } | {
                    latest_active_token: active_tokens[latest_active_token],
                }
            self.tokens = remaining_tokens
            self.reasons = {
                reason for reason, _ in remaining_tokens.values()
            }
        else:
            self.reasons.clear()
            self.tokens.clear()
        self.status_touched.clear()
        self.strict_progress.clear()
        if not preserve_active_scan:
            self.active_touched.clear()
            self.direct_progress.clear()
            self.deferred_active.clear()
        self.status_regressed.clear()

    def diagnostics(
            self, root_file_ids: Optional[Set[str]] = None,
            status_missing_provenance: Optional[dict[str, object]] = None, *,
            globally_safe: Callable[[Set[str]], bool],
    ) -> dict[str, object]:
        """Return identity-free bounded evidence for a rejected root delta."""
        categories = {
            INVALIDATION_CATEGORIES[reason]
            for reason in self.reasons
            if reason in INVALIDATION_CATEGORIES
        }
        if self.status_regressed:
            categories.add("status")
        if self.active_touched and not self.status_touched:
            categories.add("root_identity")
        diagnostic_root_ids = set(root_file_ids or set())
        if not diagnostic_root_ids:
            diagnostic_root_ids.update(self.status_touched)
            diagnostic_root_ids.update(self.active_touched)
            for reason, affected in self.tokens.values():
                if affected is not None:
                    if reason == MODEL_BUILDER_INVALIDATION_LOCAL_FILES:
                        for file_id in affected:
                            path, pair_id = completion_file_path(file_id)
                            if path is not None:
                                diagnostic_root_ids.add(ModelFile.build_file_id(path.split("/")[0], pair_id))
                    else:
                        diagnostic_root_ids.update(affected)
        # Mirror the selector's global-safety condition: a legacy marker is
        # ambiguous only when it applies to a selected/touched root and that
        # name has non-unique source/status visibility.
        if diagnostic_root_ids and not globally_safe(
                diagnostic_root_ids,
        ):
            categories.add("ambiguity")
        result: dict[str, object] = {
            "invalidation_reasons": sorted(self.reasons),
            "rejection_categories": [
                category for category in _ACTIVE_TRANSFER_DELTA_REJECTION_CATEGORY_ORDER
                if category in categories
            ],
            "selector_failure": self.selector_failure,
            "lftp_touched_count": len(self.status_touched),
            "active_touched_count": len(self.active_touched),
            "lftp_regressed_count": len(self.status_regressed),
            "pending_token_count": len(self.tokens),
            "token_reason_counts": dict(sorted(Counter(reason for reason, _ in self.tokens.values()).items())),
        }
        if self.selector_failure == "status_missing" and \
                isinstance(status_missing_provenance, dict):
            provenance = dict(status_missing_provenance)
            if self.missing_status_match is not None:
                provenance.update(self.missing_status_match)
            result["status_missing_provenance"] = provenance
        return result

    def poll_receipt(self) -> dict[str, object]:
        """Return bounded pre-scan active-delta inputs for an opt-in poll trace."""
        return {
            "builder_pending_active_delta": self.has_active_inputs(),
            "builder_active_touched_count_bucket": self._count_bucket(
                len(self.active_touched),
            ),
            "builder_lftp_touched_count_bucket": self._count_bucket(
                len(self.status_touched),
            ),
        }

    @staticmethod
    def _count_bucket(count: int) -> str:
        return "0" if count < 1 else "1" if count == 1 else "2-4" if count <= 4 else "5+"

    def select_roots(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], *,
            status_match_evidence: Optional[Callable[[str, Optional[str]], Mapping[str, object]]] = None,
            statuses: Mapping[str, TransferStatus], stopped: Set[str],
            root_pair: Callable[[str], str | None], globally_safe: Callable[[Set[str]], bool],
    ) -> Optional[set[str]]:
        """Return roots eligible for a transfer-lifecycle partial publication.

        Status disappearance, a new status-only root, or any invalidation
        outside live status, active-scan, and stopped-state inputs requires the
        normal full model build.  In particular, this method never grants
        partial authority to remove a root.
        """
        self.selector_failure = None
        self.missing_status_match = None

        def reject(reason: str, file_id: Optional[str] = None) -> None:
            self.selector_failure = reason
            if reason == "status_missing" and file_id is not None and callable(status_match_evidence):
                try:
                    evidence = status_match_evidence(file_id, root_pair(file_id))
                except Exception:
                    evidence = None
                if isinstance(evidence, Mapping):
                    self.missing_status_match = {
                        key: value for key, value in evidence.items()
                        if key in _ACTIVE_TRANSFER_DELTA_STATUS_MATCH_KEYS and type(value) is bool
                    }
            return None

        if not self.only_active_inputs():
            return reject("invalid_invalidation_scope")
        file_ids = set(self.status_touched)
        file_ids.update(self.active_touched)
        file_ids.update(
            file_id
            for reason, affected in self.tokens.values()
            if reason in {
                MODEL_BUILDER_INVALIDATION_STOPPED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
                MODEL_BUILDER_INVALIDATION_CONFIRMED_LOCAL_DELETIONS,
            } and affected is not None
            for file_id in affected
        )
        if callable(known_root_file_ids):
            try:
                roots_known = all(known_root_file_ids(file_id) for file_id in file_ids)
            except Exception:
                roots_known = False
        else:
            roots_known = file_ids.issubset(known_root_file_ids)
        if not file_ids:
            return reject("no_selected_roots")
        if not roots_known:
            return reject("unknown_root")
        stopped_file_ids = {
            file_id for file_id in file_ids if file_id in stopped
        }
        if MODEL_BUILDER_INVALIDATION_LFTP_STATUSES in self.reasons:
            for file_id in self.status_touched:
                status = statuses.get(file_id)
                if status is None and file_id in stopped_file_ids:
                    continue
                if status is None:
                    return reject("status_missing", file_id)
                if status.file_id != file_id:
                    return reject("status_file_id_mismatch")
                if status.state not in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING):
                    return reject("status_not_queued_or_running")
        # Inspect the current status shape before the aggregate regression
        # marker. A fresh empty poll is both a regression and a missing row,
        # but ``status_missing`` carries the bounded poll-match provenance
        # needed to explain why the active delta failed closed. Present
        # non-running transitions retain the broader regression reason.
        if self.status_regressed.intersection(file_ids).difference(stopped_file_ids):
            return reject("lftp_regressed")
        if not globally_safe(file_ids):
            return reject("ambiguous_global_visibility")
        return file_ids

    def has_active_inputs(self) -> bool:
        """Cheap hot-path gate; does not inspect model roots or source maps."""
        return bool(self.reasons.intersection(ACTIVE_INPUTS))

    def only_live_progress(self) -> bool:
        """Whether no non-progress authority is pending.

        This is a read-only gate for the Model-owned LFTP root-counter
        projection.  It deliberately neither admits a builder delta nor
        consumes/coalesces any pending invalidation token.
        """
        return self.reasons.issubset({
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
        })

    def only_live_progress_with_active_scan(self) -> bool:
        """Whether an active scan is the sole non-LFTP pending input."""
        return MODEL_BUILDER_INVALIDATION_ACTIVE_FILES in self.reasons and \
            self.only_live_progress()

    def regular_rebuild(self, key: str, *, retiring_peer: bool = False) -> bool:
        """A disjoint scan or explicit request remains due after the read."""
        return (key in self.status_touched and key not in self.status_regressed
                and key not in self.structural_blocked_active
                and (not self.only_active_inputs() or (
                    retiring_peer and self.reasons == {MODEL_BUILDER_INVALIDATION_LFTP_STATUSES}))
                and self.reasons.issubset({
                    MODEL_BUILDER_INVALIDATION_EXPLICIT, MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
                    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, MODEL_BUILDER_INVALIDATION_LOCAL_FILES,
                    MODEL_BUILDER_INVALIDATION_REMOTE_FILES, MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                    MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS,
                })
                and all(ids is not None and key not in ids for reason, ids in self.tokens.values()
                        if reason in (MODEL_BUILDER_INVALIDATION_DOWNLOADED_FILES,
                                      MODEL_BUILDER_INVALIDATION_DOWNLOADED_TIMESTAMPS)))

    def only_active_inputs(self) -> bool:
        """Whether live transfer inputs are the only outstanding invalidation.

        Progressive scan roots and a live-status repaint can then be published
        independently in the same controller tick without walking unrelated
        retained roots.
        """
        return bool(self.reasons) and self.reasons.issubset(ACTIVE_INPUTS)

    def overlay_roots(
            self, known_root_file_ids: Set[str] | Callable[[str], bool], globally_safe: Callable[[Set[str]], bool],
    ) -> set[str] | None:
        """Admit only status and equivalent active-scan changes to root counters."""
        def reject(outcome: str) -> None:
            self.overlay_admission = outcome

        direct_root_ids = self.direct_progress.intersection(
            self.status_touched,
        )
        direct_active_input = self.reasons == {
            MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            MODEL_BUILDER_INVALIDATION_ACTIVE_FILES,
        } and direct_root_ids == self.direct_progress and \
            bool(direct_root_ids) and \
            self.active_touched.intersection(
                direct_root_ids,
            ) == direct_root_ids
        if self.reasons != {MODEL_BUILDER_INVALIDATION_LFTP_STATUSES} and not direct_active_input:
            non_lftp_reasons = self.reasons.difference({
                MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
            })
            generic_categories = {
                INVALIDATION_CATEGORIES.get(reason)
                for reason in non_lftp_reasons
            }
            generic_categories.discard(None)
            # ``status`` is intentionally not promoted here: only LFTP status
            # has root-total authority; active-scan status remains a mixed
            # source and must not look like a safe LFTP admission reason.
            category_outcomes = {
                "scan": "invalidation_scan",
                "lifecycle": "invalidation_lifecycle",
                "overlay": "invalidation_overlay",
                "authority": "invalidation_authority",
                "unknown": "invalidation_unknown",
            }
            if non_lftp_reasons and len(generic_categories) == 1 and \
                    next(iter(generic_categories)) in category_outcomes:
                reject(category_outcomes[next(iter(generic_categories))])
            elif non_lftp_reasons:
                reject("invalidation_mixed")
            else:
                reject("invalidation_scope")
            return None
        root_ids = direct_root_ids if direct_active_input else set(self.status_touched)
        if self.blocked_active.intersection(root_ids):
            reject("invalidation_scan")
            return None
        if not root_ids or self.status_regressed.intersection(root_ids):
            reject("roots")
            return None
        if not known_roots(root_ids, known_root_file_ids):
            reject("unknown_root")
            return None
        if not globally_safe(root_ids):
            reject("global_safety")
            return None
        if not direct_active_input and \
                self.strict_progress != self.status_touched:
            reject("invalidation_scope")
            return None
        return root_ids
