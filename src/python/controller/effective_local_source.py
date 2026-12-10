"""Choose which already-acquired Local evidence supplies a root model."""

from collections.abc import Callable
from typing import Literal, NamedTuple

from common.breadcrumb_trace import opaque_trace_correlation
from system import SystemFile

from .final_leaf_inventory import matches_portable_final_identity


class SplitLeafProof(NamedTuple):
    strict_final: bool
    portable_unshadowed_final: bool


class SplitSourceEvidence(NamedTuple):
    staging_descendant: bool | None = None
    collision_descendant: bool | None = None
    strict_final_leaf: bool | None = None
    portable_unshadowed_final: bool = False

    @property
    def requires_merge(self) -> bool:
        return bool(self.strict_final_leaf or self.portable_unshadowed_final or self.collision_descendant)


class RetainedSourceEvidence(NamedTuple):
    local_staging: bool = False
    local_authoritative: bool | None = None
    local_size_ge_active: bool | None = None
    remote_indicates_newer: bool | None = None
    retired_final_over_empty_stage: bool = False
    selected_final_over_empty_stage: bool = False
    counterless_mirror_final_over_empty_stage: bool = False


class EffectiveLocalSelection(NamedTuple):
    source: Literal["local", "active", "split"]
    reason: str
    retain_for_presentation_only: bool = False


def select_effective_local_source(
        split: SplitSourceEvidence, retained: RetainedSourceEvidence,
) -> EffectiveLocalSelection:
    if split.requires_merge:
        return EffectiveLocalSelection("split", "split_merge")
    if retained.local_staging:
        return EffectiveLocalSelection("local", "local_staging_retained")
    if retained.selected_final_over_empty_stage:
        return EffectiveLocalSelection("local", "selected_final_retained_over_empty_staging")
    if retained.retired_final_over_empty_stage:
        return EffectiveLocalSelection("local", "local_retained_over_empty_active_staging", True)
    if retained.counterless_mirror_final_over_empty_stage:
        return EffectiveLocalSelection("local", "local_retained_during_counterless_mirror", True)
    if retained.remote_indicates_newer is False:
        return EffectiveLocalSelection("local", "local_retained_over_active_staging")
    return EffectiveLocalSelection("active", "active_selected")


def has_staging_descendant(source: SystemFile) -> bool:
    return getattr(source, "is_staging", False) or any(
        has_staging_descendant(child) for child in source.iter_children()
    )


def effective_local_covers_completion(
        remote: SystemFile | None, local: SystemFile | None, *, terminal_collision: bool = False,
        collision_leaf_observer: Callable[[SystemFile, SystemFile, bool], None] | None = None,
) -> bool:
    """Check size coverage for ordinary completion or terminal collision classification.

    Terminal collision classification tolerates collision metadata and always
    requires matching leaves. Ordinary completion rejects collisions and
    retains the historical root-only aggregate Stage fallback.
    """
    def covers(source: SystemFile | None, effective: SystemFile | None,
               ancestor_has_collision: bool = False, *, root: bool = False) -> bool:
        if source is None or effective is None or source.is_dir != effective.is_dir or \
                (not terminal_collision and effective.has_staging_collision):
            return False
        if not source.is_dir:
            if collision_leaf_observer is not None:
                try:
                    collision_leaf_observer(source, effective, ancestor_has_collision or effective.has_staging_collision)
                except Exception:
                    pass
            return effective.size >= source.size
        local_children = {child.name: child for child in effective.iter_children()}
        remote_children = {child.name: child for child in source.iter_children()}
        # Some backends report a complete Stage total without a child scan.
        # Such a checkpoint cannot substitute for a nested remote subtree.
        if root and not terminal_collision and not local_children and effective.is_staging and effective.size >= source.size:
            return True
        if any((not terminal_collision and child.has_staging_collision) or has_staging_descendant(child)
               for name, child in local_children.items() if name not in remote_children):
            return False
        collision = collision_leaf_observer is not None and (ancestor_has_collision or effective.has_staging_collision)
        return all(covers(child, local_children.get(name), collision) for name, child in remote_children.items())

    return covers(remote, local, root=True)


def staged_source_covers_completion(remote: SystemFile | None, local: SystemFile | None) -> bool:
    """Check selected Stage source coverage before considering rendered leaves."""
    return remote is not None and local is not None and local.is_staging and \
        local.size >= remote.size and effective_local_covers_completion(remote, local)


class EffectiveLocalObservations:
    """Record bounded render observations without granting source authority."""

    def __init__(self, witness: dict | None, private_selection: dict | None) -> None:
        self._witness = witness
        self._private = private_selection

    def observes(self, file_id: str) -> bool:
        return self._witness is not None and file_id in self._witness.get("priority_roots", ())

    def selection(self, file_id: str, reason: str, split: SplitSourceEvidence = SplitSourceEvidence(),
                  retained: RetainedSourceEvidence = RetainedSourceEvidence()) -> None:
        if self._private is not None and file_id == self._private.get("root_id"):
            self._private["reason"] = reason
        witness = self._witness
        if witness is None or not self.observes(file_id):
            return
        selected = witness.setdefault("selection_by_root", {})
        if len(selected) >= witness.get("root_row_limit", 4) and file_id not in selected:
            return
        selected[file_id] = {
            "selection_reason": reason,
            "selection_guards": {
                "sd": split.staging_descendant,
                "cd": split.collision_descendant,
                "sv": split.strict_final_leaf,
                "lce": retained.local_authoritative,
                "sga": retained.local_size_ge_active,
                "rn": retained.remote_indicates_newer,
            },
        }

    def split_leaf(self, remote: SystemFile, local: SystemFile, strict_verified: bool) -> None:
        if self._witness is None:
            return
        split_leaf_facts = self._witness.setdefault("split_leaf_facts", {})
        remote_key = id(remote)
        if (local.is_staging and not local.has_staging_collision) or remote_key in split_leaf_facts or \
                len(split_leaf_facts) >= 8:
            return
        local_mtime_ns = local.mtime_ns
        remote_mtime_ns = remote.mtime_ns
        split_leaf_facts[remote_key] = {
            "local_present": True,
            "local_size": str(local.size) if type(local.size) is int else None,
            "local_mtime_ns": str(local_mtime_ns) if type(local_mtime_ns) is int else None,
            "local_mtime_known": type(local_mtime_ns) is int,
            "remote_size": str(remote.size) if type(remote.size) is int else None,
            "remote_mtime_ns": str(remote_mtime_ns) if type(remote_mtime_ns) is int else None,
            "remote_mtime_known": type(remote_mtime_ns) is int,
            "strict_verified": strict_verified,
            "portable_queue_exclusion_match": matches_portable_final_identity(remote, local),
            "provenance": "split_candidate_local_staging" if local.is_staging else "split_candidate_local",
            "local_object_ref": opaque_trace_correlation("system-root-object|{}".format(id(local))),
            "local_is_staging": local.is_staging,
            "local_has_staging_origin": local.has_staging_origin if type(local.has_staging_origin) is bool else None,
            "local_has_staging_collision": local.has_staging_collision,
            "local_collision_scope": "leaf" if local.has_staging_collision else "unknown",
        }

    def merged_leaf(self, remote: SystemFile, active: SystemFile, active_matches_remote: bool) -> None:
        if self._witness is None:
            return
        split_leaf_facts = self._witness.setdefault("split_leaf_facts", {})
        remote_key = id(remote)
        prior_facts = split_leaf_facts.get(remote_key)
        if not isinstance(prior_facts, dict):
            return
        active_mtime_ns = active.mtime_ns
        split_leaf_facts[remote_key] = {
            **prior_facts,
            "active_present": True,
            "active_matches_remote_identity": active_matches_remote,
            "active_object_ref": opaque_trace_correlation("system-root-object|{}".format(id(active))),
            "active_size": str(active.size) if type(active.size) is int else None,
            "active_mtime_ns": str(active_mtime_ns) if type(active_mtime_ns) is int else None,
            "active_is_staging": active.is_staging,
            "active_has_staging_origin": active.has_staging_origin if type(active.has_staging_origin) is bool else None,
            "active_has_staging_collision": active.has_staging_collision,
        }
