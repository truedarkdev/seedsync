"""Select and combine admitted Local evidence for model rendering."""

from collections.abc import Callable
from typing import Literal, NamedTuple, Protocol

from system import SystemFile

from .final_leaf_inventory import matches_portable_final_identity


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
    empty_stage_retention: Literal["selected", "retired", "counterless_mirror"] | None = None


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
    if retained.empty_stage_retention == "selected":
        return EffectiveLocalSelection("local", "selected_final_retained_over_empty_staging")
    if retained.empty_stage_retention == "retired":
        return EffectiveLocalSelection("local", "local_retained_over_empty_active_staging", True)
    if retained.empty_stage_retention == "counterless_mirror":
        return EffectiveLocalSelection("local", "local_retained_during_counterless_mirror", True)
    if retained.remote_indicates_newer is False:
        return EffectiveLocalSelection("local", "local_retained_over_active_staging")
    return EffectiveLocalSelection("active", "active_selected")


def has_staging_descendant(source: SystemFile) -> bool:
    return getattr(source, "is_staging", False) or any(
        has_staging_descendant(child) for child in source.iter_children()
    )


def has_staging_collision_descendant(source: SystemFile) -> bool:
    return source.has_staging_collision or any(
        has_staging_collision_descendant(child) for child in source.iter_children()
    )


def inspect_split_source_presence(source: SystemFile) -> SplitSourceEvidence:
    """Observe Stage first, retaining collision evidence for a Final-only tree."""
    collision = False

    def contains_stage(file: SystemFile) -> bool:
        nonlocal collision
        if file.is_staging:
            return True
        collision = collision or file.has_staging_collision
        for child in file.iter_children():
            if contains_stage(child):
                return True
        return False

    if contains_stage(source):
        return SplitSourceEvidence(staging_descendant=True)
    return SplitSourceEvidence(staging_descendant=False, collision_descendant=collision)


def matches_exact_remote_leaf(remote: SystemFile, other: SystemFile) -> bool:
    """Require equal raw scanner mtimes and sizes for two regular leaves."""
    remote_mtime, other_mtime = remote.mtime_ns, other.mtime_ns
    return not remote.is_dir and not other.is_dir and remote.size == other.size and \
        type(remote_mtime) is int and type(other_mtime) is int and remote_mtime == other_mtime


def prove_split_source(
        existing: SystemFile, remote: SystemFile, active: SystemFile | None, presence: SplitSourceEvidence, *,
        allow_portable: bool = False, observations: "SplitLeafObserver | None" = None,
) -> SplitSourceEvidence:
    """Complete an eligible split observation using the caller's portable authority."""
    portable_unshadowed_final = False

    def visit(local: SystemFile, source: SystemFile | None, stage: SystemFile | None,
              active_type_conflict: bool = False) -> bool:
        nonlocal portable_unshadowed_final
        if source is None or local.is_dir != source.is_dir:
            return False
        active_type_conflict = active_type_conflict or (stage is not None and stage.is_dir != local.is_dir)
        if not local.is_dir:
            strict = not local.is_staging and not local.has_staging_collision and matches_exact_remote_leaf(source, local)
            if observations is not None:
                try:
                    observations.split_leaf(source, local, strict)
                except Exception:
                    pass
            if allow_portable and stage is None and not active_type_conflict and not local.status_sidecar_ready:
                portable_unshadowed_final = portable_unshadowed_final or matches_portable_final_identity(source, local)
            return strict
        source_children = {child.name: child for child in source.iter_children()}
        active_children = {child.name: child for child in stage.iter_children()} \
            if allow_portable and stage is not None and not active_type_conflict else {}
        return any(visit(child, source_children.get(child.name), active_children.get(child.name), active_type_conflict)
                   for child in local.iter_children())

    strict_final = visit(existing, remote, active)
    collision = presence.collision_descendant
    if not strict_final and collision is None:
        collision = has_staging_collision_descendant(existing)
    return SplitSourceEvidence(presence.staging_descendant, collision, strict_final, portable_unshadowed_final)


def merge_split_local_tree(
        local: SystemFile, active: SystemFile, remote: SystemFile | None,
        observations: "SplitLeafObserver | None" = None,
) -> SystemFile:
    """Overlay Active Stage on the retained tree once the caller admits a split."""
    def merge(retained: SystemFile, stage: SystemFile | None, source: SystemFile | None) -> SystemFile | None:
        if stage is None:
            if source is None or retained.is_dir != source.is_dir:
                return None
            if not retained.is_dir:
                return retained if matches_portable_final_identity(source, retained) else None
        elif retained.is_dir != stage.is_dir:
            chosen = retained if source is not None and retained.is_dir == source.is_dir else stage
            result = chosen.copy()
            result.has_staging_collision = True
            return result

        if not retained.is_dir:
            assert stage is not None
            if source is None or retained.is_staging or not matches_exact_remote_leaf(source, retained):
                result = stage.copy()
                result.has_staging_collision = retained.has_staging_collision or stage.has_staging_collision
                result.name_lossy = retained.merged_name_loss(stage)
                return result
            # An overlapping Stage leaf needs its own exact identity. Portable
            # Final-only identity cannot reconcile a competing local pathname.
            result = retained.copy()
            result.name_lossy = retained.merged_name_loss(stage)
            stage_matches = matches_exact_remote_leaf(source, stage)
            result.has_staging_collision = not stage_matches
            if observations is not None:
                try:
                    observations.merged_leaf(source, stage, stage_matches)
                except Exception:
                    pass
            if stage.is_staging or stage.has_staging_origin is True:
                result.has_staging_origin = True
            return result

        source_children = {child.name: child for child in source.iter_children()} \
            if source is not None and source.is_dir else {}
        stage_children: dict[str, SystemFile] = {}
        if stage is not None:
            for child in stage.iter_children():
                if child.name in stage_children:
                    child = child.copy()
                    child.name_lossy = True
                stage_children[child.name] = child
        children = []
        for child in retained.iter_children():
            resolved = merge(child, stage_children.pop(child.name, None), source_children.get(child.name))
            if resolved is not None:
                children.append(resolved)
        if stage is None:
            return retained.copy(children, is_staging=False) if children or not retained.is_staging else None
        children.extend(stage_children.values())
        children.sort(key=lambda child: child.name)
        result = retained.copy(children, is_staging=retained.is_staging and stage.is_staging)
        result.name_lossy = retained.merged_name_loss(stage)
        if stage.is_staging or stage.has_staging_origin is True:
            result.has_staging_origin = True
        result.has_staging_collision = retained.has_staging_collision or stage.has_staging_collision
        return result

    merged = merge(local, active, remote)
    assert merged is not None
    return merged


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
                source.scan_incomplete or effective.scan_incomplete or \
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


class SplitLeafObserver(Protocol):
    """Optional observations from the existing split proof and merge walks."""

    def split_leaf(self, remote: SystemFile, local: SystemFile, strict_verified: bool) -> None: ...

    def merged_leaf(self, remote: SystemFile, active: SystemFile, active_matches_remote: bool) -> None: ...
