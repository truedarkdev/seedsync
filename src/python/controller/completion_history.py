"""Reconcile durable history against the just-published candidate and scan coverage."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import AbstractSet, TYPE_CHECKING

from model import Model, ModelFile
from model.file import rendered_descendant_matches

from .persist_keys import model_marker_parts, stale_marker_ids

if TYPE_CHECKING:
    from .automatic_move import AutomaticMoveMarkers
    from .model_builder import ModelBuilder


def completed_scopes(enabled: set[str], *scans: object) -> set[str]:
    covered = enabled.copy()
    for scan in scans:
        if getattr(scan, "is_progress", False):
            covered.intersection_update(getattr(scan, "completed_path_pair_ids", ()))
    return covered


@dataclass(frozen=True, slots=True)
class CompletionHistory:
    """A marker may disappear only after both scans cover its pair.

    Rendered descendants protect successful placements, but cannot keep a
    missing root's retry budget or extraction alive.
    """

    failed: set[str]
    downloaded: set[str]
    timestamps: set[str]
    final: set[str]
    extracted: set[str]
    deleted: set[str]
    pairs: set[str]

    @classmethod
    def reconcile(cls, model: Model, markers: AutomaticMoveMarkers, pairs: set[str]) -> CompletionHistory:
        persist = markers.persist
        active = model.get_file_ids()
        pending = markers.pending.snapshot().file_ids
        deleted = {key for key in persist.extracted_file_names
                   if key in active and model.get_file(key).state == ModelFile.State.DELETED}
        timestamps = getattr(persist, "downloaded_timestamps", {})
        successful = set(persist.downloaded_file_names).union(timestamps, persist.final_move_succeeded_file_names)
        rendered = cls.rendered_ids(model, successful, active, pending, pairs)
        stale = stale_marker_ids(successful, active | rendered if rendered else active, pending, pairs)
        roots = stale_marker_ids(set(persist.move_failure_counts).union(persist.extracted_file_names),
                                 active, pending, pairs)
        return cls(roots.intersection(persist.move_failure_counts),
                   stale.intersection(persist.downloaded_file_names),
                   stale.intersection(timestamps),
                   stale.intersection(persist.final_move_succeeded_file_names),
                   roots.intersection(persist.extracted_file_names) | deleted, deleted, pairs)

    def apply(self, markers: AutomaticMoveMarkers, builder: ModelBuilder) -> None:
        """Invalidate each affected builder input once, even for overlapping sets."""
        persist = markers.persist
        if self.extracted:
            persist.extracted_file_names.difference_update(self.extracted)
            builder.set_extracted_files(persist.extracted_file_names)
        if self.failed:
            for key in self.failed:
                persist.move_failure_counts.pop(key, None)
                markers.retries.reset(key)
            builder.set_move_failed_files(markers.failed_files())
        if self.final:
            persist.final_move_succeeded_file_names.difference_update(self.final)
        if self.downloaded:
            persist.downloaded_file_names.difference_update(self.downloaded)
            builder.set_downloaded_files(persist.downloaded_file_names)
        if self.downloaded or self.timestamps:
            timestamps = getattr(persist, "downloaded_timestamps", {})
            for key in self.timestamps:
                timestamps.pop(key, None)
            builder.set_downloaded_timestamps({
                key: value for key, value in timestamps.items() if model_marker_parts(key, self.pairs) is not None
            })

    @classmethod
    def rendered_ids(
            cls,
            model: Model,
            markers: set[str],
            active_model_ids: set[str],
            pending_ids: AbstractSet[str],
            path_pair_ids: set[str],
    ) -> set[str]:
        present: set[str] = set()
        unresolved: set[str] = set()
        # Child iterators scan siblings linearly. Bound all probes in the
        # batch before falling back to one walk for the remaining markers.
        remaining_child_probes = 256
        for marker in markers:
            if marker in active_model_ids or marker in pending_ids:
                continue
            parts = model_marker_parts(marker, path_pair_ids)
            if parts is None:
                continue
            if type(model) is Model and remaining_child_probes:
                pair_id, path = parts
                root_name, sep, tail = path.partition(os.sep)
                root_id = ModelFile.build_file_id(root_name, pair_id)
                if sep and model.has_root_file(root_id):
                    found, remaining_child_probes = rendered_descendant_matches(
                        model.get_file(root_id), tail.split(os.sep), marker, require_unique=False,
                        child_probes=remaining_child_probes,
                    )
                    if found:
                        present.add(marker)
                        continue
            # An indexed miss does not prove absence for irregular rendered paths.
            unresolved.add(marker)
        if unresolved:
            present.update(cls._descendants(model, unresolved))
        return present

    @staticmethod
    def _descendants(model: Model, unresolved: set[str]) -> set[str]:
        """Check unresolved marker identities together in one tree walk."""
        present: set[str] = set()
        frontier = [
            child
            for root_file_id in model.get_file_ids()
            for child in model.get_file(root_file_id).get_children()
        ]
        while frontier:
            file = frontier.pop()
            file_id = file.file_id
            if file_id in unresolved:
                present.add(file_id)
                if len(present) == len(unresolved):
                    break
            frontier.extend(file.get_children())
        return present
