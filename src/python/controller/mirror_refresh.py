"""Keep confirmed Final siblings visible while a running mirror refreshes Local."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Set
from dataclasses import dataclass, field
from typing import NamedTuple

from model import ModelFile
from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from .lftp_status_intake import PendingMeasurement
from .model_row_projection import completion_file_path
from .final_leaf_inventory import children_by_identity, exact_scan_name, matches_portable_final_identity


class MirrorObservation(NamedTuple):
    local: SystemFile
    observed: SystemFile
    session: str
    epoch: int
    job: int


@dataclass(frozen=True, slots=True)
class MirrorRefresh:
    """Bind the preceding complete scan to the same active transfer. Never supply scan proof."""

    bound: Mapping[str, MirrorObservation] = field(default_factory=dict)
    refreshing: frozenset[str] = frozenset()

    def revoke(self, keys: Set[str]) -> MirrorRefresh:
        if not self.bound:
            return self
        removed = set()
        for key in keys:
            name, pair = completion_file_path(key)
            if name:
                removed.add(ModelFile.build_file_id(name.split("/", 1)[0], pair))
        if self.bound.keys().isdisjoint(removed):
            return self
        return MirrorRefresh({k: v for k, v in self.bound.items() if k not in removed}, self.refreshing - removed)

    def sync(
            self, active: Mapping[str, SystemFile], statuses: Mapping[str, TransferStatus],
            local: Callable[[str], SystemFile | None], session: str | None, remote_pairs: Set[str | None],
            epochs: Mapping[str, int], standing: Callable[[SystemFile], tuple[SystemFile, bool] | None] | None,
            unknown: Set[str | None], revoked: Mapping[str, tuple[int, str]],
    ) -> MirrorRefresh:
        if not active and not self.bound:
            return self
        current = {}
        refreshing = set()
        if session and standing is not None:
            for key, stage in active.items():
                pair = stage.path_pair_id
                if not stage.is_dir or pair is None or pair not in remote_pairs:
                    continue
                status = statuses.get(key)
                if (status is None or isinstance(status, PendingMeasurement) or status.type != TransferKind.FOLDER_WORK
                        or status.state != TransferStatus.State.RUNNING or revoked.get(key) == (status.id, status.type.value)
                        or status.path_pair_id != pair or status.file_id != key or type(status.id) is not int):
                    continue
                root = local(key)
                if root is None or root.path_pair_id != pair:
                    continue
                evidence = standing(root)
                if evidence is None:
                    continue
                observed, waiting = evidence
                previous = self.bound.get(key)
                same_owner = (previous is not None and previous.session == session
                              and previous.epoch == epochs.get(key, 0) and previous.job == status.id)
                # Until the scanner reaches this root, only the previously
                # committed object from the same transfer may stand in.
                if waiting and (not same_owner or previous.observed is not root):
                    continue
                current[key] = MirrorObservation(root, observed, session, epochs.get(key, 0), status.id)
                # On the terminal turn Local may already have the new tree
                # while the builder still holds the old one until settlement.
                if pair in unknown and same_owner:
                    refreshing.add(key)
        return MirrorRefresh(current, frozenset(refreshing))

    def project(
            self, key: str, remote: SystemFile, local: SystemFile, active: SystemFile,
            statuses: Mapping[str, TransferStatus], downloaded: Set[str] | None, finalized: Set[str], stopped: Set[str],
    ) -> SystemFile | None:
        observation = self.bound.get(key)
        status = statuses.get(key)
        pair = local.path_pair_id
        if (key not in self.refreshing or observation is None or observation.local is not local
                or status is None or isinstance(status, PendingMeasurement) or status.id != observation.job
                or status.state != TransferStatus.State.RUNNING
                or status.type != TransferKind.FOLDER_WORK or status.file_id != key or not downloaded or not finalized
                or remote.path_pair_id != pair or active.path_pair_id != pair or key in stopped):
            return None
        live = {path for path, _ in status.get_active_file_transfer_states()}

        def join(source: SystemFile, prior: SystemFile, stage: SystemFile | None, path: str) -> SystemFile | None:
            if (not exact_scan_name(source) or not exact_scan_name(prior) or source.name != prior.name
                    or source.scan_incomplete or prior.scan_incomplete or prior.has_staging_collision
                    or source.is_dir != prior.is_dir or prior.status_sidecar_ready):
                return stage
            if not prior.is_dir:
                if (stage is not None or path in live or prior.has_staging_origin
                        or not matches_portable_final_identity(source, prior)):
                    return stage
                child = ModelFile.build_file_id(local.name + "/" + path, pair)
                return prior if (child in downloaded and child in finalized and child not in statuses
                                 and child not in stopped) else None
            if stage is not None and (not stage.is_dir or not stage.is_staging or not exact_scan_name(stage)
                                      or stage.name != source.name or stage.status_sidecar_ready
                                      or stage.has_staging_collision or stage.scan_incomplete):
                return stage
            selected = children_by_identity(stage) if stage is not None else {}
            if None in selected.values():
                return stage
            sources = children_by_identity(source)
            changed = False
            for name, old in children_by_identity(prior).items():
                leaf = sources.get(name)
                if leaf is None or old is None:
                    continue
                before = selected.get(name)
                after = join(leaf, old, before, path + "/" + name if path else name)
                if after is not None and after is not before:
                    selected[name] = after
                    changed = True
            if not changed:
                return stage
            # This overlay must not complete the directory or grant placement.
            return (stage or prior).copy([selected[name] for name in sorted(selected)], incomplete=True)

        projected = join(remote, observation.observed, active, "")
        return projected if projected is not active else None
