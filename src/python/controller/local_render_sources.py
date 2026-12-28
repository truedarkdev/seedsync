"""Select presentation Local sources and retain bounded, exact Stage placement evidence."""

from collections import OrderedDict
from collections.abc import Mapping, Set
from typing import Dict, Optional

from model.transfer import TransferKind, TransferStatus
from model import ModelFile
from system import SystemFile

from .effective_local_source import (
    EffectiveLocalSelection, RetainedSourceEvidence, SplitLeafObserver, SplitSourceEvidence,
    inspect_split_source_presence, merge_split_local_tree, prove_split_source, select_effective_local_source,
)
from .file_state_policy import has_authoritative_root_bytes, is_authoritative_local_file
from .final_leaf_inventory import matches_portable_final_identity
from .input_arbitration_witness import InputArbitrationWitness
from .local_scan_sources import LocalScanSources, SourceBuckets
from .mirror_final_credit import MirrorFinalCredit
from .mirror_refresh import MirrorRefresh
from .model_row_projection import completion_file_path
from .root_render_plan import RootRenderPlan
from .root_renderer import empty_staging_directory_tree
from .staging_leaf_proof import portable_mtime_second, verified_child_handoff, verified_complete_transfer_tree
from .transfer_retention import StopSource


_LocalScanScope = tuple[str, int, int]
_LocalScanAuthority = tuple[str, int, frozenset[Optional[str]], dict[str, _LocalScanScope]]


def final_tree_matches_remote(remote: SystemFile, local: SystemFile | None) -> bool:
    if local is None or local.is_dir != remote.is_dir or local.has_staging_collision:
        return False
    if not remote.is_dir:
        return not local.is_staging and not local.status_sidecar_ready and matches_portable_final_identity(remote, local)
    children = {child.name: child for child in local.iter_children()}
    return all(final_tree_matches_remote(child, children.get(child.name)) for child in remote.iter_children())


def remote_indicates_newer_content(local_file: Optional[SystemFile],
                                     remote_file: Optional[SystemFile]) -> bool:
    if local_file is None or remote_file is None:
        return False
    if not has_authoritative_root_bytes(local_file, remote_file):
        return True
    # Display timestamps are naive local datetimes.  They cannot establish
    # ordering between the seedbox and controller when their timezones
    # differ, so retain the authoritative final file unless raw epoch
    # provenance proves the remote content is newer.
    local_mtime_second = portable_mtime_second(local_file)
    remote_mtime_second = portable_mtime_second(remote_file)
    if local_mtime_second is None or remote_mtime_second is None:
        return False
    return remote_mtime_second > local_mtime_second

def normalize_scan_authority(
        session_token: object, generation: object, reconciled_remote_path_pair_ids: object,
        local_scan_scope_tokens: Optional[Mapping[str, _LocalScanScope]] = None,
) -> Optional[_LocalScanAuthority]:
    if not isinstance(session_token, str) or not session_token or \
            type(generation) is not int or generation < 0 or \
            not isinstance(reconciled_remote_path_pair_ids, (set, frozenset)) or \
            any(pair_id is not None and not isinstance(pair_id, str)
                for pair_id in reconciled_remote_path_pair_ids):
        return None
    return session_token, generation, frozenset(reconciled_remote_path_pair_ids), dict(local_scan_scope_tokens or {})


def selected_local_source_current(
        owner: LocalScanSources, file_id: str, root: SystemFile, authority: Optional[_LocalScanAuthority],
) -> bool:
    pair_id = root.path_pair_id
    if authority is None or pair_id is None or pair_id not in authority[2]:
        return False
    # A newer scan in another pair cannot revoke this root's accepted proof.
    return owner.has_scoped_proof(pair_id, file_id, root, authority[0], authority[3].get(pair_id))


class LocalRenderSources:
    def __init__(
            self, local: LocalScanSources, remote_buckets: SourceBuckets, active: Mapping[str, SystemFile],
            statuses: Mapping[str, TransferStatus], *, unknown_pairs: Set[str | None], child_owned: Set[str],
            is_stopped: StopSource, mirror_credit: MirrorFinalCredit, child_handoffs: Mapping[str, str],
            refresh: MirrorRefresh | None = None, downloaded: Set[str] | None = None,
            finalized: Set[str] = frozenset(), stopped: Set[str] = frozenset(),
    ) -> None:
        self.refresh, self.downloaded, self.finalized, self.stopped = refresh, downloaded, finalized, stopped
        self.local = local
        self.remote_buckets = remote_buckets
        self.active = active
        self.statuses = statuses
        self.unknown_pairs = unknown_pairs
        self.child_owned = child_owned
        self.child_handoffs = child_handoffs
        self.is_stopped = is_stopped
        self.mirror_credit = mirror_credit

    def _selected_final_over_empty_stage(
            self, file_id: str, local: SystemFile, remote: SystemFile, active: SystemFile,
            authority: Optional[_LocalScanAuthority],
    ) -> bool:
        """Use a selected scan when unrelated local failures leave the pair unknown."""
        pair_id = local.path_pair_id
        if (
            not remote.is_dir or remote.size <= 0
            or file_id in self.statuses or file_id in self.child_owned
            or self.is_stopped(file_id, remote, local, None)
            or not empty_staging_directory_tree(active)
            or not selected_local_source_current(self.local, file_id, local, authority)
        ):
            return False
        if any(
            status.path_pair_id in (None, pair_id)
            and (status.name == local.name or status.name.startswith(local.name + "/"))
            for status in self.statuses.values()
        ):
            return False
        return final_tree_matches_remote(remote, local)

    def _split_evidence(
            self, file_id: str, existing: SystemFile, remote: SystemFile, active: SystemFile,
            authority: Optional[_LocalScanAuthority], observations: Optional[SplitLeafObserver],
    ) -> SplitSourceEvidence:
        presence = inspect_split_source_presence(existing)
        # A known collision already requires a merge. Only a selected
        # witness can still use the separate Final-leaf proof on that route.
        if not presence.staging_descendant and (not presence.collision_descendant or observations is None):
            return presence
        pair_id = completion_file_path(file_id)[1]
        allow_portable = pair_id not in self.unknown_pairs
        if not allow_portable and authority is not None:
            session, generation, reconciled_remote_ids, _ = authority
            allow_portable = pair_id in reconciled_remote_ids and self.local.has_proof(
                pair_id, file_id, session, generation, existing,
            )
        return prove_split_source(
            existing, remote, active, presence, allow_portable=allow_portable, observations=observations,
        )

    def _refreshing_split(
            self, file_id: str, existing: SystemFile, remote: SystemFile, authority: _LocalScanAuthority | None,
    ) -> bool:
        """A newer scan may start before its replacement for this folder arrives."""
        pair = remote.path_pair_id
        if authority is None or pair is None or pair not in authority[2]:
            return False
        scope = authority[3].get(pair)
        proof = self.local.proof(pair, file_id)
        return (proof is not None and proof.source is existing and scope is not None
                and scope[0] == authority[0] == proof.session and proof.generation < scope[2])

    def _retained_evidence(
            self, file_id: str, existing: SystemFile, remote: Optional[SystemFile], active: SystemFile,
            split: SplitSourceEvidence, authority: Optional[_LocalScanAuthority], retain_final_for_model: bool,
    ) -> RetainedSourceEvidence:
        if existing.is_staging:
            return RetainedSourceEvidence(local_staging=True)
        authoritative = is_authoritative_local_file(existing)
        if not authoritative or not active.is_staging:
            return RetainedSourceEvidence(local_authoritative=authoritative)
        if existing.size < active.size:
            return RetainedSourceEvidence(local_authoritative=authoritative, local_size_ge_active=False)
        remote_newer = remote_indicates_newer_content(existing, remote)
        evidence = RetainedSourceEvidence(
            local_authoritative=authoritative, local_size_ge_active=True, remote_indicates_newer=remote_newer,
        )
        if not remote_newer or split.staging_descendant is not False or split.collision_descendant is not False or \
                not existing.is_dir:
            return evidence

        pair_id = existing.path_pair_id
        if pair_id in self.unknown_pairs:
            if remote is not None and self._selected_final_over_empty_stage(file_id, existing, remote, active, authority):
                return evidence._replace(empty_stage_retention="selected")
            return evidence

        # A retired job can retain the admitted Local source. A running
        # mirror may still replace it, so require verified excluded leaves.
        if not (retain_final_for_model and pair_id is not None and existing.size > 0 and
                active.is_dir and active.size == 0 and next(active.iter_children(), None) is None) or \
                self.is_stopped(file_id, remote, existing, None):
            return evidence
        status = self.statuses.get(file_id)
        if status is None:
            return evidence._replace(empty_stage_retention="retired")
        if (
            status.file_id == file_id and status.path_pair_id == pair_id
            and status.type == TransferKind.FOLDER_WORK and status.state == TransferStatus.State.RUNNING
            and status.total_transfer_state.size_local is None and status.total_transfer_state.percent_local is None
            and self.mirror_credit.running_bytes(
                file_id, remote, self.local.get(pair_id, file_id), active, status,
                local_refreshing=False, verify_counterless=True,
            )
        ):
            return evidence._replace(empty_stage_retention="counterless_mirror")
        return evidence

    def select(
            self, input_witness: InputArbitrationWitness | None = None, *,
            local_scan_authority: Optional[_LocalScanAuthority] = None,
            private_selection: Optional[dict] = None,
            retain_final_for_model: bool = False,
            only_file_id: Optional[str] = None,
            completion_active_sources: Optional[dict[str, SystemFile]] = None,
            root_plan: RootRenderPlan | None = None,
    ) -> Dict[str, SystemFile]:
        if only_file_id is None:
            effective_local_files = {file_id: root for bucket in self.local.buckets.values() for file_id, root in bucket.items()}
            active_files = self.active.items()
        else:
            retained = self.local.render_source(completion_file_path(only_file_id)[1], only_file_id)
            effective_local_files = {only_file_id: retained} if retained is not None else {}
            active = self.active.get(only_file_id)
            active_files = ((only_file_id, active),) if active is not None else ()
        if not active_files:
            return effective_local_files
        if root_plan is None:
            root_plan = RootRenderPlan(self.remote_buckets)
        for file_id, active_file in active_files:
            # Descendant PGET rows are inserted while building the owned root.
            if root_plan.active_owner(active_file) is not None:
                if private_selection is not None and file_id == private_selection.get("root_id"):
                    private_selection["reason"] = "nested_active_omitted"
                if input_witness is not None:
                    input_witness.selection(file_id, "nested_active_omitted")
                continue
            existing = effective_local_files.get(file_id)
            remote = self.remote_buckets.get(completion_file_path(file_id)[1], {}).get(file_id)
            selected_observations = None
            if input_witness is not None:
                input_witness.observe_active_target(file_id)
                selected_observations = input_witness.split_observer(file_id)
            split = self._split_evidence(
                file_id, existing, remote, active_file, local_scan_authority, selected_observations,
            ) if existing is not None and remote is not None else SplitSourceEvidence()
            retained = self._retained_evidence(
                file_id, existing, remote, active_file, split, local_scan_authority, retain_final_for_model,
            ) if existing is not None and not split.requires_merge else RetainedSourceEvidence()
            choice = select_effective_local_source(split, retained)
            # Active sees only Stage. Keep verified Final siblings in the
            # display during a refresh, without granting completion authority.
            if (retain_final_for_model and choice.source == "active" and self.refresh is not None
                    and file_id in self.refresh.refreshing and existing is not None and remote is not None
                    and file_id not in self.child_owned and (projection := self.refresh.project(
                        file_id, remote, existing, active_file, self.statuses, self.downloaded, self.finalized, self.stopped,
                    )) is not None):
                effective_local_files[file_id] = projection
                choice = EffectiveLocalSelection("local", "split_merge", True)
            moving = self.child_handoffs.get(file_id)
            if (retain_final_for_model and existing is not None and remote is not None
                    and (moving or (choice.source == "active" and split.staging_descendant
                                    and self._refreshing_split(file_id, existing, remote, local_scan_authority)))
                    and file_id not in self.statuses and file_id not in self.child_owned
                    and not self.is_stopped(file_id, remote, existing, None)
                    and (handoff := verified_child_handoff(remote, existing, active_file, moving)) is not None):
                effective_local_files[file_id] = handoff
                choice = EffectiveLocalSelection("local", "child_move_handoff" if moving else "split_merge", True)
            if private_selection is not None and file_id == private_selection.get("root_id"):
                private_selection["reason"] = choice.reason
            if selected_observations is not None:
                input_witness.selection(file_id, choice.reason, split, retained)
            if choice.source == "split":
                assert existing is not None
                effective_local_files[file_id] = merge_split_local_tree(
                    existing, active_file, remote, selected_observations,
                )
            elif choice.source == "active":
                effective_local_files[file_id] = active_file
            elif completion_active_sources is not None and choice.retain_for_presentation_only:
                completion_active_sources[file_id] = (
                    merge_split_local_tree(existing, active_file, remote)
                    if split.requires_merge and existing is not None else active_file
                )
        return effective_local_files


class StagePlacementProof:
    def __init__(self) -> None:
        self._verified: OrderedDict[str, tuple[SystemFile, SystemFile, str]] = OrderedDict()

    def forget(self, file_id: str) -> None:
        self._verified.pop(file_id, None)

    def clear(self) -> None:
        self._verified.clear()

    def verify(
            self, owner: LocalScanSources, file_id: str, remote: SystemFile, authority: Optional[_LocalScanAuthority],
            *, unknown_pairs: Set[Optional[str]], stopped: Set[str], statuses: Mapping[str, TransferStatus],
            ambiguous_status: Set[str],
    ) -> bool:
        scanned = owner.get(remote.path_pair_id, file_id)
        pair_id = remote.path_pair_id
        if scanned is None or pair_id is None or (authority is not None and pair_id not in authority[2]):
            return False
        authoritative = pair_id not in unknown_pairs or \
            selected_local_source_current(owner, file_id, scanned, authority)
        if not authoritative:
            previous = self._verified.get(file_id)
            if previous is None or authority is None:
                return False
            previous_remote, previous_scanned, previous_session = previous
            # A temporary scope rescan can render the same verified Stage
            # source again. Its visible pending state can follow that source
            # during the scan; publication authorization remains independent.
            if previous_remote is not remote or previous_scanned is not scanned or previous_session != authority[0]:
                return False
        # Unmatched Final payload and empty Stage scaffolding can block a
        # whole-root move even as the ordinary child placer can work safely.
        staged_paths = verified_complete_transfer_tree(
            remote, scanned, allow_final_scaffolding=True, collect_staging_paths=True,
        )
        if not staged_paths:
            return False
        for relative in staged_paths:
            child_name = remote.name + "/" + relative
            child_id = ModelFile.build_file_id(child_name, pair_id)
            if (child_id in stopped or child_name in stopped or
                    child_id in statuses or child_id in ambiguous_status):
                return False
        if authoritative and authority is not None:
            self._verified[file_id] = (remote, scanned, authority[0])
            self._verified.move_to_end(file_id)
            while len(self._verified) > 16:
                self._verified.popitem(last=False)
        return True
