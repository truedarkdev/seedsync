"""Retain Final presentation evidence across stale Local input."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from logging import Logger
from typing import TYPE_CHECKING, Literal, AbstractSet, Callable, Optional, Protocol

from model import ModelFile
from system import SystemFile

from .final_leaf_inventory import matches_portable_final_identity, resolve_scan_path
from .placement_completion import FinalPublicationReceipt, MoveBinding, MovePublicationScope
from .scan.authority import datetime_strictly_after

if TYPE_CHECKING:
    from .model_builder import ModelBuilder
    from .path_pair_runtime import PathPairRuntimePaths
    from .scan.final_visibility import FinalMoveVisibility
    from .scan.contract import LocalNamespace
    from .scan.coverage import PartialInventory


CurrentMoveBinding = Callable[[str, Optional[str]], Optional[MoveBinding]]


class FinalPresentationSources:
    """Own transient receipts and project their sources into the model builder."""

    def __init__(
        self, publish: Callable[[dict[str, SystemFile]], None],
        current_binding: Callable[[str, Optional[str], bool], Optional[MoveBinding]],
        compatible_fence: Callable[[FinalPublicationReceipt], bool],
    ) -> None:
        self.__receipts: dict[str, FinalPublicationReceipt] = {}
        # A confirmed Final can still be waiting for the builder to stop
        # rendering its previous Stage. These rows no longer protect custody.
        self.__confirmed: dict[str, str] = {}
        self.__projection_pending = False
        self.__publish = publish
        self.__current_binding = current_binding
        self.__compatible_fence = compatible_fence

    def __bool__(self) -> bool:
        return bool(self.__receipts)

    def __contains__(self, file_id: str) -> bool:
        return file_id in self.__receipts

    def get(self, file_id: str) -> Optional[FinalPublicationReceipt]:
        return self.__receipts.get(file_id)

    def file_ids(self) -> tuple[str, ...]:
        """Only unconfirmed receipts can protect a root from absence checks."""
        return tuple(key for key in self.__receipts if key not in self.__confirmed)

    def record(self, file_id: str, receipt: FinalPublicationReceipt) -> None:
        fence = receipt.scope.fence
        if ModelFile.build_file_id(fence.name, fence.pair_id) != file_id or not self.__current(
                file_id, receipt, require_published=False):
            return
        self.__confirmed.pop(file_id, None)
        self.__receipts[file_id] = receipt
        # A successful move hands off its source before the terminal markers publish.
        self.__reconcile(require_published=False, admitted=file_id)

    def discard(self, file_id: str) -> None:
        self.__confirmed.pop(file_id, None)
        if self.__receipts.pop(file_id, None) is not None:
            self.__project()

    def synchronize(self) -> None:
        if self.__receipts or self.__projection_pending:
            self.__reconcile()

    def transfer_takeover(self, file_ids: AbstractSet[str], unscoped_names: AbstractSet[str]) -> None:
        if self.__receipts:
            self.__remove(lambda file_id, receipt: file_id in file_ids or receipt.source.name in unscoped_names)
            self.__reconcile()

    def post_move_candidates(
            self, namespaces: dict[str | None, LocalNamespace],
    ) -> dict[tuple[str | None, str], FinalPublicationReceipt]:
        """A newer listing can replace a receipt only after the move was published."""
        candidates: dict[tuple[str | None, str], FinalPublicationReceipt] = {}
        for file_id, receipt in self.__receipts.items():
            fence = receipt.scope.fence
            scan = namespaces.get(fence.pair_id)
            if (file_id not in self.__confirmed and scan is not None and scan.generation > fence.generation
                    and datetime_strictly_after(scan.started_at, receipt.completed_at) is True
                    and self.__current(file_id, receipt, require_published=True)):
                candidates[fence.pair_id, fence.name] = receipt
        return candidates

    def discard_absent(self, keys: set[tuple[str | None, str]]) -> None:
        if keys and self.__remove(lambda _, receipt: receipt.scope.fence[:2] in keys):
            self.__project()

    def retire_after_local_scan(
        self, pair_id: Optional[str], started_at: object, protected: AbstractSet[str], *,
        session: str | None = None, refreshing: Callable[[str | None, SystemFile], bool] | None = None,
    ) -> None:
        def retire(key: str, receipt: FinalPublicationReceipt) -> bool:
            if (receipt.scope.fence.pair_id != pair_id or receipt.source.name in protected
                    or datetime_strictly_after(started_at, receipt.completed_at) is not True):
                return False
            if session and refreshing is not None and refreshing(pair_id, receipt.source):
                self.__confirmed[key] = session
                return False
            return True

        if self.__remove(retire):
            self.__reconcile()

    def release_confirmed(
        self, session: str | None, refreshing: Callable[[str | None, SystemFile], bool],
    ) -> None:
        if self.__confirmed and self.__remove(lambda key, receipt: key in self.__confirmed and (
                session != self.__confirmed[key] or not refreshing(receipt.scope.fence.pair_id, receipt.source)
        )):
            self.__reconcile()

    def __remove(self, predicate: Callable[[str, FinalPublicationReceipt], bool]) -> bool:
        obsolete = [file_id for file_id, receipt in self.__receipts.items() if predicate(file_id, receipt)]
        for file_id in obsolete:
            self.__confirmed.pop(file_id, None)
            del self.__receipts[file_id]
        return bool(obsolete)

    def __current(self, file_id: str, receipt: FinalPublicationReceipt, *, require_published: bool) -> bool:
        binding = receipt.scope.binding
        return (type(binding.lifecycle_epoch) is int and type(binding.refresh_generation) is int
                and isinstance(binding.final_root, str) and bool(binding.final_root)
                and isinstance(binding.staging_root, str) and bool(binding.staging_root)
                and self.__current_binding(file_id, receipt.scope.fence.pair_id, require_published) == binding
                and self.__compatible_fence(receipt))

    def __reconcile(self, *, require_published: bool = True, admitted: str | None = None) -> None:
        self.__remove(lambda file_id, receipt: file_id != admitted and
                      not self.__current(file_id, receipt, require_published=require_published))
        self.__project()

    def __project(self) -> None:
        self.__projection_pending = True
        try:
            self.__publish({file_id: receipt.source for file_id, receipt in self.__receipts.items()})
        except Exception:
            # Presentation is optional. Retry on the next model turn.
            return
        self.__projection_pending = False



@dataclass(frozen=True)
class FinalMoveBindings:
    paths: Callable[[], PathPairRuntimePaths | None]
    refresh: Callable[[], tuple[bool, int | None]]
    file_epoch: Callable[[str], int]


@dataclass(frozen=True)
class FinalMarkerReads:
    persisted: Callable[[], AbstractSet[str]]
    unconfirmed: Callable[[], AbstractSet[str]]
    explicit_stage: Callable[[], bool]


class FinalMovePublication:
    """Publish Final visibility and retire stale transient sources through one authority."""

    def __init__(
            self, bindings: FinalMoveBindings, markers: FinalMarkerReads, *,
            visibility: Callable[[], FinalMoveVisibility | None], builder: Callable[[], ModelBuilder | None],
            scan_compatible: Callable[[FinalPublicationReceipt], bool], wake_active: Callable[[], None],
            logger: Callable[[], Logger | None],
    ) -> None:
        self.bindings, self._markers = bindings, markers
        self._visibility, self._builder, self._wake_active, self._logger = visibility, builder, wake_active, logger
        self.transient = FinalPresentationSources(self._publish_sources, self.binding, scan_compatible)

    def binding(self, file_id: str, pair_id: str | None, require_published: bool) -> MoveBinding | None:
        refreshing, generation = self.bindings.refresh()
        if refreshing:
            return None
        if require_published:
            visible = getattr(self._visibility(), "published", None)
            persisted = self._markers.persisted()
            if (not isinstance(visible, set) or not isinstance(persisted, set)
                    or file_id not in visible or file_id not in persisted):
                return None
        return self._identity(file_id, pair_id, generation)

    def identity(self, file_id: str, pair_id: str | None) -> MoveBinding | None:
        return self._identity(file_id, pair_id, self.bindings.refresh()[1])

    def _identity(self, file_id: str, pair_id: str | None, generation: int | None) -> MoveBinding | None:
        paths = self.bindings.paths()
        if paths is None:
            return None
        local, _, stage = paths.fallback_paths
        pair = paths.path_pairs.get(pair_id) if pair_id is not None else None
        return MoveBinding(
            self.bindings.file_epoch(file_id), generation,
            getattr(pair, "local_path", None) if pair_id is not None else local,
            paths.staging_paths.get(pair_id) if pair_id is not None else stage,
        )

    def _publish_sources(self, sources: dict[str, SystemFile]) -> None:
        if (builder := self._builder()) is not None:
            stages = {key: receipt.pre_move_stage for key in sources
                      if (receipt := self.transient.get(key)) is not None and receipt.pre_move_stage is not None}
            builder.set_transient_final_sources(sources, pre_move_stages=stages)

    def record(self, file_id: str) -> None:
        visibility = self._visibility()
        if visibility is not None:
            visibility.published.add(file_id)
        evict = getattr(self._builder(), "evict_active_file_ids", None)
        if callable(evict):
            evict({file_id})

    def publish(self, file_id: str) -> None:
        self.record(file_id)
        # A periodic Active scan can pick up the change after a failed wake.
        try:
            self._wake_active()
        except Exception:
            if (logger := self._logger()) is not None:
                logger.warning("Active scan request failed after final publication", exc_info=True)

    def model_markers(self) -> set[str]:
        if not self._markers.explicit_stage():
            return set()
        # A native marker represents completion only after journal handoff.
        return set(self._markers.persisted()).difference(self._markers.unconfirmed())

    def sync_markers(self) -> None:
        if (builder := self._builder()) is not None:
            builder.set_final_move_succeeded_files(self.model_markers())


def final_presentation_sources(controller: object) -> FinalPresentationSources | None:
    publication = getattr(controller, "final_publication", None)
    if isinstance(publication, FinalMovePublication):
        return publication.transient
    return getattr(controller, "_final_presentation_sources", None)


def final_projection(
        controller: object, operation: Literal["sync_markers", "model_markers", "publish"], legacy: str,
) -> Callable:
    owner = getattr(controller, "final_publication", None)
    if isinstance(owner, FinalMovePublication):
        return getattr(owner, operation)
    return getattr(controller, legacy)


class LocalMoveScans(Protocol):
    @property
    def session_token(self) -> Optional[str]: ...

    def committed_root_move(self, pair_id: str, root_name: str, token: int) -> tuple[int, datetime] | None: ...

    def partial_move_generation(self, pair_id: str, root_name: str, move: tuple[int, datetime]) -> int | None: ...

    def partial_inventory(self, pair_id: str) -> PartialInventory | None: ...

    def awaits_folder_scan(self, pair_id: Optional[str], root_name: str, generation: int, token: int) -> bool: ...

    def has_root_move_invalidation(self, path_pair_id: Optional[str], root_name: str) -> bool: ...

    def completed_pair_token(self, pair_id: Optional[str]) -> Optional[tuple[str, int]]: ...


@dataclass(slots=True)
class _HeldFolder:
    remote: SystemFile
    local: Optional[SystemFile]
    remote_size: Optional[int]
    remote_mtime: Optional[datetime]
    session: str
    move: MovePublicationScope
    withheld: bool = False
    last_stage_render: bool = False


def _staged_folder(local: SystemFile | None) -> bool:
    # An already placed sibling makes a mixed root look local while its
    # last pre-move scan still includes staged descendants.
    return local is not None and (local.is_staging or local.has_staging_origin is True)


def _published_folder_complete(file: object, file_id: str) -> bool:
    return (
        isinstance(file, ModelFile) and file.file_id == file_id and file.parent is None and file.is_dir
        and file.state == ModelFile.State.DOWNLOADED and file.complete_local_coverage
        and file.remote_present and not file.explicitly_stopped
    )


@dataclass(slots=True)
class ChildScanWait:
    session: str
    token: int
    child: str
    current: Callable[[], bool]
    displayed: bool = False
    committed: tuple[int, datetime] | None = None
    adopting: int | None = None
    remote: SystemFile | None = None

    def pending(self, pair_id: str, root: str, scans: LocalMoveScans) -> bool:
        if scans.session_token != self.session or not self.current():
            return False
        receipt = scans.committed_root_move(pair_id, root, self.token)
        if receipt is not None:
            self.committed = receipt
            return True
        # The root can release the move fence before the pair's scan is
        # adopted. Only that scan can carry the confirmed move.
        if self.committed is None:
            return False
        generation = scans.partial_move_generation(pair_id, root, self.committed)
        # A denied sibling ends the traversal as failed. Its covered roots
        # are adopted after rendering. Bridge only this exact Final receipt.
        if generation is None and self.remote is not None and not scans.has_root_move_invalidation(pair_id, root):
            survey = scans.partial_inventory(pair_id)
            if (survey is not None and survey.token[0] == self.session and survey.token[1] > self.committed[0]
                    and datetime_strictly_after(survey.started_at, self.committed[1]) is True):
                proof = survey.observe(self.child)
                leaf, _ = resolve_scan_path(self.remote, tuple(self.child.split("/")[1:]))
                if (leaf is not None and proof is not None and proof.entry is not None
                        and not proof.entry.status_sidecar_ready and matches_portable_final_identity(leaf, proof.entry)):
                    generation = survey.token[1]
        if self.adopting is None:
            self.adopting = generation
        return generation is not None and self.adopting == generation


class FinalFolderPresentationHolds:
    """Single-writer presentation state. Scans and placement keep their own authority."""

    def __init__(self) -> None:
        self.__held: dict[str, _HeldFolder] = {}
        self.__children: dict[tuple[str, str], ChildScanWait] = {}

    def __bool__(self) -> bool:
        return bool(self.__held or self.__children)

    def await_child_scan(self, pair_id: str, root: str, wait: ChildScanWait, scans: LocalMoveScans) -> None:
        # A scan can release the fence before the next render. Capture the
        # exact receipt at handoff, independently of whether a row was drawn.
        if scans.session_token == wait.session:
            wait.committed = scans.committed_root_move(pair_id, root, wait.token)
        self.__children[pair_id, root] = wait

    def keep_moving(self, pair_id: str, root: str, scans: Optional[LocalMoveScans],
                    stopped: Callable[[str, str], bool]) -> bool:
        return self.moving_child(pair_id, root, scans, stopped) is not None

    def moving_child(self, pair_id: str, root: str, scans: Optional[LocalMoveScans],
                     stopped: Callable[[str, str], bool]) -> str | None:
        wait = self.__pending_child(pair_id, root, scans)
        if wait is None or stopped(wait.child, pair_id):
            return None
        wait.displayed = True
        return wait.child

    def __pending_child(self, pair_id: str, root: str, scans: Optional[LocalMoveScans]) -> Optional[ChildScanWait]:
        wait = self.__children.get((pair_id, root))
        return wait if wait is not None and scans is not None and wait.pending(pair_id, root, scans) else None

    def __contains__(self, file_id: str) -> bool:
        return file_id in self.__held

    def selected_keys(self, file_ids: AbstractSet[str]) -> set[tuple[Optional[str], str]]:
        return {
            (held.move.fence.pair_id, held.move.fence.name)
            for file_id, held in self.__held.items() if file_id in file_ids
        }

    def record_completed(
        self, file_id: str, published: Optional[ModelFile], remote: Optional[SystemFile],
        local: Optional[SystemFile], move: MovePublicationScope, scans: LocalMoveScans,
    ) -> None:
        session = scans.session_token
        fence = move.fence
        if (session and ModelFile.build_file_id(fence.name, fence.pair_id) == file_id
                and scans.awaits_folder_scan(*fence)
                and isinstance(remote, SystemFile) and remote.is_dir
                and published is not None and _published_folder_complete(published, file_id)):
            self.__held[file_id] = _HeldFolder(
                remote, local, published.remote_size, published.remote_modified_timestamp, session, move,
            )

    @staticmethod
    def __current(
        file_id: str, held: _HeldFolder,
        scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding,
    ) -> bool:
        fence = held.move.fence
        if (current_binding(file_id, fence.pair_id) != held.move.binding
                or scans is None or scans.session_token != held.session):
            return False
        if scans.awaits_folder_scan(*fence):
            return True
        if scans.has_root_move_invalidation(fence.pair_id, fence.name):
            return False
        if not held.withheld and not held.last_stage_render:
            return False
        # A root-only scan can release the move fence before the old Local
        # source is replaced. A completed post-move pair ends that hold.
        completed = scans.completed_pair_token(fence.pair_id)
        return completed is None or completed[1] <= fence.generation

    def retire(self, scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding) -> bool:
        rebuild = False
        for key in tuple(self.__children):
            if self.__pending_child(*key, scans) is None:
                wait = self.__children.pop(key)
                rebuild = rebuild or wait.displayed
        for file_id, held in tuple(self.__held.items()):
            # A partial scan releases the move fence before its Final root
            # replaces the old Stage object in the builder. Bridge that one
            # render only, never a competing move or another scanner session.
            last_stage = (scans is not None and _staged_folder(held.local)
                          and not scans.awaits_folder_scan(*held.move.fence))
            if last_stage and held.last_stage_render:
                del self.__held[file_id]
                rebuild = rebuild or held.withheld
                continue
            held.last_stage_render = last_stage
            if not self.__current(file_id, held, scans, current_binding):
                del self.__held[file_id]
                rebuild = rebuild or held.withheld
        return rebuild

    def should_keep(
        self, old: ModelFile, candidate: ModelFile, published: Optional[ModelFile],
        remote: Optional[SystemFile], local: Optional[SystemFile], *,
        scans: Optional[LocalMoveScans], current_binding: CurrentMoveBinding, explicitly_stopped: bool,
    ) -> bool:
        file_id = candidate.file_id
        held = self.__held.get(file_id)
        stale_pending = (
            candidate.final_move_pending and not candidate.final_move_active
            and not old.final_move_pending and not old.final_move_active
            and _staged_folder(local) and _published_folder_complete(candidate, file_id)
        )
        incomplete = candidate.state == ModelFile.State.DEFAULT and not candidate.complete_local_coverage
        if (held is None or not (incomplete or stale_pending) or not candidate.is_dir
                or candidate.parent is not None or not candidate.remote_present
                or candidate.explicitly_stopped or explicitly_stopped
                or remote is not held.remote
                or candidate.remote_size != held.remote_size or candidate.remote_modified_timestamp != held.remote_mtime
                or not _published_folder_complete(old, file_id) or not _published_folder_complete(published, file_id)
                or not self.__current(file_id, held, scans, current_binding)):
            return False
        if local is not held.local:
            # A pre-move scan can redeliver the exact Stage tree as new
            # objects. Only the still-fenced, complete pending row qualifies.
            # Compare descendants too: equal sizes can hide a changed child.
            if (not stale_pending or scans is None or not scans.awaits_folder_scan(*held.move.fence)
                    or local != held.local):
                return False
        held.withheld = True
        return True
