"""Terminal placement markers and verified Final publication receipts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
import os
import stat
from typing import Callable, NamedTuple, TYPE_CHECKING

from common import Constants
from model.transfer import TransferKind
from system import SystemFile

from .placement_manifest import TreeManifest

if TYPE_CHECKING:
    from .child_placement_retries import ChildPlacementRetries
    from .child_resume import ChildResume, ChildResumeOwner
    from .controller_persist import ControllerPersist


class MoveBinding(NamedTuple):
    lifecycle_epoch: int | None
    refresh_generation: int | None
    final_root: str | None
    staging_root: str | None


class MoveFence(NamedTuple):
    pair_id: str | None
    name: str
    generation: int
    token: int


@dataclass(frozen=True, slots=True)
class MovePublicationScope:
    fence: MoveFence
    binding: MoveBinding


class PreMoveStage(NamedTuple):
    """Exact Local observations superseded by one verified regular move."""

    leaf: SystemFile
    job: tuple[int, str] | None = None
    fallback: SystemFile | None = None

    def includes(self, local: SystemFile | None) -> bool:
        return local is not None and (local is self.leaf or local is self.fallback)

    def matches(self, local: SystemFile, total: int) -> bool:
        if (not self.includes(local) or not local.is_staging or local.is_dir or total <= 0
                or local.has_staging_collision or local.scan_incomplete or local.name_lossy):
            return False
        if local.size == 0:
            return not local.status_sidecar_ready
        # The pending probe has since verified a complete regular file
        # without either sidecar. Only its earlier parsed PGET progress
        # with the same declared total can be superseded here.
        return (self.job is not None and self.job[1] == TransferKind.SEGMENTED.value
                and 0 < local.size < total and local.status_sidecar_ready
                and local.status_sidecar_coverage == (local.size, total))


@dataclass(frozen=True, slots=True)
class FinalPublicationReceipt:
    """Verified Final metadata retained until Local can represent the move."""

    scope: MovePublicationScope
    source: SystemFile
    completed_at: datetime
    pre_move_stage: PreMoveStage | None = None

    @classmethod
    def capture(
        cls, scope: MovePublicationScope, published: object, completed_at: datetime,
        scanner_session: str | None, *, directory: bool, pair_name: str | None,
        manifest: TreeManifest | None, require_pending_regular: bool, pending_regular: object,
        pre_move_stage: PreMoveStage | None = None,
    ) -> FinalPublicationReceipt | None:
        if not isinstance(published, os.stat_result) or not scanner_session:
            return None
        if require_pending_regular and (
            not isinstance(pending_regular, SystemFile) or pending_regular.size != published.st_size
            or pending_regular.mtime_ns != published.st_mtime_ns
        ):
            return None
        name = scope.fence.name
        if directory and stat.S_ISDIR(published.st_mode):
            source = _folder_source(name, manifest)
            if source is None:
                return None
        elif not directory and stat.S_ISREG(published.st_mode):
            source = SystemFile(
                name, published.st_size, False,
                time_created=datetime.fromtimestamp(getattr(published, "st_birthtime", published.st_ctime)),
                time_modified=datetime.fromtimestamp(published.st_mtime),
                mtime_ns=published.st_mtime_ns, has_staging_origin=False,
            )
        else:
            return None
        source.path_pair_id = scope.fence.pair_id
        source.path_pair_name = pair_name
        return cls(scope, source, completed_at, pre_move_stage if require_pending_regular else None)


def _folder_source(name: str, manifest: TreeManifest | None) -> SystemFile | None:
    if not manifest or manifest[0][:2] != (".", stat.S_IFDIR):
        return None
    children_by_path: dict[str, list[SystemFile]] = {}
    for relative, kind, _, size, mtime_ns, _ in reversed(manifest):
        if not isinstance(relative, str) or type(size) is not int or type(mtime_ns) is not int:
            return None
        directory = kind == stat.S_IFDIR
        basename = name if relative == "." else os.path.basename(relative)
        if (not directory and kind != stat.S_IFREG) or basename.endswith(
            (".lftp-pget-status", Constants.LFTP_TEMP_FILE_SUFFIX),
        ):
            return None
        children = children_by_path.pop(relative, [])
        source = SystemFile(
            basename, sum(child.size for child in children) if directory else size, directory,
            time_modified=datetime.fromtimestamp(mtime_ns / 1_000_000_000) if mtime_ns >= 0 else None,
            mtime_ns=mtime_ns if mtime_ns >= 0 else None, has_staging_origin=False,
        )
        for child in reversed(children):
            source.add_child(child)
        if relative == ".":
            return source if not children_by_path else None
        children_by_path.setdefault(os.path.dirname(relative) or ".", []).append(source)
    return None


class MoveFromStagingResult(Enum):
    COMPLETED = 0
    ALREADY_COMPLETED = 1
    DEFERRED = 2
    FAILED = 3
    NO_MOVE_APPLICABLE = 4
    CONFLICT = 5


class PlacementOutcome(Enum):
    DEFER = "defer"
    RETRY = "retry"
    LOCAL = "local"
    SHARED_PATH = "shared_path"
    EXISTING_FINAL = "existing_final"
    PUBLISHED_FINAL = "published_final"

    @classmethod
    def resolve(
        cls, result: object, *, prior_final: bool = False, quiet: bool = True,
    ) -> PlacementOutcome:
        if not isinstance(result, MoveFromStagingResult) or result is MoveFromStagingResult.DEFERRED:
            return cls.DEFER
        if result in (MoveFromStagingResult.FAILED, MoveFromStagingResult.CONFLICT):
            return cls.RETRY
        if result is MoveFromStagingResult.COMPLETED:
            return cls.PUBLISHED_FINAL
        if quiet and result is MoveFromStagingResult.NO_MOVE_APPLICABLE:
            return cls.SHARED_PATH
        return cls.EXISTING_FINAL if prior_final else cls.LOCAL

    @property
    def placed(self) -> bool:
        return self in (self.EXISTING_FINAL, self.PUBLISHED_FINAL)

    @property
    def pending(self) -> bool:
        return self in (self.DEFER, self.RETRY)

    @property
    def published(self) -> bool:
        return self is self.PUBLISHED_FINAL

    @property
    def settled(self) -> bool:
        """A missing source with existing Final can settle without proving a new move."""
        return self.placed or self is self.LOCAL


class DownloadCompletion(Enum):
    LOCAL = auto()              # No verified staging move
    PLACED = auto()             # Verified Final publication
    ALREADY_PLACED = auto()     # Manual completion with the prior move marker intact


class PlacementHistory(Enum):
    RETAIN = auto()
    RECORD = auto()
    PROJECT = auto()


@dataclass(frozen=True, slots=True)
class PlacementCompletion:
    marker: DownloadCompletion
    history: PlacementHistory
    request_scans: bool

    @classmethod
    def retry(cls, *, published: bool, already_final: bool) -> PlacementCompletion:
        return cls(DownloadCompletion.PLACED if published else DownloadCompletion.ALREADY_PLACED,
                   PlacementHistory.RETAIN if already_final else PlacementHistory.RECORD, request_scans=True)

    @classmethod
    def durable_publication(cls, *, project_history: bool) -> PlacementCompletion:
        return cls(DownloadCompletion.PLACED, PlacementHistory.PROJECT if project_history else PlacementHistory.RETAIN,
                   request_scans=False)

    @property
    def published(self) -> bool:
        return self.marker is DownloadCompletion.PLACED

    @property
    def rescan_local(self) -> bool:
        return self.request_scans and self.history is not PlacementHistory.RETAIN


@dataclass(frozen=True, slots=True)
class PlacementOperation:
    """Apply one admitted operation inside its caller's existing authority fence.

    Persist owns the durable state. Resuming a key does not copy it or create
    a parallel registry. Child resume grants belong to their exact leaf.
    """

    persist: ControllerPersist
    file_id: str

    def complete(self, outcome: PlacementOutcome) -> bool:
        if outcome.pending:
            raise ValueError("unsettled placement")
        if outcome is PlacementOutcome.SHARED_PATH:
            self.persist.resume_source_identities.pop(self.file_id, None)
        return self.commit(DownloadCompletion.PLACED if outcome.placed else DownloadCompletion.LOCAL)

    def commit(self, marker: DownloadCompletion) -> bool:
        if marker is not DownloadCompletion.LOCAL:
            self.persist.resume_source_identities.pop(self.file_id, None)
        return self._record(marker)

    def offer_publication(
            self, is_current: Callable[[], bool], *, directory: bool, record: bool,
    ) -> ProvisionalPlacement:
        """Keep the original resume grant until this exact handoff confirms."""
        persist, key = self.persist, self.file_id
        provisional = ProvisionalPlacement(
            self, is_current, record and key not in persist.final_move_succeeded_file_names,
            record and not directory and key not in persist.downloaded_file_names,
            persist.resume_source_identities.get(key) if directory and record else None,
        )
        if record:
            self._record(DownloadCompletion.PLACED)
        return provisional

    def _record(self, marker: DownloadCompletion) -> bool:
        """Return whether this transaction inserted the downloaded marker."""
        persist, key = self.persist, self.file_id
        if marker is DownloadCompletion.PLACED:
            persist.final_move_succeeded_file_names.add(key)
        elif marker is DownloadCompletion.LOCAL:
            persist.final_move_succeeded_file_names.discard(key)
        inserted = key not in persist.downloaded_file_names
        persist.downloaded_file_names.add(key)
        return inserted

    def settle_child(
            self, outcome: PlacementOutcome, retries: ChildPlacementRetries,
            resumes: ChildResumeOwner, resume: ChildResume | None,
    ) -> bool:
        if outcome is PlacementOutcome.RETRY:
            retries.failed(self.file_id)
        if not outcome.settled:
            return False
        retries.discard(self.file_id)
        marker = DownloadCompletion.PLACED if outcome.published else DownloadCompletion.ALREADY_PLACED
        self._record(marker)
        if outcome.published and resume is not None:
            resumes.consume(self.file_id, resume)
        return True


@dataclass(frozen=True, slots=True)
class ProvisionalPlacement:
    operation: PlacementOperation
    is_current: Callable[[], bool]
    added_final: bool
    added_download: bool
    resume: tuple[int, int] | None

    def confirm(self) -> bool:
        if not self.is_current():
            return False
        identities = self.operation.persist.resume_source_identities
        key = self.operation.file_id
        if self.resume is not None and identities.get(key) is self.resume:
            identities.pop(key)
        return True

    def revoke(self, persist: ControllerPersist) -> None:
        if persist is not self.operation.persist:
            return
        if self.added_final:
            persist.final_move_succeeded_file_names.discard(self.operation.file_id)
        if self.added_download:
            persist.downloaded_file_names.discard(self.operation.file_id)
