"""Release retired transfer counters only for the job proved resumable by a physical scan."""

from dataclasses import dataclass
from datetime import datetime
from itertools import chain
from typing import Iterable, Mapping, Sequence, TYPE_CHECKING

from model.transfer import TransferStatus
from model import Model, ModelFile

from .active_progress_publication import status_rows_by_file_id
from .pending_completion import PendingCompletions
from .pending_completion_floor import PendingCompletionProgress, completion_job_identity, regular_job_identity
from .pending_completion_proof import ActiveCheckpoints, LocalScanCohort, has_mirror_checkpoint, pending_completion_subject
from .scan.progressive import _ProgressiveScanAccumulator

if TYPE_CHECKING:
    from .model_builder import ModelBuilder


@dataclass(frozen=True, slots=True)
class CheckpointRelease:
    file: ModelFile
    identity: tuple[int, str]
    retired_at: datetime | None

    def clear_live_progress(self) -> None:
        file = self.file
        if file.state == ModelFile.State.DOWNLOADING and not file.explicitly_stopped:
            file.state = ModelFile.State.DEFAULT
            file.transferred_size = file.download_progress = file.downloading_speed = file.eta = None
            file.is_stoppable = False


def _replacement_active(rows: Iterable[TransferStatus], retired: tuple[int, str]) -> bool:
    # Hidden transport rows still count. Synthetic Queue rows lack a real job identity.
    for row in rows:
        if getattr(row, "state", None) in (TransferStatus.State.QUEUED, TransferStatus.State.RUNNING):
            job = completion_job_identity((getattr(row, "id", None), getattr(getattr(row, "type", None), "value", None)))
            if job is not None and job != retired:
                return True
    return False


@dataclass(frozen=True, slots=True)
class CheckpointSources:
    model: Model
    builder: "ModelBuilder"
    active_scan: object
    local_cohort: LocalScanCohort | None
    local_roots: _ProgressiveScanAccumulator | None
    remote_pairs: set[str | None]

    def _mirror(self, file: ModelFile, key: str, retired_at: datetime | None) -> bool:
        return (file.full_path == file.name and file.path_pair_id in self.remote_pairs
                and isinstance(retired_at, datetime) and self.local_cohort is not None
                and isinstance(self.local_roots, _ProgressiveScanAccumulator)
                and has_mirror_checkpoint(file, key, retired_at, self.local_cohort, self.builder, self.local_roots))

    def releases(
            self, pending: PendingCompletions, progress: PendingCompletionProgress, retired: Mapping[str, tuple[int, str]],
            raw: Mapping[str, Sequence[TransferStatus]], displayed: Iterable[TransferStatus],
    ) -> dict[str, CheckpointRelease]:
        active = visible = None
        releases = {}
        for key in pending.snapshot().file_ids:
            provenance = progress.record(key).provenance()
            identity = provenance.identity or retired.get(key)
            retired_at = provenance.publication.retired_at if provenance.publication is not None else None
            # A structural row can lack a published progress identity. The
            # physical retirement still bounds which scans may resume it.
            record = pending.regular.record(key)
            if record is not None and retired_at is None and (job := regular_job_identity(record.job)) is not None:
                if provenance.invalidated or identity not in (None, job):
                    continue
                identity, retired_at = job, record.retired_at
            if identity is None:
                continue
            file = pending_completion_subject(pending, self.model, key)
            if file is None:
                continue
            if file.is_dir:
                # A directory needs its own retired MIRROR identity and accepted source tree.
                if (provenance.identity is None or identity[1] != "mirror"
                        or not self._mirror(file, key, retired_at)):
                    continue
            else:
                if active is None:
                    active = ActiveCheckpoints.from_scan(self.active_scan)
                if not active.covers(key, retired_at):
                    continue
            if visible is None:
                visible = status_rows_by_file_id(displayed)
            if not _replacement_active(chain(raw.get(key, ()), visible.get(key, ())), identity):
                releases[key] = CheckpointRelease(file, identity, retired_at)
        return releases
