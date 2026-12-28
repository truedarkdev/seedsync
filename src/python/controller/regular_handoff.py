"""Project one retiring regular file until the full Local scan catches up."""

from __future__ import annotations

from typing import TYPE_CHECKING

from model import ModelFile
from system import SystemFile

from .file_state_policy import LeafCompletion, settle_root_completion
from .model_row_projection import fill_model_file
from .pending_completion_floor import PendingCompletionRecord
from .pending_regular import PendingRegular, RegularAuthority

if TYPE_CHECKING:
    from .model_builder import ModelBuilder


def unchanged_stage(previous: ModelFile, candidate: ModelFile) -> bool:
    """A new zero after positive Local bytes is a reset, never a handoff."""
    return (
        previous.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)
        and candidate.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADING)
        and previous.file_id == candidate.file_id and candidate.parent is None
        and not previous.is_dir and not candidate.is_dir and not candidate.explicitly_stopped
        and not candidate.complete_local_coverage and not candidate.final_move_succeeded
        and candidate.remote_size is not None and candidate.remote_size == previous.remote_size
        and candidate.remote_modified_timestamp == previous.remote_modified_timestamp
        and candidate.local_size == previous.local_size
        and (candidate.local_size is None or 0 <= candidate.local_size < candidate.remote_size)
    )


def project_regular_handoff(
        previous: ModelFile, candidate: ModelFile, pending: PendingRegular,
        authority: RegularAuthority, builder: ModelBuilder, progress: PendingCompletionRecord,
) -> bool:
    """Credit only the exact Stage probe, or retain the last reading while it runs.

    Placement must still reserve this candidate and recheck all ownership
    and physical proofs before the model can publish it.
    """
    key = candidate.file_id
    receipt = pending.current(key, authority)
    if candidate.state == ModelFile.State.DOWNLOADING:
        # A retained byte floor can outlive a short or missing observation.
        # It never restores the retired job's rate or its time estimate.
        record = pending.record(key)
        if record is None or not authority.current(record) or not authority.permits(record, None):
            return False
        candidate.downloading_speed = None
        candidate.eta = None
    if receipt is not None:
        source = receipt["root"]
        remote = builder.get_remote_source_root(key)
        if (remote is None or not isinstance(source, SystemFile)
                or builder.has_verified_pending_regular_source(key, source) is not True):
            return False
        candidate.state = ModelFile.State.DEFAULT
        fill_model_file(candidate, remote, source, None, remote_has_content=candidate.remote_has_transferable_content)
        candidate.complete_local_coverage = True
        projection = settle_root_completion(
            candidate, remote, source, LeafCompletion(None, True),
            has_status=False, has_retained_transfer=False, downloaded_marker=False, has_recent_transfer=lambda: False,
        )
        projection.mark_pending_placement(candidate, staged=True, independent=False)
        return True
    if previous.state != ModelFile.State.DOWNLOADING or not pending.hold_for_observation(key, authority):
        return False
    candidate.state = ModelFile.State.DOWNLOADING
    # The committed overlay can be newer than the structural row. Use its
    # exact counters only for the job whose first Stage check is in flight.
    retired = pending.record(key)
    provenance = progress.provenance()
    published = provenance.publication
    if (retired is not None and provenance.committed and published is not None
            and published.job_identity == provenance.identity == retired.job
            and type(count := published.overlay.transferred_size) is int
            and candidate.remote_size is not None and 0 <= count <= candidate.remote_size):
        candidate.transferred_size = count
        candidate.download_progress = published.overlay.download_progress
        return True
    candidate.transferred_size = previous.transferred_size
    candidate.download_progress = previous.download_progress
    candidate.display_transferred_size = previous.display_transferred_size
    return True
