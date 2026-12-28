"""Project one retiring regular file until the full Local scan catches up."""

from __future__ import annotations

from typing import TYPE_CHECKING

from model import ModelFile
from system import SystemFile

from .file_state_policy import LeafCompletion, settle_root_completion
from .model_row_projection import fill_model_file
from .pending_completion_floor import PendingCompletionRecord, regular_job_identity
from .pending_regular import PendingRegular, RegularAuthority
from .placement_commands import retry_paths_overlap

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication
    from .model_builder import ModelBuilder


def deferred_regular_row(
        previous: ModelFile, candidate: ModelFile, update: CandidatePublication, authority: RegularAuthority,
) -> ModelFile | None:
    """Drop a retired writer's rate without granting the deferred move."""
    controller = update.folders.controller
    key = candidate.file_id
    pending = controller._pending_completions.regular
    retired = pending.record(key)
    if (retired is None or regular_job_identity(retired.job) is None
            or previous.state != ModelFile.State.DOWNLOADING or previous.is_dir
            or previous.explicitly_stopped or previous.final_move_succeeded or previous.final_move_pending
            or candidate.explicitly_stopped or candidate.final_move_succeeded or candidate.is_dir
            or candidate.path_pair_id is None or candidate.parent is not None
            or retired.pair_id != candidate.path_pair_id or retired.name != candidate.name
            or previous.file_id != key or previous.remote_size != candidate.remote_size
            or previous.remote_modified_timestamp != candidate.remote_modified_timestamp
            or candidate.state != ModelFile.State.DOWNLOADED or not candidate.complete_local_coverage
            or not candidate.remote_present or not candidate.remote_size or candidate.local_size != candidate.remote_size
            or update.choice.pair.build is not None or update.local_source(key, candidate)[0] == "final"
            or not authority.current(retired) or not authority.permits(retired, None)):
        return None

    rows = update.transfer.rows
    state = controller._lftp_status
    census = state.origin(rows.epoch)
    if (rows.epoch != controller._Controller__progress_publication_epoch or not rows.intake.accepted_snapshot
            or census is None or not census.complete or census is not state.latest
            or census.statuses is not rows.intake.rows or census.unobserved
            or not controller._completion_custody().census_current()
            or key in rows.raw_index or key in update.evidence.poll.active
            or candidate.name in update.evidence.poll.unscoped
            or any(row.path_pair_id in (None, retired.pair_id) and retry_paths_overlap(row.name, retired.name)
                   for row in census.statuses)):
        return None

    published, job = update.folders.model.published_file_with_job_identity(key)
    if (published is None or published.state != ModelFile.State.DOWNLOADING
            or published.explicitly_stopped or (job is not None and job != retired.job)):
        return None
    proof = pending.current(key, authority)
    if proof is not None and update.model_builder.has_verified_pending_regular_source(key, proof["root"]) is True:
        # A current, post-retirement Stage proof is enough for the existing
        # pending placement view. The placement gate still owns execution.
        row = candidate.detached_snapshot()
        # A DOWNLOADED transition would also notify completion listeners.
        # Only the pending flag and proven Stage count belong on this row.
        row.state = ModelFile.State.DOWNLOADING
        # A later replacement or resumable checkpoint must not inherit
        # this Stage observation as a measured writer counter.
        row.download_progress = published.download_progress
        row.transferred_size = published.transferred_size
        row.display_size_total = row.display_transferred_size = row.remote_size
        row.final_move_pending = True
    elif published.downloading_speed is not None or published.eta is not None or published.is_stoppable:
        # A complete-looking scan can predate retirement or be preallocated.
        # Until the fresh probe succeeds, preserve only the published bytes.
        row = published.detached_snapshot()
    else:
        return None
    row.downloading_speed = row.eta = None
    row.is_stoppable = False
    return row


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
