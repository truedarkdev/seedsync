"""Project one retiring regular file until the full Local scan catches up."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from model import ModelFile
from model.transfer import TransferKind, TransferStatus
from system import SystemFile

from .file_state_policy import LeafCompletion, settle_root_completion
from .model_row_projection import fill_model_file
from .pending_completion_floor import PendingCompletionRecord, regular_job_identity
from .pending_regular import PendingRegular, RegularAuthority

if TYPE_CHECKING:
    from .candidate_publication import CandidatePublication


def renamed_preview(previous: ModelFile, candidate: ModelFile, update: CandidatePublication) -> ModelFile | None:
    """An older cached census must not undo the last measurement at native rename."""
    if (candidate.is_dir or candidate.parent is not None or not candidate.complete_local_coverage
            or candidate.state != ModelFile.State.DOWNLOADING or candidate.is_stoppable
            or candidate.explicitly_stopped or candidate.final_move_active or candidate.final_move_pending
            or candidate.final_move_succeeded or candidate.resume_checkpoint_present
            or not candidate.remote_present or not candidate.local_present
            or not candidate.remote_size or candidate.local_size != candidate.remote_size
            or previous.file_id != candidate.file_id or previous.state != ModelFile.State.DOWNLOADING
            or previous.explicitly_stopped or previous.final_move_pending or previous.final_move_active
            or previous.remote_size != candidate.remote_size
            or previous.remote_modified_timestamp != candidate.remote_modified_timestamp):
        return None
    key, pair = candidate.file_id, candidate.path_pair_id
    rows = update.transfer.rows
    if (rows.intake.source != "cached_inflight" or not pair or update.choice.pair.build is not None
            or (pair, candidate.name) in update.scan_wave.result.remote_touched
            or (isinstance(update.scan_wave.remote_incomplete, (set, frozenset))
                and pair in update.scan_wave.remote_incomplete)):
        return None
    controller = update.folders.controller
    builder = update.model_builder
    status = builder.get_lftp_status(key)
    stage = builder.get_active_source_root(key)
    state = controller._lftp_status
    origin = state.origin(rows.epoch)
    if (origin is None or not origin.complete or origin.exits or origin.unobserved
            or not state.refreshing_current(
                rows.intake, rows.epoch, controller._Controller__progress_publication_epoch, datetime.now())
            or getattr(controller, "_Controller__progressive_remote_scan_session_changed", False)
            or getattr(getattr(controller, "_transfer_settings", None), "awaiting_invalidation", False)
            or controller._Controller__lftp_owner.pending_read(rows.epoch) is None
            or key in controller._pending_completions or key in controller._Controller__pending_queues
            or status is None or status.type is not TransferKind.SEGMENTED
            or status.state != TransferStatus.State.RUNNING or status.path_pair_id != pair
            or status.name != candidate.name or len(rows.raw_index.get(key, ())) != 1
            or rows.raw_index[key][0] is not status or builder.get_local_source_root(key) is not None
            or stage is None or stage.size != candidate.remote_size
            or stage.timestamp_modified != candidate.remote_modified_timestamp):
        return None
    updater = controller._Controller__updater
    if (not updater._continues_regular_counter(status, False)
            or not updater._checkpoint_ownership.renamed_temporary(key, stage)):
        return None
    published, job = update.folders.model.published_file_with_job_identity(key)
    overlay = state.measured_preview(status, rows.epoch)
    if overlay is None:
        return None
    if previous.is_stoppable:
        if job != (status.id, status.type.value) or update.folders.model.active_progress_overlay(key) is not overlay:
            return None
    else:
        # A second rebuild can follow the same rename before the read
        # returns. Only carry the exact projection already displayed.
        if (job is not None and job != (status.id, status.type.value)
                or not previous.complete_local_coverage or previous.local_size != stage.size
                or previous.transferred_size != overlay.transferred_size):
            return None
    raw = status.total_transfer_state
    if (published is None or published.state != ModelFile.State.DOWNLOADING
            or type(raw.size_local) is not int or type(overlay.transferred_size) is not int
            or not 0 < raw.size_local == candidate.transferred_size < overlay.transferred_size < candidate.remote_size
            or raw.size_remote != candidate.remote_size or published.transferred_size != overlay.transferred_size
            or published.download_progress != overlay.download_progress):
        return None

    # Copy measured progress only. The scan owns the source and controls,
    # and normal intake still owns retirement and any permission to move.
    row = candidate.detached_snapshot()
    row.transferred_size = overlay.transferred_size
    row.download_progress = overlay.download_progress
    row.downloading_speed = row.eta = None
    return row


def deferred_regular_row(
        previous: ModelFile, candidate: ModelFile, update: CandidatePublication, authority: RegularAuthority,
) -> ModelFile | None:
    """Drop a retired writer's rate without granting the deferred move."""
    controller = update.folders.controller
    key = candidate.file_id
    pending = controller._pending_completions.regular
    retired = pending.record(key)
    waiting = candidate.state == ModelFile.State.DOWNLOADING and unchanged_stage(previous, candidate)
    terminal = (candidate.state == ModelFile.State.DOWNLOADED and candidate.complete_local_coverage
                and candidate.local_size == candidate.remote_size)
    if (retired is None or regular_job_identity(retired.job) is None
            or previous.state != ModelFile.State.DOWNLOADING or previous.is_dir
            or previous.explicitly_stopped or previous.final_move_succeeded or previous.final_move_pending
            or candidate.explicitly_stopped or candidate.final_move_succeeded or candidate.is_dir
            or candidate.path_pair_id is None or candidate.parent is not None
            or retired.pair_id != candidate.path_pair_id or retired.name != candidate.name
            or previous.file_id != key or previous.remote_size != candidate.remote_size
            or previous.remote_modified_timestamp != candidate.remote_modified_timestamp
            or not (terminal or waiting) or not candidate.remote_present or not candidate.remote_size
            or update.choice.pair.build is not None or update.local_source(key, candidate)[0] == "final"
            or not authority.current(retired) or not authority.permits(retired, None)):
        return None

    published = update.retired_publication(candidate, retired.job)
    if published is None:
        return None
    proof = pending.current(key, authority)
    evictions = update.transfer.evictions
    if (proof is None and evictions is not None and key in evictions.file_ids
            and evictions.retired_identities.get(key) == retired.job):
        proof = pending.presentation_probe(key, authority, controller._Controller__active_scan_process)
    source = proof["root"] if proof else None
    if (proof is not None and isinstance(source, SystemFile)
            and update.model_builder.has_verified_pending_regular_source(key, source) is True):
        # A current, post-retirement Stage proof is enough for the existing
        # pending placement view. The placement gate still owns execution.
        row = candidate.detached_snapshot()
        if waiting:
            remote = update.model_builder.get_remote_source_root(key)
            fill_model_file(row, remote, source, None, remote_has_content=candidate.remote_has_transferable_content)
            row.complete_local_coverage = True
        # A DOWNLOADED transition would also notify completion listeners.
        # Only the pending flag and proven Stage count belong on this row.
        row.state = ModelFile.State.DOWNLOADING
        # A later replacement or resumable checkpoint must not inherit
        # this Stage observation as a measured writer counter.
        row.download_progress = published.download_progress
        row.transferred_size = published.transferred_size
        row.display_size_total = row.display_transferred_size = row.remote_size
        row.final_move_pending = True
        local = update.model_builder.get_local_source_root(key)
        pending.bind_moving_stage(key, local, proof)
        if waiting and local is None and candidate.local_size == 0:
            active = update.model_builder.get_active_source_root(key)
            if active is not None and active.active_stat_witness == (*proof["source_identity"][:3], 1, "temporary_ctime"):
                scans = controller._Controller__progressive_local_scan_state
                pending.bind_preview(key, active, proof, scans.completed_pair_token(candidate.path_pair_id))
    elif terminal and (published.downloading_speed is not None or published.eta is not None or published.is_stoppable):
        # A complete-looking scan can predate retirement or be preallocated.
        # Until the fresh probe succeeds, preserve only the published bytes.
        row = published.detached_snapshot()
    else:
        return None
    row.downloading_speed = row.eta = None
    row.is_stoppable = False
    return row


def retains_unread_preview(
        previous: ModelFile, candidate: ModelFile, update: CandidatePublication, authority: RegularAuthority,
) -> bool:
    """Keep the exact preview while the same Active scan is still reading peers."""
    controller = update.folders.controller
    pending = controller._pending_completions.regular
    key, pair = candidate.file_id, candidate.path_pair_id
    retired = pending.record(key)
    if (retired is None or pair is None or candidate.parent is not None or previous.file_id != key
            or previous.state != ModelFile.State.DOWNLOADING or not previous.complete_local_coverage
            or previous.local_size != previous.remote_size or previous.explicitly_stopped
            or previous.final_move_succeeded or previous.final_move_active or previous.is_dir
            or candidate.state != ModelFile.State.DEFAULT or candidate.local_size != 0
            or not candidate.local_present or candidate.is_dir or candidate.explicitly_stopped
            or candidate.resume_checkpoint_present or candidate.final_move_succeeded
            or not candidate.remote_present or candidate.remote_size != previous.remote_size
            or candidate.remote_modified_timestamp != previous.remote_modified_timestamp
            or update.choice.pair.build is not None or update.scan_wave.drain.active is not None
            or update.model_builder.get_local_source_root(key) is not None
            or update.local_source(key, candidate)[0] == "final"
            or controller._Controller__is_explicitly_stopped(candidate.name, pair)
            or update.retired_publication(candidate, retired.job, renew_preview=True) is None):
        return False
    scans = controller._Controller__progressive_local_scan_state
    if (scans.failure_pending(pair, candidate.name) or scans.access_denied(pair, candidate.name)
            or scans.has_root_move_invalidation(pair, candidate.name)):
        return False
    proof = pending.presentation_probe(key, authority, controller._Controller__active_scan_process)
    builder = update.model_builder
    return (proof is not None and builder.has_verified_pending_regular_source(key, proof["root"]) is True
            and pending.retain_preview(
                key, builder.get_active_source_root(key), proof, scans.completed_pair_token(pair),
                fresh=update.transfer.rows.intake.accepted_snapshot,
            ))


def unchanged_stage(previous: ModelFile, candidate: ModelFile) -> bool:
    """Also recognize a retained reading behind a verified Moving row."""
    # A final sidecar read can advance the Local checkpoint without
    # advancing the retired job's last measured byte count.
    advanced = (
        previous.state == candidate.state == ModelFile.State.DOWNLOADING
        and not previous.explicitly_stopped and not previous.final_move_pending and not previous.final_move_succeeded
        and candidate.resume_checkpoint_present and previous.local_size is not None and candidate.local_size is not None
        and previous.transferred_size is not None and candidate.transferred_size == previous.transferred_size
        and 0 <= previous.local_size < candidate.local_size <= previous.transferred_size
    )
    behind = (
        previous.state == ModelFile.State.DOWNLOADING
        and previous.final_move_pending and previous.complete_local_coverage
        and not previous.explicitly_stopped and not previous.final_move_succeeded
        and previous.local_size == previous.remote_size
        and candidate.local_size is not None and candidate.local_size > 0
        and ((candidate.state == ModelFile.State.DOWNLOADING and candidate.transferred_size == previous.transferred_size)
             or (candidate.state == ModelFile.State.DEFAULT and candidate.transferred_size is None
                 and candidate.download_progress is None))
    )
    return (
        previous.state in (ModelFile.State.QUEUED, ModelFile.State.DOWNLOADING)
        and candidate.state in (ModelFile.State.DEFAULT, ModelFile.State.DOWNLOADING)
        and previous.file_id == candidate.file_id and candidate.parent is None
        and not previous.is_dir and not candidate.is_dir and not candidate.explicitly_stopped
        and not candidate.complete_local_coverage and not candidate.final_move_succeeded
        and candidate.remote_size is not None and candidate.remote_size == previous.remote_size
        and candidate.remote_modified_timestamp == previous.remote_modified_timestamp
        and (candidate.local_size == previous.local_size or behind or advanced)
        and (candidate.local_size is None or 0 <= candidate.local_size < candidate.remote_size)
    )


def project_regular_handoff(
        previous: ModelFile, candidate: ModelFile, pending: PendingRegular,
        authority: RegularAuthority, update: CandidatePublication, progress: PendingCompletionRecord,
) -> bool:
    """Credit only the exact Stage probe, or retain the last reading while it runs.

    Placement must still reserve this candidate and recheck all ownership
    and physical proofs before the model can publish it.
    """
    key = candidate.file_id
    builder = update.model_builder
    receipt = pending.current(key, authority)
    if (previous.final_move_pending and candidate.state == ModelFile.State.DEFAULT
            and previous.local_size != candidate.local_size):
        # The writer's counters can expire while the next poll is in flight.
        # Only the very same Local checkpoint can still be behind Moving.
        controller = update.folders.controller
        local = builder.get_local_source_root(key)
        if (receipt is None or local is None or local.size != candidate.local_size
                or not pending.matches_moving_stage(key, local, receipt)
                or controller._Controller__active_scan_process.generation != receipt["scan_generation"]):
            return False
        scans = controller._Controller__progressive_local_scan_state
        if not scans.standing_stage_checkpoint(local, receipt["root"]):
            return False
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
    # A lagging Local reading never extends the original Stage proof.
    # Only the current, verified observation above can renew Moving.
    if (previous.final_move_pending or previous.state != ModelFile.State.DOWNLOADING
            or not pending.hold_for_observation(key, authority)):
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
