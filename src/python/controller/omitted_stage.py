"""Display verified PGET renames before the next Active scan. Never retire an owner."""

from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime
import os
from os import scandir
import stat
import sys
import time

from common import Constants, native_poll
from lftp import Lftp
from model import ModelFile
from model.transfer import TransferKind, TransferStatus
from system import SystemFile, SystemScanner

from .automatic_placement import move_publication_binding, regular_authority
from .lftp_status_intake import LftpStatusState
from .model_row_projection import fill_model_file
from .path_pair_runtime import staging_path
from .placement_commands import ScopedOwnerOverlap, retry_paths_overlap
from .placement_completion import MoveBinding
from .retained_transfer_progress import SourceVersion
from .scan.active_scanner import _probe_pending_regular


@dataclass(frozen=True, slots=True, repr=False)
class _Writer:
    key: str
    pair: str
    name: str
    job: int
    binding: MoveBinding
    source: SourceVersion
    inode: tuple
    session: tuple[int, int, int]
    scan_session: str
    named: tuple | None = None


@dataclass(frozen=True, slots=True, repr=False)
class _Stage:
    writer: _Writer
    leaf: SystemFile
    observed_ns: int
    slots: frozenset[tuple[int, str, bool]]


def _session(backend):
    process, slots = backend.writer_session()
    return id(process), process.pid, slots


def _temporary_inode(path: str) -> tuple[int, int]:
    leaf = os.lstat(path)
    if not stat.S_ISREG(leaf.st_mode) or leaf.st_nlink != 1:
        raise ValueError("ambiguous temporary file")
    return leaf.st_dev, leaf.st_ino


def _writer_refusal(process, inode: tuple, required: tuple[str, ...] = ()) -> str | None:
    """Inspect only this child. A partial descriptor pass cannot prove closure."""
    if not sys.platform.startswith("linux") or process.isalive() is not True:
        return "descriptors_unknown"
    pid = process.pid
    directory = f"/proc/{pid}/fd"

    def descriptors():
        with scandir(directory) as entries:
            result = set()
            for entry in entries:
                if len(result) >= 128 or not entry.name.isdecimal():
                    return None
                result.add(entry.name)
            return result

    # A peer can open its temporary file before its first byte counter.
    # Require that exact file on this child, stable across the same pass
    # that excludes the retiring writer. Size alone proves nothing.
    try:
        expected = {path: _temporary_inode(path) for path in required}
    except FileNotFoundError:
        return "peer_missing"
    writable = set()
    before = descriptors()
    if not before:
        return "descriptors_unknown"
    for fd in before:
        with open(f"/proc/{pid}/fdinfo/{fd}", "rb") as stream:
            flags, = (int(line.split()[1], 8) for line in stream.read(4096).splitlines()
                      if line.startswith(b"flags:"))
        if flags & os.O_ACCMODE in (os.O_WRONLY, os.O_RDWR):
            opened = os.stat(f"{directory}/{fd}")
            if stat.S_ISREG(opened.st_mode):
                identity = opened.st_dev, opened.st_ino
                if identity == inode[:2]:
                    return "still_open"
                writable.add(identity)
    if before != descriptors() or process.pid != pid or process.isalive() is not True:
        return "descriptors_unknown"
    for path, value in expected.items():
        if value not in writable or _temporary_inode(path) != value:
            return "peer_not_writable"
    return None


def _running_slots(writer: _Writer, rows, *, complete: bool) -> frozenset[tuple[int, str, bool]] | None:
    jobs, targets = {}, set()
    for row in rows:
        if (row.path_pair_id != writer.pair or not row.name or "/" in row.name or "\\" in row.name
                or retry_paths_overlap(row.name, writer.name) or row.file_id in targets):
            return None
        targets.add(row.file_id)
        if row.state is TransferStatus.State.RUNNING:
            if (row.type is not TransferKind.SEGMENTED or type(row.id) is not int or row.id <= 0
                    or row.id in jobs or row.id == writer.job):
                return None
            size = row.total_transfer_state.size_local
            if size is not None and (type(size) is not int or size < 0):
                return None
            jobs[row.id] = (row.id, row.name, bool(size))
    # A complete census can independently retire the job even when it
    # was the last writer. Incomplete polls still need every slot filled.
    if len(jobs) > writer.session[2] or (not complete and len(jobs) != writer.session[2]):
        return None
    return frozenset(jobs.values())


def _observe(backend, writer: _Writer, rows, complete: bool) -> _Stage | str | None:
    slots = _running_slots(writer, rows, complete=complete)
    if slots is None:
        return None if any(row.file_id == writer.key for row in rows) else "slots_unverified"
    if _session(backend) != writer.session:
        return "session_changed"
    epoch, generation, final, stage = writer.binding
    request = (writer.key, writer.name, writer.pair, (writer.job, "pget"), datetime.now(),
               epoch, final, stage, generation)
    observed_ns = time.monotonic_ns()
    proof = _probe_pending_regular(SystemScanner(stage, staging=True), request)
    if not proof or proof["source_identity"][:3] != writer.inode[:3]:
        return "stage_unverified"
    leaf = proof["root"]
    required = tuple(os.path.join(stage, name + Constants.LFTP_TEMP_FILE_SUFFIX)
                     for _, name, measured in slots if not measured)
    if SourceVersion.of(leaf) != writer.source:
        return "source_changed"
    refusal = _writer_refusal(backend.writer_session()[0], writer.inode, required)
    if refusal is not None:
        return refusal
    end = os.lstat(os.path.join(stage, writer.name))
    identity = (end.st_dev, end.st_ino, end.st_mode, end.st_size, end.st_mtime_ns, end.st_ctime_ns)
    if (end.st_nlink != 1 or identity != proof["source_identity"] or _session(backend) != writer.session
            or writer.named is not None and writer.named != identity):
        return "stage_changed"
    return _Stage(replace(writer, named=identity), leaf, observed_ns, slots)


def _capture(controller, epoch):
    backend = controller._Controller__lftp
    if not isinstance(backend, Lftp):
        return ()
    receipt = controller._lftp_status.origin(epoch)
    if (receipt is None or controller._path_pair_refresh.requested or controller._lftp_status.retry_active
            or len(receipt.statuses) > 128 or len({s.file_id for s in receipt.statuses}) != len(receipt.statuses)):
        return ()
    session = _session(backend)
    if type(session[1]) is not int or session[1] <= 0 or type(session[2]) is not int or not 1 <= session[2] <= 32:
        return ()
    pending = controller._pending_completions
    builder = controller._Controller__model_builder
    prior = {}
    for item in receipt.staged_display:
        writer = item.writer
        if writer.session != session:
            continue
        if receipt.complete:
            # Stop probing a retired writer once the scanner takes over
            # or its exact job no longer owns this pending handoff.
            record = pending.regular.record(writer.key)
            if (record is None or record.job != (writer.job, TransferKind.SEGMENTED.value)
                    or pending.regular.has_proof(writer.key)):
                continue
        prior[writer.key] = writer
    for status in (*receipt.statuses, *receipt.unobserved):
        key, pair = status.file_id, status.path_pair_id
        if (not pair or status.type is not TransferKind.SEGMENTED or status.state is not TransferStatus.State.RUNNING
                or key in pending or key in prior or type(status.id) is not int or status.id <= 0
                or builder.get_lftp_status(key) is not status):
            continue
        remote = builder.get_remote_source_root(key)
        if remote is None or remote.is_dir or not remote.size or remote.name_lossy or remote.scan_incomplete:
            continue
        custody = builder.active_staging_custody(key)
        if not custody or len(custody) != 1 or custody[0][1][3:] != (1, "temporary_ctime"):
            continue
        binding = move_publication_binding(controller, key, pair)
        if type(binding.lifecycle_epoch) is not int or not binding.final_root or not binding.staging_root:
            continue
        # With no shared override each enabled pair still owns a
        # dedicated Stage. Require its exact runtime-resolved default.
        if (not controller._Controller__explicit_staging_path_configured
                and binding.staging_root != staging_path(binding.final_root)):
            continue
        prior[key] = _Writer(key, pair, status.name, status.id, binding, SourceVersion.of(remote),
                             custody[0][1], session, controller._Controller__active_scan_process.session_token)
    return tuple(prior.values()) if len(prior) <= 32 else ()


def bind_stage_observation(controller, poll, epoch):
    """Freeze bounded prior identities, then do all filesystem work on the native worker."""
    try:
        writers = _capture(controller, epoch)
        if not writers:
            return poll
        backend = controller._Controller__lftp
    except Exception:
        return poll

    # The parser's timed context ends when poll() returns. Bind the
    # optional receipt now, never look up a later poll on the worker.
    event = None
    with suppress(Exception):
        event = controller._lftp_status.native_observation

    def run():
        result = poll()
        if not result.healthy or not (result.statuses or result.complete):
            return result
        checked = []
        for writer in writers:
            try:
                observation = _observe(backend, writer, result.statuses, result.complete)
            except Exception:
                observation = "probe_unavailable"
            if isinstance(observation, _Stage):
                checked.append(observation)
            if event is not None and observation is not None:
                with suppress(Exception):
                    if isinstance(observation, _Stage):
                        outcome = ("verified_measured" if all(slot[2] for slot in observation.slots)
                                   else "verified_peer_writer")
                    else:
                        outcome = observation
                    native_poll.note_stage(event, writer.key, outcome)
        return result._replace(staged_display=tuple(checked)) if checked else result

    return run


def _display_allowed(controller, writer: _Writer, previous: ModelFile, *, retired: bool) -> bool:
    key, pair, name = writer.key, writer.pair, writer.name
    pending = controller._pending_completions
    authority = regular_authority(controller, pending)
    if (not isinstance(controller._Controller__lftp, Lftp)
            or authority.session != writer.scan_session or authority.refreshing
            or authority.binding(key, pair) != writer.binding or not isinstance(authority.fences, dict)
            or authority.fences.get((pair, name)) or (key in pending) != retired
            or controller._Controller__is_explicitly_stopped(name, pair)
            or controller._pair_work.reserved(pair)
            or _session(controller._Controller__lftp) != writer.session):
        return False
    if retired:
        record = pending.regular.record(key)
        if (record is None or record.job != (writer.job, TransferKind.SEGMENTED.value)
                or not authority.current(record) or pending.regular.has_proof(key)):
            return False
    # Ignore only this transfer and its own retirement. A real Active
    # proof belongs to the normal placement path, never this preview.
    activity = replace(controller.pair_activity, running=lambda: (controller._Controller__active_extracting_file_names, ()))
    conflict = ScopedOwnerOverlap(pair, (name,), include_unscoped=True)
    custody = controller._completion_custody()
    busy = activity.busy_ids(pair, ignored_pending_completion_file_id=key if retired else None)
    if (any(map(conflict, busy)) or any(map(conflict, custody.intents))
            or any(map(conflict, custody.children))
            or any(not item or conflict(item) for item in custody.lftp.non_status_file_ids())):
        return False
    published, job = controller._Controller__model.published_file_with_job_identity(key)
    return (published is not None and published.state == previous.state == ModelFile.State.DOWNLOADING
            and (job is None or job == (writer.job, TransferKind.SEGMENTED.value)) and not published.explicitly_stopped)


def needs_stage_display(state, intake, epoch, model) -> bool:
    """An omitted owner is absent from the peer-only progress delta."""
    if not isinstance(state, LftpStatusState) or not intake.accepted_snapshot:
        return False
    current = state.origin(epoch)
    return bool(current and current.unobserved and any(
        model.has_root_file(stage.writer.key) and not model.get_file(stage.writer.key).final_move_pending
        for stage in current.staged_display
    ))


def display_rows(update):
    """Offer detached rows only. Never change the placement candidate or its owners."""
    rows, controller = update.transfer.rows, update.folders.controller
    state = getattr(controller, "_lftp_status", None)
    if not isinstance(state, LftpStatusState) or state.adopted is None or not state.adopted.staged_display:
        return
    receipt = state.origin(rows.epoch)
    if (receipt is None or update.choice.pair.build is not None
            or rows.epoch != controller._Controller__progress_publication_epoch
            or state.retry_active or state.expires_at is None or datetime.now() >= state.expires_at):
        return
    fresh = rows.intake.accepted_snapshot
    if fresh:
        if (receipt.statuses is not rows.intake.rows or state.latest is None
                or state.latest.statuses is not receipt.statuses or state.latest.staged_display is not receipt.staged_display):
            return
    else:
        refreshing = rows.intake.source in ("cached_inflight", "inflight_empty") and state.latest is None
        standing = (receipt.complete and rows.intake.source in ("cached_idle", "cached_retry")
                    and state.latest is receipt)
        if (not (refreshing or standing) or len(rows.intake.rows) != len(receipt.statuses)
                or any(a is not b for a, b in zip(rows.intake.rows, receipt.statuses))):
            return
    builder = update.model_builder
    for stage in receipt.staged_display:
        writer = stage.writer
        key = writer.key
        if (stage.observed_ns > receipt.accepted_ns
                or time.monotonic_ns() - stage.observed_ns > state.max_age_seconds * 1_000_000_000
                or key in rows.raw_index or not update.allows(key)
                or _running_slots(writer, rows.filtered, complete=receipt.complete) != stage.slots):
            continue
        if not receipt.complete:
            omitted = [row for row in receipt.unobserved if row.file_id == key]
            if (len(omitted) != 1 or omitted[0].id != writer.job or omitted[0].type is not TransferKind.SEGMENTED
                    or omitted[0].state is not TransferStatus.State.RUNNING
                    or builder.get_lftp_status(key) is not omitted[0]
                    or not any(row is omitted[0] for row in rows.consumed)):
                continue
        model, candidate = update.folders.model, update.new_model
        if not model.has_root_file(key) or not candidate.has_root_file(key):
            continue
        old, new = model.get_file(key), candidate.get_file(key)
        if receipt.complete:
            # Require actual retirement by a current native census. A
            # cached turn may maintain an existing view but never start it.
            if (builder.get_lftp_status(key) is not None
                    or fresh and update.retired_publication(new, (writer.job, TransferKind.SEGMENTED.value)) is None):
                continue
        remote, local = update.source_roots(new)
        active = update.scan_wave.drain.active
        # A temporary file without a sidecar is rendered as zero. Only
        # a later verified rename of that same inode supersedes this read.
        unmeasured_temp = (
            receipt.complete and new.state is ModelFile.State.DEFAULT and new.local_size == 0
            and local is None and (active is not None or old.final_move_pending)
            and not new.resume_checkpoint_present
        )
        if (not fresh and not old.final_move_pending
                or (not unmeasured_temp and new.state is not ModelFile.State.DOWNLOADING)
                or new.is_dir or new.explicitly_stopped
                or new.final_move_succeeded or new.final_move_active or old.final_move_succeeded
                or not new.remote_present or new.remote_size != old.remote_size or remote is None
                or SourceVersion.of(remote) != writer.source
                or old.remote_modified_timestamp != new.remote_modified_timestamp
                or local is not None and (local.has_staging_collision or local.scan_incomplete or not local.is_staging)
                or update.local_source(key, new)[0] == "final"
                or not builder.has_verified_pending_regular_source(key, stage.leaf)
                or not _display_allowed(controller, writer, old, retired=receipt.complete)):
            continue
        custody = builder.active_staging_custody(key)
        if not custody or len(custody) != 1 or custody[0][1][:4] != writer.inode[:4]:
            continue
        if unmeasured_temp and custody[0][1] != writer.inode:
            continue
        if active is not None:
            current = [leaf for leaf in active.files
                       if (leaf.path_pair_id, leaf.name) == (writer.pair, writer.name)]
            if active.failed or len(current) != 1 or current[0].scan_incomplete:
                continue
            # A completed read of this temporary inode can arrive after
            # the worker proved its rename and closure. An overlapping or
            # later temporary observation still contradicts that proof.
            earlier_temp = (
                custody[0][1] == writer.inode and current[0].active_stat_witness == writer.inode
                and ((current[0].status_sidecar_ready and 0 < current[0].size < stage.leaf.size)
                     or (unmeasured_temp and current[0].size == 0 and not current[0].status_sidecar_ready))
                and active.session_token == writer.scan_session and active.active_read_finished_ns is not None
                and active.active_read_finished_ns < stage.observed_ns
            )
            if not earlier_temp and (
                    unmeasured_temp or custody[0][1][4] != "named_ctime" or current[0].status_sidecar_ready
                    or current[0].timestamp_created != stage.leaf.timestamp_created
                    or SourceVersion.of(current[0]) != writer.source):
                continue
        scans = controller._Controller__progressive_local_scan_state
        survey = scans.partial_inventory(writer.pair)
        if survey is not None and survey.gaps.overlaps((writer.name,)):
            continue
        row = new.detached_snapshot()
        fill_model_file(row, remote, stage.leaf, None, remote_has_content=new.remote_has_transferable_content)
        row.state = ModelFile.State.DOWNLOADING
        measured = old if unmeasured_temp else new
        row.transferred_size, row.download_progress = measured.transferred_size, measured.download_progress
        row.complete_local_coverage = row.final_move_pending = True
        row.display_size_total = row.display_transferred_size = row.remote_size
        row.downloading_speed = row.eta = None
        row.is_stoppable = False
        yield key, old, new, row
