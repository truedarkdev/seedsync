"""Display verified PGET renames before the next Active scan. Never retire an owner."""

from __future__ import annotations

from contextlib import suppress
from concurrent.futures import Future
from dataclasses import dataclass, field, replace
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
from .peer_observation import observe_stage_display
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
    queued: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True, repr=False)
class _Stage:
    writer: _Writer
    leaf: SystemFile
    observed_ns: int
    slots: frozenset[tuple[int, str, bool]]


@dataclass(frozen=True, slots=True, repr=False)
class _PeerCheck:
    """Closed Stage, but not a display proof until the new writer is verified."""
    stage: _Stage
    expected: tuple[int, int] | None
    reason: str
    confirmed: Future = field(default_factory=Future)


def _session(backend):
    process, slots = backend.writer_session()
    return id(process), process.pid, slots


def _temporary_inode(path: str) -> tuple[int, int]:
    leaf = os.lstat(path)
    if not stat.S_ISREG(leaf.st_mode) or leaf.st_nlink != 1:
        raise ValueError("ambiguous temporary file")
    return leaf.st_dev, leaf.st_ino


def _writer_refusal(process, inode: tuple, required: tuple[str, ...] = (), *, observed=None) -> str | None:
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
    if observed is not None:
        observed.update(expected)
    relevant = {inode[:2], *expected.values()}
    # A transport socket can close while walking /proc. Never combine
    # evidence across passes. Only a fresh, complete sample of the same
    # process can establish closure and the required peer writers.
    for attempt in range(2):
        writable = set()
        if process.pid != pid or process.isalive() is not True:
            return "descriptors_unknown"
        before = descriptors()
        if not before:
            return "descriptors_unknown"
        try:
            for fd in before:
                # Every descriptor must be identifiable. Only the retiring file
                # and required peers need an access-mode read. Opening fdinfo for
                # unrelated files can delay the entire poll during a model build.
                path = f"{directory}/{fd}"
                opened = os.stat(path)
                identity = opened.st_dev, opened.st_ino
                if not stat.S_ISREG(opened.st_mode) or identity not in relevant:
                    continue
                with open(f"/proc/{pid}/fdinfo/{fd}", "rb") as stream:
                    flags, = (int(line.split()[1], 8) for line in stream.read(4096).splitlines()
                              if line.startswith(b"flags:"))
                if not os.path.samestat(opened, os.stat(path)):
                    return "descriptors_unknown"
                if flags & os.O_ACCMODE in (os.O_WRONLY, os.O_RDWR):
                    if identity == inode[:2]:
                        return "still_open"
                    writable.add(identity)
        except FileNotFoundError:
            if not attempt:
                continue
            return "descriptor_disappeared"
        if before == descriptors():
            break
    else:
        return "descriptors_changed"
    if process.pid != pid or process.isalive() is not True:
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
                    or row.id in jobs):
                return None
            # LFTP can recycle a numeric job ID as a queued file starts.
            # Only a complete census can distinguish that from an omission.
            if row.id == writer.job:
                root = writer.binding.staging_root
                if (not complete or row.file_id not in writer.queued or not root or not row.local_path
                        or row.local_path.rstrip("/") not in (root.rstrip("/"), os.path.join(root, row.name))):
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


def _matches_stage(backend: Lftp, source: SourceVersion, leaf: SystemFile) -> bool:
    staged = SourceVersion.of(leaf)
    if staged == source:
        return True
    # SFTP can drop the fractional part when setting the destination
    # mtime. Permit exactly that conversion on the staged copy only.
    if backend.uses_sftp is not True or type(source.modified) is not int or type(staged.modified) is not int:
        return False
    second = source.modified - source.modified % 1_000_000_000
    return staged == source._replace(modified=second)


def _observe(backend, writer: _Writer, rows, complete: bool) -> _Stage | _PeerCheck | str | None:
    slots = _running_slots(writer, rows, complete=complete)
    if slots is None:
        return None if any(row.file_id == writer.key for row in rows) else "slots_unverified"
    # A queued peer can receive a new job number or reuse the old one.
    # Its first census can precede the creation of its temporary file.
    root = writer.binding.staging_root
    entering = complete and any(
        row.state is TransferStatus.State.RUNNING and row.file_id in writer.queued
        and (row.id, row.name, False) in slots and root and row.local_path
        and row.local_path.rstrip("/") in (root.rstrip("/"), os.path.join(root, row.name))
        for row in rows
    )
    return _check_stage(backend, writer, slots, entering=entering)


def _check_stage(backend, writer, slots, *, entering=False, retry=None):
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
                     for job, name, measured in slots if not measured or job == writer.job)
    if not _matches_stage(backend, writer.source, leaf):
        return "source_changed"
    observed = {}
    process = backend.writer_session()[0]
    refusal = _writer_refusal(process, writer.inode, required, observed=observed)
    if (refusal in ("peer_missing", "peer_not_writable") and retry is None and len(required) == 1
            and (entering or any(job == writer.job for job, _, _ in slots))):
        # A missing peer short-circuits the initial descriptor walk. Still
        # require closure of the exact retiring writer on this first pass.
        if refusal == "peer_missing" and (blocked := _writer_refusal(process, writer.inode)):
            return blocked
    elif refusal is not None:
        return refusal
    if retry is not None and retry.expected is not None and observed.get(required[0]) != retry.expected:
        return "peer_changed"
    end = os.lstat(os.path.join(stage, writer.name))
    identity = (end.st_dev, end.st_ino, end.st_mode, end.st_size, end.st_mtime_ns, end.st_ctime_ns)
    if (end.st_nlink != 1 or identity != proof["source_identity"] or _session(backend) != writer.session
            or writer.named is not None and writer.named != identity):
        return "stage_changed"
    checked = _Stage(replace(writer, named=identity), leaf, observed_ns, slots)
    if refusal:
        return _PeerCheck(checked, observed.get(required[0]), refusal)
    return checked


def recheck_peer(backend, check):
    """One read-only pass from the private render worker. No PTY commands."""
    try:
        stage = check.stage
        return isinstance(_check_stage(backend, stage.writer, stage.slots, retry=check), _Stage)
    except Exception:
        return False


def confirm_peer(controller, receipt, verified):
    """Only the controller can release the original closed-file observation."""
    check = receipt.stage_recheck
    if isinstance(check, _PeerCheck) and not check.confirmed.done():
        check.confirmed.set_result(verified)
        with suppress(Exception):
            observe_stage_display(controller, receipt, "peer_verified" if verified else "peer_unverified",
                                  check.stage.writer.key)


def _confirmed(receipt):
    check = receipt.stage_recheck
    if isinstance(check, _PeerCheck) and check.confirmed.done() and check.confirmed.result():
        return (*receipt.staged_display, check.stage)
    return receipt.staged_display


def _published_probe_matches(controller, writer: _Writer, state, epoch: int) -> bool:
    """A completed, unread Active probe can make a preview recheck redundant.

    Never adopt or publish this peek. The normal scan drain must still validate
    and consume the evidence before it can affect placement or the model.
    """
    try:
        expiry = state.expires_at
        if (writer.named is None or expiry is None or datetime.now() >= expiry
                or state.healthy_lease != (expiry, epoch)):
            return False
        pending = controller._pending_completions
        authority = regular_authority(controller, pending)
        if authority.session != writer.scan_session or authority.binding(writer.key, writer.pair) != writer.binding:
            return False
        proof = pending.regular.presentation_probe(writer.key, authority, controller._Controller__active_scan_process)
        if proof is None or proof["source_identity"] != writer.named:
            return False
        builder = controller._Controller__model_builder
        remote = builder.get_remote_source_root(writer.key)
        return (remote is not None and SourceVersion.of(remote) == writer.source
                and builder.has_verified_pending_regular_source(writer.key, proof["root"]) is True)
    except Exception:
        return False


def _capture(controller, epoch, event):
    """Observe existing guard results without asking a second time for authority."""
    def skip(reason):
        if event is not None:
            with suppress(Exception):
                event["stage_capture"] = reason
        return ()

    def note(key, reason):
        if event is not None:
            with suppress(Exception):
                if reason == "custody_unavailable":
                    # Inspect only the exact root already read by active_staging_custody.
                    root = builder._ModelBuilder__active_files.get(key)
                    if root is None:
                        reason = "active_absent"
                    elif not root.is_staging:
                        reason = "active_not_staging"
                    elif root.has_staging_collision:
                        reason = "active_collision"
                    elif root.active_stat_witness is None:
                        reason = "witness_absent"
                native_poll.note_candidate(event, key, reason)

    backend = controller._Controller__lftp
    if not isinstance(backend, Lftp):
        return skip("other_backend")
    state = controller._lftp_status
    receipt = state.origin(epoch)
    if receipt is None:
        if state.adopted is None:
            return skip("no_prior_receipt")
        return skip("prior_list_changed" if state.adopted.statuses is not state.rows else "prior_epoch_changed")
    if event is not None:
        with suppress(Exception):
            event["stage_prior_ns"] = str(receipt.accepted_ns)
            event["stage_prior_complete"] = receipt.complete
    if controller._path_pair_refresh.requested:
        return skip("refresh")
    if state.retry_active:
        return skip("retry")
    if len(receipt.statuses) > 128:
        return skip("prior_limit")
    if len({s.file_id for s in receipt.statuses}) != len(receipt.statuses):
        return skip("prior_duplicate")
    try:
        session = _session(backend)
    except Exception:
        return skip("session_unavailable")
    if type(session[1]) is not int or session[1] <= 0:
        return skip("invalid_process")
    if type(session[2]) is not int or not 1 <= session[2] <= 32:
        return skip("invalid_slots")
    pending = controller._pending_completions
    builder = controller._Controller__model_builder
    queued = frozenset(row.file_id for row in receipt.statuses
                       if row.state is TransferStatus.State.QUEUED and row.type is TransferKind.SEGMENTED
                       and row.path_pair_id) if receipt.complete else frozenset()
    prior = {}
    for item in _confirmed(receipt):
        writer = item.writer
        if writer.session != session:
            note(writer.key, "session_changed")
            continue
        if receipt.complete:
            record = pending.regular.record(writer.key)
            if record is None or record.job != (writer.job, TransferKind.SEGMENTED.value):
                note(writer.key, "retirement_changed")
                continue
            if pending.regular.has_proof(writer.key):
                note(writer.key, "scanner_proved")
                continue
            if _published_probe_matches(controller, writer, state, epoch):
                note(writer.key, "scanner_published")
                continue
        prior[writer.key] = writer
        note(writer.key, "recheck")
    for status in (*receipt.statuses, *receipt.unobserved):
        key, pair = status.file_id, status.path_pair_id
        if not pair:
            note(key, "unscoped")
            continue
        if status.type is not TransferKind.SEGMENTED:
            note(key, "other_kind")
            continue
        if status.state is not TransferStatus.State.RUNNING:
            note(key, "not_running")
            continue
        if key in pending:
            note(key, "pending")
            continue
        if key in prior:
            continue
        if type(status.id) is not int or status.id <= 0:
            note(key, "invalid_job")
            continue
        consumed = builder.get_lftp_status(key)
        if consumed is not status:
            note(key, "no_consumed_status" if consumed is None else "status_changed")
            continue
        remote = builder.get_remote_source_root(key)
        if remote is None:
            note(key, "remote_absent")
            continue
        if remote.is_dir:
            note(key, "remote_folder")
            continue
        if not remote.size:
            note(key, "remote_empty")
            continue
        if remote.name_lossy:
            note(key, "lossy_name")
            continue
        if remote.scan_incomplete:
            note(key, "remote_incomplete")
            continue
        custody = builder.active_staging_custody(key)
        if not custody or len(custody) != 1:
            note(key, "custody_unavailable" if not custody else "multiple_entries")
            continue
        if custody[0][1][3:] != (1, "temporary_ctime"):
            note(key, "link_count" if custody[0][1][3:4] != (1,) else "not_temporary")
            continue
        binding = move_publication_binding(controller, key, pair)
        if type(binding.lifecycle_epoch) is not int:
            note(key, "lifecycle_missing")
            continue
        if not binding.final_root or not binding.staging_root:
            note(key, "roots_missing")
            continue
        if (not controller._Controller__explicit_staging_path_configured
                and binding.staging_root != staging_path(binding.final_root)):
            note(key, "default_mismatch")
            continue
        prior[key] = _Writer(key, pair, status.name, status.id, binding, SourceVersion.of(remote),
                             custody[0][1], session, controller._Controller__active_scan_process.session_token,
                             queued=queued)
        note(key, "captured")
    if not prior:
        return skip("no_candidate")
    if len(prior) > 32:
        return skip("candidate_limit")
    return tuple(prior.values())


def bind_stage_observation(controller, poll, epoch):
    """Freeze bounded prior identities, then do all filesystem work on the native worker."""
    event = None
    with suppress(Exception):
        event = controller._lftp_status.native_observation
    try:
        writers = _capture(controller, epoch, event)
        if not writers:
            return poll
        backend = controller._Controller__lftp
    except Exception:
        if event is not None:
            with suppress(Exception):
                event["stage_capture"] = "capture_error"
        return poll
    if event is not None:
        with suppress(Exception):
            event["stage_capture"] = "bound"

    def run():
        result = poll()
        if not result.healthy or not (result.statuses or result.complete):
            if event is not None:
                with suppress(Exception):
                    event["stage_worker"] = "unhealthy" if not result.healthy else "incomplete_empty"
            return result
        checked = []
        recheck = None
        attempted = False
        for writer in writers:
            try:
                observation = _observe(backend, writer, result.statuses, result.complete)
            except FileNotFoundError:
                observation = "probe_missing"
            except PermissionError:
                observation = "probe_denied"
            except OSError:
                observation = "probe_io_error"
            except Exception:
                observation = "probe_unavailable"
            if isinstance(observation, _Stage):
                checked.append(observation)
            elif isinstance(observation, _PeerCheck):
                if recheck is None:
                    recheck = observation
                observation = observation.reason
            if event is not None and observation is not None:
                attempted = True
                with suppress(Exception):
                    if isinstance(observation, _Stage):
                        outcome = ("verified_measured" if all(slot[2] for slot in observation.slots)
                                   else "verified_peer_writer")
                    else:
                        outcome = observation
                    native_poll.note_stage(event, writer.key, outcome)
        if event is not None:
            with suppress(Exception):
                event["stage_worker"] = "verified" if checked else (
                    "no_proof" if attempted else "still_listed"
                )
        if checked or recheck is not None:
            return result._replace(staged_display=tuple(checked), stage_recheck=recheck)
        return result

    return run


def _display_blocker(controller, writer: _Writer, previous: ModelFile, *, retired: bool) -> str | None:
    key, pair, name = writer.key, writer.pair, writer.name
    pending = controller._pending_completions
    authority = regular_authority(controller, pending)
    if not isinstance(controller._Controller__lftp, Lftp):
        return "backend_changed"
    if authority.session != writer.scan_session or authority.refreshing:
        return "scanner_changed"
    if authority.binding(key, pair) != writer.binding:
        return "binding_changed"
    if not isinstance(authority.fences, dict) or authority.fences.get((pair, name)):
        return "move_fence"
    if (key in pending) != retired:
        return "pending_changed"
    if controller._Controller__is_explicitly_stopped(name, pair):
        return "stopped"
    if controller._pair_work.reserved(pair):
        return "pair_reserved"
    if _session(controller._Controller__lftp) != writer.session:
        return "session_changed"
    if retired:
        record = pending.regular.record(key)
        if record is None or record.job != (writer.job, TransferKind.SEGMENTED.value):
            return "retirement_changed"
        if not authority.current(record):
            return "retirement_stale"
        if pending.regular.has_proof(key):
            return "scanner_proved"
    # Ignore only this transfer and its own retirement. A real Active
    # proof belongs to the normal placement path, never this preview.
    activity = replace(controller.pair_activity, running=lambda: (controller._Controller__active_extracting_file_names, ()))
    conflict = ScopedOwnerOverlap(pair, (name,), include_unscoped=True)
    custody = controller._completion_custody()
    busy = activity.busy_ids(pair, ignored_pending_completion_file_id=key if retired else None)
    if (any(map(conflict, busy)) or any(map(conflict, custody.intents))
            or any(map(conflict, custody.children))
            or any(not item or conflict(item) for item in custody.lftp.non_status_file_ids())):
        return "owner_overlap"
    published, job = controller._Controller__model.published_file_with_job_identity(key)
    current = (published is not None and published.state == previous.state == ModelFile.State.DOWNLOADING
               and (job is None or job == (writer.job, TransferKind.SEGMENTED.value)) and not published.explicitly_stopped)
    return None if current else "publication_changed"


def has_unpublished_stage(receipt, model) -> bool:
    return any(
        model.has_root_file(stage.writer.key) and not model.get_file(stage.writer.key).final_move_pending
        for stage in receipt.staged_display
    )


def needs_stage_display(state, intake, epoch, model) -> bool:
    """An omitted owner is absent from the peer-only progress delta."""
    if not isinstance(state, LftpStatusState) or not intake.accepted_snapshot:
        return False
    current = state.origin(epoch)
    return bool(current and current.unobserved and has_unpublished_stage(current, model))


def _cached_zero_checkpoint(builder, writer, old, new) -> bool:
    """An old parsed zero can precede the verified rename of that same temporary inode."""
    if not new.resume_checkpoint_present or not (
            old.final_move_pending or (old.resume_checkpoint_present and old.local_size == 0)):
        return False
    root = builder.get_active_source_root(writer.key)
    return (root is not None and root.active_stat_witness == writer.inode and root.size == 0
            and root.status_sidecar_ready and root.status_sidecar_coverage == (0, new.remote_size)
            and not root.scan_incomplete and not root.has_staging_collision)


def display_rows(update):
    """Offer detached rows only. Never change the placement candidate or its owners."""
    rows, controller = update.transfer.rows, update.folders.controller
    state = getattr(controller, "_lftp_status", None)
    if not isinstance(state, LftpStatusState) or state.adopted is None or not _confirmed(state.adopted):
        return
    adopted = state.adopted

    def note(outcome, key=None):
        with suppress(Exception):
            if key is not None:
                observe_stage_display(controller, adopted, outcome, key)
            else:
                for checked in _confirmed(adopted):
                    observe_stage_display(controller, adopted, outcome, checked.writer.key)

    receipt = state.origin(rows.epoch)
    if receipt is None:
        note("origin_changed")
        return
    if update.choice.pair.build is not None:
        note("pair_build")
        return
    if rows.epoch != controller._Controller__progress_publication_epoch:
        note("epoch_changed")
        return
    if state.retry_active or state.expires_at is None or datetime.now() >= state.expires_at:
        note("retry_or_expired")
        return
    fresh = rows.intake.accepted_snapshot
    partial_cache = False
    if fresh:
        if (receipt.statuses is not rows.intake.rows or state.latest is None
                or state.latest.statuses is not receipt.statuses or state.latest.staged_display is not receipt.staged_display
                or state.latest.stage_recheck is not receipt.stage_recheck):
            note("fresh_binding_changed")
            return
    else:
        refreshing = rows.intake.source in ("cached_inflight", "inflight_empty") and state.latest is None
        standing = (receipt.complete and rows.intake.source in ("cached_idle", "cached_retry")
                    and state.latest is receipt)
        # Intake copies partial receipts to attach unobserved rows.
        # Match the original worker result before renewing a retired row.
        partial_cache = (
            not receipt.complete and rows.intake.source == "cached_retry"
            and state.latest is not None and state.latest.census is receipt.census
            and state.latest.statuses is receipt.statuses and state.latest.staged_display is receipt.staged_display
        )
        if (not (refreshing or standing or partial_cache) or len(rows.intake.rows) != len(receipt.statuses)
                or any(a is not b for a, b in zip(rows.intake.rows, receipt.statuses))):
            note("cached_binding_changed")
            return
    builder = update.model_builder
    for stage in _confirmed(receipt):
        writer = stage.writer
        key = writer.key
        if (stage.observed_ns > receipt.accepted_ns
                or time.monotonic_ns() - stage.observed_ns > state.max_age_seconds * 1_000_000_000):
            note("stale_observation", key)
            continue
        if key in rows.raw_index or not update.allows(key):
            note("active_or_excluded", key)
            continue
        if _running_slots(writer, rows.filtered, complete=receipt.complete) != stage.slots:
            note("slots_changed", key)
            continue
        # After a complete census retires the job, the next partial
        # poll has no running row to retain as unobserved. It may renew
        # that preview only with a fresh check of the same closed inode
        # and a still-current retirement, never establish retirement.
        renewing = (
            not receipt.complete and key in controller._pending_completions
            and not any(row.file_id == key for row in receipt.unobserved)
            and not any(row.file_id == key for row in rows.consumed)
        )
        if not receipt.complete and not renewing:
            if partial_cache:
                note("cached_binding_changed", key)
                continue
            omitted = [row for row in receipt.unobserved if row.file_id == key]
            if (len(omitted) != 1 or omitted[0].id != writer.job or omitted[0].type is not TransferKind.SEGMENTED
                    or omitted[0].state is not TransferStatus.State.RUNNING
                    or builder.get_lftp_status(key) is not omitted[0]
                    or not any(row is omitted[0] for row in rows.consumed)):
                note("omission_changed", key)
                continue
        model, candidate = update.folders.model, update.new_model
        if not model.has_root_file(key) or not candidate.has_root_file(key):
            note("root_missing", key)
            continue
        old, new = model.get_file(key), candidate.get_file(key)
        if renewing and not old.final_move_pending:
            note("retirement_unverified", key)
            continue
        if receipt.complete or renewing:
            # Require actual retirement by a current native census. A
            # cached turn may maintain an existing view but never start it.
            if builder.get_lftp_status(key) is not None:
                note("still_consumed", key)
                continue
            if (fresh and receipt.complete
                    and update.retired_publication(new, (writer.job, TransferKind.SEGMENTED.value)) is None):
                note("retirement_unverified", key)
                continue
        remote, local = update.source_roots(new)
        active = update.scan_wave.drain.active
        # A missing or still-zero checkpoint can leave the candidate at
        # zero. Only a verified rename of that same inode supersedes it.
        unmeasured_temp = (
            receipt.complete and new.state is ModelFile.State.DEFAULT and new.local_size == 0
            and local is None and (
                ((active is not None or old.final_move_pending) and not new.resume_checkpoint_present)
                or (active is None and _cached_zero_checkpoint(builder, writer, old, new))
            )
        )
        if not fresh and not old.final_move_pending:
            note("cached_start", key)
            continue
        # A concurrent Active read may already show the named file in
        # full. Keep placement pending until its independent proof arrives.
        # The exact named inode and source are rechecked below.
        scanned_stage = (
            fresh and receipt.complete and active is not None and local is None
            and new.state is ModelFile.State.DOWNLOADED and new.complete_local_coverage
            and new.local_size == new.remote_size == stage.leaf.size and not new.resume_checkpoint_present
            and active.session_token == writer.scan_session
        )
        if ((not unmeasured_temp and not scanned_stage and new.state is not ModelFile.State.DOWNLOADING)
                or new.is_dir or new.explicitly_stopped
                or new.final_move_succeeded or new.final_move_active or old.final_move_succeeded):
            note("candidate_state", key)
            continue
        if (not new.remote_present or new.remote_size != old.remote_size or remote is None
                or SourceVersion.of(remote) != writer.source
                or old.remote_modified_timestamp != new.remote_modified_timestamp):
            note("remote_changed", key)
            continue
        if ((local is not None and (local.has_staging_collision or local.scan_incomplete or not local.is_staging))
                or update.local_source(key, new)[0] == "final"):
            note("local_conflict", key)
            continue
        if not builder.has_verified_pending_regular_source(key, stage.leaf):
            note("source_unverified", key)
            continue
        if blocker := _display_blocker(controller, writer, old, retired=receipt.complete or renewing):
            note(blocker, key)
            continue
        custody = builder.active_staging_custody(key)
        if not custody or len(custody) != 1 or custody[0][1][:4] != writer.inode[:4]:
            note("custody_changed", key)
            continue
        if unmeasured_temp and custody[0][1] != writer.inode:
            note("temporary_changed", key)
            continue
        if active is not None:
            current = [leaf for leaf in active.files
                       if (leaf.path_pair_id, leaf.name) == (writer.pair, writer.name)]
            if active.failed or len(current) != 1 or current[0].scan_incomplete:
                note("active_incomplete", key)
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
            if (scanned_stage or not earlier_temp) and (
                    unmeasured_temp or custody[0][1][4] != "named_ctime" or current[0].status_sidecar_ready
                    or current[0].timestamp_created != stage.leaf.timestamp_created
                    or SourceVersion.of(current[0]) != SourceVersion.of(stage.leaf)):
                note("active_conflict", key)
                continue
        scans = controller._Controller__progressive_local_scan_state
        survey = scans.partial_inventory(writer.pair)
        if survey is not None and survey.gaps.overlaps((writer.name,)):
            note("local_gap", key)
            continue
        row = new.detached_snapshot()
        fill_model_file(row, remote, stage.leaf, None, remote_has_content=new.remote_has_transferable_content)
        row.state = ModelFile.State.DOWNLOADING
        measured = old if unmeasured_temp or scanned_stage else new
        row.transferred_size, row.download_progress = measured.transferred_size, measured.download_progress
        row.complete_local_coverage = row.final_move_pending = True
        row.display_size_total = row.display_transferred_size = row.remote_size
        row.downloading_speed = row.eta = None
        row.is_stoppable = False
        note("offered", key)
        yield key, old, new, row
