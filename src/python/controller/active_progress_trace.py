# Copyright 2026, SeedSync Contributors, All rights reserved.

from dataclasses import dataclass
from heapq import nsmallest
from itertools import chain, islice
import time

from common.breadcrumb_trace import MODEL_TRACE_PROCESS_SCOPE, opaque_trace_correlation
from common.root_progress_trace import duration_bucket
from model.transfer import TransferStatus
from model import ModelError, ModelFile


CATEGORY = "model.progress.owners"
OWNER_LIMIT = 16
RETIRING_LIMIT = 16
STATUS_LIMIT = 128
HEARTBEAT_MS = 30_000
RETIREMENT_WINDOW_MS = 900_000
TERMINAL_STATES = {ModelFile.State.DOWNLOADED, ModelFile.State.MOVE_FAILED, ModelFile.State.CORRUPT}


def _counter(value):
    return value if type(value) is int and 0 <= value < 2**63 else None


def _relation(before, after):
    if before is None or after is None:
        return "unknown"
    return "advance" if after > before else "regress" if after < before else "same"


def _progress_counter_bucket(value: object) -> str:
    """Return a fixed bucket for a progress counter without retaining bytes."""
    if type(value) is not int or value < 0:
        return "none"
    if value == 0:
        return "0"
    if value <= 9:
        return "1-9"
    if value <= 24:
        return "10-24"
    if value <= 49:
        return "25-49"
    if value <= 74:
        return "50-74"
    if value <= 99:
        return "75-99"
    return "100"


def _final_counter(key, lock, model_reader):
    """Trace one root without waiting behind or copying another owner's state."""
    if key is None or not lock.acquire(False):
        return "unknown", None, None
    try:
        model = model_reader()
        overlay = model.active_progress_overlay(key)
        if overlay is not None:
            return "overlay", overlay.transferred_size, overlay.download_progress
        file = model.get_file(key)
        return "base", file.transferred_size, file.download_progress
    except (AttributeError, ModelError):
        return "unknown", None, None
    finally:
        lock.release()


def retiring_counter(model, lock):
    """An empty poll has no row to identify its prior owner."""
    if not lock.acquire(False):
        return None
    try:
        return model.single_active_progress_owner()
    finally:
        lock.release()


def direct_counter_details(attempt, lock, model_reader, retired=None):
    if attempt.target is None and retired is not None:
        key, prior = retired
    else:
        key = attempt.target
        prior = (attempt.published or attempt.prior).get(key)
    if prior is not None:
        source, before, percent = "overlay", prior.transferred_size, prior.download_progress
    else:
        source = "base" if key in attempt.base else "unknown"
        before, percent = attempt.base.get(key, (None, None))
    destination, after, final_percent = _final_counter(key, lock, model_reader)
    relation = _relation(_counter(before), _counter(after))
    if relation == "unknown" and prior is None and destination == "overlay":
        relation = "advance"
    timing = {}
    if attempt.wait_ms is not None:
        timing["lock_wait_duration_bucket"] = duration_bucket(attempt.wait_ms)
    if attempt.publish_ms is not None:
        timing["publish_duration_bucket"] = duration_bucket(attempt.publish_ms)
    matched = True if attempt.accepted and key in attempt.jobs else None
    return {
        "outcome": attempt.outcome,
        "active_scan_equivalence": "model_owned",
        "target_correlation": "model-target:{}".format(opaque_trace_correlation(key)) if key is not None else None,
        "prior_source": source, "new_source": destination, "destination": destination,
        "prior_counter_bucket": _progress_counter_bucket(before),
        "new_counter_bucket": _progress_counter_bucket(after),
        "prior_percent_bucket": _progress_counter_bucket(percent),
        "new_percent_bucket": _progress_counter_bucket(final_percent),
        "monotonic_relation": relation,
        "job_match": False if key is not None and attempt.outcome == "job_identity" else matched,
        "epoch_match": False if key is not None and attempt.outcome == "lifecycle_epoch" else matched,
        **timing,
    }


def _poll(value):
    if isinstance(value, str) and value.startswith("lftp-poll:") and len(value) == 26 and \
            all(character in "0123456789abcdef" for character in value[10:]):
        return value
    return None


def _status_index(statuses):
    rows = {}
    for status in islice(statuses, STATUS_LIMIT):
        if isinstance(status, TransferStatus):
            file_id = status.file_id
            rows[file_id] = status if file_id not in rows else None
    return rows


def _status_row(index, file_id, within_bound, *, census_complete=False):
    if file_id not in index:
        if not within_bound:
            return "unknown", None, None
        return ("absent_in_census" if census_complete else "not_observed"), None, None
    status = index[file_id]
    if status is None:
        return "duplicate", None, None
    if not within_bound:
        # A duplicate beyond the bound cannot establish unique ownership.
        return "unknown", None, None
    return status.state.name.lower(), (status.id, status.type.value), _counter(status.total_transfer_state.size_local)


def _model_snapshot(controller, file_ids):
    """Use existing published rows without walking the tree or waiting for the model lock."""
    lock = controller._Controller__model_lock
    if not lock.acquire(False):
        return None, None, {}
    try:
        model = controller._Controller__model
        rows = {}
        for file_id in file_ids:
            row, job = model.published_file_with_job_identity(file_id)
            if row is not None:
                terminal = row.explicitly_stopped or (not row.final_move_pending and row.state in TERMINAL_STATES)
                rows[file_id] = (job, _counter(row.transferred_size), row.state.name.lower(),
                                 row.final_move_pending, terminal, model.scope_version(row.path_pair_id))
        return controller._Controller__progress_publication_epoch, model.version, rows
    finally:
        lock.release()


@dataclass
class _Owner:
    seen_ms: int
    epoch: int
    job: object = None
    intake_bytes: int | None = None
    signature: tuple = ()
    emitted_ms: int = -HEARTBEAT_MS


class ActiveProgressTrace:
    """Observe active transfer ownership and the same updater cycle's public model."""

    def __init__(self, emitter):
        self.emitter = emitter
        self.process_session = opaque_trace_correlation(MODEL_TRACE_PROCESS_SCOPE)
        self.owners = {}
        self.cycle = None
        self.events = []
        self.pending_terminal = {}
        self.terminal_retry_ms = 0
        self.rejected = 0

    def intake(self, controller, active_ids, raw, filtered, *, polled=None, source,
               fresh, healthy, correlation, epoch):
        if self.events:
            self.rejected = min(2**31 - 1, self.rejected + len(self.events))
            self.events.clear()
        if self.emitter is None or not self.emitter.is_effectively_enabled(CATEGORY, "info"):
            self.owners.clear()
            self.pending_terminal.clear()
            return
        now = time.monotonic_ns() // 1_000_000
        raw_rows = _status_index(raw)
        filtered_rows = _status_index(filtered)
        poll_rows = raw_rows if polled is raw else _status_index(polled or ())
        current = active_ids.union(raw_rows, filtered_rows)
        running = {file_id for file_id, status in filtered_rows.items()
                   if status is not None and status.state is TransferStatus.State.RUNNING}
        known = {file_id for file_id, owner in self.owners.items() if owner.job is not None}
        retiring = [file_id for file_id in self.owners if file_id not in current]
        cohort = nsmallest(OWNER_LIMIT, current, key=lambda file_id: (
            file_id not in known, file_id not in running, file_id not in active_ids, file_id,
        ))
        owners_omitted = len(current) - len(cohort)
        cohort.extend(retiring[:RETIRING_LIMIT])
        if not cohort:
            return
        before_epoch, before_version, before = _model_snapshot(controller, cohort)
        receipt = controller._lftp_status.origin(epoch)
        input_poll, age = None, None
        if receipt is not None:
            input_poll = _poll(receipt.poll)
            stamp = receipt.accepted_ns
            if input_poll is not None and type(stamp) is int and 0 <= stamp // 1_000_000 <= now:
                age = now - stamp // 1_000_000
        poll = _poll(correlation)
        polled_receipt = controller._lftp_status.latest
        census = "unavailable"
        if (poll is not None and polled is not None and polled_receipt is not None
                and polled_receipt.statuses is polled and polled_receipt.epoch == epoch and polled_receipt.poll == poll):
            membership = polled_receipt.census
            if isinstance(membership, tuple) and len(membership) == 5 and membership[3:] == (epoch, poll):
                census = "complete" if membership[1] is True and membership[2] is True else "incomplete"
        if fresh and polled is raw:
            input_poll = poll
        tick = {"source": source, "fresh": fresh, "healthy": healthy, "poll": poll,
                "poll_census": census,
                "inflight_poll": _poll(getattr(getattr(controller, "_Controller__lftp_owner", None),
                                               "status_correlation", None)),
                "input_poll": input_poll, "epoch": epoch,
                "input_age_ms": age,
                "input_age_band": "unknown" if age is None else "over_30s" if age >= 30_000
                else "over_5s" if age >= 5_000 else "recent",
                "owners_omitted": owners_omitted,
                "retiring_omitted": max(0, len(retiring) - RETIRING_LIMIT),
                "status_rows_omitted": max(0, len(raw) - STATUS_LIMIT, len(filtered) - STATUS_LIMIT,
                                           len(polled or ()) - STATUS_LIMIT)}
        samples = {}
        for file_id in cohort:
            samples[file_id] = (file_id in current,
                                _status_row(poll_rows, file_id, polled is not None and len(polled) <= STATUS_LIMIT,
                                            census_complete=census == "complete"),
                                _status_row(raw_rows, file_id, len(raw) <= STATUS_LIMIT),
                                _status_row(filtered_rows, file_id, len(filtered) <= STATUS_LIMIT))
        self.cycle = (now, before_epoch, before_version, before, tick, samples)

    def finish(self, controller, succeeded):
        cycle, self.cycle = self.cycle, None
        if cycle is None:
            return
        now, before_epoch, before_version, before, tick, samples = cycle
        epoch, version, after = _model_snapshot(controller, samples) if succeeded else (None, None, {})
        same_epoch = epoch is not None and epoch == tick["epoch"] == before_epoch
        detail = self.emitter.is_effectively_enabled(CATEGORY, "debug")
        owners = {}
        for file_id, (current, polled, raw, filtered) in samples.items():
            prior = self.owners.get(file_id)
            _, job, size = filtered
            observed_job = job or (raw[1] if tick["fresh"] and tick["healthy"] else None)
            owner = prior if prior is not None and prior.epoch == tick["epoch"] and \
                (observed_job is None or prior.job == observed_job) else _Owner(now, tick["epoch"], observed_job)
            if current:
                owner.seen_ms = now
            previous = before.get(file_id)
            published = after.get(file_id)
            identity = owner.job
            matched = bool(same_epoch and identity is not None and published and published[0] == identity)
            intake_delta = _relation(owner.intake_bytes, size) if tick["fresh"] and tick["healthy"] and job else "unknown"
            if tick["fresh"] and tick["healthy"] and job and size is not None:
                owner.intake_bytes = size
            public_delta = _relation(previous[1], published[1]) if matched and previous and previous[0] == identity else "unknown"
            ended = bool(same_epoch and published and published[4] and not current)
            expired = not current and now - owner.seen_ms >= RETIREMENT_WINDOW_MS
            if ended or expired:
                disposition = "terminal" if ended else "retention_expired"
            elif current:
                disposition = "owner_active" if file_id in before or job is not None else "unconfirmed"
            else:
                disposition = "awaiting_terminal"
            outcome = ("update_failed" if not succeeded else "unavailable" if epoch is None else
                       "epoch_changed" if not same_epoch else "missing" if published is None else "observed")
            status_details = {**tick, "monotonic_ms": now, "polled_record": polled[0],
                              "intake_record": raw[0], "filtered_record": filtered[0],
                              "has_counter": size is not None, "counter_delta": intake_delta}
            publication = {"outcome": outcome, "monotonic_ms": time.monotonic_ns() // 1_000_000,
                           "has_counter": bool(published and published[1] is not None),
                           "state": published[2] if published else None, "move_pending": published[3] if published else None,
                           "job_match": matched, "binding": "intake" if job else "polled_only" if observed_job else
                           "prior_only" if identity else "unknown", "counter_delta": public_delta, "model_before": before_version,
                           "model_version": version, "scope_version": published[5] if published else None}
            evidence = {"schema": "active_progress_owner.v1", "owner": disposition, "process_ref": self.process_session,
                        "status": status_details, "publication": publication}
            if identity is not None:
                evidence["job"] = opaque_trace_correlation("lftp.job.v1|{}|{}".format(*identity))
            if detail:
                for key, value in (("polled_bytes", polled[2]), ("intake_bytes", raw[2]), ("filtered_bytes", size)):
                    status_details[key] = str(value) if value is not None else None
                publication["bytes"] = str(published[1]) if published and published[1] is not None else None
            # Counter changes are summarized by the heartbeat. Stay responsive to
            # the first freeze, recovery, loss, filtering, or terminal record.
            frozen = intake_delta == "advance" and public_delta == "same"
            signature = (tick["source"], tick["poll_census"], tick["input_age_band"], tick["owners_omitted"],
                         tick["retiring_omitted"], tick["status_rows_omitted"],
                         disposition, outcome, polled[0], raw[0], filtered[0], matched, publication["state"], frozen)
            if ended or expired or ((signature != owner.signature or now - owner.emitted_ms >= HEARTBEAT_MS) and
                                    now - owner.emitted_ms >= 1_000):
                evidence["owner_digest"] = opaque_trace_correlation(file_id)
                self.events.append((ended or expired, evidence, detail))
                owner.signature, owner.emitted_ms = signature, now
            if not (ended or expired):
                owners[file_id] = owner
        self.owners = owners

    def flush(self):
        events, self.events = self.events, []
        if not (events or self.pending_terminal):
            return
        new_terminal = False
        for terminal, evidence, detail in events:
            if terminal:
                key = (evidence["owner_digest"], evidence["status"]["epoch"], evidence["status"]["monotonic_ms"])
                self.pending_terminal[key] = evidence
                new_terminal = True
                if len(self.pending_terminal) > OWNER_LIMIT:
                    self.pending_terminal.pop(next(iter(self.pending_terminal)))
                    self.rejected = min(2**31 - 1, self.rejected + 1)
            else:
                self.emit("active_owner_progress", evidence)
            if detail:
                self.emit("active_owner_detail", evidence, level="debug")
        if not self.pending_terminal:
            return
        now = time.monotonic_ns() // 1_000_000
        if not new_terminal and now < self.terminal_retry_ms:
            return
        self.terminal_retry_ms = now + 1_000
        for key, evidence in list(self.pending_terminal.items()):
            if self.emit("active_owner_terminal", evidence) != "dropped":
                self.pending_terminal.pop(key)

    def emit(self, message, evidence, *, level="info"):
        if level == "info":
            evidence = {**evidence, "status": {key: value for key, value in evidence["status"].items()
                                             if key not in {"polled_bytes", "intake_bytes", "filtered_bytes"}},
                        "publication": {key: value for key, value in evidence["publication"].items() if key != "bytes"}}
        evidence["producer_rejected"] = self.rejected
        try:
            result = self.emitter.record("model_updater", message, evidence, category=CATEGORY, level=level,
                                         stage="publication", corr_id=evidence["owner_digest"], trace_scope="flow")
        except Exception:
            result = "dropped"
        if result == "dropped":
            self.rejected = min(2**31 - 1, self.rejected + 1)
        return result
