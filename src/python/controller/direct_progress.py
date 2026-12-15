"""Prepare progress counters without holding the published model during projection."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence, Set
from dataclasses import dataclass, field
import time
from typing import ContextManager, TYPE_CHECKING

from common.root_progress_trace import duration_bucket
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelError

from .active_progress_publication import (
    admit_direct_root_counters, direct_root_status_rejection, older_counterless_overlay_ids,
    other_roots_need_reconciliation,
)

if TYPE_CHECKING:
    from .model_builder import ModelBuilder


_Jobs = dict[str, tuple[int, str]]
_Overlays = dict[str, ActiveProgressOverlay]


@dataclass(frozen=True, slots=True)
class CounterPoll:
    fresh: bool
    rows: Sequence[LftpJobStatus]
    raw: Mapping[str, Sequence[LftpJobStatus]]
    raw_count: int
    malformed: Set[str]


@dataclass(slots=True)
class DirectProgress:
    """One publication attempt and the evidence needed by a later model replacement."""

    outcome: str = "poll_gate"
    prior: _Overlays = field(default_factory=dict)
    prior_jobs: _Jobs = field(default_factory=dict)
    base: dict[str, tuple[object, object]] = field(default_factory=dict)
    published: _Overlays = field(default_factory=dict)
    jobs: _Jobs = field(default_factory=dict)
    retired: _Overlays = field(default_factory=dict)
    target: str | None = None
    preserve: set[str] = field(default_factory=set)
    reconcile: bool = False
    clear_pending: bool = False
    timing: dict[str, object] = field(default_factory=dict)

    @property
    def accepted(self) -> bool:
        return self.outcome == "accepted"

    @property
    def published_jobs(self) -> _Jobs:
        return self.jobs if self.published else {}

    def _capture(self, model: Model) -> None:
        overlays = model.active_progress_overlays_snapshot()
        identities = getattr(model, "active_progress_overlay_job_identities_snapshot", None)
        jobs = identities() if callable(identities) else None
        if isinstance(overlays, dict):
            self.prior = overlays
        if isinstance(jobs, dict):
            self.prior_jobs = jobs

    def _preserve_older(self, model: Model, poll: CounterPoll, stopped: Callable[[str, str | None], bool]) -> None:
        if self.outcome == "status_identity" or not self.prior or not poll.rows:
            return
        eligible = older_counterless_overlay_ids(
            self.prior_jobs, self.prior.keys(), poll.raw, poll.rows,
            raw_observed=bool(poll.raw_count), excluded_ids=poll.malformed,
        )
        for key in eligible:
            try:
                file = model.get_file(key)
            except ModelError:
                continue
            if not file.explicitly_stopped and not stopped(file.full_path, file.path_pair_id):
                self.preserve.add(key)
        self.reconcile = other_roots_need_reconciliation(self.preserve, self.prior.keys(), poll.raw, poll.rows)

    def publish(
            self, model: Model, builder: ModelBuilder, lock: ContextManager, poll: CounterPoll, *,
            known: Callable[[str], bool], stopped: Callable[[str, str | None], bool],
            current: Callable[[], bool], lifecycle: Callable[[str], object], trace_empty: bool,
    ) -> None:
        if not poll.fresh:
            return
        if not poll.rows and trace_empty:
            # Empty polls have no candidate. Capture the old single root for diagnostics only.
            try:
                with lock:
                    overlays = model.active_progress_overlays_snapshot()
                    jobs = model.active_progress_overlay_job_identities_snapshot()
                if isinstance(overlays, dict) and isinstance(jobs, dict):
                    targets = overlays.keys() & jobs.keys()
                    if len(targets) == 1:
                        self.target = next(iter(targets))
                        self.retired = overlays
            except Exception:
                pass
        try:
            if builder.has_only_live_progress_with_active_scan() is not True:
                return
        except Exception:
            return
        project = getattr(builder, "build_read_only_lftp_root_counter_overlays", None)
        if not callable(project):
            return
        acquired = None
        stale = False
        try:
            started = time.monotonic_ns()
            with lock:
                self._capture(model)
                acquired = time.monotonic_ns()
                self.timing["lock_wait_duration_bucket"] = duration_bucket((acquired - started) // 1_000_000)
                refusal = direct_root_status_rejection(poll.rows, len(poll.raw), poll.raw_count)
                if refusal is not None:
                    self.outcome = refusal
                    self._preserve_older(model, poll, stopped)
                    return
                version = model.version
                eligible = {}
                for row in poll.rows:
                    key = row.file_id
                    if not known(key):
                        continue
                    file = model.get_file(key)
                    self.base[key] = file.transferred_size, file.download_progress
                    if (file.display_size_total is None and file.display_transferred_size is None
                            and not stopped(file.full_path, file.path_pair_id)):
                        eligible[key] = lifecycle(key)

            # The updater still owns its builder. It sees only detached predicates
            # while projecting trees, never a reference into the published model.
            try:
                overlays = project(self.base.__contains__, eligible.__contains__)
                admission = admit_direct_root_counters(poll.rows, overlays, self.prior_jobs)
            except Exception:
                # A failed calculation can also return after a newer publication.
                admission = None
            with lock:
                # The model swaps its complete overlay map. Do not clear or
                # overwrite a newer publication when this attempt returns.
                if not current() or model.version != version:
                    stale = True
                    self.outcome = "lifecycle_epoch"
                    return
                if admission is None:
                    self.outcome = "exception"
                    return
                self.outcome = admission.outcome
                self.jobs = admission.job_identities
                if not self.accepted:
                    self._preserve_older(model, poll, stopped)
                    return
                if len(self.jobs) == 1:
                    self.target = next(iter(self.jobs))
                for key in overlays:
                    file = model.get_file(key)
                    if (key not in eligible or lifecycle(key) != eligible[key]
                            or file.display_size_total is not None or file.display_transferred_size is not None
                            or stopped(file.full_path, file.path_pair_id)):
                        self.outcome = "lifecycle_epoch"
                        return
                _, self.outcome = model.publish_active_lftp_root_counters(
                    overlays, self.jobs, lambda _: current(), lifecycle,
                )
                if self.accepted:
                    self._retain(model, builder, overlays)
        except Exception:
            self.outcome = "exception"
        finally:
            # A rejected projection retires with the replacement, so observers
            # cannot see the previous raw base between two validated counters.
            self.clear_pending = not stale and not self.accepted
            if acquired is not None:
                self.timing["publish_duration_bucket"] = duration_bucket(
                    (time.monotonic_ns() - acquired) // 1_000_000,
                )

    def _retain(self, model: Model, builder: ModelBuilder, overlays: _Overlays) -> None:
        snapshot = model.active_progress_overlays_snapshot()
        accepted = {
            key: row for key in overlays if isinstance(snapshot, dict)
            and isinstance(row := snapshot.get(key), ActiveProgressOverlay)
        }
        record = getattr(builder, "record_read_only_lftp_root_counter_overlays", None)
        if len(accepted) == len(overlays) and callable(record) and record(accepted) is True:
            self.published = accepted
        else:
            self.outcome = "snapshot"
