"""Prepare progress counters without holding the published model during projection."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence, Set
from dataclasses import dataclass, field
import time
from typing import TYPE_CHECKING

from model.transfer import TransferKind, TransferStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile

from .active_progress_publication import (
    admit_direct_root_counters, direct_root_status_rejection, superseded_overlay_reports,
    other_roots_need_reconciliation,
)
from .split_root_progress import percent_of_root

if TYPE_CHECKING:
    from .model_builder import ModelBuilder


_Jobs = dict[str, tuple[int, str]]
_Overlays = dict[str, ActiveProgressOverlay]


def _verified_rebuild_rows(
        rows: Sequence[TransferStatus], projected: _Overlays, unknown: Set[str | None],
        previous: Mapping[str, ModelFile | None],
) -> tuple[list[TransferStatus], _Overlays]:
    """A stale scan may contribute no additional credit to early publication."""
    selected = []
    for row in rows:
        overlay = projected[row.file_id]
        prior = previous.get(row.file_id)
        raw = row.total_transfer_state
        if (prior is None or prior.download_progress is None or overlay.download_progress is None
                or type(raw.percent_local) is not int
                or not prior.download_progress <= overlay.download_progress < 100):
            continue
        if (row.type is TransferKind.SEGMENTED or row.path_pair_id in unknown
                or raw.percent_local < prior.download_progress):
            # LFTP truncates fractions. A whole-root projection can round the
            # very same bytes up, without adding any local scan credit.
            if raw.size_local is None or overlay.transferred_size != raw.size_local:
                continue
            if overlay.download_progress != raw.percent_local and (
                    not prior.remote_size or raw.percent_local != raw.size_local * 100 // prior.remote_size
                    or overlay.download_progress != percent_of_root(raw.size_local, prior.remote_size)):
                continue
        selected.append(row)
    return selected, {row.file_id: projected[row.file_id] for row in selected}


@dataclass(frozen=True, slots=True)
class CounterPoll:
    fresh: bool
    rows: Sequence[TransferStatus]
    raw: Mapping[str, Sequence[TransferStatus]]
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
    target: str | None = None
    preserve: set[str] = field(default_factory=set)
    reconcile: bool = False
    clear_pending: bool = False
    wait_ms: int | None = None
    publish_ms: int | None = None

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
        eligible = superseded_overlay_reports(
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
            self, model: Model, builder: ModelBuilder, poll: CounterPoll, *,
            known: Callable[[str], bool], stopped: Callable[[str, str | None], bool],
            current: Callable[[], bool], lifecycle: Callable[[str], object],
            before_rebuild: bool = False, confirm_peer: Callable[[str], bool] | None = None,
    ) -> None:
        if not poll.fresh:
            return
        try:
            if not before_rebuild and builder.has_only_live_progress_with_active_scan() is not True:
                return
        except Exception:
            return
        project = getattr(builder, "build_read_only_lftp_root_counter_overlays", None)
        if not callable(project):
            return
        started = time.monotonic_ns()
        stale = False
        self.wait_ms = 0  # The single writer has no model-lock wait on this path.
        try:
            self._capture(model)
            refusal = direct_root_status_rejection(poll.rows, len(poll.raw), poll.raw_count)
            if refusal is not None:
                self.outcome = refusal
                self._preserve_older(model, poll, stopped)
                return
            # An older owner cannot claim a newer counter via retained
            # evidence. Reconcile peers through the structural route.
            self._preserve_older(model, poll, stopped)
            if self.preserve:
                self.outcome = "counter_shape"
                return
            version = model.version
            sources: dict[str, ModelFile | None] = {}
            eligible = {}
            for row in poll.rows:
                key = row.file_id
                if not known(key):
                    continue
                file = model.get_file(key)
                sources[key] = model.published_file(key)
                self.base[key] = file.transferred_size, file.download_progress
                if (file.display_size_total is None and file.display_transferred_size is None
                        and not stopped(file.full_path, file.path_pair_id)):
                    eligible[key] = lifecycle(key)

            # The updater still owns its builder. It sees only detached predicates
            # while projecting trees, never a reference into the published model.
            try:
                rows = poll.rows
                if before_rebuild:
                    overlays = project(self.base.__contains__, eligible.__contains__, selected=set(poll.raw))
                    if overlays:
                        rows, overlays = _verified_rebuild_rows(
                            rows, overlays, builder.unknown_local_path_pair_ids_snapshot(), sources,
                        )
                else:
                    overlays = project(self.base.__contains__, eligible.__contains__)
                admission = admit_direct_root_counters(rows, overlays, self.prior_jobs)
            except Exception:
                # A failed calculation can also return after a newer publication.
                admission = None
            # Never replace a newer publication when this attempt returns.
            # A peer can publish without invalidating this root. An older
            # poll can no longer retire missing peers after that handoff.
            changed = model.version != version
            if not current() or (changed and any(model.published_file(key) is not value for key, value in sources.items())):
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
            if any(key in self.prior_jobs and self.prior_jobs[key] != job for key, job in self.jobs.items()):
                # Replace ownership and reconcile the other current rows
                # together. Dropping every overlay here exposes stale bases.
                self.outcome = "job_identity"
                self.reconcile = len(self.jobs) > 1
                return
            for key in overlays:
                file = model.get_file(key)
                if (key not in eligible or lifecycle(key) != eligible[key]
                        or file.display_size_total is not None or file.display_transferred_size is not None
                        or stopped(file.full_path, file.path_pair_id)):
                    self.outcome = "lifecycle_epoch"
                    return
            _, self.outcome = model.publish_active_lftp_root_counters(
                overlays, self.jobs, lambda key: current() and (confirm_peer is None or confirm_peer(key)),
                lifecycle, retire_omitted=not changed and not before_rebuild, require_all=confirm_peer is not None,
            )
            if self.accepted:
                self._retain(model, builder, overlays)
        except Exception:
            self.outcome = "exception"
        finally:
            # A rejected projection retires with the replacement, so observers
            # cannot see the previous raw base between two validated counters.
            # A late Queue fence cannot discard an already visible measurement.
            self.clear_pending = not stale and not self.accepted and confirm_peer is None
            self.publish_ms = (time.monotonic_ns() - started) // 1_000_000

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
