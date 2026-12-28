# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Commit source authority and notify consumers only after candidate settlement."""

from __future__ import annotations

from contextlib import ExitStack, suppress

from collections import Counter
from itertools import islice
from typing import TYPE_CHECKING

from model import ModelFile

from .scan.authority_state import ScanAuthorityState, scan_read
from .scan.coverage import PartialInventory
from .scan.intake import current_pair_scan_cohort
from .build_route import BuildRoute
from .bounded_render import OrdinaryLocalAdditionRender
from .model_builder import ModelBuilder
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.trace_targets import (
    SCAN_ROOT_LIMIT as _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT,
)
from .scan.authority_trace import record_settled_scan_authority
from .scan.publication_trace import ScanPublicationTrace
from .scan.settled_publication import ScanModelCommit, SettledScanWave, publish_settled_scan
from .scan.source_settlement import (
    OverlayScans, RemoteRefreshOverlay, SourceSettlementWave,
    collect_local_root_sources,
)

from . import update_timing
from .scan_observation import (
    _record_scan_adoption_breadcrumb, _record_selected_root_scan_join, _run_local_root_proof_writer,
)
from .update_timing import _ModelFinalizationBreadcrumbSpan

from .update_scans import FolderPublication, UpdateScans
from .transfer_update import TransferUpdate
from .render_choice import RebuildEvidence

from dataclasses import dataclass
from .render_choice import RenderChoice
from .source_update import SourceUpdate

if TYPE_CHECKING:
    from .controller import Controller


@dataclass(frozen=True)
class LocalAuthority:
    unknown: set[str]
    changed: bool


def settle_sources(folders: FolderPublication, model_builder: ModelBuilder, scan_wave: UpdateScans,
                   sources: SourceUpdate, choice: RenderChoice, remote_refresh: RemoteRefreshOverlay,
                   recheck_seconds: float, local_addition: OrdinaryLocalAdditionRender,
                   transfer: TransferUpdate, evidence: RebuildEvidence) -> LocalAuthority:
    controller = folders.controller
    model = folders.model
    pending_completions = controller._pending_completions
    local_accumulator = scan_wave.intake.local.accumulator
    progressive_unknown_after_event = set(scan_wave.before.local_unknown)
    unknown_overlay_changed = sources.unknown_changed
    # Publish the reconciler's authority after the current source/model
    # adoption work.  A partial or failed wave can have no changed roots;
    # it must grow the existing safety overlay, never clear a retained
    # pair merely because another pair is complete.  Exact reconciliation
    # is safe only when this transition adopted the source buckets that
    # the builder will expose to Queue, or when an unchanged authoritative
    # local final explicitly revalidated that pair.
    setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
    if (scan_wave.intake.progressive and scan_wave.reconciler is not None
            and callable(setter_unknown_local) and (scan_wave.drain.source_arrived or remote_refresh.has_rechecks())):
        with ExitStack() as scan_admission:
            wave = SourceSettlementWave(
                scan_wave.drain.source_arrived, scan_wave.result.unknown, scan_wave.before.local_reconciled,
                sources.inventory, sources.adoptions, choice.pair.adopted,
            )
            scans = OverlayScans(
                controller._Controller__local_scan_process, controller._Controller__remote_scan_process,
                local_accumulator, getattr(controller, "_Controller__progressive_remote_scan_state", None),
                scan_read(controller, "tokens", "_Controller__scan_authority_tokens", {}), scan_wave.drain.local, scan_wave.drain.remote,
            )
            publication = remote_refresh.settle(
                scan_wave.before.local_unknown, wave, controller._Controller__path_pairs_by_id.keys(),
                scans, scan_admission, recheck_seconds=recheck_seconds,
            )
            overlay = publication.unknown
            unknown_overlay_changed = overlay != scan_wave.before.local_unknown
            progressive_unknown_after_event = set(overlay)
            if publication.retain_standing_local_progress and isinstance(model_builder, ModelBuilder):
                model_builder.set_unknown_local_path_pair_ids(overlay, standing_local_progress_model=model)
            else:
                setter_unknown_local(overlay)

    # A root is Queue-authoritative only after its exact source has been
    # adopted into the builder that owns the local bucket. Pair-level
    # unknown authority remains unchanged; healthy roots can advance while
    # an unreadable sibling keeps that pair overlaid as unknown.
    local_root_source_adopter = getattr(model_builder, "adopt_local_root_scan_sources", None)
    if callable(local_root_source_adopter):
        pending_local_addition = local_addition.pending
        local_accumulator = getattr(controller, "_Controller__progressive_local_scan_state", None)
        # The root proof writer may also adopt regular sources. Exclude
        # the exact source already reserved by detached Local addition.
        proof_inputs = collect_local_root_sources(
            scan_wave.intake.progressive, local_accumulator,
            pending_local_addition.file_id if pending_local_addition is not None else None,
        )
        local_root_sources = proof_inputs.sources
        owner = getattr(controller, "scan_authority", None)
        surveys: dict[tuple[str, str | None], PartialInventory] = {}
        if isinstance(owner, ScanAuthorityState):
            for source in (scan_wave.intake.local, scan_wave.intake.remote):
                progress, result = source.accumulator, source.result
                if not isinstance(progress, _ProgressiveScanAccumulator):
                    continue
                side = progress.side
                if result is None or result.change is None:
                    continue
                for pair, _ in result.change.revisions:
                    owner.partial.pop((side, pair), None)
                    survey = progress.partial_inventory(pair)
                    if survey is None or getattr(result, "_scan_failure_tokens_by_pair", {}).get(pair) != survey.token:
                        continue
                    if side == "remote":
                        if pair in sources.adoptions and sources.adoptions[pair].remote == survey.token:
                            owner.partial[side, pair] = survey
                        continue
                    surveys[side, pair] = survey
                    for name, row in survey.roots.items():
                        key = ModelFile.build_file_id(name, pair)
                        if (row.scan_incomplete and key not in local_root_sources
                                and not progress.has_root_move_invalidation(pair, name)
                                and (survey.gaps.partial_directory(name) or model_builder.get_local_source_root(key) is not None)):
                            local_root_sources[key] = (row, *survey.token)

        def adopt_local_root_sources() -> None:
            if type(model_builder) is ModelBuilder and proof_inputs.input_known and \
                    isinstance(local_accumulator, _ProgressiveScanAccumulator):
                model_builder.adopt_local_root_scan_sources(
                    local_root_sources, completed_pair_token=local_accumulator.completed_pair_token,
                )
            else:
                local_root_source_adopter(local_root_sources)

        try:
            _run_local_root_proof_writer(
                controller, model_builder, "adopt_local_root_scan_sources", proof_inputs.route,
                adopt_local_root_sources,
                target_ids=lambda: transfer.observations.roots(
                    local_root_sources.keys(), root_proof=True,
                    current_active_ids=evidence.poll.active,
                ),
                input_sources=local_root_sources if proof_inputs.input_known else None,
                input_presence="absent" if proof_inputs.input_known else "unknown",
            )
        except Exception:
            # Failed source adoption must not publish Queue proof or fail
            # the ordinary model-update cycle.
            local_root_source_adoption_succeeded = False
            controller.logger.debug("Ignoring local root source adoption failure", exc_info=True)
        else:
            local_root_source_adoption_succeeded = True
            if isinstance(owner, ScanAuthorityState):
                owner.partial.update(surveys)
                # The aggregate also carries standing failures for untouched
                # peers. Only the exact admitted traversal can refresh counts.
                local = scan_wave.drain.local
                if local is not None and isinstance(local_accumulator, _ProgressiveScanAccumulator):
                    for pair in local.local_access_denied_pairs:
                        survey = owner.partial.get(("local", pair))
                        if (survey is None or not survey.can_settle_inventory
                                or survey is not local_accumulator.partial_inventory(pair)
                                or getattr(local, "_scan_failure_tokens_by_pair", {}).get(pair) != survey.token):
                            continue
                        scanner = controller._Controller__local_scan_process
                        if current_pair_scan_cohort(scanner, pair, survey.token) is not None:
                            model_builder.settle_local_inventory(pair, survey.readable_totals)
                        else:
                            # A covering refresh may start before its first
                            # manifest reaches the drain. Only the same
                            # session's newer pair floor proves that handoff.
                            cohort = scanner.root_scan_authority_snapshot(pair)
                            session, generation = survey.token
                            if cohort is not None and cohort[0] == session and generation < cohort[2] <= cohort[1]:
                                model_builder.settle_local_inventory(pair, None)
        if scan_wave.intake.progressive and local_root_source_adoption_succeeded:
            _record_selected_root_scan_join(
                controller, scan_wave.drain.local, side="local",
                pending_targets=pending_completions.snapshot().entries,
                local_scan_mode="progressive", accepted_local_roots=local_root_sources,
                local_source=model_builder.get_local_source_root,
                selected_root_targets=scan_wave.sample_roots() if scan_wave.drain.local is not None else (),
            )
    return LocalAuthority(progressive_unknown_after_event, unknown_overlay_changed)


def publish_scan(folders: FolderPublication, model_builder: ModelBuilder, scan_wave: UpdateScans,
                 sources: SourceUpdate, choice: RenderChoice, transfer: TransferUpdate,
                 authority: LocalAuthority, startup_recovery_gates: Counter | None,
                 scan_trace: ScanPublicationTrace, lineage: str | None,
                 local_inventory_revision_before: object) -> None:
    controller = folders.controller
    model = folders.model
    inventory_revision_getter = getattr(model_builder, "local_library_inventory_revision", None)
    scan_authority_snapshot_changed = False
    # Publish only after the selected sources, safety overlay, and exact
    # Local root proof have settled for this wave.
    published_scan = publish_settled_scan(
        controller, scan_wave.before,
        SettledScanWave(
            scan_wave.drain.local, scan_wave.drain.remote, scan_wave.result,
            authority.unknown if scan_wave.intake.progressive else None,
            sources.inventory,
        ),
        ScanModelCommit(
            detached_local="adopted" if sources.added_pair is not None else
            "pending" if sources.waiting else "unchanged",
            pair="adopted" if choice.pair.published else
            "candidate" if choice.pair.candidate is not None else "unchanged",
            sources_adopted=choice.pair.adopted,
            model="full" if choice.route.required else "partial" if choice.roots.applied else "unchanged",
            pair_fallback=choice.pair.fallback is not None,
            active_rejection="authorization" if choice.delta.requires_full_build else
            "progress" if choice.delta.rejected else "none",
            staged_pair=bool(int(sources.staged is not None)),
        ),
        legacy_model=model,
    )
    if published_scan is not None:
        scan_authority_snapshot_changed = published_scan.changed
        record_scan_publication(controller, model_builder, published_scan, choice, scan_wave, sources,
                                transfer, startup_recovery_gates, scan_trace, lineage)
    inventory_revision_changed = (
        local_inventory_revision_before is not None
        and callable(inventory_revision_getter)
        and inventory_revision_getter() != local_inventory_revision_before
    )
    if (
        scan_authority_snapshot_changed or inventory_revision_changed or authority.changed
    ):
        summary_notifier = getattr(controller, "notify_model_summary_changed", None)
        if callable(summary_notifier):
            with _ModelFinalizationBreadcrumbSpan(
                    controller, "summary_publication", transfer.observations.correlation,
            ):
                summary_notifier()


def record_scan_publication(controller: Controller, model_builder: ModelBuilder, published_scan,
                            choice: RenderChoice, scan_wave: UpdateScans, sources: SourceUpdate,
                            transfer: TransferUpdate, startup_recovery_gates: Counter | None,
                            scan_trace: ScanPublicationTrace, lineage: str | None) -> None:
    standing_snapshot = published_scan.snapshot
    settled = published_scan.decision
    with suppress(Exception):
        scan_trace.record(
            controller, scan_wave.drain.local, scan_wave.drain.remote, standing_snapshot,
            effective_local_reconciled_ids=published_scan.effective_local_reconciled,
            builder_unknown_local_ids=published_scan.unknown_local,
            remote_scoped_snapshot=scan_wave.result.remote_before_exclusions,
            remote_filtered_snapshot=scan_wave.remote_snapshot,
            progressive_delta_keys=scan_wave.result.touched,
            reconciled_remote_roots=scan_wave.result.remote_files,
            model_builder=model_builder,
            statuses=transfer.rows.publication(
                controller._Controller__malformed_status_only_file_ids,
                lineage,
            ),
        )
    authority_publication_recorder = getattr(
        getattr(controller, "scan_authority", None), "record_publication", None,
    ) or getattr(controller, "_record_authority_handoff_publication", None)
    if standing_snapshot.get("final") is True and \
            callable(authority_publication_recorder) and \
            update_timing._controller_breadcrumb_effectively_enabled(
                controller, "queue.authority", "info",
            ):
        local_coverage = sources.local_pairs
        if not isinstance(local_coverage, (set, frozenset)):
            local_coverage = scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", ())
        remote_coverage = sources.remote_pairs
        if not isinstance(remote_coverage, (set, frozenset)):
            remote_coverage = scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", ())
        try:
            covered_path_pair_ids = frozenset(local_coverage).intersection(remote_coverage)
        except (TypeError, ValueError):
            covered_path_pair_ids = frozenset()
        try:
            authority_publication_recorder(
                dict(standing_snapshot),
                covered_path_pair_ids=covered_path_pair_ids,
            )
        except Exception:
            with suppress(Exception):
                controller.logger.debug(
                    "Ignoring Queue authority publication breadcrumb failure", exc_info=True,
                )
    if sources.tracing and (
            choice.route is BuildRoute.FULL or choice.pair.published
            or choice.pair.adopted
    ):
        try:
            root_sampler = getattr(model_builder, "local_source_root_sample", None)
            builder_roots = root_sampler(_SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT) \
                if callable(root_sampler) else ()
            model_roots = tuple(islice(
                controller._Controller__model.iter_files(),
                _SCAN_ADOPTION_TRACE_ROOT_SAMPLE_LIMIT + 1,
            ))
            fast_path_rejection_reason = "active_delta" if choice.delta.rejected else (
                "pair_fallback" if settled.facts.pair_delta_fallback else None
            )
            _record_scan_adoption_breadcrumb(
                controller,
                local_scan_generation=standing_snapshot["local_scan_generation"],
                local_scan_final=standing_snapshot["final"],
                local_scan_healthy=(sources.local_health),
                phase="published",
                builder_roots=builder_roots,
                model_roots=model_roots,
                model_version=standing_snapshot["model_version"],
                source_adoption="accepted_current" if sources.local_health and settled.local.final else "prior_authority",
                publication_outcome=settled.outcome,
                fast_path_rejection_reason=fast_path_rejection_reason,
                local_scan_tick=sources.local_tick,
            )
        except Exception:
            with suppress(Exception):
                controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
    if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.authority", "info"):
        record_settled_scan_authority(
            settled, standing_snapshot, local_result=scan_wave.drain.local, remote_result=scan_wave.drain.remote,
            local_process=getattr(controller, "_Controller__local_scan_process", None),
            remote_process=getattr(controller, "_Controller__remote_scan_process", None),
            recovery_gates=startup_recovery_gates,
            record=lambda **fields: controller.events.record(**fields),
            logger=getattr(controller, "logger", None),
        )
