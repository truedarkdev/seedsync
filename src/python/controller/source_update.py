# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Adopt scanner inputs before rendering a full or scoped candidate."""

from __future__ import annotations

import time
from functools import partial
from itertools import chain
from typing import Callable, Optional, TYPE_CHECKING, cast

from common.root_progress_trace import (
    root_progress_tracer,
)
from common.performance_diagnostics import (
    CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION,
)
from model import Model, ModelFile
from system import SystemFile

from common.exclude_patterns import filter_excluded_files

from .scan.authority_state import scan_read
from .bounded_render import OrdinaryLocalAdditionRender
from .model_builder import ModelBuilder, _AuthoritativePairBuild
from .scan.progressive import _ProgressiveScanAccumulator
from .scan.publication import (
    scan_generation, scan_pair_count,
)
from .scan.source_settlement import (
    PairSourceAdoption,
)
from .persist_keys import model_marker_parts

from . import update_timing
from .progress_observation import (
    _status_input_provenance,
)
from .scan_drain import (
    _current_scan_session_token, _merge_targeted_legacy_scan_files,
)
from .scan_observation import (
    _SCAN_ADOPTION_TRACE_CATEGORY, _local_scan_tick_details, _record_scan_adoption_breadcrumb, _record_selected_root_scan_join, _run_local_root_proof_writer,
)

from dataclasses import dataclass
from .transfer_update import TransferUpdate
from .update_scans import UpdateScans
from .scan_observation import record_scan_result_attribution

if TYPE_CHECKING:
    from .controller import Controller


@dataclass(frozen=True, slots=True)
class SourceUpdate:
    """Builder input changes and any render that still needs a publication decision."""

    adoptions: dict[str | None, PairSourceAdoption]
    inventory: set[str | None]
    local_pairs: set[str | None] | None
    remote_pairs: set[str | None] | None
    staged: _AuthoritativePairBuild | None
    finish_render: Callable | None
    fallback: str | None
    adopted: bool
    added_pair: str | None
    waiting: bool
    unknown_changed: bool
    local_health: bool | None
    local_tick: dict[str, object] | None
    tracing: bool


def adopt_sources(
        controller: Controller, model: Model, model_builder: ModelBuilder, scan_wave: UpdateScans,
        transfer: TransferUpdate, local_source_render: OrdinaryLocalAdditionRender,
) -> SourceUpdate:
    persist = controller._Controller__persist
    pending_completions = controller._pending_completions
    diagnostics = getattr(getattr(controller, "_Controller__context", None), "performance_diagnostics", None)
    local_noop_inventory_completion_ids = set(scan_wave.result.plan.local_noop_completion_pairs)
    progressive_source_buckets_adopted = unknown_overlay_changed = False
    scan_adoption_trace_enabled = update_timing._controller_breadcrumb_effectively_enabled(
        controller, _SCAN_ADOPTION_TRACE_CATEGORY, "info",
    )
    previous_local_scan_generation = scan_wave.before.snapshot.get(
        "local_scan_generation",
    )
    local_scan_new_authority = scan_wave.drain.local is not None and (
        not scan_wave.intake.progressive
        or bool(getattr(controller, "_Controller__progressive_local_scan_session_changed", False))
        or type(previous_local_scan_generation) is not int
        or scan_generation(scan_wave.drain.local) != previous_local_scan_generation
    )
    current_local_scan_tick = None
    if scan_adoption_trace_enabled or update_timing._controller_breadcrumb_effectively_enabled(
            controller, "scan.authority", "info",
    ):
        current_local_scan_tick = _local_scan_tick_details(
            scan_wave.drain.local, progressive_mode=scan_wave.intake.progressive,
            new_authority=bool(local_scan_new_authority),
        )
    try:
        numeric_setter = getattr(model_builder, "set_numeric_progress_trace", None)
        if callable(numeric_setter):
            numeric_setter(root_progress_tracer(getattr(controller._Controller__context, "breadcrumb_trace", None)))
    except Exception:
        pass
    active_scan_numeric_provenance = {}
    try:
        if scan_wave.drain.active is not None:
            active_scan_numeric_provenance = {
                "active_generation": scan_generation(scan_wave.drain.active),
                "active_produced_ms": int(scan_wave.drain.active.timestamp.timestamp() * 1000),
                "active_admitted_ms": int(time.time_ns() // 1_000_000),
            }
    except Exception:
        pass
    model_builder.set_stop_resume_trace_cycle_context({
        "lftp_status_source": transfer.rows.intake.source,
        "lftp_poll_correlation": transfer.observations.correlation,
        "lftp_status_healthy": transfer.rows.intake.healthy,
        "lftp_status_fresh": transfer.rows.intake.fresh,
        "lftp_status_count": len(transfer.rows.consumed),
        "input_provenance": _status_input_provenance(controller),
        "active_scan_provenance": active_scan_numeric_provenance,
        "active_scan_arrived": scan_wave.drain.active is not None,
        "local_scan_arrived": scan_wave.drain.local is not None,
        "remote_scan_arrived": scan_wave.drain.remote is not None,
        "local_scan_tick": current_local_scan_tick,
    })
    # Update model builder state.
    pair_source_adoptions: dict[Optional[str], PairSourceAdoption] = {}

    staged_pair_build: Optional[_AuthoritativePairBuild] = None
    finish_pair_render = None
    authoritative_pair_fallback_reason: Optional[str] = None
    added_local_source_pair = None
    local_source_render_waiting = False
    if local_source_render.pending is not None:
        if scan_wave.result.plan.allowed or scan_wave.result.unknown:
            # Changed/incomplete structural work keeps its ordinary route.
            local_source_render.abandon(controller)
        else:
            added_local_source_pair = local_source_render.settle(controller, model, model_builder)
            if local_source_render.pending is not None:
                local_noop_inventory_completion_ids.discard(local_source_render.pending.file.path_pair_id)
    elif (type(model_builder) is ModelBuilder and scan_wave.intake.progressive
            and scan_wave.before.joint_authoritative and scan_wave.result.plan.final
            and scan_wave.result.plan.allowed and scan_wave.result.plan.comparison_proven
            and scan_wave.drain.local is not None and scan_wave.drain.remote is None
            and not scan_wave.result.unknown
            and len(scan_wave.result.touched) == 1):
        (addition_pair, addition_name), = scan_wave.result.touched
        additions = [source for source in scan_wave.result.local_files
                     if (source.path_pair_id, source.name) == (addition_pair, addition_name)]
        if (isinstance(addition_pair, str) and addition_pair in scan_wave.before.local_reconciled
                and addition_pair not in scan_wave.before.local_unknown
                and len(additions) == 1 and not any(
                    (source.path_pair_id, source.name) == (addition_pair, addition_name)
                    for source in scan_wave.result.remote_files
                )):
            local_source_render_waiting = local_source_render.start(
                controller, model, model_builder, additions[0], scan_wave.drain.local, transfer.rows.intake.rows,
            )
            if local_source_render_waiting:
                local_noop_inventory_completion_ids.update(scan_wave.intake.local.final_event_pairs)
                local_noop_inventory_completion_ids.discard(addition_pair)
    local_scan_failed = False
    remote_files: list[SystemFile] = []
    if scan_wave.drain.remote is not None:
        record_scan_result_attribution(diagnostics, "remote", scan_wave.drain.remote)
        remote_scan_failed = bool(getattr(scan_wave.drain.remote, "failed", False))
        if scan_wave.intake.progressive:
            remote_files = scan_wave.result.remote_files
            remote_accumulator = getattr(controller, "_Controller__progressive_remote_scan_state", None)
            if not remote_scan_failed and isinstance(model_builder, ModelBuilder) and \
                    isinstance(remote_accumulator, _ProgressiveScanAccumulator) and \
                    remote_accumulator.session_token == getattr(scan_wave.drain.remote, "session_token", None):
                model_builder.rebind_startup_folder_progress_sources(remote_accumulator.accepted_root_source)
        else:
            remote_files = _merge_targeted_legacy_scan_files(
                controller,
                "remote",
                scan_wave.drain.remote,
                filter_excluded_files(scan_wave.drain.remote.files, controller._transfer_settings.exclude_patterns),
            )
        remote_final = bool(getattr(scan_wave.drain.remote, "is_scan_final", True)) and \
            not bool(getattr(scan_wave.drain.remote, "unknown_path_pair_ids", set()))
        if remote_final and not scan_wave.intake.progressive:
            controller._Controller__last_remote_reconciliation_healthy = not remote_scan_failed
        if not remote_scan_failed and not scan_wave.intake.progressive:
            model_builder.set_remote_files(remote_files)
        if not remote_scan_failed:
            _record_selected_root_scan_join(
                controller, scan_wave.drain.remote, side="remote",
                pending_targets=pending_completions.snapshot().entries,
            )
        if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
            controller.events.record(
                stage="scan",
                message="remote_scan_result",
                details={
                    "file_count": len(remote_files),
                    "failed": remote_scan_failed,
                    "error_message": scan_wave.drain.remote.error_message,
                    "is_progress": bool(getattr(scan_wave.drain.remote, "is_progress", False)),
                    "is_scan_final": bool(getattr(scan_wave.drain.remote, "is_scan_final", True)),
                    "generation": scan_generation(scan_wave.drain.remote),
                    "scanned_pair_count": scan_pair_count(scan_wave.drain.remote, "scanned_path_pair_ids"),
                    "completed_pair_count": scan_pair_count(scan_wave.drain.remote, "completed_path_pair_ids"),
                    "unknown_pair_count": scan_pair_count(scan_wave.drain.remote, "unknown_path_pair_ids"),
                    "joint_publication_allowed": scan_wave.result.plan.allowed,
                    "joint_authoritative": scan_wave.authoritative,
                    "joint_local_root_count": len(scan_wave.result.local_files),
                    "joint_remote_root_count": len(scan_wave.result.remote_files),
                },
                event_type="failure" if remote_scan_failed else "state_transition",
                category="scan.result",
                level="info",
                corr_id=controller.events.correlation(remote_files, "remote_scan"),
            )
    if scan_wave.drain.local is not None:
        record_scan_result_attribution(diagnostics, "local", scan_wave.drain.local)
        # A failed local scan may contain a partial/empty result. Keep the
        # last authoritative local snapshot and its history until a
        # healthy scan proves absence.
        local_scan_failed = bool(getattr(scan_wave.drain.local, "failed", False))
        local_final = bool(getattr(scan_wave.drain.local, "is_scan_final", True)) and \
            not bool(getattr(scan_wave.drain.local, "unknown_path_pair_ids", set()))
        inventory_observer = getattr(model_builder, "observe_local_scan_result", None)
        if callable(inventory_observer):
            raw_scanned_ids = getattr(scan_wave.drain.local, "scanned_path_pair_ids", set())
            raw_completed_ids = getattr(scan_wave.drain.local, "completed_path_pair_ids", set())
            raw_unknown_ids = getattr(scan_wave.drain.local, "unknown_path_pair_ids", set())
            local = scan_wave.drain.local
            accumulator = scan_wave.intake.local.accumulator
            if isinstance(model_builder, ModelBuilder) and isinstance(accumulator, _ProgressiveScanAccumulator):
                for pair in local.local_access_denied_pairs:
                    survey = accumulator.partial_inventory(pair)
                    if (survey is not None and survey.can_settle_inventory
                            and getattr(local, "_scan_failure_tokens_by_pair", {}).get(pair) == survey.token):
                        model_builder.defer_local_inventory_denial(pair)
            inventory_observer(
                set(raw_scanned_ids) if isinstance(raw_scanned_ids, set) else set(),
                set(raw_completed_ids) if isinstance(raw_completed_ids, set) else set(),
                set(raw_unknown_ids) if isinstance(raw_unknown_ids, set) else set(),
                local_scan_failed,
                set(getattr(controller, "_Controller__path_pairs_by_id", {}).keys()) or {None},
                set(getattr(scan_wave.drain.local, "recoverable_failure_path_pair_ids", set()) or set()),
                getattr(scan_wave.drain.local, "terminal_failure_path_pair_ids", None),
                getattr(scan_wave.drain.local, "local_access_denied_pairs", None),
            )
        if local_final and not scan_wave.intake.progressive:
            controller._Controller__last_local_reconciliation_healthy = not local_scan_failed
        recovered_extracted_file_ids = []
        if not local_scan_failed and local_final:
            if not scan_wave.intake.progressive:
                accepted_local_files = _merge_targeted_legacy_scan_files(
                    controller, "local", scan_wave.drain.local, scan_wave.drain.local.files,
                )
                _run_local_root_proof_writer(
                    controller, model_builder, "set_local_files", "legacy_scan_final",
                    lambda: model_builder.set_local_files(accepted_local_files),
                    target_ids=lambda: transfer.observations.roots(
                        (ModelFile.build_file_id(file.name, file.path_pair_id) for file in accepted_local_files),
                        root_proof=True,
                    ),
                )
                _record_selected_root_scan_join(
                    controller, scan_wave.drain.local, side="local",
                    pending_targets=pending_completions.snapshot().entries,
                    local_scan_mode="legacy", accepted_local_roots=accepted_local_files,
                    selected_root_targets=scan_wave.sample_roots(),
                )
                inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
                if callable(inventory_completion):
                    completed_ids = set(getattr(scan_wave.drain.local, "completed_path_pair_ids", set()))
                    if not completed_ids:
                        completed_ids = set(getattr(scan_wave.drain.local, "scanned_path_pair_ids", {None}))
                    inventory_completion(completed_ids)
            if scan_adoption_trace_enabled and local_scan_new_authority:
                try:
                    _record_scan_adoption_breadcrumb(
                        controller,
                        local_scan_generation=scan_generation(scan_wave.drain.local),
                        local_scan_final=local_final,
                        local_scan_healthy=True,
                        phase="source_accepted",
                        source_roots=scan_wave.drain.local.files,
                        source_adoption=(
                            "awaiting_joint" if scan_wave.intake.progressive else "accepted_current"
                        ),
                        local_scan_tick=current_local_scan_tick,
                    )
                except Exception:
                    controller.logger.debug("Ignoring scan adoption breadcrumb failure", exc_info=True)
            raw_recovered_ids = getattr(scan_wave.drain.local, "managed_extract_file_ids", [])
            if isinstance(raw_recovered_ids, (list, tuple, set)):
                recovered_items = cast(list[object] | tuple[object, ...] | set[object], raw_recovered_ids)
                recovery_pair_ids = set(getattr(controller, "_Controller__path_pairs_by_id", {}))
                recovered_extracted_file_ids = [
                    file_id for file_id in recovered_items
                    if isinstance(file_id, str) and model_marker_parts(file_id, recovery_pair_ids) is not None
                ]
            persist.extracted_file_names.update(recovered_extracted_file_ids)
        if update_timing._controller_breadcrumb_effectively_enabled(controller, "scan.result", "info"):
            controller.events.record(
                stage="scan",
                message="local_scan_result",
                details={
                    "file_count": len(scan_wave.drain.local.files),
                    "managed_extract_file_count": len(recovered_extracted_file_ids),
                    "is_progress": bool(getattr(scan_wave.drain.local, "is_progress", False)),
                    "is_scan_final": bool(getattr(scan_wave.drain.local, "is_scan_final", True)),
                    "generation": scan_generation(scan_wave.drain.local),
                    "scanned_pair_count": scan_pair_count(scan_wave.drain.local, "scanned_path_pair_ids"),
                    "completed_pair_count": scan_pair_count(scan_wave.drain.local, "completed_path_pair_ids"),
                    "unknown_pair_count": scan_pair_count(scan_wave.drain.local, "unknown_path_pair_ids"),
                    "joint_publication_allowed": scan_wave.result.plan.allowed,
                    "joint_authoritative": scan_wave.authoritative,
                    "joint_local_root_count": len(scan_wave.result.local_files),
                    "joint_remote_root_count": len(scan_wave.result.remote_files),
                },
                event_type="state_transition",
                category="scan.result",
                level="info",
                corr_id=controller.events.correlation(scan_wave.drain.local.files, "local_scan"),
            )
        unknown_local_ids = scan_wave.result.unknown if scan_wave.intake.progressive else set(
            getattr(scan_wave.drain.local, "unknown_path_pair_ids", set())
        )
        if local_scan_failed and not unknown_local_ids:
            unknown_local_ids = set(getattr(scan_wave.drain.local, "scanned_path_pair_ids", {None}))
        setter_unknown_local = getattr(model_builder, "set_unknown_local_path_pair_ids", None)
        if callable(setter_unknown_local) and not scan_wave.intake.progressive:
            unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
            unknown_before_setter = set(unknown_snapshotter()) if callable(unknown_snapshotter) else set()
            setter_unknown_local(unknown_local_ids)
            unknown_overlay_changed = unknown_before_setter != set(unknown_local_ids)
    unknown_snapshotter = getattr(model_builder, "unknown_local_path_pair_ids_snapshot", None)
    source_plan = scan_wave.intake.source_plan(
        scan_wave.result, waiting=local_source_render_waiting, replace_completed=callable(scan_wave.replace_pair),
        read_session=partial(_current_scan_session_token, controller),
        read_unknown=unknown_snapshotter if callable(unknown_snapshotter) else None,
    )
    scoped = source_plan.scoped
    if scoped is not None:
        assert callable(scan_wave.render_pair) and scoped.local is not None and scoped.remote is not None
        try:
            target_ids = {
                file_id for (_, target_pair, _), file_id in pending_completions.snapshot().targets.items()
                if target_pair == scoped.pair_id
            }
            target_ids.update(ModelFile.build_file_id(file.name, scoped.pair_id) for file in chain(scoped.local, scoped.remote))
            diagnostic_ids = transfer.observations.roots(target_ids)
            build_kwargs = {"diagnostic_target_root_ids": diagnostic_ids} if diagnostic_ids else {}
            if scan_wave.drain.active is not None and callable(getattr(type(model_builder), "render_authoritative_pair_if_current", None)):
                finish_pair_render = model_builder.render_authoritative_pair_if_current
                build_kwargs["defer_render"] = True
            staged_pair_build = scan_wave.render_pair(
                scoped.pair_id, scoped.local, scoped.remote, scoped.unknown_local, **build_kwargs,
            )
        except Exception:
            staged_pair_build = None
        if staged_pair_build is None:
            authoritative_pair_fallback_reason = CANDIDATE_PAIR_FALLBACK_REASON_EXCEPTION
    for change in source_plan.pair_changes(staged_pair_build is not None):
        assert callable(scan_wave.replace_pair)
        # A non-final joint wave can still deliver a complete Remote pair.
        # Keep the new sources and tokens even when the render is unchanged.
        remote = scan_wave.drain.remote
        if (change.adoption is not None and change.adoption.remote is not None
                and change.local is None and remote is not None and scan_wave.drain.local is None
                and remote.is_scan_final and not remote.failed and not remote.is_targeted_scan
                and change.pair_id in scan_wave.intake.remote.final_event_pairs
                and scan_wave.result.plan.comparison_proven and not scan_wave.result.touched
                and change.pair_id in scan_wave.before.local_reconciled
                and change.pair_id not in scan_wave.result.unknown
                and not pending_completions and type(model_builder) is ModelBuilder
                and not getattr(controller, "_Controller__progressive_remote_scan_session_changed", False)
                and not getattr(getattr(controller, "_path_pair_refresh", None), "requested", False)):
            reused = scan_wave.replace_pair(change.pair_id, None, change.remote, None, revalidated_model=model)
            if reused and diagnostics is not None:
                try:
                    diagnostics.increment("remote_pair_render_reused")
                except Exception:
                    pass
        else:
            scan_wave.replace_pair(change.pair_id, change.local, change.remote, change.unknown_local)
        if change.adoption is None:
            progressive_source_buckets_adopted = True
        else:
            pair_source_adoptions[change.pair_id] = change.adoption
    inventory_completion = None
    if source_plan.whole:
        _run_local_root_proof_writer(
            controller, model_builder, "set_local_files", "progressive_joint_no_delta",
            lambda: model_builder.set_local_files(scan_wave.result.local_files),
            target_ids=lambda: transfer.observations.roots(
                (ModelFile.build_file_id(file.name, file.path_pair_id) for file in scan_wave.result.local_files), root_proof=True,
            ),
        )
        model_builder.set_remote_files(scan_wave.result.remote_files)
        progressive_source_buckets_adopted = True
        inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
        if callable(inventory_completion):
            inventory_snapshotter = getattr(model_builder, "local_library_inventory_snapshot", None)
            inventory_completion(source_plan.pending_inventory(inventory_snapshotter() if callable(inventory_snapshotter) else None))
    if source_plan.first_published:
        controller._Controller__progressive_joint_first_publication = True
    if source_plan.authoritative:
        controller._Controller__last_local_reconciliation_healthy = True
        controller._Controller__last_remote_reconciliation_healthy = True
        controller._Controller__progressive_joint_authoritative = True
    if local_noop_inventory_completion_ids:
        if not source_plan.whole:
            inventory_completion = getattr(model_builder, "record_local_inventory_completion", None)
        if callable(inventory_completion):
            inventory_completion(local_noop_inventory_completion_ids)
    local_reconciled_ids, remote_reconciled_ids = scan_wave.intake.reconciled_pairs(
        scan_read(controller, "local", "_Controller__reconciled_local_path_pair_ids", ()),
        scan_read(controller, "remote", "_Controller__reconciled_remote_path_pair_ids", ()),
        local_replaced=bool(getattr(controller, "_Controller__progressive_local_scan_session_changed", False)),
        remote_replaced=bool(getattr(controller, "_Controller__progressive_remote_scan_session_changed", False)),
    )
    if local_reconciled_ids is not None or remote_reconciled_ids is not None:
        recorder = (getattr(getattr(controller, "scan_authority", None), "reconcile", None)
                    or getattr(controller, "_record_path_pair_reconciliation", None))
        if callable(recorder):
            recorder(local_reconciled_ids, remote_reconciled_ids)
        token_recorder = (getattr(getattr(controller, "scan_authority", None), "record_tokens", None)
                    or getattr(controller, "_record_path_pair_scan_tokens", None))
        if callable(token_recorder):
            token_recorder(scan_wave.drain.local, scan_wave.drain.remote)
    return SourceUpdate(
        pair_source_adoptions, local_noop_inventory_completion_ids, local_reconciled_ids, remote_reconciled_ids,
        staged_pair_build, finish_pair_render, authoritative_pair_fallback_reason, progressive_source_buckets_adopted,
        added_local_source_pair, local_source_render_waiting, unknown_overlay_changed,
        not local_scan_failed if local_scan_new_authority else None, current_local_scan_tick, scan_adoption_trace_enabled,
    )
