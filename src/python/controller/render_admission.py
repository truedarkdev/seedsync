"""Join a private render's decisions to native poll timing, without carrying row identifiers."""

from datetime import datetime
from time import monotonic_ns

from .lftp_status_intake import LFTP_STATUS_SOURCES


def _stamp(value):
    return value if type(value) is str and len(value) <= 24 and value.isdecimal() else None


class RenderAdmission:
    """One optional render trace. Its presence and delivery never select an owner."""

    def __init__(self, controller, transfer):
        self.generation = None
        self.skips = {}
        try:
            diagnostics = controller._Controller__context.performance_diagnostics
            generation = diagnostics.observation_generation()
            if type(generation) is not int:
                return
            self.controller = controller
            self.render_ns = str(monotonic_ns())
            self.source = transfer.rows.intake.source if transfer is not None else "unknown"
            self.epoch = transfer.rows.epoch if transfer is not None else controller._Controller__progress_publication_epoch
            self.generation = generation
        except Exception:
            pass

    def skip(self, reason):
        if self.generation is not None:
            self.skips[reason] = self.skips.get(reason, 0) + 1

    def record(self, phase, reason, *, eligible=None, evidence=None):
        """Freeze only counters, fixed decision names and timestamps from this generation."""
        if self.generation is None:
            return
        try:
            controller = self.controller
            diagnostics = controller._Controller__context.performance_diagnostics
            if diagnostics.observation_generation() != self.generation:
                return
            owner = controller._Controller__lftp_owner
            state = owner.status
            receipt = state.origin(self.epoch)
            timing = state.native_observation or {}
            pending = owner.status_future
            if pending is None or timing.get("generation") != self.generation:
                timing = {}
            now = datetime.now()
            controller.peer_observations.append_admission(self.generation, {
                "render_ns": self.render_ns, "observed_ns": str(monotonic_ns()),
                "phase": phase, "reason": reason, "epoch": self.epoch,
                "source": self.source if self.source in LFTP_STATUS_SOURCES else "unknown",
                "owner_accepted_ns": str(receipt.accepted_ns) if receipt is not None else None,
                "submitted_ns": _stamp(timing.get("submitted_ns")), "callback_ns": _stamp(timing.get("callback_ns")),
                "pending": pending is not None, "latest": receipt is not None and receipt is state.latest,
                "retry": state.retry_active, "placement_due": owner.placement_turn_due,
                "due_ms": int((state.next_poll_at - now).total_seconds() * 1000) if state.next_poll_at else None,
                "eligible": eligible, "skipped": self.skips.copy(), "evidence": evidence,
            })
        except Exception:
            pass

    def projection(self, builder, row, prior, shown):
        """Sample equality only after the actual projection guard refused the reading."""
        if self.generation is None:
            return
        try:
            key = row.file_id
            recent = builder._ModelBuilder__transfer_retention.recent.get(key)
            stage = builder.get_active_source_root(key) or builder.get_local_source_root(key)
            self.record("observe", "projection", evidence={
                "structural_block": key in builder._ModelBuilder__invalidations.structural_blocked_active,
                "has_recent": recent is not None,
                "recent_matches_prior": None if recent is None else recent.measurement == prior.total_transfer_state,
                "recent_matches_shown": None if recent is None else recent.size_local == shown.transferred_size,
                "prior_matches_shown": prior.total_transfer_state.size_local == shown.transferred_size,
                "prior_job": row.id == prior.id and row.type == prior.type,
                "prior_paths": prior.local_path == row.local_path and prior.remote_path == row.remote_path,
                "has_stage": stage is not None, "sidecar": None if stage is None else bool(stage.status_sidecar_ready),
                "coverage": None if stage is None else stage.status_sidecar_coverage is not None,
                "has_counter": type(row.total_transfer_state.size_local) is int,
                "positive": type(row.total_transfer_state.size_local) is int and row.total_transfer_state.size_local > 0,
            })
        except Exception:
            self.record("observe", "projection")
