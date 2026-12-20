"""Report folder counter precision without retaining job paths or changing measurements."""

from __future__ import annotations

from time import monotonic

from common.breadcrumb_trace import breadcrumb_effectively_enabled, safe_lftp_poll_correlation

from .job_status import LftpJobStatus


_CATEGORY = "transfer.lftp.mirror"


class MirrorTrace:
    """One bounded summary per shape change, with occasional samples while steady."""

    def __init__(self) -> None:
        self._last: dict[int, tuple[tuple[object, ...], float]] = {}

    def record(
            self, trace: object, poll: str | None, row: LftpJobStatus, projected: LftpJobStatus,
            reason: str, prior_carried: int | None, carried: int,
    ) -> None:
        try:
            if row.type is not row.Type.MIRROR or row.state is not row.State.RUNNING or \
                    not breadcrumb_effectively_enabled(trace, _CATEGORY, "info", strict=True):
                return
            active = row.get_active_file_transfer_states()
            received = [v.size_local for _, v in active if v.size_local is not None and
                        v.size_remote is not None and 0 <= v.size_local <= v.size_remote]
            raw = row.total_transfer_state
            measured = sum(received)
            value = projected.total_transfer_state.size_local
            precise = value is not None and row.received_minimum is not None and value > row.received_minimum
            shape = (reason, len(active), len(received), carried, precise)
            now = monotonic()
            last = self._last.get(row.id)
            if last is not None and last[0] == shape and now - last[1] < 2:
                return
            getattr(trace, "record")(
                "lftp", "mirror_measurement", {
                    "reason": reason, "reported_bytes": raw.size_local, "reported_total": raw.size_remote,
                    "lower_bound": row.received_minimum, "reported_percent": raw.percent_local,
                    "child_count": len(active), "exact_count": len(received), "child_bytes": measured,
                    "prior_carried": prior_carried,
                    "carried_bytes": carried, "observed_bytes": value, "more_precise": precise,
                },
                stage="status", event_type="diagnostic", category=_CATEGORY, level="info",
                corr_id=row.job_correlation, flow_id=safe_lftp_poll_correlation(poll), trace_scope="flow",
            )
            if len(self._last) >= 64 and row.id not in self._last:
                del self._last[next(iter(self._last))]
            self._last[row.id] = shape, now
        except Exception:
            # Even a failing optional collector cannot affect transfer state.
            pass
