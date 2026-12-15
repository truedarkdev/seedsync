"""Join bounded LFTP status observations to an already published scan."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import chain, islice
from typing import AbstractSet, Mapping, Sequence

from common.breadcrumb_trace import opaque_trace_correlation
from common.root_progress_trace import root_progress_tracer
from model import ModelFile

from ..lftp_status_intake import LFTP_STATUS_SOURCES
from .authority_trace import matching_scan_publication, record_scan_join


_PREFIX = 2
_UNKNOWN_ID = "u" * 16
_UNKNOWN_JOB = "u" * 25


def _job_token(status: object) -> str:
    job = getattr(status, "job_correlation", None)
    if type(job) is str and job.startswith("lftp-job:") and len(job) == 25 and \
            all(character in "0123456789abcdef" for character in job[9:]):
        return job
    return _UNKNOWN_JOB


def _size_code(value: object) -> str:
    if type(value) is not int or value < 0:
        return "u"
    return "z" if value == 0 else "p"


def _presence(local: bool, remote: bool) -> str:
    return ("p" if local else "a") + ("p" if remote else "a")


@dataclass
class _StatusRow:
    origin: str
    file_id: str | None = None
    name: str | None = None
    pair_id: str | None = None
    rid: str = _UNKNOWN_ID
    pair: str = _UNKNOWN_ID
    job: str = _UNKNOWN_JOB
    mem: str = "uuu"
    src: str = "uu"
    mid: str = _UNKNOWN_ID
    name_rel: str = "u"
    msrc: str = "uu"
    rel: str = "u"
    join: str = "u"
    sz: str = "uuu"

    def observe_status(self, status, raw_counts, active_ids, malformed_ids, consumed):
        name, pair_id, file_id = (getattr(status, key, None) for key in ("name", "path_pair_id", "file_id"))
        if (isinstance(name, str) and name and (pair_id is None or isinstance(pair_id, str))
                and type(file_id) is str and file_id == ModelFile.build_file_id(name, pair_id)):
            rid = opaque_trace_correlation("status-root|" + file_id)
            pair = opaque_trace_correlation("status-pair|" + (pair_id or "none"))
            self.file_id, self.name, self.pair_id = file_id, name, pair_id
            self.rid, self.pair = rid, pair
        self.job = _job_token(status)
        if self.file_id is None:
            return

        duplicates = raw_counts.get(file_id) if isinstance(raw_counts, Mapping) else None
        duplicate_code = "u"
        if type(duplicates) is int and duplicates > 0:
            duplicate_code = "s" if duplicates == 1 else "d"
        filtered_code = "u"
        if isinstance(active_ids, (set, frozenset)) and isinstance(malformed_ids, (set, frozenset)):
            filtered_code = "a" if file_id not in active_ids else "f" if file_id in malformed_ids else "p"
        consumed_code = "u"
        if callable(consumed):
            consumed_row = consumed(file_id)
            consumed_job = _job_token(consumed_row)
            if consumed_row is None:
                consumed_code = "a"
            elif self.job != _UNKNOWN_JOB and consumed_job != _UNKNOWN_JOB:
                consumed_code = "p" if consumed_job == self.job else "o"
        self.mem = filtered_code + consumed_code + duplicate_code

    def read_model(self, local_reader, remote_reader, model_reader):
        """Read source and model presence inside the publication lock."""
        file_id, name = self.file_id, self.name
        if file_id is None or name is None or "/" in name or "\\" in name:
            return None, None
        local = local_reader(file_id)
        remote = remote_reader(file_id)
        self.src = _presence(local is not None, remote is not None)
        model_file = model_reader(file_id)
        fallback_id = ModelFile.build_file_id(file_id, self.pair_id) if self.src == "aa" else None
        if model_file is None and fallback_id is not None and fallback_id != file_id:
            model_file = model_reader(fallback_id)
        if model_file is None:
            self.rel = "m"
        return model_file, fallback_id

    def observe_model(self, model_file, model_id, model_name, fallback_id):
        self.sz = "".join(_size_code(getattr(model_file, key, None)) for key in (
            "remote_size", "local_size", "display_size_total",
        ))
        self.mid = opaque_trace_correlation("published-root|" + model_id)
        self.name_rel = "s" if self.name == model_name else "d"
        local = getattr(model_file, "local_present", None)
        remote = getattr(model_file, "remote_present", None)
        if type(local) is bool and type(remote) is bool:
            self.msrc = _presence(local, remote)
            self.join = "a" if self.src == self.msrc else "d"
        self.rel = "s" if model_id == self.file_id else "f" if model_id == fallback_id else "d"


def _published_status_rows(controller, authority, builder, rows):
    """Keep immutable model snapshots and release the lock before tracing."""
    local_reader = getattr(builder, "get_local_source_root", None)
    remote_reader = getattr(builder, "get_remote_source_root", None)
    published = []
    epoch = None
    if not (rows and callable(local_reader) and callable(remote_reader)):
        return published, epoch
    try:
        with matching_scan_publication(controller, authority, require_publication_id=True) as model:
            model_reader = getattr(model, "published_file", None)
            if callable(model_reader):
                for row in rows:
                    try:
                        model_file, fallback_id = row.read_model(local_reader, remote_reader, model_reader)
                        if model_file is not None:
                            published.append((row, model_file, fallback_id))
                    except Exception:
                        continue
                if published:
                    epoch = getattr(controller, "_Controller__progress_publication_epoch", None)
    except Exception:
        pass
    return published, epoch


def _count(rows: object) -> int | None:
    return len(rows) if isinstance(rows, (list, tuple)) else None


def _prefix(rows: object, origin: str):
    if isinstance(rows, (list, tuple)):
        for row in islice(rows, _PREFIX):
            yield row, origin


@dataclass(frozen=True)
class StatusPublication:
    """Borrow one update's status evidence until synchronous observation returns."""

    raw_statuses: Sequence[object] | None
    filtered_statuses: Sequence[object] | None
    consumed_statuses: Sequence[object] | None
    raw_status_id_counts: Mapping[str, int] | None = None
    active_status_file_ids: AbstractSet[str] | None = None
    malformed_status_file_ids: AbstractSet[str] | None = None
    status_source: str | None = None
    status_fresh: bool | None = None
    status_healthy: bool | None = None
    poll_correlation: str | None = None

    def record(self, emitter, controller, authority: Mapping[str, object], builder) -> None:
        """Observe two raw and two consumed rows from a settled publication."""
        if self.raw_statuses is None and self.filtered_statuses is None and self.consumed_statuses is None:
            return
        raw_count, filtered_count, consumed_count = map(
            _count, (self.raw_statuses, self.filtered_statuses, self.consumed_statuses),
        )
        omitted = (
            max(0, raw_count - _PREFIX) + max(0, consumed_count - _PREFIX)
            if raw_count is not None and consumed_count is not None else None
        )
        consumed_reader = getattr(builder, "get_lftp_status", None)
        rows = []
        for status, origin in chain(_prefix(self.raw_statuses, "r"), _prefix(self.consumed_statuses, "c")):
            row = _StatusRow(origin)
            try:
                row.observe_status(
                    status, self.raw_status_id_counts, self.active_status_file_ids, self.malformed_status_file_ids, consumed_reader,
                )
            except Exception:
                pass
            rows.append(row)

        publication_id = authority.get("publication_id")
        expected_version = authority.get("model_version")
        published, epoch = _published_status_rows(controller, authority, builder, rows)
        tracer = None
        if published:
            try:
                context = getattr(controller, "_Controller__context", None)
                tracer = root_progress_tracer(getattr(context, "breadcrumb_trace", None))
            except Exception:
                pass
        for row, model_file, fallback_id in published:
            try:
                model_id = getattr(model_file, "file_id", None)
                model_name = getattr(model_file, "name", None)
                if not isinstance(model_id, str) or not isinstance(model_name, str):
                    continue
                if tracer is not None:
                    try:
                        tracer.record_numeric(opaque_trace_correlation(model_id), "publication", {
                            "selected_bytes": model_file.transferred_size,
                            "local_bytes": model_file.local_size, "remote_bytes": model_file.remote_size,
                            "model_version": expected_version, "poll_correlation": self.poll_correlation,
                            "status_source": self.status_source, "status_fresh": self.status_fresh,
                            "status_healthy": self.status_healthy, "epoch": epoch,
                        })
                    except Exception:
                        pass
                row.observe_model(model_file, model_id, model_name, fallback_id)
            except Exception:
                continue

        safe_source = (
            self.status_source if isinstance(self.status_source, str) and self.status_source in LFTP_STATUS_SOURCES
            else "unknown"
        )
        correlation = opaque_trace_correlation(f"scan-status-publication|{publication_id}|{expected_version}")
        # Keep the original column order and widths for the bounded collector.
        columns = ("origin", "sz", "job", "rid", "pair", "mem", "src", "mid", "name_rel", "msrc", "rel", "join")
        record_scan_join(emitter, "scan_status_publication_join", {
            "schema": "scan_status_publication_join.v2",
            "pub": publication_id if type(publication_id) is int else None,
            "ver": expected_version if type(expected_version) is int else None,
            "raw": raw_count, "flt": filtered_count,
            "con": consumed_count, "rows": len(rows),
            "omitted": omitted, "sel": "raw_prefix_2_consumed_prefix_2",
            "poll": safe_source,
            "fresh": self.status_fresh if type(self.status_fresh) is bool else None,
            "health": self.status_healthy if type(self.status_healthy) is bool else None,
            **{column: "".join(getattr(row, column) for row in rows) for column in columns},
        }, correlation)
