#!/usr/bin/env python3
"""Default-off, root-only passive model/spool capture entrypoint."""
from __future__ import annotations

from dataclasses import dataclass, replace
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import stat
import sys
import threading
import time
from typing import Callable, Mapping
from urllib.parse import quote, urlsplit, urlunsplit
import urllib.request

_HERE = Path(__file__).resolve().parent
SCHEMA = "incoming-recovery-passive-capture.v2"
SUPPORTED_PYTHON = (3, 12)
DEFAULT_API_BASE = "http://127.0.0.1:8800"
PASSIVE_WINDOW_SECONDS = 120.0
OWNER_WINDOW_SECONDS = 660.0
OWNER_READY_WAIT_SECONDS = 35.0
OWNER_SETTLE_SECONDS = 6.0
OWNER_READY_AGE_MS = 5_000
OWNER_FINAL_AGE_MS = 35_000
OWNER_MAX_BLOCKS = 4
OWNER_MAX_CONTROL_BYTES = 2 * 1024 * 1024
OWNER_TERMINAL_RESERVE_BYTES = 8192
POLL_CADENCE_SECONDS = 1.0
LEAF_GET_TIMEOUT_SECONDS = 5.0
MAX_GET_BYTES = 1024 * 1024
OWNER_CUSTODY_SCHEMA = "owner-window-custody.v1"


class CaptureError(RuntimeError):
    pass


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError("maintained performance helper is unavailable")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_observer = _load("incoming_recovery_observer", _HERE / "incoming_recovery_observer.py")
sys.modules["incoming_recovery_observer"] = _observer
_spool = _load("breadcrumb_spool_capture_passive", _HERE / "breadcrumb_spool_capture.py")
JsonArtifactSink = _observer.JsonArtifactSink
BreadcrumbSpoolCapture = _spool.BreadcrumbSpoolCapture
ObserverCaptureError = _observer.ObserverCaptureError


def _text(value: object, limit: int = 256) -> str | None:
    if not isinstance(value, str) or not value or len(value) > limit:
        return None
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        return None
    return value


def _digest(value: object) -> str:
    if isinstance(value, bytes):
        data = value
    else:
        data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(data).hexdigest()[:16]


def _wire(value: Mapping[str, object]) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def _regular(path: Path) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise CaptureError("protected path is unavailable") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise CaptureError("protected path is not a regular file")


def _private(path: Path) -> None:
    if os.name != "nt" and stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise CaptureError("protected path permissions are too broad")


def _file_identity(info: os.stat_result) -> tuple:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_nlink, info.st_mtime_ns, info.st_ctime_ns)


def _read_private_snapshot(path: Path, limit: int) -> tuple[bytes, tuple]:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as handle:
        before = os.fstat(handle.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o077 or before.st_nlink != 1
                or not 0 < before.st_size <= limit):
            raise CaptureError("frozen owner file identity or bound is invalid")
        data = handle.read(limit + 1)
        identity = _file_identity(before)
        if len(data) != before.st_size or identity != _file_identity(os.fstat(handle.fileno())):
            raise CaptureError("frozen owner file changed while reading")
    return data, identity


def _base_url(value: object) -> str:
    value = DEFAULT_API_BASE if value is None else value
    if not isinstance(value, str):
        raise CaptureError("api base is invalid")
    parsed = urlsplit(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.query or parsed.fragment:
        raise CaptureError("api base is invalid")
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path.rstrip("/"), "", ""))


@dataclass(frozen=True)
class OwnerBinding:
    pair_id: str
    pair_name: str
    root_id: str
    root_name: str
    owner_ref: str
    process_ref: str

    def selection(self, base: Config) -> Config:
        return replace(base, pair_id=self.pair_id, pair_name=self.pair_name, root_id=self.root_id,
                       root_name=self.root_name, leaf_id=self.root_id, leaf_name=self.root_name)


@dataclass(frozen=True)
class OwnerCustody:
    admission_ref: str
    writer_session_sha256: str

    @classmethod
    def from_mapping(cls, value: object) -> "OwnerCustody":
        if not isinstance(value, Mapping) or value.keys() != {"admission_ref", "writer_session_sha256"}:
            raise CaptureError("protected owner custody identity is invalid")
        parts = (value["admission_ref"], value["writer_session_sha256"])
        if not all(isinstance(part, str) and len(part) == width and re.fullmatch(r"[0-9a-f]+", part)
                   for part, width in zip(parts, (32, 64))):
            raise CaptureError("protected owner custody identity is invalid")
        return cls(*parts)


@dataclass(frozen=True)
class OwnerWindowConfig:
    directory: Path
    bindings: tuple[OwnerBinding, ...]
    custody: OwnerCustody | None = None

    @classmethod
    def from_mapping(cls, value: object) -> "OwnerWindowConfig":
        if not isinstance(value, Mapping) or value.get("mode") != "owner-window.v1":
            raise CaptureError("owner window mode is invalid")
        directory = value.get("block_directory")
        if not isinstance(directory, str) or not os.path.isabs(directory):
            raise CaptureError("owner window block path is invalid")
        supplied = value.get("bindings")
        if not isinstance(supplied, list) or not 1 <= len(supplied) <= 2:
            raise CaptureError("owner window requires one or two selected roots")
        bindings = []
        for binding in supplied:
            if not isinstance(binding, Mapping):
                raise CaptureError("owner binding is invalid")
            labels = [binding.get(key) for key in ("pair_id", "pair_name", "root_id", "root_name")]
            refs = [binding.get(key) for key in ("owner_ref", "process_ref")]
            if not all(_text(label) for label in labels) or not all(
                isinstance(ref, str) and re.fullmatch(r"[0-9a-f]{16}", ref) for ref in refs
            ):
                raise CaptureError("owner binding is incomplete")
            bindings.append(OwnerBinding(*labels, *refs))
        lineage = {(b.pair_id, b.root_id) for b in bindings}
        if (len(lineage) != len(bindings) or len({b.owner_ref for b in bindings}) != len(bindings)
                or len({b.process_ref for b in bindings}) != 1):
            raise CaptureError("owner bindings are not distinct roots in one process")
        custody = OwnerCustody.from_mapping(value["custody"]) if "custody" in value else None
        return cls(Path(directory), tuple(bindings), custody)


@dataclass(frozen=True)
class Config:
    pair_id: str
    pair_name: str
    root_id: str
    root_name: str
    leaf_id: str
    leaf_name: str
    key_path: Path
    spool_path: Path
    artifact_path: Path
    physical_path: Path | None = None
    api_base_url: str = DEFAULT_API_BASE
    max_poll_bytes: int = 256 * 1024
    poll_millis: int = 250
    max_records: int = 2048
    max_output_bytes: int = 2 * 1024 * 1024
    config_digest: str | None = None
    config_source: Path | None = None
    owner_window: OwnerWindowConfig | None = None
    config_sha256: str | None = None

    @classmethod
    def from_mapping(cls, value: object, *, verify_only: bool = False) -> "Config":
        if not isinstance(value, Mapping) or not isinstance(value.get("selector"), Mapping):
            raise CaptureError("selector config is required")
        selector = value["selector"]
        pair = selector.get("pair") if isinstance(selector.get("pair"), Mapping) else selector
        root = selector.get("root") if isinstance(selector.get("root"), Mapping) else selector
        fields = (pair.get("id"), pair.get("name"), root.get("id"), root.get("name"), selector.get("leaf_id"), selector.get("leaf_name"))
        if not all(_text(item) for item in fields):
            raise CaptureError("exact selector identity is required")
        if root["id"] == selector["leaf_id"] and root["name"] != selector["leaf_name"]:
            raise CaptureError("root file selector names must match")
        paths: dict[str, Path] = {}
        for name in ("key_path", "spool_path", "artifact_path"):
            raw = value.get(name)
            if not isinstance(raw, str) or not os.path.isabs(raw):
                raise CaptureError("protected path is invalid")
            path = Path(raw)
            if (not verify_only or name == "artifact_path") and path.parent.is_symlink():
                raise CaptureError("protected path parent is a symlink")
            paths[name] = path
        if not verify_only:
            _regular(paths["key_path"])
            _private(paths["key_path"])
        physical = value.get("physical_path")
        physical_path = None
        if physical is not None:
            if not isinstance(physical, str) or not os.path.isabs(physical):
                raise CaptureError("physical path is invalid")
            physical_path = Path(physical)
        max_bytes = value.get("max_poll_bytes", 256 * 1024)
        poll_millis = value.get("poll_millis", 250)
        max_records = value.get("max_records", 2048)
        owner = OwnerWindowConfig.from_mapping(value["owner_window"]) if "owner_window" in value else None
        max_output = value.get("max_output_bytes", (4 if owner is not None else 2) * 1024 * 1024)
        if type(max_bytes) is not int or not 1 <= max_bytes <= 1024 * 1024:
            raise CaptureError("poll byte bound is invalid")
        if type(poll_millis) is not int or not 1 <= poll_millis <= 2000:
            raise CaptureError("poll time bound is invalid")
        if type(max_records) is not int or not 4 <= max_records <= 4096:
            raise CaptureError("record bound is invalid")
        if type(max_output) is not int or not 1024 <= max_output <= 4 * 1024 * 1024:
            raise CaptureError("artifact bound is invalid")
        if owner is not None and (root["id"] != selector["leaf_id"] or not any(
            (b.pair_id, b.pair_name, b.root_id, b.root_name) == tuple(fields[:4]) for b in owner.bindings
        )):
            raise CaptureError("owner window selector is not a bound root")
        return cls(
            pair["id"], pair["name"], root["id"], root["name"], selector["leaf_id"], selector["leaf_name"],
            paths["key_path"], paths["spool_path"], paths["artifact_path"], physical_path,
            _base_url(value.get("api_base_url")), max_bytes, poll_millis, max_records, max_output,
            owner_window=owner,
        )

    @classmethod
    def from_path(cls, path: str | os.PathLike[str], *, verify_only: bool = False) -> "Config":
        config_path = Path(path)
        _regular(config_path)
        _private(config_path)
        if config_path.parent.is_symlink():
            raise CaptureError("protected config parent is a symlink")
        try:
            raw = _read_private_snapshot(config_path, 65536)[0] if verify_only else config_path.read_bytes()
            config = cls.from_mapping(json.loads(raw.decode("utf-8")), verify_only=verify_only)
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise CaptureError("protected config cannot be read") from exc
        return replace(config, config_digest=_digest(raw), config_source=config_path,
                       config_sha256=hashlib.sha256(raw).hexdigest())

    @property
    def selector_hash(self) -> str:
        return _digest({
            "pair_id": self.pair_id, "pair_name": self.pair_name,
            "root_id": self.root_id, "root_name": self.root_name,
        })

    @property
    def leaf_hash(self) -> str:
        # This intentionally excludes all mutable model fields, including state
        # and wire model_version.
        return _digest({
            "pair_id": self.pair_id, "root_id": self.root_id,
            "leaf_id": self.leaf_id, "leaf_name": self.leaf_name,
        })


def _leaf_path(config: Config) -> str:
    if config.root_id == config.leaf_id:
        return "/server/model/v1/pairs/{}/roots?limit=200".format(
            quote(config.pair_id, safe=""),
        )
    return "/server/model/v1/pairs/{}/children?parent_file_id={}&limit=200".format(
        quote(config.pair_id, safe=""), quote(config.root_id, safe=""),
    )


def _wire_model_version(payload: object) -> int | None:
    if isinstance(payload, Mapping):
        value = payload.get("model_version")
        if type(value) is int and 0 <= value <= 2**31 - 1:
            return value
    return None


def _leaf_receipt(config: Config, payload: object) -> tuple[Mapping[str, object], int | None, Mapping[str, object]]:
    if not isinstance(payload, Mapping) or payload.get("path_pair_id") != config.pair_id:
        raise CaptureError("leaf page scope is invalid")
    records = payload.get("records")
    if not isinstance(records, list) or not 1 <= len(records) <= 200:
        raise CaptureError("leaf page shape is invalid")
    matches = [record for record in records if isinstance(record, Mapping) and record.get("file_id") == config.leaf_id and record.get("name") == config.leaf_name]
    if len(matches) != 1:
        raise CaptureError("selected leaf receipt is invalid")
    record = matches[0]
    if record.get("path_pair_id") != config.pair_id:
        raise CaptureError("selected target scope is invalid")
    if config.root_id == config.leaf_id and record.get("is_dir") is True:
        child_count = record.get("child_count")
        if type(child_count) is not int or child_count < 0 or record.get("has_children") is not (child_count > 0) or record.get("children") not in ([], None):
            raise CaptureError("selected root shape is invalid")
    elif record.get("is_dir") is not False or record.get("has_children") is not False or record.get("children") not in ([], None):
        raise CaptureError("selected target shape is invalid")
    return {"selector_hash": config.selector_hash, "leaf_hash": config.leaf_hash}, _wire_model_version(payload), record


class _OwnerWindowSink(JsonArtifactSink):
    def __init__(self, path: Path, *, custody: bool = False):
        _private(path.parent)
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        if custody:
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        super().__init__(path)
        self.charged = 0
        self._budget_lock = threading.Lock()
        self._control_digest = hashlib.sha256() if custody else None

    def persist(self, artifact: Mapping[str, object]) -> None:
        capture = artifact.get("capture")
        terminal = artifact.get("event") == "terminal" or (
            isinstance(capture, Mapping) and capture.get("state") in {"stopped", "loss"}
        )
        limit = OWNER_MAX_CONTROL_BYTES - (0 if terminal else OWNER_TERMINAL_RESERVE_BYTES)
        with self._budget_lock:
            if self._control_digest is not None and "custody" in artifact:
                artifact = {**artifact, "custody": {**artifact["custody"],
                                                   "control_sha256": self._control_digest.hexdigest()}}
            encoded = _wire(_observer._sanitize_artifact(artifact))
            size = len(encoded)
            if self.charged + size > limit:
                raise CaptureError("owner window control output limit exhausted")
            super().persist(artifact)
            self.charged += size
            if self._control_digest is not None:
                self._control_digest.update(encoded)


class _OwnerWindowProof:
    def __init__(self, mode: OwnerWindowConfig, reader: BreadcrumbSpoolCapture, armed_utc_ms: int):
        assert reader._block_fd is not None
        self.fd = os.dup(reader._block_fd)
        self.bindings = {binding.owner_ref: binding for binding in mode.bindings}
        self.reader = reader
        self.armed_utc_ms = armed_utc_ms
        self.capture_ref = reader._block_capture_ref
        self.session = reader.projection()["session_hash"]
        self.committed = 0
        self.digest: str | None = None
        self.last_input: tuple[str, str] | None = None
        self.last_end = 0
        self.previous_inputs: set[tuple[str, str]] = set()
        self.latest: dict[str, Mapping[str, object]] = {}
        self.terminal_millis: dict[str, int] = {}
        self._custody_base: dict[str, object] | None = None
        self._custody_sink: _OwnerWindowSink | None = None

    def bind_custody(self, config: Config, sink: _OwnerWindowSink) -> None:
        custody = config.owner_window.custody
        session = hashlib.sha256(self.reader._session.encode("utf-8")).hexdigest()
        if (custody is None or session != custody.writer_session_sha256 or config.config_sha256 is None
                or not config.config_source or self._custody_base is not None):
            raise CaptureError("protected owner custody session does not match the arm")
        self._custody_base = {"schema": OWNER_CUSTODY_SCHEMA, "admission_ref": custody.admission_ref,
                              "capture_ref": self.capture_ref, "writer_session_sha256": session,
                              "config_sha256": config.config_sha256}
        self._custody_sink = sink
        source = self.reader._files[self.reader._active_key]
        sink.persist({"schema": SCHEMA, "event": "owner_window_custody_arm", "phase": "capture", "outcome": "success",
                      "custody": {**self._custody_base, "index": 0, "device": str(source.dev),
                                  "inode": str(source.ino), "cursor": source.committed_cursor}})

    def custody_checkpoint(self) -> dict[str, object]:
        if self._custody_base is None:
            return {}
        assert self.last_input is not None and self.digest is not None and self.committed > 0
        return {"custody": {**self._custody_base, "index": self.committed, "block_sha256": self.digest,
                            "device": self.last_input[0], "inode": self.last_input[1], "cursor": self.last_end}}

    def close(self) -> None:
        os.close(self.fd)

    def _selected(self, row: Mapping[str, object]) -> tuple[str, Mapping[str, object]] | None:
        meta = row.get("capture", {})
        projection = meta.get("projection", {})
        evidence = projection.get("active_owner_progress", {})
        if not evidence:
            return None
        owner_ref = evidence.get("owner_digest")
        binding = self.bindings.get(owner_ref)
        if binding is None or evidence.get("process_ref") != binding.process_ref or meta.get("session_hash") != self.session:
            raise CaptureError("selected owner source identity changed")
        status = evidence.get("status", {})
        if any(status.get(key) != "0" for key in ("owners_omitted", "retiring_omitted", "status_rows_omitted")) or (
            evidence.get("producer_rejected") != "0"
        ):
            raise CaptureError("selected owner reports producer omission")
        created = meta.get("created_ms")
        version = evidence.get("collector_version")
        if (type(created) is not int or created < self.armed_utc_ms
                or not isinstance(version, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", version)):
            return None
        return owner_ref, meta

    @staticmethod
    def _owner_evidence(meta: Mapping[str, object]) -> Mapping[str, object]:
        return meta["projection"]["active_owner_progress"]

    def _read_block(self, index: int) -> tuple[bytes, Mapping[str, object]]:
        name = f"{self.capture_ref}-{index:04d}.json"
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.fd)
        with os.fdopen(fd, "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_mode & 0o077:
                raise CaptureError("committed owner block identity is invalid")
            raw = handle.read(self.reader.max_output_bytes + 1)
            if not raw.endswith(b"\n") or len(raw) != info.st_size or len(raw) > self.reader.max_output_bytes:
                raise CaptureError("committed owner block size is invalid")
        return raw, json.loads(raw)

    def _block_endpoint(self, block: Mapping[str, object], records: list) -> tuple[set, tuple[str, str], int]:
        if block.get("schema") == "breadcrumb-spool-block.v1" and "ranges" not in block:
            ranges = [{key: block.get(key) for key in ("device", "inode", "start", "end")}]
            ranges[0]["count"] = len(records)
        elif block.get("schema") == "breadcrumb-spool-block.v2" and not any(
            key in block for key in ("device", "inode", "start", "end")
        ):
            ranges = block.get("ranges")
            if not isinstance(ranges, list) or len(ranges) != 2:
                raise CaptureError("committed owner block ranges are invalid")
        else:
            raise CaptureError("committed owner block schema is invalid")
        seen = self.previous_inputs.copy()
        current = self.last_input
        end = self.last_end
        offset = 0
        for index, span in enumerate(ranges):
            if not isinstance(span, Mapping) or span.keys() != {"device", "inode", "start", "end", "count"}:
                raise CaptureError("committed owner block range is invalid")
            identity = (span.get("device"), span.get("inode"))
            if not all(isinstance(part, str) and re.fullmatch(r"[0-9]{1,20}", part) for part in identity):
                raise CaptureError("committed owner block input identity is invalid")
            start, finish, count = span.get("start"), span.get("end"), span.get("count")
            if (type(start) is not int or type(finish) is not int or not 0 <= start < finish <= 2**63 - 1
                    or type(count) is not int or not 0 < count <= len(records) - offset):
                raise CaptureError("committed owner block range bounds are invalid")
            if identity == current:
                if index or start != end:
                    raise CaptureError("committed owner block input is discontinuous")
            elif current is not None and (identity in seen or start != 0):
                raise CaptureError("committed owner block successor is discontinuous")
            end = start
            for record in records[offset:offset + count]:
                meta = record.get("capture", {})
                row_end = meta.get("cursor_end")
                if (meta.get("session_hash") != self.session or meta.get("cursor_start") != end
                        or type(row_end) is not int or row_end <= end):
                    raise CaptureError("committed owner row offsets are discontinuous")
                end = row_end
            if end != finish:
                raise CaptureError("committed owner block endpoint is discontinuous")
            offset += count
            seen.add(identity)
            current = identity
        if offset != len(records):
            raise CaptureError("committed owner block ranges do not cover the records")
        return seen, current, end

    def verify_committed(self) -> None:
        projection = self.reader.projection()
        count = projection["committed_blocks"]
        acknowledgements = []
        for index in range(self.committed + 1, count + 1):
            raw, block = self._read_block(index)
            if (block.get("block") != index
                    or block.get("capture_ref") != self.capture_ref or block.get("session_hash") != self.session
                    or block.get("previous_sha256") != self.digest):
                raise CaptureError("committed owner block chain is invalid")
            records = block.get("records")
            if not isinstance(records, list) or not 1 <= len(records) <= self.reader.max_records:
                raise CaptureError("committed owner block records are invalid")
            endpoint = self._block_endpoint(block, records)
            for record in records:
                selected = self._selected(record)
                if selected is not None:
                    owner_ref, sample = selected
                    evidence = self._owner_evidence(sample)
                    publication = evidence["publication"]
                    if evidence["owner"] in {"terminal", "retention_expired"}:
                        moment = publication["monotonic_ms"]
                        # A missing producer clock cannot order this terminal record safely.
                        moment = int(moment) if moment is not None else 2**63
                        self.terminal_millis[owner_ref] = max(moment, self.terminal_millis.get(owner_ref, -1))
                        continue
                    if publication["job_match"] is not True:
                        continue
                    previous = self.latest.get(owner_ref)
                    if previous is None or sample["created_ms"] >= previous["created_ms"]:
                        self.latest[owner_ref] = sample
            self.previous_inputs, self.last_input, self.last_end = endpoint
            self.digest = hashlib.sha256(raw).hexdigest()
            self.committed = index
            if self._custody_sink is not None:
                acknowledgements.append(self.custody_checkpoint())
        if projection["committed_block_sha256"] != self.digest or projection["loss"]["count"] or projection["unsupported"]:
            raise CaptureError("owner window source or block loss")
        for acknowledgement in acknowledgements:
            self._custody_sink.persist({"schema": SCHEMA, "event": "owner_window_custody_block",
                                        "phase": "capture", "outcome": "success", **acknowledgement})

    def fresh(self, maximum_age: int, samples: Mapping[str, Mapping[str, object]] | None = None) -> bool:
        candidates = self.latest if samples is None else samples
        now = time.time_ns() // 1_000_000
        return all(ref in candidates and 0 <= now - candidates[ref]["created_ms"] <= maximum_age for ref in self.bindings)

    def fresh_active(self, maximum_age: int) -> bool:
        if not self.fresh(maximum_age):
            return False
        for ref, sample in self.latest.items():
            evidence = self._owner_evidence(sample)
            moment = evidence["publication"]["monotonic_ms"]
            if evidence["owner"] != "owner_active" or moment is None or int(moment) <= self.terminal_millis.get(ref, -1):
                return False
        return True

    def try_commit_ready(self) -> bool:
        self.verify_committed()
        pending = self.reader._pending_block
        if pending is not None and not self.fresh_active(OWNER_READY_AGE_MS):
            available = self.latest.copy()
            for encoded in pending.rows:
                selected = self._selected(json.loads(encoded))
                if selected is not None:
                    key, value = selected
                    evidence = self._owner_evidence(value)
                    if evidence["owner"] in {"terminal", "retention_expired"} or evidence["publication"]["job_match"] is not True:
                        continue
                    if key not in available or available[key]["created_ms"] <= value["created_ms"]:
                        available[key] = value
            if self.fresh(OWNER_READY_AGE_MS, available):
                self.reader._seal_block()
                self.verify_committed()
        return self.fresh_active(OWNER_READY_AGE_MS)

    def verify_stop(self, artifact: Path) -> Mapping[str, object]:
        if self._custody_sink is not None:
            wire, _ = _read_private_snapshot(artifact, OWNER_MAX_CONTROL_BYTES)
            if not wire.endswith(b"\n"):
                raise CaptureError("durable source stop record is not framed")
            last = json.loads(wire.splitlines()[-1]).get("capture", {})
        self.verify_committed()
        if self._custody_sink is None:
            last = json.loads(artifact.read_bytes().splitlines()[-1]).get("capture", {})
        if (last.get("state") != "stopped" or last.get("block_capture_ref") != self.capture_ref
                or last.get("session_hash") != self.session or last.get("committed_blocks") != self.committed
                or last.get("committed_block_sha256") != self.digest
                or any(last.get(key) != 0 for key in ("health_lost", "health_unknown", "health_unresolved"))
                or len(os.listdir(self.fd)) != self.committed):
            raise CaptureError("durable owner window stop did not bind the block set")
        return last


def _physical_receipt(config: Config, record: Mapping[str, object]) -> dict[str, object]:
    if config.physical_path is None:
        return {"outcome": "not_configured"}
    try:
        info = config.physical_path.lstat()
    except FileNotFoundError:
        return {"outcome": "absent"}
    except OSError:
        return {"outcome": "unavailable"}
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return {"outcome": "invalid"}
    size = int(info.st_size)
    expected = record.get("local_size", record.get("size"))
    match = type(expected) is int and expected >= 0 and size == expected
    return {"outcome": "initial_observed" if match else "mismatch", "size": size, "size_match": match}


def _model_snapshot(identity: Mapping[str, object], model_version: int | None, record: Mapping[str, object]) -> dict[str, object]:
    """Retain finite current leaf evidence needed to interpret cadence."""
    snapshot: dict[str, object] = {
        "schema": "incoming-recovery-model-snapshot.v1", "kind": "leaf",
        "leaf_hash": identity["leaf_hash"], "model_version": model_version,
        "state": record.get("state") if isinstance(record.get("state"), str) else "unknown",
    }
    for key in (
        "size", "local_size", "remote_size", "transferred_size", "display_size_total",
        "display_transferred_size", "download_progress", "downloading_speed", "eta",
    ):
        value = record.get(key)
        if type(value) is int and 0 <= value <= 2**63 - 1 and (key != "download_progress" or value <= 100):
            snapshot[key] = value
    for key in ("remote_present", "remote_has_transferable_content", "local_present", "complete_local_coverage", "final_move_succeeded", "explicitly_stopped"):
        value = record.get(key)
        if type(value) is bool:
            snapshot[key] = value
    return snapshot


def _visible_state(snapshot: Mapping[str, object]) -> str:
    """Mirror the Controller's bounded visible-state predicate for one record."""
    state = snapshot.get("state")
    if not isinstance(state, str):
        return "unknown"
    if snapshot.get("local_present") is True and snapshot.get("remote_has_transferable_content") is False:
        return "local_only"
    final_move = snapshot.get("final_move_succeeded") is True
    explicitly_stopped = snapshot.get("explicitly_stopped") is True
    if state in {"default", "downloaded"} and explicitly_stopped and not final_move:
        return "stopped"
    if state == "default":
        display_total = snapshot.get("display_size_total")
        display_transferred = snapshot.get("display_transferred_size")
        has_display_union = type(display_total) is int and type(display_transferred) is int
        complete_display = (
            has_display_union and display_total > 0 and display_transferred >= display_total
        )
        total = display_total if has_display_union else snapshot.get("remote_size")
        transferred = display_transferred if has_display_union else snapshot.get("transferred_size")
        complete_progress = (
            snapshot.get("complete_local_coverage") is True
            and (not has_display_union or complete_display)
            and snapshot.get("explicitly_stopped") is False
        )
        retained_progress = (
            snapshot.get("remote_has_transferable_content") is True
            and (total if type(total) is int else 0) > 0
            and (
                (transferred if type(transferred) is int else 0) > 0
                or (snapshot.get("download_progress") if type(snapshot.get("download_progress")) is int else 0) > 0
            )
        )
        if complete_progress:
            return "downloaded"
        if retained_progress:
            return "stopped"
    if state == "downloaded" and final_move:
        return "move_succeeded"
    return state


class Runner:
    def __init__(self, config: Config, *, opener: Callable[..., object] = urllib.request.urlopen):
        self.config = config
        self.opener = opener
        self.sink: JsonArtifactSink | None = None
        self._event_lock = threading.Lock()
        self._accept_events = True

    def _event(self, event: str, *, phase: str, outcome: str = "success", force: bool = False, **fields: object) -> None:
        if self.sink is None:
            return
        with self._event_lock:
            if not self._accept_events and not force:
                return
            self.sink.persist({"schema": SCHEMA, "event": event, "phase": phase, "outcome": outcome, **fields})

    @staticmethod
    def _platform_preflight() -> None:
        if not sys.platform.startswith("linux") or not hasattr(os, "geteuid") or os.geteuid() != 0:
            raise CaptureError("root-only Linux execution is required")
        if sys.version_info[:2] != SUPPORTED_PYTHON:
            raise CaptureError("supported runtime requires the deployed Python 3.12 series")

    def _assert_config_unchanged(self) -> None:
        if self.config.config_source is None or self.config.config_digest is None:
            return
        try:
            raw = self.config.config_source.read_bytes()
        except OSError as exc:
            raise CaptureError("protected config is unavailable") from exc
        if (self.config.owner_window and self.config.owner_window.custody and
                hashlib.sha256(raw).hexdigest() != self.config.config_sha256) or _digest(raw) != self.config.config_digest:
            raise CaptureError("protected config changed")

    def _get(self, path: str, *, selection: Config | None = None) -> tuple[Mapping[str, object], int | None, int]:
        target_config = self.config if selection is None else selection
        mode = self.config.owner_window
        if target_config != self.config and (mode is None or not any(
            binding.selection(self.config) == target_config for binding in mode.bindings
        )):
            raise CaptureError("GET selector is not allowlisted")
        if path != _leaf_path(target_config):
            raise CaptureError("GET route is not allowlisted")
        selector_hash, leaf_hash = target_config.selector_hash, target_config.leaf_hash
        invocation_utc = time.time_ns() // 1_000_000
        invocation_mono = time.monotonic_ns() // 1_000_000
        self._event(
            "model_get_invoked", phase="model_poll", timeout_seconds=LEAF_GET_TIMEOUT_SECONDS,
            invocation_utc_ms=invocation_utc, invocation_monotonic_ms=invocation_mono,
            selector_hash=selector_hash, leaf_hash=leaf_hash,
        )
        response_utc: int | None = None
        response_mono: int | None = None
        try:
            key = self.config.key_path.read_text(encoding="utf-8").strip()
            if not key:
                raise CaptureError("protected credential is empty")
            base = urlsplit(self.config.api_base_url)
            target = urlunsplit((base.scheme, base.netloc, base.path.rstrip("/") + path, "", ""))
            request = urllib.request.Request(target, method="GET", headers={"Authorization": "Bearer " + key})
            with self.opener(request, timeout=LEAF_GET_TIMEOUT_SECONDS) as response:
                status = getattr(response, "status", None)
                body = response.read(MAX_GET_BYTES + 1)
                response_utc = time.time_ns() // 1_000_000
                response_mono = time.monotonic_ns() // 1_000_000
                if not isinstance(body, (bytes, bytearray)) or len(body) > MAX_GET_BYTES:
                    raise CaptureError("model response is oversized")
                if type(status) is not int or not 200 <= status <= 299:
                    raise CaptureError("model response status is invalid")
                payload = json.loads(bytes(body).decode("utf-8"))
                if not isinstance(payload, Mapping):
                    raise CaptureError("model response shape is invalid")
            self._event(
                "model_get_response", phase="model_poll", response_utc_ms=response_utc,
                response_monotonic_ms=response_mono, status_code=status,
                selector_hash=selector_hash, leaf_hash=leaf_hash,
                model_version=_wire_model_version(payload),
            )
            return payload, _wire_model_version(payload), response_mono
        except BaseException as exc:
            if response_utc is None:
                response_utc = time.time_ns() // 1_000_000
                response_mono = time.monotonic_ns() // 1_000_000
            self._event(
                "model_get_failure", phase="model_poll", outcome="failure",
                response_utc_ms=response_utc, response_monotonic_ms=response_mono,
                error_type="timeout" if isinstance(exc, TimeoutError) else "transport_error",
                selector_hash=selector_hash, leaf_hash=leaf_hash,
            )
            raise

    def run(self) -> dict[str, object]:
        self._platform_preflight()
        self._assert_config_unchanged()
        mode = self.config.owner_window
        self.sink = (JsonArtifactSink(self.config.artifact_path) if mode is None else
                     _OwnerWindowSink(self.config.artifact_path, custody=mode.custody is not None))
        proof: _OwnerWindowProof | None = None
        proof_stop: Mapping[str, object] | None = None
        owner_ready = False
        capture_start_utc_ms: int | None = None
        capture_start_monotonic_ms: int | None = None
        reader: BreadcrumbSpoolCapture | None = None
        physical: dict[str, object] = {"outcome": "not_observed"}
        model_outcome = "not_observed"
        reader_outcome = "not_armed"
        terminal_written = False
        model_thread: threading.Thread | None = None
        model_result: list[tuple[Mapping[str, object], int | None, Mapping[str, object], int]] = []
        model_errors: list[str] = []
        target_observation: dict[str, object] = {
            "outcome": "unknown", "visible_state": "unknown",
            "explicitly_stopped": None,
            "first_sample_monotonic_ms": None, "last_sample_monotonic_ms": None,
            "expected_interval_ms": max(1, int(POLL_CADENCE_SECONDS * 1000)),
            "max_gap_ms": max(1, int((POLL_CADENCE_SECONDS + LEAF_GET_TIMEOUT_SECONDS) * 1000)),
            "max_observed_gap_ms": 0, "gap_count": 0,
            "last_error_type": None, "_last_terminal_state": None,
            "_completed_seen": False,
            "_previous_bytes": None,
        }

        def target_summary(*, final: bool = False) -> dict[str, object]:
            outcome = target_observation["outcome"]
            if outcome == "unknown" and target_observation["first_sample_monotonic_ms"] is None and target_observation["last_error_type"]:
                outcome = "selector_unknown" if target_observation["last_error_type"] == "selector_error" else "read_failure"
            elif final and outcome == "unknown":
                outcome = "deadline"
            return {
                "target_outcome": outcome,
                "target_visible_state": target_observation["visible_state"],
                "target_explicitly_stopped": target_observation["explicitly_stopped"],
                "target_first_sample_monotonic_ms": target_observation["first_sample_monotonic_ms"],
                "target_last_sample_monotonic_ms": target_observation["last_sample_monotonic_ms"],
                "target_expected_interval_ms": target_observation["expected_interval_ms"],
                "target_max_gap_ms": target_observation["max_gap_ms"],
                "target_max_observed_gap_ms": target_observation["max_observed_gap_ms"],
                "target_gap_count": target_observation["gap_count"],
            }

        def capture_summary() -> dict[str, object]:
            if proof_stop is not None:
                return dict(proof_stop)
            if reader is None:
                return {
                    "state": "loss", "reason": "unknown", "records": 0, "bytes_read": 0,
                    "unsupported": 0, "discarded": 0,
                    "budget": {
                        "max_bytes": self.config.max_poll_bytes, "max_millis": self.config.poll_millis,
                        "max_records": self.config.max_records, "max_output_bytes": self.config.max_output_bytes,
                        "bytes_read": 0, "elapsed_ms": 0,
                    },
                }
            projection = reader.projection()
            loss = projection["loss"]
            return {
                "state": "loss" if mode is not None or loss["count"] else "stopped",
                "reason": loss["reason"] or "unknown",
                "records": projection["records"], "bytes_read": projection["source_bytes"],
                "unsupported": projection["unsupported"], "discarded": projection["discarded"],
                "budget": projection["budget"], "health": projection["health"],
            }

        def terminal(outcome: str) -> None:
            nonlocal terminal_written
            if terminal_written:
                return
            self._accept_events = False
            self._event(
                "terminal", phase="finished", outcome=outcome, force=True,
                capture_start_utc_ms=capture_start_utc_ms,
                capture_start_monotonic_ms=capture_start_monotonic_ms,
                capture_end_utc_ms=time.time_ns() // 1_000_000,
                capture_end_monotonic_ms=time.monotonic_ns() // 1_000_000,
                physical_outcome=physical.get("outcome", "not_observed"),
                model_outcome=model_outcome, reader_outcome=reader_outcome,
                completion_proven=False, **target_summary(final=True), capture=capture_summary(),
                **(proof.custody_checkpoint() if outcome == "success" and proof is not None else {}),
            )
            terminal_written = True

        def consume_model() -> None:
            nonlocal model_thread, model_outcome
            if model_thread is None or model_thread.is_alive():
                return
            model_thread.join()
            if model_result:
                identity, model_version, record, response_monotonic_ms = model_result.pop(0)
                model_outcome = "observed"
                snapshot = _model_snapshot(identity, model_version, record)
                visible = _visible_state(snapshot)
                snapshot["visible_state"] = visible
                prior = target_observation["last_sample_monotonic_ms"]
                if type(prior) is int:
                    gap = max(0, response_monotonic_ms - prior)
                    target_observation["max_observed_gap_ms"] = max(target_observation["max_observed_gap_ms"], gap)
                    if gap > target_observation["max_gap_ms"]:
                        target_observation["gap_count"] += 1
                else:
                    target_observation["first_sample_monotonic_ms"] = response_monotonic_ms
                target_observation["last_sample_monotonic_ms"] = response_monotonic_ms
                target_observation["visible_state"] = visible
                target_observation["explicitly_stopped"] = snapshot.get("explicitly_stopped")
                bytes_now = snapshot.get("transferred_size")
                bytes_before = target_observation["_previous_bytes"]
                if visible in {"downloaded", "move_succeeded", "extracted"}:
                    target_observation["_completed_seen"] = True
                    target_observation["outcome"] = "completed"
                elif target_observation["_completed_seen"] and visible in {"default", "stopped", "deleted", "move_failed", "corrupt"}:
                    target_observation["outcome"] = "rollback"
                elif visible == "stopped" and snapshot.get("explicitly_stopped") is False and type(bytes_now) is int and type(bytes_before) is int and bytes_now < bytes_before:
                    target_observation["outcome"] = "rollback"
                elif visible == "stopped":
                    target_observation["outcome"] = "stopped"
                elif target_observation["outcome"] in {"stopped", "rollback"}:
                    target_observation["outcome"] = "unknown"
                target_observation["_previous_bytes"] = bytes_now if type(bytes_now) is int else bytes_before
                self._event(
                    "model_snapshot", phase="model_poll", selector_hash=identity["selector_hash"],
                    leaf_hash=identity["leaf_hash"], model_version=model_version,
                    response_monotonic_ms=response_monotonic_ms, model_snapshot=snapshot,
                )
                terminal_state = target_observation["outcome"]
                if terminal_state in {"completed", "stopped", "rollback"} and target_observation["_last_terminal_state"] != terminal_state:
                    self._event(
                        "target_terminal", phase="target_watch",
                        outcome="success" if terminal_state == "completed" else "failure",
                        **target_summary(),
                    )
                    target_observation["_last_terminal_state"] = terminal_state
            elif model_errors:
                model_outcome = "observed_with_loss" if model_outcome == "observed" else "loss"
                target_observation["last_error_type"] = model_errors[-1]
                target_observation["outcome"] = "selector_unknown" if model_errors[-1] == "selector_error" else "read_failure"
                model_errors.clear()
            model_thread = None

        def model_poll() -> None:
            try:
                payload, _model_version, response_monotonic_ms = self._get(_leaf_path(self.config))
            except BaseException as exc:
                model_errors.append("timeout" if isinstance(exc, TimeoutError) else "transport_error")
                return
            try:
                identity, version, record = _leaf_receipt(self.config, payload)
            except BaseException:
                model_errors.append("selector_error")
                return
            model_result.append((identity, version, record, response_monotonic_ms))

        def start_model() -> None:
            nonlocal model_thread
            if model_thread is not None:
                return
            model_result.clear()
            model_errors.clear()
            model_thread = threading.Thread(target=model_poll, name="incoming-model-poll", daemon=True)
            model_thread.start()

        def verify_bound_roots() -> dict[str, tuple[Mapping[str, object], int | None, int]]:
            assert mode is not None
            authenticated = {}
            for binding in mode.bindings:
                target = binding.selection(self.config)
                wire, _, observed_at = self._get(_leaf_path(target), selection=target)
                identity, model_version, _ = _leaf_receipt(target, wire)
                authenticated[binding.owner_ref] = (identity, model_version, observed_at)
            self._assert_config_unchanged()
            return authenticated

        def assert_owner_samples_fresh(authenticated: Mapping[str, tuple[Mapping[str, object], int | None, int]],
                                       max_age: int) -> None:
            assert proof is not None
            now = time.monotonic_ns() // 1_000_000
            if not proof.fresh(max_age) or any(not 0 <= now - receipt[2] <= max_age for receipt in authenticated.values()):
                raise CaptureError("authenticated owner observations are no longer fresh")

        def persist_owner_samples(event: str, authenticated: Mapping[str, tuple[Mapping[str, object], int | None, int]],
                                  max_age: int) -> None:
            assert proof is not None and proof.digest is not None
            assert_owner_samples_fresh(authenticated, max_age)
            for ref, (identity, model_version, observed_at) in authenticated.items():
                self._event(event, phase="capture", selector_hash=identity["selector_hash"],
                            leaf_hash=identity["leaf_hash"], model_version=model_version,
                            response_monotonic_ms=observed_at, target_verified=True,
                            request_index=proof.committed, workload_hash=proof.digest[:16], capture=proof.latest[ref])

        try:
            runtime = {"implementation": platform.python_implementation(), "version": platform.python_version()}
            self._event("runtime_verified", phase="runtime", runtime_hash=_digest(runtime), runtime_version=runtime["version"])
            block_options = {"block_directory": mode.directory, "max_blocks": OWNER_MAX_BLOCKS,
                             "pack_rotated_ranges": True,
                             "owner_bindings": {binding.owner_ref: binding.process_ref
                                                for binding in mode.bindings}} if mode is not None else {}
            if mode is not None and (not self.config.config_digest or self.config.config_source is None
                    or not mode.directory.is_dir() or any(mode.directory.iterdir())):
                raise CaptureError("owner window needs a protected config and empty private block directory")
            reader = BreadcrumbSpoolCapture(
                self.config.spool_path, self.sink, max_bytes=self.config.max_poll_bytes,
                max_millis=self.config.poll_millis, max_records=self.config.max_records,
                max_output_bytes=self.config.max_output_bytes,
                **block_options,
            )
            payload, model_version, _initial_response_monotonic_ms = self._get(_leaf_path(self.config))
            try:
                identity, _model_version, selected = _leaf_receipt(self.config, payload)
            except CaptureError:
                target_observation["last_error_type"] = "selector_error"
                target_observation["outcome"] = "selector_unknown"
                raise
            physical = _physical_receipt(self.config, selected)
            model_outcome = "observed"
            self._event(
                "leaf_receipt", phase="leaf", selector_hash=identity["selector_hash"],
                leaf_hash=identity["leaf_hash"], model_version=model_version,
                physical_outcome=physical["outcome"],
            )
            self._assert_config_unchanged()
            # H0/H1 are established before the passive window begins. Any
            # bytes already present are intentionally pre-arm history.
            reader.start()
            capture_start_utc_ms = time.time_ns() // 1_000_000
            capture_start_monotonic_ms = time.monotonic_ns() // 1_000_000
            if mode is not None:
                proof = _OwnerWindowProof(mode, reader, capture_start_utc_ms)
            self._event(
                "capture_started", phase="capture",
                capture_start_utc_ms=capture_start_utc_ms,
                capture_start_monotonic_ms=capture_start_monotonic_ms,
            )
            if mode is not None and mode.custody is not None:
                proof.bind_custody(self.config, self.sink)
            reader.poll()
            reader_outcome = "healthy"
            window_started = time.monotonic()
            deadline = window_started + (OWNER_WINDOW_SECONDS if proof is not None else PASSIVE_WINDOW_SECONDS)
            ready_deadline = min(window_started + OWNER_READY_WAIT_SECONDS, deadline)
            while time.monotonic() < deadline:
                self._assert_config_unchanged()
                consume_model()
                if reader_outcome != "loss":
                    try:
                        reader.poll()
                    except ObserverCaptureError:
                        reader_outcome = "loss"
                        if proof is not None:
                            raise
                if proof is not None:
                    if "loss" in model_outcome or target_observation["gap_count"]:
                        raise CaptureError("owner window model coverage was interrupted")
                    if owner_ready:
                        proof.verify_committed()
                    elif time.monotonic() >= ready_deadline:
                        raise CaptureError("owner window cutoff before selected roots were ready")
                    elif proof.try_commit_ready():
                        authenticated = verify_bound_roots()
                        if reader._block_writer_health().get("state") != "RUNNING":
                            raise CaptureError("owner window writer is not currently running")
                        persist_owner_samples("owner_window_sample", authenticated, OWNER_READY_AGE_MS)
                        self._assert_config_unchanged()
                        if reader._block_writer_health().get("state") != "RUNNING":
                            raise CaptureError("owner window changed while persisting readiness")
                        assert_owner_samples_fresh(authenticated, OWNER_READY_AGE_MS)
                        if time.monotonic() >= ready_deadline:
                            raise CaptureError("owner window cutoff before selected roots were ready")
                        self._event("owner_window_ready", phase="capture", target_verified=True,
                                    request_index=len(authenticated), config_hash=self.config.config_digest,
                                    monotonic_ms=time.monotonic_ns() // 1_000_000,
                                    **({"utc_ms": time.time_ns() // 1_000_000, **proof.custody_checkpoint()}
                                       if mode.custody is not None else {}))
                        owner_ready = True
                start_model()
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(POLL_CADENCE_SECONDS, remaining))
            if model_thread is not None:
                model_thread.join(timeout=LEAF_GET_TIMEOUT_SECONDS)
                if model_thread.is_alive():
                    model_outcome = "observed_with_loss" if model_outcome == "observed" else "loss"
                    target_observation["last_error_type"] = "timeout"
                else:
                    consume_model()
            if proof is not None:
                if not owner_ready or "loss" in model_outcome or target_observation["gap_count"]:
                    raise CaptureError("owner window cutoff with incomplete selected-root coverage")
                authenticated = verify_bound_roots()
                if time.monotonic() > deadline + OWNER_SETTLE_SECONDS:
                    raise CaptureError("owner window settle cutoff")
            try:
                reader.poll()
            except ObserverCaptureError:
                reader_outcome = "loss"
                if proof is not None:
                    raise
            try:
                reader.stop()
            except ObserverCaptureError:
                reader_outcome = "loss"
                if proof is not None:
                    raise
            if proof is not None:
                if time.monotonic() > deadline + OWNER_SETTLE_SECONDS:
                    raise CaptureError("owner window settle cutoff")
                settled = proof.verify_stop(self.config.artifact_path)
                if time.monotonic() > deadline + OWNER_SETTLE_SECONDS:
                    raise CaptureError("owner window settle cutoff")
                proof_stop = settled
                if not proof.fresh_active(OWNER_FINAL_AGE_MS):
                    self._event("owner_window_end_unresolved", phase="capture", outcome="failure", target_verified=True)
                    raise CaptureError("selected owner end state lacks fresh active evidence or proven settlement")
                persist_owner_samples("owner_window_final_sample", authenticated, OWNER_FINAL_AGE_MS)
                self._assert_config_unchanged()
                assert_owner_samples_fresh(authenticated, OWNER_FINAL_AGE_MS)
                if time.monotonic() > deadline + OWNER_SETTLE_SECONDS:
                    raise CaptureError("owner window settle cutoff")
            terminal_outcome = "failure" if reader_outcome == "loss" or "loss" in model_outcome else "success"
            terminal(terminal_outcome)
            return {
                "schema": SCHEMA, "outcome": terminal_outcome,
                "completion_proven": False, "physical_outcome": physical["outcome"],
                "model_outcome": model_outcome, "reader_outcome": reader_outcome,
                **target_summary(final=True),
            }
        except BaseException as exc:
            if mode is not None and proof_stop is None:
                reader_outcome = "loss"
            if target_observation["first_sample_monotonic_ms"] is None:
                if target_observation["outcome"] == "unknown":
                    target_observation["outcome"] = "read_failure"
                if target_observation["last_error_type"] is None:
                    target_observation["last_error_type"] = "timeout" if isinstance(exc, TimeoutError) else "observer_error"
            try:
                if model_thread is not None:
                    model_thread.join(timeout=LEAF_GET_TIMEOUT_SECONDS)
                terminal("failure")
            except Exception:
                pass
            raise
        finally:
            if proof is not None:
                proof.close()
            if reader is not None:
                reader.close()


def run(config_path: str | os.PathLike[str]) -> dict[str, object]:
    Runner._platform_preflight()
    return Runner(Config.from_path(config_path)).run()


def _read_frozen_control(path: Path) -> tuple[bytes, tuple]:
    _private(path.parent)
    data, identity = _read_private_snapshot(path, OWNER_MAX_CONTROL_BYTES)
    if not data.endswith(b"\n"):
        raise CaptureError("frozen owner control is not LF-terminated")
    return data, identity


def _frozen_inventory(fd: int) -> dict[str, tuple]:
    found = {}
    with os.scandir(fd) as entries:
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            if (len(found) >= OWNER_MAX_BLOCKS or not stat.S_ISREG(info.st_mode) or
                    info.st_mode & 0o077 or info.st_nlink != 1):
                raise CaptureError("frozen owner block inventory is invalid")
            found[entry.name] = _file_identity(info)
    return found


class _FrozenOwnerBlocks:
    def __init__(self, fd: int, config: Config, capture_ref: str):
        self._block_fd = fd
        self._block_capture_ref = capture_ref
        self.max_records = config.max_records
        self.max_output_bytes = config.max_output_bytes
        self.state = {"session_hash": config.owner_window.custody.writer_session_sha256[:16],
                      "committed_blocks": 0, "committed_block_sha256": None,
                      "loss": {"count": 0}, "unsupported": 0}

    def projection(self) -> Mapping[str, object]:
        return self.state


def _control_int(value: object) -> int:
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise CaptureError("frozen owner control counter is invalid")
    return value


def _verify_owner_samples(config: Config, samples: list, proof: _OwnerWindowProof,
                          utc_ms: int, mono_ms: int, age_ms: int) -> None:
    selectors = {binding.owner_ref: binding.selection(config) for binding in config.owner_window.bindings}
    if len(samples) != len(selectors) or proof.digest is None:
        raise CaptureError("frozen owner samples do not cover the protected selection")
    seen = set()
    for row in samples:
        capture = row.get("capture", {})
        owner_ref = capture.get("projection", {}).get("active_owner_progress", {}).get("owner_digest")
        scope = selectors.get(owner_ref)
        if (scope is None or owner_ref in seen or capture != proof.latest.get(owner_ref)
                or row.get("selector_hash") != scope.selector_hash or row.get("leaf_hash") != scope.leaf_hash
                or row.get("request_index") != proof.committed or row.get("workload_hash") != proof.digest[:16]
                or row.get("target_verified") is not True
                or not 0 <= utc_ms - _control_int(capture.get("created_ms")) <= age_ms
                or not 0 <= mono_ms - _control_int(row.get("response_monotonic_ms")) <= age_ms):
            raise CaptureError("frozen owner sample does not bind to acknowledged producer evidence")
        evidence = proof._owner_evidence(capture)
        stamp = evidence["publication"]["monotonic_ms"]
        if (evidence["owner"] != "owner_active" or stamp is None
                or int(stamp) <= proof.terminal_millis.get(owner_ref, -1)):
            raise CaptureError("frozen selected owner sample is not active at its boundary")
        seen.add(owner_ref)


def _checkpoint_matches(receipt: Mapping[str, object], proof: _OwnerWindowProof) -> bool:
    return (proof.digest is not None and receipt.get("index") == proof.committed
            and receipt.get("block_sha256") == proof.digest
            and (receipt.get("device"), receipt.get("inode"), receipt.get("cursor")) == (*proof.last_input, proof.last_end))


def _verify_target_terminal(config: Config, row: Mapping[str, object], observation: Mapping[str, object],
                            responses: list[dict], started: int) -> bool:
    keys = {"schema", "event", "phase", "outcome", "target_outcome", "target_visible_state", "target_explicitly_stopped",
            "target_first_sample_monotonic_ms", "target_last_sample_monotonic_ms", "target_expected_interval_ms",
            "target_max_gap_ms", "target_max_observed_gap_ms", "target_gap_count"}
    allowed_states = {"completed": {"downloaded", "move_succeeded", "extracted"}, "stopped": {"stopped"},
                      "rollback": {"default", "stopped", "deleted", "move_failed", "corrupt"}}
    disposition = row.get("target_outcome")
    if (row.keys() != keys or row.get("schema") != SCHEMA or row.get("phase") != "target_watch"
            or disposition not in allowed_states or row.get("target_visible_state") not in allowed_states[disposition]
            or row.get("outcome") != ("success" if disposition == "completed" else "failure")):
        raise CaptureError("frozen target diagnostic shape is invalid")
    last = _control_int(row.get("target_last_sample_monotonic_ms"))
    first = _control_int(row.get("target_first_sample_monotonic_ms"))
    version = _control_int(observation.get("model_version"))
    snapshot = observation.get("model_snapshot", {})
    def scoped(value):
        return (value.get("schema") == SCHEMA and value.get("outcome") == "success" and value.get("phase") == "model_poll"
                and value.get("selector_hash") == config.selector_hash and value.get("leaf_hash") == config.leaf_hash
                and value.get("response_monotonic_ms") == last and value.get("model_version") == version)

    if (observation.get("event") != "model_snapshot" or not scoped(observation)
            or sum(response.get("status_code") == 200 and scoped(response) for response in responses) != 1
            or snapshot.get("schema") != "incoming-recovery-model-snapshot.v1" or snapshot.get("kind") != "leaf"
            or snapshot.get("leaf_hash") != config.leaf_hash
            or snapshot.get("model_version") != version
            or snapshot.get("visible_state") != row.get("target_visible_state")
            or _visible_state(snapshot) != snapshot.get("visible_state")
            or snapshot.get("explicitly_stopped") is not row.get("target_explicitly_stopped")
            or not started <= first <= last
            or not 0 < _control_int(row.get("target_expected_interval_ms")) <= _control_int(row.get("target_max_gap_ms"))
            or _control_int(row.get("target_max_observed_gap_ms")) > last - first):
        raise CaptureError("frozen target diagnostic does not bind to its scoped model observation")
    return disposition != "completed" or row["target_explicitly_stopped"] is True


def verify_output(config: Config) -> dict[str, object]:
    """Verify stopped files against separately retained protected pre-arm configuration."""
    mode = config.owner_window
    if mode is None or mode.custody is None or config.config_sha256 is None or config.config_source is None:
        raise CaptureError("frozen verification requires the separately protected pre-arm identity")
    data, control_identity = _read_frozen_control(config.artifact_path)
    fd = BreadcrumbSpoolCapture._take_directory_fd(mode.directory)
    proof = None
    try:
        info = os.fstat(fd)
        if info.st_mode & 0o077:
            raise CaptureError("frozen owner block directory is not private")
        inventory = _frozen_inventory(fd)
        prefix = hashlib.sha256()
        anchor = {"schema": OWNER_CUSTODY_SCHEMA, "admission_ref": mode.custody.admission_ref,
                  "writer_session_sha256": mode.custody.writer_session_sha256, "config_sha256": config.config_sha256}
        view = None
        start = None
        armed = ready = stopped = terminal = None
        samples, final_samples = [], []
        charged = 0
        failure_seen = False
        preceding = {}
        responses = []
        diagnostic = {"runtime_verified", "leaf_receipt", "model_get_invoked", "model_get_response",
                      "model_get_failure", "model_snapshot", "owner_window_end_unresolved"}
        for line in data.splitlines(keepends=True):
            row = json.loads(line.decode("utf-8"))
            if not isinstance(row, dict) or line != _wire(row) or row != _observer._sanitize_artifact(row) or terminal is not None:
                raise CaptureError("frozen owner control sequence is invalid")
            event = row.get("event")
            capture = row.get("capture", {})
            state = capture.get("state")
            failure_seen |= event in {"model_get_failure", "owner_window_end_unresolved"} or state == "loss"
            closing = event == "terminal" or state in {"stopped", "loss"}
            charged += len(line)
            if charged > OWNER_MAX_CONTROL_BYTES - (0 if closing else OWNER_TERMINAL_RESERVE_BYTES):
                raise CaptureError("frozen owner control exceeds its receipt bound")
            if row.get("schema") != ("breadcrumb-spool-capture.v1" if event == "spool" else SCHEMA):
                raise CaptureError("frozen owner control schema is invalid")
            receipt = row.get("custody")
            if receipt is not None:
                if receipt.get("control_sha256") != prefix.hexdigest() or any(receipt.get(k) != v for k,v in anchor.items()):
                    raise CaptureError("frozen owner control custody does not match the pre-arm identity or ledger")
                if proof is not None and receipt.get("capture_ref") != proof.capture_ref:
                    raise CaptureError("frozen owner capture identity changed")
            if event == "spool" and state == "armed" and armed is None and start is None:
                armed = capture
            elif event == "capture_started" and armed is not None and start is None:
                start = row
            elif event == "owner_window_custody_arm" and start is not None and proof is None and receipt is not None:
                if (receipt.get("index") != 0 or "block_sha256" in receipt or "capture_ref" not in receipt
                        or "device" not in receipt or "inode" not in receipt
                        or armed.get("session_hash") != mode.custody.writer_session_sha256[:16]):
                    raise CaptureError("frozen owner arm boundary is invalid")
                view = _FrozenOwnerBlocks(fd, config, receipt["capture_ref"])
                proof = _OwnerWindowProof(mode, view, _control_int(start.get("capture_start_utc_ms")))
                proof.last_input = (receipt["device"], receipt["inode"])
                proof.previous_inputs.add(proof.last_input)
                proof.last_end = _control_int(receipt.get("cursor"))
            elif event == "owner_window_custody_block" and proof is not None and receipt is not None:
                index = _control_int(receipt.get("index"))
                if index != proof.committed + 1 or index > len(inventory) or "block_sha256" not in receipt or final_samples:
                    raise CaptureError("frozen owner block acknowledgement is discontinuous")
                view.state.update(committed_blocks=index, committed_block_sha256=receipt["block_sha256"])
                proof.verify_committed()
                if proof.last_input != (receipt.get("device"), receipt.get("inode")) or proof.last_end != receipt.get("cursor"):
                    raise CaptureError("frozen owner acknowledgement cursor does not match the block")
            elif event == "owner_window_sample" and proof is not None and ready is None:
                samples.append(row)
                if len(samples) > len(mode.bindings):
                    raise CaptureError("frozen owner ready samples are duplicated")
            elif event == "owner_window_ready" and proof is not None and ready is None and receipt is not None:
                mono = _control_int(row.get("monotonic_ms"))
                if (stopped is not None or failure_seen or row.get("target_verified") is not True
                        or row.get("request_index") != len(mode.bindings) or not _checkpoint_matches(receipt, proof)
                        or not 0 <= mono - _control_int(start.get("capture_start_monotonic_ms")) <= 35000 + config.poll_millis):
                    raise CaptureError("frozen owner ready boundary is invalid")
                _verify_owner_samples(config, samples, proof, _control_int(row.get("utc_ms")), mono, OWNER_READY_AGE_MS)
                ready = row
            elif (event == "spool" and state == "stopped" and row.get("outcome") == "success"
                  and proof is not None and ready is not None and stopped is None):
                stopped = capture
            elif event == "owner_window_final_sample" and stopped is not None:
                final_samples.append(row)
                if len(final_samples) > len(mode.bindings):
                    raise CaptureError("frozen owner final samples are duplicated")
            elif event == "terminal" and proof is not None and row.get("outcome") in {"success", "failure"}:
                terminal = row
            elif event == "target_terminal" and proof is not None and stopped is None and receipt is None:
                failure_seen |= _verify_target_terminal(config, row, preceding, responses,
                                                        _control_int(start.get("capture_start_monotonic_ms")))
            elif (event in diagnostic or (event == "spool" and state in {"loss", "unsupported"})) and receipt is None:
                pass
            else:
                raise CaptureError("frozen owner control boundary is missing, duplicated or out of order")
            if receipt is not None and row.get("outcome") != "success":
                raise CaptureError("frozen owner custody receipt is not successful")
            prefix.update(line)
            if event == "model_get_response":
                # One pending model read can precede the synchronous reads of the selected roots.
                responses = [*responses[-len(mode.bindings):], row]
            preceding = row

        if proof is None:
            raise CaptureError("frozen owner arm receipt is missing")
        names = {f"{proof.capture_ref}-{index:04d}.json" for index in range(1, len(inventory) + 1)}
        if inventory.keys() != names:
            raise CaptureError("frozen owner block names are discontinuous")
        acknowledged = proof.committed
        uncommitted = len(inventory) - acknowledged
        final_digest = proof.digest
        complete = terminal is not None and terminal.get("outcome") == "success"
        if complete:
            receipt = terminal.get("custody", {})
            end = _control_int(terminal.get("capture_end_monotonic_ms"))
            elapsed = end - _control_int(start.get("capture_start_monotonic_ms"))
            if (ready is None or stopped is None or uncommitted or failure_seen or terminal.get("capture") != stopped
                    or terminal.get("capture_start_utc_ms") != start.get("capture_start_utc_ms")
                    or terminal.get("capture_start_monotonic_ms") != start.get("capture_start_monotonic_ms")
                    or elapsed < int(OWNER_WINDOW_SECONDS * 1000)
                    or elapsed > int((OWNER_WINDOW_SECONDS+OWNER_SETTLE_SECONDS)*1000)+config.poll_millis
                    or terminal.get("reader_outcome") != "healthy" or terminal.get("model_outcome") != "observed"
                    or terminal.get("target_gap_count") != 0 or terminal.get("completion_proven") is not False
                    or stopped.get("block_capture_ref") != proof.capture_ref or stopped.get("session_hash") != proof.session
                    or stopped.get("committed_blocks") != acknowledged or stopped.get("committed_block_sha256") != final_digest
                    or any(stopped.get(k) != 0 for k in ("health_lost", "health_unknown", "health_unresolved"))
                    or not _checkpoint_matches(receipt, proof)):
                raise CaptureError("frozen owner terminal does not prove complete coverage")
            _verify_owner_samples(config, final_samples, proof, _control_int(terminal.get("capture_end_utc_ms")), end, OWNER_FINAL_AGE_MS)
        if uncommitted:
            # A file-derived digest checks shape only. It never advances the returned acknowledgement.
            raw, _ = proof._read_block(len(inventory))
            view.state.update(committed_blocks=len(inventory), committed_block_sha256=hashlib.sha256(raw).hexdigest())
            proof.verify_committed()
        if (_frozen_inventory(fd) != inventory or _file_identity(mode.directory.lstat()) != _file_identity(info)
                or _file_identity(config.artifact_path.lstat()) != control_identity
                or hashlib.sha256(_read_private_snapshot(config.config_source, 65536)[0]).hexdigest() != config.config_sha256):
            raise CaptureError("frozen owner output or trust input changed while verifying")
        return {"schema": OWNER_CUSTODY_SCHEMA, "outcome": "success" if complete else "incomplete",
                "acknowledged_blocks": acknowledged, "uncommitted_blocks": uncommitted,
                "acknowledged_block_sha256": final_digest, "ready_record_verified": ready is not None,
                "capture_complete": complete, "completion_proven": False}
    finally:
        if proof is not None:
            proof.close()
        os.close(fd)


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bounded passive model/spool capture; requires a protected private config.")
    parser.add_argument("--config", required=True, help="protected private JSON configuration")
    parser.add_argument("--verify-output", action="store_true", help="read only the frozen private capture output")
    args = parser.parse_args(argv)
    try:
        if args.verify_output:
            Runner._platform_preflight()
            result = verify_output(Config.from_path(args.config, verify_only=True))
        else:
            result = run(args.config)
    except Exception:
        print(json.dumps({"schema": OWNER_CUSTODY_SCHEMA if args.verify_output else SCHEMA,
                          "outcome": "failure"}, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 1 if args.verify_output and not result["capture_complete"] else 0


if __name__ == "__main__":
    raise SystemExit(_main())
