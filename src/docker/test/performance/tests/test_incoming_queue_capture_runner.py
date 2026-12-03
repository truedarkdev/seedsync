from __future__ import annotations

import hashlib
import http.server
import importlib.util
import json
import os
from pathlib import Path
import sys
import threading
import time

import pytest


pytestmark = pytest.mark.skipif(os.name != "posix", reason="G19.3 is a Linux root-only FD capture")


SPEC = importlib.util.spec_from_file_location(
    "incoming_queue_capture_runner", Path(__file__).parents[1] / "incoming_queue_capture_runner.py",
)
runner = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = runner
assert SPEC.loader is not None
SPEC.loader.exec_module(runner)


@pytest.fixture(autouse=True)
def _short_supported_window(monkeypatch):
    monkeypatch.setattr(runner, "SUPPORTED_PYTHON", sys.version_info[:2], raising=False)
    monkeypatch.setattr(runner, "PASSIVE_WINDOW_SECONDS", 0.08, raising=False)
    monkeypatch.setattr(runner, "POLL_CADENCE_SECONDS", 0.01, raising=False)


PAIR = "pair-1"
ROOT = "root-1"
LEAF = "leaf-1"
LEAF_PATH = "/server/model/v1/pairs/pair-1/children?parent_file_id=root-1&limit=200"
ROOTS_PATH = "/server/model/v1/pairs/pair-1/roots?limit=200"


def _owner_capture_config(tmp_path, spool):
    health_path = spool / "breadcrumbs.health.json"
    health = json.loads(health_path.read_bytes())
    health["updated_ms"] = time.time_ns() // 1_000_000
    health_path.write_text(json.dumps(health), encoding="utf-8")
    blocks = tmp_path / "blocks"
    blocks.mkdir(mode=0o700)
    key = tmp_path / "key"
    key.write_text("private-credential", encoding="utf-8")
    key.chmod(0o600)
    config_path = tmp_path / "config.json"
    root = {"id": ROOT, "name": "Incoming"}
    config_path.write_text(json.dumps({
        "selector": {"pair": {"id": PAIR, "name": "Pair"}, "root": root, "leaf_id": ROOT, "leaf_name": "Incoming"},
        "key_path": str(key), "spool_path": str(spool), "artifact_path": str(tmp_path / "capture.jsonl"),
        "owner_window": {"mode": "owner-window.v1", "block_directory": str(blocks),
                         "bindings": [{"pair_id": PAIR, "pair_name": "Pair", "root_id": ROOT,
                                       "root_name": "Incoming", "owner_ref": "1" * 16, "process_ref": "2" * 16}],
                         "custody": {"admission_ref": "3" * 32,
                                     "writer_session_sha256": hashlib.sha256(b"session-1").hexdigest()}},
    }), encoding="utf-8")
    config_path.chmod(0o600)
    return config_path


def _health(path: Path, session: str = "session-1", *, lost: int = 0) -> None:
    path.mkdir(parents=True, exist_ok=True)
    (path / "breadcrumbs.health.json").write_text(json.dumps({
        "schema": "breadcrumb_durable_health.v1", "session_id": session,
        "state": "RUNNING", "offline_retrieval": "valid", "health_publish_ok": True,
        "session_boundary_written": True, "lost": lost, "critical_lost": 0, "normal_lost": 0,
        "unknown": 0, "unresolved": 0, "writer_failures": 0, "flush_failures": 0,
        "partial_write_failures": 0, "health_publish_failures": 0,
        "retention_prune_failures": 0, "rotation_count": 0,
        "upstream_critical_ingress_rejected": 0, "upstream_normal_ingress_rejected": 0,
    }), encoding="utf-8")


def _spool(tmp_path: Path, *, record: bytes = b"") -> Path:
    path = tmp_path / "breadcrumbs"
    _health(path)
    (path / "breadcrumbs.jsonl").write_bytes(record)
    return path


def _payload(version: int = 7) -> dict[str, object]:
    return {
        "path_pair_id": PAIR, "model_version": version, "records": [{
            "file_id": LEAF, "name": "leaf.bin", "path_pair_id": PAIR,
            "is_dir": False, "has_children": False, "children": [], "state": "active", "size": 0,
            "local_size": 0, "remote_size": 12, "transferred_size": 5, "display_size_total": 12,
            "display_transferred_size": 5, "download_progress": 41, "downloading_speed": 7, "eta": 3,
            "progress": 99, "bytes_done": 1, "bytes_total": 12, "private_detail": "private-response-body",
            "complete_local_coverage": False,
            "remote_present": True, "remote_has_transferable_content": True, "local_present": True,
        }],
    }


def _root_payload(version: int = 7, **record_overrides) -> dict[str, object]:
    payload = _payload(version)
    payload["records"][0].update({"file_id": ROOT, "name": "Incoming", **record_overrides})
    return payload


class Response:
    def __init__(self, status: int, body: bytes):
        self.status, self.body, self.headers = status, body, {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, _size: int = -1):
        return self.body if _size < 0 else self.body[:_size]


def _config(tmp_path: Path, spool: Path, **overrides):
    key = tmp_path / "key"
    key.write_text("private-credential", encoding="utf-8")
    key.chmod(0o600)
    data = {
        "selector": {"pair": {"id": PAIR, "name": "Pair"}, "root": {"id": ROOT, "name": "Incoming"}, "leaf_id": LEAF, "leaf_name": "leaf.bin"},
        "key_path": str(key), "spool_path": str(spool), "artifact_path": str(tmp_path / "capture.jsonl"),
    }
    data.update(overrides)
    return runner.Config.from_mapping(data)


def _trace(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _opener(
    calls: list[str], *, versions: list[int] | None = None, release: threading.Event | None = None,
    expected_path: str = LEAF_PATH, payload_factory=None,
):
    versions = versions or [7]
    count = [0]

    def open_request(request, timeout):
        assert request.method == "GET"
        path = request.full_url.split("8800", 1)[-1]
        assert path == expected_path
        calls.append(path)
        index = min(count[0], len(versions) - 1)
        count[0] += 1
        if release is not None and count[0] >= 2:
            assert release.wait(1)
        payload = payload_factory(versions[index]) if payload_factory else _payload(versions[index])
        return Response(200, json.dumps(payload).encode())

    return open_request


def test_root_only_and_supported_runtime_preflight(monkeypatch, tmp_path):
    config = _config(tmp_path, _spool(tmp_path))
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    with pytest.raises(runner.CaptureError, match="root-only"):
        runner.Runner(config).run()
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(runner, "SUPPORTED_PYTHON", (99, 99))
    with pytest.raises(runner.CaptureError, match="supported runtime"):
        runner.Runner(config).run()


def test_help_is_generic_private_config_documentation(capsys):
    with pytest.raises(SystemExit):
        runner._main(["--help"])
    output = capsys.readouterr().out
    assert "protected private JSON configuration" in output
    assert "private-credential" not in output and "pair-1" not in output


def test_passive_get_is_whitelisted_and_persists_wire_times_without_secrets(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool)
    calls: list[str] = []
    monkeypatch.setenv("NO_QUEUE_ACTION_ENV", "unused")
    result = runner.Runner(config, opener=_opener(calls, versions=[7, 8])).run()
    assert calls and all(path == LEAF_PATH for path in calls)
    assert result["physical_outcome"] == "not_configured"
    records = _trace(config.artifact_path)
    invoked = next(item for item in records if item["event"] == "model_get_invoked")
    response = next(item for item in records if item["event"] == "model_get_response")
    assert isinstance(invoked["invocation_utc_ms"], int)
    assert isinstance(invoked["invocation_monotonic_ms"], int)
    assert isinstance(response["response_utc_ms"], int)
    assert isinstance(response["response_monotonic_ms"], int)
    assert response["model_version"] == 7
    started = next(item for item in records if item["event"] == "capture_started")
    terminal = next(item for item in records if item["event"] == "terminal")
    leaf = next(item for item in records if item["event"] == "leaf_receipt")
    assert records.index(leaf) < records.index(started)
    assert terminal["capture_start_utc_ms"] == started["capture_start_utc_ms"]
    assert terminal["capture_start_monotonic_ms"] == started["capture_start_monotonic_ms"]
    assert terminal["capture_end_utc_ms"] >= terminal["capture_start_utc_ms"]
    assert terminal["capture_end_monotonic_ms"] >= terminal["capture_start_monotonic_ms"]
    start_mono = terminal["capture_start_monotonic_ms"]
    end_mono = terminal["capture_end_monotonic_ms"]
    invocations = [item for item in records if item["event"] == "model_get_invoked"
                   and start_mono <= item["invocation_monotonic_ms"] <= end_mono]
    responses = [item for item in records if item["event"] == "model_get_response"
                 and start_mono <= item["response_monotonic_ms"] <= end_mono]
    assert any(
        response["response_monotonic_ms"] >= invoked["invocation_monotonic_ms"]
        and response["selector_hash"] == invoked["selector_hash"]
        and response["leaf_hash"] == invoked["leaf_hash"]
        for invoked in invocations for response in responses
    ), "no selected-model GET was proven inside the armed capture interval"
    text = config.artifact_path.read_text(encoding="utf-8")
    assert "private-credential" not in text and "pair-1" not in text and "leaf-1" not in text
    assert not any("POST" in item for item in calls)


def test_root_file_selector_uses_roots_route_and_accepts_exact_regular_file(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    result = runner.Runner(config, opener=_opener(
        calls, expected_path=ROOTS_PATH, payload_factory=_root_payload,
    )).run()

    assert calls and all(path == ROOTS_PATH for path in calls)
    assert result["model_outcome"] == "observed"
    receipt = next(item for item in _trace(config.artifact_path) if item["event"] == "leaf_receipt")
    assert receipt["model_version"] == 7


def test_exact_root_directory_can_be_watched_without_substituting_a_child(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    def root_directory(version):
        payload = _root_payload(version, is_dir=True, has_children=True, child_count=3)
        payload["records"][0].update({
            "state": "default", "local_size": 12, "remote_size": 12,
            "transferred_size": 12, "display_size_total": 12,
            "display_transferred_size": 12, "download_progress": 100,
            "remote_has_transferable_content": True, "complete_local_coverage": True,
            "explicitly_stopped": False,
        })
        return payload

    result = runner.Runner(config, opener=_opener(
        calls, versions=[7, 8], expected_path=ROOTS_PATH, payload_factory=root_directory,
    )).run()
    assert calls and all(path == ROOTS_PATH for path in calls)
    assert result["target_outcome"] == "completed"
    assert next(item for item in _trace(config.artifact_path) if item["event"] == "leaf_receipt")["leaf_hash"] == config.leaf_hash


@pytest.mark.parametrize("record_overrides", [
    {"is_dir": True},
    {"file_id": "unknown-file"},
    {"name": "unexpected-name"},
])
def test_root_file_selector_rejects_directory_unknown_and_mismatched_root(monkeypatch, tmp_path, record_overrides):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    with pytest.raises(runner.CaptureError):
        runner.Runner(config, opener=_opener(
            calls, expected_path=ROOTS_PATH,
            payload_factory=lambda version: _root_payload(version, **record_overrides),
        )).run()

    assert calls and all(path == ROOTS_PATH for path in calls)


def test_root_file_selector_rejects_mismatched_declared_name(tmp_path):
    with pytest.raises(runner.CaptureError, match="names must match"):
        _config(tmp_path, _spool(tmp_path), selector={
            "pair": {"id": PAIR, "name": "Pair"},
            "root": {"id": ROOT, "name": "Incoming"},
            "leaf_id": ROOT, "leaf_name": "renamed.bin",
        })


@pytest.mark.parametrize("payload_factory", [
    lambda version: {"path_pair_id": PAIR, "model_version": version},
    lambda version: {"path_pair_id": PAIR, "model_version": version, "records": None},
    lambda version: {"path_pair_id": PAIR, "model_version": version, "records": [
        _root_payload(version)["records"][0], _root_payload(version)["records"][0],
    ]},
])
def test_root_file_selector_rejects_missing_null_or_ambiguous_records(tmp_path, payload_factory):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    with pytest.raises(runner.CaptureError):
        runner.Runner(config, opener=_opener(
            calls, expected_path=ROOTS_PATH, payload_factory=payload_factory,
        )).run()

    assert calls and all(path == ROOTS_PATH for path in calls)


def test_identity_hash_excludes_mutable_state_and_wire_model_version_is_projected(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool)
    calls: list[str] = []
    result = runner.Runner(config, opener=_opener(calls, versions=[7, 8])).run()
    records = _trace(config.artifact_path)
    receipts = [item for item in records if item["event"] in {"leaf_receipt", "model_snapshot"}]
    assert len(receipts) >= 2
    assert len({item["leaf_hash"] for item in receipts}) == 1
    assert len({item["selector_hash"] for item in receipts}) == 1
    assert next(item for item in receipts if item["event"] == "leaf_receipt")["model_version"] == 7
    model_event = next(item for item in receipts if item["event"] == "model_snapshot")
    assert model_event["model_version"] == 8
    assert model_event["model_snapshot"]["state"] == "active"
    assert model_event["model_snapshot"]["local_size"] == 0
    assert model_event["model_snapshot"]["remote_size"] == 12
    assert model_event["model_snapshot"]["complete_local_coverage"] is False
    assert {field: model_event["model_snapshot"][field] for field in (
        "transferred_size", "display_size_total", "display_transferred_size",
        "download_progress", "downloading_speed", "eta",
    )} == {
        "transferred_size": 5, "display_size_total": 12, "display_transferred_size": 5,
        "download_progress": 41, "downloading_speed": 7, "eta": 3,
    }
    assert all(field not in model_event["model_snapshot"] for field in (
        "progress", "bytes_done", "bytes_total", "private_detail",
    ))
    assert result["completion_proven"] is False


def test_model_snapshot_rejects_nonfinite_wire_numbers_and_private_fields():
    identity = {"selector_hash": "0123456789abcdef", "leaf_hash": "fedcba9876543210"}
    valid = {
        "state": "active", "local_size": 0, "remote_size": 12,
        "transferred_size": 5, "display_size_total": 12, "display_transferred_size": 5,
        "download_progress": 41, "downloading_speed": 7, "eta": 3,
    }
    snapshot = runner._model_snapshot(identity, 8, {**valid, "private_detail": "private-response-body"})
    assert all(snapshot[field] == valid[field] for field in (
        "transferred_size", "display_size_total", "display_transferred_size",
        "download_progress", "downloading_speed", "eta",
    ))
    assert "private_detail" not in snapshot
    for field, malformed in (
        ("transferred_size", True), ("display_size_total", -1),
        ("display_transferred_size", 1.5), ("download_progress", 101),
        ("downloading_speed", -1), ("eta", 1.5),
    ):
        rejected = runner._model_snapshot(identity, 8, {**valid, field: malformed})
        assert field not in rejected
    sanitized = runner._observer._sanitize_artifact({
        "model_snapshot": {
            **valid, "model_version": 8, "private_detail": "private-response-body",
            "progress": 99, "bytes_done": 1, "bytes_total": 12,
            "download_progress": 101,
        },
    })
    safe_snapshot = sanitized["model_snapshot"]
    assert {field: safe_snapshot[field] for field in (
        "transferred_size", "display_size_total", "display_transferred_size",
        "downloading_speed", "eta",
    )} == {
        "transferred_size": 5, "display_size_total": 12, "display_transferred_size": 5,
        "downloading_speed": 7, "eta": 3,
    }
    assert "download_progress" not in safe_snapshot
    assert all(field not in safe_snapshot for field in (
        "progress", "bytes_done", "bytes_total", "private_detail",
    ))


def test_real_local_http_and_durable_writer_drain_while_one_leaf_get_waits(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    poll_seen = threading.Event()
    release = threading.Event()
    writer_done = threading.Event()
    calls: list[str] = []
    count = [0]
    spool_path = spool / "breadcrumbs.jsonl"

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - stdlib handler API
            assert self.path == LEAF_PATH
            calls.append(self.path)
            count[0] += 1
            if count[0] >= 2:
                poll_seen.set()
                assert release.wait(1)
            body = json.dumps(_payload(7 + count[0])).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    def writer():
        assert poll_seen.wait(1)
        with spool_path.open("ab") as handle:
            handle.write((json.dumps({
                "source": "controller", "message": "queue_callback", "created_ms": 1,
                "details": {"schema": "queue_readiness.v1", "phase": "entry", "outcome": "accepted", "private_detail": "redact"},
                "metadata": {"category": "queue.readiness", "event_type": "callback", "stage": "queue_readiness", "level": "info", "corr_id": "private-correlation"},
            }) + "\n").encode())
            handle.flush()
            os.fsync(handle.fileno())
        writer_done.set()
        release.set()

    writer_thread = threading.Thread(target=writer)
    writer_thread.start()
    try:
        config = _config(tmp_path, spool, api_base_url=f"http://127.0.0.1:{server.server_port}")
        result = runner.Runner(config).run()
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        server_thread.join(2)
        writer_thread.join(2)
    assert writer_done.is_set() and calls
    assert result["reader_outcome"] == "healthy"
    records = _trace(config.artifact_path)
    projections = [item["capture"]["projection"] for item in records if item.get("capture", {}).get("projection")]
    readiness = next(item["queue_readiness"] for item in projections if "queue_readiness" in item)
    assert readiness["event"] == "queue_callback"
    assert "private-correlation" not in config.artifact_path.read_text(encoding="utf-8")


def test_ordinary_capture_excludes_owner_projection_and_keeps_regular_rows(tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool)
    normal = {"source": "controller", "category": "queue.readiness", "event_type": "callback",
              "stage": "queue_readiness", "level": "info", "message": "queue_callback",
              "details": {"schema": "queue_readiness.v1", "phase": "entry", "outcome": "accepted"}}
    owner = {"source": "model_updater", "category": "model.progress.owners", "event_type": "breadcrumb",
             "stage": "publication", "level": "debug", "message": "active_owner_detail", "version": 2,
             "corr_id": "1" * 16, "details": {"schema": "active_progress_owner.v1", "owner_digest": "1" * 16,
                                                 "process_ref": "2" * 16, "status": {}, "publication": {"bytes": "123"}}}
    calls = []
    get = _opener(calls)

    def observe(request, timeout):
        response = get(request, timeout)
        if len(calls) == 2:
            with (spool / "breadcrumbs.jsonl").open("a", encoding="utf-8") as handle:
                for row in (normal, owner):
                    handle.write(json.dumps(row) + "\n")
        return response

    result = runner.Runner(config, opener=observe).run()
    assert result["reader_outcome"] == "healthy"
    text = config.artifact_path.read_text(encoding="utf-8")
    assert "active_owner_progress" not in text and "active_progress_owner.v1" not in text
    spool_records = [row["capture"] for row in _trace(config.artifact_path) if row["event"] == "spool"]
    assert any(row.get("projection", {}).get("queue_readiness", {}).get("event") == "queue_callback"
               for row in spool_records)
    assert sum(row.get("records", 0) for row in spool_records if row["state"] == "unsupported") == 1


def test_failure_after_sink_creation_writes_fixed_terminal_without_raw_error(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool)

    def failing_opener(request, timeout):
        assert request.method == "GET"
        raise TimeoutError("private transport detail")

    with pytest.raises(TimeoutError):
        runner.Runner(config, opener=failing_opener).run()
    text = config.artifact_path.read_text(encoding="utf-8")
    assert "private transport detail" not in text
    terminal = _trace(config.artifact_path)[-1]
    assert terminal["event"] == "terminal"
    assert terminal["phase"] == "finished"
    assert terminal["completion_proven"] is False
    records = _trace(config.artifact_path)
    assert not any(item["event"] == "capture_started" for item in records)
    assert terminal["capture_start_utc_ms"] is None
    assert terminal["capture_start_monotonic_ms"] is None
    assert terminal["capture_end_utc_ms"] > 0
    assert terminal["capture_end_monotonic_ms"] > 0
    assert terminal["target_outcome"] == "read_failure"


def test_config_digest_is_immutable_during_passive_window(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    key = tmp_path / "key"
    key.write_text("private-credential", encoding="utf-8")
    key.chmod(0o600)
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps({
        "selector": {"pair": {"id": PAIR, "name": "Pair"}, "root": {"id": ROOT, "name": "Incoming"}, "leaf_id": LEAF, "leaf_name": "leaf.bin"},
        "key_path": str(key), "spool_path": str(spool), "artifact_path": str(tmp_path / "capture.jsonl"),
    }), encoding="utf-8")
    config_path.chmod(0o600)
    config = runner.Config.from_path(config_path)
    changed = [False]

    def opener(request, timeout):
        if not changed[0]:
            changed[0] = True
            config_path.write_text(config_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
        return Response(200, json.dumps(_payload()).encode())

    with pytest.raises(runner.CaptureError, match="protected config changed"):
        runner.Runner(config, opener=opener).run()
    assert _trace(config.artifact_path)[-1]["event"] == "terminal"


def test_owner_window_without_finalized_owner_samples_stays_incomplete(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "OWNER_WINDOW_SECONDS", 0.5)
    monkeypatch.setattr(runner, "OWNER_READY_WAIT_SECONDS", 0.2)
    spool = _spool(tmp_path)
    config_path = _owner_capture_config(tmp_path, spool)
    config = runner.Config.from_path(config_path)
    key = tmp_path / "key"
    blocks = config.owner_window.directory
    artifact = config.artifact_path
    calls = []
    get = _opener(calls, expected_path=ROOTS_PATH, payload_factory=_root_payload)

    def observe(request, timeout):
        response = get(request, timeout)
        if len(calls) == 2:
            # A useful, finalized ordinary record cannot establish selected-owner readiness.
            record = {"source": "controller", "category": "controller", "stage": "command", "level": "info",
                      "event_type": "diagnostic", "message": "ordinary_status", "version": 1,
                      "created_ms": time.time_ns() // 1_000_000, "session_id": "session-1", "details": {}}
            with (spool / "breadcrumbs.jsonl").open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record) + "\n")
        return response

    with pytest.raises(runner.CaptureError, match="cutoff before selected roots were ready"):
        runner.Runner(config, opener=observe).run()
    assert len(calls) >= 2 and not list(blocks.iterdir())
    records = _trace(artifact)
    assert not any(row["event"] == "owner_window_ready" for row in records)
    assert records[-1]["event"] == "terminal" and records[-1]["outcome"] == "failure"
    assert records[-1]["capture"]["bytes_read"] > 0
    assert {path.name for path in tmp_path.iterdir()} == {"breadcrumbs", "blocks", "capture.jsonl", "config.json", "key"}

    key.rename(tmp_path / "not-at-configured-path")
    config = runner.Config.from_path(config_path, verify_only=True)
    verified = runner.verify_output(config)
    assert verified["outcome"] == "incomplete" and not verified["ready_record_verified"]
    assert verified["acknowledged_blocks"] == verified["uncommitted_blocks"] == 0
    original = artifact.read_bytes()
    assert original.endswith(b"\n")
    artifact.write_bytes(original[:-1])
    with pytest.raises(runner.CaptureError, match="LF-terminated"):
        runner.verify_output(config)


@pytest.mark.parametrize("case", ["completed-prefix", "wrong-selector", "stop-with-success", "clean-success"])
def test_frozen_target_terminal_is_diagnostic_only(monkeypatch, tmp_path, case):
    monkeypatch.setattr(runner, "OWNER_WINDOW_SECONDS", 1.0)
    spool = _spool(tmp_path)
    config_path = _owner_capture_config(tmp_path, spool)
    config = runner.Config.from_path(config_path)
    mode = config.owner_window
    binding, = mode.bindings
    sink = runner._OwnerWindowSink(config.artifact_path, custody=True)
    capture = runner.Runner(config)
    capture.sink = sink
    started_utc = time.time_ns() // 1_000_000 - 20
    started_mono = time.monotonic_ns() // 1_000_000 - 20
    with runner.BreadcrumbSpoolCapture(spool, sink, max_records=config.max_records,
                                       max_output_bytes=config.max_output_bytes, block_directory=mode.directory,
                                       owner_bindings={binding.owner_ref: binding.process_ref}) as reader:
        reader.start()
        capture._event("capture_started", phase="capture", capture_start_utc_ms=started_utc,
                       capture_start_monotonic_ms=started_mono)
        proof = runner._OwnerWindowProof(mode, reader, started_utc)
        try:
            proof.bind_custody(config, sink)
            owner = {"source": "model_updater", "category": "model.progress.owners", "event_type": "breadcrumb",
                     "stage": "publication", "level": "info", "message": "active_owner_progress", "version": 1,
                     "session_id": "session-1", "created_ms": started_utc + 1, "corr_id": binding.owner_ref,
                     "details": {"schema": "active_progress_owner.v1", "owner": "owner_active",
                                 "owner_digest": binding.owner_ref, "process_ref": binding.process_ref, "producer_rejected": 0,
                                 "status": dict.fromkeys(("owners_omitted", "retiring_omitted", "status_rows_omitted"), 0),
                                 "publication": {"monotonic_ms": started_mono + 1, "job_match": True}}}
            (spool / "breadcrumbs.jsonl").write_bytes(runner._wire(owner))
            assert reader.poll() == 1 and proof.try_commit_ready()
            sample = {"selector_hash": config.selector_hash, "leaf_hash": config.leaf_hash, "model_version": 7,
                      "target_verified": True, "request_index": proof.committed, "workload_hash": proof.digest[:16],
                      "capture": proof.latest[binding.owner_ref]}
            capture._event("owner_window_sample", phase="capture", response_monotonic_ms=started_mono + 5, **sample)
            capture._event("owner_window_ready", phase="capture", target_verified=True, request_index=1,
                           utc_ms=started_utc + 6, monotonic_ms=started_mono + 6, **proof.custody_checkpoint())

            if case != "clean-success":
                stopped = case == "stop-with-success"
                identity = {"selector_hash": config.selector_hash, "leaf_hash": config.leaf_hash}
                observed_at = started_mono + 100
                capture._event("model_get_response", phase="model_poll", model_version=7, status_code=200,
                               response_monotonic_ms=observed_at, **identity)
                record, = _root_payload(state="default" if stopped else "downloaded",
                                        explicitly_stopped=stopped)["records"]
                snapshot = runner._model_snapshot(identity, 7, record)
                snapshot["visible_state"] = runner._visible_state(snapshot)
                if case == "wrong-selector":
                    identity["selector_hash"] = "f" * 16
                capture._event("model_snapshot", phase="model_poll", model_version=7, model_snapshot=snapshot,
                               response_monotonic_ms=observed_at, **identity)
                capture._event("target_terminal", phase="target_watch", outcome="failure" if stopped else "success",
                               target_outcome="stopped" if stopped else "completed", target_visible_state=snapshot["visible_state"],
                               target_explicitly_stopped=stopped, target_first_sample_monotonic_ms=observed_at,
                               target_last_sample_monotonic_ms=observed_at, target_expected_interval_ms=10,
                               target_max_gap_ms=5010, target_max_observed_gap_ms=0, target_gap_count=0)

            if case in {"stop-with-success", "clean-success"}:
                reader.stop()
                stopped = proof.verify_stop(config.artifact_path)
                capture._event("owner_window_final_sample", phase="capture", response_monotonic_ms=started_mono + 990, **sample)
                capture._event("terminal", phase="finished", capture=stopped, capture_start_utc_ms=started_utc,
                               capture_start_monotonic_ms=started_mono, capture_end_utc_ms=started_utc + 1000,
                               capture_end_monotonic_ms=started_mono + 1000, model_outcome="observed", reader_outcome="healthy",
                               target_gap_count=0, completion_proven=False, **proof.custody_checkpoint())
            digest = proof.digest
        finally:
            proof.close()

    config.key_path.rename(tmp_path / "unused-key")
    spool.rename(tmp_path / "unused-spool")
    frozen = runner.Config.from_path(config_path, verify_only=True)
    if case == "wrong-selector":
        with pytest.raises(runner.CaptureError, match="does not bind to its scoped model observation"):
            runner.verify_output(frozen)
    elif case == "stop-with-success":
        with pytest.raises(runner.CaptureError, match="terminal does not prove complete coverage"):
            runner.verify_output(frozen)
    else:
        verified = runner.verify_output(frozen)
        assert verified["acknowledged_block_sha256"] == digest and verified["acknowledged_blocks"] == 1
        assert verified["ready_record_verified"] is True and verified["uncommitted_blocks"] == 0
        assert verified["completion_proven"] is False
        assert verified["capture_complete"] is (case == "clean-success")
        assert verified["outcome"] == ("success" if case == "clean-success" else "incomplete")


def _target_payload(version: int, *, state: str, coverage: bool = False, progress: int = 0,
                    transferred: int = 0, display_transferred: int | None = None,
                    explicitly_stopped: bool = False) -> dict[str, object]:
    payload = _payload(version)
    record = payload["records"][0]
    record.update({
        "file_id": ROOT, "name": "Incoming", "path_pair_id": PAIR,
        "state": state, "complete_local_coverage": coverage,
        "download_progress": progress, "transferred_size": transferred,
        "display_size_total": 12,
        "display_transferred_size": display_transferred,
        "explicitly_stopped": explicitly_stopped,
        "remote_has_transferable_content": True,
    })
    return payload


def test_visible_local_only_matches_immutable_controller_predicate():
    app_python = Path("/app-python")
    if not (app_python / "controller" / "controller.py").is_file():
        pytest.skip("immutable app source is not mounted")
    sys.path.insert(0, str(app_python))
    from controller.controller import Controller
    from model import ModelFile

    file = ModelFile("root", False)
    file.local_present = True
    file.remote_has_transferable_content = False
    file.complete_local_coverage = True
    snapshot = {
        "state": "default", "local_present": True,
        "remote_has_transferable_content": False,
        "complete_local_coverage": True, "explicitly_stopped": False,
    }
    assert runner._visible_state(snapshot) == Controller._model_record_visible_state(file) == "local_only"


def test_watched_root_reports_controller_visible_completion_separately_from_capture(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    def payload(version):
        # The selected root remains raw DEFAULT, but Controller renders it as
        # downloaded only because complete coverage is established.
        return _target_payload(version, state="default", coverage=True, progress=100,
                               transferred=12, display_transferred=12)

    result = runner.Runner(config, opener=_opener(
        calls, versions=[7, 8], expected_path=ROOTS_PATH, payload_factory=payload,
    )).run()

    assert result["outcome"] == "success"
    assert result["completion_proven"] is False
    assert result["target_outcome"] == "completed"
    assert result["target_visible_state"] == "downloaded"
    assert result["target_first_sample_monotonic_ms"] > 0
    records = _trace(config.artifact_path)
    started = next(index for index, item in enumerate(records) if item["event"] == "capture_started")
    target_terminal = next(index for index, item in enumerate(records) if item["event"] == "target_terminal")
    finished = next(index for index, item in enumerate(records) if item["event"] == "terminal")
    assert started < target_terminal < finished
    snapshot = next(item["model_snapshot"] for item in records if item["event"] == "model_snapshot")
    assert snapshot["state"] == "default" and snapshot["visible_state"] == "downloaded"


def test_stopped_is_reported_then_polling_continues_to_downloaded(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []

    def payload(version):
        if version == 8:
            return _target_payload(version, state="default", progress=100, transferred=12,
                                   display_transferred=12, coverage=False)
        return _target_payload(version, state="default", progress=100, transferred=12,
                               display_transferred=12, coverage=True)

    result = runner.Runner(config, opener=_opener(
        calls, versions=[7, 8, 9], expected_path=ROOTS_PATH, payload_factory=payload,
    )).run()
    assert result["target_outcome"] == "completed"
    terminals = [item for item in _trace(config.artifact_path) if item["event"] == "target_terminal"]
    assert [item["target_outcome"] for item in terminals[:2]] == ["stopped", "completed"]
    assert len(calls) >= 4  # initial receipt, stopped sample, recovered sample, continued bounded capture


def test_target_deadline_and_stopped_rollback_are_not_capture_success(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []
    result = runner.Runner(config, opener=_opener(
        calls, expected_path=ROOTS_PATH,
        payload_factory=lambda version: _target_payload(version, state="downloading", progress=10, transferred=1),
    )).run()
    assert result["outcome"] == "success"
    assert result["target_outcome"] == "deadline"
    assert result["completion_proven"] is False
    terminal = _trace(config.artifact_path)[-1]
    assert terminal["outcome"] == "success" and terminal["target_outcome"] == "deadline"
    downloading = next(item["model_snapshot"] for item in _trace(config.artifact_path) if item["event"] == "model_snapshot")
    assert downloading["state"] == "downloading"


def test_explicit_stop_and_post_completion_rollback_remain_distinct(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls: list[str] = []
    stopped = runner.Runner(config, opener=_opener(
        calls, expected_path=ROOTS_PATH,
        payload_factory=lambda version: _target_payload(version, state="default", coverage=True,
                                                         progress=100, transferred=12,
                                                         display_transferred=12, explicitly_stopped=True),
    )).run()
    assert stopped["target_outcome"] == "stopped"
    assert stopped["target_explicitly_stopped"] is True

    rollback_config = _config(tmp_path / "rollback", _spool(tmp_path / "rollback"), selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls.clear()
    def rollback_payload(version):
        return _target_payload(version, state="default", coverage=version == 8,
                               progress=100 if version == 8 else 0,
                               transferred=12 if version == 8 else 0,
                               display_transferred=12 if version == 8 else 0)
    rollback = runner.Runner(rollback_config, opener=_opener(
        calls, versions=[7, 8, 9], expected_path=ROOTS_PATH, payload_factory=rollback_payload,
    )).run()
    assert rollback["target_outcome"] == "rollback"

    byte_drop_config = _config(tmp_path / "byte-drop", _spool(tmp_path / "byte-drop"), selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls.clear()
    def byte_drop_payload(version):
        if version == 8:
            return _target_payload(version, state="downloading", progress=50, transferred=10)
        return _target_payload(version, state="default", progress=20, transferred=4,
                               explicitly_stopped=False)
    runner.Runner(byte_drop_config, opener=_opener(
        calls, versions=[7, 8, 9], expected_path=ROOTS_PATH, payload_factory=byte_drop_payload,
    )).run()
    terminal_outcomes = [item["target_outcome"] for item in _trace(byte_drop_config.artifact_path)
                         if item["event"] == "target_terminal"]
    assert "stopped" in terminal_outcomes and "rollback" in terminal_outcomes


def test_poll_failure_reports_selector_unknown_and_sample_gap(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "POLL_CADENCE_SECONDS", 0.01, raising=False)
    monkeypatch.setattr(runner, "LEAF_GET_TIMEOUT_SECONDS", 0.01, raising=False)
    monkeypatch.setattr(runner, "PASSIVE_WINDOW_SECONDS", 0.12, raising=False)
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls = [0]

    def opener(request, timeout):
        calls[0] += 1
        if calls[0] == 3:
            time.sleep(0.04)
        return Response(200, json.dumps(_target_payload(calls[0], state="downloading", progress=5, transferred=1)).encode())

    result = runner.Runner(config, opener=opener).run()
    assert result["target_outcome"] == "deadline"
    assert result["target_gap_count"] >= 1
    assert result["target_max_observed_gap_ms"] > result["target_max_gap_ms"]

    bad_spool = _spool(tmp_path / "bad")
    bad_config = _config(tmp_path / "bad", bad_spool, selector={
        "pair": {"id": PAIR, "name": "Pair"},
        "root": {"id": ROOT, "name": "Incoming"},
        "leaf_id": ROOT, "leaf_name": "Incoming",
    })
    calls[0] = 0

    def selector_failure(request, timeout):
        calls[0] += 1
        payload = _root_payload(calls[0]) if calls[0] == 1 else _payload(calls[0])
        return Response(200, json.dumps(payload).encode())

    failed = runner.Runner(bad_config, opener=selector_failure).run()
    assert failed["target_outcome"] == "selector_unknown"
    assert failed["target_first_sample_monotonic_ms"] is None


def test_missing_physical_is_observed_distinct_from_not_configured(monkeypatch, tmp_path):
    spool = _spool(tmp_path)
    config = _config(tmp_path, spool, physical_path=str(tmp_path / "not-present.bin"))
    result = runner.Runner(config, opener=_opener([])).run()
    assert result["physical_outcome"] == "absent"
