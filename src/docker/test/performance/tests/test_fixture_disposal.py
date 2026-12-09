"""Exercise the lab entrypoint with an isolated, stateful Docker CLI fixture."""

import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

import pytest


PERF_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PERF_DIR))

from dispose_fixture import DisposalError, SERVICE_VOLUMES, check_config


PROJECT = "seedsync-perf-test"
RUN = "sealed-lab-run"
RUN_LABEL = "io.seedsync.performance-lab.run"
COMPOSE = "com.docker.compose."
VOLUMES = {"perf_local_fixture", "perf_remote_fixture", "perf_config"}
NETWORK = f"{PROJECT}_default"
NETWORK_ID = "c" * 64
APP_ID = "a" * 64
REMOTE_ID = "b" * 64

FAKE_DOCKER = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
database = Path(os.environ["LAB_TEST_DOCKER_STATE"])
state = json.loads(database.read_text())
args = sys.argv[1:]
bound_context = None
if args[:2] == ["--context", "isolated"]:
    bound_context = args[1]
    args = args[2:]
with Path(os.environ["LAB_TEST_DOCKER_CALLS"]).open("a") as log:
    log.write(json.dumps([bound_context, *args] if args[0] == "compose" else args) + "\\n")
key = args[:2]
if key == ["context", "show"]:
    print(state.get("default_context", "isolated"))
elif key == ["context", "inspect"]:
    print(json.dumps(state["endpoint"] if args[2] == "isolated" else "ssh://example.invalid"))
elif key[0] == "compose":
    assert bound_context == os.environ.get("DOCKER_CONTEXT") == "isolated"
    if args[-3:] == ["config", "--format", "json"]:
        print(os.environ["LAB_TEST_COMPOSE_CONFIG"])
        state["default_context"] = "external"
        database.write_text(json.dumps(state))
    else:
        assert any(command in args for command in ("up", "stop", "ps"))
elif key[0] == "info":
    print(state["daemon"])
elif key == ["volume", "ls"]:
    assert "dangling=true" in args
    mounted = {mount.get("Name") for row in state["containers"].values() for mount in row["mounts"]}
    print("\\n".join(name for name in state["volumes"] if name not in mounted))
elif key == ["volume", "inspect"]:
    if args[2] not in state["volumes"]:
        print()
        raise SystemExit(f"get {args[2]}: no such volume")
    print(json.dumps(state["volumes"][args[2]]))
elif key == ["network", "ls"]:
    assert "dangling=true" in args
    used = {name for row in state["containers"].values() for name in row["networks"]}
    for net in state["networks"].values():
        if net["Name"] not in used and not net["Containers"]:
            print(net["Id"])
elif key == ["network", "inspect"]:
    selected = next((net for net in state["networks"].values() if net["Name"] == args[2]), None)
    if selected is None:
        print()
        raise SystemExit(f"network {args[2]} not found")
    print(json.dumps(selected))
elif key == ["container", "ls"]:
    filters = [args[i+1] for i, flag in enumerate(args) if flag == "--filter"]
    assert filters
    for row in state["containers"].values():
        facts = ({f"label={name}={value}" for name, value in row["labels"].items()}
                 | {f"volume={mount.get('Name')}" for mount in row["mounts"]}
                 | {f"network={name}" for name in row["networks"]})
        if facts.intersection(filters):
            print(row["id"])
elif key == ["container", "inspect"]:
    name = args[4]
    selected = next((row for row in state["containers"].values() if row["name"] == "/" + name), None)
    if selected is None:
        print()
        raise SystemExit(f"No such container: {name}")
    print(json.dumps(selected))
elif key[1] == "rm" and key[0] in {"container", "volume", "network"}:
    for identifier in args[2:]:
        del state[key[0] + "s"][identifier]
    database.write_text(json.dumps(state))
else:
    raise SystemExit("unexpected fake Docker command: " + str(args))
"""


def labels(**labels):
    return {RUN_LABEL: RUN, COMPOSE + "project": PROJECT, **{COMPOSE + key: value for key, value in labels.items()}}


def container(service, identifier, mounts):
    return {
        "id": identifier,
        "name": f"/{PROJECT}-{service}-1",
        "labels": labels(**{"service": service, "container-number": "1", "oneoff": "False"}),
        "state": {"Status": "exited", "Running": False, "Paused": False, "Restarting": False},
        "mounts": [{"Type": "volume", "Name": f"{PROJECT}_{key}", "Destination": target, "RW": True}
                   for key, target in mounts],
        "ports": {"8800/tcp": [{"HostIp": "127.0.0.1", "HostPort": "19190"}]} if service == "app" else None,
        "networks": {NETWORK: {"NetworkID": NETWORK_ID}},
    }


@pytest.fixture
def disposable_lab(tmp_path):
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("Bash is required for the lab entrypoint")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(FAKE_DOCKER, encoding="utf-8", newline="\n")
    docker.chmod(stat.S_IRWXU)
    git = bin_dir / "git"
    git.write_text(
        '#!/bin/sh\n[ "$1" = "-C" ] && [ "$3" = "rev-parse" ] && [ "$4" = "--show-toplevel" ] || exit 1\n'
        'cd "$2" && pwd\n', encoding="utf-8", newline="\n",
    )
    git.chmod(stat.S_IRWXU)
    database = tmp_path / "containers.json"
    commands = tmp_path / "commands.jsonl"
    artifacts = tmp_path / RUN
    artifacts.mkdir()
    (artifacts / "run-manifest.json").write_text(json.dumps({
        "schema": "seedsync.performance-lab.run.v1",
        "project_digest": hashlib.sha256(PROJECT.encode()).hexdigest(),
        "run_id_digest": hashlib.sha256(RUN.encode()).hexdigest(),
    }), encoding="utf-8")
    (artifacts / "fixture-manifest.json").write_text(
        '{"schema":"seedsync.performance-lab.fixture.v1"}', encoding="utf-8",
    )
    state = {
        "endpoint": "unix:///var/run/docker.sock",
        "daemon": "disposable-test-daemon",
        "containers": {
            APP_ID: container("app", APP_ID, [
                ("perf_config", "/config"), ("perf_local_fixture", "/mounts"),
                ("perf_local_fixture", "/downloads"),
            ]),
            REMOTE_ID: container("remote", REMOTE_ID, [("perf_remote_fixture", "/home/remoteuser/files")]),
        },
        "volumes": {f"{PROJECT}_{volume}": {
            "Name": f"{PROJECT}_{volume}", "Driver": "local", "Scope": "local", "CreatedAt": "2026-01-01T00:00:00Z",
            "Labels": labels(volume=volume),
        } for volume in VOLUMES},
        "networks": {NETWORK_ID: {
            "Name": NETWORK, "Id": NETWORK_ID, "Driver": "bridge", "Scope": "local",
            "Labels": labels(network="default"), "Containers": {},
        }},
    }
    database.write_text(json.dumps(state), encoding="utf-8")
    env = dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}", PERF_PROJECT=PROJECT,
               PERF_RUN_ID=RUN, PERF_ARTIFACT_ROOT=str(tmp_path), LAB_TEST_DOCKER_STATE=str(database),
               LAB_TEST_DOCKER_CALLS=str(commands))
    for key in ("PERF_IMAGE", "PERF_EXTERNAL_NETWORK", "DOCKER_HOST", "DOCKER_CONTEXT"):
        env.pop(key, None)

    def invoke(*args, **changes):
        return subprocess.run(
            [bash, str(PERF_DIR / "lab.sh"), *args], env=dict(env, **changes),
            capture_output=True, text=True, timeout=30, check=False,
        )

    def removals():
        if not commands.exists():
            return []
        return [call for line in commands.read_text().splitlines() if (call := json.loads(line))[1:2] == ["rm"]]

    return invoke, removals, database, artifacts, state


def test_disposal_plan_and_exact_approved_execute(disposable_lab):
    invoke, removals, database, artifacts, state = disposable_lab
    plan = invoke("disposal-plan")
    assert plan.returncode == 0, plan.stderr
    approved = json.loads(plan.stdout)
    assert approved["project"] == PROJECT and approved["run"] == RUN
    assert {row["id"] for row in approved["containers"]} == {APP_ID, REMOTE_ID}
    assert {row["name"] for row in approved["volumes"]} == {f"{PROJECT}_{name}" for name in VOLUMES}
    assert approved["networks"] == [{"name": NETWORK, "id": NETWORK_ID}]
    assert removals() == []
    assert json.loads(database.read_text()) == state
    original_evidence = {path.name: path.read_bytes() for path in artifacts.iterdir()}
    assert len(original_evidence) == 2

    refused = invoke("dispose", "0" * 64)
    assert refused.returncode == 2 and "does not match" in refused.stderr
    assert removals() == []

    result = invoke("dispose", approved["digest"])
    assert result.returncode == 0, result.stderr
    assert removals() == [
        ["container", "rm", APP_ID, REMOTE_ID],
        ["volume", "rm", *(f"{PROJECT}_{name}" for name in sorted(VOLUMES))],
        ["network", "rm", NETWORK_ID],
    ]
    assert all((artifacts / name).read_bytes() == payload for name, payload in original_evidence.items())
    receipt, = artifacts.glob("disposal-*.jsonl")
    assert json.loads(receipt.read_text().splitlines()[-1]) == {"complete": True}


@pytest.mark.parametrize("negative", ["foreign volume", "foreign network", "foreign endpoint", "wrong label",
                                      "wrong volume label", "active", "stale daemon", "extra app bind"])
def test_disposal_refuses_drift_and_foreign_ownership(disposable_lab, negative):
    invoke, removals, database, artifacts, state = disposable_lab
    approved = invoke("disposal-plan")
    assert approved.returncode == 0, approved.stderr
    fingerprint = json.loads(approved.stdout)["digest"]
    app = state["containers"][APP_ID]
    if negative == "wrong label":
        app["labels"][RUN_LABEL] = "different-run"
    elif negative == "wrong volume label":
        state["volumes"][f"{PROJECT}_perf_config"]["Labels"][RUN_LABEL] = "different-run"
    elif negative == "active":
        app["state"].update(Status="running", Running=True)
    elif negative == "stale daemon":
        state["daemon"] = "replacement-daemon"
    elif negative == "extra app bind":
        app["mounts"].append({"Type": "bind", "Destination": "/unrelated", "RW": False})
    elif negative == "foreign endpoint":
        state["networks"][NETWORK_ID]["Containers"]["d" * 64] = {}
    else:
        other = copy.deepcopy(app)
        identity = "d" * 64
        other.update(id=identity, name="/other-fixture", labels={}, mounts=[], networks={})
        if negative == "foreign volume":
            other["mounts"] = app["mounts"]
        else:
            other["networks"] = app["networks"]
        state["containers"][identity] = other
    database.write_text(json.dumps(state), encoding="utf-8")
    refused = invoke("dispose", fingerprint)
    assert refused.returncode == 2, refused.stderr
    assert removals() == []
    assert not list(artifacts.glob("disposal-*.jsonl"))


def test_disposal_excludes_default_and_external_endpoints(disposable_lab):
    invoke, removals, database, _, state = disposable_lab
    assert "non-default" in invoke("disposal-plan", PERF_PROJECT="seedsync-performance-lab").stderr
    assert "explicit PERF_RUN_ID" in invoke("disposal-plan", PERF_RUN_ID="").stderr
    assert "external networks" in invoke("disposal-plan", PERF_EXTERNAL_NETWORK="shared").stderr
    state["endpoint"] = "ssh://example.invalid"
    database.write_text(json.dumps(state), encoding="utf-8")
    assert "local Docker endpoint" in invoke("disposal-plan").stderr
    assert removals() == []


def test_disposal_can_plan_an_incomplete_fixture(disposable_lab):
    invoke, removals, _, artifacts, _ = disposable_lab
    fixture_manifest = artifacts / "fixture-manifest.json"
    fixture_manifest.rename(artifacts / "unpublished-fixture.json")
    planned = invoke("disposal-plan")
    assert planned.returncode == 0, planned.stderr
    assert json.loads(planned.stdout)["evidence"]["fixture"] is None
    assert removals() == []


def test_disposal_without_digest_plans_and_executes_in_one_call(disposable_lab):
    invoke, removals, _, artifacts, _ = disposable_lab
    result = invoke("dispose")
    assert result.returncode == 0, result.stderr
    assert [operation[:2] for operation in removals()] == [["container", "rm"], ["volume", "rm"], ["network", "rm"]]
    receipt, = artifacts.glob("disposal-*.jsonl")
    inspection = json.loads(receipt.read_text().splitlines()[0])
    assert len(inspection["plan_digest"]) == 64
    assert {row["id"] for row in inspection["plan"]["containers"]} == {APP_ID, REMOTE_ID}


def configured_compose():
    config = {
        "name": PROJECT,
        "services": {service: {
            "image": f'{service if service != "config_seed" else "fixture"}:test',
            "labels": {RUN_LABEL: RUN}, "networks": {"default": None},
            "volumes": [{"type": "volume", "source": volume, "target": target} for target, volume in mounts.items()],
        } for service, mounts in SERVICE_VOLUMES.items()},
        "volumes": {volume: {"name": f"{PROJECT}_{volume}", "labels": {RUN_LABEL: RUN}} for volume in VOLUMES},
        "networks": {"default": {"name": NETWORK, "labels": {RUN_LABEL: RUN}}},
    }
    config["services"]["app"]["ports"] = [{"host_ip": "127.0.0.1", "target": 8800, "published": "19190"}]
    config["services"]["remote"]["build"] = {
        "context": str(PERF_DIR.parents[3]), "dockerfile": "src/docker/test/performance/remote.Dockerfile",
    }
    return config


def test_disposable_compose_keeps_configured_images_and_remote_recipe(monkeypatch, tmp_path):
    monkeypatch.setenv("PERF_IMAGE", "app:test")
    monkeypatch.setenv("PERF_FIXTURE_IMAGE", "fixture:test")
    monkeypatch.setenv("PERF_REMOTE_IMAGE", "remote:test")
    config = configured_compose()
    check_config(config, PROJECT, RUN)
    for service in ("app", "fixture", "config_seed", "remote"):
        changed = copy.deepcopy(config)
        changed["services"][service]["image"] = "foreign:latest"
        with pytest.raises(DisposalError, match="configured image"):
            check_config(changed, PROJECT, RUN)
    for override in ({"context": str(tmp_path)}, {"dockerfile": "another.Dockerfile"}, {"args": {"EXTRA": "1"}}):
        changed = copy.deepcopy(config)
        changed["services"]["remote"]["build"].update(override)
        with pytest.raises(DisposalError, match="remote overrides"):
            check_config(changed, PROJECT, RUN)


def test_disposable_compose_pins_the_validated_local_context(disposable_lab):
    invoke, _, database, _, state = disposable_lab
    env = {"PERF_IMAGE": "app:test", "PERF_FIXTURE_IMAGE": "fixture:test", "PERF_REMOTE_IMAGE": "remote:test",
           "PERF_DISPOSABLE": "on", "LAB_TEST_COMPOSE_CONFIG": json.dumps(configured_compose())}
    start = invoke("start", **env)
    assert start.returncode == 0, start.stderr
    assert json.loads(database.read_text())["default_context"] == "external"
    forbidden_stop = invoke("stop", **env)
    assert forbidden_stop.returncode == 2 and "local Docker endpoint" in forbidden_stop.stderr
    database.write_text(json.dumps(state), encoding="utf-8")
    stop = invoke("stop", **env)
    assert stop.returncode == 0, stop.stderr
    calls = [json.loads(line) for line in (database.parent / "commands.jsonl").read_text().splitlines()]
    operations = [call for call in calls if call[1:2] == ["compose"]]
    assert [call[0] for call in operations if any(verb in call for verb in ("config", "up", "stop"))] == [
        "isolated", "isolated", "isolated",
    ]
