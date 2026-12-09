"""Plan and execute exact disposal of an explicitly disposable local lab run."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


RUN_LABEL = "io.seedsync.performance-lab.run"
COMPOSE = "com.docker.compose."
SLUG = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
DOCKER_ID = re.compile(r"[0-9a-f]{64}")
LOCAL_ENDPOINTS = {
    "unix:///var/run/docker.sock",
    "npipe:////./pipe/docker_engine",
    "npipe:////./pipe/dockerDesktopLinuxEngine",
}
VOLUMES = {"perf_config", "perf_local_fixture", "perf_remote_fixture"}
SERVICE_VOLUMES = {
    "app": {"/config": "perf_config", "/downloads": "perf_local_fixture", "/mounts": "perf_local_fixture"},
    "remote": {"/home/remoteuser/files": "perf_remote_fixture"},
    "fixture": {"/fixture/local": "perf_local_fixture", "/fixture/remote": "perf_remote_fixture"},
    "config_seed": {"/config": "perf_config"},
}
CONTAINER_FIELDS = (
    '{"id":{{json .Id}},"name":{{json .Name}},"labels":{{json .Config.Labels}},'
    '"state":{{json .State}},"mounts":{{json .Mounts}},'
    '"ports":{{json .HostConfig.PortBindings}},"networks":{{json .NetworkSettings.Networks}}}'
)


class DisposalError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise DisposalError(message)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def scope(project, run):
    require(SLUG.fullmatch(project) and project != "seedsync-performance-lab",
            "disposal requires an explicit non-default PERF_PROJECT")
    require(SLUG.fullmatch(run), "disposal requires an explicit PERF_RUN_ID")
    require(not os.environ.get("PERF_EXTERNAL_NETWORK"), "disposal excludes external networks")


def validate_ports(service, bindings):
    require(len(bindings) == (1 if service == "app" else 0)
            and all(host in {"127.0.0.1", "::1"} and target == "8800/tcp"
                    and port.isdecimal() and 0 < int(port) < 65536 for host, target, port in bindings),
            f"unexpected published ports on fixture service {service}")


def validate_mounts(service, mounts):
    volumes = {target: source for kind, source, target, _ in mounts if kind == "volume"}
    expected = SERVICE_VOLUMES[service]
    extras_allowed = service in {"fixture", "config_seed"}
    require(all(volumes.get(target) == volume for target, volume in expected.items())
            and set(volumes.values()) <= VOLUMES
            and (extras_allowed or volumes == expected),
            f"unexpected volumes on fixture service {service}")
    require(len({target for _, _, target, _ in mounts}) == len(mounts),
            f"duplicate mounts on fixture service {service}")
    for kind, _, target, read_only in mounts:
        require(kind == "volume" or (
            kind == "bind" and extras_allowed and (read_only or service == "fixture" and target == "/artifacts")
        ), f"unexpected mount on fixture service {service}")


def check_config(config, project, run):
    """Check the resolved Compose files before creating disposable resources."""
    require(config.get("name") == project, "unexpected effective Compose project")
    require(set(config["services"]) == set(SERVICE_VOLUMES), "unexpected fixture service set")
    require(set(config["volumes"]) == VOLUMES, "unexpected fixture volume set")
    require(set(config["networks"]) == {"default"}, "unexpected fixture network set")
    require(not config.get("configs") and not config.get("secrets"), "unexpected Compose configs or secrets")
    for volume, values in config["volumes"].items():
        require(values["name"] == f"{project}_{volume}" and not values.get("external")
                and values.get("driver", "local") == "local" and not values.get("driver_opts")
                and values.get("labels", {}).get(RUN_LABEL) == run,
                f"volume {volume} is not a disposable local fixture volume")
    network = config["networks"]["default"]
    require(network["name"] == f"{project}_default" and not network.get("external")
            and network.get("driver", "bridge") == "bridge" and network.get("labels", {}).get(RUN_LABEL) == run,
            "network is not the disposable owned default network")
    fixture_image = os.environ.get("PERF_FIXTURE_IMAGE") or "python:3.12-slim"
    images = {
        "app": os.environ["PERF_IMAGE"],
        "fixture": fixture_image,
        "config_seed": fixture_image,
        "remote": os.environ.get("PERF_REMOTE_IMAGE") or "seedsync/performance-lab-remote:local",
    }
    for service, values in config["services"].items():
        require(values["image"] == images[service], f"fixture service {service} overrides its configured image")
        build = values.get("build")
        if service == "remote":
            require(build and set(build) == {"context", "dockerfile"}
                    and Path(build["context"]).resolve() == Path(__file__).resolve().parents[4]
                    and build["dockerfile"] == "src/docker/test/performance/remote.Dockerfile",
                    "remote overrides the fixture build recipe")
        else:
            require(build is None, f"fixture service {service} overrides its configured image with a build")
        require(not values.get("container_name") and not values.get("network_mode")
                and not any(values.get(key) for key in ("external_links", "volumes_from", "ipc", "pid"))
                and set(values.get("networks", {})) == {"default"}
                and values.get("labels", {}).get(RUN_LABEL) == run,
                f"fixture service {service} has overrides outside the disposable topology")
        validate_mounts(service, [
            (mount["type"], mount.get("source"), mount["target"], mount.get("read_only", False))
            for mount in values.get("volumes", [])
        ])
        validate_ports(service, [
            (port.get("host_ip"), f'{port["target"]}/{port.get("protocol", "tcp")}', str(port.get("published", "")))
            for port in values.get("ports", [])
        ])


def read_docker(*args, missing=None):
    result = subprocess.run(("docker", *args), capture_output=True, text=True, encoding="utf-8", check=False)
    if result.returncode == 1 and missing and not result.stdout.strip() and result.stderr.strip().endswith(missing):
        return None
    operation = args[2:4] if args[0] == "--context" else args[:2]
    require(result.returncode == 0, f"Docker inventory command failed: {' '.join(operation)}")
    return result.stdout.strip()


def docker_context():
    # An explicit context keeps all subsequent operations on the inspected daemon.
    require(not os.environ.get("DOCKER_HOST"), "select a local Docker context without DOCKER_HOST")
    context = read_docker("context", "show")
    require(context, "Docker context is unavailable")
    endpoint = json.loads(read_docker("context", "inspect", context, "--format", "{{json .Endpoints.docker.Host}}"))
    require(endpoint in LOCAL_ENDPOINTS, "disposal requires a supported local Docker endpoint")
    return ("--context", context)


def inspect_project(context, project, run):
    prefix = f"{project}_"
    network_name = prefix + "default"
    raw_network = read_docker(*context, "network", "inspect", network_name, "--format", "{{json .}}",
                              missing=f"network {network_name} not found")
    network = json.loads(raw_network) if raw_network is not None else None
    if network is not None:
        labels = network.get("Labels") or {}
        require(DOCKER_ID.fullmatch(network["Id"]) and network["Name"] == network_name
                and network["Driver"] == "bridge" and network["Scope"] == "local"
                and labels.get(COMPOSE + "project") == project and labels.get(COMPOSE + "network") == "default"
                and labels.get(RUN_LABEL) == run,
                "fixture network labels or driver do not match the run")

    volumes = []
    for key in sorted(VOLUMES):
        name = prefix + key
        raw_volume = read_docker(*context, "volume", "inspect", name, "--format", "{{json .}}",
                                 missing=f"get {name}: no such volume")
        if raw_volume is None:
            continue
        volume = json.loads(raw_volume)
        labels = volume.get("Labels") or {}
        require(volume["Name"] == name and volume["Driver"] == "local" and volume["Scope"] == "local"
                and not volume.get("Options") and volume.get("CreatedAt") and labels.get(RUN_LABEL) == run
                and labels.get(COMPOSE + "project") == project and labels.get(COMPOSE + "volume") == key,
                f"fixture volume labels or driver do not match the run: {name}")
        volumes.append({"name": name, "created_at": volume["CreatedAt"]})

    owned = []
    for service in sorted(SERVICE_VOLUMES):
        name = f"{project}-{service}-1"
        raw_container = read_docker(*context, "container", "inspect", "--format", CONTAINER_FIELDS, name,
                                    missing=f"No such container: {name}")
        if raw_container is None:
            continue
        row = json.loads(raw_container)
        labels = row.get("labels") or {}
        mounts = row.get("mounts") or []
        attachments = row.get("networks") or {}
        require(DOCKER_ID.fullmatch(row["id"]) and row["name"] == f"/{name}"
                and labels.get(COMPOSE + "service") == service
                and labels.get(COMPOSE + "project") == project and labels.get(RUN_LABEL) == run
                and labels.get(COMPOSE + "container-number") == "1"
                and str(labels.get(COMPOSE + "oneoff")).lower() == "false",
                f"unexpected fixture container identity: {name}")
        state = row["state"]
        require(state["Status"] in {"exited", "created"}
                and not (state["Running"] or state["Paused"] or state["Restarting"]),
                f"fixture container is not stopped: {name}")
        require(network is not None and set(attachments) == {network_name}
                and attachments[network_name].get("NetworkID") in {"", network["Id"]},
                f"unexpected runtime network on fixture container: {name}")
        validate_mounts(service, [
            (mount["Type"], (mount.get("Name") or "").removeprefix(prefix), mount["Destination"], not mount["RW"])
            for mount in mounts
        ])
        require({mount.get("Name") for mount in mounts if mount["Type"] == "volume"}
                <= {volume["name"] for volume in volumes},
                f"unexpected runtime volume on fixture container: {name}")
        validate_ports(service, [
            (binding.get("HostIp"), target, str(binding.get("HostPort", "")))
            for target, bindings in (row.get("ports") or {}).items() for binding in bindings or []
        ])
        owned.append({"id": row["id"], "name": name, "service": service})

    own_ids = {row["id"] for row in owned}
    list_ids = (*context, "container", "ls", "--all", "--quiet", "--no-trunc")
    listed_project = read_docker(*list_ids, "--filter", f"label={COMPOSE}project={project}")
    require(set(listed_project.splitlines()) == own_ids, "project container set changed or includes other services")
    if volumes:
        filters = [item for volume in volumes for item in ("--filter", f'volume={volume["name"]}')]
        require(set(read_docker(*list_ids, *filters).splitlines()) <= own_ids,
                "a foreign container references a fixture volume")
    if network is not None:
        attached = read_docker(*list_ids, "--filter", f"network={network_name}")
        require((set(attached.splitlines()) | set(network.get("Containers") or {})) <= own_ids,
                "fixture network still has a foreign endpoint")
    if not owned:
        if volumes:
            require({volume["name"] for volume in volumes} <= set(read_docker(
                *context, "volume", "ls", "--filter", "dangling=true", "--format", "{{.Name}}",
            ).splitlines()), "fixture volume remains attached")
        if network is not None:
            require(network["Id"] in read_docker(*context, "network", "ls", "--no-trunc", "--filter",
                                                "dangling=true", "--format", "{{.ID}}").splitlines(),
                    "fixture network remains attached")
    return {
        "containers": sorted(owned, key=lambda row: row["name"]),
        "volumes": volumes,
        "networks": [{"name": network_name, "id": network["Id"]}] if network is not None else [],
    }


def plan(context, project, run, artifacts):
    evidence = {}
    for kind in ("run", "fixture"):
        try:
            payload = (artifacts / f"{kind}-manifest.json").read_bytes()
        except FileNotFoundError:
            if kind == "run":
                raise
            # A failed setup may have created resources before its fixture manifest.
            evidence[kind] = None
            continue
        manifest = json.loads(payload)
        require(manifest.get("schema") == f"seedsync.performance-lab.{kind}.v1",
                f"invalid retained {kind} manifest")
        if kind == "run":
            require(manifest.get("project_digest") == digest(project.encode())
                    and manifest.get("run_id_digest") == digest(run.encode()),
                    "run manifest does not match the requested project and run")
        evidence[kind] = digest(payload)

    daemon = read_docker(*context, "info", "--format", "{{.ID}}")
    require(daemon, "Docker daemon identity is unavailable")
    return {
        "schema": "seedsync.performance-lab.disposal.v1", "project": project, "run": run,
        "context": context[1], "daemon": daemon, "evidence": evidence,
        **inspect_project(context, project, run),
    }


def execute(selected, fingerprint, context, project, run, artifacts):
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=artifacts, prefix=f"disposal-{fingerprint}-", suffix=".jsonl", delete=False,
    ) as journal:
        journal.write(json.dumps({"plan_digest": fingerprint, "plan": selected}) + "\n")
        journal.flush()
        remaining = dict(selected)
        for group, command, identity in (
            ("containers", "container", "id"), ("volumes", "volume", "name"), ("networks", "network", "id"),
        ):
            targets = [row[identity] for row in remaining[group]]
            if not targets:
                continue
            require(plan(context, project, run, artifacts) == remaining, "fixture changed since planning")
            result = subprocess.run(("docker", *context, command, "rm", *targets),
                                    capture_output=True, check=False)
            journal.write(json.dumps({"group": group, "targets": targets, "exit": result.returncode}) + "\n")
            journal.flush()
            require(result.returncode == 0, f"Docker failed to remove fixture {group}. Review the receipt and replan.")
            remaining[group] = []
        require(plan(context, project, run, artifacts) == remaining, "fixture changed during disposal")
        journal.write('{"complete":true}\n')
    print(f"Disposed synthetic fixture resources. Receipt: {journal.name}")


def main(argv):
    require(len(argv) in {4, 5}, "invalid disposal arguments")
    project, run, artifact_dir, action, *arguments = argv
    scope(project, run)
    if action == "local-context" and not arguments:
        print(docker_context()[1])
        return
    if action == "check-config" and not arguments:
        check_config(json.load(sys.stdin), project, run)
        return
    require((action == "disposal-plan" and not arguments)
            or (action == "dispose" and (not arguments or DOCKER_ID.fullmatch(arguments[0]))),
            "usage: lab.sh disposal-plan | lab.sh dispose [DIGEST]")
    context = docker_context()
    artifacts = Path(artifact_dir).resolve(strict=True)
    selected = plan(context, project, run, artifacts)
    fingerprint = digest(json.dumps(selected, sort_keys=True, separators=(",", ":")).encode())
    if action == "disposal-plan":
        print(json.dumps({**selected, "digest": fingerprint}, indent=2))
        return
    require(not arguments or arguments[0] == fingerprint, "plan digest does not match the current exact fixture plan")
    if any(selected[group] for group in ("containers", "volumes", "networks")):
        execute(selected, fingerprint, context, project, run, artifacts)
    else:
        print("No disposable fixture resources remain.")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (DisposalError, OSError, KeyError, TypeError, json.JSONDecodeError) as error:
        print(f"Disposal refused: {error}", file=sys.stderr)
        sys.exit(2)
