# Copyright 2026, SeedSync Contributors, All rights reserved.

from common import Args, Config, PathPairManager

from .errors import ControllerError


def _uses_lftp_ftps(lftp: Config.Lftp | None) -> bool:
    return getattr(lftp, "transfer_backend", "lftp") == "lftp" and getattr(lftp, "protocol", "sftp") == "ftps"


def startup_passwords(lftp: Config.Lftp) -> tuple[str | None, str | None]:
    ssh = None if lftp.use_ssh_key else lftp.remote_password
    return ssh, lftp.remote_password if _uses_lftp_ftps(lftp) else ssh


def missing_startup_fields(
        config: Config, args: Args | None = None, path_pair_manager: PathPairManager | None = None,
) -> tuple[str, ...]:
    try:
        # Legacy roots remain required when the configured pairs are unavailable.
        has_enabled_pairs = path_pair_manager is not None and bool(list(path_pair_manager.get_enabled_pairs() or ()))
    except Exception:
        has_enabled_pairs = False

    missing: list[str] = []

    def add(section: str, values: object, *fields: str, default: str | None = None) -> None:
        for field in fields:
            value = getattr(values, field, default)
            if value is None or (isinstance(value, str) and (not value.strip() or value == "<replace me>")):
                missing.append(f"{section}.{field}")

    lftp = getattr(config, "lftp", None)
    controller = getattr(config, "controller", None)
    ftps = _uses_lftp_ftps(lftp)
    # Lftp and the scanners still require an SSH username with key-based auth.
    add("Lftp", lftp, "remote_address", "remote_username")
    add("Lftp", lftp, "protocol", default="sftp")
    if getattr(lftp, "use_ssh_key", None) is False or ftps:
        add("Lftp", lftp, "remote_password")
    if ftps:
        add("Lftp", lftp, "remote_ftp_port")
    add("Lftp", lftp, "remote_port", "remote_path_to_scan_script", "use_ssh_key", "use_temp_file",
        "num_max_parallel_downloads", "num_max_parallel_files_per_download", "num_max_connections_per_root_file",
        "num_max_connections_per_dir_file", "num_max_total_connections")
    if not has_enabled_pairs:
        add("Lftp", lftp, "remote_path", "local_path")
    add("Controller", controller, "interval_ms_remote_scan", "interval_ms_local_scan",
        "interval_ms_downloading_scan", "use_local_path_as_extract_path")
    if getattr(controller, "use_local_path_as_extract_path", None) is False:
        add("Controller", controller, "extract_path")
    add("General", getattr(config, "general", None), "verbose")
    add("AutoQueue", getattr(config, "autoqueue", None), "auto_delete_remote")
    if args is not None:
        add("Args", args, "local_path_to_scanfs")
    return tuple(missing)


def require_runtime_path(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ControllerError(f"Missing validated runtime path: {field_name}")
    return value


def require_runtime_int(value: object, field_name: str) -> int:
    if type(value) is not int:
        raise ControllerError(f"Missing validated runtime integer: {field_name}")
    return value


def require_runtime_bool(value: object, field_name: str) -> bool:
    if type(value) is not bool:
        raise ControllerError(f"Missing validated runtime boolean: {field_name}")
    return value


def runtime_int_or_default(value: object, default: int) -> int:
    return value if type(value) is int else default


def runtime_bool_or_default(value: object, default: bool) -> bool:
    return value if type(value) is bool else default


def runtime_str_or_default(value: object, default: str) -> str:
    return value if isinstance(value, str) else default
