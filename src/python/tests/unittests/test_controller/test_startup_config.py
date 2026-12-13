# Copyright 2026, SeedSync Contributors, All rights reserved.

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from common import Args, PathPair, PathPairManager
from controller.errors import ControllerError
from controller.startup_config import (
    missing_startup_fields, require_runtime_bool, require_runtime_int, require_runtime_path, runtime_bool_or_default,
    runtime_int_or_default, runtime_str_or_default, startup_passwords,
)


@pytest.fixture
def settings():
    config = SimpleNamespace(
        lftp=SimpleNamespace(
            remote_address="example.invalid", remote_username="test", remote_password="fixture",
            remote_path="/source", local_path="/destination", remote_port=22, use_ssh_key=False,
            use_temp_file=False, remote_path_to_scan_script="/scanfs", transfer_backend="lftp", protocol="sftp",
            num_max_parallel_downloads=2, num_max_parallel_files_per_download=4, num_max_connections_per_root_file=4,
            num_max_connections_per_dir_file=4, num_max_total_connections=16,
        ),
        controller=SimpleNamespace(interval_ms_remote_scan=30000, interval_ms_local_scan=10000,
                                   interval_ms_downloading_scan=1000, use_local_path_as_extract_path=True),
        general=SimpleNamespace(verbose=False),
        autoqueue=SimpleNamespace(auto_delete_remote=False),
    )
    args = Args()
    args.local_path_to_scanfs = "/scanfs"
    return config, args


def test_reports_missing_fields_in_existing_order_and_preserves_false_settings(settings):
    config, args = settings
    assert missing_startup_fields(config, args) == ()

    config.lftp.remote_address = "<replace me>"
    config.lftp.remote_username = "   "
    config.lftp.remote_password = ""
    config.controller.interval_ms_remote_scan = None
    config.controller.use_local_path_as_extract_path = False
    config.general.verbose = None
    config.autoqueue.auto_delete_remote = None
    args.local_path_to_scanfs = None

    assert missing_startup_fields(config, args) == (
        "Lftp.remote_address", "Lftp.remote_username", "Lftp.remote_password",
        "Controller.interval_ms_remote_scan", "Controller.extract_path",
        "General.verbose", "AutoQueue.auto_delete_remote", "Args.local_path_to_scanfs",
    )


@pytest.mark.parametrize("enabled", [True, False])
def test_legacy_roots_optional_only_with_an_enabled_pair(settings, tmp_path, enabled):
    config, args = settings
    config.lftp.local_path = config.lftp.remote_path = None
    manager = PathPairManager(str(tmp_path))
    manager.load()
    manager.add_pair(PathPair(id="pair", name="Pair", remote_path="/source", local_path="/result", enabled=enabled))

    assert missing_startup_fields(config, args, manager) == (() if enabled else ("Lftp.remote_path", "Lftp.local_path"))


def test_unavailable_pairs_do_not_skip_legacy_roots(settings):
    config, args = settings
    config.lftp.local_path = config.lftp.remote_path = None
    manager = Mock(spec=PathPairManager)
    manager.get_enabled_pairs.side_effect = OSError("unavailable")
    assert missing_startup_fields(config, args, manager) == ("Lftp.remote_path", "Lftp.local_path")


@pytest.mark.parametrize(("backend", "protocol", "key", "passwords", "missing"), [
    ("lftp", "sftp", False, ("fixture", "fixture"), ("Lftp.remote_password",)),
    ("lftp", "sftp", True, (None, None), ()),
    ("lftp", "ftps", True, (None, "fixture"), ("Lftp.remote_password", "Lftp.remote_ftp_port")),
    ("rclone", "ftps", True, (None, None), ()),
])
def test_startup_password_choice_matches_required_fields(settings, backend, protocol, key, passwords, missing):
    config, args = settings
    config.lftp.transfer_backend = backend
    config.lftp.protocol = protocol
    config.lftp.use_ssh_key = key
    assert startup_passwords(config.lftp) == passwords
    config.lftp.remote_password = config.lftp.remote_ftp_port = None
    assert missing_startup_fields(config, args) == missing


def test_legacy_config_without_protocol_still_defaults_to_sftp(settings):
    config, args = settings
    del config.lftp.protocol
    assert missing_startup_fields(config, args) == ()


def test_runtime_defaults_and_errors_distinguish_zero_false_and_empty():
    assert require_runtime_int(0, "Lftp.port") == runtime_int_or_default(0, 22) == 0
    assert require_runtime_bool(False, "Lftp.use_temp_file") is runtime_bool_or_default(False, True) is False
    assert require_runtime_path("/directory", "Lftp.local_path") == "/directory"
    assert runtime_int_or_default(False, 22) == 22
    assert runtime_bool_or_default(0, True) is True
    assert runtime_str_or_default(None, "") == runtime_str_or_default("", "fallback") == ""

    for validate, value, kind in (
            (require_runtime_int, True, "integer"), (require_runtime_bool, 0, "boolean"),
            (require_runtime_path, "", "path"),
    ):
        with pytest.raises(ControllerError, match=f"^Missing validated runtime {kind}: Lftp.field$"):
            validate(value, "Lftp.field")
