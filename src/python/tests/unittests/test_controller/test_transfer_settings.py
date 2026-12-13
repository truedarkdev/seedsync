from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.transfer_settings import TransferSettings
from controller.validate import ValidateProcess


def configuration(**overrides):
    options = dict(num_max_parallel_downloads=2, num_max_parallel_files_per_download=3,
                   num_max_connections_per_root_file=4, num_max_connections_per_dir_file=5,
                   num_max_total_connections=6, rate_limit="512K", net_socket_buffer="16M", use_temp_file=True)
    return SimpleNamespace(lftp=SimpleNamespace(**(options | overrides)), validate=SimpleNamespace(xfer_verify=True),
                           general=SimpleNamespace(verbose=True, exclude_patterns="*.tmp"))


@pytest.mark.parametrize("startup", [False, True])
def test_apply_captures_transfer_limits_and_keeps_temp_file_policy_until_restart(startup):
    backend = SimpleNamespace(use_temp_file=False, set_verbose_logging=Mock())
    TransferSettings().apply(backend, configuration(), startup=startup)
    assert backend.use_temp_file is startup
    assert (backend.num_parallel_jobs, backend.num_parallel_files, backend.num_connections_per_root_file,
            backend.num_connections_per_dir_file, backend.num_max_total_connections) == (2, 3, 4, 5, 6)
    assert (backend.rate_limit, backend.net_socket_buffer) == ("512K", "16M")
    backend.set_verbose_logging.assert_called_once_with(True)


@pytest.mark.parametrize("empty", [None, ""])
def test_clear_configured_limits(empty):
    backend = SimpleNamespace(rate_limit="2048", net_socket_buffer="16M", set_verbose_logging=Mock())
    TransferSettings().apply(backend, configuration(rate_limit=empty, net_socket_buffer=empty))
    assert backend.rate_limit == backend.net_socket_buffer == 0


@pytest.mark.parametrize("backend_name, verify", [("rclone", True), ("lftp", False), ("lftp", True)])
def test_verification_is_backend_specific(backend_name, verify):
    backend = SimpleNamespace(backend_name=backend_name, set_verbose_logging=Mock())
    config = configuration()
    config.validate.xfer_verify = verify
    TransferSettings().apply(backend, config)
    if backend_name == "rclone":
        assert not hasattr(backend, "xfer_verify")
    else:
        assert backend.xfer_verify is verify
    if verify and backend_name == "lftp":
        assert backend.xfer_verify_command == ValidateProcess.HASH_COMMAND
    else:
        assert not hasattr(backend, "xfer_verify_command")


def test_partial_apply_does_not_publish_exclusions_or_lose_the_next_request():
    settings = TransferSettings("previous")
    config = configuration()

    def changed(_):
        settings.request()
        raise RuntimeError("configuration failed")

    with pytest.raises(RuntimeError, match="configuration failed"):
        settings.apply(SimpleNamespace(set_verbose_logging=changed), config)
    assert settings.exclude_patterns == "previous"
    assert settings.take()
    assert not settings.take()
