"""Own live transfer settings and the exclusion policy accepted by the backend."""

from __future__ import annotations

from threading import Lock
from typing import TYPE_CHECKING

from common import Config, Constants
from transfer.observation import uses_checkpoint_files

from .process_wake import busy
from .startup_config import runtime_bool_or_default, runtime_int_or_default, runtime_str_or_default
from .validate import ValidateProcess

if TYPE_CHECKING:
    from lftp import Lftp
    from transfer import RcloneTransferBackend


class TransferSettings:
    def __init__(self, exclude_patterns: str = "", *, lock=None) -> None:
        self.lock = Lock() if lock is None else lock
        self.requested = False
        self.exclude_patterns = exclude_patterns
        self._revision = self._accepted = 0

    def changed(self) -> None:
        """Signal a new configuration. Retrying an existing apply is a separate operation."""
        with self.lock:
            self._revision += 1
            self.requested = True

    @property
    def awaiting_invalidation(self) -> bool:
        return self._accepted != self._revision

    def take_invalidation(self) -> bool:
        # Only the controller acknowledges revisions. A request racing this
        # read remains visible at the next boundary.
        current = self._revision
        if current == self._accepted:
            return False
        self._accepted = current
        return True

    def request(self) -> None:
        with self.lock:
            self.requested = True

    def pending(self) -> bool:
        return busy(self.lock, lambda: self.requested)

    def take(self) -> bool:
        with self.lock:
            requested, self.requested = self.requested, False
            return requested

    def apply(self, backend: Lftp | RcloneTransferBackend, config: Config, *, startup: bool = False) -> None:
        # Capture the inputs before the first potentially blocking backend setter.
        # A request arriving during application belongs to the next turn.
        lftp, general = config.lftp, config.general
        exclusions = runtime_str_or_default(getattr(general, "exclude_patterns", ""), "")
        verbose = runtime_bool_or_default(general.verbose, False)
        verify = bool(getattr(getattr(config, "validate", None), "xfer_verify", True))
        use_temp = runtime_bool_or_default(lftp.use_temp_file, False) if startup else None
        jobs = runtime_int_or_default(lftp.num_max_parallel_downloads, 1)
        files = runtime_int_or_default(lftp.num_max_parallel_files_per_download, 1)
        per_root = runtime_int_or_default(lftp.num_max_connections_per_root_file, 1)
        per_child = runtime_int_or_default(lftp.num_max_connections_per_dir_file, 1)
        total = runtime_int_or_default(lftp.num_max_total_connections, 0)
        rate, buffer = lftp.rate_limit, lftp.net_socket_buffer

        backend.num_parallel_jobs = jobs
        backend.num_parallel_files = files
        backend.num_connections_per_root_file = per_root
        backend.num_connections_per_dir_file = per_child
        backend.num_max_total_connections = total
        if use_temp is not None:  # Existing scanners retain the startup naming convention.
            backend.use_temp_file = use_temp
        backend.rate_limit = 0 if rate in (None, "") else rate
        backend.net_socket_buffer = 0 if buffer in (None, "") else buffer
        if uses_checkpoint_files(backend):
            backend.temp_file_name = "*" + Constants.LFTP_TEMP_FILE_SUFFIX
            backend.xfer_verify = verify
            if verify:
                backend.xfer_verify_command = ValidateProcess.HASH_COMMAND
        backend.set_verbose_logging(verbose)
        self.exclude_patterns = exclusions
