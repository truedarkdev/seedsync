# Copyright 2026, SeedSync Contributors, All rights reserved.

from __future__ import annotations

import logging
import os
import posixpath
import shutil
import subprocess
import tempfile
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, Iterable, List, Literal, Optional, Protocol

from common import AppError, Constants
from common.exclude_patterns import ExactPathExclusion, partition_transfer_exclusions
from common.redaction import redact_sensitive_text
from model.transfer import TransferExit, TransferJob, TransferKind, TransferPoll, TransferStatus

from .destination_progress import DestinationProgress, Measurement, measure
from .rclone_output import TransferOutput


class RcloneTransferError(AppError):
    def __init__(self, message: Optional[str] = ""):
        super().__init__(redact_sensitive_text("" if message is None else message))


class _PathPair(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def remote_path(self) -> str: ...
    @property
    def local_path(self) -> str: ...


@dataclass
class _RcloneJob:
    job_id: int
    name: str
    is_dir: bool
    remote_base_dir_path: str
    local_base_dir_path: str
    destination_path: str
    final_destination_path: str
    path_pair_id: Optional[str]
    path_pair_name: Optional[str]
    exclude_patterns: Iterable[str]
    exact_exclude_paths: Iterable[ExactPathExclusion]
    excluded_paths: frozenset[str]
    process: Optional[subprocess.Popen[bytes]] = None
    output: TransferOutput = field(default_factory=TransferOutput)
    output_failed: bool = False
    cancel_requested: bool = False
    publishing: bool = False
    progress: DestinationProgress = field(default_factory=DestinationProgress)

    @property
    def kind(self) -> TransferKind:
        return TransferKind.MEASURED_FOLDER if self.is_dir else TransferKind.MEASURED_FILE

    def terminal(self, outcome: Literal["succeeded", "cancelled", "failed"]) -> TransferExit:
        return TransferExit(self.name, self.path_pair_id, self.path_pair_name, (self.job_id, self.kind.value), outcome)


class RcloneTransferBackend:
    backend_name = "rclone"
    _MISSING_EXECUTABLE_MESSAGE = "rclone backend requires the 'rclone' executable to be installed and available on PATH."

    def __init__(
        self,
        address: str,
        port: int,
        user: str,
        password: Optional[str],
        use_ssh_key: bool = False,
    ):
        self.__rclone_executable = self.__resolve_rclone_executable()
        self.__address = self.__validate_config_field("host", address)
        self.__port = port
        self.__user = self.__validate_config_field("user", user)
        self.__password = None if use_ssh_key else password
        self.__use_ssh_key = use_ssh_key
        self.__base_remote_dir_path = ""
        self.__base_local_dir_path = ""
        self.__path_pairs_by_id: Dict[str, Dict[str, str]] = {}
        self.__pending_jobs: Deque[_RcloneJob] = deque()
        self.__running_jobs: Dict[int, _RcloneJob] = {}
        self.__next_job_id = 1
        self.__lock = threading.RLock()
        self.__changed = threading.Condition(self.__lock)
        self.__closing = self.__stopping = False
        self.__launchers: ThreadPoolExecutor | None = None
        self.__wake: Callable[[], None] | None = None
        self.__measurements = ThreadPoolExecutor(thread_name_prefix="rclone-progress")
        self.__pending_error: Optional[str] = None
        self.__exits: list[TransferExit] = []
        self.__latest_rows: list[TransferStatus] | None = None
        self.__temp_dir_obj = tempfile.TemporaryDirectory(prefix="seedsync-rclone-")
        self.__config_path = os.path.join(self.__temp_dir_obj.name, "rclone.conf")
        self.logger = logging.getLogger("RcloneTransferBackend")

        self.__num_parallel_jobs = 1
        self.__num_parallel_files = 1
        self.__num_connections_per_root_file = 1
        self.__num_connections_per_dir_file = 1
        self.__num_max_total_connections = 0
        self.__use_temp_file = False
        self.__rate_limit = "0"
        self.__net_socket_buffer = ""
        self.__verbose_logging = False

        self.__write_config()

    def start_launch_workers(self, wake: Callable[[], None]) -> None:
        """The controller accepts queued identities and observes launch outcomes on its next poll."""
        with self.__lock:
            if self.__launchers is None and not self.__closing:
                self.__launchers = ThreadPoolExecutor(thread_name_prefix="rclone-start")
                self.__wake = wake

    def set_base_logger(self, base_logger: logging.Logger):
        self.logger = base_logger.getChild("RcloneTransferBackend")

    def set_base_remote_dir_path(self, base_remote_dir_path: str):
        self.__base_remote_dir_path = base_remote_dir_path

    def set_base_local_dir_path(self, base_local_dir_path: str):
        self.__base_local_dir_path = base_local_dir_path

    def set_path_pairs(self, path_pairs: Iterable[_PathPair]):
        self.__path_pairs_by_id = {
            pair.id: {
                "name": pair.name,
                "remote_path": pair.remote_path,
                "local_path": pair.local_path,
            } for pair in path_pairs
        }

    def raise_pending_error(self):
        if self.__pending_error is None:
            return
        with self.__lock:
            error, self.__pending_error = self.__pending_error, None
        if error:
            raise RcloneTransferError(error)

    @property
    def last_status_poll_healthy(self) -> bool:
        return True

    @property
    def num_parallel_jobs(self) -> int:
        return self.__num_parallel_jobs

    @num_parallel_jobs.setter
    def num_parallel_jobs(self, value: int):
        with self.__lock:
            self.__num_parallel_jobs = max(1, int(value))
            reserved = self.__reserve_jobs()
        self.__launch(reserved)

    @property
    def num_parallel_files(self) -> int:
        return self.__num_parallel_files

    @num_parallel_files.setter
    def num_parallel_files(self, value: int):
        self.__num_parallel_files = max(1, int(value))

    @property
    def num_connections_per_root_file(self) -> int:
        return self.__num_connections_per_root_file

    @num_connections_per_root_file.setter
    def num_connections_per_root_file(self, value: int):
        self.__num_connections_per_root_file = max(1, int(value))

    @property
    def num_connections_per_dir_file(self) -> int:
        return self.__num_connections_per_dir_file

    @num_connections_per_dir_file.setter
    def num_connections_per_dir_file(self, value: int):
        self.__num_connections_per_dir_file = max(1, int(value))

    @property
    def num_max_total_connections(self) -> int:
        return self.__num_max_total_connections

    @num_max_total_connections.setter
    def num_max_total_connections(self, value: int):
        self.__num_max_total_connections = max(0, int(value))

    @property
    def use_temp_file(self) -> bool:
        return self.__use_temp_file

    @use_temp_file.setter
    def use_temp_file(self, value: bool):
        self.__use_temp_file = bool(value)

    @property
    def rate_limit(self) -> str:
        return self.__rate_limit

    @rate_limit.setter
    def rate_limit(self, value: object):
        self.__rate_limit = "0" if value in (None, "") else str(value)

    @property
    def net_socket_buffer(self) -> str:
        return self.__net_socket_buffer

    @net_socket_buffer.setter
    def net_socket_buffer(self, value: object):
        self.__net_socket_buffer = "" if value is None else str(value)

    @property
    def temp_file_name(self) -> str:
        return "*" + Constants.LFTP_TEMP_FILE_SUFFIX

    @temp_file_name.setter
    def temp_file_name(self, _value: str):
        return

    @property
    def xfer_verify(self) -> bool:
        return False

    @xfer_verify.setter
    def xfer_verify(self, _value: bool):
        return

    @property
    def xfer_verify_command(self) -> str:
        return ""

    @xfer_verify_command.setter
    def xfer_verify_command(self, _value: str):
        return

    def set_verbose_logging(self, verbose: bool):
        self.__verbose_logging = bool(verbose)

    def queue(
        self,
        name: str,
        is_dir: bool,
        remote_base_dir_path: Optional[str] = None,
        local_base_dir_path: Optional[str] = None,
        exclude_patterns: str | Iterable[str | ExactPathExclusion] | None = None,
    ):
        with self.__lock:
            if self.__closing or self.__stopping:
                raise RcloneTransferError("rclone backend is shutting down")
            remote_base = remote_base_dir_path if remote_base_dir_path is not None else self.__base_remote_dir_path
            local_base = local_base_dir_path if local_base_dir_path is not None else self.__base_local_dir_path
            destination_name = name if is_dir or not self.__use_temp_file else name + Constants.LFTP_TEMP_FILE_SUFFIX
            destination_path = os.path.join(local_base, destination_name)
            final_destination_path = os.path.join(local_base, name)
            path_pair_id, path_pair_name = self.__resolve_path_pair(remote_base, local_base)
            user_exclude_patterns, exact_exclude_paths = partition_transfer_exclusions(exclude_patterns)
            job = _RcloneJob(
                job_id=self.__next_job_id,
                name=name,
                is_dir=is_dir,
                remote_base_dir_path=remote_base,
                local_base_dir_path=local_base,
                destination_path=destination_path,
                final_destination_path=final_destination_path,
                path_pair_id=path_pair_id,
                path_pair_name=path_pair_name,
                exclude_patterns=user_exclude_patterns,
                exact_exclude_paths=exact_exclude_paths,
                excluded_paths=frozenset(item.relative_path for item in exact_exclude_paths),
            )
            self.__next_job_id += 1
            self.__pending_jobs.append(job)
            reserved = self.__reserve_jobs()
        self.__launch(reserved, submitting=job)
        return TransferJob(job.job_id, job.kind.value)

    def kill(
        self,
        name: str,
        path_pair_id: Optional[str] = None,
        remote_path: Optional[str] = None,
        local_path: Optional[str] = None,
    ) -> bool:
        with self.__lock:
            for job in list(self.__pending_jobs):
                if self.__job_matches(job, name, path_pair_id, remote_path, local_path):
                    self.__pending_jobs.remove(job)
                    return True
            for job in list(self.__running_jobs.values()):
                if self.__job_matches(job, name, path_pair_id, remote_path, local_path):
                    if job.publishing:
                        return False  # The rename was already committed to the storage worker.
                    job.cancel_requested = True
                    if job.process is not None and job.process.poll() is None:
                        job.process.terminate()
                    return True
        return False

    def status(self) -> List[TransferStatus]:
        return self.poll_transfers().statuses

    def poll_transfers(self) -> TransferPoll:
        with self.__lock:
            self.__latest_rows = None
            publications = self.__reap_finished_jobs()
        for job in publications:
            if self.__launchers is None:
                self.__publish(job)
            else:
                try:
                    self.__launchers.submit(self.__publish, job)
                except RuntimeError:
                    self.__settle_publication(job, False)
        with self.__lock:
            reserved = self.__reserve_jobs()
        self.__launch(reserved)
        with self.__lock:
            files = [
                (job.job_id, job.destination_path) for job in self.__running_jobs.values()
                if self.__launchers is None and job.process is not None and not job.is_dir
                and not job.cancel_requested and not job.publishing
            ]

        # Direct users receive an immediate file sample. The controller never
        # waits for storage, even when a regular file lives on a slow mount.
        samples = {key: measure(path, False) for key, path in files}
        with self.__lock:
            statuses = [self.__build_status(job, TransferStatus.State.QUEUED) for job in self.__pending_jobs]
            for job in self.__running_jobs.values():
                if job.process is None:
                    statuses.append(self.__build_status(job, TransferStatus.State.QUEUED))
                    continue
                sample = None
                if not job.cancel_requested and not job.publishing:
                    if job.is_dir or self.__launchers is not None:
                        sample = job.progress.sample_async(
                            self.__measurements, job.destination_path, job.is_dir, job.excluded_paths,
                        )
                    else:
                        sample = samples.get(job.job_id)
                statuses.append(self.__build_status(job, TransferStatus.State.RUNNING, sample))
            # Consume terminal facts only after a complete response exists.
            poll = TransferPoll(statuses, healthy=True, complete=True, exits=tuple(self.__exits))
            self.__exits.clear()
            self.__latest_rows = statuses
            return poll

    def only_launches(self, rows: list[TransferStatus]) -> bool:
        """Recheck the last atomic poll against the actual, still-reserved launches."""
        if not rows or not self.__lock.acquire(blocking=False):
            return False
        try:
            if (self.__latest_rows is not rows or self.__closing or self.__stopping or self.__pending_jobs
                    or self.__exits or len(rows) != len(self.__running_jobs)):
                return False
            return all(
                job.process is None and not job.cancel_requested and row.state is TransferStatus.State.QUEUED
                and (row.id, row.type, row.path_pair_id, row.name, row.remote_path, row.local_path)
                == (job.job_id, job.kind, job.path_pair_id, job.name, self.__job_remote_path(job), job.destination_path)
                for row, job in zip(rows, self.__running_jobs.values())
            )
        finally:
            self.__lock.release()

    def kill_all(self):
        with self.__changed:
            self.__changed.wait_for(lambda: not self.__stopping)
            self.__stopping = True
            try:
                self.__pending_jobs.clear()
                for job in self.__running_jobs.values():
                    if job.publishing:
                        continue
                    job.cancel_requested = True
                    if job.process is not None and job.process.poll() is None:
                        job.process.terminate()
                # The launch owner must either attach the late process or
                # relinquish its slot before shutdown can remove the config.
                self.__changed.wait_for(lambda: all(
                    job.process is not None and not job.publishing for job in self.__running_jobs.values()
                ))
                self.__reap_finished_jobs(force=True)
                self.__exits.clear()
            finally:
                self.__stopping = False
                self.__changed.notify_all()

    def exit(self):
        with self.__changed:
            self.__closing = True
            self.__changed.notify_all()
        self.kill_all()
        if self.__launchers is not None:
            self.__launchers.shutdown(wait=True)
        self.__measurements.shutdown(wait=False, cancel_futures=True)
        self.__temp_dir_obj.cleanup()

    def __resolve_path_pair(self, remote_base: str, local_base: str) -> tuple[Optional[str], Optional[str]]:
        for pair_id, pair in self.__path_pairs_by_id.items():
            if pair["remote_path"] == remote_base and pair["local_path"] == local_base:
                return pair_id, pair["name"]
        return None, None

    def __build_status(
            self, job: _RcloneJob, state: TransferStatus.State, sample: Measurement | None = None,
    ) -> TransferStatus:
        status = TransferStatus(
            job.job_id,
            job.kind,
            state,
            job.name,
            remote_path=self.__job_remote_path(job),
            local_path=job.destination_path,
        )
        status.excluded_paths = job.excluded_paths or None
        status.path_pair_id = job.path_pair_id
        status.path_pair_name = job.path_pair_name
        if state == TransferStatus.State.RUNNING:
            status.total_transfer_state = job.progress.counters(sample)
        return status

    def __job_matches(
        self,
        job: _RcloneJob,
        name: str,
        path_pair_id: Optional[str],
        remote_path: Optional[str],
        local_path: Optional[str],
    ) -> bool:
        if job.name != name:
            return False
        if path_pair_id is not None and job.path_pair_id != path_pair_id:
            return False
        if remote_path is not None and not self.__path_is_within(self.__job_remote_path(job), remote_path):
            return False
        if local_path is not None and not self.__path_is_within(job.destination_path, local_path):
            return False
        return True

    @staticmethod
    def __path_is_within(path: Optional[str], root: str) -> bool:
        if path is None:
            return False
        normalized_path = os.path.normpath(path)
        normalized_root = os.path.normpath(root)
        try:
            return os.path.commonpath([normalized_path, normalized_root]) == normalized_root
        except ValueError:
            return False

    def __reserve_jobs(self) -> list[_RcloneJob]:
        """Under the registry lock, count spawning jobs against the same physical slot bound."""
        reserved = []
        if not self.__closing and not self.__stopping:
            while self.__pending_jobs and len(self.__running_jobs) < self.__num_parallel_jobs:
                job = self.__pending_jobs.popleft()
                self.__running_jobs[job.job_id] = job
                reserved.append(job)
        return reserved

    def __launch(self, reserved: list[_RcloneJob], submitting: _RcloneJob | None = None) -> None:
        for job in reserved:
            if self.__launchers is None:
                self.__start(job, immediate=job is submitting)
            else:
                try:
                    self.__launchers.submit(self.__start, job, immediate=False)
                except RuntimeError as error:
                    self.__failed_launch(job, error, immediate=job is submitting)

    def __failed_launch(self, job: _RcloneJob, error: Exception, *, immediate: bool) -> None:
        message = (self._MISSING_EXECUTABLE_MESSAGE if isinstance(error, FileNotFoundError)
                   else "rclone could not start the transfer")
        with self.__changed:
            self.__running_jobs.pop(job.job_id)
            self.__changed.notify_all()
            if job.cancel_requested:
                self.__exits.append(job.terminal("cancelled"))
            elif immediate:
                raise RcloneTransferError(message) from error
            else:
                self.__pending_error = message
                self.__exits.append(job.terminal("failed"))

    def __start(self, job: _RcloneJob, *, immediate: bool) -> None:
        try:
            with self.__changed:
                if self.__running_jobs.get(job.job_id) is not job:
                    return
                if job.cancel_requested:
                    self.__running_jobs.pop(job.job_id)
                    self.__exits.append(job.terminal("cancelled"))
                    self.__changed.notify_all()
                    return
            process = None
            try:
                process = subprocess.Popen(self.__build_command(job), stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                job.output.start(process)
            except Exception as error:
                # The launch still owns a slot while the child can write.
                # Keep the process private until its failed attachment is reaped.
                if process is not None and not self.__reap_unattached(job, process):
                    return
                self.__failed_launch(job, error, immediate=immediate)
                return
            with self.__changed:
                job.process = process
                self.__changed.notify_all()
                if job.cancel_requested and process.poll() is None:
                    process.terminate()
        finally:
            if self.__wake is not None:
                self.__wake()

    def __reap_unattached(self, job: _RcloneJob, process: subprocess.Popen[bytes]) -> bool:
        try:
            try:
                if process.poll() is None:
                    process.kill()
                process.wait()
            finally:
                if process.stdout is not None:
                    with suppress(OSError, ValueError):
                        process.stdout.close()
        except OSError:
            # Keep even an unconfirmed termination visible to Stop and shutdown.
            # It can never count as a successful transfer.
            with self.__changed:
                job.output_failed = True
                job.process = process
                self.__changed.notify_all()
            return False
        return True

    def __publish(self, job: _RcloneJob) -> None:
        # The registry still owns the slot. Neither another poll nor Stop may
        # release it until the filesystem reports the result of this rename.
        succeeded = False
        try:
            os.replace(job.destination_path, job.final_destination_path)
            succeeded = True
        except (OSError, ValueError):
            pass
        finally:
            self.__settle_publication(job, succeeded)

    def __settle_publication(self, job: _RcloneJob, succeeded: bool) -> None:
        with self.__changed:
            self.__running_jobs.pop(job.job_id)
            if not succeeded:
                self.__pending_error = "rclone could not finalize the transfer"
            self.__exits.append(job.terminal("succeeded" if succeeded else "failed"))
            self.__changed.notify_all()
        if self.__wake is not None:
            self.__wake()

    def __finished(self, job: _RcloneJob) -> TransferExit:
        process = job.process
        if process is None:
            return job.terminal("failed")
        try:
            if job.cancel_requested:
                return job.terminal("cancelled")
            if job.output_failed:
                self.__pending_error = "rclone could not start the transfer"
                return job.terminal("failed")
            if process.returncode == 0:
                return job.terminal("succeeded")
            self.__pending_error = self.__sanitize_error_output(job.output.error())
        except (OSError, ValueError):
            self.__pending_error = "rclone could not finalize the transfer"
        return job.terminal("failed")

    def __reap_finished_jobs(self, force: bool = False) -> list[_RcloneJob]:
        publications = []
        for job in tuple(self.__running_jobs.values()):
            process = job.process
            if process is None or job.publishing:
                continue
            if force and process.poll() is None:
                process.kill()
                process.wait()
            if process.poll() is None or (not job.cancel_requested and not job.output_failed and not job.output.finished):
                continue
            if job.progress.pending is not None:
                job.progress.pending.cancel()
            result = self.__finished(job)
            if result.outcome == "succeeded" and job.destination_path != job.final_destination_path:
                job.publishing = True
                publications.append(job)
            else:
                self.__exits.append(result)
                self.__running_jobs.pop(job.job_id)
        return publications

    def __job_remote_path(self, job: _RcloneJob) -> str:
        return posixpath.join(job.remote_base_dir_path.rstrip("/"), job.name)

    def __build_command(self, job: _RcloneJob) -> List[str]:
        remote_path = "seedsync:{}".format(self.__job_remote_path(job))
        command = [
            self.__rclone_executable,
            "copy" if job.is_dir else "copyto",
            "--config", self.__config_path,
        ]
        if self.__rate_limit not in ("", "0", None):
            command.extend(["--bwlimit", str(self.__rate_limit)])
        if self.__verbose_logging:
            command.append("-vv")
        if job.is_dir:
            command.extend(["--transfers", str(self.__num_parallel_files)])
        for pattern in job.exclude_patterns:
            command.extend(["--exclude", pattern])
        for exact_path in job.exact_exclude_paths:
            command.extend(["--exclude", self.__exact_exclude_pattern(exact_path)])
        command.append(remote_path)
        command.append(job.destination_path if not job.is_dir else job.final_destination_path)
        return command

    @staticmethod
    def __exact_exclude_pattern(exact_path: ExactPathExclusion) -> str:
        """Render an exact source-root-relative rclone filter pattern.

        A leading slash anchors rclone filters at the transfer source root.
        Escape every documented glob-reserved character while retaining a
        literal POSIX backslash filename rather than rewriting it as a path
        separator.
        """
        reserved = "*?\\[{}"
        escaped_path = "".join(
            "\\" + character if character in reserved else character
            for character in exact_path.relative_path
        )
        return "/" + escaped_path

    def __write_config(self):
        lines = [
            "[seedsync]",
            "type = sftp",
            "host = {}".format(self.__address),
            "user = {}".format(self.__user),
            "port = {}".format(self.__port),
            "shell_type = unix",
        ]
        if self.__password:
            lines.append("pass = {}".format(self.__obscure_password(self.__password)))
        elif self.__use_ssh_key:
            lines.append("key_use_agent = true")
        with open(self.__config_path, "w", encoding="utf-8") as config_file:
            config_file.write("\n".join(lines) + "\n")

    def __obscure_password(self, password: str) -> str:
        try:
            result = subprocess.run(
                [self.__rclone_executable, "obscure"],
                input=password,
                text=True,
                capture_output=True,
                check=False,
            )
        except FileNotFoundError as exc:
            raise RcloneTransferError(self._MISSING_EXECUTABLE_MESSAGE) from exc
        if result.returncode != 0:
            raise RcloneTransferError(
                "Failed to prepare rclone password: {}".format(
                    self.__sanitize_error_output(result.stderr.strip() or result.stdout.strip())
                )
            )
        return result.stdout.strip()

    @classmethod
    def __resolve_rclone_executable(cls) -> str:
        rclone_executable = shutil.which("rclone")
        if not rclone_executable:
            raise RcloneTransferError(cls._MISSING_EXECUTABLE_MESSAGE)
        return rclone_executable

    @staticmethod
    def __validate_config_field(field_name: str, value: object) -> str:
        if not isinstance(value, str):
            raise RcloneTransferError("Invalid rclone {} value.".format(field_name))
        if any(ord(char) < 32 or ord(char) == 127 for char in value):
            raise RcloneTransferError(
                "Invalid rclone {} value: control characters are not allowed.".format(field_name)
            )
        return value

    def __sanitize_error_output(self, message: str) -> str:
        sanitized_message = redact_sensitive_text(message) or ""
        if self.__config_path:
            sanitized_message = sanitized_message.replace(self.__config_path, "<rclone-config>")
        temp_dir_path = getattr(self.__temp_dir_obj, "name", None)
        if isinstance(temp_dir_path, str) and temp_dir_path:
            sanitized_message = sanitized_message.replace(temp_dir_path, "<rclone-tempdir>")
        return sanitized_message
