"""Bind extraction and validation workers to one configured runtime."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from logging import Logger
from time import monotonic
from typing import TYPE_CHECKING

from .auxiliary_process import AuxiliaryProcess
from .extract import ExtractProcess
from .path_pair_runtime import PathPairRuntimePaths
from .startup_config import require_runtime_int, require_runtime_path
from .validate import ValidateProcess

if TYPE_CHECKING:
    from common import Config, Context, MultiprocessingLogger
    from .process_shutdown import ProcessShutdown


def _extract_output(config: Config.Controller, local_path: str) -> str:
    if getattr(config, "use_local_path_as_extract_path", True):
        return local_path
    return require_runtime_path(config.extract_path, "Controller.extract_path")


def configure_auxiliary_paths(
        config: Config.Controller, local: str, remote: str, stage: str,
        extract: AuxiliaryProcess[ExtractProcess] | None, validate: AuxiliaryProcess[ValidateProcess] | None,
) -> None:
    if extract is not None:
        output = _extract_output(config, local)
        extract.configure("paths", lambda worker: worker.set_base_paths(
            out_dir_path=output, local_path=local, local_path_fallback=stage,
        ))
    if validate is not None:
        validate.configure("paths", lambda worker: worker.set_base_paths(local, remote))


def configure_validation_pairs(
        worker: AuxiliaryProcess[ValidateProcess] | None, paths: PathPairRuntimePaths,
) -> None:
    if worker is None:
        return
    pairs = dict(paths.path_pairs)
    worker.configure("pairs", lambda process: process.set_path_pairs_by_id(pairs))


@dataclass(frozen=True)
class AuxiliaryRuntime:
    extract: AuxiliaryProcess[ExtractProcess]
    validate: AuxiliaryProcess[ValidateProcess]

    @classmethod
    def allocate(
            cls, context: Context, current_paths: Callable[[], PathPairRuntimePaths], password: str | None,
            logs: MultiprocessingLogger, shutdown: ProcessShutdown, logger: Logger, wake: Callable[[], None],
            *, extract_process: Callable[..., ExtractProcess] = ExtractProcess,
            validate_process: Callable[..., ValidateProcess] = ValidateProcess,
    ) -> AuxiliaryRuntime:
        def build_extract() -> ExtractProcess:
            local, _, stage = current_paths().fallback_paths
            config = context.config.controller
            return extract_process(
                out_dir_path=_extract_output(config, local), local_path=local, local_path_fallback=stage,
                managed_extract_folders_enabled=config.managed_extract_folders_enabled,
                breadcrumb_trace=context.breadcrumb_trace.create_emitter(),
            )

        def build_validate() -> ValidateProcess:
            paths = current_paths()
            local, remote, _ = paths.fallback_paths
            config = context.config.lftp
            return validate_process(
                remote_address=require_runtime_path(config.remote_address, "Lftp.remote_address"),
                remote_username=require_runtime_path(config.remote_username, "Lftp.remote_username"),
                remote_password=password, remote_port=require_runtime_int(config.remote_port, "Lftp.remote_port"),
                local_path=local, remote_path=remote, path_pairs_by_id=dict(paths.path_pairs),
            )

        extract = AuxiliaryProcess("extract", build_extract, logs, shutdown.stop, logger, wake)
        try:
            validate = AuxiliaryProcess("validate", build_validate, logs, shutdown.stop, logger, wake)
        except BaseException:
            shutdown.attempt("unstarted extract worker close", extract.close)
            raise
        return cls(extract, validate)

    def reap_idle(self, *, extracting: bool, validating: bool, grace: float) -> None:
        now = monotonic()
        self.extract.reap(extracting, now, grace)
        self.validate.reap(validating, now, grace)
