"""Run one controller turn and deliver effects after releasing Persist."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from logging import Logger
import time
from typing import TYPE_CHECKING

from common.performance_diagnostics import (
    DURATION_CONTROLLER_AUXILIARY_REAP, DURATION_CONTROLLER_CLEANUP_COMMANDS, DURATION_CONTROLLER_CONFIGURATION,
    DURATION_CONTROLLER_DIAGNOSTICS, DURATION_CONTROLLER_PROCESS_COMMANDS, DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS,
    DURATION_MODEL_UPDATE, StageTimer,
)
from .command_reply import terminal_replies
from .errors import ControllerError
from .path_pair_refresh import RefreshRuntimeState
from .runtime_diagnostics import observe_cycle

if TYPE_CHECKING:
    from common import Context
    from .controller_persist import ControllerPersist

Effects = list[Callable[[], None]]


@dataclass(frozen=True)
class CommandPhases:
    harvest: Callable[[], None]
    cleanup: Callable[[Effects], None]
    dispatch: Callable[[Effects], None]


@dataclass(frozen=True)
class RuntimeTurnWork:
    observe_workers: Callable[[], None]
    reconfigure: Callable[[], None]
    update_model: Callable[[Effects, Effects], None]
    reap_idle: Callable[[], None]
    sample: Callable[[], None]


class RuntimeTurn:
    def __init__(
            self, state: RefreshRuntimeState, commands: CommandPhases, work: RuntimeTurnWork,
            *, context: Callable[[], Context], persist: Callable[[], ControllerPersist], poll_correlation: Callable[[], str | None],
            breadcrumb: Callable[..., None], logger: Logger,
    ) -> None:
        self.state, self.commands, self.work = state, commands, work
        self.context, self.persist, self.poll_correlation = context, persist, poll_correlation
        self.breadcrumb, self.logger = breadcrumb, logger

    def run(self) -> None:
        with observe_cycle(self.context(), self.poll_correlation()) as timer:
            publications: Effects = []
            with terminal_replies(self.logger) as deliveries:
                started = time.monotonic()
                with self.persist().state_transaction():
                    waited = int((time.monotonic() - started) * 1000)
                    if waited >= 100:
                        self.breadcrumb(
                            stage="persist_transaction", message="persist_transaction_lock_acquired",
                            details={"wait_ms": waited}, event_type="diagnostic", corr_id="controller-persist",
                        )
                    self.tick(publications, deliveries)
                # Reaping can join a worker. Sampling and replies also run
                # outside the Persist transaction.
                timer.switch(DURATION_CONTROLLER_AUXILIARY_REAP)
                self.work.reap_idle()
                timer.switch(DURATION_CONTROLLER_DIAGNOSTICS)
                self.work.sample()
                timer.finish()
            for publish in publications:
                publish()

    def tick(self, publications: Effects, deliveries: Effects) -> None:
        timer = StageTimer(getattr(self.context(), "performance_diagnostics", None))
        try:
            timer.switch(DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS)
            if (error := self.state.startup_error()) is not None:
                raise ControllerError(error)
            if self.state.startup_failure():
                raise ControllerError("Cannot process, controller startup failed")
            if not self.state.started():
                raise ControllerError("Cannot process, controller is not started")
            self.work.observe_workers()
            self.commands.harvest()
            timer.switch(DURATION_CONTROLLER_CLEANUP_COMMANDS)
            self.commands.cleanup(deliveries)
            timer.switch(DURATION_CONTROLLER_PROCESS_COMMANDS)
            self.commands.dispatch(deliveries)
            timer.switch(DURATION_CONTROLLER_CONFIGURATION)
            self.work.reconfigure()
            timer.switch(DURATION_MODEL_UPDATE)
            self.work.update_model(publications, deliveries)
        finally:
            timer.finish()
