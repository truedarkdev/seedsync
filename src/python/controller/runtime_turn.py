"""Run the controller writer and deliver effects after publishing its marker state."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from logging import Logger
from typing import TYPE_CHECKING

from common.performance_diagnostics import (
    DURATION_CONTROLLER_AUXILIARY_REAP, DURATION_CONTROLLER_CLEANUP_COMMANDS, DURATION_CONTROLLER_CONFIGURATION,
    DURATION_CONTROLLER_DIAGNOSTICS, DURATION_CONTROLLER_PROCESS_COMMANDS, DURATION_CONTROLLER_PROPAGATE_EXCEPTIONS,
    DURATION_MODEL_UPDATE, StageTimer,
)
from .command_reply import terminal_replies
from .lock_observation import writer_turn
from .owner_decisions import OwnerDecisions
from .render_diagnostics import RenderDelivery, render_observations
from .runtime_diagnostics import QueueRecoveryObservation, observe_cycle

if TYPE_CHECKING:
    from common import Context
    from .controller_persist import ControllerPersist
    from .path_pair_refresh import PathPairRefresh
    from .process_shutdown import ProcessShutdown
    from .transfer_settings import TransferSettings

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
    after_decisions: Callable[[], None] | None = None


@dataclass(frozen=True)
class RuntimeConfiguration:
    folder_write_pending: Callable[[], bool]
    refresh: Callable[[], PathPairRefresh]
    admit_refresh: Callable[[], bool]
    settings: TransferSettings
    apply: Callable[[], None]
    submit: Callable[[Callable[[], None]], bool]
    logger: Logger

    def turn(self) -> None:
        # A reserved Queue submits against the mapping it proved.
        if not self.folder_write_pending():
            self.refresh().turn(self.admit_refresh)
        if self.folder_write_pending() or not self.settings.take():
            return
        try:
            if not self.submit(self.apply):
                self.settings.request()
        except Exception:
            self.settings.request()
            self.logger.exception("Ignoring lftp reconfigure failure")


@dataclass(frozen=True)
class RuntimeModelTurn:
    synchronize: Callable[[], None]
    settle_children: Callable[[Effects, Effects], None]
    project_copies: Callable[[Effects], None]
    update: Callable[[], None]
    retire_final_resumes: Callable[[], None]
    recovery: QueueRecoveryObservation
    take_guarded_handoff: Callable[[], bool]

    def run(self, publications: Effects, deliveries: Effects) -> None:
        self.synchronize()
        self.settle_children(publications, deliveries)
        self.project_copies(publications)
        # A new or resumed folder needs a pre-send decision. Its worker
        # wakes the owner when ready. Never wait here for storage or SSH.
        if self.take_guarded_handoff():
            return
        roots = self.recovery.before_render()
        self.update()
        self.retire_final_resumes()
        self.recovery.after_render(roots)


class RuntimeTurn:
    def __init__(
            self, state: ProcessShutdown, commands: CommandPhases, work: RuntimeTurnWork,
            *, context: Callable[[], Context], persist: Callable[[], ControllerPersist], poll_correlation: Callable[[], str | None],
            logger: Logger, decisions: OwnerDecisions | None = None,
    ) -> None:
        self.decisions = decisions if decisions is not None else OwnerDecisions(lambda: None)
        self.state, self.commands, self.work = state, commands, work
        self.context, self.persist, self.poll_correlation = context, persist, poll_correlation
        self.logger = logger
        self.render_delivery = RenderDelivery()

    def run(self) -> None:
        context = self.context()
        with (self.decisions.turn(), writer_turn(self.decisions.admission),
              observe_cycle(context, self.poll_correlation()) as timer,
              render_observations(timer, self.render_delivery, getattr(context, "performance_diagnostics", None))):
            publications: Effects = []
            with terminal_replies(self.logger) as deliveries:
                with self.persist().controller_update():
                    self.tick(publications, deliveries)
                # Reaping, diagnostics and replies can now observe this turn.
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
            self.state.require_available("process", running=True)
            self.work.observe_workers()
            self.decisions.serve()
            self.commands.harvest()
            timer.switch(DURATION_CONTROLLER_CLEANUP_COMMANDS)
            self.commands.cleanup(deliveries)
            timer.switch(DURATION_CONTROLLER_PROCESS_COMMANDS)
            self.commands.dispatch(deliveries)
            self.decisions.serve()
            timer.switch(DURATION_CONTROLLER_CONFIGURATION)
            self.work.reconfigure()
            timer.switch(DURATION_MODEL_UPDATE)
            self.work.update_model(publications, deliveries)
            self.decisions.serve()
            if self.work.after_decisions is not None:
                self.work.after_decisions()
        finally:
            timer.finish()
