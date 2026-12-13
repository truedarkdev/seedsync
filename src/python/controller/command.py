"""The request shared by automatic scheduling, web actions and command workers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from enum import Enum
import time
from typing import TYPE_CHECKING

from .placement_commands import PlacementCommand

if TYPE_CHECKING:
    from .delete_ingress import AutoPurgeRequest, LocalDeletePreparation
    from .placement_boundary import ManualRetryMove
    from .retry_move import RetryCollisionDecision, RetryMoveCensus
    from .retry_root_proof import RootProof, RootProofAuthority
    from .startup_resume import SavedFolderReadResult


_RETRY_MOVE_CENSUS_TIMEOUT_SECONDS = 20.0


class Command:
    """One action with identity-based ownership and ordered completion callbacks."""

    class Action(Enum):
        QUEUE = 0
        STOP = 1
        EXTRACT = 2
        DELETE_LOCAL = 3
        DELETE_REMOTE = 4
        VALIDATE = 5
        RETRY_MOVE = 6

    class ICallback(ABC):
        """Callbacks run on the controller thread and should return promptly."""

        @abstractmethod
        def on_success(self) -> None: ...

        @abstractmethod
        def on_failure(self, error: str, error_code: int = 400) -> None: ...

    def __init__(self, action: Action, filename: str, flow_id: str | None = None, origin: str = "manual"):
        self.action = action
        self.filename = filename
        self.flow_id = flow_id
        self.origin = origin
        self.callbacks: list[Command.ICallback] = []
        self.duplicate_waiter_count = 0
        self.queue_deadline_monotonic: float | None = None
        self.saved_folder_result: SavedFolderReadResult | None = None
        self.delete_identity = filename
        self.delete_guard_name: str | None = None
        self._placement_command: PlacementCommand | None = None
        self.auto_purge: AutoPurgeRequest | None = None
        self.local_delete_preparation: LocalDeletePreparation | None = None
        self.lifecycle_token: tuple[int, int] | None = None
        self.retry_move_guard: str | None = None
        self.retry_collision_result: RetryCollisionDecision | None = None
        self.retry_collision_fallback = False
        self.retry_move_census_deadline = (
            time.monotonic() + _RETRY_MOVE_CENSUS_TIMEOUT_SECONDS if action == self.Action.RETRY_MOVE else 0.0
        )
        self.retry_move_census: RetryMoveCensus | None = None
        self.retry_root_result: tuple[RootProofAuthority, RootProof | None] | None = None
        self.retry_move_copy: ManualRetryMove[Command] | None = None

        # Process-local correlations survive dispatch retirement for delayed callbacks.
        self.queue_trace_flow_id: str | None = None
        self.completion_trace_correlation: str | None = None
        self.diagnostic_timing: dict[str, object] | None = None

    def add_callback(self, callback: ICallback) -> None:
        self.callbacks.append(callback)

    @property
    def placement_command(self) -> PlacementCommand:
        captured = self._placement_command
        action = getattr(self.action, "name", None)
        if (captured is None or captured.action != action or captured.filename != self.filename
                or captured.delete_identity != self.delete_identity):
            captured = PlacementCommand.capture(action, self.filename, self.delete_identity)
            self._placement_command = captured
        return captured
