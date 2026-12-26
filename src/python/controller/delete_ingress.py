"""Admission policy for local and remote Delete requests."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Callable

from .command import Command
from .command_reply import CommandReply

if TYPE_CHECKING:
    from logging import Logger
    from model import ModelFile

    from .command_reply import CommandRecorder
    from .command_cleanup import CommandProcess
    from .delete.delete_plan import LocalDeletePlan, LocalDeleteScope


DELETE_ACTIONS = (Command.Action.DELETE_LOCAL, Command.Action.DELETE_REMOTE)


class DeleteAdmissionKind(Enum):
    ENQUEUE = "enqueue"
    COALESCE = "duplicate_pending"
    WAITERS_FULL = "duplicate_delete_waiters_full"
    BACKLOG_FULL = "delete_backlog_full"


@dataclass(frozen=True)
class PendingDelete:
    waiters: int
    origin: str


@dataclass(frozen=True)
class DeleteAdmission:
    kind: DeleteAdmissionKind
    count: int = 0
    limit: int = 0
    promote_origin: bool = False


@dataclass(frozen=True)
class LocalDeletePreparation:
    file_id: str
    scope: LocalDeleteScope
    lifecycle: int
    future: Future[LocalDeletePlan]
    refresh_deadline: float | None = None


@dataclass(frozen=True)
class AutoPurgeRequest:
    modified_at: datetime | None
    rescan: Callable[[], None]
    pair: str | None = None


def decide_delete_admission(
        pending: PendingDelete | None, backlog: int, *, waiters: int, origin: str, remote: bool,
        waiter_limit: int, backlog_limit: int,
) -> DeleteAdmission:
    if pending is None:
        if backlog >= backlog_limit:
            return DeleteAdmission(DeleteAdmissionKind.BACKLOG_FULL, backlog, backlog_limit)
        return DeleteAdmission(DeleteAdmissionKind.ENQUEUE)
    if pending.waiters + waiters > waiter_limit:
        return DeleteAdmission(DeleteAdmissionKind.WAITERS_FULL, pending.waiters, waiter_limit)
    return DeleteAdmission(
        DeleteAdmissionKind.COALESCE, pending.waiters + waiters,
        promote_origin=remote and pending.origin == "auto_queue" and origin != "auto_queue",
    )


class _Phase(Enum):
    QUEUED = "queued"
    DISPATCH = "dispatch"
    PARKED = "parked"


@dataclass
class _Waiting:
    command: Command
    phase: _Phase = _Phase.QUEUED


class DeleteAdmissions:
    """Keep waiting and physical leases under the caller's command-state lock."""

    def __init__(self) -> None:
        self._waiting: dict[tuple[str, Command.Action], _Waiting] = {}
        self._native: dict[tuple[str, Command.Action], CommandProcess] = {}
        self._retiring_proofs: set[Future[LocalDeletePlan]] = set()

    def admit(
            self, command: Command, file_id: str, *, waiter_limit: int, backlog_limit: int,
    ) -> DeleteAdmission:
        command.delete_identity = file_id
        key = self._key(command)
        if command.auto_purge is None:
            self.cancel_auto_purge(file_id, command.action)
        owner = self._native.get(key)
        waiting = self._waiting.get(key)
        representative = waiting.command if waiting is not None else None
        if owner is not None and owner.accepts_callback_waiters and (
                owner.command.auto_purge is None or command.auto_purge is not None):
            representative = owner.command
        pending = None if representative is None else PendingDelete(
            representative.duplicate_waiter_count, representative.origin,
        )
        backlog = 0 if pending is not None else sum(lease.phase is not _Phase.DISPATCH for lease in self._waiting.values())
        decision = decide_delete_admission(
            pending, backlog, waiters=len(command.callbacks), origin=command.origin, remote=command.action is Command.Action.DELETE_REMOTE,
            waiter_limit=waiter_limit, backlog_limit=backlog_limit,
        )
        if decision.kind is DeleteAdmissionKind.ENQUEUE:
            self._waiting[key] = _Waiting(command)
        elif decision.kind is DeleteAdmissionKind.COALESCE and representative is not None:
            if decision.promote_origin:
                representative.origin = command.origin
                representative.lifecycle_token = None
            representative.callbacks.extend(command.callbacks)
            representative.duplicate_waiter_count = decision.count
        return decision

    @staticmethod
    def _key(command: Command) -> tuple[str, Command.Action]:
        return command.delete_identity, command.action

    def claim(self, command: Command) -> bool:
        lease = self._waiting.get(self._key(command))
        if lease is None or lease.command is not command or lease.phase is not _Phase.QUEUED:
            return False
        lease.phase = _Phase.DISPATCH
        return True

    def matches(self, command: Command, file_id: str) -> bool:
        """A Delete cannot acquire a different file when a name is reused."""
        lease = self._waiting.get((file_id, command.action))
        return lease is not None and lease.command is command and lease.phase is _Phase.DISPATCH

    def owns(self, command: Command) -> bool:
        lease = self._waiting.get(self._key(command))
        return lease is not None and lease.command is command

    def park(self, command: Command, deferred: list[Command] | None = None) -> bool:
        key = self._key(command)
        lease = self._waiting.get(key)
        if lease is None or lease.command is not command:
            return False
        # A retry reaches the parked list in arrival order for this attempt.
        del self._waiting[key]
        lease.phase = _Phase.PARKED
        self._waiting[key] = lease
        if deferred is not None:
            deferred.append(command)
        return True

    def cancel_auto_purge(self, file_id: str, action: Command.Action) -> None:
        key = file_id, action
        lease = self._waiting.get(key)
        if lease is not None and lease.command.auto_purge is not None:
            del self._waiting[key]
            self.cancel_proof(lease.command.local_delete_preparation)

    def cancel_proof(self, proof: LocalDeletePreparation | None) -> None:
        if proof is not None and not proof.future.cancel() and not proof.future.done():
            # Supersession releases path authority, but the worker still occupies a slot.
            self._retiring_proofs.add(proof.future)

    def proof_count(self) -> int:
        self._retiring_proofs.difference_update(
            tuple(future for future in self._retiring_proofs if future.done())
        )
        return len(self.parked_proofs()) + len(self._retiring_proofs)

    def requeue(self, command: Command) -> None:
        lease = self._waiting.get(self._key(command))
        if lease is not None and lease.command is command and lease.phase is _Phase.PARKED:
            lease.phase = _Phase.QUEUED

    def has_waiters(self) -> bool:
        """Only the controller parks work. Ingress may add a new queued lease."""
        return bool(self._waiting)

    def parked_commands(self) -> tuple[Command, ...]:
        return tuple(lease.command for lease in self._waiting.values() if lease.phase is _Phase.PARKED)

    def parked_proofs(self) -> tuple[tuple[Command, LocalDeletePreparation], ...]:
        return tuple((command, proof) for command in self.parked_commands()
                     if (proof := command.local_delete_preparation) is not None)

    def take_proofs(self, *, resume: bool) -> tuple[tuple[Command, LocalDeletePreparation], ...]:
        proofs = tuple((command, proof) for command, proof in self.parked_proofs() if not resume or proof.future.done())
        for command, proof in proofs:
            if resume:
                self.requeue(command)
            else:
                self.release(command)
                self.cancel_proof(proof)
        return proofs

    def release(self, command: Command, *, dispatch_only: bool = False) -> None:
        key = self._key(command)
        lease = self._waiting.get(key)
        if lease is not None and lease.command is command and (not dispatch_only or lease.phase is _Phase.DISPATCH):
            del self._waiting[key]

    def refuse_auto_queue(self, command: Command) -> bool:
        if command.origin != "auto_queue":
            return False
        self.release(command)
        return True

    def pending(self, file_id: str, action: Command.Action) -> bool:
        key = file_id, action
        return key in self._waiting or key in self._native

    def file_ids(self) -> set[str]:
        return {file_id for file_id, _ in self._waiting.keys() | self._native.keys()}

    def launch(self, owner: CommandProcess) -> bool:
        key = owner.file_id, owner.command.action
        lease = self._waiting.get(key)
        return (lease is not None and lease.command is owner.command and lease.phase is _Phase.DISPATCH
                and self.bind_process(owner))

    def bind_process(self, owner: CommandProcess) -> bool:
        key = owner.file_id, owner.command.action
        if key in self._native:
            return False
        self.release(owner.command)
        owner.command.delete_identity = owner.file_id
        self._native[key] = owner
        return True

    def native_for(self, file_id: str, action: Command.Action | None = None) -> tuple[CommandProcess, ...]:
        actions = DELETE_ACTIONS if action is None else (action,)
        return tuple(self._native[key] for kind in actions if (key := (file_id, kind)) in self._native)

    def native(self) -> tuple[CommandProcess, ...]:
        return tuple(self._native.values())

    def native_count(self) -> int:
        return len(self._native)

    def retire_process(self, owner: CommandProcess) -> None:
        key = owner.file_id, owner.command.action
        if self._native.get(key) is owner:
            del self._native[key]

    def clear(self) -> None:
        self._waiting.clear()
        self._native.clear()


def publish_delete_ingress_decision(
        command: Command, admission: DeleteAdmission, queue_size: Callable[[], int | None],
        logger: Logger, record: CommandRecorder,
) -> None:
    details: dict[str, object] = {
        "command": getattr(command.action, "name", str(command.action)),
        "origin": getattr(command, "origin", "manual"),
        "file_name": command.filename,
        "reason": admission.kind.value,
    }
    if admission.kind is DeleteAdmissionKind.COALESCE:
        with suppress(Exception):
            logger.info("Coalescing duplicate %s command for '%s'", command.action, command.filename)
            details["queue_size"] = queue_size()
            record(command, "command_coalesced", details)
        return

    if admission.kind is DeleteAdmissionKind.WAITERS_FULL:
        count_field, limit_reason = "duplicate_waiter_count", "duplicate delete waiters"
    else:
        count_field, limit_reason = "queued_delete_count", "pending delete commands"
    with suppress(Exception):
        logger.warning("Rejecting %s for '%s': %d %s at limit %d",
                       command.action, command.filename, admission.count, limit_reason, admission.limit)
        details.update(queue_size=queue_size(), error_code=429, limit=admission.limit)
        details[count_field] = admission.count
        record(command, "command_failed", details, event_type="failure")
    CommandReply(f"Controller is busy with too many {limit_reason}", 429).notify(command)


def canonical_delete_identity(command: Command, read_target: Callable[[str], ModelFile]) -> str:
    if command.delete_guard_name is not None:
        return command.filename
    try:
        file = read_target(command.filename)
    except Exception:
        file = None
    file_id = getattr(file, "file_id", None)
    return file_id if isinstance(file_id, str) and file_id else command.filename
