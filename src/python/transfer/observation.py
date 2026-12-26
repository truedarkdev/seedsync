"""Translate transport capabilities and status observations at the adapter boundary."""

from __future__ import annotations

from typing import TYPE_CHECKING, TypeGuard

from lftp import Lftp
from model.transfer import TransferPoll, TransferStatus

if TYPE_CHECKING:
    from .rclone_backend import RcloneTransferBackend


def requires_census(backend: object) -> TypeGuard[Lftp]:
    """Only a census from the serialized worker can prove native membership."""
    return isinstance(backend, Lftp)


def uses_serial_worker(backend: object) -> bool:
    return requires_census(backend) or getattr(backend, "backend_name", None) == "lftp"


def only_reserved_launches(backend: object, rows: list[TransferStatus]) -> bool:
    """Only an engine with an atomic reservation check can vouch for a queued peer."""
    check = getattr(type(backend), "only_launches", None)
    return callable(check) and check(backend, rows) is True


def uses_checkpoint_files(backend: object) -> bool:
    # Drive checkpoint scans only for engines using segmented transfers.
    # Older status-only implementations used the segmented contract.
    return requires_census(backend) or getattr(backend, "backend_name", "lftp") != "rclone" and not callable(
        getattr(type(backend), "poll_transfers", None)
    )


def poll_transfers(backend: Lftp | RcloneTransferBackend, private_census: bool, command_correlation: str | None) -> TransferPoll:
    """Bind activity and membership to the same query, never to a later cache read."""
    if requires_census(backend):
        if private_census:
            return Lftp.poll_transfers(backend, command_correlation=command_correlation)
        kwargs = {"trace_poll_correlation": command_correlation} if command_correlation is not None else {}
        statuses = backend.status(**kwargs)
    elif callable(getattr(type(backend), "poll_transfers", None)):
        return backend.poll_transfers()
    else:
        # Legacy status-only backends supply an atomic list synchronously.
        statuses = backend.status()
    healthy = bool(getattr(backend, "last_status_poll_healthy", True))
    return TransferPoll(list(statuses or []), healthy, complete=not private_census and healthy)
