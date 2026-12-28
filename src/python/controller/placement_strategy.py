"""Bind one publication attempt to its physical strategy and evidence."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import errno
import os
import stat
from typing import TYPE_CHECKING

from . import retirement_journal
from .placement_namespace import file_stamp, is_no_replace_capability_error

if TYPE_CHECKING:
    from . import placement_publication as fs
    from .native_child_placement import NativeChildPlacement
    from .retry_root_proof import RetryStageCopy, RetryStageRename


class MovePublicationDeferred(Exception):
    """A fresh lifecycle or command gate refused publication before settlement."""


@dataclass(frozen=True, slots=True, eq=False)
class PublicationAttempt:
    """Object identity is the single-use authority for a strategy response."""

    source: str
    destination: str
    identity: os.stat_result
    tracker: fs.MoveMutationTracker | None
    boundary: fs.PublicationFence | None
    retirement: fs.RetirementBinding | None
    roots: retirement_journal.RootAuthority | None
    copy: fs.CopyPlacement | None
    prepared_root: str | None
    verifier: fs.FinalVerificationOwner | None
    captured: RetryStageCopy | RetryStageRename | None
    native_retirement: tuple[retirement_journal.NativeRenameBinding, os.stat_result] | None
    prepared_native: retirement_journal.PreparedNativeRename | None
    submit_rename: fs.NativeChildRenameSubmission | None
    directory: NativeChildPlacement | None

    @property
    def parent(self) -> str:
        return os.path.dirname(self.destination)

    def require_published(self) -> None:
        # Even a bound success must describe a completed physical handoff.
        try:
            os.lstat(self.source)
        except FileNotFoundError:
            pass
        else:
            raise MovePublicationDeferred()
        final = os.lstat(self.destination)
        if (stat.S_IFMT(final.st_mode) != stat.S_IFMT(self.identity.st_mode)
                or (stat.S_ISREG(final.st_mode) and final.st_size != self.identity.st_size)):
            raise MovePublicationDeferred()

    def require_current(self) -> None:
        if file_stamp(os.lstat(self.source)) != file_stamp(self.identity):
            raise MovePublicationDeferred()
        if self.retirement and self.roots != retirement_journal.roots_proof(
                self.source, self.destination, self.retirement.roots):
            raise MovePublicationDeferred()


@dataclass(frozen=True, slots=True)
class PublicationFact:
    """A verified publication or a capability rejection before any mutation."""

    attempt: PublicationAttempt
    unavailable: OSError | None = None


PublicationStrategy = Callable[[PublicationAttempt], PublicationFact]


@dataclass(frozen=True, slots=True)
class PlacementStrategies:
    native: PublicationStrategy
    copy: PublicationStrategy

    @staticmethod
    def _accept(result: object, attempt: PublicationAttempt) -> OSError | None:
        if not isinstance(result, PublicationFact) or result.attempt is not attempt:
            raise MovePublicationDeferred()
        if result.unavailable is None:
            attempt.require_published()
        elif not is_no_replace_capability_error(result.unavailable):
            raise result.unavailable
        return result.unavailable

    def publish(
            self, attempt: PublicationAttempt, rejection: OSError | None,
            link: PublicationStrategy, observe_fallback: Callable[[OSError], None],
    ) -> None:
        unavailable = self._accept(PublicationFact(attempt, rejection) if rejection else self.native(attempt), attempt)
        if unavailable is None:
            return
        if getattr(attempt.boundary, "native_only", False) is True:
            raise MovePublicationDeferred() from unavailable
        # Only a verified root with an owned lane may fall back during a
        # disjoint transfer. Keep cross-device copying on that lane.
        peer = getattr(attempt.boundary, "peer_regular", False) is True
        if peer and (
                not stat.S_ISREG(attempt.identity.st_mode)
                or attempt.prepared_root is None or attempt.copy is None or attempt.retirement is None):
            raise MovePublicationDeferred() from unavailable
        observe_fallback(unavailable)
        attempt.require_current()
        if attempt.retirement and stat.S_ISREG(attempt.identity.st_mode) and unavailable.errno != errno.EXDEV:
            rejected = self._accept(link(attempt), attempt)
            if rejected is None:
                return
            if peer:
                raise MovePublicationDeferred() from rejected
            attempt.require_current()
        error = self._accept(self.copy(attempt), attempt)
        if error is not None:
            raise error
