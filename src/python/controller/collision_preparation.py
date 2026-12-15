# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Prepare collision claims without moving the filesystem checks into ingress locks."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from typing import Callable, Iterator, Mapping
from queue import Queue
from datetime import datetime
import errno
from dataclasses import dataclass

# my libs
from . import collision_claim
from .collision_work import (
    CollisionWork, CollisionPreparation, RetryFirstClaim,
)
from . import placement_publication
from .placement_commands import (
    PlacementCommand, PlacementCommandScope, retry_paths_overlap,
)
from .placement_observation import _MoveMutationTracker
from .queue_retry import (
    DeferredQueueIntent,
)
from .storage_geometry import (
    linux_mountinfo_roots, retry_root_layout_is_disjoint,
)
from .command import Command as ControllerCommand
from common import (
    PathPair,
)
from .errors import ModelPageBusyError as ModelPageBusyError
from .model_query import (
    MODEL_LEGACY_SCOPE_ID as MODEL_LEGACY_SCOPE_ID,
)


@dataclass(frozen=True)
class RetryMembership:
    """One current transport view. Unknown membership can request one fresh census."""

    statuses: object
    expires: datetime | None
    healthy: bool
    native: bool
    publication_epoch: int
    pairs: Mapping[str, PathPair]
    census_ready: Callable[[], bool]
    request: Callable[[datetime], None]

    def admit(self, intent: RetryFirstClaim) -> bool | None:
        command = intent.command
        if command is None or not self.healthy:
            return False
        idle_required = command.retry_move_guard is not None or command.retry_move_census is not None
        changed = (self.statuses is not intent.admitted_statuses or self.publication_epoch != intent.publication_epoch
                   or intent.requested_census)
        if isinstance(self.expires, datetime) and datetime.now() < self.expires and isinstance(self.statuses, list):
            if (idle_required and self.statuses) or any(
                row.path_pair_id not in self.pairs or (
                    row.path_pair_id == intent.path_pair_id and
                    any(retry_paths_overlap(row.name, root) for root in intent.target.logical_scopes)
                ) for row in self.statuses
            ):
                return False
            if not (idle_required or self.native and changed) or self.census_ready():
                return True
        if not self.native:
            return False
        if not intent.requested_census:
            intent.requested_census = True
            self.request(datetime.now())
        return None


@dataclass(frozen=True)
class CollisionPreparationGate:
    """Validate a prepared rename against the live admission and queued Stop state."""

    work: CollisionWork
    commands: Queue
    transaction: Callable
    work_lock: object
    refresh_lock: object
    refreshing: Callable
    controls: Callable
    membership: Callable
    retry_current: Callable
    queue_current: Callable
    invalidate: Callable
    leaf: Callable

    def remove_prefix(
            self, owner: CollisionPreparation, tree: placement_publication.FirstCollisionTree,
    ) -> None:
        intent, preceding = owner.intent, tree.preceding
        assert isinstance(intent, RetryFirstClaim) and preceding is not None
        target = intent.target
        scope = PlacementCommandScope.retry(target.name, target.pair_id, target.logical_scopes)
        owner.prefix_tracker = tracker = _MoveMutationTracker(intent.file_id)

        def permit() -> bool:
            if owner.cancelled.is_set() or not tree.preceding_is_current() or \
                    collision_claim.path_signature(owner.source) != owner.source_signature or \
                    collision_claim.path_signature(owner.destination) != owner.destination_signature or \
                    not retry_root_layout_is_disjoint(
                        target.name, target.staging_root, target.final_root, target.peer_roots, linux_mountinfo_roots(),
                    ):
                return False
            with self.transaction(), self.work_lock:
                if self.work.preparation is not owner or owner.cancelled.is_set() or \
                        owner.epoch != self.work.epoch or \
                        self.membership(intent) is not True:
                    return False
                with intent.scanner.root_scan_admission_lock, self.controls() as controls:
                    if controls.overlaps(scope):
                        owner.cancelled.set()
                    return (not owner.cancelled.is_set() and
                            self.retry_current(intent, before_rename=True) and
                            self.invalidate(owner))

        # Only the permit holds Controller state. The descriptor operation and
        # its durability sync remain on the existing collision worker.
        result = preceding.remove_and_sync(tracker, lambda remove: remove(permit), descend=False)
        if not isinstance(result, placement_publication.MergedDirectorySync):
            raise OSError(errno.EAGAIN, "earlier collision merge directory changed or lost authority", preceding.receipt.source)

    def current(self, owner: CollisionPreparation) -> bool:
        intent = owner.intent
        with self.commands.mutex:
            if self.refreshing() or any(
                    command.action is ControllerCommand.Action.STOP and command.filename == intent.file_id
                    for command in self.commands.queue):
                return False
        if isinstance(intent, RetryFirstClaim):
            return self.retry_current(intent, before_rename=not owner.rename_admitted)
        return self.queue_current(intent, owner.root, owner.lifecycle, intent.collision_leaf_batch)

    @contextmanager
    def permit(self, owner: CollisionPreparation) -> Iterator[bool | None]:
        if isinstance(owner.intent, RetryFirstClaim):
            membership = self.membership(owner.intent)
            yield membership
            return
        pair_id, file_id = owner.intent.path_pair_id, owner.intent.file_id
        if owner.queue_mount_roots is not None:
            assert isinstance(owner.intent, DeferredQueueIntent)
            batch = owner.intent.collision_leaf_batch
            leaf = None
            try:
                leaf = self.leaf(owner, batch, pair_id, file_id)
            except Exception as error:
                owner.trace.record_failure(error)
            if leaf is None or leaf.paths != (owner.source, owner.destination):
                yield False
                return
        with ExitStack() as held:
            if owner.queue_name is not None:
                # The filesystem proof above cannot hold the ingress locks.
                held.enter_context(self.refresh_lock)
                held.enter_context(self.commands.mutex)
                stop_scope = PlacementCommandScope.retry(owner.queue_name, pair_id, (owner.queue_name,))
                if self.refreshing() or any(
                        command.action is ControllerCommand.Action.STOP and (
                            command.filename == file_id or stop_scope.overlaps(PlacementCommand.observe(command)))
                        for command in self.commands.queue):
                    yield False
                    return
            yield True
