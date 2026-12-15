import logging
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller import collision_claim
from controller.collision_work import (
    CollisionPreparation, CollisionWork, PendingSettlement, QueueCollisionTerminal, RetryCollisionObservation,
)
from controller.command import Command
from controller.placement_observation import _MoveMutationTracker
from controller.queue_admission import QueueCollisionObservation
from controller.queue_collision import CollisionLeaf, CollisionLeafTrace, QueueCollisionBatch
from controller.queue_retry import DeferredQueueIntent, DeferredQueueOwner, DeferredQueueRetirement, InitialScanHandoff
from controller.retry_move import RetiredRetryCollision, RetryCollisionSettlement
from model import ModelFile



def test_only_the_parked_queue_waits_for_its_preparation_and_settlement():
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    intent, replacement = SimpleNamespace(), SimpleNamespace()
    work.preparation = SimpleNamespace(intent=intent)
    assert work.waiting_for_queue(intent)
    assert not work.waiting_for_queue(replacement)
    work.preparation = None
    scope = QueueCollisionTerminal(root="folder", pair_id="pair", scanner=None, tracker=None, invalidation=1,
                                   intent=intent, lifecycle=0, batch=None, index=0)
    work.settlement = PendingSettlement(claim=None, epoch=0, scope=scope)
    assert work.waiting_for_queue(intent)
    assert not work.waiting_for_queue(replacement)
    work.settlement = None
    assert not work.waiting_for_queue(intent)


def test_queue_claim_preparation_waits_and_restores_only_the_exact_selected_scope(tmp_path):
    work = CollisionWork(Mock(), logging.getLogger("test"))
    selected, peer = ModelFile("same-name", True), ModelFile("same-name", True)
    selected.path_pair_id, peer.path_pair_id = "selected", "peer"
    intent, other = (DeferredQueueIntent(Command(Command.Action.QUEUE, file.file_id), file.file_id, file.path_pair_id)
                     for file in (selected, peer))
    stage, final = str(tmp_path / "stage"), str(tmp_path / "final")
    source, destination = f"{stage}/{selected.name}", f"{final}/{selected.name}"
    preparation = SimpleNamespace(intent=intent, source=source, destination=destination, cancelled=Event())
    work.preparation = preparation
    read_stop, read_joined_scan = Mock(), Mock()
    resolve = Mock(return_value=(stage, final, source, destination))
    inputs = {"intents": DeferredQueueOwner((intent, other)), "read_joined_scan": read_joined_scan,
              "resolve_paths": resolve, "read_stop": read_stop}
    model = Mock()

    waiting = work.queue_preflight(selected, intent.command, intent, model, None, **inputs)
    assert waiting.route == "wait" and waiting.intent is intent
    refused = work.queue_preflight(peer, other.command, other, model, None, **inputs)
    assert refused.route == "reject" and refused.intent is other
    assert work.restore_queue(other, resolve) is DeferredQueueRetirement.RETIRED
    assert not preparation.cancelled.is_set()
    assert work.restore_queue(intent, resolve) is DeferredQueueRetirement.RESTORING
    assert preparation.cancelled.is_set()
    read_stop.assert_not_called()
    read_joined_scan.assert_not_called()
    assert model.mock_calls == []


def test_queue_rejoins_the_initial_scan_only_after_fresh_evidence_and_no_private_claim():
    work = CollisionWork(Mock(), logging.getLogger("test"))
    folder = ModelFile("selected", True)
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, folder.file_id), folder.file_id, None, phase="initial_rescan")
    owner = DeferredQueueOwner((intent,))
    resolve, read_stop = Mock(), Mock()
    ready = Mock(side_effect=(None, InitialScanHandoff(False)))
    inputs = {"intents": owner, "read_joined_scan": ready, "resolve_paths": resolve, "read_stop": read_stop}
    model = Mock()
    observation = QueueCollisionObservation("absent", verified_file_id=folder.file_id)

    work.comparison = Future()
    refused = work.queue_preflight(folder, intent.command, intent, model, observation, **inputs)
    assert refused.route == "reject" and owner[folder.file_id] is intent
    ready.assert_not_called()
    work.comparison = None
    waiting = work.queue_preflight(folder, intent.command, intent, model, observation, **inputs)
    assert waiting.route == "deferred" and owner[folder.file_id] is intent
    admitted = work.queue_preflight(folder, intent.command, intent, model, observation, **inputs)
    assert admitted.route == "clear" and admitted.intent is None and folder.file_id not in owner
    assert [entry.args for entry in ready.call_args_list] == [(intent,), (intent,)]
    resolve.assert_not_called()
    read_stop.assert_not_called()
    assert model.mock_calls == []


def test_clear_model_cannot_advance_a_batch_without_its_successor():
    work = CollisionWork(Mock(), logging.getLogger("test"))
    folder = ModelFile("folder", True)
    folder.path_pair_id = "selected"
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, folder.file_id), folder.file_id, folder.path_pair_id,
                                 phase="rescan")
    bounds = ("stage", "final")
    leaf = CollisionLeaf("leaf", ("stage/leaf", "final/leaf"), (1, 2, 3, 4, 5, 6), (1, 7, 3, 4, 5, 6), ("file", 3, 4))
    batch = QueueCollisionBatch((leaf,), ("remote", 1), bounds)
    intent.collision_leaf_batch = batch
    observation = QueueCollisionObservation("absent", verified_file_id=folder.file_id)
    model, resolve, read_stop, read_scan = Mock(), Mock(), Mock(), Mock(return_value=InitialScanHandoff(False))
    owner = DeferredQueueOwner((intent,))

    def preflight():
        return work.queue_preflight(folder, intent.command, intent, model, observation, intents=owner, resolve_paths=resolve,
                                    read_stop=read_stop, read_joined_scan=read_scan)

    refused = preflight()
    assert (refused.route, refused.reason) == ("reject", "collision_authority_stale")
    batch.settle("equal", 0)
    batch.request_successor(lambda: True)
    qualified = preflight()
    assert qualified.route == "clear" and qualified.successor is batch
    assert owner[folder.file_id] is intent
    resolve.assert_not_called()
    read_stop.assert_not_called()
    assert model.mock_calls == []


def test_idempotent_queue_rechecks_a_replaced_claim_before_restoring(tmp_path):
    work = CollisionWork(Mock(), logging.getLogger("test"))
    folder = ModelFile("selected", True)
    folder.path_pair_id = "pair"
    stage, final = tmp_path / "stage", tmp_path / "final"
    paths = (stage, final, stage / folder.name, final / folder.name)
    paths[2].mkdir(parents=True)
    paths[3].mkdir(parents=True)
    source, destination = paths[2] / "leaf", paths[3] / "leaf"
    source.write_bytes(b"first claim")
    destination.write_bytes(b"first claim")
    claim = collision_claim.begin_comparison(str(source), str(destination), folder.path_pair_id, folder.file_id,
                                             None, None, None, work.logger)
    work.claim = claim
    resolve = Mock(return_value=tuple(map(str, paths)))
    command = Command(Command.Action.QUEUE, folder.file_id)
    intent, bound = work.idempotent_queue_claim(command, folder, True, resolve)
    assert intent is not None and intent.stop_marker_at_defer
    assert bound is not None and bound.claim is claim
    resolve.assert_called_once_with(folder.name, folder.path_pair_id)

    replacement = claim._replace(destination=str(final / "other" / "leaf"))
    work.claim = replacement
    try:
        with patch.object(work, "request_restore", wraps=work.request_restore) as restore:
            assert work.restore_queue(intent, resolve, bound=bound) is DeferredQueueRetirement.RETIRED
        restore.assert_not_called()
        assert resolve.call_count == 2 and work.claim is replacement
        assert Path(claim.private).read_bytes() == b"first claim" and not source.exists()
    finally:
        work.clear()
        claim.restore_cancelled()


@pytest.mark.parametrize("interrupt", ["settle", "shutdown"])
def test_claim_io_does_not_hold_state_lock_or_lose_private_file(tmp_path, interrupt):
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"payload")
    target.write_bytes(b"payload")
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    entered, release = Event(), Event()
    begin = collision_claim.begin_comparison

    def hold(*args, **kwargs):
        claim = begin(*args, **kwargs)
        entered.set()
        assert release.wait(5)
        return claim

    src, dst = str(source), str(target)
    try:
        with ThreadPoolExecutor(1) as pool, patch.object(collision_claim, "begin_comparison", hold):
            pending = pool.submit(work.compare_leaf, src, dst)
            try:
                assert entered.wait(3)
                assert work.lock.acquire(False)
                work.lock.release()
                assert not work.idle()
                assert work.io_overlaps(src, dst)
                assert not work.io_overlaps(src + ".other", dst + ".other")
                assert not work.cancel_for_refresh()
                if interrupt == "shutdown":
                    work.shutdown()
            finally:
                release.set()
            assert pending.result(timeout=3) == "pending"
        if interrupt == "settle":
            assert work.comparison.result(timeout=3)[0] == "equal"
            assert work.settle_for_tree(src, dst) == "equal"
            assert not source.exists()
        else:
            assert source.read_bytes() == b"payload"
        assert work.idle()
        assert target.read_bytes() == b"payload"
        assert set(tmp_path.iterdir()) <= {source, target}
    finally:
        work.shutdown()


@pytest.mark.parametrize("change", ["none", "released", "cancelled", "new-comparison", "new-epoch"])
def test_retry_observation_rechecks_owner_after_unlocked_disk_read(tmp_path, change):
    from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    controller._Controller__retry_moves.incarnation = "a" * 32
    owner = controller._collisions
    retries = controller._Controller__retry_moves
    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"payload")
    target.write_bytes(b"payload")
    file_id = "source"
    subject = sha256(file_id.encode()).hexdigest()
    entered, release = Event(), Event()
    read_sidecar = collision_claim.read_sidecar

    def hold(path):
        entered.set()
        assert release.wait(5)
        return read_sidecar(path)

    claim = collision_claim.begin_comparison(
        str(source), str(target), None, file_id, None, None, None, controller.logger,
    )
    try:
        with owner.lock:
            callback = owner.start_comparison(claim, Event(), lambda *_: None)
            assert retries.retain_claim(claim)
        callback()
        assert owner.comparison.result(timeout=3)[0] == "equal"
        if change == "none":
            lstat = collision_claim.os.lstat

            def denied(path, *args, **kwargs):
                if path == claim.original:
                    raise PermissionError
                return lstat(path, *args, **kwargs)

            with patch.object(collision_claim.os, "lstat", denied):
                observed = controller.get_retry_move_claim_observation(subject)
            assert observed["state"] == "unknown"
            assert observed["claim_token"] is None
        with ThreadPoolExecutor(1) as pool, patch.object(collision_claim, "read_sidecar", hold):
            pending = pool.submit(controller.get_retry_move_claim_observation, subject)
            try:
                assert entered.wait(3)
                work = controller._Controller__work_state_lock
                assert work.acquire(False)
                try:
                    assert owner.lock.acquire(False)
                    try:
                        if change == "released":
                            retries.forget_claim(claim)
                        elif change == "cancelled":
                            owner.cancelled.set()
                        elif change == "new-comparison":
                            owner.comparison = pool.submit(lambda: None)
                        elif change == "new-epoch":
                            owner.epoch += 1
                    finally:
                        owner.lock.release()
                finally:
                    work.release()
            finally:
                release.set()
            observed = pending.result(timeout=3)
            assert observed["state"] == ("equal" if change == "none" else "unknown")
            assert bool(observed["claim_token"]) == (change == "none")
    finally:
        with owner.lock:
            owner.clear()
            retries.forget_claim(claim)
        owner.shutdown()
        claim.restore_cancelled()
    assert source.read_bytes() == target.read_bytes() == b"payload"


@pytest.mark.parametrize("outcome", ["pending", "equal", "mismatch", "cancelled", "failed", "busy"])
def test_guarded_refresh_is_a_one_shot_poll_without_a_disk_read(tmp_path, outcome):
    from concurrent.futures import Future
    from tests.unittests.test_controller.test_private_copy_controller_isolation import _fixture_controller

    controller = _fixture_controller(tmp_path)
    controller._Controller__retry_moves.incarnation = "a" * 32
    owner = controller._collisions
    retries = controller._Controller__retry_moves
    owner.claim = collision_claim.CollisionClaim(
        "file", "private", "target", (), "sidecar", "pair", "selected",
    )
    assert retries.retain_claim(owner.claim)
    owner.cancelled = Event()
    future = owner.comparison = Future()
    if outcome == "failed":
        future.set_exception(OSError())
    elif outcome == "cancelled":
        owner.cancelled.set()
    elif outcome != "pending":
        future.set_result(("mismatch" if outcome == "mismatch" else "equal", (), ()))
    now = datetime.now()
    retries.arm_guarded_poll(owner.claim, future, "a" * 32, now + timedelta(seconds=3), 5)
    with controller._Controller__work_state_lock, patch.object(collision_claim, "read_sidecar") as read:
        if outcome == "busy":
            with owner.lock:
                assert not controller.take_manual_retry_status_refresh(now)
            assert retries.has_guarded_poll()
            now += timedelta(seconds=1)
        refresh = controller.take_manual_retry_status_refresh(now)
        read.assert_not_called()
        assert refresh is (outcome in ("pending", "equal", "busy"))
        assert not controller.take_manual_retry_status_refresh(now)
        assert not retries.has_guarded_poll()


@pytest.mark.parametrize("completion", ["restore", "refused-executor", "shutdown-after-refusal"])
def test_preparation_keeps_sidecar_until_worker_restores_after_stop(tmp_path, completion):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"selected work")
    final.write_bytes(b"existing final")
    source_before, final_before = source.stat(), final.stat()
    owner = CollisionWork(lambda: None, logging.getLogger("test"))
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, "source"), "source", None)
    prep = CollisionPreparation(
        intent, "source", str(source), str(final), collision_claim.path_signature(str(source)),
        collision_claim.path_signature(str(final)), owner.epoch, 0, ("scan", 1), 7,
        _MoveMutationTracker(intent.file_id), CollisionLeafTrace(),
    )
    finish, permit = Mock(), Mock(side_effect=lambda _: nullcontext(None))
    advance = dict(current=Mock(return_value=True), permit_rename=permit,
                   begin_invalidation=Mock(), finish_invalidation=finish)
    try:
        assert owner.start_preparation(prep, lambda: collision_claim.prepare_sidecar(str(source), None, prep.tracker))
        sidecar = prep.future.result(timeout=3)
        assert owner.settle_preparation(**advance) is None
        permit.assert_called_once_with(prep)
        assert owner.preparation is prep and prep.sidecar is sidecar
        finish.assert_not_called()
        intent.stop_requested = True
        if completion != "restore":
            # Use a real executor rejecting submission, with the exact
            # prepared sidecar already installed on disk.
            owner.executor().shutdown(wait=True)
            assert owner.settle_preparation(**advance) is None
            assert owner.preparation is prep and prep.restore is None and prep.retry_restore_at > 0
            assert list(tmp_path.glob(".seedsync-retire-*")) == [Path(sidecar.path)]
            finish.assert_not_called()
            if completion == "shutdown-after-refusal":
                owner.shutdown()
                prep.restore.result(timeout=3)
                assert owner.idle() and permit.call_count == 1
                assert source.stat().st_ino == source_before.st_ino and final.stat().st_ino == final_before.st_ino
                assert not list(tmp_path.glob(".seedsync-retire-*"))
                return
            prep.retry_restore_at = 0
        assert owner.settle_preparation(**advance) is None
        prep.restore.result(timeout=3)
        assert owner.settle_preparation(**advance) is None
        assert owner.idle() and permit.call_count == 1
        assert finish.call_args.args[:4] == ("source", None, 7, False)
        assert source.stat().st_ino == source_before.st_ino and final.stat().st_ino == final_before.st_ino
        assert not list(tmp_path.glob(".seedsync-retire-*"))
    finally:
        owner.shutdown()


@pytest.mark.parametrize("stale", [False, True])
def test_prepared_rename_requires_the_same_epoch_inside_the_permit(tmp_path, stale):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"selected work")
    final.write_bytes(b"selected work")
    owner = CollisionWork(lambda: None, logging.getLogger("test"))
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, "source"), "source", None)
    prep = CollisionPreparation(
        intent, "source", str(source), str(final), collision_claim.path_signature(str(source)),
        collision_claim.path_signature(str(final)), owner.epoch, 0, ("scan", 1), None,
        _MoveMutationTracker(intent.file_id), CollisionLeafTrace(),
    )

    @contextmanager
    def permit(current):
        assert current is prep and owner.preparation is prep
        if stale:
            owner.epoch += 1
        yield True

    begin, finish = Mock(return_value=4), Mock()
    advance = dict(current=Mock(return_value=True), permit_rename=permit,
                   begin_invalidation=lambda selected: selected.begin_invalidation(3, begin), finish_invalidation=finish)
    try:
        assert owner.start_preparation(prep, lambda: collision_claim.prepare_sidecar(str(source), None, prep.tracker))
        prep.future.result(timeout=3)
        assert owner.settle_preparation(**advance) is None
        if stale:
            assert prep.restore is not None
            prep.restore.result(timeout=3)
            owner.settle_preparation(**advance)
            begin.assert_not_called()
            finish.assert_not_called()
            assert owner.idle() and source.read_bytes() == b"selected work"
        else:
            claim = prep.future.result(timeout=3)
            owner.settle_preparation(**advance)
            begin.assert_called_once_with("source", None, 3)
            assert finish.call_args.args[:4] == ("source", None, 4, True)
            assert owner.preparation is None and owner.claim is intent.prepared_collision_claim is claim
            assert not source.exists() and owner.comparison.result(timeout=3)[0] == "equal"
            owner.request_restore(claim).result(timeout=3)
        assert source.read_bytes() == final.read_bytes() == b"selected work"
    finally:
        owner.shutdown()


def _advance_terminal(owner, **options):
    defaults = dict(
        observe_retry=Mock(return_value=RetryCollisionObservation(True, False)), queue_current=Mock(return_value=True),
        refresh_requested=Mock(return_value=False), finish_invalidation=Mock(), scan_window=3, enqueue_retry=Mock(),
    )
    return owner.advance_terminal(**(defaults | options))


def test_failed_terminal_attempt_notifies_once_and_restores_the_owned_leaf(tmp_path):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"payload")
    final.write_bytes(b"payload")
    source_before, final_before = source.stat(), final.stat()
    owner = CollisionWork(lambda: None, logging.getLogger("test"))
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, "source"), "source", None)
    scope = QueueCollisionTerminal(
        root="source", pair_id="pair-a", scanner=Mock(), invalidation=4, tracker=_MoveMutationTracker(intent.file_id),
        intent=intent, lifecycle=0, batch=Mock(), index=0,
    )
    claim = collision_claim.begin_comparison(
        str(source), str(final), "pair-a", "source", scope.tracker, None, None, owner.logger,
    )
    try:
        owner.claim = intent.prepared_collision_claim = claim
        owner.settlement = settling = PendingSettlement(claim, owner.epoch, scope=scope)
        settling.attempt = attempt = Future()
        attempt.set_exception(OSError("fixture refuses terminal durability"))
        finish, current = Mock(), Mock(return_value=True)
        advance = dict(finish_invalidation=finish, queue_current=current)
        assert _advance_terminal(owner, **advance) is intent
        assert settling.cancelled.is_set() and settling.attempt is None and not settling.settled.done()
        assert _advance_terminal(owner, **advance) is None
        assert not source.exists() and owner.claim is claim
        settling.retry_at = 0
        assert _advance_terminal(owner, **advance) is None
        settling.attempt.result(timeout=3)
        intent.stop_requested = True
        assert _advance_terminal(owner, **advance) is None
        scope.batch.settle.assert_called_once_with("cancelled", 0, stopped=True, authorized=False)
        assert settling.settled.done() and owner.idle() and intent.prepared_collision_claim is None
        assert _advance_terminal(owner, **advance) is None
        current.assert_not_called()
        assert finish.call_count == 1 and finish.call_args.args[:4] == ("source", "pair-a", 4, True)
        assert source.stat().st_ino == source_before.st_ino and final.stat().st_ino == final_before.st_ino
        assert not list(tmp_path.glob(".seedsync-retire-*"))
    finally:
        owner.shutdown()


@pytest.mark.parametrize("successor", [True, None, "stopped"])
def test_retry_terminal_handoff_requires_a_current_successor_after_native_retirement(tmp_path, successor):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"selected work")
    final.write_bytes(b"selected work")
    owner = CollisionWork(lambda: None, logging.getLogger("test"))
    tracker = _MoveMutationTracker("source")
    assert owner.compare_leaf(str(source), str(final), "pair-a", tracker) == "pending"
    claim = owner.claim
    authority = SimpleNamespace(invalidated=Event())
    command = Command(Command.Action.RETRY_MOVE, "source")
    scope = RetryCollisionSettlement(
        root="source", pair_id="pair-a", scanner=Mock(), invalidation=4, tracker=tracker, command=command,
        retired=RetiredRetryCollision(claim, authority, frozenset(), ("",)),
    )
    finish = Mock()
    observe = Mock(return_value=RetryCollisionObservation(True, False))
    try:
        assert owner.comparison.result(timeout=3)[0] == "equal"
        assert owner.start_terminal(claim, scope, Mock(return_value=None), Mock())
        settlement = owner.settlement
        assert settlement.attempt.result(timeout=3).disposition == "equal"
        assert _advance_terminal(owner, observe_retry=observe, finish_invalidation=finish) is None
        assert scope.scan_deadline is not None
        scope.scanner.force_scan.assert_called_once()
        assert finish.call_count == 1 and finish.call_args.args[:4] == ("source", "pair-a", 4, True)
        assert _advance_terminal(owner, observe_retry=observe, finish_invalidation=finish) is None
        assert not settlement.settled.done() and command.retry_collision_result is None

        observe.return_value = RetryCollisionObservation(True, True if successor == "stopped" else successor)
        if successor == "stopped":
            authority.invalidated.set()
        handoff = _advance_terminal(owner, observe_retry=observe, finish_invalidation=finish)
        assert handoff.command is command and handoff.released_claim is claim
        assert handoff.released_authority is (None if successor is True else authority)
        assert command.retry_collision_result is (scope.retired if successor is True else scope.SUPERSEDED)
        assert handoff.settled is settlement.settled and not handoff.settled.done()
        handoff.settled.set_result(None)
        assert owner.idle() and _advance_terminal(owner, finish_invalidation=finish) is None
        assert finish.call_count == 1 and not source.exists() and final.read_bytes() == b"selected work"
    finally:
        owner.shutdown()


def test_collision_preparation_visible_at_submit_and_cleared_on_refusal():
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    owner = Mock()

    def refuse(task):
        assert work.preparation is owner
        raise RuntimeError("no worker")

    try:
        with patch.object(work.executor(), "submit", side_effect=refuse):
            assert not work.start_preparation(owner, Mock())
        assert work.idle() and owner.future is None
    finally:
        work.shutdown()


@pytest.mark.parametrize("refusal", ["compare", "restore"])
def test_worker_refusal_keeps_claim_recoverable_and_allows_next_comparison(tmp_path, refusal):
    source, final = tmp_path / "source", tmp_path / "final"
    source.write_bytes(b"selected")
    final.write_bytes(b"selected")
    before = source.stat(), final.stat()
    work = CollisionWork(lambda: None, logging.getLogger("test"))
    try:
        if refusal == "compare":
            work.executor().shutdown()
        assert work.compare_leaf(str(source), str(final)) == "pending"
        work.comparison.result(timeout=3)
        if refusal == "restore":
            work.executor().shutdown()
            settled = work.request_restore(work.claim)
            assert not settled.done() and work.settlement.retry_at > 0
            work.settlement.retry_at = 0
            assert work.request_restore(work.claim) is settled
            settled.result(timeout=3)
        else:
            assert work.settle_for_tree(str(source), str(final)) == "retry"
        assert work.idle() and work.cached_outcome(str(source), str(final)) is None
        assert source.stat().st_ino == before[0].st_ino and final.stat().st_ino == before[1].st_ino
        assert not list(tmp_path.glob(".seedsync-retire-*"))
        assert work.compare_leaf(str(source), str(final)) == "pending"
        assert work.comparison.result(timeout=3)[0] == "equal"
        assert work.settle_for_tree(str(source), str(final)) == "equal"
        assert not source.exists() and final.stat().st_ino == before[1].st_ino
    finally:
        work.shutdown()
