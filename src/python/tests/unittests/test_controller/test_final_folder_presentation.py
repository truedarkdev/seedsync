from datetime import datetime, timedelta
from weakref import ref

import pytest

from controller.controller import Controller
from controller.final_folder_presentation import ChildScanWait, FinalFolderPresentationHolds, FinalPresentationSources
from controller.placement_completion import FinalPublicationReceipt, MoveBinding, MoveFence, MovePublicationScope
from controller.scan.contract import LocalNamespace, ScannerResult
from controller.scan.progressive import _ProgressiveScanAccumulator
from model import ModelFile
from system import SystemFile


ROOT_NAME = "folder"
PAIR_ID = "selected"
FENCE = MoveFence(PAIR_ID, ROOT_NAME, 4, 17)
BINDING = MoveBinding(2, 7, "/final", "/stage")
STAMP = datetime(2026, 1, 1)


@pytest.fixture
def final_sources():
    projected = {}
    published = set()
    bindings = {}
    incompatible = set()

    def publish(sources):
        projected.clear()
        projected.update(sources)

    def current_binding(file_id, pair_id, require_published):
        return bindings.get((file_id, pair_id)) if not require_published or file_id in published else None

    owner = FinalPresentationSources(publish, current_binding, lambda receipt: receipt.scope.fence not in incompatible)

    def record(pair, name=ROOT_NAME):
        file_id = ModelFile.build_file_id(name, pair)
        bindings[file_id, pair] = BINDING
        receipt = FinalPublicationReceipt(
            MovePublicationScope(MoveFence(pair, name, 4, 17), BINDING), SystemFile(name, 10), STAMP,
        )
        owner.record(file_id, receipt)
        return file_id, receipt

    return owner, record, projected, published, bindings, incompatible


def test_final_source_handoff_requires_markers_on_reconcile_and_honors_scope(final_sources):
    owner, record, projected, published, bindings, incompatible = final_sources
    own_id, own = record(PAIR_ID)
    peer_id, peer = record("peer")
    assert projected == {own_id: own.source, peer_id: peer.source}
    published.add(peer_id)
    owner.synchronize()
    assert projected == {peer_id: peer.source} and owner.file_ids() == (peer_id,)

    own_id, own = record(PAIR_ID)
    published.add(own_id)
    bindings[own_id, PAIR_ID] = BINDING._replace(refresh_generation=9)
    owner.synchronize()
    assert projected == {peer_id: peer.source}
    incompatible.add(peer.scope.fence)
    owner.synchronize()
    assert not projected and not owner


def test_stale_or_wrong_root_receipt_leaves_current_final_source_intact(final_sources):
    owner, record, projected, published, _, incompatible = final_sources
    file_id, current = record(PAIR_ID)
    published.add(file_id)
    peer_id, peer = record(PAIR_ID, "another")
    published.add(peer_id)
    stale_fence = FENCE._replace(token=FENCE.token - 1)
    incompatible.add(stale_fence)
    stale = FinalPublicationReceipt(MovePublicationScope(stale_fence, BINDING), SystemFile(ROOT_NAME, 4), STAMP)

    owner.record(file_id, stale)
    owner.record(file_id, peer)
    owner.synchronize()

    assert owner.get(file_id) is current
    assert projected == {file_id: current.source, peer_id: peer.source}


def test_final_source_retires_only_on_newer_unprotected_local_pair(final_sources):
    owner, record, projected, published, _, _ = final_sources
    own_id, own = record(PAIR_ID)
    peer_id, peer = record("peer")
    published.update((own_id, peer_id))

    later = STAMP + timedelta(seconds=1)
    owner.retire_after_local_scan(PAIR_ID, STAMP, set())
    owner.retire_after_local_scan(PAIR_ID, later, {ROOT_NAME})
    owner.retire_after_local_scan("unrelated", later, set())
    assert projected == {own_id: own.source, peer_id: peer.source}
    owner.retire_after_local_scan(PAIR_ID, later, set())
    assert projected == {peer_id: peer.source}


@pytest.mark.parametrize("change", [
    "matching", "missing", "stage", "collision", "checkpoint", "short", "mtime", "created", "peer",
    "early_stage", "later_stage", "session", "takeover", "complete",
])
def test_local_completion_followed_by_next_manifest_only_bridges_matching_final(final_sources, change):
    owner, record, projected, published, _, _ = final_sources
    key, _ = record(PAIR_ID)
    published.add(key)

    def leaf(size=10, *, stage=False, mtime=1, created=STAMP):
        root = SystemFile(ROOT_NAME, size, is_staging=stage, time_created=created, mtime_ns=mtime)
        root.path_pair_id = PAIR_ID
        return root

    def event(generation, files, *, full=False):
        return ScannerResult(
            STAMP, files, generation=generation, session_token="local", is_progress=True,
            is_scan_final=full, is_full_snapshot=full, scanned_path_pair_ids={PAIR_ID},
            completed_path_pair_ids={PAIR_ID} if full else set(),
            full_snapshot_path_pair_ids={PAIR_ID} if full else set(),
            scan_started_at=STAMP + timedelta(seconds=generation),
        )

    source = leaf()
    owner.record(key, FinalPublicationReceipt(MovePublicationScope(FENCE, BINDING), source, STAMP))
    later = STAMP + timedelta(seconds=5)
    observed = leaf(8 if change == "short" else 10, stage=change == "stage",
                    mtime=2 if change == "mtime" else 1, created=later if change == "created" else STAMP)
    observed.has_staging_collision = change == "collision"
    observed.status_sidecar_ready = change == "checkpoint"
    if change == "peer":
        observed.path_pair_id = "other"
    scans = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    scans.set_session_token("local")
    final = event(5, [] if change == "missing" else [observed], full=True)
    successor = event(6, [leaf(stage=True)] if change == "early_stage" else [])
    scans.apply([final, successor])
    owner.retire_after_local_scan(PAIR_ID, later, set(), session="local", refreshing=scans.refreshing_final)
    assert key not in owner.file_ids()
    assert not owner.post_move_candidates({PAIR_ID: LocalNamespace(6, frozenset(), later)})
    bridge = change in ("matching", "later_stage", "session", "takeover", "complete")
    assert (key in projected) is bridge
    if not bridge:
        return
    if change == "later_stage":
        scans.apply([event(6, [leaf(stage=True)])])
    if change == "complete":
        scans.apply([event(6, [leaf()], full=True)])
    if change == "takeover":
        owner.transfer_takeover({key}, set())
    owner.release_confirmed("new" if change == "session" else "local", scans.refreshing_final)
    assert (key in projected) is (change == "matching")


def test_pre_move_fallback_requires_the_same_working_root_and_pending_move():
    scans = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    scans.set_session_token("local")
    previous = SystemFile(ROOT_NAME, 8, is_staging=True)
    current = SystemFile(ROOT_NAME, 10, is_staging=True)
    previous.path_pair_id = current.path_pair_id = PAIR_ID
    scans.apply([
        ScannerResult(STAMP, [previous], generation=5, session_token="local", is_progress=True,
                      scanned_path_pair_ids={PAIR_ID}, is_full_snapshot=True,
                      completed_path_pair_ids={PAIR_ID}, full_snapshot_path_pair_ids={PAIR_ID}),
        ScannerResult(STAMP, [current], generation=6, session_token="local", is_progress=True,
                      scanned_path_pair_ids={PAIR_ID}, is_scan_final=False),
    ])
    token = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 6)
    lookup = scans.pre_move_fallback
    assert lookup(PAIR_ID, current, "local", 6, token) is previous
    assert lookup(PAIR_ID, current.copy(), "local", 6, token) is None
    assert lookup(PAIR_ID, current, "other", 6, token) is None
    assert lookup(PAIR_ID, current, "local", 5, token) is None
    assert lookup(PAIR_ID, current, "local", 6, token + 1) is None
    other = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 6)
    assert lookup(PAIR_ID, current, "local", 6, token) is None
    scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, other, False)
    scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, token, True, STAMP)
    assert lookup(PAIR_ID, current, "local", 6, token) is None


@pytest.mark.parametrize("negative", [
    "healthy", "failed_then_manifest", "coalesced_failure", "incomplete_final", "incomplete_stage", "new_move",
])
def test_refreshing_receipt_rejects_negative_local_evidence(final_sources, negative):
    from types import SimpleNamespace
    from controller import ModelBuilder
    from controller.scan_drain import _drain_progressive_scan_updates

    owner, record, projected, published, _, _ = final_sources
    key, _ = record(PAIR_ID)
    published.add(key)
    root = SystemFile(ROOT_NAME, 10, time_created=STAMP, mtime_ns=1)
    root.path_pair_id = PAIR_ID
    owner.record(key, FinalPublicationReceipt(MovePublicationScope(FENCE, BINDING), root, STAMP))
    scans = _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    scans.set_session_token("local")
    controller = SimpleNamespace(
        _Controller__progressive_local_scan_state=scans, _Controller__path_pairs_by_id={PAIR_ID: object()},
        _final_presentation_sources=owner,
    )

    def drain(*events):
        process = SimpleNamespace(session_token="local", pop_results=lambda: list(events))
        return _drain_progressive_scan_updates(controller, "local", process)

    def event(generation, files=(), **kwargs):
        return ScannerResult(
            STAMP, list(files), generation=generation, session_token="local", is_progress=True,
            scanned_path_pair_ids={PAIR_ID}, scan_started_at=STAMP + timedelta(seconds=generation), **kwargs,
        )

    final = event(5, [root.copy()], is_full_snapshot=True,
                  completed_path_pair_ids={PAIR_ID}, full_snapshot_path_pair_ids={PAIR_ID})
    manifest = event(6, is_scan_final=False)
    failed = event(6, failed=True, unknown_path_pair_ids={PAIR_ID}, recoverable_failure_path_pair_ids={PAIR_ID},
                   failed_local_namespace_by_pair={PAIR_ID: frozenset()})
    successor = event(7, is_scan_final=False)
    if negative == "coalesced_failure":
        drain(final, manifest, failed, successor)
    else:
        drain(final, manifest)
        assert projected.get(key) is root and key not in owner.file_ids()
        if negative == "failed_then_manifest":
            drain(failed, successor)
        elif negative.startswith("incomplete"):
            roles = (negative != "incomplete_final", negative != "incomplete_stage")
            drain(event(6, [root.copy()], is_scan_final=False,
                        root_scan_outcomes_by_pair={PAIR_ID: {ROOT_NAME: roles}}))
        elif negative == "new_move":
            assert scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 6) is not None
            drain(event(6, is_scan_final=False))
    if negative not in ("healthy", "new_move"):
        assert scans.failure_pending(PAIR_ID, ROOT_NAME)
    assert PAIR_ID not in scans.completed_pairs()
    assert key not in owner.file_ids()
    builder = ModelBuilder()
    builder.set_remote_files([root])
    builder.set_local_files([])
    builder.set_transient_final_sources(projected)
    row = builder.build_model().get_file(key)
    assert row.local_present is (negative == "healthy")
    assert (row.state == ModelFile.State.DOWNLOADED) is (negative == "healthy")
    assert not builder.has_complete_local_coverage(key)


def test_final_source_scoped_takeover_and_lifecycle_discard_keep_peer_sources(final_sources):
    owner, record, projected, published, _, _ = final_sources
    own_id, _ = record(PAIR_ID)
    peer_id, peer = record("peer")
    other_id, other = record(PAIR_ID, "another")
    published.update((own_id, peer_id, other_id))

    owner.transfer_takeover({own_id}, set())
    assert projected == {peer_id: peer.source, other_id: other.source}
    owner.discard(other_id)
    assert projected == {peer_id: peer.source}
    owner.transfer_takeover(set(), {ROOT_NAME})
    assert not owner and not projected


def test_final_source_retries_projection_of_last_removed_receipt():
    file_id = ModelFile.build_file_id(ROOT_NAME, PAIR_ID)
    receipt = FinalPublicationReceipt(MovePublicationScope(FENCE, BINDING), SystemFile(ROOT_NAME, 10), STAMP)
    projected = {}
    fail = False

    def publish(sources):
        if fail:
            raise RuntimeError("model projection unavailable")
        projected.clear()
        projected.update(sources)

    owner = FinalPresentationSources(publish, lambda *_: BINDING, lambda _: True)
    owner.record(file_id, receipt)
    fail = True
    owner.discard(file_id)
    for _ in range(3):
        owner.synchronize()
    assert not owner and projected == {file_id: receipt.source}

    fail = False
    owner.synchronize()
    assert not projected


def test_final_source_owner_can_outlive_controller_without_retaining_it():
    controller = Controller.__new__(Controller)
    observed = ref(controller)
    owner = controller.final_publication.transient
    del controller
    assert observed() is None

    receipt = FinalPublicationReceipt(MovePublicationScope(FENCE, BINDING), SystemFile(ROOT_NAME, 10), STAMP)
    owner.record(ModelFile.build_file_id(ROOT_NAME, PAIR_ID), receipt)
    assert not owner


class LocalScanEvidence:
    session_token = "session"
    current_fence = FENCE
    completed_generation = FENCE[2]

    def awaits_folder_scan(self, pair_id, root_name, generation, token):
        return self.current_fence == (pair_id, root_name, generation, token)

    def has_root_move_invalidation(self, pair_id, root_name):
        return self.current_fence is not None and self.current_fence[:2] == (pair_id, root_name)

    def completed_pair_token(self, pair_id):
        assert pair_id == PAIR_ID
        return self.session_token, self.completed_generation


def root(pair_id, state=ModelFile.State.DEFAULT):
    row = ModelFile(ROOT_NAME, True)
    row.path_pair_id = pair_id
    row.remote_present = True
    row.remote_size = 100
    row.remote_modified_timestamp = STAMP
    row.state = state
    row.complete_local_coverage = state == ModelFile.State.DOWNLOADED
    return row


@pytest.fixture
def held_folder():
    holds = FinalFolderPresentationHolds()
    scans = LocalScanEvidence()
    remote = SystemFile(ROOT_NAME, 100, True)
    local = SystemFile(ROOT_NAME, 5, True)
    published = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    move = MovePublicationScope(FENCE, BINDING)
    holds.record_completed(published.file_id, published, remote, local, move, scans)
    return holds, scans, remote, local, published


def same_move(file_id, pair_id):
    assert file_id == ModelFile.build_file_id(ROOT_NAME, PAIR_ID) and pair_id == PAIR_ID
    return BINDING


def test_exercised_hold_survives_root_observation_and_rebuilds_after_complete_pair(held_folder):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    assert holds.should_keep(published, candidate, published, remote, local, **check)

    scans.current_fence = None
    assert not holds.retire(scans, same_move)
    assert holds.should_keep(published, candidate, published, remote, local, **check)
    scans.completed_generation += 1
    assert holds.retire(scans, same_move)
    assert not holds
    assert not holds.retire(scans, same_move)


def test_only_the_committed_same_source_and_existing_terminal_row_can_be_held(held_folder):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    peer = root("peer")
    assert holds.selected_keys({peer.file_id, candidate.file_id}) == {(PAIR_ID, ROOT_NAME)}
    assert not holds.should_keep(published, peer, published, remote, local, **check)
    assert not holds.should_keep(published, candidate, None, remote, local, **check)
    assert not holds.should_keep(published, candidate, published, SystemFile(ROOT_NAME, 100, True), local, **check)
    assert not holds.should_keep(published, candidate, published, remote, SystemFile(ROOT_NAME, 5, True), **check)
    assert not holds.should_keep(published, candidate, published, remote, local, **(check | {"explicitly_stopped": True}))
    candidate.explicitly_stopped = True
    assert not holds.should_keep(published, candidate, published, remote, local, **check)
    scans.current_fence = None
    assert not holds.retire(scans, same_move)
    assert not holds


@pytest.mark.parametrize("revocation", ["layout", "lifecycle", "refresh_or_missing_marker", "session", "new_fence"])
def test_withheld_row_rebuilds_when_its_own_move_proof_is_revoked(held_folder, revocation):
    holds, scans, remote, local, published = held_folder
    candidate = root(PAIR_ID)
    assert holds.should_keep(published, candidate, published, remote, local,
                             scans=scans, current_binding=same_move, explicitly_stopped=False)
    binding = BINDING
    if revocation == "session":
        scans.session_token = "restarted"
    elif revocation == "new_fence":
        scans.current_fence = (PAIR_ID, ROOT_NAME, FENCE[2], FENCE[3] + 1)
    elif revocation == "layout":
        binding = (2, 8, "/other-final", "/stage")
    elif revocation == "lifecycle":
        binding = (3, 7, "/final", "/stage")
    else:
        binding = None
    assert holds.retire(scans, lambda _file_id, _pair_id: binding)
    assert not holds


def test_record_requires_an_already_published_terminal_root_and_current_move_fence():
    holds = FinalFolderPresentationHolds()
    scans = LocalScanEvidence()
    remote = SystemFile(ROOT_NAME, 100, True)
    local = SystemFile(ROOT_NAME, 5, True)
    incomplete = root(PAIR_ID)
    complete = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    move = MovePublicationScope(FENCE, BINDING)
    holds.record_completed(incomplete.file_id, incomplete, remote, local, move, scans)
    assert not holds
    scans.current_fence = None
    holds.record_completed(complete.file_id, complete, remote, local, move, scans)
    assert not holds


@pytest.mark.parametrize("release", ["session", "scope", "competing", "cancelled"])
def test_child_scan_wait_follows_only_its_committed_fence(release):
    holds = FinalFolderPresentationHolds()
    scans = _ProgressiveScanAccumulator()
    scans.set_session_token("original")
    token = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 4)
    current = True
    child = ROOT_NAME + "/payload"
    holds.await_child_scan(PAIR_ID, ROOT_NAME, ChildScanWait("original", token, child, lambda: current), scans)

    def moving(pair=PAIR_ID, root_name=ROOT_NAME, stopped=None):
        return holds.keep_moving(pair, root_name, scans, lambda name, key: (name, key) == stopped)

    assert not moving()
    scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, token, True, STAMP)
    assert not moving(pair="peer") and not moving(root_name="unrelated")
    assert not moving(stopped=(child, PAIR_ID))
    assert moving()
    assert not holds.retire(scans, same_move)
    if release == "session":
        scans.set_session_token("replacement")
    elif release == "scope":
        current = False
    elif release == "competing":
        scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 5)
    else:
        scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, token, False)
    assert not moving()
    assert holds.retire(scans, same_move)
    assert not holds
    assert not holds.retire(scans, same_move)


@pytest.mark.parametrize("prior", ["child", "unfinished", "root", "later", "newer_generation"])
def test_folder_can_remain_settled_while_an_earlier_child_awaits_a_scan(prior):
    scans = _ProgressiveScanAccumulator()
    scans.set_session_token("local")
    earlier = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 5 if prior == "newer_generation" else 3)
    if prior != "unfinished":
        scans.finish_root_invalidation(
            PAIR_ID, ROOT_NAME, earlier, True, STAMP + timedelta(seconds=1) if prior == "later" else STAMP,
            child_path=None if prior == "root" else ROOT_NAME + "/part",
        )
    token = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 4)
    scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, token, True, STAMP)
    move = MovePublicationScope(MoveFence(PAIR_ID, ROOT_NAME, 4, token), BINDING)
    holds = FinalFolderPresentationHolds()
    published = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    remote = SystemFile(ROOT_NAME, 100, True)
    local = SystemFile(ROOT_NAME, 100, True, has_staging_origin=True)
    holds.record_completed(published.file_id, published, remote, local, move, scans)
    # No extra physical authority is granted by a presentation hold.
    assert not scans.awaits_post_move_scan(*move.fence)
    candidate = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    candidate.final_move_pending = True
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    assert holds.should_keep(published, candidate, published, remote, local, **check) is (prior == "child")
    scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 5)
    assert not holds.should_keep(published, candidate, published, remote, local, **check)


def test_equal_replayed_staging_tree_cannot_reopen_a_committed_move(held_folder):
    holds, scans, remote, local, published = held_folder
    local.is_staging = True
    local.add_child(SystemFile("original", 5))
    replay = SystemFile(ROOT_NAME, 5, True, is_staging=True)
    replay.add_child(SystemFile("original", 5))
    changed = SystemFile(ROOT_NAME, 5, True, is_staging=True)
    changed.add_child(SystemFile("different", 5))
    candidate = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    candidate.final_move_pending = True
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)

    assert not holds.should_keep(published, candidate, published, remote, changed, **check)
    assert not holds.should_keep(published, root(PAIR_ID), published, remote, replay, **check)
    assert holds.should_keep(published, candidate, published, remote, replay, **check)
    # Once the fence releases, the last render may bridge the captured source only.
    scans.current_fence = None
    assert not holds.retire(scans, same_move)
    assert not holds.should_keep(published, candidate, published, remote, replay, **check)


@pytest.mark.parametrize("mixed", [False, True])
def test_committed_folder_does_not_reenter_moving_while_final_scan_is_being_adopted(held_folder, mixed):
    holds, scans, remote, local, published = held_folder
    local.is_staging = not mixed
    local.has_staging_origin = True
    scans.current_fence = None
    candidate = root(PAIR_ID, ModelFile.State.DOWNLOADED)
    candidate.final_move_pending = True
    first = SystemFile(ROOT_NAME, 100, True)
    first.path_pair_id = PAIR_ID
    scans.current_root_scan_source_with_proof = lambda pair, name: (first, scans.session_token, FENCE[2] + 1)
    check = dict(scans=scans, current_binding=same_move, explicitly_stopped=False)
    assert not holds.retire(scans, same_move)
    assert holds.should_keep(published, candidate, published, remote, local, **check)
    assert not holds.should_keep(published, candidate, published, remote, first, **check)
    candidate.final_move_active = True
    assert not holds.should_keep(published, candidate, published, remote, local, **check)
    scans.completed_generation += 1
    assert holds.retire(scans, same_move)


@pytest.mark.parametrize("release", ["final", "failure", "session", "superseded", "stopped", "competing"])
@pytest.mark.parametrize("scan_before_next_render", [False, True])
def test_child_move_remains_visible_until_its_root_observation_is_adopted(release, scan_before_next_render):
    from controller.scan.scanner_process import ScannerResult

    holds, scans = FinalFolderPresentationHolds(), _ProgressiveScanAccumulator(retain_remote_fingerprints=False)
    scans.set_session_token("original")
    token = scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 4)
    scans.finish_root_invalidation(PAIR_ID, ROOT_NAME, token, True, STAMP)
    current = True
    child = ROOT_NAME + "/payload"
    holds.await_child_scan(PAIR_ID, ROOT_NAME, ChildScanWait("original", token, child, lambda: current), scans)

    def observe(generation, *, done=False, failed=False):
        folder = SystemFile(ROOT_NAME, 100, True)
        folder.path_pair_id = PAIR_ID
        folder.add_child(SystemFile("payload", 100, False))
        scans.apply([ScannerResult(
            STAMP + timedelta(seconds=2), [] if failed else [folder], generation=generation,
            session_token="original", scanned_path_pair_ids={PAIR_ID}, is_progress=True,
            is_scan_final=done or failed, failed=failed, is_full_snapshot=done,
            completed_path_pair_ids={PAIR_ID} if done else set(),
            full_snapshot_path_pair_ids={PAIR_ID} if done else set(),
            unknown_path_pair_ids={PAIR_ID} if failed else set(),
            scan_started_at=STAMP + timedelta(seconds=1),
            root_scan_outcomes_by_pair={} if failed else {PAIR_ID: {ROOT_NAME: (True, True)}},
        )], {PAIR_ID})

    def moving():
        return holds.keep_moving(PAIR_ID, ROOT_NAME, scans, lambda *_: False)

    if not scan_before_next_render:
        assert moving()
    observe(5)
    assert not scans.has_root_move_invalidation(PAIR_ID, ROOT_NAME)
    assert scans.completed_pair_token(PAIR_ID) is None
    assert scans.current_root_scan_source_with_proof(PAIR_ID, ROOT_NAME) is not None
    assert not holds.retire(scans, same_move)
    assert moving()
    if release == "final":
        observe(5, done=True)
        assert scans.completed_pair_token(PAIR_ID) == ("original", 5)
    elif release == "failure":
        observe(5, failed=True)
    elif release == "session":
        scans.set_session_token("next")
    elif release == "superseded":
        observe(6)
    elif release == "stopped":
        assert not holds.keep_moving(PAIR_ID, ROOT_NAME, scans, lambda name, *_: name == child)
        current = False
    else:
        scans.begin_root_invalidation(PAIR_ID, ROOT_NAME, 5)
    assert not moving()
    assert holds.retire(scans, same_move)
    assert not holds
