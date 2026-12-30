"""Production-boundary discriminator for no-overlay pending regular completion."""
import json
import errno
import os
import queue
import threading
import time
import pytest
from lftp import LftpJobStatus
from datetime import datetime
from unittest.mock import patch
from common.path_pair import PathPair
from controller.pending_completion import PendingCompletions
from controller import placement_completion, placement_publication, stage_publication
from controller.controller import Controller, _MoveMutationTracker
import controller.model_updater as updater_module
from controller.automatic_placement import _AutomaticMoveBoundary
from controller.model_updater import ModelUpdater
from controller.placement_completion import MoveBinding
from controller.move_copy_ownership import AutomaticCopyPlacement
import controller.scan.multi_path_active_scanner as active_module
from controller.scan.local_scanner import LocalScanner
from controller.scan.multi_path_scanner import MultiPathLocalScanner
from controller.scan.scanner_process import ScannerProcess, ScannerResult
from model import Model, ModelFile
from model.diff import ModelDiffUtil
from system import SystemFile
from system.scanner import SystemScanner
from tests.private_capture_fixture import private_capture_paths, private_capture_session
from tests.unittests.test_controller import test_model_updater as model_updater_cases
from tests.unittests.test_controller import test_controller as controller_cases
from tests.pending_completion_fixture import completion_progress_field


@pytest.mark.parametrize("copied", [False, True], ids=["native", "copy"])
def test_verified_folder_move_supplies_local_source_before_the_next_scan(tmp_path, copied):
    from types import SimpleNamespace
    from controller.model_builder import ModelBuilder
    from controller.model_updater import _ProgressiveScanAccumulator

    staging, final = tmp_path / "staging", tmp_path / "final"
    staged_folder, final_folder = staging / "folder", final / "folder"
    (staged_folder / "season").mkdir(parents=True)
    (staged_folder / "season" / "file.bin").write_bytes(b"0123456789")
    final.mkdir()
    staged_identity = staged_folder.stat()
    tracker = _MoveMutationTracker()

    def publish(operation):
        operation()
        return True

    accumulator = _ProgressiveScanAccumulator()
    session = "folder-move-session"
    accumulator.set_session_token(session)
    token = accumulator.begin_root_invalidation("pair", "folder", 7)
    native_rename = placement_publication.rename_staging_no_replace
    with patch.object(placement_publication, "rename_staging_no_replace",
                      side_effect=lambda *args: OSError(errno.EXDEV, "copy required") if copied else native_rename(*args)):
        stage_publication.publish_bound_stage(
            str(staged_folder), str(final_folder), tracker,
            SimpleNamespace(publish_no_replace=publish, copy_private=lambda operation: operation()),
        )
    assert not staged_folder.exists()
    assert (final_folder / "season" / "file.bin").read_bytes() == b"0123456789"
    assert tracker.published_directory is not None
    path, destination, manifest = tracker.published_directory
    assert path == str(final_folder)
    assert os.path.samestat(destination, final_folder.stat())
    if os.name == "posix":
        assert os.path.samestat(destination, staged_identity) is not copied
    completed = datetime.now()
    owner = SimpleNamespace(_Controller__progressive_local_scan_state=accumulator,
                            _Controller__local_scan_process=SimpleNamespace(session_token=session))
    boundary = _AutomaticMoveBoundary.__new__(_AutomaticMoveBoundary)
    boundary._AutomaticMoveBoundary__controller = owner
    file = ModelFile("folder", True)
    file.path_pair_id = "pair"
    boundary._AutomaticMoveBoundary__file = file
    boundary._AutomaticMoveBoundary__requires_pending_regular = False
    boundary._AutomaticMoveBoundary__pending_regular = None
    boundary._AutomaticMoveBoundary__publication_binding = MoveBinding(0, 0, str(final), str(staging))
    boundary.publication_scope = None
    boundary.final_publication = None
    boundary.bind_move_invalidation("pair", "folder", 7, token)
    boundary.record_final_publication(destination, completed, directory_manifest=manifest)
    assert boundary.final_publication is None

    accumulator.finish_root_invalidation("pair", "folder", token, True, completed)
    boundary.record_final_publication(destination, completed)
    assert boundary.final_publication is None and boundary.publication_scope is not None
    peer_token = accumulator.begin_root_invalidation("pair", "folder", 7)
    boundary.record_final_publication(destination, completed, directory_manifest=manifest)
    assert boundary.final_publication is None
    accumulator.finish_root_invalidation("pair", "folder", peer_token, False)

    owner._Controller__local_scan_process.session_token = ""
    boundary.record_final_publication(destination, completed, directory_manifest=manifest)
    assert boundary.final_publication is None
    owner._Controller__local_scan_process.session_token = session
    boundary.record_final_publication(destination, completed, directory_manifest=manifest)
    receipt = boundary.final_publication
    assert receipt.scope is boundary.publication_scope
    assert receipt.completed_at == completed
    source = receipt.source
    assert source.path_pair_id == "pair" and source.size == 10
    season, = source.iter_children()
    leaf, = season.iter_children()
    assert season.name == "season" and not leaf.is_staging and leaf.name == "file.bin" and leaf.size == 10

    builder = ModelBuilder()
    builder.set_remote_files([source])
    file_id = ModelFile.build_file_id("folder", "pair")
    builder.set_local_files([])
    builder.set_downloaded_files({file_id})
    builder.set_final_move_succeeded_files({file_id})
    assert builder.build_model().get_file(file_id).state == ModelFile.State.DELETED
    builder.set_transient_final_sources({file_id: source})
    root = builder.build_model().get_file(file_id)
    assert root.state == ModelFile.State.DOWNLOADED and root.complete_local_coverage


@pytest.mark.parametrize("failure", ["timestamp", "manifest"])
def test_optional_final_projection_failure_preserves_completed_move(tmp_path, monkeypatch, failure):
    final, staging = tmp_path / "final", tmp_path / "stage"
    final.mkdir()
    staging.mkdir()
    folder = failure == "manifest"
    staged = staging / "sample"
    if folder:
        staged.mkdir()
    payload = staged / "payload" if folder else staged
    payload.write_bytes(b"finished")
    staged_stat = staged.stat()
    fixture = controller_cases.TestController()
    fixture.setUp()
    controller = fixture.controller
    controller._Controller__legacy_local_path = str(final)
    controller._Controller__staging_path = str(staging)
    controller._Controller__local_scan_process.session_token = "capture-session"
    controller._Controller__local_scan_process.generation = 7
    controller._Controller__updater = ModelUpdater(controller)
    boundary = _AutomaticMoveBoundary.__new__(_AutomaticMoveBoundary)
    boundary._AutomaticMoveBoundary__controller = controller
    boundary._AutomaticMoveBoundary__file = ModelFile("sample", folder)
    boundary._AutomaticMoveBoundary__pending_regular = None
    boundary._AutomaticMoveBoundary__requires_pending_regular = False
    binding = MoveBinding(0, 0, str(final), str(staging))
    boundary._AutomaticMoveBoundary__publication_binding = binding
    boundary.copy_placement = AutomaticCopyPlacement(
        "sample", folder, binding, None, (), lambda operation: operation(), lambda *_: None,
    )
    boundary.publication_scope = boundary.final_publication = None

    def publish(operation):
        operation()
        return True

    class UnrepresentableTime(datetime):
        @classmethod
        def fromtimestamp(cls, *args):
            raise OverflowError("test Final timestamp out of range")

    exceptions = []
    original = boundary.record_final_publication

    def record(published, completed_at, **kwargs):
        if folder:
            kwargs["directory_manifest"] += (("malformed",),)
        try:
            original(published, completed_at, **kwargs)
        except (ValueError, OverflowError) as error:
            exceptions.append(type(error))
            raise

    monkeypatch.setattr(boundary, "publish_no_replace", publish)
    monkeypatch.setattr(boundary, "record_final_publication", record)
    if not folder:
        monkeypatch.setattr(placement_completion, "datetime", UnrepresentableTime)
    result = controller._Controller__move_from_staging(
        "sample", automatic_move_boundary=boundary, retirement_journal_enabled=False,
    )
    assert result is Controller.MoveFromStagingResult.COMPLETED
    assert exceptions == [ValueError if folder else OverflowError]
    assert boundary.final_publication is None
    scans = controller._Controller__progressive_local_scan_state
    assert scans.awaits_post_move_scan(*boundary.publication_scope.fence)
    destination = final / staged.name
    assert os.path.samestat(destination.stat(), staged_stat)
    assert not staged.exists() and (destination / "payload" if folder else destination).read_bytes() == b"finished"


@pytest.mark.parametrize("case", ["success", "temp_before", "temp_after", "direct_before", "direct_after", "replacement",
                                  "generation_reissue", "replacement_reissue", "changed_source", "cadence",
                                  "failed_result", "empty_result", "foreign_result", "old_result", "session_change",
                                  "fence_additional", "fence_committed", "fence_delete",
                                  "fence_wrong_token", "fence_wrong_pair", "fence_wrong_generation", "fence_missing", "fence_removed",
                                  "source_old_temp", "source_old_checkpoint", "source_recreated_temp", "source_partial_checkpoint",
                                  "source_committed_checkpoint", "source_two_checkpoints", "source_native", "source_ordinary", "source_exdev", "source_link", "source_recovery", "source_recovery_metadata_failure", "source_metadata_failure",
                                  "source_session", "source_session_missing", "source_owner", "source_unscoped_owner", "source_config", "source_lifecycle", "source_conflict",
                                  "source_direct_missing", "source_replaced", "source_delete", "source_confirmed", "source_restart",
                                  "source_partial_final", "source_postmove_config", "source_postmove_lifecycle"])
def test_no_overlay_real_move_while_local_full_scan_blocked(tmp_path, case, diagnostic_mode="enabled"):
    final=tmp_path/'final'; final.mkdir()
    stage=tmp_path/'stage'; stage.mkdir()
    for name in ('aa-earlier.bin','pending.bin','zz-slow.bin'):
        path=stage/name; path.write_bytes(b'123' if name=='aa-earlier.bin' else b'0123456789'); os.utime(path,ns=(1,1))
    pair='pair-b'; name='pending.bin'; file_id=ModelFile.build_file_id(name,pair)
    harness=controller_cases.TestController(); harness.setUp(); controller=harness.controller
    fixture=model_updater_cases.TestModelUpdater()._make_v092_pending_completion_controller(path_pair_id=pair)
    controller.__dict__.update(fixture.__dict__)
    retained = controller.final_publication.transient
    updater = controller._Controller__updater = ModelUpdater(controller)
    for attr in ('_Controller__move_from_staging','_reserve_move_attempt','_release_move_attempt',
                 '_record_download_completion', '_mark_successful_final_move_handoff',
                 '_mark_current_process_final_publication', '_record_path_pair_reconciliation',
                 'is_path_pair_reconciled'):
        controller.__dict__.pop(attr,None)
    controller._Controller__persist.display_progress_floors = {}
    path_pair=PathPair('/remote',str(final),name=pair,id=pair)
    controller._Controller__path_pairs_by_id={pair:path_pair}
    controller._Controller__path_pair_staging_paths={pair:str(stage)}
    controller._Controller__get_path_pair.return_value=path_pair
    controller._Controller__context.config.file_path=str(tmp_path/'settings.json')
    controller.scan_authority.local=set()
    controller.scan_authority.remote={pair}
    controller._path_pair_refresh.lock=threading.RLock()
    controller._path_pair_refresh.requested=False
    controller._path_pair_refresh.generation=0
    builder=controller._Controller__model_builder
    source_case = case.startswith("source_")
    if source_case:
        builder.set_local_files([])
        assert not builder._ModelBuilder__local_files_by_pair.get(pair)
    prior_temp = case in ("source_old_temp", "source_old_checkpoint", "source_recreated_temp", "source_partial_checkpoint")
    if prior_temp:
        # Before the status sidecar exists, even a preallocated temp file
        # contributes zero. Keep that real scan across the verified rename.
        temp = stage / (name + ".lftp")
        (stage / name).rename(temp)
        checkpoint = stage / (name + ".lftp.lftp-pget-status")
        credited = 8 if case == "source_partial_checkpoint" else 0
        if case in ("source_old_checkpoint", "source_partial_checkpoint"):
            checkpoint.write_text(f"size=10\n0.pos={credited}\n")
        scanner = LocalScanner(str(final), True, staging_path=str(stage), path_pair_id=pair)
        scanned = MultiPathLocalScanner([scanner]).scan()
        prior, = [item for item in scanned if item.name == name]
        assert prior.size == credited and prior.is_staging and prior.path_pair_id == pair
        assert prior.status_sidecar_ready is (case in ("source_old_checkpoint", "source_partial_checkpoint"))
        builder.set_local_files(scanned)
        if prior.status_sidecar_ready:
            checkpoint.unlink()
        temp.rename(stage / name)
    remote=[]
    for item in ('aa-earlier.bin',name,'zz-slow.bin'):
        f=SystemFile(item,10,False,mtime_ns=1); f.path_pair_id=pair; remote.append(f)
    builder.set_remote_files(remote)
    old=Model(); root=ModelFile(name,False); root.path_pair_id=pair
    root.state=ModelFile.State.DOWNLOADING; root.is_stoppable=True; root.remote_size=10
    old.add_file(root); controller._Controller__model=old
    assert old.active_progress_overlays_snapshot()=={}
    assert old.published_file_with_job_identity(file_id)[1] is None
    controller._Controller__prev_downloading_file_names={(name,pair,None)}
    controller._pending_completions=PendingCompletions()
    entered=queue.Queue();release=threading.Event();release_early=threading.Event()
    original_scan=SystemScanner.scan_single_if_present
    def block(system_scanner,candidate):
        if candidate=='aa-earlier.bin': entered.put('early'); assert release_early.wait(10)
        if candidate=='zz-slow.bin': entered.put('late'); assert release.wait(10)
        return original_scan(system_scanner,candidate)
    assert isinstance(controller._Controller__updater, ModelUpdater)
    assert controller._Controller__updater._controller is controller
    two_checkpoints = case == "source_two_checkpoints"
    committed_checkpoint = two_checkpoints or case == "source_committed_checkpoint"
    process=ScannerProcess(LocalScanner(str(final),committed_checkpoint,staging_path=str(stage),path_pair_id=pair),60000,False)
    controller._Controller__local_scan_process=process
    if committed_checkpoint:
        # Commit a parsed checkpoint, then let the next working set
        # observe a newer Stage before the move while a sibling lags.
        controller._Controller__explicit_staging_path_configured = True
        checkpoint = stage / (name + ".lftp-pget-status")
        checkpoint.write_text("size=10\n0.pos=8\n")
        process.run_init()
        process.force_scan()
        process.run_loop()
        running = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "")
        running.path_pair_id = pair
        running.total_transfer_state = LftpJobStatus.TransferState(9, 10, 90, 100, 0)
        controller._Controller__lftp.status.return_value = [running]
        controller._lftp_status.next_poll_at = None
        updater.update()
        prior = builder.get_local_source_root(file_id)
        assert prior.is_staging and prior.size == 8 and prior.status_sidecar_coverage == (8, 10)
        checkpoint.unlink()
    real_pop = process.pop_results
    intake = {"hold": source_case, "events": []}
    def gated_pop(*args, **kwargs):
        if intake["hold"]: return []
        events = real_pop(*args, **kwargs)
        intake["events"].extend(events)
        return events
    process.pop_results = gated_pop
    first_done=threading.Event(); continue_scan=threading.Event(); scan_events=[]
    second_done, third_started, finish_third = threading.Event(), threading.Event(), threading.Event()
    real_publish=process._ScannerProcess__publish_result
    def capture_result(result):
        real_publish(result)
        scan_events.append((result.generation, result.is_scan_final, result.failed, tuple(result.completed_path_pair_ids)))
        if case == "source_ordinary":
            if result.generation == 2 and result.is_scan_final:
                second_done.set()
            if result.generation == 3 and not result.is_scan_final and not third_started.is_set():
                third_started.set()
                assert finish_third.wait(10)
    process._ScannerProcess__publish_result=capture_result
    finish_scan = process._ScannerProcess__finish_scan

    def hold_first_scan(started, targets):
        # A superseded traversal finishes without a terminal result. Hold the
        # actual coordinator before its replacement can consume the wake.
        if process.generation == (2 if committed_checkpoint else 1):
            first_done.set()
            assert continue_scan.wait(15)
        finish_scan(started, targets)

    process._ScannerProcess__finish_scan = hold_first_scan

    def consume_new_final():
        # A scanner callback starts before its result is available to the
        # updater. Require the exact new final at the real consumer boundary.
        previous = process.generation
        offset = len(intake["events"])
        continue_scan.set()
        process.force_scan(pair)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.has_pending_results():
                updater.update()
                if any(row.generation > previous and row.is_scan_final and not row.failed
                       and pair in row.completed_path_pair_ids for row in intake["events"][offset:]):
                    return previous
            time.sleep(0.02)
        pytest.fail(f"New Local final was not consumed after generation {previous}: {scan_events}")

    from controller.scan.multi_path_active_scanner import MultiPathActiveScanner
    active_scanner=MultiPathActiveScanner({pair:str(stage)},use_temp_file=False)
    active_process=ScannerProcess(active_scanner,1000 if case == "cadence" else 1,False)
    active_process.run_init()
    controller._Controller__active_scanner=active_scanner
    controller._Controller__active_scan_process=active_process
    controller.__dict__.pop('_Controller__set_active_scanner_files',None)
    capture=tmp_path/'capture'; capture.mkdir()
    env={'SEEDSYNC_PRIVATE_TERMINAL_JOIN':'1','SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID':file_id,
         'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR':str(capture)}
    if diagnostic_mode == "disabled": env['SEEDSYNC_PRIVATE_TERMINAL_JOIN'] = '0'
    if diagnostic_mode == "failing": env['SEEDSYNC_PRIVATE_STATUS_JOIN_DIR'] = str(capture/'missing')
    candidates=[]; original_diff=ModelDiffUtil.diff_models
    def observe(before,after):
        result=original_diff(before,after)
        try:
            f=after.get_file(file_id); candidates.append((f.state.name,f.complete_local_coverage))
        except Exception: pass
        return result
    observed=[]; boundaries=[]; publication_errors=[]
    negative_case = case in ("failed_result", "empty_result", "foreign_result", "old_result")
    reissue_case = case in ("generation_reissue", "replacement_reissue", "changed_source", "session_change") or negative_case
    reissue = {"triggered": False, "requests": [], "proofs": [], "allow_publish": False}
    original_current = updater_module._pending_regular_proof_current
    original_set_requests = active_scanner.set_pending_regular_requests
    def set_requests(requests):
        reissue["requests"].append(list(requests))
        return original_set_requests(requests)
    def current_proof(owner, target, own_fence=None):
        nonlocal active_process
        proof = original_current(owner, target, own_fence)
        if proof is not None: reissue["proofs"].append(proof)
        if reissue_case and proof is not None and not reissue["triggered"]:
            reissue["triggered"] = True
            record = owner._pending_completions.regular.record(target)
            reissue["old_generation"] = active_process.generation
            reissue["old_job"] = record[3]
            reissue["old_proof"] = dict(proof)
            active_process.force_scan(record[2])
            active_process._ScannerProcess__run_inline_scan()
            if case == "session_change":
                old_process = active_process
                reissue["old_session"] = old_process.session_token
                stale = old_process.pop_latest_result()
                assert stale is not None
                stale.pending_regular_proofs = {target: dict(proof)}
                active_process = ScannerProcess(active_scanner, 1, False)
                active_process.run_init()
                assert active_process.session_token != reissue["old_session"]
                owner._Controller__active_scan_process = active_process
                active_process._ScannerProcess__queue.put(stale)
                old_process.close_queues()
            if negative_case:
                result = active_process.pop_latest_result()
                assert result is not None
                if case == "failed_result": result.failed = True
                else: result.pending_regular_proofs = {}
                active_process._ScannerProcess__queue.put(result)
            if case == "replacement_reissue":
                replacement = LftpJobStatus(2, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, name, "")
                replacement.path_pair_id = pair
                assert owner is controller
                updater._clear_replaced_pending_completion_floors([replacement])
                assert owner._pending_completions.regular.record(target) is None
                assert not owner._pending_completions.regular.has_proof(target)
                authority = dict(lftp_status_poll_authoritative=True, lftp_status_snapshot_fresh=True,
                                 lftp_status_poll_healthy=True, lftp_status_source="fresh_healthy")
                updater._handle_lftp_completion_detection([(name, pair, None)], True, **authority)
                updater._handle_lftp_completion_detection([], True, retired_job_identities={target: (2, "pget")}, **authority)
            return None
        return proof
    original_probe=active_module._probe_pending_regular
    original_rename=placement_publication.rename_no_replace
    source_identity=os.lstat(stage/name)
    rename_injections=[]
    def rename(source, destination):
        if case in ("source_exdev", "source_link", "source_recovery", "source_recovery_metadata_failure") and os.path.abspath(source) == os.path.abspath(stage/name) and not rename_injections:
            rename_injections.append(True)
            raise OSError(errno.EXDEV if case == "source_exdev" else errno.EOPNOTSUPP, "injected capability")
        return original_rename(source, destination)
    real_unlink=os.unlink
    claim_failure=[]
    def unlink(path, *args, **kwargs):
        if case in ("source_recovery", "source_recovery_metadata_failure") and os.path.basename(path).startswith(".seedsync-retire-") and not claim_failure:
            claim_failure.append(True)
            raise OSError(errno.EIO, "injected interrupted claim unlink")
        return real_unlink(path, *args, **kwargs)
    original_capture=_MoveMutationTracker.capture_regular_destination
    def capture_destination(tracker, path, expected):
        if case in ("source_metadata_failure", "source_recovery_metadata_failure"):
            with patch.object(os, "lstat", side_effect=OSError(errno.EIO, "metadata unavailable")):
                return original_capture(tracker, path, expected)
        return original_capture(tracker, path, expected)
    recreated = []
    publication_receipts=[]
    original_record=_AutomaticMoveBoundary.record_final_publication
    def record_publication(boundary, published, completed_at, **kwargs):
        original_record(boundary, published, completed_at, **kwargs)
        receipt=boundary.final_publication
        if receipt is not None and receipt.source.name == name and receipt.source.path_pair_id == pair:
            assert ModelFile.build_file_id(receipt.source.name, receipt.source.path_pair_id) == file_id
            publication_receipts.append((receipt, kwargs, published))
            if case == "source_recreated_temp":
                # Real rename and verification have completed but the receipt
                # has not reached FinalPresentationSources. Simulate an early
                # adoption, with rounded timestamps identical to the old scan.
                assert file_id not in retained and os.path.samestat((final / name).stat(), published)
                temp.write_bytes(b"")
                os.utime(temp, ns=(1, 1))
                assert temp.stat().st_ino != published.st_ino
                stage_reader = SystemScanner(str(stage), staging=True)
                stage_reader.set_lftp_temp_suffix(".lftp")
                with patch.object(SystemScanner, "_SystemScanner__get_created_time", return_value=prior.timestamp_created):
                    replacement = stage_reader.scan_single(name)
                LocalScanner._LocalScanner__mark_staging_file_tree(replacement)
                replacement.path_pair_id = pair
                assert replacement == prior and replacement is not prior
                builder.adopt_local_root_scan_sources({file_id: (replacement, process.session_token, process.generation)})
                assert builder.get_local_source_root(file_id) is replacement
                recreated.append(replacement)
            if case == "source_ordinary":
                assert boundary._AutomaticMoveBoundary__requires_pending_regular is False
                assert boundary._AutomaticMoveBoundary__pending_regular is None
            if case == "source_postmove_config":
                controller._path_pair_refresh.generation += 1
            elif case == "source_postmove_lifecycle":
                controller.transfer_lifecycle.advance(file_id)
    original_publish=_AutomaticMoveBoundary.publish_no_replace
    original_bind=_AutomaticMoveBoundary.bind_move_invalidation
    fence_injected=[]
    def bind(boundary, pair_id, root_name, generation, token):
        if case == "fence_missing":
            fence_injected.append(True); return
        if case == "fence_wrong_token": token += 1
        if case == "fence_wrong_pair": pair_id = "other-pair"
        if case == "fence_wrong_generation": generation += 1
        original_bind(boundary, pair_id, root_name, generation, token)
        accumulator=controller._Controller__progressive_local_scan_state
        if case == "fence_removed":
            accumulator.finish_root_invalidation(pair, name, token, False)
        elif case == "fence_additional":
            accumulator.begin_root_invalidation(pair, name, generation)
        elif case == "fence_committed":
            accumulator.finish_root_invalidation(pair, name, token, True, datetime.now())
        elif case == "fence_delete":
            assert accumulator.confirm_local_deletion(pair, name, (), generation, process.session_token)
        if case.startswith("fence_"): fence_injected.append(True)
    def probe(scanner, request):
        result=original_probe(scanner, request); observed.append(result); return result
    def publish(boundary, operation):
        boundaries.append(True)
        if reissue_case and not reissue["allow_publish"]:
            return False
        if case.endswith('_after'): sidecar.write_bytes(b'pending')
        if case == "cadence":
            before = active_process.generation
            active_process.start()
            time.sleep(0.15)
            first_generation = active_process.generation
            time.sleep(1.05)
            assert first_generation > before
            assert active_process.generation > first_generation
            assert process.is_alive()
        try:
            return original_publish(boundary, operation)
        except OSError as error:
            publication_errors.append(error)
            raise
    try:
        with patch.dict(os.environ,env), private_capture_session(), \
                patch.object(updater_module, "_pending_regular_proof_current", side_effect=current_proof), \
                patch.object(active_scanner, "set_pending_regular_requests", side_effect=set_requests), \
                patch.object(SystemScanner,'scan_single_if_present',block), \
                patch.object(ModelDiffUtil,'diff_models',side_effect=observe), \
                patch.object(active_module,'_probe_pending_regular',side_effect=probe), \
                patch.object(_AutomaticMoveBoundary,'publish_no_replace',publish), \
                patch.object(_AutomaticMoveBoundary,'bind_move_invalidation',bind), \
                patch.object(_AutomaticMoveBoundary,'record_final_publication',record_publication), \
                patch.object(placement_publication, 'rename_no_replace', side_effect=rename), \
                patch.object(os, 'unlink', side_effect=unlink), \
                patch.object(_MoveMutationTracker, 'capture_regular_destination', capture_destination):
            process.start(); assert entered.get(timeout=10)=='early'
            if source_case:
                running=LftpJobStatus(1,LftpJobStatus.Type.PGET,LftpJobStatus.State.RUNNING,name,"")
                running.path_pair_id=pair
                running.total_transfer_state=LftpJobStatus.TransferState(10,10,100,100,0)
                controller._Controller__lftp.status.return_value=[running]
                controller._lftp_status.next_poll_at=None
                updater.update()
                active_process._ScannerProcess__run_inline_scan()
                updater.update()
                assert builder._ModelBuilder__active_files.get(file_id) is not None
                if committed_checkpoint:
                    if two_checkpoints:
                        checkpoint.write_text("size=10\n0.pos=9\n")
                    intake["hold"] = False
                    release_early.set()
                    assert entered.get(timeout=6) == "late"
                    updater.update()
                    current = builder.get_local_source_root(file_id)
                    assert current is not prior and current.is_staging
                    if two_checkpoints:
                        assert current.size == 9 and current.status_sidecar_coverage == (9, 10)
                        checkpoint.unlink()
                    else:
                        assert current.size == 10
                elif prior_temp:
                    assert builder.get_local_source_root(file_id) is prior
                else:
                    assert not builder._ModelBuilder__local_files_by_pair.get(pair)
                if case == "source_ordinary":
                    intake["hold"] = False
                    release.set(); release_early.set(); assert first_done.wait(10)
                    updater.update()
                    assert pair in controller.scan_authority.local
                    assert builder.has_verified_complete_staging_remote_identity(file_id)
                    assert controller._pending_completions.regular.record(file_id) is None
                controller._Controller__lftp.status.return_value=[]
                controller._lftp_status.next_poll_at=None
            retired = {} if case == "source_ordinary" else {file_id:(1,'pget')}
            updater._handle_lftp_completion_detection([],True,retired_job_identities=retired,
                lftp_status_poll_authoritative=True,lftp_status_snapshot_fresh=True,lftp_status_poll_healthy=True,
                lftp_status_source='fresh_healthy')
            assert (name,pair,None) in controller._pending_completions.snapshot().entries
            assert file_id not in completion_progress_field(controller, 'publications')
            # Keep the full local scanner blocked on the earlier sibling:
            # the selected root has not been observed by that scanner.
            updater.update()
            sidecar=stage/(name+('.lftp' if case.startswith('temp_') else '')+'.lftp-pget-status')
            if case.endswith('_before'): sidecar.write_bytes(b'pending')
            active_process._ScannerProcess__run_inline_scan()
            if source_case and not observed:
                active_process._ScannerProcess__run_inline_scan()
            assert (name, pair, None) in active_scanner._MultiPathActiveScanner__active_files
            assert active_process.has_pending_results()
            if case != "source_ordinary":
                assert observed and (observed[-1] is None if case.endswith('_before') else observed[-1] is not None)
            if case == 'replacement':
                replacement=LftpJobStatus(2,LftpJobStatus.Type.PGET,LftpJobStatus.State.RUNNING,name,'')
                replacement.path_pair_id=pair
                updater._clear_replaced_pending_completion_floors([replacement])
                assert controller._pending_completions.regular.record(file_id) is None
            updater.update()
            if case in ("source_recovery", "source_recovery_metadata_failure"):
                assert claim_failure and (final/name).exists() and not (stage/name).exists()
                assert file_id not in retained
                intake["hold"] = False
                release.set(); release_early.set(); assert first_done.wait(10)
                updater.update()
                old_generation=process.generation; continue_scan.set(); process.force_scan(pair)
                deadline=time.monotonic()+10
                while time.monotonic()<deadline and not any(g > old_generation and final_result and not failed
                        for g,final_result,failed,_ in scan_events): time.sleep(0.02)
                assert any(g > old_generation and final_result and not failed for g,final_result,failed,_ in scan_events)
                # The runtime keeps one updater for the lifetime of the controller.
                # Make the journal read span two turns, even on a fast local disk.
                from controller.placement_paths import RegularFinalCheck

                entered_read, finish_read = threading.Event(), threading.Event()
                original_read = RegularFinalCheck.read

                def delayed_read(check):
                    if check.name == name:
                        entered_read.set()
                        assert finish_read.wait(5)
                    return original_read(check)

                def drive_until(predicate):
                    deadline = time.monotonic() + 5
                    while not predicate() and time.monotonic() < deadline:
                        wake = controller.process_wake_generation()
                        updater.update()
                        if not predicate():
                            controller.wait_for_process_wake(wake, 0.05)
                    assert predicate()

                markers = controller._Controller__persist.final_move_succeeded_file_names
                with patch.object(RegularFinalCheck, "read", delayed_read):
                    try:
                        drive_until(entered_read.is_set)
                        assert file_id not in markers
                    finally:
                        finish_read.set()
                    drive_until(lambda: file_id in markers)
                assert file_id in controller._Controller__persist.final_move_succeeded_file_names
                final_stat=os.lstat(final/name)
                if case == "source_recovery":
                    assert publication_receipts and publication_receipts[-1][1].get("recovered") is True
                    receipt, _, published = publication_receipts[-1]
                    assert os.path.samestat(published, final_stat) and published.st_mode == final_stat.st_mode
                    assert retained.get(file_id) is receipt
                else:
                    assert not publication_receipts
                    assert file_id not in retained
                assert final_stat.st_size == 10 and (final/name).read_bytes() == b'0123456789'
                assert not (stage/name).exists()
                rows = [json.loads(line) for path in private_capture_paths(capture)
                        for line in path.read_text(encoding='utf-8').splitlines()]
                assert any(row.get('phase') == 'terminal_completion_proof_path' and row.get('path') == 'journal'
                           for row in rows)
                assert any(row.get('phase') == 'terminal_completion_move_boundary' and
                           row.get('require_pending_regular') is False for row in rows)
                return
            if reissue_case:
                assert reissue["triggered"]
                if case != "session_change": assert active_process.generation > reissue["old_generation"]
                assert process.is_alive() and (stage/name).exists() and not (final/name).exists()
                request_count = len(reissue["requests"])
                updater.update()
                if negative_case:
                    assert any(request[3] == (1, "pget") for batch in reissue["requests"][request_count:] for request in batch)
                    assert original_current(controller, file_id) is None
                    assert (stage/name).exists() and not (final/name).exists() and process.is_alive()
                    if case in ("foreign_result", "old_result"):
                        session = "foreign" if case == "foreign_result" else active_process.session_token
                        stale = ScannerResult(datetime.now(), [], generation=reissue["old_generation"],
                                              session_token=session, pending_regular_proofs={file_id: reissue["old_proof"]})
                        active_process._ScannerProcess__queue.put(stale)
                        updater.update()
                        assert original_current(controller, file_id) is None
                        assert (stage/name).exists() and not (final/name).exists()
                    return
                expected_job = (2, "pget") if case == "replacement_reissue" else (1, "pget")
                if case == "session_change":
                    assert original_current(controller, file_id) is None
                    assert not controller._pending_completions.regular.has_proof(file_id)
                    assert any(request[3] == expected_job for batch in reissue["requests"][request_count:] for request in batch)
                    assert controller._pending_completions.regular.session == active_process.session_token
                assert any(request[3] == expected_job for batch in reissue["requests"] for request in batch)
                if case == "generation_reissue":
                    # Publication can be denied on consecutive generations.
                    # Each denial needs another proof, even with Local held.
                    for _ in range(2):
                        before = len(boundaries)
                        active_process._ScannerProcess__run_inline_scan()
                        updater.update()
                        assert len(boundaries) > before
                        assert process.is_alive() and (stage/name).exists() and not (final/name).exists()
                if case == "changed_source": (stage/name).write_bytes(b"changed")
                active_process._ScannerProcess__run_inline_scan()
                successor_generation = active_process.generation
                reissue["allow_publish"] = True
                updater.update()
                assert any(proof["job"] == expected_job and proof["scan_generation"] == successor_generation
                           and proof["scan_session"] == active_process.session_token for proof in reissue["proofs"])
                assert process.is_alive()
            assert candidates, 'candidate not rendered'
            if two_checkpoints:
                assert file_id in retained and not (stage/name).exists()
            elif prior_temp:
                # Diff preparation applies the verified regular handoff
                # after the candidate observer has seen the empty Stage.
                assert ("DEFAULT", False) in candidates
                if case != "source_partial_checkpoint":
                    assert controller._Controller__model.get_file(file_id).state == ModelFile.State.DOWNLOADED
            else:
                assert ('DOWNLOADED', True) in candidates, candidates
            rows=[json.loads(line) for path in private_capture_paths(capture)
                  for line in path.read_text(encoding='utf-8').splitlines()]
            outcomes=[row for row in rows if row.get('phase')=='terminal_pending_outcome']
            if diagnostic_mode == 'enabled' and case in ('success', 'source_ordinary'):
                expected = 'independent' if case == 'success' else 'ordinary'
                decisions = [row for row in rows if row.get('phase') == 'terminal_completion_proof_path' and
                             row.get('path') == expected]
                assert decisions
                assert any(row.get('phase') == 'terminal_completion_move_boundary' and
                           row.get('require_pending_regular') is (case == 'success') for row in rows)
                if case == 'success':
                    assert any(row['retirement_present'] and row['job'] and row['lifecycle'] == 0 and
                               row['proof_current'] and row['proof_generation'] is not None for row in decisions)
            if diagnostic_mode == 'enabled' and (source_case or case in ('success', 'generation_reissue', 'replacement_reissue', 'cadence', 'session_change')):
                assert any(row.get('authority_visited') is True for row in outcomes), (candidates,outcomes)
                assert any(event.get('stage') == 'authority' and event.get('decision') == 'allowed'
                       for row in outcomes for event in row.get('events', [])), outcomes
            print('candidate_states=', candidates, 'pending_gates=', [row.get('events') for row in outcomes])
            if source_case or case in ('success', 'generation_reissue', 'replacement_reissue', 'cadence', 'session_change'):
                assert not (stage/name).exists() and (final/name).read_bytes()==b'0123456789'
            else:
                if case.startswith("fence_"): assert fence_injected
                if case.endswith('_after'):
                    assert boundaries and any('pending regular sidecar appeared' in str(e) for e in publication_errors)
                expected = b'changed' if case == 'changed_source' else b'0123456789'
                assert (stage/name).read_bytes()==expected and not (final/name).exists()
            if case != "source_ordinary":
                assert pair not in controller.scan_authority.local
            if case == "success" or source_case:
                accumulator=controller._Controller__progressive_local_scan_state
                fences=accumulator._ProgressiveScanAccumulator__move_invalidations_by_root
                before_fences=dict(fences.get((pair,name), {}))
                assert before_fences and any(entry[1] == "committed" for entry in before_fences.values()), before_fences
                if case != "source_ordinary":
                    assert reissue["proofs"] and reissue["proofs"][-1]["pair_id"] == pair
                before_stat=(final/name).stat()
                assert before_stat.st_ino and (final/name).read_bytes() == b"0123456789"
                if case == "source_partial_checkpoint":
                    # Quiet placement finishes after this turn's diff. Read
                    # the first subsequent render before allowing Local intake.
                    assert file_id in retained and intake["hold"] and not intake["events"]
                    updater.update()
                before_state=controller._Controller__model.get_file(file_id).state.name
                if source_case:
                    if case in ("source_metadata_failure", "source_postmove_config", "source_postmove_lifecycle"):
                        assert file_id not in retained
                    else:
                        assert file_id in retained
                        assert publication_receipts and retained.get(file_id) is publication_receipts[-1][0]
                        published = publication_receipts[-1][2]
                        assert os.path.samestat(published, before_stat)
                        assert (published.st_mode, published.st_size, published.st_mtime_ns) == (
                            before_stat.st_mode, before_stat.st_size, before_stat.st_mtime_ns,
                        )
                        if committed_checkpoint:
                            from model.file_record import model_file_record
                            assert builder.get_local_source_root(file_id) is current
                            if two_checkpoints:
                                updater.update()
                                assert builder.get_local_source_root(file_id) is current
                                row = model_file_record(controller._Controller__model.get_file(file_id))
                                assert row["view"]["visible_status"] == "downloaded"
                            release.set()
                            assert first_done.wait(6)
                            for _ in range(2):
                                updater.update()
                                assert builder.get_local_source_root(file_id) is prior
                                assert not builder.has_complete_local_coverage(file_id)
                                row = model_file_record(controller._Controller__model.get_file(file_id))
                                assert row["final_move_succeeded"] and row["complete_local_coverage"]
                                assert row["view"]["visible_status"] == "downloaded"
                                assert row["local_size"] == row["transferred_size"] == 10
                                builder.request_rebuild()
                            bound = retained.get(file_id).pre_move_stage
                            assert bound.leaf is (current if two_checkpoints else prior)
                            assert bound.matches(prior, 10) and not bound.matches(prior.copy(), 10)
                            consume_new_final()
                            assert file_id not in retained and not builder.get_local_source_root(file_id).is_staging
                            assert os.path.samestat(before_stat, (final / name).stat()) and not (stage / name).exists()
                            return
                        if case != "source_ordinary":
                            assert not builder.has_verified_complete_staging_remote_identity(file_id)
                            assert not builder.has_complete_local_coverage(file_id)
                    if case == "source_ordinary":
                        from model.file_record import model_file_record
                        assert publication_receipts
                        assert controller._Controller__model.get_file(file_id).state == ModelFile.State.DOWNLOADED
                        # Drain the first post-move Final and the next manifest
                        # together. The builder still owns the older Stage.
                        process.force_scan(pair)
                        continue_scan.set()
                        assert second_done.wait(6)
                        process.force_scan(pair)
                        assert third_started.wait(6)
                        try:
                            updater.update()
                            assert not accumulator.has_root_move_invalidation(pair, name)
                            assert builder.get_local_source_root(file_id).is_staging
                            assert file_id in retained and file_id not in retained.file_ids()
                            assert pair not in controller.scan_authority.local
                            for _ in range(2):
                                row = model_file_record(controller._Controller__model.get_file(file_id))
                                assert row["view"]["visible_status"] == "downloaded"
                                assert not row["final_move_pending"] and row["complete_local_coverage"]
                                builder.request_rebuild()
                                updater.update()
                        finally:
                            finish_third.set()
                        deadline = time.monotonic() + 6
                        while time.monotonic() < deadline:
                            updater.update()
                            if file_id not in retained and pair in controller.scan_authority.local:
                                break
                            time.sleep(.01)
                        assert file_id not in retained and pair in controller.scan_authority.local
                        assert not builder.get_local_source_root(file_id).is_staging
                        assert os.path.samestat((final / name).stat(), before_stat)
                        assert not (stage / name).exists()
                        return
                    if case in ("source_postmove_config", "source_postmove_lifecycle"):
                        assert publication_receipts and (final/name).read_bytes() == b"0123456789"
                        return
                    if case in ("source_exdev", "source_link", "source_recovery"): assert rename_injections
                    if case == "source_exdev": assert before_stat.st_ino != source_identity.st_ino
                    if case == "source_link": assert os.path.samestat(before_stat, source_identity)
                    assert intake["events"] == [] and process.has_pending_results()
                    intake["hold"] = False
                    updater.update()
                    assert len(intake["events"]) == 1 and not intake["events"][0].is_scan_final
                    assert not intake["events"][0].files and name in intake["events"][0].root_names
                    if case in ("source_recreated_temp", "source_old_checkpoint"):
                        current = builder.get_local_source_root(file_id)
                        if case == "source_old_checkpoint":
                            assert current is prior and retained.get(file_id).pre_move_stage is None
                        else:
                            assert len(recreated) == 1 and current is recreated[0] and current == prior
                            assert retained.get(file_id).pre_move_stage.leaf is prior and current is not prior
                        assert (final / name).read_bytes() == b"0123456789"
                        assert file_id in retained and current.is_staging and current.size == 0
                        assert not builder.has_complete_local_coverage(file_id)
                        row = controller._Controller__model.get_file(file_id)
                        assert row.state != ModelFile.State.DOWNLOADED and not row.complete_local_coverage
                        return
                    if case in ("source_old_temp", "source_partial_checkpoint"):
                        assert retained.get(file_id).pre_move_stage.leaf is prior
                        assert retained.get(file_id).pre_move_stage.job == (1, "pget")
                        from model.file_record import model_file_record
                        for _ in range(3):
                            row = model_file_record(controller._Controller__model.get_file(file_id))
                            assert row["view"]["visible_status"] == "downloaded"
                            assert row["view"]["percent"] == 100 and row["view"]["transferred"] == 10
                            assert "queue" not in row["view"]["actions"] and "validate" in row["view"]["actions"]
                            assert builder.get_local_source_root(file_id) is prior
                            assert not builder.has_complete_local_coverage(file_id)
                            updater.update()
                    if case in ("source_session", "source_session_missing"):
                        replacement_process=ScannerProcess(LocalScanner(str(final),False,staging_path=str(stage),path_pair_id=pair),60000,False)
                        replacement_process.run_init()
                        assert replacement_process.session_token != process.session_token
                        controller._Controller__local_scan_process=replacement_process
                        updater.update()
                        assert file_id in retained
                        assert file_id in builder._ModelBuilder__transient_final_sources
                        current=controller._Controller__model.get_file(file_id)
                        assert current.state == ModelFile.State.DOWNLOADED and current.local_size == 10
                        if case == "source_session_missing":
                            (final/name).unlink()
                            release.set(); release_early.set()
                            replacement_process.start()
                            deadline=time.monotonic()+10
                            while time.monotonic()<deadline and file_id in retained:
                                updater.update()
                                time.sleep(0.02)
                            assert file_id not in retained
                            assert controller._Controller__model.get_file(file_id).local_size is None
                            replacement_process.terminate(); replacement_process.join(10)
                            controller._Controller__local_scan_process=process
                            replacement_process.close_queues()
                            return
                        controller._Controller__local_scan_process=process
                        replacement_process.close_queues()
                    if case == "source_restart":
                        from controller.model_builder import ModelBuilder
                        restarted=ModelBuilder()
                        assert restarted._ModelBuilder__transient_final_sources == {}
                        restarted.set_remote_files(remote)
                        restarted.set_downloaded_files(set(controller._Controller__persist.downloaded_file_names))
                        fresh=SystemScanner(str(final)).scan_single_if_present(name)
                        assert fresh is not None
                        fresh.path_pair_id=pair
                        restarted.set_local_files([fresh])
                        assert restarted.build_model().get_file(file_id).local_size == 10
                        (final/name).unlink()
                        assert SystemScanner(str(final)).scan_single_if_present(name) is None
                        restarted.set_local_files([])
                        assert restarted.build_model().get_file(file_id).local_size is None
                        return
                    if case in ("source_owner", "source_unscoped_owner", "source_config", "source_lifecycle", "source_conflict", "source_delete", "source_confirmed"):
                        if case in ("source_owner", "source_unscoped_owner"):
                            replacement=LftpJobStatus(2,LftpJobStatus.Type.PGET,LftpJobStatus.State.RUNNING,name,"")
                            replacement.path_pair_id=None if case == "source_unscoped_owner" else pair
                            updater._clear_replaced_pending_completion_floors([replacement])
                        elif case == "source_config":
                            controller._path_pair_refresh.generation += 1
                            updater.update()
                        elif case == "source_lifecycle":
                            controller.transfer_lifecycle.advance(file_id)
                        elif case == "source_delete":
                            (final/name).unlink()
                            controller._command_completions().delete_local(file_id, pair, name, name)
                        elif case == "source_confirmed":
                            assert accumulator.confirm_local_deletion(pair, name, (), process.generation, process.session_token)
                            updater.update()
                        else:
                            assert accumulator.begin_root_invalidation(pair, name, process.generation) is not None
                            updater.update()
                        assert file_id not in retained
                        assert file_id not in builder._ModelBuilder__transient_final_sources
                        if case == "source_delete": assert not (final/name).exists()
                        else: assert (final/name).stat().st_ino == before_stat.st_ino
                        return
                release.set(); release_early.set()
                assert first_done.wait(10)
                for _ in range(8):
                    updater.update()
                    if not process.has_pending_results(): break
                after_old=controller._Controller__model.get_file(file_id).state.name
                if case == "source_metadata_failure":
                    assert before_state == "DOWNLOADED" and after_old == "DEFAULT"
                else:
                    assert before_state == after_old == "DOWNLOADED"
                    current=controller._Controller__model.get_file(file_id)
                    assert current.local_size == 10
                    if source_case:
                        from web.serialize.serialize_model import SerializeModel
                        envelope=SerializeModel().model([current])
                        row=json.loads(next(line[6:] for line in envelope.splitlines() if line.startswith("data: ")))[0]
                        assert row["state"] == "downloaded" and row["local_present"] is True
                        assert row["local_size"] == 10 and row["download_progress"] == 100
                        assert row["complete_local_coverage"] is True
                assert any(g == 1 for g, *_ in scan_events)
                assert not any(g == 1 and (final or failed or complete)
                               for g, final, failed, complete in scan_events)
                after_old_stat=(final/name).stat()
                assert after_old_stat.st_ino == before_stat.st_ino and (final/name).read_bytes() == b"0123456789"
                print("STALE_FULL_SCAN", json.dumps({"pair":pair,"before":before_state,"after":after_old,
                      "scan_events":scan_events,"fence_before":str(before_fences),
                      "fence_after":str(fences.get((pair,name))),"same_inode":True}))
                if case == "source_partial_final":
                    replacement_path=final/"replacement.tmp"
                    replacement_path.write_bytes(b"new")
                    os.replace(replacement_path, final/name)
                    release.clear(); continue_scan.set(); process.force_scan(pair)
                    assert entered.get(timeout=10) == "early"
                    assert entered.get(timeout=10) == "late"
                    updater.update()
                    actual=builder._ModelBuilder__local_files_by_pair.get(pair, {}).get(file_id)
                    if actual is not None:
                        assert actual.size == 3
                        updater.update()
                        assert controller._Controller__model.get_file(file_id).local_size == 3
                    else:
                        assert file_id in retained
                    release.set()
                if source_case and case != "source_direct_missing":
                    if case == "source_replaced":
                        replacement_path=final/"replacement.tmp"
                        replacement_path.write_bytes(b"new")
                        os.replace(replacement_path, final/name)
                    consume_new_final()
                    actual=builder._ModelBuilder__local_files_by_pair.get(pair, {}).get(file_id)
                    expected_size = 3 if case in ("source_replaced", "source_partial_final") else 10
                    assert actual is not None and not actual.is_staging and actual.size == expected_size
                    assert file_id not in retained
                    rendered=controller._Controller__model.get_file(file_id)
                    assert rendered.local_size == expected_size
                    if case not in ("source_replaced", "source_partial_final"): assert rendered.state == ModelFile.State.DOWNLOADED
                (final/name).unlink()
                assert not (final/name).exists() and not (stage/name).exists()
                old_generation = consume_new_final()
                missing_file=controller._Controller__model.get_file(file_id)
                missing_state=missing_file.state.name
                assert missing_state in ("DEFAULT", "DELETED") and missing_file.local_size is None
                assert pair in controller.scan_authority.local
                assert not fences.get((pair, name))
                if source_case: assert file_id not in retained
                print("FRESH_MISSING_FINAL",json.dumps({"pair":pair,"state":missing_state,
                      "old_generation":old_generation,"scan_events":scan_events,
                      "fence_after":str(fences.get((pair,name)))}))
    finally:
        updater.close()
        continue_scan.set()
        if process.is_alive(): process.terminate();release.set();release_early.set();process.join(10)
        process.close_queues()
        if case == "cadence" and active_process.is_alive():
            active_process.terminate(); active_process.join(10)
        active_process.close_queues()
        active_scanner.close()


@pytest.mark.parametrize("mode", ["disabled", "failing"])
def test_completion_path_diagnostics_do_not_change_move(tmp_path, mode):
    test_no_overlay_real_move_while_local_full_scan_blocked(tmp_path, "success", mode)


def test_regular_link_journal_recovery_retains_verified_destination_metadata(tmp_path):
    staging = tmp_path / "staging"; staging.mkdir()
    final = tmp_path / "final"; final.mkdir()
    source = staging / "pending.bin"; source.write_bytes(b"payload")
    destination = final / "pending.bin"
    real_unlink = os.unlink
    rejected = []
    def fail_first_claim(path, *args, **kwargs):
        if os.path.basename(path).startswith(".seedsync-retire-") and not rejected:
            rejected.append(True)
            raise OSError(errno.EIO, "injected claim failure")
        return real_unlink(path, *args, **kwargs)
    tracker = _MoveMutationTracker()
    with patch.object(placement_publication, "rename_no_replace", side_effect=OSError(errno.EOPNOTSUPP, "unsupported")), \
            patch.object(os, "unlink", side_effect=fail_first_claim):
        with pytest.raises(OSError):
            stage_publication.publish_bound_stage(
                str(source), str(destination), tracker,
                retirement=placement_publication.RetirementBinding(None, None, (str(staging), str(final))))
    assert rejected and destination.read_bytes() == b"payload"
    recovered = _MoveMutationTracker()
    assert placement_publication.settle_retirement_journal(
        str(source), str(destination), None, None, (str(staging), str(final)), recovered) is True
    observed=os.lstat(destination)
    assert recovered.published_regular_stat is not None
    assert os.path.samestat(recovered.published_regular_stat, observed)
    assert recovered.published_regular_stat.st_size == len(b"payload")
    assert not source.exists()
