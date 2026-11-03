"""Production-boundary discriminator for no-overlay pending regular completion."""
import json
import os
import queue
import threading
import time
import pytest
from lftp import LftpJobStatus
from datetime import datetime
from unittest.mock import patch
from common.path_pair import PathPair
import controller.model_updater as updater_module
from controller.model_updater import ModelUpdater, _AutomaticMoveBoundary
import controller.scan.multi_path_active_scanner as active_module
from controller.scan.local_scanner import LocalScanner
from controller.scan.scanner_process import ScannerProcess, ScannerResult
from model import Model, ModelFile
from model.diff import ModelDiffUtil
from system import SystemFile
from system.scanner import SystemScanner
from tests.unittests.test_controller.test_model_updater import TestModelUpdater as _UpdaterFixture
from tests.unittests.test_controller.test_controller import TestController as _ControllerFixture


@pytest.mark.parametrize("case", ["success", "temp_before", "temp_after", "direct_before", "direct_after", "replacement",
                                  "generation_reissue", "replacement_reissue", "changed_source", "cadence",
                                  "failed_result", "empty_result", "foreign_result", "old_result", "session_change",
                                  "fence_additional", "fence_committed", "fence_delete",
                                  "fence_wrong_token", "fence_wrong_pair", "fence_wrong_generation", "fence_missing", "fence_removed"])
def test_no_overlay_real_move_while_local_full_scan_blocked(tmp_path, case):
    final=tmp_path/'final'; final.mkdir()
    stage=tmp_path/'stage'; stage.mkdir()
    for name in ('aa-earlier.bin','pending.bin','zz-slow.bin'):
        path=stage/name; path.write_bytes(b'123' if name=='aa-earlier.bin' else b'0123456789'); os.utime(path,ns=(1,1))
    pair='pair-b'; name='pending.bin'; file_id=ModelFile.build_file_id(name,pair)
    harness=_ControllerFixture(); harness.setUp(); controller=harness.controller
    fixture=_UpdaterFixture()._make_v092_pending_completion_controller(path_pair_id=pair)
    controller.__dict__.update(fixture.__dict__)
    controller._Controller__updater = ModelUpdater(controller)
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
    controller._Controller__reconciled_local_path_pair_ids=set()
    controller._Controller__reconciled_remote_path_pair_ids={pair}
    controller._Controller__path_pair_refresh_lock=threading.RLock()
    controller._Controller__path_pair_refresh_requested=False
    controller._Controller__path_pair_refresh_generation=0
    builder=controller._Controller__model_builder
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
    controller._Controller__pending_completion_file_names=set()
    entered=queue.Queue();release=threading.Event();release_early=threading.Event()
    original_scan=SystemScanner.scan_single_if_present
    def block(system_scanner,candidate):
        if candidate=='aa-earlier.bin': entered.put('early'); assert release_early.wait(10)
        if candidate=='zz-slow.bin': entered.put('late'); assert release.wait(10)
        return original_scan(system_scanner,candidate)
    assert isinstance(controller._Controller__updater, ModelUpdater)
    assert controller._Controller__updater._controller is controller
    process=ScannerProcess(LocalScanner(str(final),False,staging_path=str(stage),path_pair_id=pair),60000,False)
    controller._Controller__local_scan_process=process
    first_done=threading.Event(); continue_scan=threading.Event(); scan_events=[]
    real_publish=process._ScannerProcess__publish_result
    def capture_result(result):
        scan_events.append((result.generation, result.is_scan_final, result.failed, tuple(result.completed_path_pair_ids)))
        real_publish(result)
        if result.is_scan_final and result.generation == 1:
            first_done.set(); assert continue_scan.wait(15)
    process._ScannerProcess__publish_result=capture_result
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
            record = owner._Controller__pending_regular_retirements[target]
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
                updater = ModelUpdater(owner)
                updater._clear_replaced_pending_completion_floors([replacement])
                assert target not in owner._Controller__pending_regular_retirements
                assert target not in owner._Controller__pending_regular_proofs
                authority = dict(lftp_status_poll_authoritative=True, lftp_status_snapshot_fresh=True,
                                 lftp_status_poll_healthy=True, lftp_status_source="fresh_healthy")
                updater._handle_lftp_completion_detection([(name, pair, None)], True, **authority)
                updater._handle_lftp_completion_detection([], True, retired_job_identities={target: (2, "pget")}, **authority)
            return None
        return proof
    original_probe=active_module._probe_pending_regular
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
        with patch.dict(os.environ,env), patch.dict(updater_module._PRIVATE_STATUS_JOIN_STATE, {}, clear=True), \
                patch.object(updater_module, "_pending_regular_proof_current", side_effect=current_proof), \
                patch.object(active_scanner, "set_pending_regular_requests", side_effect=set_requests), \
                patch.object(SystemScanner,'scan_single_if_present',block), \
                patch.object(ModelDiffUtil,'diff_models',side_effect=observe), \
                patch.object(active_module,'_probe_pending_regular',side_effect=probe), \
                patch.object(_AutomaticMoveBoundary,'publish_no_replace',publish), \
                patch.object(_AutomaticMoveBoundary,'bind_move_invalidation',bind):
            process.start(); assert entered.get(timeout=10)=='early'
            ModelUpdater(controller)._handle_lftp_completion_detection([],True,retired_job_identities={file_id:(1,'pget')},
                lftp_status_poll_authoritative=True,lftp_status_snapshot_fresh=True,lftp_status_poll_healthy=True,
                lftp_status_source='fresh_healthy')
            assert (name,pair,None) in controller._Controller__pending_completion_file_names
            assert file_id not in controller._Controller__pending_completion_publications
            # Keep the full local scanner blocked on the earlier sibling:
            # the selected root has not been observed by that scanner.
            ModelUpdater(controller).update()
            sidecar=stage/(name+('.lftp' if case.startswith('temp_') else '')+'.lftp-pget-status')
            if case.endswith('_before'): sidecar.write_bytes(b'pending')
            active_process._ScannerProcess__run_inline_scan()
            assert (name, pair, None) in active_scanner._MultiPathActiveScanner__active_files
            assert active_process.has_pending_results()
            assert observed and (observed[-1] is None if case.endswith('_before') else observed[-1] is not None)
            if case == 'replacement':
                replacement=LftpJobStatus(2,LftpJobStatus.Type.PGET,LftpJobStatus.State.RUNNING,name,'')
                replacement.path_pair_id=pair
                ModelUpdater(controller)._clear_replaced_pending_completion_floors([replacement])
                assert file_id not in controller._Controller__pending_regular_retirements
            ModelUpdater(controller).update()
            if reissue_case:
                assert reissue["triggered"]
                if case != "session_change": assert active_process.generation > reissue["old_generation"]
                assert process.is_alive() and (stage/name).exists() and not (final/name).exists()
                request_count = len(reissue["requests"])
                ModelUpdater(controller).update()
                if negative_case:
                    assert any(request[3] == (1, "pget") for batch in reissue["requests"][request_count:] for request in batch)
                    assert original_current(controller, file_id) is None
                    assert (stage/name).exists() and not (final/name).exists() and process.is_alive()
                    if case in ("foreign_result", "old_result"):
                        session = "foreign" if case == "foreign_result" else active_process.session_token
                        stale = ScannerResult(datetime.now(), [], generation=reissue["old_generation"],
                                              session_token=session, pending_regular_proofs={file_id: reissue["old_proof"]})
                        active_process._ScannerProcess__queue.put(stale)
                        ModelUpdater(controller).update()
                        assert original_current(controller, file_id) is None
                        assert (stage/name).exists() and not (final/name).exists()
                    return
                expected_job = (2, "pget") if case == "replacement_reissue" else (1, "pget")
                if case == "session_change":
                    assert original_current(controller, file_id) is None
                    assert file_id not in controller._Controller__pending_regular_proofs
                    assert any(request[3] == expected_job for batch in reissue["requests"][request_count:] for request in batch)
                    assert controller._Controller__pending_regular_admitted_result[0] == active_process.session_token
                assert any(request[3] == expected_job for batch in reissue["requests"] for request in batch)
                if case == "changed_source": (stage/name).write_bytes(b"changed")
                active_process._ScannerProcess__run_inline_scan()
                successor_generation = active_process.generation
                reissue["allow_publish"] = True
                ModelUpdater(controller).update()
                assert any(proof["job"] == expected_job and proof["scan_generation"] == successor_generation
                           and proof["scan_session"] == active_process.session_token for proof in reissue["proofs"])
                assert process.is_alive()
            assert candidates, 'candidate not rendered'
            assert ('DOWNLOADED', True) in candidates, candidates
            rows=[json.loads(line) for path in capture.glob('status-join-*.jsonl')
                  for line in path.read_text(encoding='utf-8').splitlines()]
            outcomes=[row for row in rows if row.get('phase')=='terminal_pending_outcome']
            if case in ('success', 'generation_reissue', 'replacement_reissue', 'cadence', 'session_change'):
                assert any(row.get('authority_visited') is True for row in outcomes), (candidates,outcomes)
                assert any(event.get('stage') == 'authority' and event.get('decision') == 'allowed'
                       for row in outcomes for event in row.get('events', [])), outcomes
            print('candidate_states=', candidates, 'pending_gates=', [row.get('events') for row in outcomes])
            if case in ('success', 'generation_reissue', 'replacement_reissue', 'cadence', 'session_change'):
                assert not (stage/name).exists() and (final/name).read_bytes()==b'0123456789'
            else:
                if case.startswith("fence_"): assert fence_injected
                if case.endswith('_after'):
                    assert boundaries and any('pending regular sidecar appeared' in str(e) for e in publication_errors)
                expected = b'changed' if case == 'changed_source' else b'0123456789'
                assert (stage/name).read_bytes()==expected and not (final/name).exists()
            assert pair not in controller._Controller__reconciled_local_path_pair_ids
            if case == "success":
                accumulator=controller._Controller__progressive_local_scan_state
                fences=accumulator._ProgressiveScanAccumulator__move_invalidations_by_root
                before_fences=dict(fences.get((pair,name), {}))
                assert before_fences and any(entry[1] == "committed" for entry in before_fences.values()), before_fences
                assert reissue["proofs"] and reissue["proofs"][-1]["pair_id"] == pair
                before_stat=(final/name).stat()
                assert before_stat.st_ino and (final/name).read_bytes() == b"0123456789"
                before_state=controller._Controller__model.get_file(file_id).state.name
                release.set(); release_early.set()
                assert first_done.wait(10)
                for _ in range(8):
                    ModelUpdater(controller).update()
                    if not process.has_pending_results(): break
                after_old=controller._Controller__model.get_file(file_id).state.name
                assert before_state == after_old == "DOWNLOADED"
                assert any(g == 1 and final and failed for g, final, failed, _ in scan_events)
                after_old_stat=(final/name).stat()
                assert after_old_stat.st_ino == before_stat.st_ino and (final/name).read_bytes() == b"0123456789"
                print("STALE_FULL_SCAN", json.dumps({"pair":pair,"before":before_state,"after":after_old,
                      "scan_events":scan_events,"fence_before":str(before_fences),
                      "fence_after":str(fences.get((pair,name))),"same_inode":True}))
                (final/name).unlink()
                assert not (final/name).exists() and not (stage/name).exists()
                old_generation=process.generation; continue_scan.set(); process.force_scan(pair)
                deadline=time.monotonic()+10
                while time.monotonic()<deadline and not any(g > old_generation and final and not failed
                        for g,final,failed,_ in scan_events):
                    time.sleep(0.02)
                assert any(g > old_generation and final and not failed for g,final,failed,_ in scan_events), scan_events
                for _ in range(8):
                    ModelUpdater(controller).update()
                    if not process.has_pending_results(): break
                missing_file=controller._Controller__model.get_file(file_id)
                missing_state=missing_file.state.name
                assert missing_state in ("DEFAULT", "DELETED") and missing_file.local_size is None
                assert pair in controller._Controller__reconciled_local_path_pair_ids
                assert not fences.get((pair, name))
                print("FRESH_MISSING_FINAL",json.dumps({"pair":pair,"state":missing_state,
                      "old_generation":old_generation,"scan_events":scan_events,
                      "fence_after":str(fences.get((pair,name)))}))
    finally:
        continue_scan.set()
        if process.is_alive(): process.terminate();release.set();release_early.set();process.join(10)
        process.close_queues()
        if case == "cadence" and active_process.is_alive():
            active_process.terminate(); active_process.join(10)
        active_process.close_queues()
        active_scanner.close()
