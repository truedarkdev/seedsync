import os
import unittest
from unittest.mock import patch

from controller import ModelBuilder, private_observation
from controller.extract import ExtractStatus
from controller.validate import ValidateStatus
from lftp import LftpJobStatus
from model import ModelError, ModelFile
from system import SystemFile


State = ModelFile.State


class TestModelBuilderFileState(unittest.TestCase):
    def test_queue_and_stop_fence_complete_stage_until_scan_only(self):
        builder = ModelBuilder()
        name = "archive.zip"
        builder.set_remote_files([SystemFile(name, 10)])
        builder.set_local_files([SystemFile(name, 10, is_staging=True)])
        builder.set_lftp_statuses([LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.QUEUED, name, "")])
        queued = builder.build_model().get_file(name)
        self.assertIs(State.QUEUED, queued.state)
        self.assertTrue(queued.is_stoppable)

        builder.set_stopped_files({name})
        builder.set_lftp_statuses([])
        stopped = builder.build_model().get_file(name)
        self.assertIs(State.DEFAULT, stopped.state)
        self.assertTrue(stopped.explicitly_stopped)
        self.assertFalse(stopped.is_stoppable)

        builder.set_stopped_files(set())
        complete = builder.build_model().get_file(name)
        self.assertIs(State.DOWNLOADED, complete.state)
        self.assertEqual((10, 100), (complete.transferred_size, complete.download_progress))
        self.assertFalse(complete.is_stoppable)

    def test_extract_and_move_failure_precedence_keeps_validation_details(self):
        builder = ModelBuilder()
        name = "empty.zip"
        builder.set_remote_files([SystemFile(name, 0)])
        builder.set_local_files([SystemFile(name, 0)])
        builder.set_extracted_files({name})
        builder.set_final_move_succeeded_files({name})
        builder.set_move_failed_files({name})
        builder.set_validation_statuses([ValidateStatus(name, State.CORRUPT, 45, "mismatch", [2])])

        failed = builder.build_model().get_file(name)
        self.assertIs(State.MOVE_FAILED, failed.state)
        self.assertTrue(failed.final_move_succeeded)
        self.assertEqual((45, "mismatch", [2]), (failed.validation_progress, failed.validation_error, failed.corrupt_chunks))

        builder.set_move_failed_files(set())
        builder.set_extract_statuses([ExtractStatus(name, False, ExtractStatus.State.EXTRACTING)])
        extracting = builder.build_model().get_file(name)
        self.assertIs(State.EXTRACTING, extracting.state)
        self.assertIsNone(extracting.validation_progress)

        builder.set_move_failed_files({name})
        builder.set_extract_statuses([ExtractStatus(name, True, ExtractStatus.State.EXTRACTING)])
        with self.assertRaisesRegex(ModelError, "Mismatch in is_dir between file and extract status"):
            builder.build_model()

    def test_persist_trace_observes_authority_before_terminal_override(self):
        for mode in ("disabled", "enabled", "failing"):
            with self.subTest(mode=mode):
                builder = ModelBuilder()
                target = SystemFile("archive.zip", 10)
                peer = SystemFile(target.name, target.size)
                target.path_pair_id, peer.path_pair_id = "target", "peer"
                file_id = ModelFile.build_file_id(target.name, target.path_pair_id)
                peer_id = ModelFile.build_file_id(peer.name, peer.path_pair_id)
                builder.set_remote_files([target, peer])
                builder.set_unknown_local_path_pair_ids({target.path_pair_id})
                builder.set_downloaded_files({file_id})
                builder.set_move_failed_files({file_id})
                with patch.dict(os.environ, {"SEEDSYNC_PRIVATE_TERMINAL_JOIN": "0" if mode == "disabled" else "1"}), \
                        patch.object(private_observation, "terminal_target", return_value=(file_id,)), \
                        patch.object(private_observation, "incomplete") as incomplete, \
                        patch.object(private_observation, "emit_terminal",
                                     side_effect=RuntimeError("sink failed") if mode == "failing" else None) as emit:
                    unknown = builder.build_model()
                    self.assertIs(State.MOVE_FAILED, unknown.get_file(file_id).state)
                    self.assertIs(State.DEFAULT, unknown.get_file(peer_id).state)

                    builder.set_unknown_local_path_pair_ids(set())
                    known = builder.build_model()
                    self.assertIs(State.MOVE_FAILED, known.get_file(file_id).state)
                    self.assertIs(State.DEFAULT, known.get_file(peer_id).state)

                if mode == "disabled":
                    emit.assert_not_called()
                else:
                    traces = [args[2] for args, _ in emit.call_args_list]
                    self.assertEqual(["DEFAULT", "DELETED"], [trace["post_state"] for trace in traces])
                    self.assertEqual([True, False], [trace["unknown_local"] for trace in traces])
                    self.assertTrue(all(trace["downloaded_marker_matches"] for trace in traces))
                self.assertEqual(2 if mode == "failing" else 0, incomplete.call_count)
