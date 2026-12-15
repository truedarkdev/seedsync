import unittest
from unittest.mock import Mock

from controller.file_state_policy import (
    ExtractWarning, LeafCompletion, RootCompletion, extraction_state, idle_completion,
    persisted_download_state, running_completion, stage_completion_eligible, terminal_state,
)
from model import ModelError, ModelFile
from system import SystemFile


State = ModelFile.State


class TestFileStatePolicy(unittest.TestCase):
    def test_stage_proof_requires_an_unowned_root(self):
        remote = SystemFile("file", 10)
        stage = SystemFile("file", 10, is_staging=True)
        self.assertTrue(stage_completion_eligible(remote, stage, has_status=False, explicitly_stopped=False))
        self.assertFalse(stage_completion_eligible(remote, stage, has_status=True, explicitly_stopped=False))
        self.assertFalse(stage_completion_eligible(remote, stage, has_status=False, explicitly_stopped=True))
        stage.has_staging_collision = True
        self.assertFalse(stage_completion_eligible(remote, stage, has_status=False, explicitly_stopped=False))

    def test_running_final_outranks_stage_and_recent_transfer(self):
        remote = SystemFile("file", 10)
        final = SystemFile("file", 10)
        has_recent = Mock(return_value=True)
        self.assertIs(RootCompletion.FINAL_DURING_DOWNLOAD, running_completion(remote, final, True, has_recent))
        has_recent.assert_not_called()

    def test_running_stage_requires_complete_leaves_and_a_recent_transfer(self):
        remote = SystemFile("file", 10)
        stage = SystemFile("file", 10, is_staging=True)
        has_recent = Mock(side_effect=(False, True))
        self.assertIs(RootCompletion.NONE, running_completion(remote, stage, False, has_recent))
        self.assertIs(RootCompletion.NONE, running_completion(remote, stage, None, has_recent))
        has_recent.assert_not_called()
        self.assertIs(RootCompletion.NONE, running_completion(remote, stage, True, has_recent))
        self.assertIs(RootCompletion.STAGE_AFTER_STATUS_LOSS, running_completion(remote, stage, True, has_recent))

    def test_running_final_requires_each_remote_leaf_even_with_complete_root_bytes(self):
        remote = SystemFile("folder", 10, is_dir=True)
        remote.add_child(SystemFile("expected", 10))
        local = SystemFile("folder", 10, is_dir=True)
        local.add_child(SystemFile("different", 10))
        has_recent = Mock(return_value=True)
        self.assertIs(RootCompletion.NONE, running_completion(remote, local, None, has_recent))
        has_recent.assert_not_called()

    def test_idle_regular_file_respects_retained_stop_and_local_only_marker(self):
        remote = SystemFile("file", 10)
        final = SystemFile("file", 10)
        verify_split = Mock(return_value=True)
        for source, stopped, marker, expected in (
                (remote, False, False, RootCompletion.LOCAL),
                (remote, True, False, RootCompletion.NONE),
                (None, False, True, RootCompletion.LOCAL),
                (None, False, False, RootCompletion.NONE),
        ):
            with self.subTest(remote=source is not None, stopped=stopped, marker=marker):
                self.assertIs(expected, idle_completion(
                    source, final, LeafCompletion(None, None), retained_stop=stopped,
                    downloaded_marker=marker, verify_split=verify_split,
                ))
        verify_split.assert_not_called()

    def test_idle_directory_proofs_follow_rendered_leaf_admission(self):
        remote = SystemFile("folder", 10, is_dir=True)
        remote.add_child(SystemFile("file", 10))
        local = SystemFile("folder", 10, is_dir=True)
        local.add_child(SystemFile("file", 10))
        verify_split = Mock(side_effect=(True, False, False))
        for leaves, expected in (
                (LeafCompletion(True, False), RootCompletion.NONE),
                (LeafCompletion(True, True), RootCompletion.SCAN_ONLY_STAGE),
                (LeafCompletion(None, None), RootCompletion.INCOMPLETE_CHILDREN),
        ):
            with self.subTest(leaves=leaves):
                self.assertIs(expected, idle_completion(
                    remote, local, leaves, retained_stop=False, downloaded_marker=False, verify_split=verify_split,
                ))
        self.assertIs(RootCompletion.INCOMPLETE_CHILDREN, idle_completion(
            remote, None, LeafCompletion(False, None), retained_stop=False,
            downloaded_marker=False, verify_split=verify_split,
        ))
        verify_split.assert_not_called()

        for downloaded, expected in (
                (False, RootCompletion.TRUSTED_SPLIT),
                (False, RootCompletion.INCOMPLETE_CHILDREN),
                (True, RootCompletion.LOCAL),
        ):
            with self.subTest(downloaded=downloaded, expected=expected):
                self.assertIs(expected, idle_completion(
                    remote, local, LeafCompletion(downloaded, None), retained_stop=False,
                    downloaded_marker=False, verify_split=verify_split,
                ))
        self.assertEqual(3, verify_split.call_count)

    def test_persisted_deletion_requires_known_absence_and_exact_marker(self):
        self.assertIs(State.DELETED, persisted_download_state(
            State.DEFAULT, local_present=False, local_unknown=False, downloaded_marker=True,
        ))
        for state, local_present, local_unknown, marker in (
                (State.DEFAULT, True, False, True), (State.DEFAULT, False, True, True),
                (State.DEFAULT, False, False, False), (State.DOWNLOADING, False, False, True),
        ):
            with self.subTest(state=state, local_present=local_present, local_unknown=local_unknown, marker=marker):
                self.assertIs(state, persisted_download_state(
                    state, local_present=local_present, local_unknown=local_unknown, downloaded_marker=marker,
                ))

    def test_extraction_preserves_status_precedence_and_exact_marker_requirement(self):
        for state, local_present, active_is_dir, marker, expected in (
                (State.DOWNLOADED, True, False, True, (State.EXTRACTING, None)),
                (State.DOWNLOADED, True, None, True, (State.EXTRACTED, None)),
                (State.DOWNLOADED, True, None, False, (State.DOWNLOADED, None)),
                (State.DEFAULT, True, None, True, (State.DEFAULT, None)),
                (State.DELETED, False, False, False, (State.DELETED, ExtractWarning.LOCAL_MISSING)),
                (State.DOWNLOADING, True, False, False, (State.DOWNLOADING, ExtractWarning.INCOMPATIBLE_STATE)),
        ):
            with self.subTest(state=state, local_present=local_present, active_is_dir=active_is_dir, marker=marker):
                self.assertEqual(expected, extraction_state(
                    state, is_dir=False, local_present=local_present, active_is_dir=active_is_dir,
                    verified_marker=marker,
                ))
        with self.assertRaisesRegex(ModelError, "Mismatch in is_dir between file and extract status"):
            extraction_state(State.DELETED, is_dir=True, local_present=False, active_is_dir=False,
                             verified_marker=False)

    def test_move_failure_overrides_state_and_keeps_eligible_validation_details(self):
        for state in State:
            with self.subTest(state=state):
                eligible = state in {State.DEFAULT, State.DOWNLOADED, State.EXTRACTED,
                                     State.VALIDATING, State.VALIDATED, State.CORRUPT}
                self.assertEqual((State.MOVE_FAILED, eligible), terminal_state(
                    state, State.CORRUPT, both_sizes_present=True, move_failed=True,
                ))
                self.assertEqual((State.CORRUPT if eligible else state, eligible), terminal_state(
                    state, State.CORRUPT, both_sizes_present=True, move_failed=False,
                ))
        self.assertEqual((State.DEFAULT, False), terminal_state(
            State.DEFAULT, State.CORRUPT, both_sizes_present=False, move_failed=False,
        ))
