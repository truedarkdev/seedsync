from unittest.mock import Mock, call

import pytest

from controller.command import Command
from controller.queue_retry import DeferredQueueIntent
from controller.scan.root_proof import assess, fresh, valid_snapshot
from model import ModelFile
from system import SystemFile


@pytest.mark.parametrize("snapshot", [None, ("s", 1), ("", 1, 0), ("s", True, 0), ("s", 1, -1), ("s", 1, None)])
def test_missing_root_cannot_rely_on_malformed_snapshot(snapshot):
    assert not valid_snapshot(snapshot)


@pytest.mark.parametrize("session, generation, reason", [
    ("old", 3, "run_mismatch"), ("s", False, "source_shape_unknown"), ("s", 2, "below_work_floor"),
    ("s", 5, "ahead_of_process"), ("s", 3, "accepted"), ("s", 4, "accepted"),
])
def test_proof_joins_run_floor_and_exact_source_even_if_optional_reader_fails(session, generation, reason):
    file = ModelFile("folder", True)
    source = SystemFile("folder", 0, is_dir=True)
    scanner, builder = Mock(), Mock()
    builder.unknown_local_path_pair_ids_snapshot.return_value = {None}
    builder.has_current_local_root_scan_proof.return_value = True
    scanner.root_scan_authority_snapshot.return_value = ("s", 4, 3)

    class Accumulator:
        def current_root_scan_source_with_proof(self, pair, name):
            return source, session, generation

        def current_root_scan_source_with_proof_diagnostic(self, pair, name):
            raise OSError()

    for diagnostic in (None, {}):
        builder.reset_mock()
        result = assess(file, builder, scanner, Accumulator(), remote_pairs={None}, diagnostic=diagnostic)
        if diagnostic is not None:
            assert diagnostic["reason"] == reason
        if reason == "accepted":
            assert result.proof[0] is source and result.wait_floor is None
            builder.has_current_local_root_scan_proof.assert_called_once_with(
                file.file_id, session, generation, expected_source=source,
            )
        else:
            assert result.proof is None
            assert result.wait_floor == (("s", 3) if reason == "below_work_floor" else None)
            builder.has_current_local_root_scan_proof.assert_not_called()


def test_same_generation_absence_requires_recheck_without_joined_work():
    file = ModelFile("folder", True)
    intent = DeferredQueueIntent(Command(Command.Action.QUEUE, file.file_id), file.file_id, None,
                                 phase="initial_rescan", rescan_generations=(("s", 4), ("r", 1)))
    present, missing, reconciled = Mock(return_value=None), Mock(return_value=("s", 4)), Mock(return_value=False)
    assert fresh(file, intent, present, missing, reconciled)
    assert missing.call_args_list == [call(file, probe=True), call(file, probe=False)]
    missing.side_effect = [("s", 4), ("s", 5)]
    assert not fresh(file, intent, present, missing, reconciled)
    intent.joined_rescan_tokens["local"] = ("s", 5)
    missing.side_effect = [("s", 4)]
    assert not fresh(file, intent, present, missing, reconciled)
