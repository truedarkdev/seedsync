"""Source admission before a transfer disappears from the next model."""

from unittest.mock import Mock

import pytest

from controller.completion_floor_selection import select_floor
from model import ActiveProgressOverlay, ModelFile


JOB = (7, "mirror")
OVERLAY = ActiveProgressOverlay(81, 810, 12, 4)


@pytest.mark.parametrize("retired, identity, reason", [
    (JOB, None, "overlay_identity_invalid"),
    (JOB, (8, "mirror"), "overlay_identity_mismatch"),
    (None, JOB, "overlay_accepted"),
    (JOB, JOB, "overlay_accepted"),
])
def test_decisive_overlay_never_needs_the_model_lock(retired, identity, reason):
    reader = Mock(side_effect=AssertionError("unexpected published read"))
    result = select_floor("folder", retired, OVERLAY, identity, reader)
    assert result.outcome == reason
    if reason == "overlay_accepted":
        assert result.floor.counters == (81, 810)
        assert result.floor.job_identity == JOB
    else:
        assert result.floor is None
    reader.assert_not_called()


@pytest.mark.parametrize("retired, failed, reason", [
    (None, True, "retired_identity_lookup_failed"),
    (None, False, "no_retired_identity"),
    ((True, "mirror"), False, "retired_identity_invalid"),
])
def test_unbound_retirement_never_uses_an_arbitrary_published_root(retired, failed, reason):
    reader = Mock()
    result = select_floor("folder", retired, None, None, reader, lookup_failed=failed)
    assert result.outcome == reason and result.floor is None
    reader.assert_not_called()


def test_committed_snapshot_is_read_once_and_only_for_its_job():
    row = ModelFile("folder", True)
    row.local_size = 100
    row.transferred_size = 100
    row.download_progress = 100
    reader = Mock(return_value=(row, JOB))
    result = select_floor("folder", JOB, None, None, reader)
    assert result.floor.counters == (100, 100)
    assert result.evidence("folder", JOB, "caller_provided")["published_identity_relation"] == "matching"
    reader.assert_called_once_with("folder")
    assert select_floor("folder", (8, "mirror"), None, None, reader).floor is None
