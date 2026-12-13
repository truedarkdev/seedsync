from unittest.mock import patch

from controller.child_placement_retries import ChildPlacementRetries


def test_each_child_keeps_its_own_backoff_until_release_or_exhaustion():
    retries = ChildPlacementRetries((2, 10, 30))
    with patch("controller.child_placement_retries.monotonic", return_value=0) as now:
        for attempt, deadline in enumerate((2, 12, 42), start=1):
            retries.failed("first")
            assert retries.failures("first") == attempt
            now.return_value = deadline - 0.001
            assert retries.blocked("first")
            assert not retries.blocked("second")
            now.return_value = deadline
            assert not retries.blocked("first")
        retries.failed("first")
        now.return_value = 10**9
        retries.failed("first")
        assert retries.blocked("first")
        assert retries.failures("first") == 4
        retries.discard("first")
        assert retries.failures("first") == 0
        assert not retries.blocked("first")
