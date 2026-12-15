from unittest.mock import Mock

import pytest

from controller.process_shutdown import ProcessShutdown


@pytest.mark.parametrize("error", [OSError, AssertionError, ValueError])
def test_unconfirmed_worker_retains_queues_without_blocking_its_peers(error):
    active, local, remote = Mock(), Mock(), Mock()
    active.is_alive.side_effect = error("unknown")
    local.is_alive.return_value = remote.is_alive.return_value = False
    shutdown = ProcessShutdown(Mock(), timeout=0.1)
    assert not shutdown.scanners(active, local, remote)
    active.close_queues.assert_not_called()
    for process in (active, local, remote):
        process.terminate.assert_called_once_with()
        process.join.assert_called_once_with(0.1)
    for process in (local, remote):
        process.close_queues.assert_called_once_with()


def test_transfer_drain_reaches_native_exit_even_when_pending_settlement_raises():
    logger, owner, backend = Mock(), Mock(), Mock()
    event_order = []
    owner.begin_closing.side_effect = lambda: event_order.append("closed admission")
    owner.shutdown.side_effect = lambda close, *args: close()
    backend.exit.side_effect = lambda: event_order.append("native exit")

    def settle_pending():
        event_order.append("settled pending")
        raise RuntimeError("pending outcome failed")

    ProcessShutdown(logger, timeout=0.1).drain_transfer(owner, backend, settle_pending)
    assert event_order == ["closed admission", "settled pending", "native exit"]
    logger.exception.assert_called_once()
