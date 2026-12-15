from contextlib import contextmanager
from logging import getLogger
from unittest.mock import Mock, call, patch

import pytest

from common import PathPair
from controller.auxiliary_runtime import AuxiliaryRuntime
from controller.errors import ControllerError
from controller.path_pair_activation import PathPairRuntimeOwner, RuntimePathBindings
from controller.path_pair_refresh import PathPairRefreshRequests
from controller.path_pair_runtime import PathPairRuntime, PathPairRuntimePaths
from controller.process_shutdown import ProcessShutdown


def test_deferred_refresh_does_not_advance_the_fence_until_admitted():
    requests = PathPairRefreshRequests()
    first = requests.request(lambda: True)
    assert requests.take(lambda: True, lambda: True) == first == 1
    deferred = requests.request(lambda: True)
    assert not deferred.done() and requests.generation == 1
    assert requests.take(lambda: True, lambda: True) is None
    requests.complete(first)
    assert requests.take(lambda: False, lambda: True) is None
    assert requests.take(lambda: True, lambda: False) is None
    assert deferred.result(timeout=0) == 2 and requests.requested
    assert requests.take(lambda: False, lambda: True) == 2
    requests.complete(2)
    requests.wait(deferred, timeout=0.1)


def test_refresh_shutdown_completes_pending_waiter_without_admitting_it():
    requests = PathPairRefreshRequests()
    ticket = requests.request(lambda: False)
    requests.close()
    with pytest.raises(ControllerError, match="cancelled during shutdown"):
        requests.wait(ticket, timeout=0.1)
    assert requests.generation == 0
    assert requests.take(lambda: True, lambda: True) is None


@pytest.mark.parametrize("stage", ["model_paths", "validation_pairs", "status_refresh"])
def test_activation_failure_restores_every_initialized_runtime_binding(stage):
    old_pair = PathPair("/remote/old", "/old", "Old", "old")
    new_pair = PathPair("/remote/new", "/new", "New", "new")
    before = PathPairRuntimePaths.resolve([old_pair], (None, None), None, None)
    after = PathPairRuntimePaths.resolve([new_pair], (None, None), None, None)
    previous = PathPairRuntime(before, None, None, None, None, None, None)
    candidate = Mock()
    hooks = Mock()
    functions = {
        name: getattr(hooks, name) for name in RuntimePathBindings.__dataclass_fields__
    }
    functions[stage].side_effect = [RuntimeError("rejected"), None]
    bindings = RuntimePathBindings(**functions)
    retirement = Mock()
    retirement.available.return_value = True
    owner = PathPairRuntimeOwner(Mock(), Mock(), getLogger(__name__))
    owner.retirement = retirement

    @contextmanager
    def prepared(paths, retire):
        assert paths is after and retire is retirement
        try:
            yield candidate
        except RuntimeError:
            retire.retire(candidate)
            raise

    with pytest.raises(RuntimeError, match="rejected"):
        owner.replace(previous, after, bindings, prepared, Mock(), active_files=[], process_logs=Mock())
    calls = hooks.mock_calls
    restored_reference = calls.index(call.publish(previous))
    old_transfer = calls.index(call.transfer_pairs(before.transfer_pairs()))
    old_fallback = calls.index(call.fallback_paths(*before.fallback_paths))
    old_model = calls.index(call.model_paths(*before.model_roots()))
    assert restored_reference < old_transfer and restored_reference < old_fallback < old_model
    assert (old_transfer < old_fallback) is (stage == "model_paths")
    if stage != "model_paths":
        assert calls.index(call.validation_pairs(before)) < len(calls) - 1
        assert calls[-1] == call.restored(before)
    retirement.retire.assert_called_once_with(candidate)


def test_auxiliary_allocation_releases_extract_when_validation_allocation_fails():
    extract = Mock()
    with patch("controller.auxiliary_runtime.AuxiliaryProcess", side_effect=[extract, RuntimeError("allocation")]):
        with pytest.raises(RuntimeError, match="allocation"):
            AuxiliaryRuntime.allocate(Mock(), Mock(), None, Mock(), ProcessShutdown(Mock()), Mock(), Mock())
    extract.close.assert_called_once_with()
