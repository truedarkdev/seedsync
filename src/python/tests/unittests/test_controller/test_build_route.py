from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from controller.active_delta import DeltaResult
from controller.active_progress_publication import ActiveDeltaAuthorization
from controller.build_route import BuildInputs, BuildRoute
from controller.direct_progress import DirectProgress


class Changes:
    active = True
    unknown = False
    dirty = True

    def has_only_pending_active_transfer_delta(self):
        return self.active

    def has_only_pending_unknown_local_path_pairs(self):
        return self.unknown

    def has_changes(self):
        return self.dirty


def scan(final=False):
    return SimpleNamespace(partial=not final, allowed=True, final=final, required=True)


def choose(inputs, *, direct=None, delta=None, pending=False, **overrides):
    options = dict(candidate=False, retired=False, progressive=False, fresh=False, has_pending=lambda: pending)
    options.update(overrides)
    return inputs.select(direct or DirectProgress(), delta or DeltaResult(blocked=True), **options)


def test_partial_install_cannot_hide_new_structural_work():
    builder = Changes()
    inputs = BuildInputs(builder, scan())
    assert inputs.allows_progressive(True)
    assert choose(inputs, progressive=True) is BuildRoute.NONE
    builder.active = False
    assert choose(inputs, progressive=True) is BuildRoute.FULL


@pytest.mark.parametrize("event", [
    {"pending": True},
    {"retired": True},
    {"direct": DirectProgress(outcome="status_identity")},
    {"direct": DirectProgress(outcome="accepted", reconcile=True)},
    {"delta": DeltaResult(authorization=ActiveDeltaAuthorization.STALE_TIMESTAMP)},
])
def test_rejected_active_progress_cannot_delay_required_work(event):
    assert choose(BuildInputs(Changes(), scan()), **event) is BuildRoute.FULL


def test_only_nonfinal_unknown_overlay_can_wait_for_a_fresh_poll():
    builder = Changes()
    builder.active, builder.unknown = False, True
    partial = BuildInputs(builder, scan())
    assert partial.allows_progressive(False)
    assert choose(partial) is BuildRoute.NONE
    assert choose(partial, fresh=True) is BuildRoute.FULL
    final = BuildInputs(builder, scan(final=True))
    assert not final.allows_progressive(True)
    assert choose(final) is BuildRoute.FULL


def test_selected_pair_and_direct_progress_do_not_consult_unrelated_dirty_state():
    builder = Changes()
    builder.has_changes = Mock(side_effect=AssertionError)
    inputs = BuildInputs(builder, scan())
    assert choose(inputs, candidate=True, retired=True) is BuildRoute.PAIR
    assert choose(inputs, direct=DirectProgress(outcome="accepted")) is BuildRoute.NONE


def test_adoption_and_later_full_build_have_independent_evidence():
    record = Mock()
    delta = DeltaResult(adopted=True, file_ids={str(i) for i in range(250)})
    route = choose(BuildInputs(Changes(), scan()), delta=delta, retired=True)
    assert route is BuildRoute.FULL
    route.trace(delta, record)
    assert [call.args[0] for call in record.call_args_list] == sorted(delta.file_ids)[:128]
    assert all(call.kwargs["outcome"] == "active_delta" for call in record.call_args_list)
    record.side_effect = ValueError
    route.trace(delta, record)
    assert record.call_count == 129
