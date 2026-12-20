"""Direct contracts for admission, publication and optional observation."""

from functools import partial
from unittest.mock import Mock

import pytest

from common.breadcrumb_trace import BreadcrumbTraceCollector
from controller import poll_trace
from controller.active_delta import reconcile_active_delta
from model import Model, ModelFile


TOKEN = "lftp-poll:0123456789abcdef"


def fixture():
    model, rendered = Model(), Model()
    for current in (model, rendered):
        current.add_file(ModelFile("active", False))
    builder = Mock()
    builder.active_transfer_delta_file_ids.return_value = {"active"}
    builder.build_active_transfer_roots.return_value.model = rendered
    builder.authorize_active_transfer_delta.return_value = True
    install = Mock(return_value=True)
    reconcile = partial(
        reconcile_active_delta, builder, model, contains=model.has_root_file,
        install=install, eligible=True, blocked=False,
    )
    return builder, install, reconcile


@pytest.mark.parametrize("failure", ["select", "build", "stale", "authorize", "removed"])
def test_failed_delta_does_not_consume_dirty_inputs(failure):
    builder, install, reconcile = fixture()
    if failure == "select":
        builder.active_transfer_delta_file_ids.return_value = None
    elif failure == "build":
        builder.build_active_transfer_roots.side_effect = OSError()
    elif failure == "stale":
        builder.authorize_active_transfer_delta.return_value = False
    elif failure == "authorize":
        builder.authorize_active_transfer_delta.side_effect = OSError()
    else:
        builder.build_active_transfer_roots.return_value.model = Model()
    result = reconcile()
    assert not result.applied and not result.adopted
    assert result.requires_full_build is (failure == "stale")
    assert result.selection_rejected is (failure == "select")
    install.assert_not_called()
    builder.adopt_active_transfer_delta.assert_not_called()


def test_retry_diagnostics_never_admit_a_render():
    builder, _, reconcile = fixture()
    assert reconcile(blocked=True).rejected
    builder.active_transfer_delta_file_ids.assert_not_called()
    result = reconcile(blocked=True, diagnostics_only=True)
    assert result.rejected and result.selection_rejected
    builder.active_transfer_delta_file_ids.assert_called_once()
    builder.build_active_transfer_roots.assert_not_called()


@pytest.mark.parametrize("fails", [True, False])
def test_mutation_observations_wait_for_install_to_return(fails):
    builder, install, reconcile = fixture()
    observed = []
    installing = False

    def emit(token, phase, details):
        observed.append((phase, installing))
        if fails:
            raise OSError("collector unavailable")

    trace = Mock(record_progress_lineage=emit)
    record = partial(poll_trace.record, trace, TOKEN)
    built = builder.build_active_transfer_roots.return_value

    def render(ids):
        assert not installing
        return built

    def commit(replacements):
        nonlocal installing
        installing = True
        try:
            record("model_mutation", {"model_version": 1})
            assert not any(name == "model_mutation" for name, _ in observed)
            return False
        finally:
            installing = False

    builder.build_active_transfer_roots.side_effect = render
    install.side_effect = commit
    result = reconcile(lineage=record)
    assert result.adopted and not result.applied
    builder.adopt_active_transfer_delta.assert_called_once()
    assert observed == [(phase, False) for phase in (
        "active_delta_selector", "active_delta_builder", "active_delta_authorization",
        "active_delta_adoption", "model_mutation",
    )]


def test_deferred_publication_preserves_time_order_on_failed_install(monkeypatch):
    trace = BreadcrumbTraceCollector(
        lambda: True, policy={"default": "off", "rules": {"model.progress": "debug"}},
    )
    clock = Mock(monotonic_ns=Mock(side_effect=[1_000_000, 2_000_000]))
    monkeypatch.setattr(poll_trace, "time", clock)
    try:
        with pytest.raises(OSError), poll_trace.deferred_publications():
            poll_trace.record(trace, TOKEN, "active_delta_authorization")
            with poll_trace.deferred_publications():
                poll_trace.record(trace, TOKEN, "active_delta_adoption")
            assert not trace.snapshot()["progress_lineage"]["spans"]
            raise OSError("install failed")
        span, = trace.snapshot()["progress_lineage"]["spans"]
        assert [step["monotonic_ms"] for step in span["steps"]] == [1, 2]
    finally:
        trace.close()
