from copy import copy
from unittest.mock import Mock, patch

import pytest

from controller.model_diff_publication import CompletionDiffProbe, ModelDiffPublisher, PreparedDiff
from controller.model_updater import ModelUpdater
from model import Model, ModelDiff, ModelDiffUtil, ModelFile
from system import SystemFile
from tests.unittests.test_controller import test_model_updater as fixtures


def _apply(publisher, *diffs, **options):
    defaults = dict(model_current=lambda: True, retain=lambda *_: False,
                    prepare=lambda *_: PreparedDiff("none", False, False), finish=Mock(), stale=Mock())
    publisher.apply_ordered(diffs, **(defaults | options))


def test_model_diff_publisher_orders_candidate_prepare_mutation_and_finish():
    model = Model()
    old, updated, added = ModelFile("same", False), ModelFile("same", False), ModelFile("new", False)
    model.add_file(old)
    listener, order = Mock(), []
    listener.file_updated.side_effect = lambda *_: order.append("updated")
    listener.file_added.side_effect = lambda *_: order.append("added")
    listener.file_removed.side_effect = lambda *_: order.append("removed")
    model.add_listener(listener)
    prepared = PreparedDiff("applied", False, True)

    def prepare(change, *_):
        order.append(("prepare", change))
        return prepared

    def finish(change, _old, _new, receipt):
        assert receipt is prepared
        order.append(("finish", change))

    def replace(operation, *, target, reservation_file=None):
        assert target == (reservation_file or updated).file_id
        order.append(("write", reservation_file))
        operation()

    update, add, remove = ModelDiff.Change.UPDATED, ModelDiff.Change.ADDED, ModelDiff.Change.REMOVED
    publisher = ModelDiffPublisher(model, replace, lambda *_: (None, None))
    _apply(publisher, ModelDiff(update, old, updated), ModelDiff(add, None, added), ModelDiff(remove, updated, None),
           prepare=prepare, finish=finish)
    assert order == [
        ("prepare", update), ("write", updated), "updated", ("finish", update),
        ("prepare", add), ("write", added), "added", ("finish", add),
        ("prepare", remove), ("write", None), "removed", ("finish", remove),
    ]
    assert model.get_file_ids() == {added.file_id}


@pytest.mark.parametrize("when", ["before", "during", "replay"])
def test_stale_diff_keeps_current_root_without_a_second_notification(when):
    model = Model()
    old, newer, candidate = [ModelFile("same", False) for _ in range(3)]
    model.add_file(old)
    listener, stale, finish = Mock(), Mock(), Mock()
    model.add_listener(listener)
    diff = ModelDiff(ModelDiff.Change.UPDATED, old, candidate)

    def prepare(*_):
        if when == "during":
            model.update_file(newer)
        return PreparedDiff("none", False, False)

    publisher = ModelDiffPublisher(model, lambda operation, **_: operation(), lambda *_: (None, None))
    if when == "before":
        model.update_file(newer)
    if when == "replay":
        _apply(publisher, diff, finish=finish, stale=stale)
    _apply(publisher, diff, prepare=prepare, finish=finish, stale=stale)
    assert model.get_file(candidate.file_id) is (candidate if when == "replay" else newer)
    listener.file_updated.assert_called_once()
    stale.assert_called_once_with(candidate, when == "during")
    assert finish.call_count == (1 if when == "replay" else 0)


def test_deferred_or_failed_publication_never_runs_completion():
    model, file = Model(), ModelFile("new", False)
    replace, finish = Mock(side_effect=RuntimeError("write failed")), Mock()
    publisher = ModelDiffPublisher(model, replace, lambda *_: (None, None))
    diff = ModelDiff(ModelDiff.Change.ADDED, None, file)
    _apply(publisher, diff, prepare=lambda *_: None, finish=finish)
    replace.assert_not_called()
    with pytest.raises(RuntimeError, match="write failed"):
        _apply(publisher, diff, finish=finish)
    finish.assert_not_called()
    assert not model.has_root_file(file.file_id)


def test_updater_refuses_a_replaced_root_after_capturing_its_diff():
    controller = fixtures.TestModelUpdater()._make_v092_pending_completion_controller(complete=False)
    model = controller._Controller__model
    builder = controller._Controller__model_builder
    file_id = ModelFile.build_file_id("pending.bin", None)
    builder.set_local_files([SystemFile("pending.bin", 10, False, is_staging=True, mtime_ns=1)])
    builder.request_rebuild()
    listener = Mock()
    model.add_listener(listener)
    diff_models = ModelDiffUtil.diff_models
    replacements = []

    def replace_after_diff(live, candidate):
        diffs = diff_models(live, candidate)
        assert any(diff.old_file is model.get_file(file_id) for diff in diffs)
        replacement = copy(model.get_file(file_id))
        replacement.eta = 4321
        model.update_file(replacement)
        listener.reset_mock()
        replacements.append(replacement)
        return diffs

    with patch.object(ModelDiffUtil, "diff_models", side_effect=replace_after_diff):
        ModelUpdater(controller).update()

    replacement, = replacements
    assert model.get_file(file_id) is replacement
    listener.file_updated.assert_not_called()
    controller._Controller__move_from_staging.assert_not_called()


def test_actual_transition_probe_reads_before_and_after_without_reacquiring_model_lock():
    harness = fixtures.TestModelUpdater()
    make_controller = harness._make_progressive_update_controller
    depths = []

    locks = []

    def observe_controller(*args, **kwargs):
        controller, builder = make_controller(*args, **kwargs)
        locks.append(controller._Controller__model_lock)
        return controller, builder

    def observe_probe(read, *args, **kwargs):
        lock = locks[-1]

        def guarded_read(file_id):
            depths.append(lock._recursion_count())
            return read(file_id)

        return CompletionDiffProbe(guarded_read, *args, **kwargs)

    with patch.object(harness, "_make_progressive_update_controller", side_effect=observe_controller), \
            patch("controller.candidate_diff.CompletionDiffProbe", side_effect=observe_probe):
        harness.test_model_update_records_completion_gate_presentation_transition_before_pending_clear()

    assert depths == [1, 1]
