"""Controller-owned mutation and independent durable read boundaries."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from controller.controller_persist import ControllerPersist, FolderIntentWrite


def test_each_side_of_a_turn_is_coherent_during_a_concurrent_save(tmp_path):
    persist = ControllerPersist()
    target = str(tmp_path / "state")
    persist.stopped_file_names.add("first")
    persist.downloaded_file_names.add("before")

    def read():
        persist.to_file(target)
        return ControllerPersist.from_file(target)

    with ThreadPoolExecutor(1) as peer:
        with persist.controller_update():
            persist.stopped_file_names.remove("first")
            persist.downloaded_file_names.clear()
            persist.move_failure_counts["first"] = 1
            previous = peer.submit(read).result(timeout=2)
            assert previous.stopped_file_names == {"first"}
            assert previous.downloaded_file_names == {"before"}
            assert not previous.move_failure_counts
            persist.downloaded_file_names.add("after")
            persist.stopped_file_names.add("second")

        current = peer.submit(read).result(timeout=2)
    assert current.stopped_file_names == {"second"}
    assert current.downloaded_file_names == {"after"}
    assert current.move_failure_counts == {"first": 1}


def test_ordered_folder_receipts_survive_periodic_saves_across_owner_join(tmp_path):
    target = str(tmp_path / "state")
    persist = ControllerPersist()
    a, b = '["a","folder"]', '["b","folder"]'
    bindings = {a: ("a" * 64, "f" * 64), b: ("b" * 64, "f" * 64)}
    with ThreadPoolExecutor(1) as peer, persist.controller_update():
        receipt = peer.submit(persist.write_folder_intent, target, FolderIntentWrite(a, bindings[a])).result(2)
        persist.join_folder_intent(receipt)
        second = peer.submit(persist.write_folder_intent, target, FolderIntentWrite(b, bindings[b])).result(2)
        assert ControllerPersist.from_file(target).folder_resume_intents == bindings
        persist.join_folder_intent(second)
        peer.submit(persist.to_file, target).result(2)
        assert ControllerPersist.from_file(target).folder_resume_intents == bindings
    assert receipt.settled.is_set() and second.settled.is_set()
    assert persist.folder_resume_intents == bindings


def test_background_reader_cannot_see_half_an_update_even_if_the_turn_fails():
    persist = ControllerPersist()

    def snapshot():
        return ControllerPersist.from_str(persist.to_str()).stopped_file_names

    with ThreadPoolExecutor(1) as peer:
        with pytest.raises(ValueError, match="update failed"):
            with persist.controller_update():
                persist.stopped_file_names.add("current")
                assert peer.submit(snapshot).result(2) == set()
                assert snapshot() == {"current"}
                raise ValueError("update failed")
        # Actionable mutations remain available for the final shutdown save.
        assert peer.submit(snapshot).result(2) == {"current"}


def test_runtime_writer_has_no_dependency_on_the_disk_serialization_lock():
    persist = ControllerPersist()
    started, release = Event(), Event()

    def hold():
        with persist.state_transaction():
            started.set()
            assert release.wait(5)

    with ThreadPoolExecutor(2) as pool:
        held = pool.submit(hold)

        def progress():
            with persist.controller_update():
                persist.display_progress_floors["peer"] = (5, 5, 100, 1, 100)

        try:
            assert started.wait(1)
            pool.submit(progress).result(1)
            assert persist.display_progress_floors["peer"][0] == 5
        finally:
            release.set()
        held.result(1)


def test_periodic_save_cannot_undo_an_explicit_save_inside_the_turn(tmp_path):
    persist = ControllerPersist()
    target = str(tmp_path / "state")
    with ThreadPoolExecutor(1) as peer, persist.controller_update():
        persist.stopped_file_names.add("stopped")
        persist.to_file(target)
        persist.stopped_file_names.add("pending")
        peer.submit(persist.to_file, target).result(2)
        assert ControllerPersist.from_file(target).stopped_file_names == {"stopped"}


def test_every_reader_uses_one_cut_when_an_idle_read_crosses_a_whole_turn():
    persist = ControllerPersist()
    copying, finish = Event(), Event()

    class HeldSet(set):
        def __iter__(self):
            result = tuple(super().__iter__())
            if not copying.is_set():
                copying.set()
                assert finish.wait(3)
            return iter(result)

    persist.downloaded_file_names = HeldSet({"before"})
    with ThreadPoolExecutor(1) as peer:
        result = peer.submit(persist.to_str)
        try:
            assert copying.wait(1)
            with persist.controller_update():
                persist.downloaded_file_names.clear()
                persist.final_move_succeeded_file_names.add("after")
                persist.downloaded_file_names.add("after")
        finally:
            finish.set()
        read = ControllerPersist.from_str(result.result(2))
    assert read.downloaded_file_names == {"after"} == read.final_move_succeeded_file_names


def test_cancelled_folder_is_removed_from_the_save_view_before_the_turn_finishes(tmp_path):
    import logging

    from controller.folder_write_lifecycle import FolderWrites

    persist = ControllerPersist()
    target, key = str(tmp_path / "state"), '["one","folder"]'
    woke = Event()
    writes = FolderWrites(persist, woke.set, logging.getLogger(__name__))
    try:
        edit = FolderIntentWrite(key, ("a" * 64, "b" * 64))
        assert writes.schedule("start", target, edit)
        assert woke.wait(2)
        with persist.controller_update():
            completed, = writes.take_completed(lambda _: True, lambda _: None)
            assert completed.receipt is edit
            assert key in persist.folder_resume_intents
            woke.clear()
            writes.discard_joined(target, edit, completed.previous)
            assert woke.wait(2)
            assert key not in persist.folder_resume_intents
            assert key not in ControllerPersist.from_file(target).folder_resume_intents
    finally:
        writes.begin_shutdown()
        writes.shutdown(lambda _: True, lambda _: None)


@pytest.mark.parametrize("nonblocking", [False, True])
def test_control_update_cannot_publish_half_of_a_concurrent_placement_commit(nonblocking):
    started, release = Event(), Event()
    persist = ControllerPersist()

    def commit():
        access = persist.try_state_transaction if nonblocking else persist.state_transaction
        with access() as admitted:
            assert admitted is not False
            persist.downloaded_file_names.add("completed")
            started.set()
            assert release.wait(5)
            persist.final_move_succeeded_file_names.add("completed")

    with ThreadPoolExecutor(1) as peer:
        committing = peer.submit(commit)
        try:
            assert started.wait(1)
            with persist.controller_update():
                release.set()
                committing.result(2)
                saved = ControllerPersist.from_str(peer.submit(persist.to_str).result(2))
                assert saved.downloaded_file_names == saved.final_move_succeeded_file_names
        finally:
            release.set()
        updated = ControllerPersist.from_str(persist.to_str())
        assert updated.downloaded_file_names == updated.final_move_succeeded_file_names == {"completed"}
