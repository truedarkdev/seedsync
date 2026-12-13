import logging
from contextlib import contextmanager
from threading import Event
from unittest.mock import patch

import pytest

from controller.controller_persist import ControllerPersist, FolderIntentWrite
from controller.folder_write_lifecycle import FolderWriteKind, FolderWriteResult, FolderWrites


def test_folder_owner_parks_fifo_and_releases_independent_root(tmp_path):
    path = str(tmp_path / "controller.json")
    persist = ControllerPersist()
    wake, entered, release = Event(), Event(), Event()
    writes = FolderWrites(persist, wake.set, logging.getLogger(__name__))
    selected, peer = '["first","folder"]', '["second","folder"]'
    selected_edit = FolderIntentWrite(selected, ("a" * 64, "b" * 64))
    peer_edit = FolderIntentWrite(peer, ("c" * 64, "d" * 64))
    prepare = persist._prepare_file

    @contextmanager
    def hold_first(target, serialize):
        with prepare(target, serialize) as staged:
            if selected in ControllerPersist.from_file(staged).folder_resume_intents and not entered.is_set():
                entered.set()
                assert release.wait(5)
            yield staged

    primary, duplicate, stop = object(), object(), object()
    with patch.object(persist, "_prepare_file", hold_first):
        try:
            assert writes.schedule("selected", path, selected_edit, command=primary)
            assert entered.wait(3)
            assert writes.has_admission()
            assert not writes.schedule("conflicting", path, selected_edit)
            assert writes.park(selected, primary, stop=False)
            assert writes.park(selected, duplicate, stop=False)
            assert writes.park(selected, stop, stop=True)
            assert writes.schedule("peer", path, peer_edit)
            assert wake.wait(3)

            peer_result, = writes.take_completed(lambda *_: True, lambda _: None)
            assert peer_result.launch == "peer" and peer_result.result is FolderWriteResult.JOINED
            assert peer_result.receipt is peer_edit and not peer_result.waiters
            assert selected in writes and peer not in writes
            assert ControllerPersist.from_file(path).folder_resume_intents == {peer: peer_edit.identity}
            wake.clear()
            release.set()
            assert wake.wait(3)

            selected_result, = writes.take_completed(lambda *_: True, lambda _: None)
            assert selected_result.launch == "selected" and selected_result.receipt is selected_edit
            assert selected_result.waiters == [duplicate, stop] and not writes and not writes.has_admission()
            assert ControllerPersist.from_file(path).folder_resume_intents == {
                selected: selected_edit.identity, peer: peer_edit.identity,
            }
        finally:
            release.set()
            writes.begin_shutdown()
            writes.shutdown(lambda *_: False, lambda _: None)


def test_folder_owner_retains_superseded_root_through_correction(tmp_path):
    path = str(tmp_path / "controller.json")
    persist = ControllerPersist()
    wake, correcting, release = Event(), Event(), Event()
    writes = FolderWrites(persist, wake.set, logging.getLogger(__name__))
    source = FolderIntentWrite("folder", ("a" * 64, "b" * 64))
    replacement = persist.to_file

    def hold_correction(target):
        correcting.set()
        assert release.wait(5)
        replacement(target)

    duplicate, stop = object(), object()
    with patch.object(persist, "to_file", hold_correction):
        try:
            assert writes.schedule("retirement", path, source, kind=FolderWriteKind.RETIRE)
            assert not writes.park("folder", duplicate, stop=False)
            assert writes.park("folder", stop, stop=True)
            assert not writes.has_admission() and writes.owns_retirement("folder")
            assert wake.wait(3)
            wake.clear()
            assert not list(writes.take_completed(lambda *_: False, lambda _: None))
            assert correcting.wait(3)
            assert not writes.schedule("replacement", path, source)
            assert ControllerPersist.from_file(path).folder_resume_intents == {"folder": source.identity}
            release.set()
            assert wake.wait(3)

            completed, = writes.take_completed(lambda *_: False, lambda _: None)
            assert completed.result is FolderWriteResult.SUPERSEDED and completed.receipt is None
            assert completed.waiters == [stop] and not writes
            assert not ControllerPersist.from_file(path).folder_resume_intents
        finally:
            release.set()
            writes.begin_shutdown()
            writes.shutdown(lambda *_: False, lambda _: None)
    assert not writes.schedule("after shutdown", path, source)


@pytest.mark.parametrize("closing", (False, True))
@pytest.mark.parametrize("late", (False, True))
def test_custody_error_fails_closed_and_settles_any_replaced_edit(tmp_path, closing, late):
    path = str(tmp_path / "controller.json")
    persist = ControllerPersist()
    wake = Event()
    writes = FolderWrites(persist, wake.set, logging.getLogger(__name__))
    edit = FolderIntentWrite("folder", ("a" * 64, "b" * 64))
    failure = OSError("custody lookup failed")
    checks = iter((True, failure) if late else (failure,))
    observations = []

    def custody():
        value = next(checks)
        if isinstance(value, OSError):
            raise value
        return value

    def current(launch):
        observations.append(launch)
        return True

    try:
        assert writes.schedule("guarded", path, edit, custody=custody)
        assert wake.wait(3)
        assert not edit.settled.is_set()
        persist.to_file(path)
        assert ControllerPersist.from_file(path).folder_resume_intents == ({"folder": edit.identity} if late else {})
        if closing:
            writes.begin_shutdown()
            completed, = writes.shutdown(current, lambda _: None)
        elif late:
            wake.clear()
            assert not list(writes.take_completed(current, lambda _: None))
            assert wake.wait(3)
            completed, = writes.take_completed(current, lambda _: None)
        else:
            completed, = writes.take_completed(current, lambda _: None)
        assert completed.result is FolderWriteResult.SUPERSEDED and not observations
        assert edit.settled.is_set() is late
        assert not writes and not ControllerPersist.from_file(path).folder_resume_intents
        persist.to_file(path)
        assert not ControllerPersist.from_file(path).folder_resume_intents
    finally:
        writes.begin_shutdown()
        writes.shutdown(current, lambda _: None)
