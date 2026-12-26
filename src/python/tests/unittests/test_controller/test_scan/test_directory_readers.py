from threading import Event
from time import monotonic
from unittest.mock import patch

from controller.scan.directory_readers import DirectoryReaders


def test_readers_bound_work_and_drain_without_reusing_an_active_folder():
    stopping, release, entered = Event(), Event(), Event()
    readers = DirectoryReaders(stopping, limit=2)

    def held():
        entered.set()
        release.wait(5)

    try:
        assert readers.start(("first", "folder"), held)
        assert entered.wait(1)
        assert not readers.start(("first", "folder"), held)
        assert readers.start(("other", "folder"), held)
        assert not readers.start(("other", "another"), held)
        readers.join(monotonic())
        assert len(readers.active()) == 2
    finally:
        release.set()
        readers.join(monotonic() + 2)
    assert not readers.active()
    stopping.set()
    assert not readers.start(("first", "folder"), held)


def test_failed_reader_start_does_not_consume_a_slot():
    run = Event()
    readers = DirectoryReaders(Event(), limit=1)
    with patch("controller.scan.directory_readers.Thread.start", side_effect=RuntimeError("busy")):
        assert not readers.start(("one", "folder"), run.set)
    assert not run.is_set()
    assert readers.start(("one", "folder"), run.set)
    readers.join(monotonic() + 2)
    assert run.is_set() and not readers.active()
