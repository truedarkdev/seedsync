"""Controller-owned index. A read may return late or fail, and is never placement permission."""

import os
from threading import Event
from time import monotonic, sleep

import pytest

from controller import retirement_journal
from controller.retirement_directory import RetirementDirectory


def changed(directory):
    deadline = monotonic() + 2
    while monotonic() < deadline:
        if directory.take_changed():
            return
        sleep(.005)
    pytest.fail("the inventory change was not delivered")


def test_late_directory_result_cannot_replace_the_new_layout(tmp_path, monkeypatch):
    first, second = tmp_path / "old", tmp_path / "new"
    for folder in (first, second):
        folder.mkdir()
    old = str(first / "settings.cfg")
    new = str(second / "settings.cfg")
    block, release, wake = Event(), Event(), Event()
    names = retirement_journal.names
    calls = []

    def paused(config):
        calls.append(config)
        if config == old:
            block.set()
            assert release.wait(5)
        return names(config)

    directory = RetirementDirectory(old, wake.set)
    monkeypatch.setattr(retirement_journal, "names", paused)
    (first / retirement_journal.marker_name("old")).write_bytes(b"old")
    current = retirement_journal.marker_name("new")
    (second / current).write_bytes(b"new")
    try:
        assert directory.refresh(old).markers == {}
        assert block.wait(1)
        for _ in range(10):
            assert directory.refresh(new).markers is None
        assert calls == [old]
        release.set()
        changed(directory)
        rows = directory.refresh(new).markers
        assert rows is not None and set(rows) == {current}
        assert rows[current][:2] == (second.stat().st_dev, (second / current).stat().st_ino)
        assert calls[:2] == [old, new]
    finally:
        release.set()
        directory.close()


def test_index_failure_is_unknown_and_retries_an_identical_name_with_new_contents(tmp_path, monkeypatch):
    config = str(tmp_path / "settings.cfg")
    marker = tmp_path / retirement_journal.marker_name("item")
    marker.write_bytes(b"one")
    wake = Event()
    directory = RetirementDirectory(config, wake.set)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(retirement_journal, "names", lambda _: None)
            original = directory.refresh(config).markers
            assert wake.wait(1) and directory.take_changed()
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"two")
        os.replace(replacement, marker)
        assert directory.refresh(config).markers is None
        changed(directory)
        current = directory.refresh(config).markers
        assert current is not None and current.keys() == original.keys()
        assert current[marker.name] != original[marker.name]
    finally:
        directory.close()


def test_close_with_listing_in_flight_discards_the_late_result(tmp_path, monkeypatch):
    entered, finish, woke, done = Event(), Event(), Event(), Event()
    config = str(tmp_path / "settings.cfg")

    def late(_):
        entered.set()
        assert finish.wait(5)
        done.set()
        return None

    directory = RetirementDirectory(config, woke.set)
    monkeypatch.setattr(retirement_journal, "names", late)
    try:
        assert directory.refresh(config).markers == {}
        assert entered.wait(1)
        directory.close()
        assert not done.is_set()
    finally:
        finish.set()
        directory.close()
    assert done.wait(1)
    assert not directory.take_changed() and not woke.is_set()
