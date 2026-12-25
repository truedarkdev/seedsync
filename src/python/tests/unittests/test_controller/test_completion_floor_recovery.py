"""Absence proof uses names within the selected folder, never aggregate bytes."""

import pytest

from controller.completion_floor_recovery import _missing_leaves
from system import SystemFile


def directory(name, *children):
    root = SystemFile(name, sum(child.size for child in children), True)
    for child in children:
        root.add_child(child)
    return root


def test_missing_paths_are_exact_even_when_local_siblings_are_larger():
    remote = directory("box", directory("first", SystemFile("item", 3)), directory("second", SystemFile("item", 4)))
    local = directory("box", directory("first", SystemFile("item", 3)), SystemFile("extra", 500))
    assert list(_missing_leaves(remote, local, "box")) == ["box/second/item"]


@pytest.mark.parametrize("event", ["denied", "duplicate", "not_directory", "lossy", "wrong_root", "invalid"])
def test_uncertain_names_do_not_count_as_absence(event):
    nested = directory("sub")
    local = directory("box", nested)
    remote = directory("box", directory("sub", SystemFile("item", 3)))
    if event == "denied":
        local = directory("box", nested.copy(incomplete=True))
    elif event == "duplicate":
        local.add_child(directory("sub", SystemFile("other", 2)))
    elif event == "not_directory":
        local = directory("box", SystemFile("sub", 1))
    elif event == "lossy":
        remote = directory("box", SystemFile("item", 3, name_lossy=True))
    elif event == "wrong_root":
        local = directory("previous")
    else:
        remote = directory("box", SystemFile("../item", 3))
    assert not list(_missing_leaves(remote, local, "box"))
