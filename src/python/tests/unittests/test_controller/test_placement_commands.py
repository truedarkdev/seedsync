import json

import pytest

from controller.controller import Controller
from controller.placement_commands import PlacementCommand, PlacementCommandScope, ScopedOwnerOverlap


@pytest.mark.parametrize("action, name, pair, expected_child, expected_retry", [
    ("STOP", "Release/Season/leaf.bin", "selected", True, True),
    ("QUEUE", "Release/Season/leaf.bin", "peer", False, False),
    ("DELETE_LOCAL", "Release/Season/", "selected", True, True),
    ("DELETE_REMOTE", "Release/Season/sibling.bin", "selected", False, True),
    ("QUEUE", "release\\season", "selected", False, True),
    ("STOP", "Another/leaf.bin", "selected", False, False),
    ("STOP", "Another/../Release", "selected", False, True),
    ("STOP", "Another/../Release", "peer", False, False),
    ("EXTRACT", "Release/Season", "selected", False, True),
    ("VALIDATE", "Release/Season/leaf.bin/nested", "selected", False, True),
    ("RETRY_MOVE", "Release", "selected", False, False),
    ("STOP", "Release", None, False, False),
])
def test_placement_scope_preserves_child_and_retry_classification(action, name, pair, expected_child, expected_retry):
    command = Controller.Command(Controller.Command.Action[action], json.dumps([pair, name]))
    child = PlacementCommandScope("Release", "Release/Season/leaf.bin", "selected")
    retry = PlacementCommandScope.retry("Release", "selected", ("Release", "Separate Stage Alias"))
    observed = PlacementCommand.observe(command)
    assert child.overlaps(observed) is expected_child
    assert retry.overlaps(observed) is expected_retry


def test_placement_command_refreshes_rebound_delete_without_losing_legacy_source():
    selected = PlacementCommandScope("Release", "Release/Season/leaf.bin", "selected")
    peer = PlacementCommandScope("Release", "Release/Season/leaf.bin", "peer")
    legacy = PlacementCommandScope("Release", "Release/Season/leaf.bin", None)
    command = Controller.Command(Controller.Command.Action.DELETE_LOCAL, "Release")
    first = PlacementCommand.observe(command)
    assert PlacementCommand.observe(command) is first
    assert all(scope.overlaps(first) for scope in (selected, peer, legacy))

    command.delete_identity = json.dumps(["selected", "Release/Season/leaf.bin"])
    rebound = PlacementCommand.observe(command)
    assert rebound is not first
    assert PlacementCommand.observe(command) is rebound
    assert all(scope.overlaps(rebound) for scope in (selected, peer, legacy))

    command.filename = json.dumps([None, "Release"])
    narrowed = PlacementCommand.observe(command)
    assert selected.overlaps(narrowed) and legacy.overlaps(narrowed)
    assert not peer.overlaps(narrowed)

    command.filename = json.dumps(["peer", ["Release"]])
    assert not legacy.overlaps(PlacementCommand.observe(command))


def test_retry_scope_keeps_selected_alias_and_malformed_legacy_conservative():
    retry = PlacementCommandScope.retry("Release", "selected", ("Release", "Separate Stage Alias"))
    auxiliary = Controller.Command.Action.VALIDATE
    alias = Controller.Command(auxiliary, "separate stage alias\\Leaf.bin")
    unrelated = Controller.Command(auxiliary, "[malformed")
    uncertain = Controller.Command(auxiliary, "[malformed/../Release")
    assert retry.overlaps(PlacementCommand.observe(alias))
    assert not retry.overlaps(PlacementCommand.observe(unrelated))
    assert retry.overlaps(PlacementCommand.observe(uncertain))


@pytest.mark.parametrize("owner, scoped, legacy", [
    ('["selected","Release"]', True, True),
    ('["selected","Release/Season/leaf.bin"]', True, True),
    ('["selected","Release/Season/sibling/leaf.bin"]', True, True),
    ('["selected","Release/Seasonal"]', False, False),
    ('["peer","Release/Season"]', False, False),
    ('["selected",null]', True, True),
    ('["peer",null]', False, False),
    ('  ["selected","Separate Stage Alias/leaf.bin"]', True, True),
    ("release\\season", False, True),
    ("Release/../Elsewhere", False, True),
    ("[malformed/../Release", False, False),
])
def test_scoped_owner_overlap_keeps_the_stage_alias_policy(owner, scoped, legacy):
    paths = ("Release/Season", "Separate Stage Alias")
    assert ScopedOwnerOverlap("selected", paths)(owner) is scoped
    assert ScopedOwnerOverlap("selected", paths, include_unscoped=True)(owner) is legacy
