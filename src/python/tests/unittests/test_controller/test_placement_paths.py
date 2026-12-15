from types import SimpleNamespace
from unittest.mock import Mock

from controller.placement_paths import PlacementPaths


def test_stage_override_and_peer_exclusion_do_not_fall_back_to_legacy():
    pair = SimpleNamespace(local_path="/left", remote_path="/source")
    pairs = {"a": pair, "b": SimpleNamespace(local_path="/right"),
             "c": SimpleNamespace(local_path="/disabled", enabled=False)}
    paths = PlacementPaths(pairs, {"a": "/a-part", "b": "/b-part"}, "/part", "/final", "/legacy", None, Mock())
    assert paths.roots("item", "a") == ("/a-part", "/left")
    assert paths.peers("a") == ("/b-part", "/right")
    assert paths.remote("a") == "/source"
    assert paths.roots("item", None) == ("/part", "/final")
    assert paths.roots("item", "missing") is None
    assert paths.resolve("../escape", "a") is None
