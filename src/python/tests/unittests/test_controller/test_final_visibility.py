from controller.scan.final_visibility import FinalMoveVisibility
from model import ModelFile
from system import SystemFile


def test_failed_scan_cannot_release_an_unobserved_move_or_suppress_a_peer():
    selected = SystemFile("shared", 10)
    selected.path_pair_id = "one"
    peer = SystemFile("shared", 5)
    peer.path_pair_id = "two"
    target = ModelFile.build_file_id(selected.name, selected.path_pair_id)
    visibility = FinalMoveVisibility(published={target}, awaiting_scan={target})
    assert visibility.active_roots([peer], failed=True) == ([peer], set())
    assert visibility.active_roots([selected, peer], failed=False) == ([peer], {target})
    assert visibility.active_roots([peer], failed=False) == ([peer], set())
    assert visibility.active_roots([selected], failed=False) == ([selected], set())
    assert visibility.published == {target}
    visibility.revoke(target)
    assert not visibility.published
