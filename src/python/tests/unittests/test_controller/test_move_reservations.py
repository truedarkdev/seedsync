from types import SimpleNamespace
from controller.move_reservations import MoveReservations
from controller.retry_root_proof import RootProofAuthority
from model import ModelFile


def test_overlapping_move_excludes_descendants_but_accepts_same_name_peer():
    table = MoveReservations()
    root = ModelFile.build_file_id("folder", "left")
    child = ModelFile.build_file_id("folder/file", "left")
    peer = ModelFile.build_file_id("folder/file", "right")
    authority = RootProofAuthority(SimpleNamespace(pair_id="left", logical_scopes=("folder",)), deadline=1)
    token = table.reserve(root, root_proof=authority)
    assert token is authority
    assert table.reserve(child) is None
    other = table.reserve(peer)
    assert other is not None
    table.supersede(peer)
    assert not authority.invalidated.is_set()
    table.supersede(child)
    assert authority.invalidated.is_set()
    table.release(root, token)
    newer = table.reserve(child)
    assert newer is not None
    assert table.reserve(root, root_proof=authority) is None
    table.release(root, token)
    assert table.entries == {peer: other, child: newer}


def test_late_release_never_drops_replacement():
    table = MoveReservations()
    key = ModelFile.build_file_id("leaf", "left")
    first = table.reserve(key)
    table.release(key, first)
    current = table.reserve(key)
    table.release(key, first)
    assert table.entries[key] is current
    assert table.reserve(key) is None
