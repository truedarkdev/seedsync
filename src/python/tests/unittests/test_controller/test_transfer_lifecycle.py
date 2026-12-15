import json
from unittest.mock import patch

from model import ModelFile
from controller.transfer_lifecycle import lifecycle_members


def test_replacement_scope_checks_one_root_and_retains_disjoint_siblings():
    pair, root = "first", "release"
    file_id = ModelFile.build_file_id(root, pair)
    same_pair = [ModelFile.build_file_id(f"{root}/child-{index}", pair) for index in range(64)]
    peer = ModelFile.build_file_id(f"{root}/child-0", "second")
    adjacent = ModelFile.build_file_id(f"{root}-other/child-0", pair)

    with patch("controller.transfer_lifecycle.json.loads", wraps=json.loads) as decode:
        belongs = lifecycle_members(file_id)
        assert belongs(file_id)
        assert all(map(belongs, same_pair))
        assert not belongs(peer)
        assert not belongs(adjacent)
        assert not belongs("release/child-0")

    assert sum(call.args == (file_id,) for call in decode.call_args_list) == 1
    assert decode.call_count == len(same_pair) + 3


def test_replacement_scope_preserves_legacy_subtree_and_exact_root():
    belongs = lifecycle_members("release")
    assert belongs("release")
    assert belongs("release/child/leaf")
    assert not belongs("release-other/child")
    assert not belongs(ModelFile.build_file_id("release/child", "first"))
