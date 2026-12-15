import pytest

from controller.root_render_plan import RootRenderPlan
from lftp import LftpJobStatus
from model import ModelError, ModelFile
from system import SystemFile


def status(name, pair, *, kind=LftpJobStatus.Type.GET):
    result = LftpJobStatus(7, kind, LftpJobStatus.State.RUNNING, name, "")
    result.path_pair_id = pair
    result.path_pair_name = pair
    return result


def directory(pair, *names):
    root = SystemFile("release", 100 * len(names), is_dir=True)
    root.path_pair_id = pair
    for name in names:
        root.add_child(SystemFile(name, 100))
    return root


@pytest.mark.parametrize("pair", ("pair-a", "pair-b", None))
def test_status_only_identity_matches_the_input_before_and_after_scan_rejoin(pair):
    observed = status("payload.bin", pair)
    missing, = RootRenderPlan({}).roots({}, {observed.file_id: observed})
    shape = missing.shape()
    assert (shape.name, shape.is_dir, shape.pair_id, shape.pair_name) == (observed.name, False, pair, pair)
    assert ModelFile.build_file_id(shape.name, shape.pair_id) == observed.file_id

    remote = SystemFile(observed.name, 100)
    remote.path_pair_id = pair
    rejoined, = RootRenderPlan({pair: {observed.file_id: remote}}).roots({}, {observed.file_id: observed})
    assert rejoined.remote is remote and rejoined.status is observed
    assert rejoined.file_id == missing.file_id


def test_nested_active_and_status_join_the_exact_pair_and_share_the_path_proof():
    class CountingDirectory(SystemFile):
        reads = 0

        def iter_children(self):
            self.reads += 1
            return super().iter_children()

    selected = CountingDirectory("release", 100, is_dir=True)
    selected.path_pair_id = "selected"
    selected.add_child(SystemFile("payload.bin", 100))
    peer = directory("peer", "different.bin")
    plan = RootRenderPlan({"selected": {"selected-id": selected}, "peer": {"peer-id": peer}})
    observed = status("release/payload.bin", "selected")
    local = SystemFile(observed.name, 25, is_staging=True)
    local.path_pair_id = "selected"

    assert plan.active_owner(local) == "selected-id"
    assert plan.status_owner(observed) == "selected-id"
    assert selected.reads == 1
    assert plan.status_owner(status(observed.name, "peer")) is None
    assert plan.status_owner(status(observed.name, "selected", kind=LftpJobStatus.Type.MIRROR)) is None
    assert plan.status_owner(status("release//payload.bin", "selected")) is None
    assert plan.status_owner(status("release\\payload.bin", "selected")) is None
    assert {root.file_id for root in plan.roots({}, {observed.file_id: observed})} == {"selected-id", "peer-id"}


def test_duplicate_directory_claims_require_one_exact_leaf_owner():
    first = directory("pair", "shared.bin", "unique.bin")
    second = directory("pair", "shared.bin")
    plan = RootRenderPlan({"pair": {"first": first, "second": second}})
    ambiguous = status("release/shared.bin", "pair")
    assert plan.status_owner(ambiguous) is None
    assert plan.status_owner(status("release/unique.bin", "pair")) == "first"
    assert ambiguous.file_id in {entry.file_id for entry in plan.roots({}, {ambiguous.file_id: ambiguous})}


def test_shape_rejects_mismatched_effective_local_and_status_sources():
    remote = directory("pair", "payload.bin")
    root_key = ModelFile.build_file_id(remote.name, remote.path_pair_id)
    plan = RootRenderPlan({"pair": {root_key: remote}})
    root, = plan.roots({root_key: SystemFile(remote.name, 100)}, {})
    with pytest.raises(ModelError, match="Mismatch in is_dir between sources"):
        root.shape()
    root, = plan.roots({}, {root_key: status(remote.name, remote.path_pair_id)})
    with pytest.raises(ModelError, match="Mismatch in is_dir between sources"):
        root.shape()
