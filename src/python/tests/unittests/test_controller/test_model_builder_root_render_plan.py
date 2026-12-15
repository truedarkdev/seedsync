from types import SimpleNamespace
from unittest.mock import patch

from controller import ModelBuilder
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


def running(name, pair, count, *, kind=LftpJobStatus.Type.GET):
    status = LftpJobStatus(7, kind, LftpJobStatus.State.RUNNING, name, "")
    status.path_pair_id = pair
    status.path_pair_name = pair
    status.total_transfer_state = LftpJobStatus.TransferState(count, 100, count, 10, 4)
    return status


def source(name, pair, size, *, stage=False, directory=False):
    entry = SystemFile(name, size, is_dir=directory, is_staging=stage)
    entry.path_pair_id = pair
    entry.path_pair_name = pair
    return entry


def test_scoped_status_only_root_keeps_identity_across_partial_build_stop_and_scan_rejoin():
    name = "payload.bin"
    selected, peer = "pair-selected", "pair-peer"
    selected_status = running(name, selected, 42)
    peer_status = running(name, peer, 65)
    unscoped_status = running(name, None, 17)
    selected_id, peer_id = selected_status.file_id, peer_status.file_id
    peer_source = source(name, peer, 100)
    builder = ModelBuilder()
    builder.set_remote_files([peer_source])
    builder.set_lftp_statuses([selected_status, peer_status, unscoped_status])

    missing = builder.build_model()
    assert missing.get_file_ids() == {selected_id, peer_id, name}
    row = missing.get_file(selected_id)
    assert row.name == name and row.path_pair_id == selected
    assert not row.remote_present and not row.local_present
    assert row.state == ModelFile.State.DOWNLOADING and row.is_stoppable
    assert row.transferred_size == 42
    assert builder.get_lftp_status(row.file_id) is selected_status
    assert missing.get_file(peer_id).transferred_size == 65
    assert missing.get_file(name).transferred_size == 17
    assert builder.build_model() is missing
    partial = builder.build_active_transfer_roots({selected_id})
    assert partial.model.get_file_ids() == {selected_id}
    assert partial.model.get_file(selected_id) == row

    builder.set_stopped_files({selected_id})
    stopped = builder.build_model()
    row = stopped.get_file(selected_id)
    assert row.explicitly_stopped and not row.is_stoppable and row.state == ModelFile.State.DEFAULT
    assert stopped.get_file(peer_id).is_stoppable and stopped.get_file(name).is_stoppable

    builder.set_remote_files([source(name, selected, 100), peer_source])
    builder.set_local_files([source(name, selected, 12, stage=True)])
    builder.set_stopped_files(set())
    rejoined = builder.build_model()
    row = rejoined.get_file(selected_id)
    assert rejoined.get_file_ids() == missing.get_file_ids()
    assert row.remote_present and row.local_present
    assert row.transferred_size == 42 and row.is_stoppable
    assert builder.get_lftp_status(row.file_id) is selected_status
    assert builder.get_lftp_status(peer_id) is peer_status
    assert builder.get_lftp_status(name) is unscoped_status
    assert rejoined.get_file(peer_id).transferred_size == 65
    assert rejoined.get_file(name).transferred_size == 17


def test_nested_planning_keeps_active_and_stopped_peers_scoped_on_cached_and_partial_builds():
    selected, peer = "pair-selected", "pair-peer"
    name = "release"
    relative_leaf = f"{name}/payload.bin"
    builder = ModelBuilder()
    remote = [source(name, pair, 100, directory=True) for pair in (selected, peer)]
    for root in remote:
        root.add_child(SystemFile("payload.bin", 100))
    statuses = [running(relative_leaf, pair, count, kind=LftpJobStatus.Type.PGET)
                for pair, count in ((selected, 40), (peer, 57))]
    active = [source(relative_leaf, pair, count, stage=True) for pair, count in ((selected, 30), (peer, 45))]
    for leaf in active:
        leaf.status_sidecar_ready = True
    active.append(source(name, selected, 30, stage=True, directory=True))
    builder.set_remote_files(remote)
    builder.set_lftp_statuses(statuses)
    builder.set_active_files(active)
    builder.set_current_child_ownership({status.file_id for status in statuses})
    builder.set_stopped_files({statuses[1].file_id})
    selected_id, peer_id = (ModelFile.build_file_id(name, pair) for pair in (selected, peer))
    model = builder.build_model()
    assert model.get_file_ids() == {selected_id, peer_id}
    first, = model.get_file(selected_id).get_children()
    second, = model.get_file(peer_id).get_children()
    assert first.state == ModelFile.State.DOWNLOADING and first.transferred_size == 40
    assert first.is_stoppable and first.local_size == 30
    assert second.state == ModelFile.State.DEFAULT and second.explicitly_stopped
    assert not second.is_stoppable and second.local_size == 45

    records = []
    builder.set_stop_resume_trace_breadcrumb(SimpleNamespace(
        is_effectively_enabled=lambda category, level: category == "scan.authority",
        record=lambda _source, message, details, **envelope: records.append((message, details)),
    ))
    with patch.object(builder, "_ModelBuilder__build_effective_local_files",
                      side_effect=AssertionError("cached projection rebuilt effective Local")):
        assert builder.build_model(diagnostic_target_root_ids=(None,)) is model
    sources = [details for message, details in records
               if message == "input_arbitration_witness" and details["phase"] == "root_source"]
    assert len(sources) == 1

    partial = builder.build_active_transfer_roots({selected_id})
    assert partial.model.get_file_ids() == {selected_id}
    child, = partial.model.get_file(selected_id).get_children()
    assert child.state == ModelFile.State.DOWNLOADING and child.transferred_size == 40
