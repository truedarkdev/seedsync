"""Queue display evidence across admission, poll overlay and committed dashboard records."""

import pytest

from controller import ModelBuilder
from controller.command import Command
from controller.model_query import capture_model_page, render_model_records
from controller.pending_queue_progress import PendingQueueProgress
from controller.queue_admission import QueueCollisionObservation, QueueTransportAdmission
from controller.queue_command import AdmittedQueueLaunch, QueueTarget
from controller.queue_dispatch_registry import QueueDispatchRegistry
from controller.startup_resume import FileResumePermission
from model import Model, ModelFile
from model.file_record import model_file_record
from model.transfer import TransferCounters, TransferJob, TransferKind, TransferStatus
from system import SystemFile


def admitted(remote, *, origin="manual", stopped=False, permission=FileResumePermission.NONE, partial=None):
    builder = ModelBuilder()
    builder.set_remote_files([remote])
    model = builder.build_model()
    key = ModelFile.build_file_id(remote.name, remote.path_pair_id)
    root = model.get_file(key)
    if partial is not None:
        root.transferred_size = partial
    pending = QueueDispatchRegistry()
    launch = AdmittedQueueLaunch(
        Command(Command.Action.QUEUE, key, origin=origin), root,
        QueueTarget(remote.name, None, None, stopped, True, False),
        QueueTransportAdmission(None, origin != "startup_recovery", False,
                                QueueCollisionObservation("absent", verified_file_id=key)),
        None, pending.next_sequence(key),
    )
    _, dispatch, _ = launch.prepare(1, None, permission, None, [], lambda: (remote, None))
    assert pending.reserve(key, dispatch)
    overlay = PendingQueueProgress(pending, builder, model, None, None, None)

    def publish(*statuses):
        builder.set_lftp_statuses(overlay.overlay(list(statuses), lambda *_: False, lambda _: None))
        return builder.build_model().get_file(key)

    return publish, dispatch


def remote_root(name, size, folder):
    root = SystemFile(name, size, folder)
    root.path_pair_id = "one"
    if folder:
        root.add_child(SystemFile("leaf", size, False))
    return root


def page(model):
    model.start_download_snapshots()
    return render_model_records(capture_model_page(model, "one", 25, None, None, None))


@pytest.mark.parametrize("folder", [True, False])
@pytest.mark.parametrize("size", [0, 1000])
@pytest.mark.parametrize("origin", ["manual", "auto_queue"])
def test_fresh_queue_shows_zero_only_until_the_engine_starts(folder, size, origin):
    publish, dispatch = admitted(remote_root("item", size, folder), origin=origin)
    kind = TransferKind.MEASURED_FOLDER if folder else TransferKind.MEASURED_FILE
    engine = TransferStatus(9, kind, TransferStatus.State.QUEUED, "item")
    engine.path_pair_id = "one"
    dispatch.job = TransferJob(9, kind.value)
    for root in (publish(), publish(engine)):
        model = Model()
        model.add_file(root)
        row = page(model)["records"][0]
        assert "_fresh_queue" not in row
        assert row["download_progress"] is row["transferred_size"] is None
        assert row["view"] == model_file_record(root)["view"] == {
            "status": "queued", "visible_status": "queued", "total": size,
            "transferred": 0, "percent": 0, "actions": ["stop"],
        }
    assert engine.fresh_queue_size is None
    engine.state = TransferStatus.State.RUNNING
    view = model_file_record(publish(engine))["view"]
    assert view["visible_status"] == "downloading"
    assert view["transferred"] is view["percent"] is None
    assert dispatch.fresh_queue_size is None
    if size:
        running = TransferStatus(9, kind, TransferStatus.State.RUNNING, "item")
        running.path_pair_id = "one"
        running.total_transfer_state = TransferCounters(370, size, 37, 10, 4)
        view = model_file_record(publish(running))["view"]
        assert (view["transferred"], view["percent"]) == (370, 37)


@pytest.mark.parametrize("options", [
    {"origin": "startup_recovery"}, {"stopped": True}, {"partial": 120},
    {"permission": FileResumePermission.SOURCE_BOUND}, {"permission": FileResumePermission.LEGACY_GET},
])
def test_unmeasured_resume_is_not_a_new_queue(options):
    publish, _ = admitted(remote_root("item", 1000, False), **options)
    view = model_file_record(publish())["view"]
    assert view["visible_status"] == "queued"
    assert view["transferred"] is view["percent"] is None


def test_queued_resume_and_unknown_work_do_not_inherit_the_display_baseline():
    publish, dispatch = admitted(remote_root("item", 1000, True))
    root = publish()
    root.transferred_size = 450
    view = model_file_record(root)["view"]
    assert (view["transferred"], view["percent"]) == (450, 45)
    root.transferred_size = None
    root.local_size = 300
    root.local_present = True
    assert model_file_record(root)["view"]["percent"] is None
    root.local_present = False
    root.remote_size = None
    view = model_file_record(root)["view"]
    assert view["total"] is view["transferred"] is view["percent"] is None
    dispatch.job = TransferJob(5, TransferKind.MEASURED_FOLDER.value)
    other = TransferStatus(8, TransferKind.MEASURED_FOLDER, TransferStatus.State.QUEUED, "item")
    other.path_pair_id = "one"
    assert model_file_record(publish(other))["view"]["percent"] is None


def test_saved_folder_before_recovery_is_not_a_fresh_queue():
    root = ModelFile("folder", True)
    root.remote_size = 1000
    root.path_pair_id = "one"
    model = Model([root.file_id])
    model.add_file(root)
    view = page(model)["records"][0]["view"]
    assert view["visible_status"] == "queued"
    assert view["transferred"] is view["percent"] is None
