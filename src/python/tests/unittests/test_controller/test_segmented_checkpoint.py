"""Production single and segmented file samples joined with accepted scan evidence."""

import pytest

from common import Constants
from controller import ModelBuilder
from controller.scan import ActiveScanner, LocalScanner, MultiPathActiveScanner
from lftp import LftpJobStatusParser
from model import ModelFile
from model.transfer import TransferCounters, TransferKind
from system import SystemFile


def running(job=7, name="payload"):
    # The segment's position exceeds actual covered bytes. The adapter can
    # safely report only speed and ETA for this particular record shape.
    status, = LftpJobStatusParser().parse(f"""
        [0] queue (sftp://someone:@localhost)
        sftp://someone:@localhost/home/someone
        Now executing: [{job}] pget -c /remote/{name} -o /local/
        [{job}] pget -c /remote/{name} -o /local/
        sftp://someone:@localhost/home/someone
        `/remote/{name}' at 900 (90%) 10 B/s eta:8s [Receiving data]
    """)
    assert status.type is TransferKind.SEGMENTED
    assert status.total_transfer_state == TransferCounters(None, None, None, 10, 8)
    return status


@pytest.fixture
def scans(tmp_path):
    stage, final = tmp_path / "stage", tmp_path / "final"
    stage.mkdir()
    final.mkdir()
    payload = stage / ("payload" + Constants.LFTP_TEMP_FILE_SUFFIX)
    payload.write_bytes(bytes(1000))  # preallocation cannot prove coverage
    sidecar = payload.with_name(payload.name + ".lftp-pget-status")
    active = ActiveScanner(str(stage), use_temp_file=True)
    active.set_active_files(["payload"])
    local = LocalScanner(str(final), use_temp_file=True, staging_path=str(stage))
    return active, local, sidecar


@pytest.mark.parametrize("detail", ["", " 10 B/s eta:8s [Receiving data]"])
def test_get_position_is_a_file_counter_only_for_an_unrestricted_single_stream(detail):
    def observation(position, job=7, command="get -c"):
        status, = LftpJobStatusParser().parse(f"""
            [0] queue (sftp://someone:@localhost)
            sftp://someone:@localhost/home/someone
            Now executing: [{job}] {command} /remote/payload -o /local/
            [{job}] {command} /remote/payload -o /local/
            sftp://someone:@localhost/home/someone
            `/remote/payload' at {position} ({position // 10}%){detail}
        """)
        return status

    assert observation(900, command="pget -c").total_transfer_state.size_local is None
    assert observation(900, command="get -a").total_transfer_state.size_local is None
    assert observation(0).total_transfer_state.size_local is None
    first = observation(239)
    assert first.type is TransferKind.STREAM
    assert first.total_transfer_state.size_local == 239
    assert first.total_transfer_state.speed == (10 if detail else None)
    builder = ModelBuilder()
    builder.set_remote_files([SystemFile("payload", 1000, mtime_ns=1)])
    for sample, size, percent in ((first, 239, 24), (observation(200), 239, 24),
                                  (observation(370), 370, 37), (observation(60, job=8), 60, 6)):
        builder.set_lftp_statuses([sample])
        current = row(builder)
        assert current.is_stoppable
        assert (current.transferred_size, current.download_progress) == (size, percent)


def setup_job():
    builder = ModelBuilder()
    builder.set_remote_files([SystemFile("payload", 1000, mtime_ns=1)])
    builder.set_lftp_statuses([running()])
    return builder


def row(builder):
    result = builder.build_model().get_file("payload")
    assert result.state is ModelFile.State.DOWNLOADING
    # A full Stage map may report physical coverage. It can never retire the
    # running transfer, grant Final placement or supply terminal counter credit.
    assert not (result.final_move_pending or result.final_move_active or result.final_move_succeeded)
    assert result.transferred_size is None or result.transferred_size < result.remote_size
    return result


@pytest.mark.parametrize("role", ["active", "local"])
def test_counterless_pget_uses_fresh_matching_coverage_only_once(scans, role):
    active, local, sidecar = scans
    builder = setup_job()
    scanner, adopt = (active, builder.set_active_files) if role == "active" else (local, builder.set_local_files)
    adopt(scanner.scan())
    assert row(builder).transferred_size is None
    sidecar.write_text("size=1000\n0.pos=150\n0.limit=500\n1.pos=550\n1.limit=1000\n")
    leaf, = scanner.scan()
    assert leaf.status_sidecar_coverage == (200, 1000)
    assert leaf.copy() == leaf
    assert "status_sidecar_coverage" not in leaf.to_dict()
    adopt([leaf])
    partial = builder.build_active_transfer_roots({"payload"}).model.get_file("payload")
    assert partial.transferred_size == 200
    projected = row(builder)
    assert (projected.transferred_size, projected.download_progress) == (200, 20)
    assert (projected.downloading_speed, projected.eta) == (10, 8)
    assert not builder.persisted_display_progress_floors()

    for covered, expected in ((350, 350), (125, 350), (1000, 350)):
        sidecar.write_text(f"size=1000\n0.pos={covered}\n")
        adopt(scanner.scan())
        assert row(builder).transferred_size == expected


@pytest.mark.parametrize("role", ["active", "local"])
def test_counterless_pget_never_rebinds_stale_checkpoint(scans, role):
    active, local, sidecar = scans
    scanner = active if role == "active" else local
    builder = setup_job()
    adopt = builder.set_active_files if role == "active" else builder.set_local_files
    sidecar.write_text("size=1000\n0.pos=320\n")
    adopt(scanner.scan())
    builder.set_lftp_statuses([running(8)])
    assert row(builder).transferred_size is None
    adopt(scanner.scan())
    assert row(builder).transferred_size is None
    sidecar.write_text("size=1000\n0.pos=410\n")
    adopt(scanner.scan())
    assert row(builder).transferred_size == 410
    builder.set_lftp_statuses([running(9)])
    assert row(builder).transferred_size is None
    sidecar.write_text("size=1000\n0.pos=470\n")
    adopt(scanner.scan())
    builder.set_remote_files([SystemFile("payload", 1000, mtime_ns=2)])
    assert row(builder).transferred_size is None


@pytest.mark.parametrize("sidecar_text", ["size=900\n0.pos=250\n", "size=1000\n0.pos=1000\n",
                                         "size=1000\n0.pos=0\n", "malformed"])
def test_counterless_pget_rejects_unproven_or_terminal_checkpoint(scans, sidecar_text):
    active, _, sidecar = scans
    builder = setup_job()
    sidecar.write_text(sidecar_text)
    builder.set_active_files(active.scan())
    assert row(builder).transferred_size is None


def test_new_active_checkpoint_advances_beyond_retained_local_and_matches_overlay(scans):
    active, local, sidecar = scans
    builder = setup_job()
    sidecar.write_text("size=1000\n0.pos=250\n")
    builder.set_local_files(local.scan())
    assert row(builder).transferred_size == 250
    sidecar.write_text("size=1000\n0.pos=400\n")
    builder.set_active_files(active.scan())
    assert row(builder).transferred_size == 400
    status = running()
    status.total_transfer_state = TransferCounters(None, None, None, 15, 5)
    builder.set_lftp_statuses([status])
    overlay = builder.build_read_only_lftp_root_counter_overlays({"payload"})
    assert overlay["payload"].transferred_size == row(builder).transferred_size == 400


def test_checkpoint_cannot_cross_pairs_or_collisions(scans):
    _, _, sidecar = scans
    sidecar.write_text("size=1000\n0.pos=360\n")
    active = MultiPathActiveScanner({"a": str(sidecar.parent)}, use_temp_file=True)
    active.set_active_files([("payload", "a", "pair")])
    builder = ModelBuilder()
    source = SystemFile("payload", 1000)
    source.path_pair_id = "b"
    status = running()
    status.path_pair_id = "b"
    builder.set_remote_files([source])
    builder.set_lftp_statuses([status])
    builder.set_active_files(active.scan())
    assert builder.build_model().get_file(status.file_id).transferred_size is None
    leaf, = active.scan()
    leaf.path_pair_id = "b"
    leaf.has_staging_collision = True
    builder.set_active_files([leaf])
    assert builder.build_model().get_file(status.file_id).transferred_size is None


def test_changed_coverage_is_a_counter_delta_but_a_new_total_is_structural(scans):
    active, _, sidecar = scans
    builder = setup_job()
    sidecar.write_text("size=1000\n0.pos=320\n")
    builder.set_active_files(active.scan())
    assert row(builder).transferred_size == 320

    for total, speed in ((1000, 15), (900, 20)):
        status = running()
        status.total_transfer_state = TransferCounters(None, None, None, speed, 5)
        builder.set_lftp_statuses([status])
        sidecar.write_text(f"size={total}\n0.pos=400\n")
        builder.set_active_files(active.scan())
        overlays = builder.build_active_progress_overlays({"payload"})
        if total == 1000:
            assert overlays is not None
            assert overlays["payload"].transferred_size == row(builder).transferred_size == 400
        else:
            assert overlays is None


def test_changed_checkpoint_total_invalidates_equal_byte_observation(scans):
    active, _, sidecar = scans
    builder = setup_job()
    sidecar.write_text("size=1000\n0.pos=320\n")
    first, = active.scan()
    builder.set_active_files([first])
    sidecar.write_text("size=900\n0.pos=320\n")
    changed, = active.scan()
    assert first.size == changed.size and first != changed
    builder.set_active_files([changed])
    assert row(builder).transferred_size is None
    sidecar.write_text("size=1000\n0.pos=320\n")
    builder.set_active_files(active.scan())
    assert row(builder).transferred_size == 320


def test_checkpoint_expires_on_authoritative_reset_and_cannot_override_job_measurement(scans):
    active, _, sidecar = scans
    builder = setup_job()
    sidecar.write_text("size=1000\n0.pos=400\n")
    builder.set_active_files(active.scan())
    assert row(builder).transferred_size == 400
    for covered, expected in ((550, 550), (0, 0), (None, 0)):
        status = running()
        status.total_transfer_state = TransferCounters(
            covered, 1000, None if covered is None else covered // 10, 4, 1,
        )
        builder.set_lftp_statuses([status])
        assert row(builder).transferred_size == expected


def test_checkpoint_of_independent_child_does_not_credit_another_leaf(scans):
    _, local, sidecar = scans
    sidecar.write_text("size=1000\n0.pos=400\n")
    selected, = local.scan()
    builder = ModelBuilder()
    remote = SystemFile("folder", 2000, True)
    remote.add_child(SystemFile("payload", 1000))
    remote.add_child(SystemFile("peer", 1000))
    builder.set_remote_files([remote])
    status = running()
    status.name = "folder/payload"
    builder.set_lftp_statuses([status])
    folder = SystemFile("folder", 400, True, is_staging=True)
    folder.add_child(selected)
    builder.set_local_files([folder])
    parent = builder.build_model().get_file("folder")
    children = {child.name: child for child in parent.iter_children()}
    assert children["payload"].transferred_size == 400
    assert children["payload"].state is ModelFile.State.DOWNLOADING
    assert children["peer"].transferred_size in (None, 0)
