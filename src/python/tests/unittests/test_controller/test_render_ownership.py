import ast
import inspect
from pathlib import Path

from common.performance_diagnostics import MODEL_BUILDER_INVALIDATION_LFTP_STATUSES
from controller.active_scan_sources import ActiveScanSources
from controller.live_progress_projection import LiveProgressSources
from controller.model_builder import ModelBuilder
from controller.render_invalidations import RenderInvalidations
from controller.retained_transfer_progress import _TransferState
from lftp import LftpJobStatus
from model import ModelFile
from system import SystemFile


def _running(file_name, pair):
    status = LftpJobStatus(1, LftpJobStatus.Type.PGET, LftpJobStatus.State.RUNNING, file_name, "")
    status.path_pair_id = pair
    return status


def test_model_builder_remains_within_r09_size_limits():
    source = Path(inspect.getsourcefile(ModelBuilder)).read_text(encoding="utf-8")
    assert len(source.splitlines()) <= 3500
    model_builder = next(node for node in ast.parse(source).body if getattr(node, "name", None) == "ModelBuilder")
    build = next(node for node in model_builder.body if getattr(node, "name", None) == "build_model")
    assert build.end_lineno - build.lineno + 1 <= 150


def test_active_scan_owner_keeps_shape_changes_separate_from_root_counter_changes():
    owner = ActiveScanSources()
    selected, peer = "selected", "peer"
    status = _running("file", selected)
    key = status.file_id

    def file(pair, size):
        result = SystemFile("file", size)
        result.path_pair_id = pair
        return result

    original, untouched = file(selected, 1), file(peer, 9)
    assert owner.adopt([original, untouched], {}, set()).direct_failure == "root_set"
    assert owner.adopt([original, untouched], {}, set()) is None
    newer = file(selected, 3)
    change = owner.adopt([newer, untouched], {key: status}, {key})
    assert change.touched == {key} and change.strict_progress and change.direct_failure is None
    assert owner.roots[ModelFile.build_file_id("file", peer)] is untouched
    collided = file(selected, 3)
    collided.has_staging_collision = True
    change = owner.adopt([collided, untouched], {key: status}, {key})
    assert change.direct_failure == "collision" and not change.strict_progress


def test_live_projection_failure_cannot_return_partial_receipts():
    left = _running("file", "left")
    right = _running("file", "right")
    statuses = {status.file_id: status for status in (left, right)}
    sources = LiveProgressSources(statuses, lambda _: None, lambda _: None, lambda *_: False)
    transfer = _TransferState(2, 4, 50, 1, 2)
    projection, reason = sources.project(set(statuses), lambda *_: (transfer, transfer),
                                         lambda file_id: file_id == left.file_id)
    assert projection is None and reason == "invalidation_overlay"
    projection, reason = sources.project(set(statuses), lambda *_: (transfer, transfer), None)
    assert reason == "accepted" and set(projection.overlays) == set(statuses)
    assert {receipt.file_id for receipt in projection.receipts} == set(statuses)


def test_render_invalidations_keep_missing_status_and_rejection_probe_scoped():
    owner = RenderInvalidations()
    selected = ModelFile.build_file_id("file", "selected")
    peer = ModelFile.build_file_id("file", "peer")
    owner.add(MODEL_BUILDER_INVALIDATION_LFTP_STATUSES, {selected})
    seen = []

    def match(file_id, pair):
        seen.append((file_id, pair))
        return {"canonical_match": False, "unrelated_field": True}

    assert owner.select_roots({selected, peer}, status_match_evidence=match, statuses={}, stopped=set(),
                              root_pair=lambda _: "selected", globally_safe=lambda _: True) is None
    assert owner.selector_failure == "status_missing"
    assert owner.missing_status_match == {"canonical_match": False}
    assert seen == [(selected, "selected")]
