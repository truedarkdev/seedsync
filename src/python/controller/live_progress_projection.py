"""Project exact LFTP root counters and prepare their retention receipts."""

from collections.abc import Callable, Mapping, Set
from dataclasses import replace
from typing import NamedTuple

from model.transfer import TransferKind, TransferStatus
from model import ActiveProgressOverlay, ModelError, ModelFile
from system import SystemFile

from .retained_transfer_progress import _RecentLiveTransferSnapshot, _TransferState, SourceVersion, normalize_download_progress
from .transfer_retention import StopSource, read_transfer_state


SourceLookup = Callable[[str], SystemFile | None]
RunningProjection = Callable[[str, TransferStatus, SystemFile | None, SystemFile | None],
                             tuple[_TransferState, _TransferState]]


class LiveRoot(NamedTuple):
    status: TransferStatus
    remote: SystemFile | None
    local: SystemFile | None


class LiveProgressReceipt(NamedTuple):
    file_id: str
    root_file_id: str
    projected: _TransferState
    raw: _TransferState
    job_id: int
    job_type: str


class LiveProgressProjection(NamedTuple):
    overlays: dict[str, ActiveProgressOverlay]
    receipts: list[LiveProgressReceipt]


def active_counter(stage: SystemFile | None) -> tuple[int, int] | None:
    """Return parsed coverage of an unambiguous active PGET temporary file."""
    if (stage is None or not stage.status_sidecar_ready or not stage.status_sidecar_coverage
            or not stage.active_stat_witness or stage.active_stat_witness[3:] != (1, "temporary_ctime")
            or not stage.is_staging or stage.is_dir or stage.name_lossy or stage.scan_incomplete
            or stage.has_staging_collision):
        return None
    covered, total = stage.status_sidecar_coverage
    if type(covered) is int and type(total) is int and stage.size == covered and 0 < covered < total:
        return covered, total
    return None


class LiveProgressSources:
    def __init__(self, statuses: Mapping[str, TransferStatus], remote: SourceLookup, local: SourceLookup,
                 is_stopped: StopSource) -> None:
        self._statuses = statuses
        self._remote = remote
        self._local = local
        self._is_stopped = is_stopped

    def running_root(self, file_id: str) -> LiveRoot | None:
        status = self._statuses.get(file_id)
        remote, local = self._remote(file_id), self._local(file_id)
        if status is None or status.file_id != file_id or status.state != TransferStatus.State.RUNNING or \
                self._is_stopped(file_id, remote, local, status):
            return None
        return LiveRoot(status, remote, local)

    def continues(self, row: TransferStatus, prior: TransferStatus, shown: ModelFile,
                  stage: SystemFile | None, recent: _RecentLiveTransferSnapshot | None, *, preview: bool = False,
                  retained: ActiveProgressOverlay | None = None, initial: SystemFile | None = None) -> bool:
        """Only a measured, continuing whole-file PGET can precede a structural change."""
        key, raw = row.file_id, row.total_transfer_state
        remote = self._remote(key)
        local = self._local(key)
        if (row.type is not TransferKind.SEGMENTED or not row.path_pair_id or not row.name or "/" in row.name
                or prior.type != row.type or prior.state != TransferStatus.State.RUNNING or prior.id != row.id
                or prior.remote_path != row.remote_path or prior.local_path != row.local_path
                or not row.local_path or not row.remote_path or self.running_root(key) is None
                or recent is None or recent.root_file_id != key
                or (recent.measurement is not prior.total_transfer_state
                    and not (preview and recent.measurement == prior.total_transfer_state))
                or (recent.lftp_job_id, recent.lftp_job_type) != (row.id, row.type.value)
                or remote is None or remote.is_dir or remote.scan_incomplete or remote.name_lossy
                or recent.source is None or recent.source.modified is None or recent.source != SourceVersion.of(remote)
                or (local is not None and (not local.is_staging or local.has_staging_collision or local.scan_incomplete))
                or stage is None or stage.is_dir or stage.name_lossy or stage.scan_incomplete or stage.has_staging_collision
                or (stage.name, stage.path_pair_id) != (row.name, row.path_pair_id)
                or not stage.is_staging):
            return False
        if shown.is_stoppable:
            if not stage.status_sidecar_ready or stage.status_sidecar_coverage is None:
                return False
            progress, total = stage.status_sidecar_coverage
            if type(progress) is not int or type(raw.size_local) is not int or progress < 0:
                return False
            if progress == 0 and not (preview and initial is stage and stage.size == 0
                                      and local is None and shown.local_present and shown.local_size == 0):
                return False
            # A growing checkpoint can pass both cached and published bytes.
            # Keep the existing same-job measurement without crediting the
            # scan. A new measurement must still cover the checkpoint.
            if progress > raw.size_local and not (
                    preview and row is prior and retained is not None
                    and type(retained.transferred_size) is int and type(total) is int
                    and raw.size_local < retained.transferred_size < total and progress < total):
                return False
        else:
            # A temporary PGET can already have real measured bytes while
            # the first checkpoint is still absent. Give no scan credit.
            witness = stage.active_stat_witness
            if (local is not None or not shown.local_present or shown.local_size != 0 or stage.size != 0
                    or not witness or witness[3:] != (1, "temporary_ctime")
                    or shown.resume_checkpoint_present or stage.status_sidecar_ready
                    or stage.status_sidecar_coverage is not None or shown.download_progress != 0
                    or prior.total_transfer_state.percent_local != 0 or type(shown.transferred_size) is not int
                    or shown.transferred_size * 100 >= remote.size):
                return False
            total = remote.size
        baseline = prior.total_transfer_state.size_local
        denominator = prior.total_transfer_state.size_remote
        if baseline is None:
            # A published checkpoint can be the first measurement. It
            # confirms only the baseline, never the incoming byte count.
            scanned = active_counter(stage)
            if (preview or not shown.is_stoppable or local is not None or not shown.resume_checkpoint_present
                    or not shown.local_present or scanned is None or scanned[0] != shown.local_size
                    or prior.total_transfer_state.percent_local not in (None, 0) or denominator not in (None, total)):
                return False
            baseline, denominator = scanned
        return (shown.file_id == key and not shown.is_dir and shown.state == ModelFile.State.DOWNLOADING
                and not shown.explicitly_stopped and shown.remote_present
                and not shown.complete_local_coverage and not shown.final_move_pending
                and not shown.final_move_active and not shown.final_move_succeeded
                and shown.remote_modified_timestamp == remote.timestamp_modified
                and type(total) is int
                and total == remote.size == shown.remote_size == raw.size_remote == denominator
                and type(raw.size_local) is int and type(shown.transferred_size) is int
                and recent.size_local == shown.transferred_size == baseline
                and 0 < shown.transferred_size <= raw.size_local < total
                and (preview or shown.transferred_size < raw.size_local)
                and type(raw.percent_local) is int and 0 < raw.percent_local < 100
                and raw.percent_local == raw.size_local * 100 // total)

    @staticmethod
    def counterless_pget(previous: _RecentLiveTransferSnapshot | None, row: TransferStatus,
                         remote: SystemFile | None, stage: SystemFile | None) -> _RecentLiveTransferSnapshot | None:
        # A failed render may leave a published measurement ahead of the
        # adopted floor. Reuse it only for a missing reading on the same job.
        # A real reading, including zero, still uses the adopted floor.
        if (previous is None or previous.measurement is None or previous.root_file_id != row.file_id
                or row.state != TransferStatus.State.RUNNING or previous.lftp_job_id != row.id
                or previous.lftp_job_type != row.type.value or previous.percent_local != 0
                or remote is None or remote.is_dir or remote.scan_incomplete or remote.name_lossy
                or previous.source != SourceVersion.of(remote)
                or stage is None or stage.size != 0 or stage.status_sidecar_ready or stage.status_sidecar_coverage is not None
                or stage.is_dir or stage.name_lossy or (stage.name, stage.path_pair_id) != (row.name, row.path_pair_id)
                or not stage.active_stat_witness or stage.active_stat_witness[3:] != (1, "temporary_ctime")
                or stage.scan_incomplete or stage.has_staging_collision or not stage.is_staging):
            return previous
        sample = previous.measurement
        if (sample.size_remote != remote.size or type(sample.size_local) is not int or type(previous.size_local) is not int
                or not 0 < previous.size_local < sample.size_local < remote.size
                or type(sample.percent_local) is not int or not 0 < sample.percent_local < 100
                or sample.percent_local != sample.size_local * 100 // remote.size):
            return previous
        return replace(previous, size_local=sample.size_local, percent_local=sample.percent_local)

    def project(self, root_ids: Set[str], project_running: RunningProjection,
                display_safe: Callable[[str], bool] | None, *,
                retain_receipts: bool = True) -> tuple[LiveProgressProjection | None, str]:
        overlays: dict[str, ActiveProgressOverlay] = {}
        receipts: list[LiveProgressReceipt] = []
        for file_id in root_ids:
            if display_safe is not None:
                try:
                    if not display_safe(file_id):
                        return None, "invalidation_overlay"
                except Exception:
                    return None, "invalidation_overlay"
            root = self.running_root(file_id)
            if root is None:
                return None, "status_shape"
            try:
                current, raw = project_running(file_id, *root)
                progress = normalize_download_progress(current.percent_local)
            except (ModelError, TypeError, ValueError):
                return None, "status_shape"
            if current.size_local is None and progress is None:
                return None, "status_shape"
            overlays[file_id] = ActiveProgressOverlay(progress, current.size_local, current.speed, current.eta)
            if retain_receipts:
                status = root.status
                receipts.append(LiveProgressReceipt(file_id, status.file_id, current, raw, status.id, status.type.value))
        return LiveProgressProjection(overlays, receipts), "accepted"

    def published_receipts(self, overlays: object) -> list[LiveProgressReceipt] | None:
        """Validate the entire delivered projection before changing retained transfer evidence."""
        if not isinstance(overlays, dict) or not overlays:
            return None
        pending = []
        for file_id, overlay in overlays.items():
            if not isinstance(file_id, str) or not isinstance(overlay, ActiveProgressOverlay):
                return None
            try:
                root = self.running_root(file_id)
                if root is None:
                    return None
                status, remote, _ = root
                status_type = status.type.value
                if type(status.id) is not int or status.id < 0 or type(status_type) is not str or not status_type:
                    return None
                raw = read_transfer_state(status.total_transfer_state)
            except (AttributeError, ModelError, TypeError, ValueError):
                return None
            if not _valid_overlay(overlay):
                return None
            current = _TransferState(
                overlay.transferred_size, remote.size if remote is not None else raw.size_remote,
                overlay.download_progress, overlay.downloading_speed, overlay.eta,
            )
            pending.append(LiveProgressReceipt(file_id, status.file_id, current, raw, status.id, status_type))
        return pending


def known_roots(root_ids: Set[str], known: Set[str] | Callable[[str], bool]) -> bool:
    if callable(known):
        try:
            return all(known(file_id) for file_id in root_ids)
        except Exception:
            return False
    return root_ids.issubset(known)


def _valid_overlay(overlay: ActiveProgressOverlay) -> bool:
    return (
        type(overlay.transferred_size) is int and overlay.transferred_size >= 0
        and (overlay.download_progress is None or
             type(overlay.download_progress) is int and 0 <= overlay.download_progress <= 100)
        and (overlay.downloading_speed is None or
             type(overlay.downloading_speed) is int and overlay.downloading_speed >= 0)
        and (overlay.eta is None or type(overlay.eta) is int and overlay.eta >= 0)
    )
