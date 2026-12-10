"""Controller-owned scheduling for bounded, disjoint structural rendering."""

from concurrent.futures import Future
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
import posixpath
from threading import Thread, get_ident
from time import monotonic, monotonic_ns

from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile
from system import SystemFile

from .model_builder import ModelBuilder
from .scan.intake import fallback_side_scan_token
from .scan.scanner_process import ScannerProcess
from .storage_geometry import linux_mountinfo_roots, retry_root_layout_is_disjoint


_GRAPH_LIMIT = 4096
_GRAPH_DEPTH = 32
_RENDER_DEADLINE = 8.0


@dataclass(frozen=True)
class _AcceptedStatuses:
    rows: list[LftpJobStatus]
    publication_epoch: int
    accepted_ns: int


@dataclass(frozen=True)
class _PositiveStatusRows:
    statuses: list[LftpJobStatus]
    identities: tuple
    publication_epoch: int
    accepted_ns: int = field(default_factory=monotonic_ns)


@dataclass(frozen=True)
class _StopPeerProgress:
    file_id: str
    path_pair_id: str
    job: tuple[int, str]
    overlay: ActiveProgressOverlay
    accepted: _AcceptedStatuses
    source_tokens: tuple
    custody: tuple
    command_sequence: int
    path_generation: int
    collision_epoch: int


def _peer_scan_tokens(controller, path_pair_id):
    tokens = []
    for side in ("local", "remote"):
        scanner = getattr(controller, "_Controller__" + side + "_scan_process", None)
        lock = getattr(scanner, "root_scan_admission_lock", None)
        if lock is None or not lock.acquire(blocking=False):
            return None
        try:
            source = scanner.root_scan_authority_snapshot(path_pair_id)
            accepted = controller._Controller__scan_authority_tokens[side].get(path_pair_id)
            if source is None or accepted is None or accepted[0] != source[0] or not source[2] <= accepted[1] <= source[1]:
                return None
            tokens.append(accepted)
        finally:
            lock.release()
    return tuple(tokens)

def _prepare_stop_peer(controller, model, builder, stopped_id, accepted, jobs, *, allow_counterless_base=False):
    by_id = {row.file_id: row for row in accepted.rows}
    if by_id.keys() != jobs.keys():
        return None
    peer_id, = jobs.keys() - {stopped_id}
    peer = by_id[peer_id]
    stopped = by_id[stopped_id]
    if not all(row.type is LftpJobStatus.Type.MIRROR and row.state is LftpJobStatus.State.RUNNING
               and (row.id, row.type.value) == jobs[row.file_id] for row in (peer, stopped)):
        return None
    for paths in ((peer.remote_path, stopped.remote_path), (peer.local_path, stopped.local_path)):
        if not all(isinstance(path, str) and posixpath.isabs(path) for path in paths):
            return None
        normalized = tuple(map(posixpath.normpath, paths))
        if posixpath.commonpath(normalized) in normalized:
            return None
    pair = peer.path_pair_id
    if (pair is None or pair == stopped.path_pair_id or pair in builder.unknown_local_path_pair_ids_snapshot()
            or controller._Controller__has_pending_completion_transaction(peer_id)):
        return None
    peer_custody = builder.active_staging_custody(peer_id)
    stopped_custody = builder.active_staging_custody(stopped_id)
    if (peer_custody is None or stopped_custody is None
            or not {witness[:2] for _, witness in peer_custody}.isdisjoint(
                witness[:2] for _, witness in stopped_custody)):
        return None
    overlay = model.active_progress_overlays_snapshot().get(peer_id)
    source_tokens = _peer_scan_tokens(controller, pair)
    if overlay is None or source_tokens is None:
        return None
    current = model.matching_active_progress_overlays(
        {peer_id: (overlay, jobs[peer_id])},
        lambda key: controller._Controller__transfer_lifecycle_epochs.get(key, 0),
        counterless_base_file_ids={peer_id} if allow_counterless_base else frozenset(),
    )
    if current:
        return _StopPeerProgress(
            peer_id, pair, jobs[peer_id], overlay, accepted, source_tokens, peer_custody,
            controller._Controller__command_flow_sequence, controller._Controller__path_pair_refresh_generation,
            controller._Controller__collision_compare_epoch,
        )
    return None

def _current_stop_peer(controller, model, builder, witness, *, allow_counterless_base=False):
    """Validate the existing carry until a new status poll or a changed authority."""
    if (witness is None or witness.accepted.rows is not controller._Controller__last_lftp_statuses
            or witness.command_sequence != controller._Controller__command_flow_sequence
            or witness.path_generation != controller._Controller__path_pair_refresh_generation
            or witness.collision_epoch != controller._Controller__collision_compare_epoch
            or not 0 <= monotonic_ns() - witness.accepted.accepted_ns < 1_000_000_000):
        return {}
    key = witness.file_id
    if (not model.has_root_file(key) or controller._Controller__has_pending_completion_transaction(key)
            or _peer_scan_tokens(controller, witness.path_pair_id) != witness.source_tokens
            or builder.active_staging_custody(key) != witness.custody
            or witness.path_pair_id in builder.unknown_local_path_pair_ids_snapshot()):
        return {}
    root = model.get_file(key)
    overlay = {key: (witness.overlay, witness.job)}
    if (controller._Controller__is_explicitly_stopped(root.full_path, root.path_pair_id)
            or not model.matching_active_progress_overlays(
                overlay, lambda file_id: controller._Controller__transfer_lifecycle_epochs.get(file_id, 0),
                counterless_base_file_ids={key} if allow_counterless_base else frozenset(),
            )):
        return {}
    return overlay

class OrdinaryStopPeerProgress:
    """Keep one independently witnessed peer display on the ordinary Stop path."""

    def __init__(self, controller):
        self._controller = controller
        self._owner_thread = get_ident()
        self._accepted = None
        self._scan = None
        self._witness = None

    def accept_status(self, statuses, evidence: _PositiveStatusRows | None):
        self._accepted = self._witness = None
        controller = self._controller
        epoch = controller._Controller__progress_publication_epoch
        if (get_ident() != self._owner_thread or evidence is None or evidence.publication_epoch != epoch
                or statuses is not evidence.statuses or statuses is not controller._Controller__last_lftp_statuses
                or not isinstance(statuses, list) or len(statuses) != 2
                or len(evidence.identities) != 2):
            return
        for row, status in zip(evidence.identities, statuses, strict=True):
            transfer = getattr(status, "total_transfer_state", None)
            if (not isinstance(status, LftpJobStatus) or type(status.id) is not int or status.id < 0
                    or status.type is not LftpJobStatus.Type.MIRROR or status.state is not LftpJobStatus.State.RUNNING
                    or type(getattr(transfer, "size_local", None)) is not int or transfer.size_local <= 0
                    or type(getattr(transfer, "percent_local", None)) is not int or transfer.percent_local <= 0
                    or row != (status.file_id, status.path_pair_id, status.remote_path, status.local_path,
                               status.type, status.state, status.job_correlation)):
                return
        if statuses[0].file_id != statuses[1].file_id and statuses[0].id != statuses[1].id:
            self._accepted = _AcceptedStatuses(statuses, epoch, monotonic_ns())

    def accept_active_scan(self, scanner, result):
        self._scan = None
        if (get_ident() != self._owner_thread or result.failed or not isinstance(result.session_token, str)
                or not result.session_token or type(result.generation) is not int or result.generation < 0
                or len(result.files) > 2):
            return
        custody = {}
        for root in result.files:
            file_id = ModelFile.build_file_id(root.name, root.path_pair_id)
            identities = ModelBuilder.scanned_staging_custody(root)
            if identities is None or file_id in custody:
                return
            custody[file_id] = identities
        self._scan = (scanner, result.session_token, result.generation, monotonic_ns(), custody)

    def _active_scan_current(self):
        scan = self._scan
        if scan is None or not 0 <= monotonic_ns() - scan[3] < 1_000_000_000:
            return False
        scanner, session, generation, _observed, _custody = scan
        if scanner is not self._controller._Controller__active_scan_process:
            return False
        lock = scanner.root_scan_admission_lock
        if not lock.acquire(blocking=False):
            return False
        try:
            current = scanner.root_scan_authority_snapshot(None)
            return current is not None and current[0] == session and current[2] <= generation <= current[1]
        finally:
            lock.release()

    def prepare(self, model, builder, stopped_id):
        self._witness = None
        accepted = self._accepted
        self._accepted = None
        controller = self._controller
        if (get_ident() != self._owner_thread or accepted is None
                or accepted.rows is not controller._Controller__last_lftp_statuses
                or accepted.publication_epoch != controller._Controller__progress_publication_epoch
                or not 0 <= monotonic_ns() - accepted.accepted_ns < 1_000_000_000
                or not self._active_scan_current()):
            return set()
        jobs = {row.file_id: (row.id, row.type.value) for row in accepted.rows}
        if stopped_id in jobs and all(model.published_file_job_identity(file_id) == job
                                      for file_id, job in jobs.items()) and self._custody_matches(builder, jobs):
            self._witness = _prepare_stop_peer(
                controller, model, builder, stopped_id, accepted, jobs, allow_counterless_base=True,
            )
        return {self._witness.file_id} if self._witness is not None else set()

    def overlays(self, model, builder):
        witness = self._witness
        controller = self._controller
        result = {}
        if (get_ident() == self._owner_thread and witness is not None
                and controller._Controller__progress_publication_epoch == witness.accepted.publication_epoch + 1
                and self._active_scan_current() and self._custody_matches(builder, (witness.file_id,))):
            result = _current_stop_peer(controller, model, builder, witness, allow_counterless_base=True)
        if not result:
            self._witness = None
        return result

    def _custody_matches(self, builder, file_ids):
        latest = self._scan[4]
        # Builder tree equality excludes inode evidence. Require its retained
        # membership to agree with the exact result that supplied this token.
        return all(file_id in latest and latest[file_id] == builder.active_staging_custody(file_id)
                   for file_id in file_ids)

    def invalidate(self):
        self._accepted = self._witness = None


def _mutable_render_inputs(root):
    """Validate a bounded render graph and collect its mutable identities."""
    seen = set()
    mutable = set()
    work = [(root, 0)]
    count = 0
    while work:
        value, depth = work.pop()
        count += 1
        if count > _GRAPH_LIMIT or depth > _GRAPH_DEPTH:
            raise ValueError("detached render input exceeds bounds")
        kind = type(value)
        if kind in (type(None), str, bytes, int, float, bool, datetime):
            continue
        key = id(value)
        if key in seen:
            continue
        seen.add(key)
        if kind is dict:
            mutable.add(key)
            if len(value) * 2 > _GRAPH_LIMIT - count - len(work):
                raise ValueError("detached render mapping exceeds bounds")
            work.extend((item, depth + 1) for pair in value.items() for item in pair)
        elif kind in (list, tuple):
            if len(value) > _GRAPH_LIMIT - count - len(work):
                raise ValueError("detached render sequence exceeds bounds")
            if kind is list:
                mutable.add(key)
            work.extend((item, depth + 1) for item in value)
        elif kind is SystemFile:
            mutable.add(key)
            work.extend((getattr(value, "_SystemFile" + slot if slot.startswith("__") else slot), depth + 1)
                        for slot in SystemFile.__slots__)
        else:
            raise TypeError("undocumented detached render input")
    return mutable


def _copy_local_sources(roots):
    live = _mutable_render_inputs(roots)
    captured = deepcopy(roots)
    if _mutable_render_inputs(captured) & live:
        raise ValueError("detached render retained a live object")
    return captured


def _render(renderer: ModelBuilder):
    return renderer, renderer.build_model()


def _run_render(future, renderer, *, source_layout=None):
    if not future.set_running_or_notify_cancel():
        return
    try:
        rendered = _render(renderer)
        if source_layout is not None and not retry_root_layout_is_disjoint(
                *source_layout, linux_mountinfo_roots()):
            rendered = None
    except BaseException as error:
        future.set_exception(error if isinstance(error, Exception) else RuntimeError("detached render failed"))
    else:
        future.set_result(rendered)


@dataclass(frozen=True)
class _LocalAddition:
    file: SystemFile
    file_id: str
    scanner_tokens: tuple
    path_generation: int
    lifecycle_epoch: int
    layout: tuple
    deadline: float
    future: Future


class OrdinaryLocalAdditionRender:
    """Keep one uncommitted reconciled Local addition while its private render runs."""

    def __init__(self):
        self.pending: _LocalAddition | None = None
        self._running: Future | None = None

    @staticmethod
    def _layout(controller, source):
        pairs = controller._Controller__path_pairs_by_id
        pair = pairs.get(source.path_pair_id)
        if pair is None or not pair.enabled or not 1 < len(pairs) <= 16:
            return None
        staging = controller._Controller__get_staging_path
        peers = tuple(path for key, peer in pairs.items() if peer.enabled and key != pair.id
                      for path in (staging(key), peer.local_path))
        return source.name, staging(pair.id), pair.local_path, peers

    @staticmethod
    def _scan_tokens(controller, pair, local_result=None):
        recorded = controller._Controller__scan_authority_tokens
        tokens = []
        for side in ("local", "remote"):
            scanner = getattr(controller, f"_Controller__{side}_scan_process")
            evidence = getattr(controller, f"_Controller__progressive_{side}_scan_state", None)
            if not isinstance(scanner, ScannerProcess) or evidence is None or evidence.has_pair_move_invalidations(pair):
                return None
            supplied = side == "local" and local_result is not None
            proof = fallback_side_scan_token(
                scanner, evidence, pair, side=side, supplied=supplied,
                result=local_result if supplied else None, recorded_tokens=recorded,
            )
            if proof is None:
                return None
            tokens.append(proof)
        return tuple(tokens)

    @staticmethod
    def _local_root_current(controller, source, tokens):
        evidence = controller._Controller__progressive_local_scan_state
        token, _ = tokens[0]
        return evidence.completed_pair_root(source.path_pair_id, source.name, token) is source

    def start(self, controller, model, builder, source, result, statuses):
        if (self.pending is not None or self._running is not None and not self._running.done()
                or not controller._Controller__startup_recovery_done
                or controller._Controller__path_pair_refresh_requested
                or model.has_pairless_roots() or not statuses
                or not all(isinstance(row, LftpJobStatus) and row.path_pair_id not in (None, source.path_pair_id)
                           for row in statuses)
                or not any(row.state is LftpJobStatus.State.RUNNING for row in statuses)
                or not builder.can_adopt_new_local_file(source)):
            return False
        pair = source.path_pair_id
        file_id = ModelFile.build_file_id(source.name, pair)
        if (model.has_root_file(file_id) or controller._Controller__path_pair_busy_file_ids_locked(pair)
                or controller._Controller__is_explicitly_stopped(source.name, pair)):
            return False
        tokens = self._scan_tokens(controller, pair, result)
        layout = self._layout(controller, source)
        if tokens is None or layout is None or not self._local_root_current(controller, source, tokens):
            return False
        try:
            renderer = builder.snapshot_new_local_file_renderer(source, _copy_local_sources)
            if renderer is None:
                return False
            future = Future()
            future.add_done_callback(lambda _: controller.wake_process())
            cut = _LocalAddition(
                source, file_id, tokens, controller._Controller__path_pair_refresh_generation,
                controller._Controller__transfer_lifecycle_epochs.get(file_id, 0), layout,
                monotonic() + _RENDER_DEADLINE, future,
            )
            Thread(target=_run_render, args=(future, renderer), kwargs={"source_layout": layout},
                   name="model-render", daemon=True).start()
        except (RuntimeError, ValueError, TypeError):
            return False
        self.pending = cut
        self._running = future
        return True

    def abandon(self, controller):
        cut = self.pending
        self.pending = None
        if cut is not None and isinstance(controller._Controller__local_scan_process, ScannerProcess):
            # A comparison-proven periodic no-op would otherwise compare to
            # the already consumed scanner input and lose this source change.
            controller._Controller__local_scan_process.prioritize_scan(
                cut.file.path_pair_id, require_successor=True,
            )

    def settle(self, controller, model, builder):
        """Return the committed pair, or leave all mutation on normal recovery."""
        cut = self.pending
        if cut is None:
            return None
        if (monotonic() >= cut.deadline or controller._Controller__path_pair_refresh_requested
                or controller._Controller__path_pair_refresh_generation != cut.path_generation):
            self.abandon(controller)
            return None
        if not cut.future.done():
            return None
        try:
            result = cut.future.result()
        except Exception:
            result = None
        if result is None:
            self.abandon(controller)
            return None
        renderer, rendered = result
        pair = cut.file.path_pair_id
        file_id = cut.file_id
        with controller._Controller__model_lock, ExitStack() as scans:
            for side in ("local", "remote"):
                scanner = getattr(controller, f"_Controller__{side}_scan_process")
                if not isinstance(scanner, ScannerProcess):
                    break
                lock = scanner.root_scan_admission_lock
                if not lock.acquire(blocking=False):
                    return None
                scans.callback(lock.release)
            else:
                current = (self._scan_tokens(controller, pair) == cut.scanner_tokens
                           and self._local_root_current(controller, cut.file, cut.scanner_tokens)
                           and controller._Controller__transfer_lifecycle_epochs.get(file_id, 0) == cut.lifecycle_epoch
                           and self._layout(controller, cut.file) == cut.layout and not model.has_root_file(file_id)
                           and not controller._Controller__is_explicitly_stopped(cut.file.name, pair)
                           and not controller._has_active_collision_comparison(cut.file.name, pair)
                           and builder.can_adopt_new_local_file(cut.file, model)
                           and renderer.new_local_render_matches(cut.file, rendered))
                if current:
                    protected = controller._partial_local_scan_protected_roots(pair)
                    if protected is None:
                        return None
                    if not protected:
                        plan = model.prepare_owner_additions(
                            rendered, frozenset({file_id}), model.downloaded_timestamp_overlay_generation,
                        )
                        commands = controller._prepare_owner_command_additions(rendered, model)
                        if plan is not None and commands is not None and model.owner_additions_current(plan):
                            builder.install_new_local_file(cut.file)
                            model.install_prevalidated_owner_additions(plan)
                            controller._install_owner_model_file_command_identities_locked(commands)
                            self.pending = None
                            scans.close()
                            model.dispatch_owner_additions(plan)
                            return pair
        self.abandon(controller)
        return None
