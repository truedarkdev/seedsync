"""Controller-owned scheduling for bounded, disjoint structural rendering."""

from collections import deque
from concurrent.futures import Future
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
import posixpath
from threading import Thread, get_ident
from time import monotonic, monotonic_ns

from common.performance_diagnostics import (
    MODEL_BUILDER_INVALIDATION_ACTIVE_FILES, MODEL_BUILDER_INVALIDATION_EXPLICIT,
    MODEL_BUILDER_INVALIDATION_LFTP_STATUSES,
)
from lftp import LftpJobStatus
from model import ActiveProgressOverlay, Model, ModelDiff, ModelError, ModelFile
from system import SystemFile

from .controller_persist import ControllerPersist
from .model_builder import ModelBuilder, _FALLBACK_COVERAGE_PENDING
from .scan.intake import fallback_side_scan_token
from .scan.scanner_process import ScannerProcess
from .storage_geometry import linux_mountinfo_roots, retry_root_layout_is_disjoint


_GRAPH_LIMIT = 4096
_GRAPH_DEPTH = 32
_RENDER_DEADLINE = 8.0
_HISTORY_KEYS_PER_UPDATE = 128


@dataclass(frozen=True)
class PreparedRenderReturn:
    model_state: object
    builder_state: object
    command_identities: tuple
    additions: tuple[ModelDiff, ...]
    selected: frozenset[str]
    source_pair: str
    scanner_tokens: tuple
    deferred_scan_metadata: tuple[int, ...]


@dataclass(frozen=True)
class _SourceCut:
    tokens: tuple
    retained: tuple[int, ...]
    metadata: tuple[int, ...]
    selected: frozenset[str]
    shape: tuple
    standing: bool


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


def _peer_shape(model, owners):
    """Exclude changing byte counters while retaining each peer's visible lifecycle and topology."""
    work = [(None, model.get_file(key)) for key in sorted(owners)]
    shape = []
    while work:
        parent, node = work.pop()
        if len(shape) + len(work) + node.child_count >= 64:
            return None
        shape.append((parent, node.file_id, node.remote_size, node.state, node.is_dir,
                      node.explicitly_stopped, node.final_move_pending, node.complete_local_coverage))
        work.extend((node.file_id, child) for child in node.iter_children())
    return tuple(shape)


class _RetainedMarkerWitness:
    """Incrementally prove standing history against one exact live shape."""

    def __init__(self, model: Model, inputs):
        self.model = model
        self.generation = model.structure_generation
        self.inputs = inputs
        terminal, timestamps = inputs
        # Borrow the Builder's replaced-on-write copies. The cursor holds no
        # additional set of history keys and never owns mutable persist data.
        self.cursor = ((key, group < len(terminal))
                       for group, markers in enumerate((*terminal, timestamps)) for key in markers)
        self.unsettled_recency = set()
        self.complete = False
        self.rejected = False

    def same_inputs(self, model: Model, builder: ModelBuilder) -> bool:
        return (model is self.model and model.structure_generation == self.generation
                and self.inputs == builder.retained_marker_inputs())

    def matches_persisted_history(self, persist: ControllerPersist) -> bool:
        terminal, timestamps = self.inputs
        return (terminal == (persist.downloaded_file_names, persist.extracted_file_names,
                             persist.final_move_succeeded_file_names)
                and timestamps == persist.downloaded_timestamps)

    def advance(self) -> None:
        if self.complete or self.rejected:
            return
        for _ in range(_HISTORY_KEYS_PER_UPDATE):
            entry = next(self.cursor, None)
            if entry is None:
                self.complete = True
                return
            key, terminal = entry
            if not self.model.has_root_file(key):
                # Missing or descendant-only markers need ordinary settlement.
                self.rejected = True
                return
            row = self.model.get_file(key)
            if (row.file_id != key or row.path_pair_id is None or row.final_move_pending
                    or row.explicitly_stopped or row.state in (ModelFile.State.QUEUED, ModelFile.State.DELETED)):
                self.rejected = True
                return
            if row.state is ModelFile.State.DOWNLOADING:
                if terminal or not row.is_stoppable or len(self.unsettled_recency) >= 2:
                    self.rejected = True
                    return
                self.unsettled_recency.add(key)
            elif row.is_stoppable:
                self.rejected = True
                return

    def live_recency_current(self, model: Model, statuses) -> bool:
        if model is not self.model or model.structure_generation != self.generation or not self.complete:
            return False
        if not self.unsettled_recency:
            return True
        if len(statuses) > 64:
            return False
        by_id = {row.file_id: row for row in statuses}
        if len(by_id) != len(statuses):
            return False
        for file_id in self.unsettled_recency:
            row = by_id.get(file_id)
            if (row is None or row.state is not LftpJobStatus.State.RUNNING or row.id < 0
                    or self.model.published_file_job_identity(file_id) != (row.id, row.type.value)):
                return False
        return True


class DetachedRender:
    """One bounded job, admitted and adopted exclusively by the Controller owner."""

    def __init__(self, controller):
        self._controller = controller
        self._owner_thread = get_ident()
        self._events = deque(maxlen=_FALLBACK_COVERAGE_PENDING)
        self._accepted_statuses = None
        self._retired_token_floor = 0
        self.source_pair = None
        self.defer_source_phase = False
        self.future = None
        self.tokens = None
        self.journal_witness = None
        self.result = None
        self.terminal = None
        self.deferred_scan_metadata = ()
        self._original = None
        self._selected = frozenset()
        self._shape = None
        self._peer_shape_at_cut = None
        self._jobs = None
        self._effects_at_cut = None
        self._deadline = 0.0
        self._history = None
        self._stop_peer = None
        self._controller._Controller__model_builder.set_active_file_event_sink(self._events.append)

    def refresh_retained_history(self, model, builder, persist, statuses) -> bool:
        """Warm bounded owner evidence, retaining the original cut while held."""
        if not (isinstance(model, Model) and isinstance(builder, ModelBuilder)
                and isinstance(persist, ControllerPersist)):
            return False
        if self.in_use:
            return self.retained_history_current(model, builder, persist, statuses)
        history = self._history
        if history is None or not history.same_inputs(model, builder):
            history = self._history = _RetainedMarkerWitness(model, builder.retained_marker_inputs())
        if not history.matches_persisted_history(persist):
            return False
        history.advance()
        return history.live_recency_current(model, statuses)

    def retained_history_current(self, model, builder, persist, statuses) -> bool:
        """Recheck the warmed history, which cannot be replaced while held."""
        history = self._history
        return (history is not None and history.same_inputs(model, builder)
                and history.matches_persisted_history(persist) and history.live_recency_current(model, statuses))

    def accept_status_snapshot(self, rows):
        """Bind the existing healthy status acceptance, independently of diagnostics."""
        c = self._controller
        if get_ident() == self._owner_thread and rows is c._Controller__last_lftp_statuses:
            self._accepted_statuses = _AcceptedStatuses(
                rows, c._Controller__progress_publication_epoch, monotonic_ns(),
            )

    def current_status_snapshot(self):
        c = self._controller
        status = self._accepted_statuses
        if (status is not None and status.rows is c._Controller__last_lftp_statuses
                and status.publication_epoch == c._Controller__progress_publication_epoch
                and 0 <= monotonic_ns() - status.accepted_ns < c._Controller__lftp_status_cache_max_age_seconds * 1e9):
            return status
        return None

    def prepare_stop_peer(self, model, builder, stopped_id):
        """Carry a disjoint admitted peer across a Stop of the other job, for display only."""
        self._stop_peer = None
        accepted = self.current_status_snapshot()
        if (get_ident() != self._owner_thread or not self.in_use or accepted is None
                or not 0 <= monotonic_ns() - accepted.accepted_ns < 1_000_000_000
                or not self._jobs or stopped_id not in self._jobs
                or len(self._jobs) != 2 or len(accepted.rows) != 2):
            return set()
        self._stop_peer = _prepare_stop_peer(
            self._controller, model, builder, stopped_id, accepted, self._jobs,
        )
        return {self._stop_peer.file_id} if self._stop_peer is not None else set()

    def stop_peer_overlays(self, model, builder):
        overlay = _current_stop_peer(self._controller, model, builder, self._stop_peer)
        if not overlay:
            self._stop_peer = None
        return overlay

    @property
    def in_use(self):
        return self.future is not None and self.terminal is None

    @property
    def can_start(self):
        return self.future is None and self.terminal is None

    def select_source_pair(self, pair):
        """Only authenticated progressive input selects a fresh candidate."""
        if get_ident() != self._owner_thread or self.in_use or self.deferred_scan_metadata:
            return
        if self.terminal is not None:
            if self.future is not None and not self.future.done():
                return
            self.future = self.tokens = self.result = self.terminal = None
            self.defer_source_phase = False
            self.journal_witness = self._original = self._shape = self._jobs = self._effects_at_cut = None
            self._selected = frozenset()
            self._peer_shape_at_cut = None
        self.source_pair = pair if isinstance(pair, str) else None

    def _active_jobs(self, model, statuses):
        if len(statuses) != 2:
            return None
        jobs = {}
        c = self._controller
        for status in statuses:
            key = status.file_id
            if (key in jobs or status.state is not LftpJobStatus.State.RUNNING or status.id < 0
                    or status.total_transfer_state.size_local is None):
                return None
            row = model.get_file(key)
            job = status.id, status.type.value
            if (model.published_file_job_identity(key) != job or row.parent is not None
                    or row.path_pair_id in (None, self.source_pair) or row.final_move_pending
                    or c._Controller__is_explicitly_stopped(row.full_path, row.path_pair_id)):
                return None
            jobs[key] = job
        if len({model.get_file(key).path_pair_id for key in jobs}) != 2:
            return None
        return jobs

    def _effects(self):
        c = self._controller
        epochs = c._Controller__transfer_lifecycle_epochs
        return (c._Controller__command_flow_sequence, c._Controller__progress_publication_epoch,
                c._Controller__collision_compare_epoch, c._Controller__path_pair_refresh_generation,
                tuple((key, epochs.get(key, 0)) for key in sorted(self._jobs.keys() | self._selected)))

    def _source(self, model, builder, jobs, *, allow_standing=True):
        c = self._controller
        pending = builder.pending_invalidation_events_for_detached_render()
        if pending is None or model.has_pairless_roots():
            return None
        proofs = {record.token: record for record in self._events}
        tokens, retained, metadata = [], [], []
        for token, (reason, scope) in pending:
            if reason == MODEL_BUILDER_INVALIDATION_EXPLICIT and scope is None:
                proof = builder.fallback_source_coverage(token)
                if (proof is None or proof.authority is None or proof.unscoped_reason is not None
                        or proof.path_pair_id != self.source_pair or not proof.affected_file_ids
                        or any(model.has_root_file(key) for key in proof.affected_file_ids)):
                    return None
                tokens.append((token, proof))
            elif reason == MODEL_BUILDER_INVALIDATION_LFTP_STATUSES and scope and scope <= jobs.keys():
                retained.append(token)
            elif reason == MODEL_BUILDER_INVALIDATION_ACTIVE_FILES and scope and scope <= jobs.keys():
                record = proofs.get(token)
                if (record is None or record.status_epoch != c._Controller__progress_publication_epoch
                        or record.jobs != tuple((key, jobs[key]) for key in sorted(scope))):
                    return None
                retained.append(token)
                if record.reconcile_timestamps:
                    metadata.append(token)
            else:
                return None
        if not 1 <= len(tokens) <= 2 or not retained:
            return None
        first, original = tokens[0]
        if first <= self._retired_token_floor or self._original is not None and self._original != tokens[0]:
            return None
        current = tokens[-1][1]
        if (len(tokens) == 2 and (first not in (current.pending_before or ()) or
                current.affected_file_ids != original.affected_file_ids or
                current.after_sources != original.after_sources or
                current.unknown_local_after != original.unknown_local_after or
                tuple((p, n, after) for p, n, _, after in current.alias_members) !=
                tuple((p, n, after) for p, n, _, after in original.alias_members))):
            return None
        authority = current.authority
        if (id(model), model.structure_generation, c._Controller__path_pair_refresh_generation) != (
                authority.model_identity, authority.model_generation, authority.path_generation):
            return None
        standing = False
        for side in ("local", "remote"):
            proof = getattr(authority, side)
            scanner = getattr(c, "_Controller__" + side + "_scan_process")
            scope = scanner.root_scan_authority_snapshot(self.source_pair)
            recorded = c._Controller__scan_authority_tokens[side].get(self.source_pair)
            if (proof is None or scope is None or proof.token != recorded or proof.session_token != scope[0] or
                    proof.generation > scope[1]):
                return None
            if proof.generation < scope[2]:
                if (side != "remote" or not allow_standing or not proof.is_standing
                        or proof.admission_floor != scope[2]):
                    return None
                standing = True
        selected = original.affected_file_ids
        shape = builder.owner_source_shape(self.source_pair, selected)
        if shape is None or self._shape is not None and self._shape != shape:
            return None
        return _SourceCut(tuple(tokens), tuple(retained), tuple(metadata), selected, shape, standing)

    @staticmethod
    def _token_ids(cut):
        return cut.tokens[0][0], cut.tokens[1][0] if len(cut.tokens) == 2 else None

    def admit(self, model, builder, statuses, journal_witness):
        if (not self.can_start or self.source_pair is None or get_ident() != self._owner_thread
                or not self.retained_history_current(
                    model, builder, self._controller._Controller__persist, statuses)):
            return False
        try:
            jobs = self._active_jobs(model, statuses)
            cut = None if jobs is None else self._source(model, builder, jobs)
            if cut is None:
                return False
            peer_shape = _peer_shape(model, jobs)
            renderer = builder.snapshot_detached_local_renderer(self.source_pair, cut.selected, _copy_local_sources)
            if peer_shape is None or renderer is None:
                return False
            self._peer_shape_at_cut = peer_shape
            self.tokens = self._token_ids(cut)
            self._original = cut.tokens[0]
            self._jobs, self._selected, self._shape = jobs, cut.selected, cut.shape
            self._effects_at_cut = self._effects()
            self.journal_witness = journal_witness
            future = Future()
            # The worker owns only detached memory. Stopping the service can
            # retire its result without waiting for a stuck render to return.
            Thread(target=_run_render, args=(future, renderer), name="model-render", daemon=True).start()
            self.future = future
            self._deadline = monotonic() + _RENDER_DEADLINE
            return True
        except (AttributeError, ModelError, RuntimeError, TypeError, ValueError):
            self.abandon("admission_failed")
            return False

    def observe(self, model, builder, scope_current, rows, status_source):
        if monotonic() >= self._deadline:
            self.abandon("deadline_expired")
            return "ordinary"
        if (get_ident() != self._owner_thread or not scope_current or
                status_source not in {"fresh_healthy", "cached_inflight", "cached_retry", "inflight_empty", "cached_idle"}):
            self.abandon("authority_unavailable")
            return "ordinary"
        try:
            jobs = self._jobs
            if self._effects() != self._effects_at_cut or rows and self._active_jobs(model, rows) != jobs:
                self.abandon("owner_changed")
                return "ordinary"
            cut = self._source(model, builder, jobs)
            if cut is None:
                self.abandon("source_changed")
                return "ordinary"
            instant = self._token_ids(cut)
            if instant != self.tokens:
                if cut.standing or self.tokens[1] is not None or instant[0] != self.tokens[0] or instant[1] is None:
                    self.abandon("source_successor_unavailable")
                    return "ordinary"
                self.tokens = instant
            if not self.future.done():
                return "waiting"
            if self.result is None:
                self.result = self.future.result()
            return "ready"
        except Exception:
            self.abandon("render_failed")
            return "ordinary"

    def prepare_return(self, model, builder, statuses):
        if not self.in_use or self.result is None or get_ident() != self._owner_thread:
            return None
        jobs = self._active_jobs(model, statuses)
        cut = self._source(model, builder, jobs, allow_standing=False) if jobs == self._jobs else None
        if cut is None:
            return None
        renderer, rendered = self.result
        live_peers = _peer_shape(model, jobs)
        if live_peers != self._peer_shape_at_cut:
            return None
        if any(model.published_file(row.file_id).transferred_size != row.total_transfer_state.size_local
               for row in statuses):
            return None
        covered = tuple(token for token, _ in cut.tokens)
        bplan = builder.prepare_global_source_subset(renderer, rendered, self.source_pair, cut.selected,
                                                     covered, cut.retained)
        mplan = model.prepare_owner_additions(rendered, cut.selected, model.downloaded_timestamp_overlay_generation)
        if bplan is None or mplan is None:
            return None
        commands = self._controller._prepare_owner_command_additions(rendered, model)
        additions = tuple(ModelDiff(ModelDiff.Change.ADDED, None, root) for root, *_ in mplan.notifications)
        if commands is None:
            return None
        authority = cut.tokens[-1][1].authority
        scanner_tokens = tuple((side, getattr(authority, side).token) for side in ("local", "remote"))
        return PreparedRenderReturn(mplan, bplan, commands, additions, cut.selected, self.source_pair,
                                    scanner_tokens, cut.metadata)

    def abandon(self, reason):
        if self.terminal is None:
            self.terminal = reason
            if self.tokens is not None:
                self._retired_token_floor = max(self._retired_token_floor, *(token for token in self.tokens if token))
            if self.future is not None:
                self.future.cancel()

    def finish(self, committed):
        self.abandon("committed" if committed else "return_rejected")

    def close(self):
        self.abandon("closed")
        self._controller._Controller__model_builder.set_active_file_event_sink(None)
