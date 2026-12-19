"""Controller-owned scheduling for bounded, disjoint structural rendering."""

from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass
import posixpath
from threading import Thread, get_ident
from time import monotonic, monotonic_ns

from model.transfer import TransferStatus
from model import ActiveProgressOverlay, Model, ModelError, ModelFile
from system import SystemFile

from .transfer_lifecycle import read_lifecycle_epochs
from .scan.authority_state import scan_read
from .command_completion import owns_completion_publication
from .lftp_status_intake import PositiveStatusRows
from .model_builder import ModelBuilder
from .scan.intake import fallback_side_scan_token
from .scan.scanner_process import ScannerProcess
from .storage_geometry import linux_mountinfo_roots, retry_root_layout_is_disjoint


_RENDER_DEADLINE = 8.0


def _run_render(future: Future[Model | None], renderer: ModelBuilder, *, source_layout: tuple):
    if not future.set_running_or_notify_cancel():
        return
    try:
        rendered = renderer.build_model()
        if not retry_root_layout_is_disjoint(*source_layout, linux_mountinfo_roots()):
            rendered = None
    except BaseException as error:
        future.set_exception(error if isinstance(error, Exception) else RuntimeError("detached render failed"))
    else:
        future.set_result(rendered)


@dataclass(frozen=True)
class _LocalAddition:
    file: SystemFile
    captured_file: SystemFile
    file_id: str
    scanner_tokens: tuple
    path_generation: int
    lifecycle_epoch: int
    layout: tuple
    deadline: float
    future: Future[Model | None]


class OrdinaryLocalAdditionRender:
    """Keep one uncommitted reconciled Local addition while its private render runs."""

    def __init__(self):
        self.pending: _LocalAddition | None = None
        self._running: Thread | None = None

    @staticmethod
    def _layout(controller, source):
        pairs = controller._Controller__path_pairs_by_id
        pair = pairs.get(source.path_pair_id)
        if pair is None or not pair.enabled or not 1 < len(pairs) <= 16:
            return None
        staging = controller._placement_paths.stage
        peers = tuple(path for key, peer in pairs.items() if peer.enabled and key != pair.id
                      for path in (staging(key), peer.local_path))
        return source.name, staging(pair.id), pair.local_path, peers

    @staticmethod
    def _scan_tokens(controller, pair, local_result=None):
        recorded = scan_read(controller, "tokens", "_Controller__scan_authority_tokens", {})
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
        if (self.pending is not None or self._running is not None and self._running.is_alive()
                or not controller._startup_recovery.complete
                or controller._path_pair_refresh.requested
                or model.has_pairless_roots() or not statuses
                or not all(isinstance(row, TransferStatus) and row.path_pair_id not in (None, source.path_pair_id)
                           for row in statuses)
                or not any(row.state is TransferStatus.State.RUNNING for row in statuses)):
            return False
        pair = source.path_pair_id
        file_id = ModelFile.build_file_id(source.name, pair)
        if (model.has_root_file(file_id) or controller.pair_activity.busy_ids(pair)
                or controller._Controller__is_explicitly_stopped(source.name, pair)):
            return False
        tokens = self._scan_tokens(controller, pair, result)
        layout = self._layout(controller, source)
        if tokens is None or layout is None or not self._local_root_current(controller, source, tokens):
            return False
        try:
            snapshot = builder.snapshot_new_local_file_renderer(source)
            if snapshot is None:
                return False
            renderer, captured_file = snapshot
            future = Future()
            future.add_done_callback(lambda _: controller.wake_process())
            cut = _LocalAddition(
                source, captured_file, file_id, tokens, controller._path_pair_refresh.generation,
                read_lifecycle_epochs(controller).get(file_id, 0), layout,
                monotonic() + _RENDER_DEADLINE, future,
            )
            worker = Thread(target=_run_render, args=(future, renderer), kwargs={"source_layout": layout},
                            name="model-render", daemon=True)
            worker.start()
        except (RuntimeError, ValueError, TypeError):
            return False
        self.pending = cut
        self._running = worker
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
        if (monotonic() >= cut.deadline or controller._path_pair_refresh.requested
                or controller._path_pair_refresh.generation != cut.path_generation):
            self.abandon(controller)
            return None
        if not cut.future.done():
            return None
        try:
            rendered = cut.future.result()
        except Exception:
            rendered = None
        if rendered is None:
            self.abandon(controller)
            return None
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
                           and read_lifecycle_epochs(controller).get(file_id, 0) == cut.lifecycle_epoch
                           and self._layout(controller, cut.file) == cut.layout and not model.has_root_file(file_id)
                           and not controller._Controller__is_explicitly_stopped(cut.file.name, pair)
                           and not controller._has_active_collision_comparison(cut.file.name, pair)
                           and builder.can_adopt_new_local_file(cut.file, model)
                           and builder.new_local_render_matches(cut.file, cut.captured_file, rendered))
                if current:
                    protected = controller._completion_custody().protected_roots(pair)
                    if protected is None:
                        return None
                    if not protected:
                        plan = model.prepare_owner_additions(
                            rendered, frozenset({file_id}), model.downloaded_timestamp_overlay_generation,
                        )
                        commands = controller.command_targets.additions(rendered, model)
                        if plan is not None and commands is not None and model.owner_additions_current(plan):
                            builder.install_new_local_file(cut.file)
                            model.install_prevalidated_owner_additions(plan)
                            controller.command_targets.install(commands)
                            self.pending = None
                            scans.close()
                            model.dispatch_owner_additions(plan)
                            return pair
        self.abandon(controller)
        return None
