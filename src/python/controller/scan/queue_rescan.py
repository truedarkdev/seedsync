"""Join scanner work and admit Queue against current scoped authority."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, replace
from enum import Enum, auto
import time
from typing import TYPE_CHECKING

from model import ModelFile

from .authority import PairId, ScanSide, ScanToken, generation_order, read_scan_token, scan_baseline, token_parts
from .intake import current_pair_scan_cohort
from .root_proof import Proof
from .scanner_process import ScannerProcess, force_scan_with_caller


def classify_rescan_ack(value: object, baseline: ScanToken) -> tuple[str, ScanToken | None]:
    """Use one receipt classification for both Queue readiness and its diagnostics."""
    token = read_scan_token(value, nonempty=False)
    if token is None:
        return ("missing" if value is None else "invalid"), None
    if token[0] != baseline[0]:
        return "run_mismatch", token
    return generation_order(token[1], baseline[1]), token


def read_rescan_baselines(generations: object) -> tuple[ScanToken | None, ScanToken | None]:
    return (read_scan_token(scan_baseline(generations, "local"), nonempty=False),
            read_scan_token(scan_baseline(generations, "remote"), nonempty=False))


def scoped_rescan_ack(tokens: dict, side: ScanSide, pair_id: PairId) -> object:
    by_pair = tokens.get(side)
    return by_pair.get(pair_id) if isinstance(by_pair, dict) else None


@dataclass(frozen=True, slots=True)
class RescanRefusal:
    reason: str
    side: ScanSide
    ack_state: str
    token: ScanToken | None


@dataclass(frozen=True, slots=True)
class ScopedRescanDecision:
    local: ScanToken | None
    remote: ScanToken | None
    refusal: RescanRefusal | None
    pair_refusal: RescanRefusal | None


def decide_scoped_rescan(
        baselines: tuple[ScanToken, ScanToken], receipts: tuple[object, object], *,
        selected_root: bool, remote_process: ScanToken | None = None,
) -> ScopedRescanDecision:
    """Classify one receipt set for both selected-root and ordinary pair readiness."""
    local_state, local = classify_rescan_ack(receipts[0], baselines[0])
    remote_state, remote = classify_rescan_ack(receipts[1], baselines[1])

    def refusal(side: ScanSide, state: str, token: ScanToken | None) -> RescanRefusal | None:
        if state == "newer":
            return None
        suffix = "_run_mismatch" if state == "run_mismatch" else "_ack_" + state
        return RescanRefusal(side + suffix, side, state, token)

    remote_refusal = refusal("remote", remote_state, remote)
    pair_refusal = refusal("local", local_state, local) or remote_refusal
    preferred_refusal = pair_refusal
    if selected_root:
        preferred_refusal = remote_refusal
        if (remote_process is None or remote_process[0] != baselines[1][0] or remote_process[1] < baselines[1][1]
                or token_parts(receipts[1])[0] != remote_process[0]):
            preferred_refusal = RescanRefusal("remote_process_mismatch", "remote", remote_state, remote)
    return ScopedRescanDecision(local if local_state == "newer" else None, remote if remote_state == "newer" else None,
                                preferred_refusal, pair_refusal)


def process_token(process: object) -> tuple[object, object]:
    return getattr(process, "session_token", None), getattr(process, "generation", None)


@dataclass(frozen=True)
class QueueRescanPlan:
    baselines: tuple[ScanToken, ScanToken]
    joined: dict[str, ScanToken]


class InitialScanWait(Enum):
    READY = auto()
    PENDING = auto()
    GRACE = auto()
    EXPIRED = auto()


def is_recoverable_initial_local_failure(reason: str | None) -> bool:
    return reason in ("initial_local_scan_recoverable_failed", "initial_local_scan_recoverable_unknown")


@dataclass(frozen=True)
class InitialScanHandoff:
    allow_local_root_proof: bool
    pair_fallback: bool = False
    selected_root: bool = False


if TYPE_CHECKING:
    from ..queue_retry import DeferredQueueIntent


def reserve_local_queue(
        process: ScannerProcess | None, current_root: Callable[[], bool],
        absent_root: Callable[..., ScanToken | None], reserve: Callable[[], bool],
) -> bool:
    """Revalidate selected-root evidence and reserve in a single scanner turn."""
    lock = getattr(process, "root_scan_admission_lock", None)
    if not callable(getattr(lock, "__enter__", None)):
        return False
    absence = absent_root(probe=True)
    with lock:
        if not current_root() and (absence is None or absence != absent_root(probe=False)):
            return False
        return reserve()


@dataclass(frozen=True)
class QueueScanEvidence:
    file: ModelFile | None
    pair_ready: bool
    remote_ready: bool
    current_root: Callable[..., Proof | None]
    fresh_root: Callable[[], bool] | None = None
    absent_candidate: Callable[[], bool] | None = None
    local_directory: ScanToken | None = None


@dataclass(frozen=True)
class QueueScanBlocked:
    reason: str
    refusal: RescanRefusal | None = None
    proof: str = "not_checked"
    pair_ready: bool | None = None
    wait: InitialScanWait = InitialScanWait.PENDING


@dataclass(frozen=True)
class QueueScanFailed:
    reason: str
    retry: bool


@dataclass(frozen=True)
class ScopedQueueScan:
    pair_id: PairId
    local: ScannerProcess
    remote: ScannerProcess
    tokens: object

    def plan(self, *, join: bool) -> QueueRescanPlan | None:
        joined: dict[str, ScanToken] = {}
        baselines = []
        tokens = self.tokens if isinstance(self.tokens, dict) else {}
        for side, process in (("local", self.local), ("remote", self.remote)):
            if join and isinstance(self.pair_id, str) and isinstance(process, ScannerProcess):
                targeted = process.current_targeted_scan_token(self.pair_id)
                if targeted is not None:
                    joined[side] = targeted
                    baselines.append((targeted[0], targeted[1] - 1))
                    continue
            if side == "local":
                observe = getattr(process, "root_scan_authority_snapshot", None)
                snapshot = observe(self.pair_id) if callable(observe) else None
                if not isinstance(snapshot, tuple) or len(snapshot) != 3:
                    return None
                current = read_scan_token(snapshot[:2])
            else:
                current = read_scan_token(process_token(process))
            if current is None:
                return None
            prior = read_scan_token(scoped_rescan_ack(tokens, side, self.pair_id), nonempty=False)
            baselines.append((current[0], max(current[1], prior[1])) if prior is not None and prior[0] == current[0]
                             else current)
        return QueueRescanPlan((baselines[0], baselines[1]), joined)

    def allow_handoff(self, refusal: RescanRefusal | None) -> None:
        """Defer only a periodic reader that already superseded its own result."""
        if (self.pair_id is None or refusal is None or refusal.token is None
                or refusal.reason != f"{refusal.side}_joined_scan_not_current"):
            return
        scanner = self.local if refusal.side == "local" else self.remote
        scanner.allow_completion(self.pair_id)

    def request(self, plan: QueueRescanPlan, *, first: str | None = None) -> None:
        if self.pair_id is None:
            force_scan_with_caller(self.local, None, caller="queue_rescan")
            self.remote.force_scan(None)
            return
        for side, process in (("local", self.local), ("remote", self.remote)):
            if side not in plan.joined:
                if side == "local" and first and isinstance(process, ScannerProcess):
                    if process.prioritize_directory(self.pair_id, first) is True:
                        continue
                process.prioritize_scan(self.pair_id, require_successor=True)

    def handoff(
        self, intent: DeferredQueueIntent, evidence: QueueScanEvidence, *,
        initial_timeout: float | None = None, reserve: Callable[[], bool] | None = None,
    ) -> InitialScanHandoff | QueueScanBlocked | QueueScanFailed:
        """Decide readiness and initial retry progression before returning effects to the caller."""
        file, joined = evidence.file, intent.joined_rescan_tokens
        if (intent.path_pair_id != self.pair_id or (file is not None and
                (file.file_id != intent.file_id or file.path_pair_id != self.pair_id)) or
                (file is None and (joined or reserve is not None))):
            result = QueueScanBlocked("joined_file_identity_unproven", pair_ready=evidence.pair_ready)
        elif reserve is not None and not (joined or intent.tracks_waiter_deadlines):
            result = QueueScanBlocked("joined_scan_reservation_unavailable")
        else:
            selected = False
            read_fresh = evidence.fresh_root
            if initial_timeout is not None:
                failure = intent.initial_rescan_failure(process_token(self.local), process_token(self.remote))
                local, _ = read_rescan_baselines(intent.rescan_generations)
                visited = (read_fresh is not None and local is not None and evidence.local_directory is not None
                           and classify_rescan_ack(evidence.local_directory, local)[0] == "newer")
                if failure is not None:
                    recoverable = is_recoverable_initial_local_failure(failure)
                    if recoverable and visited and not evidence.remote_ready:
                        # Keep waiting on the original Remote successor. The joint
                        # proof cannot be read yet, even though Local finished.
                        read_fresh = None
                    else:
                        selected = recoverable and read_fresh is not None and read_fresh()
                        if not selected:
                            return QueueScanFailed(failure, intent.retry_failed_joined_scan(failure, initial_timeout))
                elif not visited and (evidence.absent_candidate is None or not evidence.absent_candidate()):
                    read_fresh = None
            fallback = initial_timeout is not None and read_fresh is not None and not joined and reserve is None
            result = self._handoff(intent, evidence, read_fresh, selected, fallback, reserve)
        if initial_timeout is None:
            return result
        handoff = result if isinstance(result, InitialScanHandoff) else None
        turn = intent.initial_rescan_turn(handoff, initial_timeout)
        if isinstance(turn, InitialScanHandoff):
            return turn
        return replace(result, wait=turn) if isinstance(result, QueueScanBlocked) else QueueScanBlocked("pair_unreconciled", wait=turn)

    def _handoff(
        self, intent: DeferredQueueIntent, evidence: QueueScanEvidence, fresh_root: Callable[[], bool] | None,
        selected: bool, fallback: bool, reserve: Callable[[], bool] | None,
    ) -> InitialScanHandoff | QueueScanBlocked:
        if not intent.rescan_requested:
            return QueueScanBlocked("not_requested")
        local, remote = read_rescan_baselines(intent.rescan_generations)
        if local is None or remote is None:
            return QueueScanBlocked("fence_unknown")
        if not isinstance(self.tokens, dict):
            return QueueScanBlocked("token_store_unknown")
        if fresh_root is not None and not selected:
            selected = fresh_root()
        proof = "not_checked" if fallback or fresh_root is None else "fresh" if selected else "rejected"
        receipts = (scoped_rescan_ack(self.tokens, "local", self.pair_id),
                    scoped_rescan_ack(self.tokens, "remote", self.pair_id))
        process = read_scan_token(process_token(self.remote)) if selected else None
        decision = decide_scoped_rescan((local, remote), receipts, selected_root=selected, remote_process=process)
        refusal = decision.pair_refusal if fallback else decision.refusal
        if decision.refusal is not None:
            if refusal is not None:
                return QueueScanBlocked(refusal.reason, refusal, proof)
            if evidence.pair_ready:
                return InitialScanHandoff(False, pair_fallback=True)
            return QueueScanBlocked("pair_unreconciled", proof=proof, pair_ready=False)
        if not evidence.pair_ready and not (selected and evidence.remote_ready):
            if fallback and decision.pair_refusal is not None:
                return QueueScanBlocked(decision.pair_refusal.reason, decision.pair_refusal, proof)
            return QueueScanBlocked("pair_unreconciled", proof=proof, pair_ready=False)
        if intent.joined_rescan_tokens or reserve is not None:
            file = evidence.file
            with ExitStack() as locks:
                # Take Local then Remote in one short, nonblocking admission turn.
                for side, process in (("local", self.local), ("remote", self.remote)):
                    if not isinstance(process, ScannerProcess) or not process.root_scan_admission_lock.acquire(blocking=False):
                        return QueueScanBlocked(side + "_joined_scan_not_current", proof=proof)
                    locks.callback(process.root_scan_admission_lock.release)
                root = None
                for side, process, token in (("local", self.local, decision.local), ("remote", self.remote, decision.remote)):
                    if side == "local" and selected:
                        root = evidence.current_root(file)
                        if root is not None and root[1] == local[0] and root[2] > local[1]:
                            continue
                        root = None
                        if not evidence.pair_ready:
                            return QueueScanBlocked("pair_unreconciled", proof=proof, pair_ready=False)
                    if current_pair_scan_cohort(process, self.pair_id, token) is None:
                        refusal = RescanRefusal(side + "_joined_scan_not_current", side,
                                                "newer" if token is not None else "missing", token)
                        return QueueScanBlocked(refusal.reason, refusal, proof)
                if "local" in intent.joined_rescan_tokens and file.local_present:
                    root = root if root is not None else evidence.current_root(file, allow_reconciled=True)
                    # A partially readable pair has no whole-pair receipt. Recheck
                    # the selected directory's exact receipt under both scan locks.
                    if root is None or (root[1:] != receipts[0] and not (
                            selected and root[1:] == evidence.local_directory)):
                        return QueueScanBlocked("joined_local_root_unproven", proof=proof, pair_ready=True)
                if reserve is not None:
                    deadline = intent.joined_waiter_deadline
                    if deadline is not None and time.monotonic() >= deadline:
                        return QueueScanBlocked("initial_scan_waiter_elapsed")
                    if not reserve():
                        return QueueScanBlocked("queue_dispatch_owner_changed")
        return InitialScanHandoff(fresh_root is not None, selected_root=selected)
