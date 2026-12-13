"""Join scanner work and admit Queue against current scoped authority."""

from collections.abc import Callable, Collection
from contextlib import ExitStack
from dataclasses import dataclass
from enum import Enum, auto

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


class QueueScanReady(Enum):
    PAIR = auto()
    SELECTED_ROOT = auto()
    PAIR_FALLBACK = auto()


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

    def request(self, plan: QueueRescanPlan) -> None:
        if self.pair_id is None:
            force_scan_with_caller(self.local, None, caller="queue_rescan")
            self.remote.force_scan(None)
            return
        for side, process in (("local", self.local), ("remote", self.remote)):
            if side not in plan.joined:
                process.prioritize_scan(self.pair_id, require_successor=True)

    def handoff(
        self, file_id: str, file: ModelFile | None, *, requested: bool, baselines: object,
        joined: Collection[str], fresh_root: Callable[[ModelFile | None], tuple[ModelFile | None, bool]] | None,
        current_root: Callable[..., Proof | None], pair_reconciled: Callable[[PairId], bool], remote_reconciled: object,
        allow_pair_fallback: bool = False, reserve: Callable[[], None] | None = None,
        diagnostic: dict[str, object] | None = None,
    ) -> QueueScanReady | None:
        proof_state = "not_checked"

        def report(**fields: object) -> None:
            if isinstance(diagnostic, dict):
                try:
                    diagnostic.update(fields)
                except Exception:
                    pass

        def reject(reason: str, refusal: RescanRefusal | None = None, **fields: object) -> None:
            if refusal is not None:
                fields[refusal.side + "_ack_state"] = refusal.ack_state
                fields[refusal.side + "_ack_generation"] = refusal.token[1] if refusal.token is not None else None
            report(reason=reason, proof="not_checked" if allow_pair_fallback else proof_state, **fields)

        if not requested:
            return reject("not_requested")
        local, remote = read_rescan_baselines(baselines)
        if local is None or remote is None:
            return reject("fence_unknown")
        report(fence_known=True, local_base=local[1], remote_base=remote[1])
        if not isinstance(self.tokens, dict):
            return reject("token_store_unknown")
        selected = False
        if fresh_root is not None:
            file, selected = fresh_root(file)
            if isinstance(file, ModelFile):
                proof_state = "fresh" if selected else "rejected"
        receipts = (scoped_rescan_ack(self.tokens, "local", self.pair_id),
                    scoped_rescan_ack(self.tokens, "remote", self.pair_id))
        remote_process = read_scan_token(process_token(self.remote)) if selected else None
        decision = decide_scoped_rescan((local, remote), receipts, selected_root=selected, remote_process=remote_process)
        refusal = decision.pair_refusal if allow_pair_fallback else decision.refusal
        if decision.refusal is not None and refusal is not None:
            return reject(refusal.reason, refusal)
        try:
            pair_ready = pair_reconciled(self.pair_id)
        except Exception:
            pair_ready = False
        if decision.refusal is not None:
            if pair_ready:
                return QueueScanReady.PAIR_FALLBACK
            return reject("pair_unreconciled", pair_ready=False)
        if not pair_ready and (not selected or not isinstance(remote_reconciled, set) or self.pair_id not in remote_reconciled):
            if allow_pair_fallback and decision.pair_refusal is not None:
                return reject(decision.pair_refusal.reason, decision.pair_refusal)
            return reject("pair_unreconciled", pair_ready=False)
        if joined:
            if not isinstance(file, ModelFile) or file.file_id != file_id or file.path_pair_id != self.pair_id:
                return reject("joined_file_identity_unproven", pair_ready=True)
            with ExitStack() as locks:
                # Take Local then Remote in one short, nonblocking admission turn.
                for side, process in (("local", self.local), ("remote", self.remote)):
                    if not isinstance(process, ScannerProcess) or not process.root_scan_admission_lock.acquire(blocking=False):
                        return reject(side + "_joined_scan_not_current")
                    locks.callback(process.root_scan_admission_lock.release)
                root = None
                for side, process, token in (("local", self.local, decision.local), ("remote", self.remote, decision.remote)):
                    if side == "local" and selected:
                        root = current_root(file)
                        if root is not None and root[1] == local[0] and root[2] > local[1]:
                            continue
                        root = None
                        if not pair_ready:
                            return reject("pair_unreconciled", pair_ready=False)
                    if current_pair_scan_cohort(process, self.pair_id, token) is None:
                        refusal = RescanRefusal(side + "_joined_scan_not_current", side,
                                                "newer" if token is not None else "missing", token)
                        return reject(refusal.reason, refusal)
                if "local" in joined and file.local_present:
                    root = root if root is not None else current_root(file, allow_reconciled=True)
                    if root is None or root[1:] != receipts[0]:
                        return reject("joined_local_root_unproven", pair_ready=True)
                if reserve is not None:
                    reserve()
        elif reserve is not None:
            return reject("joined_scan_reservation_unavailable")
        return QueueScanReady.SELECTED_ROOT if selected else QueueScanReady.PAIR
