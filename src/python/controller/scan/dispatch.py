"""Scanner dispatch for transfer retirement, operator and browser requests."""

from __future__ import annotations

import os
from collections.abc import Collection
from contextlib import suppress
from typing import TYPE_CHECKING

from .scanner_process import ScannerProcess, bind_force_scan, force_scan_with_caller


if TYPE_CHECKING:
    from .progressive import _ProgressiveScanAccumulator


def prefer_moved_root(local: object, pair: str, root: str,
                      scans: _ProgressiveScanAccumulator, root_token: int | None) -> None:
    """Prioritize the next visit and flag a committed move for the current placement scan."""
    if type(local) is ScannerProcess:
        # A scheduling hint must never invalidate a successful publication.
        with suppress(Exception):
            local.prefer_roots(pair, frozenset((root,)))
            if root_token is not None and scans.session_token:
                move = scans.committed_root_move(pair, root, root_token)
                if move is not None:
                    local.committed_move(pair, root, scans.session_token, move[0])


def scan_retired_roots(local: object, retired: Collection[tuple[str, str | None, str | None]]) -> None:
    """Refresh each affected pair, visiting just-finished roots first."""
    by_pair: dict[str | None, list[str]] = {}
    for path, pair, _ in retired:
        by_pair.setdefault(pair, []).append(path.partition("/")[0])
    if None in by_pair:
        # A legacy, unscoped request always retains full scan coverage.
        targets = [None]
    else:
        targets = sorted(pair for pair in by_pair if pair is not None)
    for pair in targets:
        if type(local) is ScannerProcess:
            roots = tuple(dict.fromkeys(by_pair[pair]))
            if pair and local.prioritize_roots(pair, roots, caller="transfer-retirement"):
                continue
            local.force_scan(pair, caller="transfer_retirement", first=roots)
        elif pair is None:
            force_scan_with_caller(local, caller="transfer_retirement")
        else:
            force_scan_with_caller(local, pair, caller="transfer_retirement")


def _generation(scanner: object) -> int | None:
    with suppress(Exception):
        value = getattr(scanner, "generation", None)
        if type(value) is int and 0 <= value <= 2_147_483_647:
            return value
    return None


def _result(reason: str, dispatch: str = "none", local=None, remote=None) -> dict[str, object]:
    return {
        "schema": "full_scan.v1", "operation": "full_scan", "reason": reason, "dispatch": dispatch,
        "accepted": dispatch == "both", "rejected": dispatch != "both",
        "local_generation": _generation(local), "remote_generation": _generation(remote),
    }


def request_full_scan(local, remote) -> dict[str, object]:
    """Bind both sides before dispatching either. Acceptance never implies completion."""
    if os.environ.get("INCOMING_RECOVERY_EXPERIMENTAL_AUTHORITY_TIMEOUT_SECS") != "600":
        return _result("debug_gate_off")
    try:
        start_local = bind_force_scan(local, caller="debug_full_scan")
        start_remote = remote.force_scan
        if not callable(start_remote):
            return _result("scanner_unavailable")
    except Exception:
        return _result("scanner_unavailable")

    sent = []
    for side, start in (("local", start_local), ("remote", start_remote)):
        with suppress(Exception):
            start(None)
            sent.append(side)
    if len(sent) == 2:
        return _result("enqueued", "both", local, remote)
    if sent:
        return _result("partial_dispatch", sent[0], local, remote)
    return _result("dispatch_failed", "none", local, remote)


def prioritize_pair(pair: str, configured: Collection[str], local, remote) -> None:
    if not isinstance(pair, str) or not pair or (configured and pair not in configured):
        return
    for scanner in (local, remote):
        if scanner is None:
            continue
        prioritize = getattr(scanner, "prioritize_scan", None)
        if callable(prioritize):
            prioritize(pair)
        elif scanner is local:
            force_scan_with_caller(scanner, pair, caller="priority_fallback")
        else:
            scanner.force_scan(pair)
