"""Paired scanner dispatch for operator and browser requests."""

from __future__ import annotations

import os
from collections.abc import Collection
from contextlib import suppress

from .scanner_process import bind_force_scan, force_scan_with_caller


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
