"""Admit cached and newly rendered staging collisions against one status poll."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Set
from contextlib import suppress
from dataclasses import dataclass, field
from typing import ContextManager

from model import Model, ModelError, ModelFile

from .completion_trace import CompletionTrace
from .lftp_status_intake import LFTP_STATUS_SOURCES, LftpStatusIntake


@dataclass(slots=True)
class CollisionAdmission:
    live: set[str]
    failures: Mapping[str, int]
    limit: int
    stopped: Callable[[str, str | None], bool]
    poll: LftpStatusIntake
    local: bool | None
    remote: bool | None
    trace: CompletionTrace
    _remaining: int = field(default=16, init=False)

    def _observing(self) -> bool:
        with suppress(Exception):
            return self._remaining > 0 and bool(self.trace.enabled())
        return False

    def _record(self, key: str, candidate: bool, reason: str, *, selected: bool = True,
                terminal: bool = True, **facts: bool) -> None:
        if not self._observing():
            return
        self._remaining -= 1
        with suppress(Exception):
            self.trace.record(key, "staging_collision_admission", {
                "schema": "staging_collision_admission.v1",
                "site": "candidate_park_gate" if candidate else "cached_rebuild_gate",
                "status_source": self.poll.source if self.poll.source in LFTP_STATUS_SOURCES else "unknown",
                "status_healthy": self.poll.healthy,
                "status_fresh": self.poll.fresh,
                "local_reconciled": self.local if type(self.local) is bool else None,
                "remote_reconciled": self.remote if type(self.remote) is bool else None,
                "candidate_member": True if candidate else None,
                "lifecycle_allowed": selected if candidate else None,
                "terminalizable_member": terminal,
                "live_owner": facts.get("live"),
                "explicit_stop": facts.get("stopped"),
                "max_failures": facts.get("maximum"),
                "comparison_active": facts.get("comparison"),
                "disposition": reason,
            })

    def _status_reason(self) -> str:
        return "skip_status_not_fresh" if self.poll.healthy else "skip_status_unhealthy"

    def _eligible(self, key: str, *, candidate: bool) -> bool:
        if not candidate and key in self.live:
            self._record(key, False, "skip_live_owner", live=True)
        elif self.failures.get(key, 0) >= self.limit:
            self._record(key, candidate, "skip_max_failures", maximum=True)
        else:
            return True
        return False

    def needs_rebuild(self, discover: Callable[[], Iterable[str]], model: Model, lock: ContextManager) -> bool:
        if not self.poll.fresh_healthy:
            if self._observing():
                with suppress(Exception):
                    for key in discover():
                        self._record(key, False, self._status_reason())
                        if not self._remaining:
                            break
            return False
        for key in discover():
            if not self._eligible(key, candidate=False):
                continue
            try:
                with lock:
                    file = model.get_file(key)
            except ModelError:
                self._record(key, False, "skip_model_missing")
                continue
            if file.state == ModelFile.State.MOVE_FAILED:
                self._record(key, False, "skip_terminal_state")
            elif self.stopped(file.full_path, file.path_pair_id):
                self._record(key, False, "skip_explicit_stop")
            else:
                self._record(key, False, "rebuild_requested", live=False, stopped=False, maximum=False)
                return True
        return False

    def park(
            self, model: Model, candidates: Set[str], pending: Set[str], *,
            selected: Callable[[str], bool], comparing: Callable[[str, str | None], bool],
            apply: Callable[[ModelFile], None],
    ) -> None:
        """Only change the selected roots before diffing. Pending alone is not collision proof."""
        fresh = self.poll.fresh_healthy
        if self._observing():
            for key in pending | candidates:
                if not selected(key):
                    self._record(key, True, "skip_not_lifecycle_candidate", selected=False, terminal=key in candidates)
                elif not fresh:
                    self._record(key, True, self._status_reason(), terminal=key in candidates)
                elif key not in candidates:
                    self._record(key, True, "skip_not_terminalizable", terminal=False)
                if not self._remaining:
                    break
        if not fresh:
            return
        for key in candidates:
            if not selected(key) or not self._eligible(key, candidate=True):
                continue
            try:
                file = model.get_file(key)
            except ModelError:
                self._record(key, True, "skip_model_missing")
                continue
            if self.stopped(file.full_path, file.path_pair_id):
                self._record(key, True, "skip_explicit_stop", stopped=True)
            elif key in self.live:
                self._record(key, True, "skip_live_owner", stopped=False, live=True)
            elif comparing(file.name, file.path_pair_id):
                self._record(key, True, "skip_collision_comparison", stopped=False, live=False, comparison=True)
            else:
                apply(file)
                self._record(key, True, "parked", live=False, stopped=False, maximum=False, comparison=False)
