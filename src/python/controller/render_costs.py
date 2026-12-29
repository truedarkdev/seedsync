"""Attribute the controller thread's first full render during an outstanding status poll."""

import gc
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from threading import get_ident
from time import monotonic_ns, thread_time_ns


_PHASES = ("prepare", "bookkeeping", "lookup", "regular", "folder", "reused", "active", "paired",
           "local", "remote", "remember", "publish", "finish")
_MISSES = ("ineligible", "cold", "refresh", "changing", "identity", "inputs", "markers", "recursion", "unused")
_COUNTS = ("regular", "folder", "local_hits", "local_hit_children", "reused_children", "active_children",
           "paired_children", "local_children", "remote_children", "uncovered_children", "unknown_children",
           "marked_children", "dynamic_children", *_MISSES, *(name + "_children" for name in _MISSES))
_current: ContextVar["_Costs | None"] = ContextVar("cached_render_costs", default=None)
current = _current.get


def split(phase: str) -> None:
    costs = current()
    if costs is not None:
        costs.split(phase)


class _Pauses:
    """Measure completed collections on this thread only, between existing phase boundaries."""

    def __init__(self) -> None:
        self.owner = get_ident()
        self.failed = False
        self.started = None
        self.count = self.gen2 = self.wall = self.cpu = 0
        self.totals = {phase: dict(count=0, gen2=0, wall_ns=0, cpu_ns=0) for phase in _PHASES}

    def __call__(self, action: str, info: dict) -> None:
        # The interpreter's callback list is shared. Never sample another
        # thread's clocks or retain collector objects, frames or render state.
        if get_ident() != self.owner or self.failed:
            return
        try:
            if action == "start" and self.started is None:
                self.started = monotonic_ns(), thread_time_ns()
            elif action == "stop" and self.started is not None:
                wall, cpu = self.started
                self.started = None
                self.wall += monotonic_ns() - wall
                self.cpu += thread_time_ns() - cpu
                self.count += 1
                self.gen2 += int(info["generation"] == 2)
            else:
                self.failed = True
        except Exception:
            self.failed = True

    def split(self, phase: str) -> None:
        if self.started is not None:
            # A reentrant split cannot unambiguously own the interval.
            self.failed = True
        if self.count:
            totals = self.totals[phase]
            totals["count"] += self.count
            totals["gen2"] += self.gen2
            totals["wall_ns"] += self.wall
            totals["cpu_ns"] += self.cpu
            self.count = self.gen2 = self.wall = self.cpu = 0

    def detach(self) -> None:
        # Other observers may have registered during this render. Avoid
        # invoking their equality operators or replacing the shared list.
        for index in range(len(gc.callbacks) - 1, -1, -1):
            if gc.callbacks[index] is self:
                del gc.callbacks[index]
                return
        self.failed = True


class _Costs:
    """Keep scalar totals only. Attribute time once, including work between successive roots."""

    def __init__(self) -> None:
        self.wall = dict.fromkeys(_PHASES, 0)
        self.cpu = dict.fromkeys(_PHASES, 0)
        self.counts = dict.fromkeys(_COUNTS, 0)
        self.failed = False
        self.lookup = False
        self.miss = "ineligible"
        self.pauses: _Pauses | None = None
        self.start, self.thread = monotonic_ns(), thread_time_ns()

    def split(self, phase: str) -> None:
        if self.failed:
            return
        try:
            wall, cpu = monotonic_ns(), thread_time_ns()
            self.wall[phase] += wall - self.start
            self.cpu[phase] += cpu - self.thread
            self.start, self.thread = wall, cpu
        except Exception:
            self.failed = True
        if self.pauses is not None:
            try:
                self.pauses.split(phase)
            except Exception:
                self.pauses.failed = True

    def start_lookup(self) -> None:
        self.split("bookkeeping")
        self.lookup = True
        self.miss = "ineligible"

    def end_lookup(self) -> None:
        self.split("lookup" if self.lookup else "bookkeeping")
        self.lookup = False

    def local_hit(self, children: frozenset[str]) -> None:
        self.end_lookup()
        self.counts["local_hits"] += 1
        self.counts["local_hit_children"] += len(children)

    def children(self, selected, facts, settled, ids, covered):
        try:
            _, remote, local, status = selected
            if settled is not None and ids is settled[1]:
                phase = "reused"
            else:
                # Miss reasons partition fresh folders. The input flags below
                # may overlap and describe descendants, not physical files.
                self.counts[self.miss] += 1
                self.counts[self.miss + "_children"] += len(ids)
                if status is not None or facts.active or facts.child_owned:
                    phase = "active"
                elif remote is None:
                    phase = "local"
                elif local is None:
                    phase = "remote"
                else:
                    phase = "paired"
                    if not covered:
                        self.counts["uncovered_children"] += len(ids)
                if facts.unknown:
                    self.counts["unknown_children"] += len(ids)
            self.counts[phase + "_children"] += len(ids)
            self.split(phase)
        except Exception:
            self.failed = True

    def row(self, folder: bool) -> None:
        phase = "folder" if folder else "regular"
        self.counts[phase] += 1
        self.split(phase)

    def finish(self, event: dict) -> None:
        self.split("finish")
        if self.failed:
            return
        if not self.wall["prepare"]:
            event["render_detail"] = "no_render"
            return
        fields = {"render_" + key: value for key, value in self.counts.items()}
        for label, totals in (("wall", self.wall), ("cpu", self.cpu)):
            for phase, ns in totals.items():
                fields[f"render_{label}_{phase}_us"] = ns // 1000
        event.update(fields, render_detail="complete")
        pauses = self.pauses
        if pauses is not None and not pauses.failed:
            event["cached_gc"] = {"status": "complete", "phases": pauses.totals}
        else:
            event["cached_gc"] = {"status": "unavailable"}


@contextmanager
def measure(event: dict | None):
    """A missing or failed observer cannot intercept the render or its exceptions."""
    token = pauses = None
    try:
        try:
            with suppress(Exception):
                if event is not None and event.get("cached_route") == "full" and "cached_start_ns" in event:
                    event["render_detail"] = "unavailable"
                    costs = _Costs()
                    outermost = current() is None
                    token = _current.set(costs)
                    if outermost:
                        pauses = _Pauses()
                        gc.callbacks.append(pauses)
                        costs.pauses = pauses
            yield
        finally:
            if pauses is not None:
                with suppress(Exception):
                    pauses.detach()
        if token is not None:
            with suppress(Exception):
                costs.finish(event)
    finally:
        if token is not None:
            _current.reset(token)


def report_settled(diagnostics, rows):
    if rows and diagnostics is not None:
        with suppress(Exception):
            diagnostics.increment("settled_paired_child_rows_reused", rows)
