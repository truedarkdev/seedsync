"""Attribute the controller thread's first full render during an outstanding status poll."""

from contextlib import contextmanager, suppress
from contextvars import ContextVar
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


class _Costs:
    """Keep scalar totals only. Attribute time once, including work between successive roots."""

    def __init__(self) -> None:
        self.wall = dict.fromkeys(_PHASES, 0)
        self.cpu = dict.fromkeys(_PHASES, 0)
        self.counts = dict.fromkeys(_COUNTS, 0)
        self.failed = False
        self.lookup = False
        self.miss = "ineligible"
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


@contextmanager
def measure(event: dict | None):
    """A missing or failed observer cannot intercept the render or its exceptions."""
    token = None
    with suppress(Exception):
        if event is not None and event.get("cached_route") == "full" and "cached_start_ns" in event:
            event["render_detail"] = "unavailable"
            costs = _Costs()
            token = _current.set(costs)
    try:
        yield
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
