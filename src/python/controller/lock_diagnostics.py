"""Bounded code locations for lock overruns. Never read arguments or source lines."""

import sys


def owner_location(thread_id: int) -> str:
    """Snapshot only the live owner's application frames, innermost first."""
    frame = None
    try:
        frame = sys._current_frames().get(thread_id)  # pyright: ignore[reportPrivateUsage]  # CPython diagnostic API
        sites: list[str] = []
        while frame is not None and len(sites) < 10:
            module = frame.f_globals.get("__name__")
            if type(module) is str and module.partition(".")[0] in {
                "controller", "model", "system", "common", "web", "lftp",
            }:
                sites.append(f"{module}:{frame.f_code.co_name}:{frame.f_lineno}")
            frame = frame.f_back
        return ">".join(sites) or "unknown"
    except Exception:
        return "unavailable"
    finally:
        del frame
