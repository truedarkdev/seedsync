"""Short shared lifecycle admission for parent and child diagnostic producers."""

from contextlib import nullcontext


OPEN = 0
CLOSING = 1
CLOSED = 2
ADMITTED = "ADMITTED"
REJECTED_OPEN = "REJECTED_OPEN"
INERT = "INERT"


def admit(state, gate, reconciling, inflight, capacity: int) -> tuple[bool, str]:
    """Account one producer before close can publish terminal health.

    Serialize the counter increment on its own lock. Check the lifecycle gate
    without waiting for close. Producers never hold the gate while waiting for
    one another, reserving a lane or sending a record.
    """
    if state is None or gate is None:
        return True, ADMITTED
    try:
        if state.value != OPEN:
            return False, INERT
        with inflight.get_lock() if inflight is not None else nullcontext():
            if not gate.acquire(False):
                return False, REJECTED_OPEN if state.value == OPEN else INERT
            try:
                if state.value != OPEN:
                    return False, INERT
                if reconciling is not None and reconciling.value:
                    return False, REJECTED_OPEN
                if inflight is not None:
                    if inflight.value >= capacity:
                        return False, REJECTED_OPEN
                    inflight.value += 1
                return True, ADMITTED
            finally:
                gate.release()
    except Exception:
        try:
            return False, REJECTED_OPEN if state.value == OPEN else INERT
        except Exception:
            return False, INERT


def release(inflight) -> None:
    if inflight is None:
        return
    try:
        with inflight.get_lock():
            inflight.value = max(0, inflight.value - 1)
    except Exception:
        # Keep unresolved activity visible to shutdown.
        pass
