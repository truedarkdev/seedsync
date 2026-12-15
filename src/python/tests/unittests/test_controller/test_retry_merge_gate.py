from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Event, Lock
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from controller.collision_settlement import RetryMergeGate
from controller.move_reservations import MoveReservations


@pytest.mark.parametrize("change", ["none", "replacement", "stop", "scan", "refresh"])
def test_io_leaves_work_and_persistence_free_and_rechecks_at_removal(change):
    work, persist = Lock(), Lock()
    checking, resume = Event(), Event()
    reservations = MoveReservations()
    authority = SimpleNamespace(target=SimpleNamespace(file_id="key", selected_scan=("s", 1)))
    reservations.entries["key"] = authority
    settlement = SimpleNamespace(cancelled=Event(), claim=object())
    scanner = SimpleNamespace(root_scan_admission_lock=Lock(), generation=1)
    scanner.root_scan_authority_snapshot = lambda _: ("s", 1, scanner.generation)
    gates = {"current": True, "refresh": False}
    gate = RetryMergeGate(
        SimpleNamespace(current=lambda _: True), reservations, Queue(), lambda: persist, work, Lock(),
        lambda: gates["refresh"], lambda: scanner, lambda _: object(), lambda *_: gates["current"], lambda: (),
    )
    removed = []

    def remove(permit):
        checking.set()
        assert resume.wait(5)
        if not permit():
            return False
        assert not work.locked() and not persist.locked()
        removed.append("key")
        return True

    scope = SimpleNamespace(
        scanner=scanner, pair_id="pair", empty_merge_floor=1, tracker=None,
        retired=SimpleNamespace(authority=authority, merge_receipt=None),
        empty_merge=SimpleNamespace(remove_and_sync=lambda tracker, commit: commit(remove)),
    )
    with patch("controller.collision_settlement.collision_claim.retired_collision_is_current", return_value=True), \
            ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(gate.merge, settlement, scope)
        try:
            assert checking.wait(3)
            assert not work.locked() and not persist.locked()
            with persist, work:
                if change == "replacement":
                    reservations.entries["key"] = object()
                elif change == "stop":
                    gates["current"] = False
                elif change == "scan":
                    scanner.generation += 1
                elif change == "refresh":
                    gates["refresh"] = True
        finally:
            resume.set()
        assert future.result(timeout=3) is (change == "none")
        assert removed == (["key"] if change == "none" else [])
