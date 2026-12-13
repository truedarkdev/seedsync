"""Active scan demand is scoped to the current scanner generation."""

from datetime import datetime, timedelta
from types import SimpleNamespace

from controller.scan.active_demand import ActiveScanDemand
from model import ModelFile


def test_new_root_is_checked_before_a_peers_checkpoint_retry_deadline():
    state = ActiveScanDemand()
    now = datetime.now()
    requests = []

    def advance(offset, *roots):
        state.check_stoppability(set(roots), None, None, lambda: requests.append(offset),
                                 now + timedelta(milliseconds=offset))

    advance(0, "one")
    advance(1, "one")
    advance(50, "one", "two")
    advance(100, "one", "two")
    advance(2050, "two")
    assert requests == [0, 50, 2050]
    assert state.pending == {"two"}


def test_poll_wake_tracks_exact_roots_only_on_successful_idle_admission():
    state = ActiveScanDemand()
    selected, peer = (ModelFile.build_file_id("root", pair) for pair in ("one", "two"))
    state.await_status({selected, peer})

    def wake(*pairs, idle=True, retry=False, failed=False):
        roots = [SimpleNamespace(name="root", path_pair_id=pair) for pair in pairs]
        return state.needs_status(SimpleNamespace(files=roots, failed=failed), idle=idle, retry=retry)

    assert not wake("one", failed=True)
    assert not wake("one", idle=False)
    assert not wake("one", retry=True)
    assert wake("one")
    assert not wake("one")
    assert wake("one", "two")
    assert not wake("two")
    assert wake("one", "two")
    assert not wake()
    assert not wake("one")
