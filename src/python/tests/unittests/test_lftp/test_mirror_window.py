import pytest

from lftp import LftpJobStatus
from lftp.mirror_window import MirrorWindow


def report(*children, job=7, pair="a", total=4300, upper=3200):
    row = LftpJobStatus(job, LftpJobStatus.Type.MIRROR, LftpJobStatus.State.RUNNING,
                        "example", "-c", "/remote/example", "/stage/")
    row.path_pair_id = pair
    row.received_minimum = 3101
    row.total_transfer_state = row.TransferState(upper, total, 73, 100, None)
    for name, count, size in children:
        row.add_active_file_transfer_state(name, row.TransferState(count, size, None, None, None))
    return row


def test_only_measured_bytes_survive_a_shrinking_list_and_never_mutate_the_report():
    window = MirrorWindow()
    window.observe([report(("first", 1310, 1342), ("next", 1820, 2900))], True)
    source = report(("next", 1830, 2900))
    observed, = window.observe([source], True)
    assert source.total_transfer_state.size_local == 3200
    assert observed.total_transfer_state.size_local == 3140
    assert observed.get_active_file_transfer_states() == source.get_active_file_transfer_states()
    assert window.observe([source], True)[0].total_transfer_state.size_local == 3140
    # A returning row must be counted only once.
    returned = report(("first", 1315, 1342), ("next", 1835, 2900))
    assert window.observe([returned], True)[0].total_transfer_state.size_local == 3150


@pytest.mark.parametrize("boundary", [
    "pair", "job", "total", "reset", "changed_child", "new_child", "offset", "overrun",
    "empty", "duplicate", "unhealthy", "unknown", "changed_path",
])
def test_unproven_continuity_falls_back_to_the_current_header(boundary):
    window = MirrorWindow()
    window.observe([report(("first", 1310, 1342), ("next", 1820, 2900))], True)
    row = report(("next", 1830, 2900))
    if boundary == "pair":
        row.path_pair_id = "other"
    elif boundary == "job":
        row = report(("next", 1830, 2900), job=8)
    elif boundary == "total":
        row = report(("next", 1830, 2900), total=4500)
    elif boundary == "reset":
        row = report(("next", 1800, 2900))
    elif boundary == "changed_child":
        row = report(("next", 1830, 2901))
    elif boundary == "new_child":
        row = report(("next", 1830, 2900), ("added", 3, 10))
    elif boundary == "offset":
        row = report(("next", None, None))
    elif boundary == "overrun":
        row = report(("next", 1900, 2900))
    elif boundary == "empty":
        assert window.observe([], True) == []
    elif boundary == "duplicate":
        assert all(r.total_transfer_state.size_local == 3101 for r in window.observe([row, row], True))
    elif boundary == "unhealthy":
        assert window.observe([row], False)[0].total_transfer_state.size_local == 3101
    elif boundary == "unknown":
        assert window.observe(None, False) is None
    elif boundary == "changed_path":
        row.remote_path = "/replacement/example"
    assert window.observe([row], True)[0].total_transfer_state.size_local == 3101


def test_rebased_minimum_counts_only_the_changes_of_continuous_rows():
    window = MirrorWindow()

    def measure(*children, **kwargs):
        return window.observe([report(*children, **kwargs)], True)[0].total_transfer_state.size_local

    assert measure(("a", 220, 1000), ("b", 50, 900)) == 3101
    assert measure(("a", 227, 1000), ("b", 58, 900)) == 3116
    assert measure(("b", 58, 900)) == 3116
    assert measure(("b", 69, 900)) == 3127
    # A returning row or a backward count cannot reuse the old baseline.
    assert measure(("b", 70, 900), ("a", 255, 1000)) == 3101
    assert measure(("a", 254, 1000)) == 3101
    assert measure(("a", 259, 1000)) == 3106
    assert measure(("a", 360, 1000)) == 3101  # Exceeds the current header.
    assert measure(("a", 361, 1000), pair="another") == 3101


def test_rebased_measurements_cannot_declare_completion_or_cross_an_ambiguous_poll():
    window = MirrorWindow()

    def sample(size, healthy=True):
        row = report(("a", size, 500), total=3200)
        return window.observe([row], healthy)[0].total_transfer_state.size_local

    assert sample(40) == 3101
    assert sample(45) == 3106
    assert sample(48, healthy=False) == 3101
    assert sample(50) == 3101
    assert sample(148) == 3199
    assert sample(149) == 3101
