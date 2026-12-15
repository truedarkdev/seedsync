"""Exercise completion scheduling with and without successful proofs."""

import pytest

from controller.regular_probes import RegularProbeWindow


@pytest.mark.parametrize("count", [1, 31, 32, 33, 64, 65, 96, 101])
@pytest.mark.parametrize("successful", [True, False])
def test_probe_window_covers_every_file_before_repeating_a_batch(count, successful):
    window = RegularProbeWindow()
    records = [(f"{index:03}",) for index in range(count)]
    eligible = records
    sent, wakes, seen = [], [], set()
    for _ in range((count + 31) // 32):
        window.publish(eligible, sent.append, lambda: wakes.append(True))
        batch = sent[-1]
        assert len(set(batch)) == len(batch) == min(32, len(eligible))
        seen.update(batch)
        window.publish(eligible, pytest.fail, pytest.fail)
        window.consumed()
        eligible = [r for r in records if r not in batch] if successful else records
    assert seen == set(records)
    assert len(sent) == len(wakes) == (count + 31) // 32


def test_reissue_does_not_skip_the_batch_and_removing_the_anchor_does_not_restart_it():
    window = RegularProbeWindow()
    sent = []
    records = [(i,) for i in range(90)]
    window.publish(records, sent.append, lambda: None)
    window.invalidate()
    window.publish(records, sent.append, lambda: None)
    assert sent == [records[:32], records[:32]]
    window.consumed()
    window.publish(records[:31] + records[32:], sent.append, lambda: None)
    assert sent[-1] == records[32:64]
    window.publish([], sent.append, pytest.fail)
    assert sent[-1] == []
    window.publish([], pytest.fail, pytest.fail)
    window.publish(records, sent.append, lambda: None)
    assert sent[-1] == records[:32]
