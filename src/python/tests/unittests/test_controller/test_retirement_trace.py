from controller import retirement_trace
from controller.completion_retirement import CompletionRetirement
from lftp import LftpJobStatus
from model import ModelFile


def test_running_scope_wins_over_a_handoff_with_an_old_pair_label():
    old, active, peer = ("folder", "a", "Old"), ("folder", "a", "New"), ("folder", "b", "Old")
    retirement = CompletionRetirement({old}, [active], [old, peer])
    assert retirement.continuing == {old}
    assert retirement.current == {active}
    assert retirement.missing == {peer}
    assert retirement.select(lambda *_: False).pending == {peer: ModelFile.build_file_id(*peer[:2])}


def test_membership_keeps_the_running_duplicate_across_a_label_change():
    old, active = ("folder", "a", "Old"), ("folder", "a", "New")

    def status(state):
        row = LftpJobStatus(1, LftpJobStatus.Type.MIRROR, state, "folder", "")
        row.path_pair_id, row.path_pair_name = active[1:]
        return row

    rows = (status(LftpJobStatus.State.RUNNING), status(LftpJobStatus.State.QUEUED))
    file_id = rows[0].file_id
    membership = retirement_trace.status_membership([old], [active], rows, [], rows[:1], {}, {file_id})
    assert membership[file_id] == {
        "raw_status_state": "mixed", "post_filter_status_state": "absent",
        "displayed_status_state": "running", "pending_dispatch_member": False,
        "raw_duplicate_member": True, "duplicate_retained_running": True, "completion_consumed_running": True,
    }
