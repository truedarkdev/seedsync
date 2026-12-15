from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from controller.command import Command
from controller.pair_activity import PairActivity
from controller.pending_completion import PendingCompletions
from lftp import LftpJobStatus
from model import ModelFile


def test_completion_scope_visits_only_its_pair_and_coalesces_labels():
    peer = [(f"other/{n}", "peer", None) for n in range(1024)]
    file_id = ModelFile.build_file_id("root/leaf", "one")
    pending = PendingCompletions([
        *peer, ("root/leaf", "one", "old"), ("root/leaf", "one", "new"), (file_id, None, None),
    ])
    snapshot = pending.snapshot()
    with pytest.raises(TypeError):
        snapshot.by_pair["one"]["root/leaf"] = "changed"
    pending.discard(file_id)
    selected = PairActivity("one")
    with patch("controller.pair_activity.retry_paths_overlap", return_value=True) as overlaps:
        selected.completing(snapshot, "root", None)
        overlaps.assert_called_once_with("root/leaf", "root")
    assert selected.ids == {file_id}
    assert "one" not in pending.snapshot().by_pair
    legacy = PairActivity(None)
    legacy.completing(snapshot, None, None)
    assert legacy.ids == {file_id}
    unrelated = PairActivity("one")
    unrelated.completing(snapshot, "different", None)
    unrelated.completing(snapshot, "root", file_id)
    assert not unrelated.ids


def test_owned_paths_preserve_exact_workers_aliases_and_queue_status():
    selected = PairActivity("one")
    running, queued, worker, deleting, other = (
        ModelFile.build_file_id(name, pair) for name, pair in (
            ("active", "one"), ("queued/leaf", "one"), ("worker", "one"), ("delete", "one"), ("other", "peer"),
        )
    )
    selected.running([("active", "one", None), ("same", "peer", None)], [
        SimpleNamespace(file_id=queued, path_pair_id="one", state=LftpJobStatus.State.QUEUED),
        SimpleNamespace(file_id=other, path_pair_id="peer", state=LftpJobStatus.State.RUNNING),
    ])
    selected.workers([SimpleNamespace(event_file=SimpleNamespace(), file_id=worker)])
    selected.include([other])
    lookup = Mock(return_value=SimpleNamespace(path_pair_id="one"))
    command = Command(Command.Action.DELETE_LOCAL, "display")
    command.delete_identity = deleting
    selected.commands([command], lookup)
    lookup.assert_not_called()
    assert selected.ids == {running, queued, worker, deleting}
    assert selected.protected_roots([other, queued]) == {"active", "queued", "worker", "delete"}
    assert selected.protected_roots([None]) is None
    assert selected.protected_roots(['["one",null]']) is None
    selected.commands([Command(Command.Action.QUEUE, "alias")], lookup)
    lookup.assert_called_once_with("alias")
    assert "alias" in selected.ids
    assert selected.protected_roots([]) is None
