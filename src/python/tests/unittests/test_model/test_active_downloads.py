"""An engine report for one file must not invalidate an independent download."""

import pytest

from model import ActiveProgressOverlay, Model, ModelFile


def _active(name, pair):
    item = ModelFile(name, False)
    item.path_pair_id = pair
    item.state = ModelFile.State.DOWNLOADING
    item.is_stoppable = True
    item.remote_size = 100
    item.transferred_size = item.download_progress = 10
    return item


@pytest.mark.parametrize("peer_name, pair", [("other", "one"), ("same", "two")])
@pytest.mark.parametrize("issue", ["epoch", "older", "newer", "malformed", "stopped"])
def test_failed_owner_cannot_suppress_a_peer_or_clear_an_unmentioned_record(peer_name, pair, issue):
    model = Model()
    model.start_download_snapshots()
    primary, peer, idle = _active("same", "one"), _active(peer_name, pair), _active("third", "one")
    for file in (primary, peer, idle):
        model.add_file(file)
    a, b, c = primary.file_id, peer.file_id, idle.file_id
    before = ActiveProgressOverlay(25, 25, 4, 18)
    after = ActiveProgressOverlay(60, 60, 8, 5)
    jobs = {a: (3, "pget"), b: (4, "pget"), c: (5, "get")}
    epochs = {a: 1, b: 1, c: 1}
    model.publish_active_lftp_root_counters(dict.fromkeys(jobs, before), jobs, lambda _: True, epochs.get)
    retained = model.downloads.scope("one").get(c)
    if issue == "older":
        jobs[a] = (2, "pget")
    elif issue == "newer":
        jobs[a] = (7, "pget")
    elif issue == "malformed":
        del jobs[a]
    elif issue == "epoch":
        epochs[a] += 1
    else:
        primary.explicitly_stopped = True

    _, reason = model.publish_active_lftp_root_counters({a: after, b: after}, jobs, lambda _: True, epochs.get)

    assert reason == {"epoch": "lifecycle_epoch", "stopped": "root_authority"}.get(issue, "job_identity")
    assert model.active_progress_overlay(a) == (before if issue == "older" else None)
    assert model.active_progress_overlay(b) == after
    assert model.active_progress_overlay(c) == before
    assert model.downloads.scope("one").get(c) is retained
    assert model.downloads.scope(pair).get(b).record()["transferred_size"] == 60
    assert model.published_file_with_job_identity(b)[1] == (4, "pget")


def test_lifecycle_epoch_is_bound_once_per_counter():
    model = Model()
    file = _active("same", "one")
    model.add_file(file)
    observed = []

    def epoch(key):
        observed.append(key)
        return len(observed)

    key, job = file.file_id, (3, "pget")
    counters = ActiveProgressOverlay(25, 25, 4, 18)
    assert model.publish_active_lftp_root_counters(
        {key: counters}, {key: job}, lambda _: True, epoch,
    ) == ({key}, "accepted")
    assert observed == [key]
    assert model.matching_active_progress_overlays({key: (counters, job)}, lambda _: 1) == {key}
