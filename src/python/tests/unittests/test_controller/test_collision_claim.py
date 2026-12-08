"""Exercise the filesystem owner without constructing a Controller."""

import errno
import logging
import os
from pathlib import Path
from threading import Event

import pytest

from controller import collision_claim


def begin(tmp_path, final_bytes):
    source = tmp_path / "stage.bin"
    final = tmp_path / "final.bin"
    source.write_bytes(b"complete fixture")
    final.write_bytes(final_bytes)
    return collision_claim.begin_comparison(
        str(source), str(final), "pair-a", "file-a", None,
        collision_claim.path_signature(str(source)), collision_claim.path_signature(str(final)),
        logging.getLogger(__name__),
    )


@pytest.mark.parametrize("equal", [True, False])
def test_comparison_settles_exact_paths(tmp_path, equal):
    final_bytes = b"complete fixture" if equal else b"other contents"
    claim = begin(tmp_path, final_bytes)
    final_stat = os.stat(claim.destination)
    assert not Path(claim.original).exists()
    assert collision_claim.read_sidecar(claim.sidecar) == ("stage.bin", "pair-a")

    outcome = collision_claim.settle_comparison(claim, claim.compare(Event()), None)

    assert os.path.samestat(final_stat, os.stat(claim.destination))
    assert Path(claim.destination).read_bytes() == final_bytes
    assert not Path(claim.private).exists()
    assert not Path(claim.sidecar).exists()
    if equal:
        assert outcome.disposition == "equal"
        assert not Path(claim.original).exists()
    else:
        assert outcome.disposition == "terminal"
        assert outcome.terminal_outcome == "mismatch"
        assert outcome.terminal_key == collision_claim.current_key(claim.original, claim.destination)
        assert Path(claim.original).read_bytes() == b"complete fixture"


def test_cancelled_claim_preserves_an_occupied_public_path(tmp_path):
    claim = begin(tmp_path, b"complete fixture")
    private_stat = os.stat(claim.private)
    Path(claim.original).write_bytes(b"distinct staged file")
    with pytest.raises(OSError) as failure:
        claim.restore_cancelled()
    assert failure.value.errno == errno.EEXIST
    assert Path(claim.original).read_bytes() == b"distinct staged file"
    assert os.path.samestat(private_stat, os.stat(claim.private))
    assert collision_claim.read_sidecar(claim.sidecar) == ("stage.bin", "pair-a")

    Path(claim.original).unlink()
    claim.restore_cancelled()
    assert os.path.samestat(private_stat, os.stat(claim.original))
    assert Path(claim.original).read_bytes() == b"complete fixture"
    assert not Path(claim.sidecar).exists()


def test_prepared_cancellation_requires_exact_returned_source_after_move(tmp_path):
    source = tmp_path / "stage.bin"
    other = tmp_path / "other.bin"
    source.write_bytes(b"complete fixture")
    other.write_bytes(b"complete fixture")
    source_signature = collision_claim.path_signature(str(source))
    sidecar = collision_claim.prepare_sidecar(str(source), "pair-a", None)
    private = collision_claim.claim_source(str(source), pair_id="pair-a", prepared=sidecar)
    collision_claim.restore_source(private, str(source), sidecar.path, "pair-a")

    with pytest.raises(OSError) as failure:
        sidecar.recover_cancelled("pair-a", collision_claim.path_signature(str(other)), may_have_moved=True)
    assert failure.value.errno == errno.EAGAIN
    assert Path(sidecar.path).is_file() and source.read_bytes() == b"complete fixture"

    sidecar.recover_cancelled("pair-a", source_signature, may_have_moved=True)
    assert not Path(sidecar.path).exists() and source.read_bytes() == b"complete fixture"


def test_equal_comparison_retains_claim_after_owner_record_changes(tmp_path):
    claim = begin(tmp_path, b"complete fixture")
    comparison = claim.compare(Event())
    Path(claim.sidecar).unlink()
    collision_claim.write_sidecar(claim.sidecar, "stage.bin", "other-pair")

    with pytest.raises(OSError) as failure:
        collision_claim.settle_comparison(claim, comparison, None)

    assert failure.value.errno == errno.EAGAIN
    assert not Path(claim.original).exists()
    assert Path(claim.private).read_bytes() == b"complete fixture"
    assert Path(claim.destination).read_bytes() == b"complete fixture"
    assert collision_claim.read_sidecar(claim.sidecar) == ("stage.bin", "other-pair")
