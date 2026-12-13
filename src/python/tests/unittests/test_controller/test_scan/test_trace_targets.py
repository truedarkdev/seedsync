from types import SimpleNamespace

import pytest

from controller.scan.trace_targets import SCAN_ROOT_LIMIT, sample_local_roots, sample_update_roots
from model import ModelFile
from system import SystemFile


def test_inventory_stops_at_last_needed_target():
    def inventory():
        yield SystemFile("selected", 1)
        pytest.fail("read past the diagnostic sample")

    def untouched():
        pytest.fail("read an unnecessary inventory")
        yield

    active = tuple(str(i) for i in range(7))
    assert sample_update_roots(
        "ignore", {"ignore": None}, [None, "0"], active, final_pairs={None}, local=inventory(), remote=untouched(),
    ) == (*active, "selected")
    assert sample_update_roots(
        active, ["queue"], untouched(), final_pairs={None}, local=untouched(), remote=untouched(),
    ) == (*active, "queue")


@pytest.mark.parametrize("progressive", [False, True])
def test_local_selection_preserves_one_omission_marker(progressive):
    roots = [SystemFile(str(i), 1) for i in range(30)]
    result = SimpleNamespace(scanned_path_pair_ids={None}, files=[roots[0], *roots])
    scan = SimpleNamespace(result=result, touched_keys=lambda: [("other", "skip"), *((None, r.name) for r in result.files)])
    assert sample_local_roots(scan, progressive, {}) == tuple(
        (ModelFile.build_file_id(str(i), None), None) for i in range(SCAN_ROOT_LIMIT + 1)
    )


@pytest.mark.parametrize("session,generation,selected", [
    ("current", 2, True), ("other", 2, False), ("current", 1, False), ("current", True, False),
    ("current", 2**63, False),
])
def test_failed_root_requires_fresh_pair_token(session, generation, selected):
    intent = SimpleNamespace(phase="rescan", file_id="root", path_pair_id="pair",
                             rescan_generations=(("current", 1), ("remote", 9)))
    result = SimpleNamespace(failed=True, session_token="current",
                             _scan_failure_tokens_by_pair={"pair": (session, generation)})
    roots = sample_local_roots(SimpleNamespace(result=result), True, {"root": intent})
    assert roots == ((("root", "pair"),) if selected else ())
