from controller.local_library_inventory import LocalInventory, LocalLibraryInventory
from system import SystemFile


def test_scan_freshness_retains_last_counts_and_never_mutates_prior_snapshot():
    store = LocalLibraryInventory()
    root = SystemFile("synthetic-folder", 100, is_dir=True)
    root.add_child(SystemFile("leaf", 13))
    store.complete({"a", "b"}, {"a": {"folder": root}})
    revision, first = store.snapshot
    assert first == {"a": LocalInventory(1, 13, "up_to_date"), "b": LocalInventory(0, 0, "up_to_date")}

    store.observe({"a"}, set(), {"a"}, True, set(), None)
    failed_revision, failed = store.snapshot
    assert failed_revision == revision + 1 and failed["a"] == LocalInventory(1, 13, "stale")
    assert first["a"] == LocalInventory(1, 13, "up_to_date")
    assert failed["b"] is first["b"]

    store.begin_generation({"a"})
    assert store.snapshot[1] == {"a": failed["a"]}
    store.begin_generation({"a", "b"})
    assert "b" not in store.snapshot[1]
    store.observe({"a"}, set(), set(), False, set(), None)
    assert store.get("a") is failed["a"]
    store.complete({"a"}, {})
    assert store.get("a") == LocalInventory(0, 0, "up_to_date")


def test_unknown_recoverable_and_legacy_failures_have_distinct_freshness():
    store = LocalLibraryInventory()
    store.observe(set(), set(), set(), True, set(), None)
    assert store.get(None) == LocalInventory(None, None, "waiting_for_scan")
    store.observe({"a", "b"}, set(), {"a"}, True, {"a"}, {"b"})
    assert store.get("a") == LocalInventory(None, None, "scanning")
    assert store.get("b") == LocalInventory(None, None, "waiting_for_scan")
    store.observe({"b"}, set(), {"b"}, True, set(), {"b"})
    assert store.get("b") == LocalInventory(None, None, "stale")
    store.observe({"b"}, set(), {"b"}, True, {"b"}, set())
    assert store.get("b") == LocalInventory(None, None, "scanning")


def test_detached_inventory_seed_has_own_revision_and_does_not_change_live_counts():
    live = LocalLibraryInventory()
    live.complete({"a"}, {})
    live_revision, before = live.snapshot
    detached = LocalLibraryInventory({"a": before["a"]})
    assert detached.snapshot == (0, before)

    detached.add_regular_file("a", 17)
    assert detached.snapshot == (1, {"a": LocalInventory(1, 17, "up_to_date")})
    assert live.snapshot == (live_revision, before)
    assert live.get("a") == LocalInventory(0, 0, "up_to_date")
