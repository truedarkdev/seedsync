from controller.directory_transfer_credit import DirectoryTransferRollup


def test_credit_crosses_only_folders_without_their_own_counter():
    rollup = DirectoryTransferRollup(root_owns_counter=False)
    branch = rollup.add_directory(0, owns_counter=False)
    owned = rollup.add_directory(branch, owns_counter=True)
    grandchild = rollup.add_directory(owned, owns_counter=False)
    sibling = rollup.add_directory(0, owns_counter=False)
    assert rollup.credit_leaf(0, 10)
    assert rollup.credit_leaf(branch, 5)
    assert not rollup.credit_leaf(owned, 30)
    assert not rollup.credit_leaf(grandchild, 20)
    assert rollup.credit_leaf(sibling, 4)

    assert rollup.direct_bytes(branch) == 5
    assert rollup.direct_bytes(owned) is None
    assert rollup.totals() == (19, 5, None, 20, 4)
    assert rollup.totals() == (19, 5, None, 20, 4)


def test_root_witness_counts_only_credit_that_reaches_the_root_barrier():
    rollup = DirectoryTransferRollup(root_owns_counter=True)
    branch = rollup.add_directory(0, owns_counter=False)
    owned = rollup.add_directory(branch, owns_counter=True)
    assert rollup.credit_leaf(branch, 17)
    assert rollup.credit_leaf(branch, 4)
    assert not rollup.credit_leaf(owned, 8)
    assert rollup.credit_leaf(0, 10)

    assert rollup.direct_bytes(0) is None
    assert rollup.totals() == (None, 21, None)


def test_observed_zero_remains_distinct_from_no_credit_after_reuse():
    rollup = DirectoryTransferRollup(root_owns_counter=False)
    unobserved = rollup.add_directory(0, owns_counter=False)
    observed = rollup.add_directory(0, owns_counter=False)
    assert rollup.totals() == (None, None, None)

    rollup.credit_leaf(observed, 0)
    assert rollup.direct_bytes(observed) == 0
    assert rollup.totals() == (0, None, 0)

    rollup.credit_leaf(unobserved, 3)
    assert rollup.totals() == (3, 3, 0)
