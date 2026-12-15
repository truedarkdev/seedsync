import logging
from types import SimpleNamespace

import pytest

from controller.retry_move import RetryMoveCoordinator


@pytest.mark.parametrize("fail_first", [False, True])
def test_shutdown_releases_all_retry_move_reservations_before_notifying_waiters(fail_first):
    retained = {"first", "second"}
    discarded = set()

    coordinator = RetryMoveCoordinator(
        lambda: None, logging.getLogger(__name__),
        SimpleNamespace(release=lambda file_id, _: retained.remove(file_id)),
    )
    attempts = []

    def cleanup(file_id):
        discarded.add(file_id)
        if file_id == "first" and fail_first:
            raise OSError("private copy cleanup failed")

    for file_id in sorted(retained):
        command = SimpleNamespace(filename=file_id)
        copy = SimpleNamespace(
            command=command,
            authority=SimpleNamespace(target=SimpleNamespace(file_id=file_id)),
            finish_prepared_copy=lambda selected=file_id: cleanup(selected),
        )
        command.retry_move_copy = copy
        attempts.append(copy)

    notified = []
    for command in coordinator.close(attempts):
        assert not retained
        assert discarded == {"first", "second"}
        assert command.retry_move_copy is None
        notified.append(command.filename)
    assert notified == ["first", "second"]


def test_retry_cleanup_failure_releases_the_exact_reservation():
    released = []
    coordinator = RetryMoveCoordinator(
        lambda: None, logging.getLogger(__name__), SimpleNamespace(release=lambda *args: released.append(args)),
    )

    def fail_cleanup():
        raise OSError("private copy cleanup failed")

    copy = SimpleNamespace(
        authority=SimpleNamespace(target=SimpleNamespace(file_id="selected")), finish_prepared_copy=fail_cleanup,
    )
    command = SimpleNamespace(retry_move_copy=copy)

    with pytest.raises(OSError, match="private copy cleanup failed"):
        coordinator.finish(command)

    assert released == [("selected", copy)]
    assert command.retry_move_copy is None
