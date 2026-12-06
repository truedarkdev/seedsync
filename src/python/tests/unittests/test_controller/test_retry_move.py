import logging
from types import SimpleNamespace

from controller.retry_move import RetryMoveCoordinator


def test_shutdown_releases_all_retry_move_reservations_before_notifying_waiters():
    retained = {"first", "second"}
    discarded = set()

    coordinator = RetryMoveCoordinator(
        lambda: None, logging.getLogger(__name__),
        SimpleNamespace(release=lambda file_id, _: retained.remove(file_id)), None,
    )
    attempts = []
    for file_id in sorted(retained):
        command = SimpleNamespace(filename=file_id)
        copy = SimpleNamespace(
            command=command,
            authority=SimpleNamespace(paths=SimpleNamespace(file_id=file_id)),
            finish_prepared_copy=lambda selected=file_id: discarded.add(selected),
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
