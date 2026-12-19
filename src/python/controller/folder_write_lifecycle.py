"""Own ordered durable folder edits and their parked waiters."""

from __future__ import annotations

from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from enum import Enum, auto
from logging import Logger
from typing import Callable, Generic, Iterator, TypeVar

from .controller_persist import ControllerPersist, FolderIntentWrite


Launch = TypeVar("Launch")
Waiter = TypeVar("Waiter")


class FolderWriteKind(Enum):
    QUEUE = auto()
    STOP = auto()
    RESTORE = auto()
    RETIRE = auto()


class FolderWriteResult(Enum):
    JOINED = auto()
    UNWRITTEN = auto()
    SUPERSEDED = auto()
    FAILED = auto()


@dataclass(frozen=True)
class FolderWriteCompletion(Generic[Launch, Waiter]):
    file_id: str
    launch: Launch
    result: FolderWriteResult
    waiters: list[Waiter]
    retire_previous: bool
    receipt: FolderIntentWrite | None
    previous: tuple[str, str] | None


@dataclass
class _FolderWrite(Generic[Launch, Waiter]):
    launch: Launch
    kind: FolderWriteKind
    command: Waiter | None
    target: str
    future: Future[tuple[FolderIntentWrite | None, bool]]
    waiters: list[Waiter] = field(default_factory=list)
    correction: Future[None] | None = None
    retire_previous: bool = False


class FolderWrites(Generic[Launch, Waiter]):
    """The caller serializes reservations and settlement. Workers only do I/O."""

    def __init__(self, persist: ControllerPersist, wake: Callable[[], None], logger: Logger):
        self._persist, self._wake, self._logger = persist, wake, logger
        self._executor: ThreadPoolExecutor | None = None
        self._pending: dict[str, _FolderWrite[Launch, Waiter]] = {}
        self._admissions = 0
        self._closing = False

    def __iter__(self) -> Iterator[str]:
        return iter(self._pending)

    def __contains__(self, file_id: str) -> bool:
        return file_id in self._pending

    def __bool__(self) -> bool:
        return bool(self._pending)

    def _warn(self, message: str) -> None:
        try:
            self._logger.warning(message, exc_info=True)
        except Exception:
            pass

    def has_admission(self) -> bool:
        return self._admissions != 0

    def owns_retirement(self, file_id: str) -> bool:
        write = self._pending.get(file_id)
        return write is not None and write.kind is not FolderWriteKind.QUEUE

    def retire_prior(self, file_id: str) -> bool:
        write = self._pending.get(file_id)
        if write is None or write.kind is FolderWriteKind.QUEUE:
            return False
        if write.kind is not FolderWriteKind.RETIRE:
            write.retire_previous = True
        return True

    def park(self, file_id: str, command: Waiter, *, stop: bool) -> bool:
        write = self._pending.get(file_id)
        if write is None or (write.kind is FolderWriteKind.RETIRE and not stop):
            return False
        if command is not write.command:
            write.waiters.append(command)
        return True

    def schedule(self, launch: Launch, target: str, edit: FolderIntentWrite, *,
                 kind: FolderWriteKind = FolderWriteKind.QUEUE, command: Waiter | None = None,
                 custody: Callable[[], bool] | None = None,
                 can_publish: Callable[[], bool] | None = None,
                 observe_stage: Callable[[], None] | None = None) -> bool:
        if self._closing or edit.file_id in self._pending:
            return False
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="seedsync-folder-persist")
        try:
            def write() -> tuple[FolderIntentWrite | None, bool]:
                if observe_stage is not None:
                    try:
                        observe_stage()
                    except Exception:
                        # Display measurements cannot veto or authorize a write.
                        pass
                return self._write_folder_record(target, edit, custody, can_publish)

            future = self._executor.submit(write)
        except RuntimeError:
            self._warn("Could not schedule folder restart intent")
            return False
        self._pending[edit.file_id] = _FolderWrite(launch, kind, command, target, future)
        self._admissions += kind is not FolderWriteKind.RETIRE
        future.add_done_callback(lambda _: self._wake())
        return True

    def _write_folder_record(self, target: str, edit: FolderIntentWrite, custody: Callable[[], bool] | None,
                             can_publish: Callable[[], bool] | None,
                             ) -> tuple[FolderIntentWrite | None, bool]:
        def current() -> bool:
            try:
                return custody is None or custody()
            except Exception:
                return False

        if not current():
            return None, False
        receipt = self._persist.write_folder_intent(target, edit) if can_publish is None else \
            self._persist.write_current_folder_intent(target, edit, can_publish)
        # A failed second check must still settle the exact on-disk edit.
        return receipt, receipt is not None and current()

    def _save_correction(self, target: str) -> Future[None]:
        assert self._executor is not None
        future = self._executor.submit(self._persist.to_file, target)
        future.add_done_callback(lambda _: self._wake())
        return future

    def _report_correction(self, future: Future[None]) -> bool:
        try:
            future.result()
            return True
        except (CancelledError, OSError, ValueError, TypeError):
            self._warn("Could not revoke superseded folder restart intent")
            return False

    def discard_joined(self, target: str, receipt: FolderIntentWrite, previous: tuple[str, str] | None) -> None:
        with self._persist.state_transaction():
            intents = self._persist.folder_resume_intents
            if intents.get(receipt.file_id) != receipt.identity:
                return
            if previous is None:
                intents.pop(receipt.file_id, None)
            else:
                intents[receipt.file_id] = previous
        self._save_correction(target).add_done_callback(self._report_correction)

    def begin_shutdown(self) -> None:
        self._closing = True
        for write in self._pending.values():
            # A Stop restore repairs a record already changed on disk.
            if write.kind is not FolderWriteKind.RESTORE or write.retire_previous:
                write.future.cancel()

    def shutdown(self, current: Callable[[Launch], bool], retire: Callable[[str], None]
                 ) -> list[FolderWriteCompletion[Launch, Waiter]]:
        """Settle durable work after admission has closed and the caller released its lock."""
        assert self._closing
        try:
            return list(self.take_completed(current, retire, closing=True))
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)

    def take_completed(self, current: Callable[[Launch], bool], retire: Callable[[str], None], *,
                       closing: bool = False) -> Iterator[FolderWriteCompletion[Launch, Waiter]]:
        if self._closing and not closing:
            return
        for file_id, write in tuple(self._pending.items()):
            if self._pending.get(file_id) is not write:
                continue
            future = write.correction or write.future
            if not future.done():
                if not closing:
                    continue
                wait((future,))
            result, receipt, previous = self._settle(file_id, write, current, retire, closing)
            if result is not None:
                del self._pending[file_id]
                self._admissions -= write.kind is not FolderWriteKind.RETIRE
                yield FolderWriteCompletion(file_id, write.launch, result, write.waiters, write.retire_previous,
                                            receipt, previous)

    def _settle(self, file_id: str, write: _FolderWrite[Launch, Waiter], current: Callable[[Launch], bool],
                retire: Callable[[str], None], closing: bool
                ) -> tuple[FolderWriteResult | None, FolderIntentWrite | None, tuple[str, str] | None]:
        if write.correction is not None:
            removed = self._report_correction(write.correction)
            return (FolderWriteResult.SUPERSEDED if removed and not write.retire_previous else FolderWriteResult.FAILED,
                    None, None)
        if write.future.cancelled():
            return FolderWriteResult.FAILED, None, None
        try:
            receipt, custody = write.future.result()
        except (OSError, ValueError, TypeError):
            self._warn("Could not save folder restart intent")
            receipt, custody = None, True
        invalid_restore = write.retire_previous and write.kind is FolderWriteKind.RESTORE
        try:
            admitted = custody and not invalid_restore and current(write.launch)
        except Exception:
            self._warn("Could not verify folder restart intent authority")
            admitted = False
        if admitted:
            if receipt is not None:
                previous = self._persist.folder_resume_intents.get(file_id)
                self._persist.join_folder_intent(receipt)
                return FolderWriteResult.JOINED, receipt, previous
            if not write.retire_previous or write.kind is not FolderWriteKind.STOP:
                return FolderWriteResult.UNWRITTEN, None, None
            # The prior saved identity can no longer be replayed, even if Stop failed.
            with self._persist.state_transaction():
                previous = self._persist.folder_resume_intents.pop(file_id, None)
        elif receipt is not None:
            previous = None
            self._persist.discard_folder_intent(receipt)
        else:
            return FolderWriteResult.SUPERSEDED, None, None
        write.correction = self._save_correction(write.target)
        removed = self._report_correction(write.correction) if closing else True
        if receipt is None and (not closing or previous is not None):
            if removed:
                try:
                    retire(file_id)
                except Exception:
                    self._warn("Could not retire saved folder presentation")
            elif previous is not None:
                with self._persist.state_transaction():
                    self._persist.folder_resume_intents.setdefault(file_id, previous)
        if not closing:
            return None, None, None
        return (FolderWriteResult.FAILED if receipt is None else FolderWriteResult.SUPERSEDED), None, None
