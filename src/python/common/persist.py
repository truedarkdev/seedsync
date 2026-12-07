# Copyright 2017, Inderpreet Singh, All rights reserved.

import glob
import logging
import os
import shutil
import tempfile
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timedelta
from threading import Lock
from typing import Callable, Iterator, Type, TypeVar

from .error import AppError
from .localization import Localization

_logger = logging.getLogger(__name__)

_BACKUP_DIR_NAME = "backups"
_MAX_BACKUPS = 10
_backup_timestamp_lock = Lock()
_last_backup_timestamp: datetime | None = None


# Source: https://stackoverflow.com/a/39205612/8571324
T_Persist = TypeVar('T_Persist', bound='Persist')
T_Serializable = TypeVar('T_Serializable', bound='Serializable')


class Serializable(ABC):
    """
    Defines a class that is serializable to string.
    The string representation must be human readable (i.e. not pickle)
    """
    @classmethod
    @abstractmethod
    def from_str(cls: Type[T_Serializable], content: str) -> T_Serializable:
        pass

    @abstractmethod
    def to_str(self) -> str:
        pass


class PersistError(AppError):
    """
    Exception indicating persist loading/saving error
    """
    pass


class Persist(Serializable):
    """
    Defines state that should be persisted between runs
    Provides utility methods to persist/load content to/from file
    Concrete implementations need to implement the from_str() and
    to_str() functionality
    """
    @classmethod
    def from_file(cls: Type[T_Persist], file_path: str) -> T_Persist:
        if not os.path.isfile(file_path):
            raise AppError(Localization.Error.MISSING_FILE.format(file_path))
        cls.__chmod_best_effort(file_path)
        with open(file_path, "r") as f:
            return cls.from_str(f.read())

    def to_file(self, file_path: str):
        self._backup_before_replace(file_path)
        with self._prepare_file(file_path, self.to_str) as tmp_path:
            os.replace(tmp_path, file_path)
        self.__chmod_best_effort(file_path)

    @staticmethod
    def _backup_before_replace(file_path: str) -> None:
        dir_name = os.path.dirname(file_path) or "."
        if os.path.isfile(file_path):
            try:
                Persist.__backup_file(file_path, dir_name)
            except OSError as e:
                _logger.error("Failed to back up %s in %s: %s", file_path, dir_name, e)

            if os.name == "posix":
                Persist.__chmod_best_effort(file_path)

    @staticmethod
    @contextmanager
    def _prepare_file(file_path: str, serialize: Callable[[], str]) -> Iterator[str]:
        """Prepare private bytes in the destination directory for atomic replacement."""
        dir_name = os.path.dirname(file_path) or "."
        fd, tmp_path = tempfile.mkstemp(dir=dir_name, prefix=".tmp_persist_")
        try:
            stream = os.fdopen(fd, "w")
            fd = None
            with stream:
                if os.name == "posix":
                    os.fchmod(stream.fileno(), 0o600)
                stream.write(serialize())
            yield tmp_path
        finally:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    @classmethod
    @abstractmethod
    def from_str(cls: Type[T_Persist], content: str) -> T_Persist:
        pass

    @abstractmethod
    def to_str(self) -> str:
        pass

    @staticmethod
    def __chmod_best_effort(file_path: str, mode: int = 0o600) -> None:
        if os.name != "posix":
            return
        try:
            os.chmod(file_path, mode)
        except (PermissionError, OSError):
            # Some filesystems, such as Windows bind mounts in Docker, do not
            # support chmod. Preserve the best-effort hardening without
            # aborting persistence operations.
            return

    @staticmethod
    def __backup_file(file_path: str, dir_name: str) -> None:
        global _last_backup_timestamp
        backup_dir = os.path.join(dir_name, _BACKUP_DIR_NAME)
        os.makedirs(backup_dir, exist_ok=True)
        Persist.__chmod_best_effort(backup_dir, 0o700)

        base_name = os.path.basename(file_path)
        name, ext = os.path.splitext(base_name)
        # Concurrent preparations may back up at the same clock tick. Reserve
        # distinct names without holding a lock during the copy or pruning.
        with _backup_timestamp_lock:
            now = datetime.now()
            if _last_backup_timestamp is not None and now <= _last_backup_timestamp:
                now = _last_backup_timestamp + timedelta(microseconds=1)
            _last_backup_timestamp = now
        timestamp = now.strftime("%Y-%m-%dT%H-%M-%S-%f")
        backup_path = os.path.join(backup_dir, "{}-{}{}".format(name, timestamp, ext))

        shutil.copy2(file_path, backup_path)
        Persist.__chmod_best_effort(backup_path)
        Persist.__prune_backups(backup_dir, name, ext)

    @staticmethod
    def __prune_backups(backup_dir: str, name: str, ext: str) -> None:
        pattern = os.path.join(
            backup_dir,
            "{}-????-??-??T??-??-??-??????{}".format(glob.escape(name), glob.escape(ext))
        )
        backups = sorted(glob.glob(pattern))
        for old_backup in backups[:-_MAX_BACKUPS]:
            try:
                os.remove(old_backup)
            except OSError:
                pass
