# Copyright 2017, Inderpreet Singh, All rights reserved.

import json
import logging
import math
import os
import re
import uuid
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from itertools import count
from threading import Event, Lock
from typing import Callable, Iterator, cast

from common import Constants, Persist, PersistError, overrides
from model import ModelFile

from .observed_lock import ObservedLock, lock_caller_site
from .persist_keys import KEY_SEP


@dataclass(eq=False, frozen=True)
class FolderIntentWrite:
    file_id: str
    identity: tuple[str, str] | None
    stop: tuple[str, bool] | None = None
    settled: Event = field(default_factory=Event)


@dataclass(frozen=True)
class _PersistReplacement:
    order: int = 0
    unjoined_folders: tuple[FolderIntentWrite, ...] = ()


_NO_REPLACEMENT = _PersistReplacement()


class ControllerPersist(Persist):
    """Persisted controller state, with a one-time canonical ID boundary."""

    __KEY_DOWNLOADED_FILE_NAMES = "downloaded"
    __KEY_DOWNLOADED_TIMESTAMPS = "downloaded_timestamps"
    __KEY_EXTRACTED_FILE_NAMES = "extracted"
    __KEY_STOPPED_FILE_NAMES = "stopped"
    __KEY_MOVE_FAILURE_COUNTS = "move_failure_counts"
    __KEY_FINAL_MOVE_SUCCEEDED = "final_move_succeeded"
    __KEY_RESUME_SOURCES = "resume_sources"
    __KEY_FOLDER_RESUME_INTENTS = "folder_resume_intents"
    __KEY_DISPLAY_PROGRESS_FLOORS = "display_progress_floors"
    __KEY_MARKER_IDENTITY_MIGRATION = "marker_identity_migration"
    __MARKER_IDENTITY_PHASE_ONE = 1
    __MARKER_IDENTITY_PHASE_TWO = 2

    def __init__(self):
        self.__lock = ObservedLock("persist_state", logging.getLogger(__name__), reentrant=True)
        self.__write_order = count(1)
        self.__replace_lock = Lock()
        self.__replacements: dict[str, _PersistReplacement] = {}
        self.downloaded_file_names: set[str] = set()
        self.downloaded_timestamps: dict[str, float] = {}
        self.extracted_file_names: set[str] = set()
        self.stopped_file_names: set[str] = set()
        self.move_failure_counts: dict[str, int] = {}
        self.final_move_succeeded_file_names: set[str] = set()
        # File-only source identity for GET/PGET continuation.  Keys are the
        # same canonical ModelFile IDs used by every other controller marker;
        # values are (remote size, portable whole-second raw mtime).
        self.resume_source_identities: dict[str, tuple[int, int]] = {}
        # A normal directory Queue is distinct from an individual PGET start.
        # The digests bind the admitted remote tree and the configured pair.
        self.folder_resume_intents: dict[str, tuple[str, str]] = {}
        # Presentation-only active-transfer floors.  Unlike resume sources,
        # these never authorize Queue, completion, or a final move.
        # Values are (root bytes, percent, source size, source mtime,
        # current PGET subset total).
        self.display_progress_floors: dict[str, tuple[int, int, int, int, int]] = {}
        self.__marker_identity_migration = 0

    def state_lock_for_monitor(self, logger: logging.Logger) -> ObservedLock:
        self.__lock.set_logger(logger)
        return self.__lock

    def state_transaction(self) -> AbstractContextManager[None]:
        return self.__state_transaction(lock_caller_site())

    @contextmanager
    def __state_transaction(self, site: str) -> Iterator[None]:
        self.__lock.acquire(site=site)
        try:
            yield
        finally:
            self.__lock.release()

    def try_state_transaction(self) -> AbstractContextManager[bool]:
        return self.__try_state_transaction(lock_caller_site())

    @contextmanager
    def __try_state_transaction(self, site: str) -> Iterator[bool]:
        acquired = self.__lock.acquire(blocking=False, site=site)
        try:
            yield acquired
        finally:
            if acquired:
                self.__lock.release()

    @overrides(Persist)
    def to_file(self, file_path: str) -> None:
        self.__write_file(file_path)

    def write_folder_intent(self, file_path: str, folder: FolderIntentWrite) -> FolderIntentWrite:
        """Return the exact edit only after its ordered state-file replacement."""
        self.__write_file(file_path, folder)
        return folder

    def write_current_folder_intent(
            self, file_path: str, folder: FolderIntentWrite, current: Callable[[], bool],
    ) -> FolderIntentWrite | None:
        """Publish only while the caller's causal revision still owns the edit."""
        return folder if self.__write_file(file_path, folder, current=current) else None

    def try_folder_intent_write(
            self, file_path: str, folder: FolderIntentWrite,
            permit: Callable[[Callable[[], bool]], bool],
    ) -> bool:
        """Prepare ordered bytes before the caller checks and commits its scoped authority."""
        return self.__write_file(file_path, folder, permit)

    def join_folder_intent(self, folder: FolderIntentWrite) -> None:
        with self.state_transaction():
            self.__apply_folder_write(folder, self.folder_resume_intents, self.stopped_file_names)
            folder.settled.set()

    @staticmethod
    def __apply_folder_write(
            folder: FolderIntentWrite, intents: dict[str, tuple[str, str]], stopped: set[str],
    ) -> None:
        if folder.identity is None:
            intents.pop(folder.file_id, None)
        else:
            intents[folder.file_id] = folder.identity
        if folder.stop is not None:
            stopped_id, marked = folder.stop
            if marked:
                stopped.add(stopped_id)
            else:
                stopped.discard(stopped_id)

    def discard_folder_intent(self, folder: FolderIntentWrite) -> None:
        # A later ordered replacement excludes this unjoined receipt. The
        # caller owns the scoped reservation until that replacement settles.
        with self.state_transaction():
            folder.settled.set()

    def __write_file(
            self, file_path: str, folder: FolderIntentWrite | None = None,
            permit: Callable[[Callable[[], bool]], bool] | None = None,
            *, current: Callable[[], bool] | None = None,
    ) -> bool:
        file_path = os.path.abspath(file_path)
        destination = os.path.normcase(file_path)
        while True:
            if current is not None and not current():
                return False
            with self.state_transaction():
                order = next(self.__write_order)
                published = self.__replacements.get(destination, _NO_REPLACEMENT).unjoined_folders
                carried = tuple(receipt for receipt in published if not receipt.settled.is_set())
                pending = carried + (folder,) if folder is not None else carried
                snapshot = self.__snapshot(pending)
            # The Controller joins successful writes on a later tick. Carry
            # that exact record across periodic saves until the join, and
            # rebuild if a different writer committed a folder since capture.
            with self._prepare_file(file_path, lambda: self.__encode(snapshot)) as prepared:
                while True:
                    with self.__replace_lock:
                        previous = self.__replacements.get(destination, _NO_REPLACEMENT)
                        if folder is None and order <= previous.order:
                            return True
                        if order <= previous.order or published != previous.unjoined_folders:
                            break
                    self._backup_before_replace(file_path)
                    superseded = False

                    def replace_current() -> bool:
                        nonlocal superseded
                        if not self.__replace_lock.acquire(blocking=permit is None):
                            return False
                        try:
                            if previous is not self.__replacements.get(destination, _NO_REPLACEMENT):
                                return False
                            # A newer revision that starts after this decision can only
                            # publish after this replacement releases the persistence lock.
                            if current is not None and not current():
                                superseded = True
                                return False
                            os.replace(prepared, file_path)
                            self.__replacements[destination] = _PersistReplacement(order, pending)
                            return True
                        finally:
                            self.__replace_lock.release()

                    if permit is not None:
                        return permit(replace_current)
                    if replace_current():
                        return True
                    if superseded:
                        return False

    @staticmethod
    def _read_string_set(value: object, field_name: str) -> set[str]:
        if not isinstance(value, list):
            raise TypeError("{} must be an array of strings".format(field_name))
        items = cast(list[object], value)
        if not all(isinstance(item, str) for item in items):
            raise TypeError("{} must be an array of strings".format(field_name))
        return set(cast(list[str], items))

    @staticmethod
    def _canonical_file_id(key: str, default_path_pair_id: str | None) -> str | None:
        """Convert legacy keys only at this startup persistence boundary."""
        try:
            parsed = json.loads(key)
        except (TypeError, ValueError):
            parsed = None
        if (
            isinstance(parsed, list)
            and len(parsed) == 2
            and isinstance(parsed[0], str)
            and isinstance(parsed[1], str)
            and key == ModelFile.build_file_id(parsed[1], parsed[0])
        ):
            return key
        if KEY_SEP in key:
            path_pair_id, name = key.split(KEY_SEP, 1)
            return ModelFile.build_file_id(name, path_pair_id) if path_pair_id else None
        # Only the UUID-colon form was a legacy scope encoding. A regular
        # filename containing a colon must remain unambiguous input, not scope.
        if len(key) > 37 and key[36] == ":":
            try:
                uuid.UUID(key[:36])
            except ValueError:
                pass
            else:
                return ModelFile.build_file_id(key[37:], key[:36])
        # Bare history is unsafe after path pairs exist. It can bind only to
        # the deterministic v0.8.6/default-config Default supplied by caller.
        if default_path_pair_id is not None:
            return ModelFile.build_file_id(key, default_path_pair_id)
        return None

    @classmethod
    def _canonicalize_set(cls, keys: set[str], default_path_pair_id: str | None) -> set[str]:
        return {
            canonical for key in keys
            if (canonical := cls._canonical_file_id(key, default_path_pair_id)) is not None
        }

    @classmethod
    def _canonicalize_counts(
            cls, counts: dict[str, int], default_path_pair_id: str | None) -> dict[str, int]:
        canonical: dict[str, int] = {}
        for key, count in counts.items():
            normalized = cls._canonical_file_id(key, default_path_pair_id)
            if normalized is not None:
                canonical[normalized] = max(canonical.get(normalized, 0), count)
        return canonical

    @classmethod
    def _canonicalize_timestamps(
            cls, timestamps: dict[str, float], default_path_pair_id: str | None
    ) -> dict[str, float]:
        canonical: dict[str, float] = {}
        for key, value in timestamps.items():
            normalized = cls._canonical_file_id(key, default_path_pair_id)
            if normalized is not None:
                # An explicitly canonical key wins over an ambiguous legacy
                # spelling regardless of input order.
                if normalized not in canonical or key == normalized:
                    canonical[normalized] = value
        return canonical

    @classmethod
    def _canonical_resume_source_id(cls, key: str) -> str | None:
        """Accept canonical scoped IDs and the unscoped/default canonical ID.

        Resume sources are written only after a confirmed controller start, so
        a bare key here is not historical path-pair marker input: it is the
        deterministic ModelFile identity for the default Path Pair.
        """
        canonical = cls._canonical_file_id(key, None)
        if canonical == key:
            return canonical
        if KEY_SEP in key:
            return None
        if len(key) > 37 and key[36] == ":":
            try:
                uuid.UUID(key[:36])
            except ValueError:
                pass
            else:
                return None
        try:
            parsed = json.loads(key)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, list):
            return None
        return key if key == ModelFile.build_file_id(key, None) else None

    def canonicalize_file_identities(self, default_path_pair_id: str | None = None) -> bool:
        """Perform one phase of the restart-safe canonical marker migration.

        A true return requires an immediate ``to_file`` call. ``Persist`` uses
        an atomic replace, so phase one (legacy plus canonical) survives an
        interruption and phase two can safely leave canonical-only data.
        """
        with self.state_transaction():
            if self.__marker_identity_migration >= self.__MARKER_IDENTITY_PHASE_TWO:
                return False
            canonical_sets = tuple(
                self._canonicalize_set(values, default_path_pair_id)
                for values in (
                    self.downloaded_file_names,
                    self.extracted_file_names,
                    self.stopped_file_names,
                    self.final_move_succeeded_file_names,
                )
            )
            canonical_counts = self._canonicalize_counts(self.move_failure_counts, default_path_pair_id)
            canonical_timestamps = self._canonicalize_timestamps(
                self.downloaded_timestamps, default_path_pair_id
            )
            if self.__marker_identity_migration == 0:
                self.downloaded_file_names.update(canonical_sets[0])
                self.downloaded_timestamps.update(canonical_timestamps)
                self.extracted_file_names.update(canonical_sets[1])
                self.stopped_file_names.update(canonical_sets[2])
                self.final_move_succeeded_file_names.update(canonical_sets[3])
                for key, count in canonical_counts.items():
                    self.move_failure_counts[key] = max(self.move_failure_counts.get(key, 0), count)
                self.__marker_identity_migration = self.__MARKER_IDENTITY_PHASE_ONE
                return True
            self.downloaded_file_names = canonical_sets[0]
            self.downloaded_timestamps = canonical_timestamps
            self.extracted_file_names = canonical_sets[1]
            self.stopped_file_names = canonical_sets[2]
            self.final_move_succeeded_file_names = canonical_sets[3]
            self.move_failure_counts = canonical_counts
            self.__marker_identity_migration = self.__MARKER_IDENTITY_PHASE_TWO
            return True

    @classmethod
    @overrides(Persist)
    def from_str(cls: type["ControllerPersist"], content: str) -> "ControllerPersist":
        persist = cls()
        try:
            raw_persist = json.loads(content)
            if not isinstance(raw_persist, dict):
                raise TypeError("controller persist must be an object")
            dct = cast(dict[str, object], raw_persist)
            persist.downloaded_file_names = cls._read_string_set(dct[cls.__KEY_DOWNLOADED_FILE_NAMES], "downloaded")
            raw_timestamps = dct.get(cls.__KEY_DOWNLOADED_TIMESTAMPS, {})
            if not isinstance(raw_timestamps, dict):
                raise TypeError("downloaded_timestamps must be an object")
            persist.downloaded_timestamps = {
                key: float(value)
                for key, value in cast(dict[object, object], raw_timestamps).items()
                if isinstance(key, str)
                and type(value) in (int, float)
                and math.isfinite(float(value))
                and float(value) >= 0
            }
            persist.extracted_file_names = cls._read_string_set(dct[cls.__KEY_EXTRACTED_FILE_NAMES], "extracted")
            persist.stopped_file_names = cls._read_string_set(dct.get(cls.__KEY_STOPPED_FILE_NAMES, []), "stopped")
            raw_counts = dct.get(cls.__KEY_MOVE_FAILURE_COUNTS, {})
            if not isinstance(raw_counts, dict):
                raise TypeError("move_failure_counts must be an object")
            persist.move_failure_counts = {
                key: count for key, count in cast(dict[object, object], raw_counts).items()
                if isinstance(key, str) and key and type(count) is int and 0 <= count <= 4
            }
            persist.final_move_succeeded_file_names = cls._read_string_set(
                dct.get(cls.__KEY_FINAL_MOVE_SUCCEEDED, []), "final_move_succeeded"
            )
            raw_resume_sources = dct.get(cls.__KEY_RESUME_SOURCES, {})
            if not isinstance(raw_resume_sources, dict):
                raise TypeError("resume_sources must be an object")
            resume_source_identities: dict[str, tuple[int, int]] = {}
            for key, value in cast(dict[object, object], raw_resume_sources).items():
                if not isinstance(key, str) or cls._canonical_resume_source_id(key) != key or not isinstance(value, dict):
                    raise TypeError("resume_sources must map strings to source identities")
                size = value.get("size")
                mtime = value.get("mtime")
                if type(size) is not int or size < 0 or type(mtime) is not int or mtime < 0:
                    raise TypeError("resume source identity must contain non-negative integer size and mtime")
                resume_source_identities[key] = (size, mtime)
            persist.resume_source_identities = resume_source_identities
            raw_folders = dct.get(cls.__KEY_FOLDER_RESUME_INTENTS, {})
            if isinstance(raw_folders, dict):
                for key, value in raw_folders.items():
                    if not isinstance(key, str) or not key or cls._canonical_resume_source_id(key) != key or \
                            not isinstance(value, dict):
                        continue
                    source, scope = value.get("source"), value.get("scope")
                    if isinstance(source, str) and isinstance(scope, str) and \
                            re.fullmatch(r"[a-f0-9]{64}", source) and re.fullmatch(r"[a-f0-9]{64}", scope):
                        persist.folder_resume_intents[key] = (source, scope)
            raw_floors = dct.get(cls.__KEY_DISPLAY_PROGRESS_FLOORS, {})
            if not isinstance(raw_floors, dict):
                raise TypeError("display_progress_floors must be an object")
            floors: dict[str, tuple[int, int, int, int, int]] = {}
            for key, value in cast(dict[object, object], raw_floors).items():
                if not isinstance(key, str) or cls._canonical_resume_source_id(key) != key or \
                        not isinstance(value, dict):
                    raise TypeError("display_progress_floors must map canonical IDs to floors")
                fields = tuple(value.get(field) for field in ("bytes", "percent", "size", "mtime", "subset"))
                if not all(type(field) is int for field in fields) or fields[0] <= 0 or \
                        not 0 <= fields[1] <= 99 or fields[2] <= 0 or fields[3] < 0 or \
                        not 0 < fields[4] <= fields[2]:
                    raise TypeError("display progress floor is invalid")
                if fields[0] >= fields[2] or fields[1] != min(99, int(round(fields[0] * 100 / fields[2]))):
                    raise TypeError("display progress floor cannot be terminal")
                floors[key] = cast(tuple[int, int, int, int, int], fields)
            persist.display_progress_floors = floors
            phase = dct.get(cls.__KEY_MARKER_IDENTITY_MIGRATION, 0)
            if type(phase) is not int or phase not in (0, 1, 2):
                raise TypeError("marker_identity_migration must be 0, 1, or 2")
            persist.__marker_identity_migration = phase
            return persist
        except (ValueError, TypeError, KeyError) as e:
            raise PersistError("Error parsing ControllerPersist - {}: {}".format(type(e).__name__, str(e)))

    @overrides(Persist)
    def to_str(self) -> str:
        with self.state_transaction():
            snapshot = self.__snapshot()
        return self.__encode(snapshot)

    @staticmethod
    def __encode(snapshot: dict[str, object]) -> str:
        return json.dumps(snapshot, indent=Constants.JSON_PRETTY_PRINT_INDENT)

    def __snapshot(self, unjoined_folders: tuple[FolderIntentWrite, ...] = ()) -> dict[str, object]:
        intents, stopped = self.folder_resume_intents, self.stopped_file_names
        if unjoined_folders:
            intents, stopped = dict(intents), set(stopped)
            for folder in unjoined_folders:
                self.__apply_folder_write(folder, intents, stopped)
        snapshot: dict[str, object] = {
            self.__KEY_DOWNLOADED_FILE_NAMES: list(self.downloaded_file_names),
            self.__KEY_EXTRACTED_FILE_NAMES: list(self.extracted_file_names),
            self.__KEY_STOPPED_FILE_NAMES: list(stopped),
            self.__KEY_MOVE_FAILURE_COUNTS: dict(self.move_failure_counts),
            self.__KEY_FINAL_MOVE_SUCCEEDED: list(self.final_move_succeeded_file_names),
            self.__KEY_MARKER_IDENTITY_MIGRATION: self.__marker_identity_migration,
        }
        if self.resume_source_identities:
            snapshot[self.__KEY_RESUME_SOURCES] = {
                key: {"size": identity[0], "mtime": identity[1]}
                for key, identity in self.resume_source_identities.items()
            }
        if intents:
            snapshot[self.__KEY_FOLDER_RESUME_INTENTS] = {
                key: {"source": identity[0], "scope": identity[1]}
                for key, identity in intents.items()
            }
        if self.display_progress_floors:
            snapshot[self.__KEY_DISPLAY_PROGRESS_FLOORS] = {
                key: {"bytes": value[0], "percent": value[1], "size": value[2],
                      "mtime": value[3], "subset": value[4]}
                for key, value in self.display_progress_floors.items()
            }
        # Keep old/v0.8.6 files byte-compatible when no completion times
        # have ever been recorded; the field remains optional on disk.
        if self.downloaded_timestamps:
            snapshot[self.__KEY_DOWNLOADED_TIMESTAMPS] = dict(self.downloaded_timestamps)
        return snapshot
