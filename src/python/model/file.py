# Copyright 2017, Inderpreet Singh, All rights reserved.

from collections.abc import Iterable, Iterator
from datetime import datetime
from enum import Enum
import json
from json.encoder import encode_basestring_ascii
from threading import Lock
from typing import Optional, List, TypeVar, cast
import copy
import os
import time


_SnapshotTimestamp = TypeVar("_SnapshotTimestamp", bound=datetime | float | None)


class _DeferredChildren:
    """A private settled render, never a live row or a caller-owned list."""

    __slots__ = ("template", "guard")

    def __init__(self, template: "ModelFile"):
        self.template = template
        self.guard = Lock()

    def __len__(self) -> int:
        return self.template.child_count

    def __iter__(self) -> Iterator["ModelFile"]:
        # Only recursive comparison and private snapshot copying can read
        # these directly. Public access must first bind fresh parents.
        return self.template.iter_children()


class ModelFile:
    """
    Represents a file or directory
    The information in this object may be inconsistent. E.g. the size of a directory
    may not match the sum of its children. This is allowed as a source may have
    updated only certain levels in the hierarchy. Specifically for this example,
    an Lftp status provides local sizes for a downloading directory but not its
    children.
    """
    class State(Enum):
        DEFAULT = 0
        DOWNLOADING = 1
        QUEUED = 2
        DOWNLOADED = 3
        DELETED = 4
        EXTRACTING = 5
        EXTRACTED = 6
        VALIDATING = 7
        VALIDATED = 8
        CORRUPT = 9
        MOVE_FAILED = 10

    __slots__ = (
        "__name",
        "__flags",
        "__state",
        "__remote_size",
        "__local_size",
        "__local_created_timestamp",
        "__local_modified_timestamp",
        "__remote_created_timestamp",
        "__remote_modified_timestamp",
        "__runtime",
        "__update_timestamp",
        "__children",
        "__parent",
        "__path_pair_id",
        "__path_pair_name",
    )
    __DIR, __REMOTE_PRESENT, __LOCAL_PRESENT, __REMOTE_CONTENT = 1, 2, 4, 8
    __REMOTE_PRESENT_EXPLICIT, __LOCAL_PRESENT_EXPLICIT, __REMOTE_CONTENT_EXPLICIT = 16, 32, 64

    def __init__(self, name: str, is_dir: bool):
        self.__name = name  # file or folder name
        self.__flags = self.__DIR if is_dir else 0
        self.__state = ModelFile.State.DEFAULT  # status
        self.__remote_size: Optional[int] = None  # remote size in bytes, None if file does not exist
        self.__local_size: Optional[int] = None  # local size in bytes, None if file does not exist
        # Presence is intentionally independent from sizes: a zero-byte file is
        # present, while a directory can exist without any transferable files.
        self.__local_created_timestamp: Optional[datetime] = None
        self.__local_modified_timestamp: Optional[datetime] = None
        self.__remote_created_timestamp: Optional[datetime] = None
        self.__remote_modified_timestamp: Optional[datetime] = None
        self.__runtime: Optional[dict[str, object]] = None
        # timestamp of the latest update
        # Note: timestamp is not part of equality operator
        self.__update_timestamp: datetime | float = time.time()
        # Most files are leaves.  Allocate a mutable list only for directories
        # that actually receive children; public snapshots still return lists.
        self.__children: List[ModelFile] | _DeferredChildren | None = None
        self.__parent: Optional[ModelFile] = None  # direct predecessor
        self.__path_pair_id: Optional[str] = None
        self.__path_pair_name: Optional[str] = None

    def __flag(self, flag: int) -> bool:
        return bool(self.__flags & flag)

    def __set_flag(self, flag: int, value: bool) -> None:
        self.__flags = self.__flags | flag if value else self.__flags & ~flag

    def __runtime_value(self, key: str, default: object = None) -> object:
        return default if self.__runtime is None else self.__runtime.get(key, default)

    def __set_runtime(self, key: str, value: object, default: object = None) -> None:
        if value is default or type(value) is type(default) and value == default:
            if self.__runtime is not None:
                self.__runtime.pop(key, None)
                if not self.__runtime:
                    self.__runtime = None
            return
        if self.__runtime is None:
            self.__runtime = {}
        self.__runtime[key] = value

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ModelFile):
            return NotImplemented
        # disregard in comparisons:
        #   timestamp: we don't care about it
        #   parent: semantics are to check self and children only
        #   children: check these manually for easier debugging
        if self.__comparison_attributes() != other.__comparison_attributes():
            return False
        if self.__runtime != other.__runtime and self.__runtime_attributes() != other.__runtime_attributes():
            return False
        if not self.__children:
            return not other.__children

        # A custom comparator may retain its operand. Give it a detached
        # child with the correct parent, never a private template row.
        if isinstance(self.__children, _DeferredChildren) and other.__has_custom_children():
            self.__owned_children()
        if isinstance(other.__children, _DeferredChildren) and self.__has_custom_children():
            other.__owned_children()
        my_children = self.__children or ()
        other_children = other.__children or ()
        if len(my_children) != len(other_children):
            return False
        my_children_dict = {f.name: f for f in my_children}
        other_children_dict = {f.name: f for f in other_children}
        if my_children_dict.keys() != other_children_dict.keys():
            return False
        for name in my_children_dict.keys():
            if my_children_dict[name] != other_children_dict[name]:
                return False

        return True

    def __has_custom_children(self) -> bool:
        for child in self.__children or ():
            if type(child) is not ModelFile or (child.__children and child.__has_custom_children()):
                return True
        return False

    def __repr__(self) -> str:
        return str(self.__diagnostic_attributes())

    def detached_snapshot(self) -> "ModelFile":
        """Copy the file graph for a listener without sharing live model state."""
        return self.__copy_snapshot(self, {}, [])

    def copy_render_tree(self) -> "ModelFile":
        """Clone a private settled tree. Only immutable scan values may be shared."""
        if self.__parent is not None:
            return self.detached_snapshot()
        try:
            return self.__copy_render_node(None)
        except TypeError:
            # A subclass, custom timestamp, or mutable runtime payload needs
            # the full graph copier, including its alias and parent handling.
            return self.detached_snapshot()

    def _capture_local_template(self) -> Optional["ModelFile"]:
        """Only plain rows with immutable scan values may defer child copies."""
        try:
            return self.__copy_render_node(None)
        except TypeError:
            return None

    def _copy_local_template(self) -> "ModelFile":
        """Only for the cache's private, detached Local-only template."""
        return self.__copy_render_node(None, defer_children=True)

    def __copy_render_node(self, parent: Optional["ModelFile"], *, defer_children: bool = False) -> "ModelFile":
        if type(self) is not ModelFile or type(self.__name) is not str:
            raise TypeError
        row = object.__new__(ModelFile)
        row.__name = self.__name
        row.__flags = self.__flags
        row.__state = self.__state
        row.__remote_size = self.__remote_size
        row.__local_size = self.__local_size
        row.__path_pair_id = self.__path_pair_id
        row.__path_pair_name = self.__path_pair_name
        for value in (self.__local_created_timestamp, self.__local_modified_timestamp,
                      self.__remote_created_timestamp, self.__remote_modified_timestamp, self.__update_timestamp):
            if value is not None and type(value) is not float and not (type(value) is datetime and value.tzinfo is None):
                raise TypeError
        row.__local_created_timestamp = self.__local_created_timestamp
        row.__local_modified_timestamp = self.__local_modified_timestamp
        row.__remote_created_timestamp = self.__remote_created_timestamp
        row.__remote_modified_timestamp = self.__remote_modified_timestamp
        row.__update_timestamp = self.__update_timestamp
        runtime = self.__runtime
        if runtime is not None:
            for value in runtime.values():
                if type(value) not in (int, float, bool, str) and not (type(value) is datetime and value.tzinfo is None):
                    raise TypeError
        row.__runtime = runtime.copy() if runtime is not None else None
        row.__parent = parent
        if defer_children and self.__children:
            row.__children = _DeferredChildren(self)
        else:
            row.__children = None if self.__children is None else [
                child.__copy_render_node(row) for child in self.__children
            ]
        return row

    def __owned_children(self) -> List["ModelFile"] | None:
        children = self.__children
        if not isinstance(children, _DeferredChildren):
            return children
        # Independent rows never share a guard. A racing reader must see
        # one complete graph, including parent links, or no change at all.
        with children.guard:
            if self.__children is children:
                owned = children.template.copy_render_tree().get_children()
                for child in owned:
                    child.__parent = self
                self.__children = owned
            return cast(Optional[List[ModelFile]], self.__children)

    def __getstate__(self):
        # Copy and pickle retain the ordinary graph, never a template or lock.
        self.__owned_children()
        return object.__getstate__(self)

    def iter_child_presentations(self) -> Iterator["ModelFile"]:
        """Read direct display fields only, without expanding a settled subtree."""
        children = self.__children
        if isinstance(children, _DeferredChildren):
            return (child._copy_local_template() for child in children)
        return self.iter_children()

    @staticmethod
    def __copy_snapshot_timestamp(
            value: _SnapshotTimestamp, memo: dict[int, object], retained_dates: list[datetime],
    ) -> _SnapshotTimestamp:
        if value is None or type(value) is float:
            return value
        if type(value) is datetime and value.tzinfo is None:
            key = id(value)
            if key not in memo:
                memo[key] = value.replace()
                # Keep originals alive for the lifetime of their memo keys.
                retained_dates.append(value)
            return cast(_SnapshotTimestamp, memo[key])
        return copy.deepcopy(value, memo)

    @staticmethod
    def __copy_snapshot(
            file: "ModelFile", memo: dict[int, object], retained_dates: list[datetime],
    ) -> "ModelFile":
        key = id(file)
        previous = memo.get(key)
        if previous is not None:
            return cast(ModelFile, previous)
        if type(file) is not ModelFile:
            return copy.deepcopy(file, memo)

        snapshot = object.__new__(ModelFile)
        memo[key] = snapshot
        name = file.__name
        snapshot.__name = name if type(name) is str else copy.deepcopy(name, memo)
        snapshot.__flags = file.__flags
        snapshot.__state = file.__state
        snapshot.__remote_size = file.__remote_size
        snapshot.__local_size = file.__local_size
        copy_timestamp = ModelFile.__copy_snapshot_timestamp
        snapshot.__local_created_timestamp = copy_timestamp(file.__local_created_timestamp, memo, retained_dates)
        snapshot.__local_modified_timestamp = copy_timestamp(file.__local_modified_timestamp, memo, retained_dates)
        snapshot.__remote_created_timestamp = copy_timestamp(file.__remote_created_timestamp, memo, retained_dates)
        snapshot.__remote_modified_timestamp = copy_timestamp(file.__remote_modified_timestamp, memo, retained_dates)
        snapshot.__runtime = copy.deepcopy(file.__runtime, memo) if file.__runtime is not None else None
        snapshot.__update_timestamp = copy_timestamp(file.__update_timestamp, memo, retained_dates)
        snapshot.__path_pair_id = file.__path_pair_id
        snapshot.__path_pair_name = file.__path_pair_name
        parent = file.__parent
        snapshot.__parent = None if parent is None else ModelFile.__copy_snapshot(parent, memo, retained_dates)
        children = file.__owned_children()
        snapshot.__children = None if children is None else [
            ModelFile.__copy_snapshot(child, memo, retained_dates) for child in children
        ]
        return snapshot

    def __comparison_attributes(self) -> tuple[object, ...]:
        """Compare packed visible fields, excluding timestamps of updates and presence bookkeeping."""
        visible = self.__DIR | self.__REMOTE_PRESENT | self.__LOCAL_PRESENT | self.__REMOTE_CONTENT
        return (
            self.__name, self.__flags & visible, self.__state, self.__remote_size, self.__local_size,
            self.__local_created_timestamp, self.__local_modified_timestamp,
            self.__remote_created_timestamp, self.__remote_modified_timestamp,
            self.__path_pair_id, self.__path_pair_name,
        )

    def __runtime_attributes(self) -> tuple[object, ...]:
        # Preserve default-value semantics and exclude checkpoint bookkeeping.
        return (
            self.transferred_size, self.display_size_total, self.display_transferred_size,
            self.download_progress, self.downloading_speed, self.eta, self.is_extractable, self.is_stoppable,
            self.current_child_active, self.explicitly_stopped, self.complete_local_coverage, self.fresh_queue,
            self.downloaded_timestamp, self.validation_progress, self.validation_error, self.corrupt_chunks,
            self.final_move_succeeded, self.final_move_pending, self.final_move_active,
        )

    def __diagnostic_attributes(self) -> dict[str, object]:
        return {
            "_ModelFile__name": self.__name,
            "_ModelFile__is_dir": self.is_dir,
            "_ModelFile__state": self.__state,
            "_ModelFile__remote_size": self.__remote_size,
            "_ModelFile__local_size": self.__local_size,
            "_ModelFile__remote_present": self.remote_present,
            "_ModelFile__local_present": self.local_present,
            "_ModelFile__remote_has_transferable_content": self.remote_has_transferable_content,
            "_ModelFile__remote_presence_explicit": self.__flag(self.__REMOTE_PRESENT_EXPLICIT),
            "_ModelFile__local_presence_explicit": self.__flag(self.__LOCAL_PRESENT_EXPLICIT),
            "_ModelFile__remote_content_explicit": self.__flag(self.__REMOTE_CONTENT_EXPLICIT),
            "_ModelFile__transferred_size": self.transferred_size,
            "_ModelFile__display_size_total": self.display_size_total,
            "_ModelFile__display_transferred_size": self.display_transferred_size,
            "_ModelFile__download_progress": self.download_progress,
            "_ModelFile__downloading_speed": self.downloading_speed,
            "_ModelFile__eta": self.eta,
            "_ModelFile__is_extractable": self.is_extractable,
            "_ModelFile__is_stoppable": self.is_stoppable,
            "_ModelFile__explicitly_stopped": self.explicitly_stopped,
            "_ModelFile__complete_local_coverage": self.complete_local_coverage,
            "_ModelFile__local_created_timestamp": self.__local_created_timestamp,
            "_ModelFile__local_modified_timestamp": self.__local_modified_timestamp,
            "_ModelFile__remote_created_timestamp": self.__remote_created_timestamp,
            "_ModelFile__remote_modified_timestamp": self.__remote_modified_timestamp,
            "_ModelFile__downloaded_timestamp": self.downloaded_timestamp,
            "_ModelFile__validation_progress": self.validation_progress,
            "_ModelFile__validation_error": self.validation_error,
            "_ModelFile__corrupt_chunks": self.corrupt_chunks,
            "_ModelFile__final_move_succeeded": self.final_move_succeeded,
            "_ModelFile__final_move_pending": self.final_move_pending,
            "_ModelFile__final_move_active": self.final_move_active,
            "_ModelFile__update_timestamp": self.update_timestamp,
            "_ModelFile__children": self.__owned_children() or [],
            "_ModelFile__parent": self.__parent,
            "_ModelFile__path_pair_id": self.__path_pair_id,
            "_ModelFile__path_pair_name": self.__path_pair_name,
        }

    @property
    def name(self) -> str: return self.__name

    @property
    def is_dir(self) -> bool: return self.__flag(self.__DIR)

    @property
    def state(self) -> State: return self.__state

    @state.setter
    def state(self, state: State):
        if type(state) != ModelFile.State:
            raise TypeError
        self.__state = state

    @property
    def remote_size(self) -> Optional[int]: return self.__remote_size

    @remote_size.setter
    def remote_size(self, remote_size: Optional[int]):
        if type(remote_size) == int:
            if remote_size < 0:
                raise ValueError
            self.__remote_size = remote_size
        elif remote_size is None:
            self.__remote_size = remote_size
        else:
            raise TypeError
        if not self.__flag(self.__REMOTE_PRESENT_EXPLICIT):
            self.__set_flag(self.__REMOTE_PRESENT, remote_size is not None)
        if not self.__flag(self.__REMOTE_CONTENT_EXPLICIT):
            # Directly assembled compatibility objects may only carry a
            # positive directory size; treat that as content-bearing. The
            # model builder sets an explicit recursive signal for scanned
            # trees, including genuinely empty directories.
            self.__set_flag(self.__REMOTE_CONTENT, remote_size is not None and (not self.is_dir or remote_size > 0))

    @property
    def remote_present(self) -> bool: return self.__flag(self.__REMOTE_PRESENT)

    @remote_present.setter
    def remote_present(self, remote_present: bool):
        if type(remote_present) is not bool:
            raise TypeError
        self.__set_flag(self.__REMOTE_PRESENT_EXPLICIT, True)
        self.__set_flag(self.__REMOTE_PRESENT, remote_present)

    @property
    def local_present(self) -> bool: return self.__flag(self.__LOCAL_PRESENT)

    @local_present.setter
    def local_present(self, local_present: bool):
        if type(local_present) is not bool:
            raise TypeError
        self.__set_flag(self.__LOCAL_PRESENT_EXPLICIT, True)
        self.__set_flag(self.__LOCAL_PRESENT, local_present)

    @property
    def remote_has_transferable_content(self) -> bool:
        return self.__flag(self.__REMOTE_CONTENT)

    @remote_has_transferable_content.setter
    def remote_has_transferable_content(self, value: bool):
        if type(value) is not bool:
            raise TypeError
        self.__set_flag(self.__REMOTE_CONTENT_EXPLICIT, True)
        self.__set_flag(self.__REMOTE_CONTENT, value)

    @property
    def local_size(self) -> Optional[int]: return self.__local_size

    @local_size.setter
    def local_size(self, local_size: Optional[int]):
        if type(local_size) == int:
            if local_size < 0:
                raise ValueError
            self.__local_size = local_size
        elif local_size is None:
            self.__local_size = local_size
        else:
            raise TypeError
        if not self.__flag(self.__LOCAL_PRESENT_EXPLICIT):
            self.__set_flag(self.__LOCAL_PRESENT, local_size is not None)

    @property
    def transferred_size(self) -> Optional[int]: return self.__runtime_value("transferred_size")  # type: ignore[return-value]

    @transferred_size.setter
    def transferred_size(self, transferred_size: Optional[int]):
        if type(transferred_size) == int:
            if transferred_size < 0:
                raise ValueError
            self.__set_runtime("transferred_size", transferred_size)
        elif transferred_size is None:
            self.__set_runtime("transferred_size", transferred_size)
        else:
            raise TypeError

    @property
    def display_size_total(self) -> Optional[int]: return self.__runtime_value("display_size_total")  # type: ignore[return-value]

    @display_size_total.setter
    def display_size_total(self, size: Optional[int]):
        if type(size) == int and size >= 0 or size is None:
            self.__set_runtime("display_size_total", size)
        else:
            raise TypeError

    @property
    def display_transferred_size(self) -> Optional[int]: return self.__runtime_value("display_transferred_size")  # type: ignore[return-value]

    @display_transferred_size.setter
    def display_transferred_size(self, size: Optional[int]):
        if type(size) == int and size >= 0 or size is None:
            self.__set_runtime("display_transferred_size", size)
        else:
            raise TypeError

    @property
    def download_progress(self) -> Optional[int]: return self.__runtime_value("download_progress")  # type: ignore[return-value]

    @download_progress.setter
    def download_progress(self, download_progress: Optional[int]):
        if type(download_progress) == int:
            if download_progress < 0 or download_progress > 100:
                raise ValueError
            self.__set_runtime("download_progress", download_progress)
        elif download_progress is None:
            self.__set_runtime("download_progress", download_progress)
        else:
            raise TypeError

    @property
    def downloading_speed(self) -> Optional[int]: return self.__runtime_value("downloading_speed")  # type: ignore[return-value]

    @downloading_speed.setter
    def downloading_speed(self, downloading_speed: Optional[int]):
        if type(downloading_speed) == int:
            if downloading_speed < 0:
                raise ValueError
            self.__set_runtime("downloading_speed", downloading_speed)
        elif downloading_speed is None:
            self.__set_runtime("downloading_speed", downloading_speed)
        else:
            raise TypeError

    @property
    def update_timestamp(self) -> datetime:
        return self.__update_timestamp if isinstance(self.__update_timestamp, datetime) else datetime.fromtimestamp(self.__update_timestamp)

    @update_timestamp.setter
    def update_timestamp(self, update_timestamp: datetime):
        if type(update_timestamp) != datetime:
            raise TypeError
        self.__update_timestamp = update_timestamp

    @property
    def eta(self) -> Optional[int]: return self.__runtime_value("eta")  # type: ignore[return-value]

    @eta.setter
    def eta(self, eta: Optional[int]):
        if type(eta) == int:
            if eta < 0:
                raise ValueError
            self.__set_runtime("eta", eta)
        elif eta is None:
            self.__set_runtime("eta", eta)
        else:
            raise TypeError

    @property
    def is_extractable(self) -> bool: return self.__runtime_value("is_extractable", False)  # type: ignore[return-value]

    @is_extractable.setter
    def is_extractable(self, is_extractable: bool):
        self.__set_runtime("is_extractable", is_extractable, False)

    @property
    def is_stoppable(self) -> bool: return self.__runtime_value("is_stoppable", False)  # type: ignore[return-value]

    @is_stoppable.setter
    def is_stoppable(self, is_stoppable: bool):
        self.__set_runtime("is_stoppable", is_stoppable, False)

    @property
    def explicitly_stopped(self) -> bool: return self.__runtime_value("explicitly_stopped", False)  # type: ignore[return-value]

    @explicitly_stopped.setter
    def explicitly_stopped(self, explicitly_stopped: bool):
        self.__set_runtime("explicitly_stopped", explicitly_stopped, False)

    @property
    def complete_local_coverage(self) -> bool:
        return self.__runtime_value("complete_local_coverage", False)  # type: ignore[return-value]

    @complete_local_coverage.setter
    def complete_local_coverage(self, complete_local_coverage: bool):
        self.__set_runtime("complete_local_coverage", complete_local_coverage, False)

    @property
    def current_child_active(self) -> bool:
        return self.__runtime_value("current_child_active", False)  # type: ignore[return-value]

    @current_child_active.setter
    def current_child_active(self, value: bool):
        if type(value) is not bool:
            raise TypeError
        self.__set_runtime("current_child_active", value, False)

    @property
    def fresh_queue(self) -> bool:
        return self.__runtime_value("fresh_queue", False) is True

    @fresh_queue.setter
    def fresh_queue(self, value: bool):
        self.__set_runtime("fresh_queue", value, False)

    @property
    def resume_checkpoint_present(self) -> bool:
        """Whether the current local source has validated LFTP resume metadata."""
        return self.__runtime_value("resume_checkpoint_present", False)  # type: ignore[return-value]

    @resume_checkpoint_present.setter
    def resume_checkpoint_present(self, resume_checkpoint_present: bool):
        self.__set_runtime("resume_checkpoint_present", resume_checkpoint_present, False)

    @property
    def local_created_timestamp(self) -> datetime | None: return self.__local_created_timestamp

    @local_created_timestamp.setter
    def local_created_timestamp(self, local_created_timestamp: datetime):
        if type(local_created_timestamp) != datetime:
            raise TypeError
        self.__local_created_timestamp = local_created_timestamp

    @property
    def local_modified_timestamp(self) -> datetime | None: return self.__local_modified_timestamp

    @local_modified_timestamp.setter
    def local_modified_timestamp(self, local_modified_timestamp: datetime):
        if type(local_modified_timestamp) != datetime:
            raise TypeError
        self.__local_modified_timestamp = local_modified_timestamp

    @property
    def remote_created_timestamp(self) -> datetime | None: return self.__remote_created_timestamp

    @remote_created_timestamp.setter
    def remote_created_timestamp(self, remote_created_timestamp: datetime):
        if type(remote_created_timestamp) != datetime:
            raise TypeError
        self.__remote_created_timestamp = remote_created_timestamp

    @property
    def remote_modified_timestamp(self) -> datetime | None: return self.__remote_modified_timestamp

    @remote_modified_timestamp.setter
    def remote_modified_timestamp(self, remote_modified_timestamp: datetime):
        if type(remote_modified_timestamp) != datetime:
            raise TypeError
        self.__remote_modified_timestamp = remote_modified_timestamp

    @property
    def downloaded_timestamp(self) -> datetime | None: return self.__runtime_value("downloaded_timestamp")  # type: ignore[return-value]

    @downloaded_timestamp.setter
    def downloaded_timestamp(self, downloaded_timestamp: datetime | None):
        if downloaded_timestamp is not None and type(downloaded_timestamp) != datetime:
            raise TypeError
        self.__set_runtime("downloaded_timestamp", downloaded_timestamp)

    @property
    def validation_progress(self) -> Optional[int]:
        return self.__runtime_value("validation_progress")  # type: ignore[return-value]

    @validation_progress.setter
    def validation_progress(self, validation_progress: Optional[int]):
        if type(validation_progress) == int:
            if validation_progress < 0 or validation_progress > 100:
                raise ValueError
            self.__set_runtime("validation_progress", validation_progress)
        elif validation_progress is None:
            self.__set_runtime("validation_progress", None)
        else:
            raise TypeError

    @property
    def validation_error(self) -> Optional[str]:
        return self.__runtime_value("validation_error")  # type: ignore[return-value]

    @validation_error.setter
    def validation_error(self, validation_error: Optional[str]):
        if validation_error is not None and type(validation_error) != str:
            raise TypeError
        self.__set_runtime("validation_error", validation_error)

    @property
    def corrupt_chunks(self) -> Optional[List[int]]:
        value = self.__runtime_value("corrupt_chunks")
        return None if value is None else copy.copy(value)  # type: ignore[arg-type]

    @corrupt_chunks.setter
    def corrupt_chunks(self, corrupt_chunks: Optional[List[int]]):
        if corrupt_chunks is None:
            self.__set_runtime("corrupt_chunks", None)
            return
        if type(corrupt_chunks) != list or not all(type(chunk) == int and chunk >= 0 for chunk in corrupt_chunks):
            raise TypeError
        self.__set_runtime("corrupt_chunks", copy.copy(corrupt_chunks))

    @property
    def final_move_succeeded(self) -> bool:
        return bool(self.__runtime_value("final_move_succeeded", False))

    @final_move_succeeded.setter
    def final_move_succeeded(self, value: bool):
        if type(value) is not bool:
            raise TypeError
        self.__set_runtime("final_move_succeeded", value, False)

    @property
    def final_move_pending(self) -> bool:
        """Whether an authorized automatic final move is currently in flight."""
        return bool(self.__runtime_value("final_move_pending", False))

    @final_move_pending.setter
    def final_move_pending(self, value: bool):
        if type(value) is not bool:
            raise TypeError
        self.__set_runtime("final_move_pending", value, False)

    @property
    def final_move_active(self) -> bool:
        """Whether the exact current folder move owns private preparation."""
        return bool(self.__runtime_value("final_move_active", False))

    @final_move_active.setter
    def final_move_active(self, value: bool):
        if type(value) is not bool:
            raise TypeError
        self.__set_runtime("final_move_active", value, False)

    @property
    def full_path(self) -> str:
        """Full path including all predecessors"""
        if self.__parent:
            return os.path.join(self.__parent.full_path, self.name)
        return self.name

    @staticmethod
    def build_file_id(full_path: str, path_pair_id: Optional[str]) -> str:
        if path_pair_id is None:
            return full_path
        if type(full_path) is str and type(path_pair_id) is str:
            return f"[{encode_basestring_ascii(path_pair_id)},{encode_basestring_ascii(full_path)}]"
        return json.dumps([path_pair_id, full_path], separators=(",", ":"))

    @property
    def file_id(self) -> str:
        return ModelFile.build_file_id(self.full_path, self.path_pair_id)

    def add_child(self, child_file: "ModelFile", *, _verified_unique: bool = False) -> None:
        """Attach a child in order. The renderer may supply its sibling-name proof."""
        if not self.is_dir:
            raise TypeError("Cannot add child to a non-directory")
        if child_file is self:
            raise ValueError("Cannot add parent as a child")
        children = self.__owned_children()
        if not _verified_unique and child_file.name in (f.name for f in children or ()):
            raise ValueError("Cannot add child more than once")
        if children is None:
            self.__children = children = []
        children.append(child_file)
        child_file.__parent = self

    def get_children(self) -> List["ModelFile"]:
        return list(self.__owned_children() or ())

    @property
    def child_count(self) -> int:
        """Number of direct children without allocating a list snapshot."""
        return len(self.__children) if self.__children is not None else 0

    def iter_children(self) -> Iterator["ModelFile"]:
        # Read-only iterator over the live child list. Do not add or remove
        # children while consuming it; use get_children() if a mutation-tolerant
        # snapshot copy is needed.
        return iter(self.__owned_children() or ())

    @property
    def parent(self) -> Optional["ModelFile"]:
        return self.__parent

    @property
    def path_pair_id(self) -> Optional[str]:
        return self.__path_pair_id

    @path_pair_id.setter
    def path_pair_id(self, path_pair_id: Optional[str]):
        if path_pair_id is not None and type(path_pair_id) != str:
            raise TypeError
        self.__path_pair_id = path_pair_id

    @property
    def path_pair_name(self) -> Optional[str]:
        return self.__path_pair_name

    @path_pair_name.setter
    def path_pair_name(self, path_pair_name: Optional[str]):
        if path_pair_name is not None and type(path_pair_name) != str:
            raise TypeError
        self.__path_pair_name = path_pair_name


def rendered_descendant_matches(
        root: ModelFile, descendants: Iterable[str], file_id: str, *,
        require_unique: bool, child_probes: int | None = None,
) -> tuple[bool, int | None]:
    """Check a rendered path from its selected root without changing the model.

    Queue requires unique children at each level. The marker census uses a
    bounded first-match hint over concrete ModelFiles and handles misses itself.
    The budget charges every sibling in each visited directory.
    """
    file: ModelFile | None = root
    for name in descendants:
        if file is None or (require_unique and not file.is_dir) or (not require_unique and type(file) is not ModelFile):
            return False, child_probes
        if child_probes is not None:
            child_probes -= file.child_count
            if child_probes < 0:
                return False, 0
        matches = (child for child in file.iter_children() if child.name == name)
        file = next(matches, None)
        if require_unique and next(matches, None) is not None:
            return False, child_probes
    found = file is not None and (require_unique or type(file) is ModelFile) and file.file_id == file_id
    return found, child_probes
