"""Measurements and job scope supplied to SeedSync by transfer engines."""

from __future__ import annotations

from enum import Enum
from typing import Literal, NamedTuple

from .file import ModelFile


class TransferCounters(NamedTuple):
    """One immutable observation. An unavailable measurement is distinct from zero."""

    size_local: int | None
    size_remote: int | None
    percent_local: int | float | None
    speed: int | None
    eta: int | None


class CounterBasis(Enum):
    WHOLE = "whole"
    SELECTED = "selected"
    RECEIVED = "received"
    DESTINATION = "destination"


class TransferKind(Enum):
    # Existing identity tokens also occur in completion and restart evidence.
    STREAM = "get"
    SEGMENTED = "pget"
    FOLDER_WORK = "mirror"
    MEASURED_FILE = "destination_file"
    MEASURED_FOLDER = "destination_folder"

    @property
    def is_folder(self) -> bool:
        return self in FOLDER_KINDS

    def basis(self, reported_size: int | None, source_size: int | None) -> CounterBasis:
        if self in MEASURED_KINDS:
            return CounterBasis.DESTINATION
        if self is TransferKind.FOLDER_WORK:
            # The engine can discover additional members while it runs.
            return CounterBasis.RECEIVED
        if reported_size is not None and source_size is not None and 0 <= reported_size < source_size:
            return CounterBasis.SELECTED
        return CounterBasis.WHOLE


FOLDER_KINDS = frozenset({TransferKind.FOLDER_WORK, TransferKind.MEASURED_FOLDER})
FILE_KINDS = frozenset({TransferKind.STREAM, TransferKind.SEGMENTED, TransferKind.MEASURED_FILE})
MEASURED_KINDS = frozenset({TransferKind.MEASURED_FILE, TransferKind.MEASURED_FOLDER})


class TransferStatus:
    """One job in a poll. A running job can have no current measurement."""

    class State(Enum):
        QUEUED = 0
        RUNNING = 1

    TransferState = TransferCounters

    def __init__(
            self, job_id: int, job_type: TransferKind, state: State, name: str,
            remote_path: str | None = None, local_path: str | None = None,
    ):
        self.id = job_id
        self.type = job_type
        self.state = state
        self._name = name
        self.remote_path = remote_path.strip() if remote_path is not None else None
        self.local_path = local_path.strip() if local_path is not None else None
        # Exact source-relative omissions, distinct from configured globs.
        # None means that no exclusion contract was reported.
        self.excluded_paths: frozenset[str] | None = None
        # Display evidence attached to a detached Queue projection, never a counter.
        self.fresh_queue_size: int | None = None
        self._pair: str | None = None
        self._pair_name: str | None = None
        self._counters = TransferCounters(None, None, None, None, None)
        self._children: dict[str, TransferCounters] = {}

    @property
    def name(self) -> str:
        return self._name

    @name.setter
    def name(self, value: str) -> None:
        if type(value) is not str or not value:
            raise TypeError
        self._name = value

    @property
    def path_pair_id(self) -> str | None:
        return self._pair

    @path_pair_id.setter
    def path_pair_id(self, value: str | None) -> None:
        if value is not None and type(value) is not str:
            raise TypeError
        self._pair = value

    @property
    def path_pair_name(self) -> str | None:
        return self._pair_name

    @path_pair_name.setter
    def path_pair_name(self, value: str | None) -> None:
        if value is not None and type(value) is not str:
            raise TypeError
        self._pair_name = value

    @property
    def file_id(self) -> str:
        return ModelFile.build_file_id(self.name, self.path_pair_id)

    @property
    def total_transfer_state(self) -> TransferCounters:
        return self._counters

    @total_transfer_state.setter
    def total_transfer_state(self, value: TransferCounters) -> None:
        self._require_running()
        self._counters = value

    def _require_running(self) -> None:
        if self.state == self.State.QUEUED:
            raise TypeError("Cannot set transfer state on job of type queue")

    def add_active_file_transfer_state(self, filename: str, transfer_state: TransferCounters) -> None:
        self._require_running()
        self._children[filename] = transfer_state

    def get_active_file_transfer_states(self) -> list[tuple[str, TransferCounters]]:
        return list(self._children.items())

    @property
    def job_correlation(self) -> str:
        from common.breadcrumb_trace import opaque_trace_correlation
        return "transfer-job:" + opaque_trace_correlation(f"transfer.job.v1|{self.id}|{self.type.value}")

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TransferStatus):
            return NotImplemented
        return (self.id == other.id and self.type == other.type and self.state == other.state
                and self.name == other.name and self.excluded_paths == other.excluded_paths
                and self.fresh_queue_size == other.fresh_queue_size
                and self._counters == other._counters and self._children == other._children)


class TransferJob(NamedTuple):
    """A submission with an immediate, adapter-issued job identity."""

    id: int
    kind: str


class TransferExit(NamedTuple):
    """Terminal engine evidence. Even success still needs a placement check."""

    name: str
    pair: str | None
    pair_name: str | None
    identity: tuple[int, str]
    outcome: Literal["succeeded", "cancelled", "failed"]


class TransferPoll(NamedTuple):
    """A poll can establish activity without proving the absence of other jobs."""

    statuses: list[TransferStatus]
    healthy: bool
    complete: bool = False
    rows: tuple[tuple[object, ...], ...] = ()
    positive: bool = False
    exits: tuple[TransferExit, ...] = ()
    staged_display: tuple[object, ...] = ()
    stage_recheck: object | None = None
