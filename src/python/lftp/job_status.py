# Copyright 2017, Inderpreet Singh, All rights reserved.

from enum import Enum
from typing import List, NamedTuple, Optional, Tuple

from model import ModelFile


class LftpJobStatus:
    """
    Represents the status of a single Lftp jobs
    """
    class Type(Enum):
        MIRROR = "mirror"
        PGET = "pget"
        GET = "get"

    class State(Enum):
        QUEUED = 0
        RUNNING = 1

    class TransferState(NamedTuple):
        """
        State of transfer for a file or entire download
          size_local: size in bytes that have been downloaded
          size_remote: size in bytes on the remote server (may not be available)
          percent_local: percent of bytes that have been downloaded (0-100)
          speed: transfer speed in bytes per second
          eta: est. remaining transfer time in seconds
        """
        size_local: int | None
        size_remote: int | None
        percent_local: int | None
        speed: int | None
        eta: int | None

    def __init__(self,
                 job_id: int,
                 job_type: Type,
                 state: State,
                 name: str,
                 flags: str,
                 remote_path: Optional[str] = None,
                 local_path: Optional[str] = None,
                 mirror_exclusion_patterns: frozenset[str] = frozenset()):
        self.__id = job_id
        self.__type = job_type
        self.__state = state
        self.__name = name
        self.__flags = flags
        self.__mirror_exclusion_patterns = mirror_exclusion_patterns
        self.__remote_path = remote_path.strip() if remote_path is not None else None
        self.__local_path = local_path.strip() if local_path is not None else None
        self.__path_pair_id: str | None = None
        self.__path_pair_name: str | None = None
        self.__total_transfer_state = LftpJobStatus.TransferState(None, None, None, None, None)
        # dict of active file transfer states, maps filename to their transfer state
        # there's no hierarchical info for now
        self.__active_files_state: dict[str, LftpJobStatus.TransferState] = {}
        # Parser provenance is deliberately kept on the status record rather
        # than in a parallel controller cache. It is bounded to fixed enums
        # and booleans; callers can derive an opaque job correlation lazily
        # when the diagnostic gate is enabled.
        self.__record_shape = "none"
        self.__record_field_presence = {
            "bytes": False,
            "percent": False,
            "speed": False,
            "eta": False,
        }

    @property
    def id(self) -> int: return self.__id

    @property
    def type(self) -> Type: return self.__type

    @property
    def state(self) -> "LftpJobStatus.State": return self.__state

    @property
    def name(self) -> str: return self.__name

    @name.setter
    def name(self, name: str):
        if not isinstance(name, str) or not name:
            raise TypeError
        self.__name = name

    @property
    def remote_path(self) -> Optional[str]: return self.__remote_path

    @property
    def local_path(self) -> Optional[str]: return self.__local_path

    @property
    def mirror_exclusion_patterns(self) -> frozenset[str]:
        """Anchored regex arguments on the parser's running mirror row."""
        return self.__mirror_exclusion_patterns

    @property
    def path_pair_id(self) -> Optional[str]: return self.__path_pair_id

    @path_pair_id.setter
    def path_pair_id(self, path_pair_id: Optional[str]):
        if path_pair_id is not None and type(path_pair_id) != str:
            raise TypeError
        self.__path_pair_id = path_pair_id

    @property
    def path_pair_name(self) -> Optional[str]: return self.__path_pair_name

    @path_pair_name.setter
    def path_pair_name(self, path_pair_name: Optional[str]):
        if path_pair_name is not None and type(path_pair_name) != str:
            raise TypeError
        self.__path_pair_name = path_pair_name

    @property
    def file_id(self) -> str:
        return ModelFile.build_file_id(self.__name, self.__path_pair_id)

    @property
    def total_transfer_state(self) -> TransferState:
        return self.__total_transfer_state

    @total_transfer_state.setter
    def total_transfer_state(self, total_transfer_state: TransferState):
        if self.__state == LftpJobStatus.State.QUEUED:
            raise TypeError("Cannot set transfer state on job of type queue")
        self.__total_transfer_state = total_transfer_state

    def add_active_file_transfer_state(self, filename: str, transfer_state: TransferState):
        if self.__state == LftpJobStatus.State.QUEUED:
            raise TypeError("Cannot set transfer state on job of type queue")
        self.__active_files_state[filename] = transfer_state

    def get_active_file_transfer_states(self) -> List[Tuple[str, TransferState]]:
        """
        Returns list of pairs (filename, transfer state)
        :return:
        """
        return list(zip(self.__active_files_state.keys(), self.__active_files_state.values()))

    @property
    def record_shape(self) -> str:
        """Fixed parser form: at, got, or none."""
        return self.__record_shape

    @property
    def status_record_shape(self) -> str:
        """Compatibility alias for diagnostic consumers."""
        return self.__record_shape

    @property
    def record_field_presence(self) -> dict[str, bool]:
        """Bounded presence flags for the parsed status record."""
        return dict(self.__record_field_presence)

    @property
    def job_correlation(self) -> str:
        """Return a process-local opaque correlation for this LFTP job."""
        # Keep the diagnostic dependency lazy: ordinary transfer status
        # consumers should not initialize the breadcrumb machinery.
        from common.breadcrumb_trace import opaque_trace_correlation
        return "lftp-job:{}".format(
            opaque_trace_correlation("lftp.job.v1|{}|{}".format(self.__id, self.__type.value))
        )

    def set_record_provenance(
            self, shape: object, *, bytes_present: object = False,
            percent_present: object = False, speed_present: object = False,
            eta_present: object = False,
    ) -> None:
        """Set parser-owned, privacy-safe provenance for one status record."""
        if shape not in {"at", "got", "none"}:
            shape = "none"
        self.__record_shape = shape
        self.__record_field_presence = {
            "bytes": bytes_present is True,
            "percent": percent_present is True,
            "speed": speed_present is True,
            "eta": eta_present is True,
        }

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LftpJobStatus):
            return NotImplemented
        ignored = {
            "_LftpJobStatus__remote_path",
            "_LftpJobStatus__local_path",
            "_LftpJobStatus__path_pair_id",
            "_LftpJobStatus__path_pair_name",
            "_LftpJobStatus__record_shape",
            "_LftpJobStatus__record_field_presence",
        }
        self_dict = {k: v for k, v in self.__dict__.items() if k not in ignored}
        other_dict = {k: v for k, v in other.__dict__.items() if k not in ignored}
        return self_dict == other_dict

    def __str__(self) -> str:
        return str(self.__dict__)

    def __repr__(self) -> str:
        return str(self.__dict__)
