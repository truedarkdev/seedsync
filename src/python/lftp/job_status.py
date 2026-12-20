# Copyright 2017, Inderpreet Singh, All rights reserved.

from copy import copy
import re

from model.transfer import TransferKind, TransferStatus


_ESCAPED_CHARACTER = re.compile(r"\\(.)", re.DOTALL)


def _literal_exclusions(patterns: frozenset[str]) -> frozenset[str] | None:
    if not patterns:
        return None
    paths: set[str] = set()
    for pattern in patterns:
        if not pattern.startswith("^") or not pattern.endswith("$"):
            continue
        path = _ESCAPED_CHARACTER.sub(r"\1", pattern[1:-1])
        if pattern == f"^{re.escape(path)}$" and all(part not in ("", ".", "..") for part in path.split("/")):
            paths.add(path)
    return frozenset(paths)



class LftpJobStatus(TransferStatus):
    """LFTP parser fields and the mapping from native commands to transfer semantics."""

    class Type:
        MIRROR = TransferKind.FOLDER_WORK
        PGET = TransferKind.SEGMENTED
        GET = TransferKind.STREAM

    def __init__(
            self, job_id: int, job_type: TransferKind, state: TransferStatus.State, name: str,
            flags: str, remote_path: str | None = None, local_path: str | None = None,
            mirror_exclusion_patterns: frozenset[str] = frozenset(),
    ):
        super().__init__(job_id, job_type, state, name, remote_path, local_path)
        self.__flags = flags
        self.mirror_exclusion_patterns = mirror_exclusion_patterns
        self.excluded_paths = _literal_exclusions(mirror_exclusion_patterns)
        self.received_minimum: int | None = None
        self.__record_shape = "none"
        self.__record_field_presence: dict[str, bool] = dict.fromkeys(("bytes", "percent", "speed", "eta"), False)

    def observation(self, omitted: int = 0) -> "LftpJobStatus":
        """Keep the original header for diagnostics and expose only credible bytes to SeedSync."""
        raw = self.total_transfer_state
        if self.received_minimum is None or self.received_minimum == raw.size_local:
            return self
        # A "got ... of ..." child is an exact segmented count included
        # in this aggregate. Offset-only "at" records carry no byte count.
        known = omitted + sum(child.size_local for child in self._children.values()
                    if child.size_local is not None and child.size_remote is not None
                    and 0 <= child.size_local <= child.size_remote)
        minimum = self.received_minimum
        if raw.size_local is not None and minimum < known <= raw.size_local:
            minimum = known
        sample = copy(self)
        sample.total_transfer_state = raw._replace(size_local=minimum)
        return sample

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, LftpJobStatus):
            return NotImplemented
        return (super().__eq__(other) and self.__flags == other.__flags
                and self.mirror_exclusion_patterns == other.mirror_exclusion_patterns)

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
            opaque_trace_correlation("lftp.job.v1|{}|{}".format(self.id, self.type.value))
        )

    def set_record_provenance(
            self, shape: object, *, bytes_present: object = False,
            percent_present: object = False, speed_present: object = False,
            eta_present: object = False,
    ) -> None:
        """Set parser-owned, privacy-safe provenance for one status record."""
        if shape not in {"at", "got", "none"}:
            shape = "none"
        self.__record_shape = str(shape)
        self.__record_field_presence = {
            "bytes": bytes_present is True,
            "percent": percent_present is True,
            "speed": speed_present is True,
            "eta": eta_present is True,
        }
