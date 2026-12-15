"""Select roots and join nested observations against one render's Remote sources."""

from collections.abc import Iterator, Mapping
from itertools import chain
from typing import NamedTuple

from lftp.job_status import LftpJobStatus
from model import ModelError
from system import SystemFile


class RootShape(NamedTuple):
    name: str
    is_dir: bool
    pair_id: str | None
    pair_name: str | None


class RootRenderInput(NamedTuple):
    file_id: str
    remote: SystemFile | None
    local: SystemFile | None
    status: LftpJobStatus | None

    def shape(self) -> RootShape:
        remote, local, status = self.remote, self.local, self.status
        source = remote if remote is not None else local
        if source is None:
            if status is None:
                raise ModelError("Zero sources have a file object")
            # The input key already includes the pair. Rendering it as a name
            # would add the pair again when the row computes its own file ID.
            return RootShape(status.name, status.type == LftpJobStatus.Type.MIRROR,
                             status.path_pair_id, status.path_pair_name)

        is_dir = source.is_dir
        if (local is not None and is_dir != local.is_dir) or (
                status is not None and is_dir != (status.type == LftpJobStatus.Type.MIRROR)
        ):
            raise ModelError("Mismatch in is_dir between sources")
        pair_id = remote.path_pair_id if remote is not None and remote.path_pair_id is not None else \
            local.path_pair_id if local is not None else status.path_pair_id if status is not None else None
        pair_name = remote.path_pair_name if remote is not None and remote.path_pair_name is not None else \
            local.path_pair_name if local is not None else status.path_pair_name if status is not None else None
        return RootShape(source.name, is_dir, pair_id, pair_name)


_PairPath = tuple[str | None, str]
_RemoteRoot = tuple[str, SystemFile]


class RootRenderPlan:
    """Use a fixed source view for one render, including its Local source arbitration."""

    def __init__(self, remote_buckets: Mapping[str | None, Mapping[str, SystemFile]]) -> None:
        self._remote_buckets = remote_buckets
        self._remote_files: Mapping[str, SystemFile] | None = None
        self._directories: dict[_PairPath, list[_RemoteRoot]] | None = None
        self._nonstandard_directories: list[_RemoteRoot] = []
        self._nested_owners: dict[_PairPath, str | None] = {}

    @property
    def remote_files(self) -> Mapping[str, SystemFile]:
        if self._remote_files is None:
            if len(self._remote_buckets) == 1:
                self._remote_files = next(iter(self._remote_buckets.values()))
            else:
                self._remote_files = {file_id: root for bucket in self._remote_buckets.values()
                                      for file_id, root in bucket.items()}
        return self._remote_files

    def roots(self, local_files: Mapping[str, SystemFile],
              statuses: Mapping[str, LftpJobStatus]) -> Iterator[RootRenderInput]:
        remote_files = self.remote_files
        file_ids = set(local_files).union(remote_files)
        for file_id, status in statuses.items():
            if file_id not in file_ids and self.status_owner(status) is None:
                file_ids.add(file_id)
        for file_id in file_ids:
            yield RootRenderInput(file_id, remote_files.get(file_id), local_files.get(file_id), statuses.get(file_id))

    def status_owner(self, status: LftpJobStatus) -> str | None:
        if status.type not in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.GET):
            return None
        return self._nested_owner(status.path_pair_id, status.name)

    def active_owner(self, active: SystemFile) -> str | None:
        if active.is_dir:
            return None
        return self._nested_owner(active.path_pair_id, active.name)

    def _nested_owner(self, pair_id: str | None, path: str) -> str | None:
        if "/" not in path or "\\" in path:
            return None
        key = (pair_id, path)
        if key not in self._nested_owners:
            parts = path.split("/")
            self._nested_owners[key] = self._find_leaf_owner(pair_id, parts) if all(parts) else None
        return self._nested_owners[key]

    def _index_directories(self) -> dict[_PairPath, list[_RemoteRoot]]:
        directories: dict[_PairPath, list[_RemoteRoot]] = {}
        for file_id, remote in self.remote_files.items():
            if not remote.is_dir:
                continue
            name = remote.name
            if type(name) is str:
                directories.setdefault((remote.path_pair_id, name), []).append((file_id, remote))
            else:
                # Preserve equality for scanner name subclasses with nonstandard hashing.
                self._nonstandard_directories.append((file_id, remote))
        return directories

    def _find_leaf_owner(self, pair_id: str | None, parts: list[str]) -> str | None:
        if self._directories is None:
            self._directories = self._index_directories()
        exact = self._directories.get((pair_id, parts[0])) or ()
        unusual = (entry for entry in self._nonstandard_directories
                   if entry[1].path_pair_id == pair_id and entry[1].name == parts[0])
        owner = None
        for file_id, root in chain(exact, unusual):
            child: SystemFile | None = root
            for name in parts[1:]:
                child = next((entry for entry in child.iter_children() if entry.name == name), None)
                if child is None:
                    break
            if child is not None and not child.is_dir:
                if owner is not None:
                    return None
                owner = file_id
        return owner
