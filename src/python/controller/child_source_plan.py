"""Select child scan inputs in breadth-first order for one rendered root."""

import os
from collections import deque
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import NamedTuple

from model import ModelError, ModelFile
from system import SystemFile

from .final_leaf_inventory import children_by_identity, exact_scan_name, final_mtime_category
from .root_render_evidence import RootCoverageObservation


class ChildSourceInput(NamedTuple):
    parent_index: int
    descendant_index: int | None
    plain_sibling_names: bool
    name: str
    full_path: str
    file_id: str
    is_dir: bool
    remote: SystemFile | None
    local: SystemFile | None
    ancestor_collision: bool


class _Directory(NamedTuple):
    index: int
    path: str
    remote: SystemFile | None
    local: SystemFile | None
    colliding: bool
    observe_local: bool


@dataclass(slots=True)
class _Children:
    scan_order: tuple[SystemFile, ...]
    _by_name: dict[str, SystemFile] | None = None

    def named(self) -> dict[str, SystemFile]:
        if self._by_name is None:
            self._by_name = {child.name: child for child in self.scan_order}
        return self._by_name


class ChildSourcePlan:
    """Share directory reads between presentation proofs and the child walk.

    Source facts belong only to this render. Ancestor coverage observes its
    selected scan tree. An exact standalone active row can supply a missing
    child locally without becoming coverage for the ancestor.
    """

    def __init__(self, remote: SystemFile | None, local: SystemFile | None, *, root_path: str,
                 pair_id: str | None, active: Mapping[str, SystemFile],
                 observe_coverage: bool = False) -> None:
        self.remote = remote
        self.local = local
        self._root_path = root_path
        self._pair_id = pair_id
        self._active = active
        self._active_children: dict[int, dict[str, SystemFile | None]] = {}
        self._children: dict[int, _Children] = {}
        self._coverage: dict[tuple[int, int], bool] = {}
        self._content: dict[int, bool] = {}
        self.coverage_observation = None
        if observe_coverage:
            try:
                self.coverage_observation = RootCoverageObservation(remote, local)
            except Exception:
                # Evidence collection cannot veto rendering.
                pass

    def _view(self, source: SystemFile) -> _Children:
        key = id(source)
        view = self._children.get(key)
        if view is None:
            view = _Children(tuple(source.iter_children()))
            self._children[key] = view
        return view

    def _take_named(self, source: SystemFile | None) -> Mapping[str, SystemFile]:
        if source is None:
            return {}
        cached = self._children.pop(id(source), None)
        if cached is not None:
            return cached.named()
        return {child.name: child for child in source.iter_children()}

    def mirror_display_source(
            self, key: str, child: ChildSourceInput, active_leaf: SystemFile | None,
    ) -> tuple[SystemFile | None, SystemFile | None] | None:
        """Bind an omitted measurement to unchanged leaves, never to the whole directory."""
        selected, source = child.local, child.remote
        active = self._active.get(key)
        if source is None or child.file_id in self._active:
            return None
        if selected is None and self.local is None and active is None:
            return None, None
        # A partial scan can see a sibling first. Only inspect the exact
        # parent here. Deeper paths still need their own checkpoint.
        if (os.path.dirname(child.full_path) != self._root_path or self.local is None
                or not self.local.is_dir or not self.local.is_staging or not exact_scan_name(self.local)
                or self.local.has_staging_collision or self.local.scan_incomplete):
            return None
        if selected is None:
            if active is not None:
                if (active.name != self._root_path or active.path_pair_id != self._pair_id or not active.is_dir
                        or not active.is_staging or active.has_staging_collision or active.scan_incomplete
                        or not exact_scan_name(active)):
                    return None
                if child.name in self._active_names(active):
                    return None
            return None, None
        # A named Stage leaf is not completion evidence. Only a reading
        # taken with those same stable inputs may bridge the next omission.
        if (selected.is_dir or not selected.is_staging or selected.has_staging_collision
                or selected.scan_incomplete or not exact_scan_name(selected) or selected.name != source.name
                or selected.status_sidecar_ready or not 0 < selected.size == source.size
                or final_mtime_category(source.mtime_ns, selected.mtime_ns) not in ("exact", "portable_second_match")):
            return None
        if active is not None and (
                active_leaf is None or active_leaf.status_sidecar_ready or active_leaf.size != source.size
                or final_mtime_category(source.mtime_ns, active_leaf.mtime_ns) not in ("exact", "portable_second_match")):
            return None
        return selected, active_leaf

    def _active_names(self, directory: SystemFile) -> dict[str, SystemFile | None]:
        names = self._active_children.get(id(directory))
        if names is None:
            names = self._active_children[id(directory)] = children_by_identity(directory)
        return names

    def mirror_stage(self, child: ChildSourceInput) -> SystemFile | None:
        """Resolve the Active inode separately from Local or a merged display copy."""
        selected, remote = child.local, child.remote
        if (selected is None or remote is None or child.is_dir or child.ancestor_collision
                or not selected.is_staging or selected.has_staging_collision or selected.scan_incomplete
                or not exact_scan_name(selected) or not exact_scan_name(remote) or remote.scan_incomplete):
            return None
        if selected.status_sidecar_ready:
            if not (0 <= selected.size <= remote.size and selected.status_sidecar_coverage == (selected.size, remote.size)):
                return None
        elif selected.size != 0 and (selected.size != remote.size or final_mtime_category(
                remote.mtime_ns, selected.mtime_ns) not in ("exact", "portable_second_match")):
            return None

        root = ModelFile.build_file_id(self._root_path, self._pair_id)
        active = self._active.get(root)
        if active is None or active.path_pair_id != self._pair_id or active.name != self._root_path:
            return None
        for part in child.full_path.split(os.sep)[1:]:
            if (not active.is_dir or not active.is_staging or active.has_staging_collision
                    or active.scan_incomplete or not exact_scan_name(active)):
                return None
            active = self._active_names(active).get(part)
            if active is None:
                return None
        if (active.is_dir or not active.is_staging or not exact_scan_name(active) or active.name != remote.name
                or active.scan_incomplete or active.has_staging_collision or active.active_stat_witness is None
                or len(active.active_stat_witness) != 5
                or (selected.active_stat_witness is not None and selected.active_stat_witness != active.active_stat_witness)):
            return None
        if active.status_sidecar_ready and (not 0 <= active.size <= remote.size
                                            or active.status_sidecar_coverage != (active.size, remote.size)):
            return None
        if active.size == 0:
            # A parsed initial zero may identify the scan that preceded a
            # live measurement. It cannot provide any bytes on its own.
            if (not active.status_sidecar_ready or active.active_stat_witness[4] != "temporary_ctime"
                    or selected.size != 0 or not selected.status_sidecar_ready):
                return None
            return active
        # A separate initial Local zero can lag a positive Active
        # checkpoint or its checked rename.
        if selected.size == 0 and (selected.active_stat_witness is not None
                                   or (active.status_sidecar_ready and active.active_stat_witness[4] != "temporary_ctime")):
            return None
        return active

    def local_origin(self) -> tuple[str, bool]:
        """Classify selected Local custody, sharing directory reads with coverage and rendering."""
        if self.local is None:
            return "unknown", False
        stage = False
        pending = [self.local]
        while pending:
            source = pending.pop()
            if source.has_staging_collision:
                return "staging", True
            stage = stage or source.is_staging or source.has_staging_origin is True
            if source.has_children:
                # A Local-only root never needs the paired coverage indexes.
                children = self._view(source).scan_order if self.remote is not None else source.iter_children()
                pending.extend(children)
        return ("staging" if stage else "final"), False

    def covers_remote(self, remote: SystemFile | None, local: SystemFile | None) -> bool:
        """Check presentation coverage, independently of lifecycle completion."""
        if (remote is None or local is None or remote.is_dir != local.is_dir or local.has_staging_collision
                or remote.scan_incomplete or local.scan_incomplete):
            return False
        if not remote.is_dir:
            return local.size >= remote.size
        key = (id(remote), id(local))
        if key not in self._coverage:
            local_children = self._view(local).named()
            self._coverage[key] = all(
                self.covers_remote(child, local_children.get(child.name))
                for child in self._view(remote).scan_order
            )
        return self._coverage[key]

    def has_remote_content(self, remote: SystemFile | None) -> bool:
        if remote is None:
            return False
        if not remote.is_dir:
            return True
        key = id(remote)
        if key not in self._content:
            self._content[key] = any(self.has_remote_content(child) for child in self._view(remote).scan_order)
        return self._content[key]

    def settled_leaves(self, root: ModelFile) -> Iterator[tuple[ModelFile, ModelFile, SystemFile]]:
        """Walk covered Remote leaves in the detached tree's breadth-first order."""
        assert self.remote is not None and self.local is not None
        pending = deque([(root, self.remote, self.local)])
        while pending:
            parent, remote, local = pending.popleft()
            remote_entries = self._take_named(remote)
            local_entries = self._take_named(local)
            for row in parent.iter_children():
                source = remote_entries.get(row.name)
                if source is None:
                    # A Local-only Final subtree has no Remote credit and
                    # cannot contain Stage or collision evidence on this route.
                    continue
                match = local_entries[row.name]
                if self.coverage_observation is not None:
                    try:
                        self.coverage_observation.observe(
                            source, match, ancestor_collision=False, parent_has_remote=True,
                        )
                    except Exception:
                        self.coverage_observation = None
                if source.is_dir:
                    pending.append((row, source, match))
                else:
                    yield parent, row, source

    def __iter__(self) -> Iterator[ChildSourceInput]:
        if self.remote is None and self.local is None:
            return
        frontier = deque([_Directory(
            0, self._root_path, self.remote, self.local,
            self.local is not None and self.local.has_staging_collision, self.local is not None,
        )])
        next_index = 1
        while frontier:
            parent = frontier.popleft()
            remote_children = self._take_named(parent.remote)
            local_children = remote_children if parent.local is parent.remote else self._take_named(parent.local)
            names = set(remote_children).union(local_children)
            plain_names = all(type(name) is str for name in names)
            for name in names:
                remote = remote_children.get(name)
                local = local_children.get(name)
                source = remote if remote is not None else local
                assert source is not None
                is_dir = source.is_dir
                if local is not None and is_dir != local.is_dir:
                    raise ModelError("Mismatch in is_dir between child sources")
                path = os.path.join(parent.path, name)
                file_id = ModelFile.build_file_id(path, self._pair_id)
                observed_local = local if parent.observe_local else None
                if self.coverage_observation is not None:
                    try:
                        self.coverage_observation.observe(
                            remote, observed_local, ancestor_collision=parent.colliding,
                            parent_has_remote=parent.remote is not None,
                        )
                    except Exception:
                        self.coverage_observation = None
                if local is None:
                    local = self._active.get(file_id)
                index = None
                if (remote is not None and remote.has_children) or (local is not None and local.has_children):
                    index = next_index
                    next_index += 1
                    frontier.append(_Directory(
                        index, path, remote, local,
                        parent.colliding or (local is not None and local.has_staging_collision),
                        observed_local is not None,
                    ))
                yield ChildSourceInput(parent.index, index, plain_names, name, path, file_id,
                                       is_dir, remote, local, parent.colliding)
