"""Scalar coverage evidence collected as the root's scan children are rendered."""

from system import SystemFile


_MIXED_COUNT_CAP = 4096


class RootCoverageObservation:
    def __init__(self, remote: SystemFile | None, local: SystemFile | None) -> None:
        self.matched = self.missing = self.partial = self.extra_staging = self.unmatched_collision = 0
        self.remote_leaves = self.covered_remote_leaves = self.unmatched_staging = 0
        self.collision = self.type_mismatch = False
        self._strict = True
        self._stage_aggregate = (
            remote is not None and remote.is_dir and local is not None and local.is_dir
            and local.is_staging and not local.has_children and not local.has_staging_collision
            and local.size >= remote.size
        )
        self.observe(remote, local, ancestor_collision=False, parent_has_remote=True, root=True)

    @property
    def effective_tree_proof(self) -> bool:
        return self._stage_aggregate or self._strict

    def mixed_counts(self) -> dict[str, int]:
        return {
            "matched": min(_MIXED_COUNT_CAP, self.matched),
            "missing": min(_MIXED_COUNT_CAP, self.missing),
            "partial": min(_MIXED_COUNT_CAP, self.partial),
            "extra_staging": min(_MIXED_COUNT_CAP, self.extra_staging),
            "collision": min(_MIXED_COUNT_CAP, self.unmatched_collision),
        }

    def observe(
            self, remote: SystemFile | None, local: SystemFile | None, *,
            ancestor_collision: bool, parent_has_remote: bool, root: bool = False,
    ) -> None:
        if remote is None:
            if root:
                self._strict = False
            if local is not None:
                if local.is_staging:
                    self._strict = False
                    self.extra_staging += 1
                    if not local.has_children:
                        self.unmatched_staging += 1
                if local.has_staging_collision:
                    self.unmatched_collision += 1
                    if parent_has_remote:
                        self._strict = False
                    if root:
                        self.collision = True
            return
        if local is None:
            self._strict = False
            if not remote.is_dir:
                self.remote_leaves += 1
                self.missing += 1
            return
        if local.has_staging_collision:
            self._strict = False
            self.collision = True
        if remote.is_dir != local.is_dir:
            self.type_mismatch = True
            self._strict = False
        if not remote.is_dir:
            self.remote_leaves += 1
            if not local.is_dir and local.size >= remote.size:
                self.matched += 1
                if not ancestor_collision and not local.has_staging_collision:
                    self.covered_remote_leaves += 1
            else:
                self._strict = False
                self.partial += 1
