# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Bind placement decisions to the selected pair, including legacy roots."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
import posixpath
from typing import Mapping

from common import (
    PathPair,
)
from model import Model, ModelFile

from . import placement_publication, retirement_journal
from .retirement_directory import ChangedMarker, MarkerStamp, marker_stamp
from .path_pair_runtime import (
    staging_path,
)
from .storage_geometry import (
    resolve_placement_paths,
)


@dataclass(frozen=True)
class PlacementPaths:
    """Resolve Stage, Final and journal identities from one runtime mapping."""

    pairs: Mapping[str, PathPair]
    overrides: Mapping[str, str]
    legacy_stage: str | None
    legacy_final: str | None
    legacy_remote: str | None
    config: str | None
    logger: object

    def stage(self, pair_id: str | None = None) -> str | None:
        if not pair_id:
            return self.legacy_stage
        if pair_id in self.overrides:
            return self.overrides[pair_id]
        pair = self.pairs.get(pair_id)
        return staging_path(pair.local_path) if pair is not None else None

    def transfer_roots(self) -> dict[str, tuple[str | None, str | None]]:
        return {key: (getattr(pair, "remote_path", None), self.stage(key)) for key, pair in self.pairs.items()}

    def census_roots(self) -> dict[str | None, tuple[str, str]]:
        roots = self.transfer_roots() or {None: (self.legacy_remote, self.legacy_stage)}
        result = {}
        for key, (remote, stage) in roots.items():
            if not (isinstance(remote, str) and posixpath.isabs(remote)
                    and isinstance(stage, str) and posixpath.isabs(stage)):
                raise ValueError("Incomplete child census roots")
            result[key] = posixpath.normpath(remote), posixpath.normpath(stage)
        return result

    def remote(self, pair_id: str | None) -> str | None:
        pair = self.pairs.get(pair_id) if pair_id else None
        return getattr(pair, "remote_path", None) if pair is not None else self.legacy_remote

    def roots(self, name: str, pair_id: str | None) -> tuple[str, str] | None:
        pair = self.pairs.get(pair_id) if pair_id else None
        final = getattr(pair, "local_path", None) if pair_id else self.legacy_final
        stage = self.stage(pair_id)
        if not stage or not final:
            self.logger.warning(
                "Failed to move '%s' from staging to final path: missing move root "
                "(path_pair_id=%s, staging_path=%s, final_path=%s)", name, pair_id, stage, final,
            )
            return None
        return stage, final

    def resolve(self, name: str, path_pair_id: str | None = None, *, exact_placement: bool = False
                ) -> tuple[str, str, str, str] | None:
        roots = self.roots(name, path_pair_id)
        if roots is None:
            return None
        paths = resolve_placement_paths(*roots, name, legacy_lookup=not exact_placement)
        if paths is None:
            self.logger.warning("Rejected unsafe final move path")
        return paths

    def journal(self, name: str, pair_id: str | None, src: str, dst: str,
                retirement_roots: tuple[str, str]) -> tuple[str, list]:
        return retirement_journal.placement_journal(
            self.config, ModelFile.build_file_id(name, pair_id), self.remote(pair_id), src, dst, retirement_roots,
        )

    def peers(self, pair_id: str) -> tuple[str | None, ...]:
        return tuple(root for key, pair in self.pairs.items() if key != pair_id and getattr(pair, "enabled", True)
                     for root in (self.stage(key), pair.local_path))


@dataclass(frozen=True, slots=True)
class RegularFinalCheck:
    """Immutable journal inputs. Resolving paths can itself require filesystem I/O."""

    roots: tuple[str, str]
    config: str | None
    remote: str | None
    name: str
    pair: str | None
    size: int
    mtime: int | None
    marker: MarkerStamp | None = None

    def read(self) -> bool | None:
        try:
            resolved = resolve_placement_paths(*self.roots, self.name, legacy_lookup=True)
            if resolved is not None:
                source, final = resolved[2:]
                path, context = retirement_journal.placement_journal(
                    self.config, ModelFile.build_file_id(self.name, self.pair), self.remote, source, final, resolved[:2],
                )
                if self.marker is not None and marker_stamp(path) != self.marker:
                    raise ChangedMarker()
                result = retirement_journal.settled_regular_final(
                    source, final, path, context, resolved[:2], self.size, self.mtime,
                )
                if self.marker is not None and marker_stamp(path) != self.marker:
                    raise ChangedMarker()
                return result
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            return None
        return None


@dataclass(frozen=True)
class RetirementJournals:
    """Discover and settle journals against one captured placement layout."""

    paths: PlacementPaths
    finalized: Collection[str]

    def recovering(self, model: Model) -> set[str] | None:
        return self.unsettled(model, retirement_journal.names(self.paths.config))

    def unsettled(self, model: Model, keys: Collection[str] | None) -> set[str] | None:
        if not keys:
            return None if keys is None else set()
        return {key for key in model.get_file_ids()
                if key not in self.finalized and retirement_journal.marker_name(key) in keys}

    def _binding(self, name: str, pair_id: str | None):
        resolved = self.paths.resolve(name, pair_id)
        if resolved is None:
            return None
        src, dst = resolved[2:]
        path, context = self.paths.journal(name, pair_id, src, dst, resolved[:2])
        return src, dst, path, context, resolved[:2]

    def exists(self, name: str, pair_id: str | None = None) -> bool:
        binding = self._binding(name, pair_id)
        return binding is not None and retirement_journal.path_exists(binding[2])

    def settled(self, name: str, path_pair_id: str | None, size: int,
                scanned_final_mtime_ns: int | None) -> bool | None:
        check = self.regular_check(name, path_pair_id, size, scanned_final_mtime_ns)
        return check.read() if check is not None else None

    def regular_check(self, name: str, pair_id: str | None, size: int, mtime: int | None) -> RegularFinalCheck | None:
        roots = self.paths.roots(name, pair_id)
        if roots is None:
            return None
        return RegularFinalCheck(roots, self.paths.config, self.paths.remote(pair_id), name, pair_id, size, mtime)

    def reset(self, name: str, pair_id: str | None) -> None:
        binding = self._binding(name, pair_id)
        if binding is not None:
            retirement_journal.reset_settled(binding[2], binding[3], placement_publication.sync_directory_if_supported)
