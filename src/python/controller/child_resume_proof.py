# Copyright 2017, Inderpreet Singh, All rights reserved.

"""Source proof for one explicitly resumed child of a stopped folder."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from functools import partial
from logging import Logger
from typing import Callable, Mapping

from model import Model, ModelError, ModelFile
from system import SystemFile

from . import child_placement
from .child_resume import (
    ChildResumeControls,
    ChildResumeEvidence,
    ChildResumeGrant,
    ChildResumeOwner,
    ScanToken,
)
from .model_builder import ModelBuilder
from .placement_commands import (
    PlacementCommandScope,
)
from .queue_dispatch_registry import (
    PendingQueueDispatch,
    QueueDispatchRegistry,
)


@dataclass(frozen=True)
class ChildResumeProof:
    """Bind a resumed child to the same scan, remote identity and transfer generation."""

    resumes: ChildResumeOwner
    pending: QueueDispatchRegistry
    builder: ModelBuilder
    model: Model
    root_proof: Callable
    read_local: Callable
    controls: Callable[[PlacementCommandScope, str], ChildResumeControls]
    evidence: Callable[[PlacementCommandScope, str], ChildResumeEvidence]
    trace: Callable[[], object]

    def origin(self, scope: PlacementCommandScope) -> tuple[SystemFile, str, int] | None:
        try:
            parent = self.model.get_file(ModelFile.build_file_id(scope.root, scope.pair_id))
        except ModelError:
            return None
        return self.root_proof(parent)

    def baseline(self, scope: PlacementCommandScope) -> ScanToken | None:
        origin = self.origin(scope)
        return origin[1:] if origin is not None else None

    def read_scan(
        self,
        scope: PlacementCommandScope,
        token: ScanToken,
        root_mode: bool,
    ) -> tuple[object, datetime] | None:
        proof = self.origin(scope) if root_mode else None
        if root_mode and (proof is None or proof[1:] != token):
            return None
        source = self.read_local(
            scope.pair_id,
            scope.root,
            *token,
        )
        if not isinstance(source, tuple) or len(source) != 2:
            return None
        if proof is not None:
            return source if source[0] is proof[0] else None
        parent_id = ModelFile.build_file_id(scope.root, scope.pair_id)
        return (
            source
            if self.builder.has_current_local_root_scan_proof(
                parent_id,
                *token,
                expected_source=source[0],
            )
            is True
            else None
        )

    def retain(self, file_id: str, dispatch: PendingQueueDispatch, tokens: Mapping, logger: Logger) -> None:
        if dispatch.child_source is None:
            return
        scope = dispatch.child_source.scope
        try:
            self.resumes.accept(
                file_id,
                scope,
                dispatch,
                self.pending,
                self.controls(scope, file_id),
                tokens["local"].get(scope.pair_id),
                tokens["remote"].get(scope.pair_id),
                partial(self.baseline, scope),
            )
        except Exception:
            logger.warning("Unable to retain child resume authority", exc_info=True)

    def authorize(self, offer: child_placement.ChildPlacementOffer) -> ChildResumeGrant | None:
        scope, child_id = offer.scope, offer.file_id
        read_scan = partial(self.read_scan, scope)
        builder = self.builder
        return self.resumes.authorize(
            child_id,
            scope,
            partial(self.evidence, scope, child_id),
            read_scan,
            partial(builder.get_remote_resume_source_identity, scope.child, scope.pair_id),
            lambda: builder.get_finalizable_staging_leaf_candidate_reason(
                ModelFile.build_file_id(scope.root, scope.pair_id),
                offer.relative_path,
            )
            == "match",
            self.trace,
        )
