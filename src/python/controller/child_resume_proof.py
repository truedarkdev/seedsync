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
from .scan.access import ScanAccess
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
    coverage: ScanAccess | None = None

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
        if root_mode and self.coverage is not None:
            current = self.coverage.observation("local", scope.pair_id, scope.child)
            surveys = self.coverage.evidence().partial
            survey = surveys.get(("local", scope.pair_id)) if surveys else None
            if (current is not None and current.token == token and current.root is not None
                    and current.entry is not None and current.entry.is_staging and survey is not None
                    and survey.token == token and survey.started_at is not None):
                return current.root, survey.started_at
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

    def retain(self, file_id: str, dispatch: PendingQueueDispatch, tokens: Mapping[str, Mapping[str | None, ScanToken]], logger: Logger) -> None:
        if dispatch.child_source is None:
            return
        scope = dispatch.child_source.scope
        try:
            local, remote = tokens["local"].get(scope.pair_id), tokens["remote"].get(scope.pair_id)
            if self.coverage is not None:
                selected = self.coverage.observation("local", scope.pair_id, scope.child)
                if selected is not None:
                    local = selected.token
                if scope.pair_id not in self.coverage.evidence().remote_pairs:
                    remote = self.coverage.remote_receipt(scope.pair_id, scope.child, tokens["remote"])
            self.resumes.accept(
                file_id,
                scope,
                dispatch,
                self.pending,
                self.controls(scope, file_id),
                local,
                remote,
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
