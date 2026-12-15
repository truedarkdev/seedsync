"""Join extraction worker observations before updating scan membership and the model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from itertools import chain
from typing import Callable, TYPE_CHECKING

from model import ModelFile

from . import ExtractCompletedResult, ExtractFailedResult, ExtractStatus, ExtractStatusResult
from ..controller_persist import ControllerPersist

if TYPE_CHECKING:
    from common.path_pair import PathPair

_Result = ExtractCompletedResult | ExtractFailedResult
_Pair = Callable[[str | None], "PathPair | None"]


def _current_rows(snapshot: ExtractStatusResult, failures: list[ExtractFailedResult]) -> list[ExtractStatus]:
    if not failures:
        return snapshot.statuses
    # Worker reports use independent queues. A newer observation can be a retry.
    observed = getattr(snapshot, "timestamp", None)
    failed_ids, failed_names, unkeyed = set(), set(), set()
    for failure in failures:
        at = getattr(failure, "timestamp", None)
        if isinstance(observed, datetime) and isinstance(at, datetime) and at < observed:
            continue
        target = failure.name, failure.path_pair_id
        failed_names.add(target)
        if failure.file_id is None:
            unkeyed.add(target)
        else:
            failed_ids.add(failure.file_id)
    return [
        row for row in snapshot.statuses
        if row.file_id not in failed_ids
        and (row.name, row.path_pair_id) not in (failed_names if row.file_id is None else unkeyed)
    ]


@dataclass(frozen=True, slots=True)
class ExtractionBatch:
    statuses: list[ExtractStatus] | None
    completed: list[ExtractCompletedResult]
    failed: list[ExtractFailedResult]

    @classmethod
    def observe(cls, snapshot: ExtractStatusResult | None, completed: list[ExtractCompletedResult],
                failed: list[ExtractFailedResult]) -> ExtractionBatch:
        return cls(None if snapshot is None else _current_rows(snapshot, failed), completed, failed)

    def active(self, pair: _Pair) -> list[tuple[str, str | None, str | None]]:
        active = []
        for status in self.statuses or ():
            if status.state == ExtractStatus.State.EXTRACTING:
                label = getattr(status, "path_pair_name", None)
                if label is None:
                    label = getattr(pair(status.path_pair_id), "name", None)
                active.append((status.name, status.path_pair_id, label))
        return active

    def terminal_ids(self) -> set[str]:
        return {
            item.file_id if isinstance(item.file_id, str) else ModelFile.build_file_id(item.name, item.path_pair_id)
            for item in chain(self.completed, self.failed)
        }

    def apply_results(self, extracted: set[str], pair: _Pair, warn: Callable[..., None]) -> tuple[
            list[ExtractCompletedResult], list[ExtractFailedResult],
    ]:
        """Retire removed pairs' work without creating any extracted markers for them."""
        def known(item: _Result, kind: str) -> bool:
            if item.path_pair_id is None or pair(item.path_pair_id) is not None:
                return True
            warn("Ignoring extract %s for '%s': pair '%s' no longer exists", kind, item.name, item.path_pair_id)
            return False

        completed = [item for item in self.completed if known(item, "completion")]
        for item in completed:
            key = item.file_id
            if key is None or ControllerPersist._canonical_file_id(key, None) != key:
                key = ModelFile.build_file_id(item.name, item.path_pair_id)
            extracted.add(key)
        return completed, [item for item in self.failed if known(item, "failure")]


def trace_results(completed: list[ExtractCompletedResult], failed: list[ExtractFailedResult],
                  record: Callable[..., None], correlation: Callable[..., str | None]) -> None:
    for results, message, event in ((completed, "extract_completed", "state_transition"),
                                    (failed, "extract_failed", "failure")):
        if results:
            record(
                stage="extract", message=message, event_type=event, category="extract.result", level="info",
                corr_id=correlation(results, "extract"),
                details={"result_count": len(results), "results": [
                    {"name": item.name, "file_id": item.file_id, "is_dir": item.is_dir, "path_pair_id": item.path_pair_id}
                    for item in results
                ]},
            )
