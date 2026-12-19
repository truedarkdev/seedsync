"""Best-effort archive diagnostics shared by the independent transfer stages."""

from __future__ import annotations

from contextlib import suppress
import json
from logging import Logger
import os
import time
from typing import Callable, Iterable

from common.breadcrumb_trace import breadcrumb_effectively_enabled, opaque_trace_correlation
from model import Model, ModelFile


class ArchiveTrace:
    """Each producer owns its selector, output gate and last emitted event."""

    def __init__(self, logger: Logger, category: str, breadcrumb: object = None):
        self.logger = logger.getChild("TargetArchiveTrace")
        self.category = category
        self.breadcrumb = breadcrumb
        selector = os.environ.get("SEEDSYNC_TARGET_ARCHIVE_TRACE_FILE_ID")
        self.selector = selector if selector and selector.strip() else None
        self._last: str | None = None

    def enabled(self) -> bool:
        try:
            return self.selector is not None and (
                self.breadcrumb is None or breadcrumb_effectively_enabled(self.breadcrumb, self.category, "info")
            )
        except Exception:
            return False

    @staticmethod
    def _selector_name(selector: str) -> str:
        try:
            parts = json.loads(selector)
        except ValueError:
            return selector
        if isinstance(parts, list) and len(parts) == 2 and isinstance(parts[1], str):
            return parts[1]
        return selector

    def matches(self, name: str, file_id: str | None = None, *, root: bool = True) -> bool:
        selector = self.selector
        if selector is None:
            return False
        try:
            return selector == file_id or (root and (selector == name or self._selector_name(selector) == name))
        except Exception:
            return False

    def emit(self, event: str, payload: dict[str, object] | Callable[[], dict[str, object]]) -> None:
        if not self.enabled():
            return
        try:
            details = payload() if callable(payload) else payload
            signature = json.dumps({"event": event, "target_selector": self.selector, **details}, sort_keys=True)
            if signature != self._last:
                self.logger.info("target_archive_trace %s", signature)
                self._last = signature
        except Exception:
            # Even an I/O failure in the logger must not look like a failed file move.
            return

    def file_event(self, event: str, file: ModelFile, **facts: object) -> None:
        if self.matches(file.name, file.file_id):
            self.emit(event, lambda: {"file": {
                "file_id": file.file_id, "name": file.name, "path_pair_id": file.path_pair_id,
                "path_pair_name": file.path_pair_name, "state": getattr(file.state, "name", file.state),
                "is_dir": file.is_dir, "local_size": file.local_size, "remote_size": file.remote_size,
                "is_extractable": file.is_extractable,
            }, **facts})

    def extraction(self, model: Model, name: str, is_dir: bool, *, file_id: str | None = None,
                   state: object = None) -> None:
        if not self.enabled():
            return
        try:
            file = model.get_file(file_id or name)
            if file.name != name or (file_id is not None and file.file_id != file_id):
                return
            if state is None:
                self.file_event("extracted_marker_added", file, is_dir=is_dir)
            else:
                self.file_event("extract_status", file, is_dir=is_dir, state=getattr(state, "name", state))
        except Exception:
            # Missing or ambiguous identities cannot be attributed to a selected archive.
            return

    def markers_removed(self, event: str, names: Iterable[str]) -> None:
        if self.enabled():
            for name in names:
                if self.matches(name, name):
                    self.emit(event, {"file_name": name, "file_id": ModelFile.build_file_id(name, None)})


class MoveReport:
    """Observe a single placement without deciding its outcome or scheduling scans."""

    def __init__(self, logger: Logger, archive: ArchiveTrace | None, name: str, pair: str | None,
                 staging: str, final: str, file_id: str):
        self.logger, self.name, self.pair = logger, name, pair
        self.roots = staging, final
        self.file_id = file_id
        self.archive = None
        with suppress(Exception):
            if archive is not None and archive.matches(name, file_id) and archive.enabled():
                self.archive = archive

    def attempt(self, source: str, destination: str) -> None:
        with suppress(Exception):
            if self.archive:
                self.archive.emit("move_from_staging_attempt", lambda: {
                    "file_id": self.file_id, "file_name": self.name, "path_pair_id": self.pair,
                    "staging_path": self.roots[0], "final_path": self.roots[1],
                    "source_path": source, "destination_path": destination, "source_exists": os.path.exists(source),
                    "same_path": os.path.normcase(os.path.abspath(source)) == os.path.normcase(os.path.abspath(destination)),
                })

    def result(self, result: str, *, error: OSError | None = None, **facts: object) -> None:
        with suppress(Exception):
            if self.archive:
                self.archive.emit("move_from_staging_result", lambda: {
                    "file_id": self.file_id, "file_name": self.name, "result": result,
                    **({"error": str(error)} if error is not None else {}), **facts,
                })

    def warn(self, message: str, *args: object) -> None:
        with suppress(Exception):
            self.logger.warning(message, self.name, *args)

    def rejected(self, error: OSError) -> None:
        if isinstance(error, FileExistsError):
            self.warn("Refusing to overwrite existing final target for '%s': %s", error)
            self.result("destination_conflict", error=error)
        else:
            self.warn("Failed to move '%s' from staging '%s' to '%s': %s", *self.roots, error)
            self.result("failed", error=error)

    def moved(self, record: Callable[..., None], scan_deferred: bool) -> None:
        with suppress(Exception):
            self.logger.info("Moved '%s' from staging '%s' to '%s'", self.name, *self.roots)
        with suppress(Exception):
            record(stage="lifecycle", message="final_move_before_local_scan", details=lambda: {
                "scanner_side": "local", "targeted": self.pair is not None, "scan_deferred": scan_deferred,
                "monotonic_ms": time.monotonic_ns() // 1_000_000,
            }, corr_id=opaque_trace_correlation(self.file_id))
        self.result("moved")
