"""Best-effort archive diagnostics shared by the independent transfer stages."""

from __future__ import annotations

import json
from logging import Logger
import os
from typing import Callable, Iterable

from common.breadcrumb_trace import breadcrumb_effectively_enabled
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

    def move_result(self, file_id: str, name: str, result: str, *, error: OSError | None = None, **facts: object) -> None:
        self.emit("move_from_staging_result", lambda: {
            "file_id": file_id, "file_name": name, "result": result,
            **({"error": str(error)} if error is not None else {}), **facts,
        })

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
