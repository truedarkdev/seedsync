from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from logging import Logger
from typing import TYPE_CHECKING

from model import Model, ModelError, ModelFile

from .placement_completion import PlacementCompletion

if TYPE_CHECKING:
    from .scan import ScannerProcess


@dataclass(frozen=True)
class PlacementProjection:
    """Project durable placement and wake only the scanner current at publication."""

    model: Callable[[], Model]
    clear_retry: Callable[[str, bool], None]
    publish: Callable[[ModelFile, PlacementCompletion], None]
    active_scanner: Callable[[], ScannerProcess]
    logger: Logger

    def root(self, file_id: str, root: str, pair_id: str | None) -> ModelFile:
        try:
            file = self.model().get_file(file_id)
        except ModelError:
            file = None
        if file is None:
            file = ModelFile(root, True)
            file.path_pair_id = pair_id
        return file

    def publish_durable(self, file: ModelFile, *, project_history: bool) -> None:
        self.publish(file, PlacementCompletion.durable_publication(project_history=project_history))

    def wake_effect(self) -> Callable[[], None]:
        return partial(self._wake_if_current, self.active_scanner())

    def _wake_if_current(self, scanner: ScannerProcess) -> None:
        # A replacement scanner already starts with a new active inventory.
        if scanner is self.active_scanner():
            try:
                scanner.force_scan()
            except Exception:
                self.logger.warning("Could not request the post-retirement active scan", exc_info=True)
