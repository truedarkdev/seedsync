"""Active scanner scheduling for transfer status and Stop readiness."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Iterable

from model import Model, ModelError, ModelFile


@dataclass
class ActiveScanDemand:
    ready: set[str] = field(default_factory=set)
    pending: set[str] = field(default_factory=set)
    next_check: datetime | None = None
    awaiting: set[str] = field(default_factory=set)
    seen: set[str] = field(default_factory=set)

    def await_status(self, roots: Iterable[str] = ()) -> None:
        self.awaiting = set(roots)
        self.seen.clear()

    def needs_status(self, scan: object, *, idle: bool, retry: bool) -> bool:
        """Wake an idle status poll once for each reappearing active root."""
        if not self.awaiting or scan is None or getattr(scan, "failed", False):
            return False
        observed = self.awaiting.intersection(
            ModelFile.build_file_id(root.name, getattr(root, "path_pair_id", None))
            for root in getattr(scan, "files", ()) if isinstance(getattr(root, "name", None), str)
        )
        if not observed:
            self.await_status()
            return False
        self.seen.intersection_update(observed)
        if retry or not idle or observed == self.seen:
            return False
        self.seen = observed
        return True

    def check_stoppability(
        self, active: set[str], scan: object, model: Model | None, force: Callable[[], None], now: datetime,
    ) -> None:
        """Only healthy observations may authorize Stop on a regular file."""
        observed = set()
        ready = self.ready & active
        if scan is not None:
            ready.clear()
            if not getattr(scan, "failed", False):
                for root in getattr(scan, "files", ()) or ():
                    key = ModelFile.build_file_id(root.name, getattr(root, "path_pair_id", None))
                    if key in active:
                        observed.add(key)
                        if getattr(root, "is_dir", False) or getattr(root, "status_sidecar_ready", False):
                            ready.add(key)
                        else:
                            ready.discard(key)

        # Directories do not need a pget checkpoint, even on a failed scan.
        for key in active - observed:
            try:
                file = model.get_file(key)
            except (AttributeError, ModelError):
                continue
            if isinstance(file, ModelFile) and file.is_dir:
                ready.add(key)

        self.ready = ready
        pending = active - ready
        newly_pending = not pending.issubset(self.pending)
        self.pending = pending
        if not pending:
            self.next_check = None
        elif newly_pending or self.next_check is None or now >= self.next_check:
            force()
            # LFTP persists pget status snapshots every two seconds.
            self.next_check = now + timedelta(seconds=2)
