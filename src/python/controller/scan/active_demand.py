"""Active scanner scheduling for transfer status and Stop readiness."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Iterable

from model import Model, ModelError, ModelFile


# LFTP saves PGET checkpoints every 250 ms. Back off to the normal
# stoppability cadence when a connection has yet to deliver any payload.
_FIRST_RETRIES = tuple(timedelta(milliseconds=ms) for ms in (250, 500, 1000, 1000))


@dataclass
class ActiveScanDemand:
    ready: set[str] = field(default_factory=set)
    pending: set[str] = field(default_factory=set)
    next_check: datetime | None = None
    awaiting: set[str] = field(default_factory=set)
    seen: set[str] = field(default_factory=set)
    first_checks: dict[str, int] = field(default_factory=dict)
    first_due: datetime | None = None

    @staticmethod
    def _unmeasured(model: Model | None, key: str) -> bool:
        if model is None:
            return False
        try:
            file = model.get_file(key)
        except (AttributeError, ModelError):
            return False
        return (isinstance(file, ModelFile) and file.file_id == key and not file.is_dir
                and file.state == ModelFile.State.DOWNLOADING and not file.explicitly_stopped
                and file.remote_present and file.remote_size is not None and file.remote_size > 0
                and not file.final_move_pending and file.transferred_size is None)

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
        for key in self.first_checks.keys() - pending:
            del self.first_checks[key]
        if not pending:
            self.next_check = self.first_due = None
            return

        # A completed Active pass can arm one earlier check. All active
        # roots share that wake. Do not retry an unanswered or failed read.
        if scan is not None:
            self.first_due = None
            if getattr(scan, "failed", None) is False:
                for key in pending:
                    if self._unmeasured(model, key):
                        step = self.first_checks.setdefault(key, 0)
                        if step < len(_FIRST_RETRIES):
                            due = now + _FIRST_RETRIES[step]
                            if self.first_due is None or due < self.first_due:
                                self.first_due = due

        if newly_pending or self.next_check is None or now >= self.next_check:
            self.first_due = None
        elif self.first_due is not None and now >= self.first_due:
            self.first_due = None
            waiting = [key for key, step in self.first_checks.items()
                       if step < len(_FIRST_RETRIES) and self._unmeasured(model, key)]
            if not waiting:
                return
            for key in waiting:
                self.first_checks[key] += 1
        else:
            return
        force()
        self.next_check = now + timedelta(seconds=2)
