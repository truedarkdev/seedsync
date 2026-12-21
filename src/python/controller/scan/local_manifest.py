"""One local scan's manifest, visit order and results in original name order."""

from system import SystemFile

from .schedule import ScanSchedule


def confirm_final_folder(row: SystemFile, staged: set[str]) -> None:
    """A complete Stage listing omitted this whole directory, as in a child merge."""
    if (row.is_dir and row.name not in staged and not row.name_lossy and not row.is_staging
            and not row.has_staging_collision and row.has_staging_origin is None):
        row.has_staging_origin = False


class LocalRootManifest:
    def __init__(self, final: set[str], staged: set[str], pair: str | None, schedule: ScanSchedule | None):
        self.names = sorted(final.union(staged))
        self.visits = schedule.visit_order(pair, self.names) if schedule else self.names
        self._staged = staged
        self._results: dict[str, SystemFile] = {}
        # The accumulator uses decoded root names. A later literal spelling
        # must not hide an earlier lossy root in this manifest.
        self._lossy: set[str] = set()
        for name in self.names:
            if not name.isascii():
                decoded = name.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
                if decoded != name:
                    self._lossy.add(decoded)

    def remember(self, raw_name: str, row: SystemFile, *, paired: bool) -> None:
        if row.name in self._lossy:
            row.name_lossy = True
        if paired and row.name == raw_name:
            confirm_final_folder(row, self._staged)
        self._results[raw_name] = row

    def complete(self) -> list[SystemFile]:
        # Preserve distinct raw spellings even when their display names coincide.
        return [self._results[name] for name in self.names if name in self._results]
