"""Final publication evidence and stale active roots for one scanner generation."""

from dataclasses import dataclass, field

from model import ModelFile
from system import SystemFile


@dataclass
class FinalMoveVisibility:
    published: set[str] = field(default_factory=set)
    awaiting_scan: set[str] = field(default_factory=set)

    def awaiting_active_scan(self, file_id: str) -> None:
        """Keep a settled Final move visible until a healthy Active scan catches up."""
        self.awaiting_scan.add(file_id)

    def revoke(self, file_id: str) -> None:
        self.published.discard(file_id)
        self.awaiting_scan.discard(file_id)

    def active_roots(self, roots: list[SystemFile], *, failed: bool) -> tuple[list[SystemFile], set[str]]:
        """Ignore old Stage observations until a healthy scan sees their absence."""
        if not self.awaiting_scan:
            return roots, set()
        visible, suppressed = [], set()
        for root in roots:
            file_id = ModelFile.build_file_id(root.name, getattr(root, "path_pair_id", None))
            if file_id in self.awaiting_scan:
                suppressed.add(file_id)
            else:
                visible.append(root)
        if not failed:
            self.awaiting_scan.intersection_update(suppressed)
        return visible, suppressed
