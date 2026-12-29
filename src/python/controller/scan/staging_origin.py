"""Bounded observation of one failed Stage manifest visit. Never grants scan coverage."""

import os
import re
import stat
import time
from dataclasses import dataclass

from common import Constants
from common.breadcrumb_trace import opaque_trace_correlation
from model import ModelFile
from system import SystemScanner

from ..placement_namespace import PRIVATE_COLLISION_ARTIFACT
from .producer_trace import BreadcrumbEmitter
from .schedule import ScanSchedule


def _kind(path: str) -> str:
    try:
        mode = os.lstat(path).st_mode
    except FileNotFoundError:
        return "absent"
    except PermissionError:
        return "denied"
    except OSError:
        return "unknown"
    return "file" if stat.S_ISREG(mode) else "directory" if stat.S_ISDIR(mode) else "other"


@dataclass(frozen=True)
class StageRun:
    trace: BreadcrumbEmitter
    generation: int
    scan_digest: str
    targeted: bool
    selected: str | None


class StageVisit:
    def __init__(self, run: StageRun, temporary: bool) -> None:
        self.run = run
        self.started_ns = time.monotonic_ns()
        self.suffix = Constants.LFTP_TEMP_FILE_SUFFIX if temporary else None
        self.aliases: set[str] = set()
        self.overflow = False

    def observe(self, entry: os.DirEntry) -> None:
        """Track raw temporary spellings separately from the normalized manifest."""
        suffix = self.suffix
        if suffix and entry.name != suffix and entry.name.endswith(suffix):
            if len(self.aliases) < 256:
                self.aliases.add(entry.name[:-len(suffix)])
            else:
                self.overflow = True

    def missing(self, pair: str | None, name: str, scanner: SystemScanner, final: str,
                listed_final: bool, schedule: ScanSchedule | None) -> None:
        """Resamples describe the failure boundary, never the missing entry's prior identity."""
        if not name or name in (".", "..") or os.path.basename(name) != name or "\\" in name:
            return
        file_id = ModelFile.build_file_id(name, pair)
        digest = opaque_trace_correlation(file_id)
        caller, preferred = schedule.visit_origin(pair, name) if schedule else ("unspecified", False)
        path = os.path.join(scanner.path_to_scan, name)
        temporary = path + self.suffix if self.suffix else None
        details = {
            "schema": "staging_visit.v1", "root_id": digest,
            "failure_root_ref": opaque_trace_correlation("scan-root|" + file_id),
            "failure_pair_ref": opaque_trace_correlation("scan-pair|" + pair) if pair else None,
            "generation": self.run.generation, "scan_digest": self.run.scan_digest,
            "targeted": self.run.targeted, "trigger": self.run.selected or caller, "preferred": preferred,
            "manifest_age_ms": (time.monotonic_ns() - self.started_ns) // 1_000_000,
            "listed_temporary": True if name in self.aliases else None if self.overflow else False,
            "listed_final": listed_final,
            "artifact": "retirement" if PRIVATE_COLLISION_ARTIFACT.fullmatch(name) else
                        "fuse" if re.fullmatch(r"\.fuse_hidden[0-9a-f]{16}", name) else "ordinary",
            "operation": scanner.missing_operation or "unknown",
            "stage_base": scanner.manifest_stage_state(),
            "ordinary_now": _kind(path), "temporary_now": _kind(temporary) if temporary else None,
            "final_now": _kind(os.path.join(final, name)),
        }
        self.run.trace.record(
            "local_scanner", "staging_visit_missing", details, category="scan.authority", level="warning",
            stage="root_scan", event_type="failure", trace_scope="flow", corr_id="completion:" + digest,
            flow_id=f"local:{self.run.scan_digest}:{self.run.generation}",
        )
