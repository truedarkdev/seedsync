"""Retire regular transfers and admit only current, scoped scanner evidence."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from time import monotonic
from typing import NamedTuple
import os

from system import SystemFile
from model import ModelFile

from .pending_completion_floor import regular_job_identity
from .placement_completion import MoveBinding
from .regular_probes import RegularProbeWindow
from .scan.contract import ScannerResult
from .scan.scanner_process import ScannerProcess
from .scan.authority import ScanToken, datetime_strictly_after


def _local_snapshot(process, pair):
    """A busy scanner cannot delay peer publication or grant a restart."""
    if not isinstance(process, ScannerProcess) or not process.root_scan_admission_lock.acquire(blocking=False):
        return None
    try:
        return process.root_scan_authority_snapshot(pair)
    finally:
        process.root_scan_admission_lock.release()


@dataclass(frozen=True, slots=True)
class QueueCheck:
    """An acknowledged Queue attempt, distinct from a native job identity."""
    sequence: int


class RegularRetirement(NamedTuple):
    """Field order is the active scanner's request protocol."""

    file_id: str
    name: str
    pair_id: str | None
    job: tuple[int, str] | QueueCheck
    retired_at: datetime
    lifecycle: int
    final_root: str
    staging_root: str
    refresh_generation: int | None


class RegularAuthority(NamedTuple):
    session: str | None
    refreshing: bool
    binding: Callable[[str, str | None], MoveBinding]
    contains: Callable[[str, str | None], bool]
    fences: dict
    owns_queue: Callable[[str, int], bool] | None = None

    def current(self, record: RegularRetirement, *, queued: bool = False) -> bool:
        if self.refreshing:
            return False
        if queued:
            if (not isinstance(record.job, QueueCheck) or self.owns_queue is None
                    or self.owns_queue(record.file_id, record.job.sequence) is not True):
                return False
        elif not self.contains(record.name, record.pair_id):
            return False
        binding = self.binding(record.file_id, record.pair_id)
        return type(binding.lifecycle_epoch) is int and binding == (
            record.lifecycle, record.refresh_generation, record.final_root, record.staging_root,
        )

    def permits(self, record: RegularRetirement, own_fence: tuple[object, str, int, int] | None) -> bool:
        if not isinstance(self.fences, dict):
            return False
        key = record.pair_id, record.name
        entries = self.fences.get(key)
        if own_fence is None:
            return not entries
        pair, name, generation, token = own_fence
        return (pair, name) == key and type(generation) is int and type(token) is int and (
            entries == {token: (generation, "pending", None)}
        )


@dataclass(slots=True)
class _FirstObservation:
    deadline: float
    displayed: bool = False
    preview: tuple[SystemFile, object, object, object] | None = None


class _Stopping(NamedTuple):
    retired: RegularRetirement
    pair_name: str | None
    sequence: int
    displaced: bool = False


class PendingRegular:
    """Own transient jobs, the latest proof set and the bounded probe rotation."""

    def __init__(self) -> None:
        self._records: dict[str, RegularRetirement] = {}
        self._proofs: dict[str, dict[str, object]] = {}
        self._checking: dict[str, _FirstObservation] = {}
        self._deferred_moves: set[str] = set()
        self._moving: dict[str, tuple[SystemFile, object]] = {}
        self._verified_stage: set[str] = set()
        self._local_baseline: dict[str, ScanToken] = {}
        self._stopping: dict[str, _Stopping] = {}
        self._queued: set[str] = set()
        self._unsupported_links: set[str] = set()
        self._window = RegularProbeWindow()
        self._session = None
        self._generation = 0

    @property
    def session(self):
        return self._session

    def record(self, file_id: str) -> RegularRetirement | None:
        return self._records.get(file_id)

    def has_proof(self, file_id):
        return file_id in self._proofs

    def stopping(self, key: str) -> bool:
        return key in self._stopping

    def hold_stop(self, file: ModelFile, sequence: int) -> None:
        """A provisional Stop marker can retire the row before the operation settles."""
        key = file.file_id
        previous = self._stopping.get(key)
        if previous is not None:
            self._stopping[key] = previous._replace(sequence=sequence)
            return
        record = self.record(key)
        if record is not None and regular_job_identity(record.job) is not None:
            self._stopping[key] = _Stopping(record, file.path_pair_name, sequence)

    def release_stop(self, key: str) -> bool:
        held = self._stopping.pop(key, None)
        return held is None or not held.displaced

    def rollback_stop(self, key: str, sequence: int, controller, *, marked: bool) -> None:
        held = self._stopping.get(key)
        if marked or held is None or held.sequence != sequence:
            return
        from .automatic_placement import move_publication_binding

        if not self.release_stop(key):
            return
        record = held.retired
        binding = move_publication_binding(controller, key, record.pair_id)
        if (self.record(key) is not None or binding != (
                record.lifecycle + 1, record.refresh_generation, record.final_root, record.staging_root)):
            return
        # A failed Stop restores the obligation to check the file. No previous
        # scan, transfer counter or placement receipt crosses the lifecycle.
        pending = controller._pending_completions
        if not pending.contains_scope(record.name, record.pair_id):
            pending.add((record.name, record.pair_id, held.pair_name))
        pending.invalidate_authority(key)
        self.retire(key, record.name, record.pair_id, record.job, binding,
                    local_process=controller._Controller__local_scan_process)
        controller._Controller__model_builder.request_rebuild()

    def protects_stage(self, file: ModelFile, queue: bool, scans) -> bool:
        """Only positive evidence can distinguish a partial restart from a missing probe."""
        key = file.file_id
        record = self.record(key)
        if record is None or regular_job_identity(record.job) is None:
            return False
        if not (queue and file.state == ModelFile.State.DEFAULT and file.resume_checkpoint_present
                and file.remote_size is not None and file.local_size is not None
                and 0 < file.local_size < file.remote_size and key not in self._verified_stage):
            return True
        # A current Local scan must independently establish a resumable partial
        # after this job retired. A failed or empty point probe cannot do so.
        pair = record.pair_id
        baseline = self._local_baseline.get(key)
        evidence = scans.evidence()
        local, process = evidence.progressive, evidence.local_scan
        if pair is None or local is None or process is None or evidence.builder is None:
            return True
        snapshot = _local_snapshot(process, pair)
        if snapshot is None:
            return True
        if baseline is None or baseline[0] != snapshot[0]:
            self._local_baseline[key] = snapshot[:2]
            return True
        token = local.completed_pair_token(pair)
        if (token is None or token[0] != baseline[0] or token[1] <= baseline[1]
                or not snapshot[2] <= token[1] <= snapshot[1]):
            return True
        root = local.completed_pair_root(pair, record.name, token)
        return not (root is not None and root is evidence.builder.get_local_source_root(key)
                    and not root.is_dir and root.is_staging and root.status_sidecar_ready
                    and not (root.scan_incomplete or root.has_staging_collision or root.name_lossy)
                    and root.size == file.local_size and root.status_sidecar_coverage == (root.size, file.remote_size))

    def defer_move(self, file_id: str) -> None:
        """A deferred placement can retry on a new proof while Local is still busy."""
        if file_id in self._proofs:
            self._deferred_moves.add(file_id)

    def requested(self, record: RegularRetirement | None) -> bool | None:
        if record is not None and self._window.requests is not None:
            return record in self._window.requests
        return None

    def link_candidate(self, file_id: str) -> RegularRetirement | None:
        return None if file_id in self._unsupported_links else self.record(file_id)

    def defer_link(self, record: RegularRetirement) -> None:
        # Capability failure blocks only this peer strategy for this job.
        # Ordinary idle placement still has the full copy fallback.
        if self.record(record.file_id) is record:
            self._unsupported_links.add(record.file_id)

    def discard(self, file_id: str) -> None:
        self._local_baseline.pop(file_id, None)
        self._verified_stage.discard(file_id)
        self._moving.pop(file_id, None)
        self._deferred_moves.discard(file_id)
        self._unsupported_links.discard(file_id)
        self._queued.discard(file_id)
        self._checking.pop(file_id, None)
        self._records.pop(file_id, None)
        self._proofs.pop(file_id, None)

    def take_over(self, file_id, job_id):
        held = self._stopping.get(file_id)
        if held is not None and type(job_id) is int and job_id > held.retired.job[0]:
            # The replacement is not evidence that Stop settled. Its own
            # registration must survive a late result for the earlier job.
            self._stopping[file_id] = held._replace(displaced=True)
        record = self.record(file_id)
        if record is not None and type(job_id) is int and (
                isinstance(record.job, QueueCheck) or job_id >= record.job[0]):
            self.discard(file_id)

    def retire(self, file_id: str, name: object, pair_id: str | None, job: object, binding: MoveBinding,
               *, local_process=None) -> None:
        identity = regular_job_identity(job)
        if identity is not None and self._register(file_id, name, pair_id, identity, binding) and self._session:
            baseline = _local_snapshot(local_process, pair_id)
            if baseline is not None:
                self._local_baseline[file_id] = baseline[:2]
            # This deadline controls the waiting row, never completion evidence.
            self._checking[file_id] = _FirstObservation(monotonic() + 10)

    def check_queue(
            self, file_id: str, name: str, pair_id: str, sequence: int, authority: RegularAuthority,
    ) -> SystemFile | None:
        """Request a fresh, scoped Stage check after an unseen transfer leaves the engine idle."""
        if (type(sequence) is not int or sequence <= 0 or authority.refreshing or authority.owns_queue is None
                or authority.owns_queue(file_id, sequence) is not True):
            return None
        check = QueueCheck(sequence)
        existing = self.record(file_id)
        if existing is None or existing.job != check:
            if self._register(file_id, name, pair_id, check, authority.binding(file_id, pair_id)):
                self._queued.add(file_id)
            return None
        proof = self.current(file_id, authority, queued=True)
        root = proof.get("root") if proof else None
        return root if isinstance(root, SystemFile) else None

    def accept_queue(self, file_id: str, sequence: int) -> None:
        """Only a successful idle handoff makes the check available to placement."""
        record = self.record(file_id)
        if record is not None and record.job == QueueCheck(sequence):
            self._queued.discard(file_id)

    def _register(
            self, file_id: str, name: object, pair_id: str | None,
            identity: tuple[int, str] | QueueCheck, binding: MoveBinding,
    ) -> bool:
        if not isinstance(name, str) or (
            os.path.basename(name) != name or name in ("", ".", "..") or "/" in name or "\\" in name
        ):
            return False
        epoch = binding.lifecycle_epoch
        if (type(epoch) is not int or epoch < 0
                or not isinstance(binding.final_root, str) or not binding.final_root
                or not isinstance(binding.staging_root, str) or not binding.staging_root):
            return False
        self.discard(file_id)
        self._records[file_id] = RegularRetirement(
            file_id, name, pair_id, identity, datetime.now(), epoch,
            binding.final_root, binding.staging_root, binding.refresh_generation,
        )

        return True

    def hold_for_observation(self, file_id: str, authority: RegularAuthority) -> bool:
        check = self._checking.get(file_id)
        if check is None or self._session != authority.session:
            return False
        record = self._records[file_id]
        if (self.requested(record) is not True or not authority.current(record)
                or not authority.permits(record, None)):
            return False
        check.displayed = True
        return True

    def _release_checks(self, authority: RegularAuthority, started: datetime | None) -> bool:
        if not self._checking:
            return False
        now, wake = monotonic(), False
        for key, check in tuple(self._checking.items()):
            record = self._records[key]
            observed = (started is not None and self.requested(record) is True
                        and datetime_strictly_after(started, record.retired_at) is True)
            if (observed or now >= check.deadline or self._session != authority.session
                    or not authority.current(record)):
                wake |= check.displayed
                del self._checking[key]
        return wake

    def current(
            self, file_id: str, authority: RegularAuthority,
            own_fence: tuple[object, str, int, int] | None = None, *, queued: bool = False,
    ) -> dict[str, object] | None:
        return self._validate(file_id, authority, self._proofs.get(file_id), self._generation, own_fence, queued)

    def presentation_probe(
            self, file_id: str, authority: RegularAuthority, process: object,
    ) -> dict[str, object] | None:
        """Read a result that finished during this build. Never adopt it for placement."""
        record = self.record(file_id)
        if (not isinstance(process, ScannerProcess) or record is None or not self.requested(record) or not self._session
                or self._session != authority.session or regular_job_identity(record.job) is None):
            return None
        snapshot = process.published_regular_probe(file_id, self._session)
        if snapshot is None or snapshot[0] <= self._generation:
            return None
        generation, raw = snapshot
        proof = dict(raw, scan_session=self._session, scan_generation=generation)
        return self._validate(file_id, authority, proof, generation, None, False)

    def bind_moving_stage(self, key: str, local: SystemFile | None, proof: dict[str, object]) -> None:
        """Remember which earlier Local checkpoint a verified Stage display superseded."""
        # A session change invalidates display evidence. It does not settle
        # the retired transfer or grant custody to an incoming command.
        self._verified_stage.add(key)
        self._moving.pop(key, None)
        if (local is not None and not local.is_dir and local.is_staging and local.size > 0
                and not (local.has_staging_collision or local.scan_incomplete or local.name_lossy)):
            self._moving[key] = local, proof["source_identity"]

    def matches_moving_stage(self, key: str, local: SystemFile | None, proof: dict[str, object]) -> bool:
        prior = self._moving.get(key)
        return prior is not None and prior[0] is local and prior[1] == proof["source_identity"]

    def bind_preview(self, key: str, active: SystemFile, proof: dict[str, object], local_token: object) -> None:
        check = self._checking.get(key)
        if check is not None:
            check.preview = active, proof["root"], proof["source_identity"], local_token

    def retain_preview(
            self, key: str, active: SystemFile | None, proof: dict[str, object], local_token: object, *, fresh: bool,
    ) -> bool:
        check = self._checking.get(key)
        now = monotonic()
        if check is None or check.preview is None or now >= check.deadline:
            return False
        checkpoint, root, identity, baseline = check.preview
        if (active is not checkpoint or proof["root"] is not root or proof["source_identity"] != identity
                or (local_token is not None and baseline != local_token)):
            return False
        # Bound gaps in positive confirmation. A cached turn cannot renew
        # this wait, and an expired or unverified wait cannot be revived.
        if fresh:
            check.deadline = now + 10
        return True

    def _validate(
            self, file_id: str, authority: RegularAuthority, proof: dict[str, object] | None, generation: int,
            own_fence: tuple[object, str, int, int] | None, queued: bool,
    ) -> dict[str, object] | None:
        record = self.record(file_id)
        if (queued != (file_id in self._queued) or proof is None or record is None
                or not authority.current(record, queued=queued)):
            return None
        root = proof.get("root")
        if (proof.get("file_id") != file_id or proof.get("name") != record.name
                or proof.get("pair_id") != record.pair_id or proof.get("job") != record.job
                or (not isinstance(record.job, QueueCheck) and regular_job_identity(proof.get("job")) is None)
                or proof.get("retired_at") != record.retired_at
                or type(proof.get("lifecycle")) is not int or proof.get("lifecycle") != record.lifecycle
                or self._session != authority.session or proof.get("scan_session") != self._session
                or type(proof.get("scan_generation")) is not int or proof.get("scan_generation") != generation
                or datetime_strictly_after(proof.get("started_at"), record.retired_at) is not True
                or not isinstance(root, SystemFile) or root.is_dir or root.name != record.name
                or root.path_pair_id != record.pair_id or root.status_sidecar_ready or root.has_staging_collision
                or not isinstance(identity := proof.get("source_identity"), tuple) or len(identity) != 6
                or not isinstance(proof.get("root_authority"), dict) or not authority.permits(record, own_fence)):
            return None
        return proof

    def observe(self, result: object, generation: int, authority: RegularAuthority) -> bool:
        """Wake displayed handoffs and deferred placements with renewed evidence."""
        session = authority.session
        last = self._generation if self._session == session else 0
        accepted = result if (
            isinstance(result, ScannerResult) and isinstance(session, str) and session
            and result.session_token == session and type(result.generation) is int
            and last < result.generation <= generation
        ) else None
        released = self._release_checks(authority, accepted.scan_started_at if accepted else None)
        if self._session != session:
            self._session, self._generation = session, 0
            self._window = RegularProbeWindow()
            self._moving.clear()
            self._deferred_moves.clear()
            self._proofs.clear()
        if accepted is not None:
            # A successor supersedes all previous evidence, including on failure.
            self._generation = accepted.generation
            self._window.consumed()
            self._proofs.clear()
            incoming = getattr(accepted, "pending_regular_proofs", None)
            if not accepted.failed and isinstance(incoming, dict):
                for file_id, proof in incoming.items():
                    if file_id in self._records and isinstance(proof, dict):
                        self._proofs[file_id] = dict(proof, scan_session=session, scan_generation=self._generation)
        for key in tuple(self._queued):
            if not authority.current(self._records[key], queued=True):
                self.discard(key)
        for file_id in tuple(self._proofs):
            if self.current(file_id, authority, queued=file_id in self._queued) is None:
                del self._proofs[file_id]
                self._window.invalidate()
            elif accepted is not None and file_id in self._deferred_moves:
                self._deferred_moves.remove(file_id)
                released = True
        return released

    def schedule(self, authority: RegularAuthority, setter, force_scan):
        records, refresh = [], []
        for key, record in sorted(self._records.items()):
            if key not in self._proofs:
                if authority.current(record, queued=key in self._queued):
                    records.append(record)
            elif regular_job_identity(record.job) is not None and authority.current(record):
                # The poll can still be in flight when this proof arrives.
                # A later scan must observe the file again, not carry credit.
                refresh.append(record)
        self._window.publish(records, setter, force_scan, refresh=refresh)
