"""Retire regular transfers and admit only current, scoped scanner evidence."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import NamedTuple
import os

from system import SystemFile

from .pending_completion_floor import completion_job_identity
from .placement_completion import MoveBinding
from .regular_probes import RegularProbeWindow
from .scan import ScannerResult
from .scan.authority import datetime_strictly_after


class RegularRetirement(NamedTuple):
    """Field order is the active scanner's request protocol."""

    file_id: str
    name: str
    pair_id: str | None
    job: tuple[int, str]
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

    def current(self, record: RegularRetirement) -> bool:
        if self.refreshing or not self.contains(record.name, record.pair_id):
            return False
        binding = self.binding(record.file_id, record.pair_id)
        return type(binding.lifecycle_epoch) is int and binding == (
            record.lifecycle, record.refresh_generation, record.final_root, record.staging_root,
        )

    def permits(self, record: RegularRetirement, own_fence) -> bool:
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


class PendingRegular:
    """Own transient jobs, the latest proof set and the bounded probe rotation."""

    def __init__(self) -> None:
        self._records: dict[str, RegularRetirement] = {}
        self._proofs: dict[str, dict] = {}
        self._window = RegularProbeWindow()
        self._session = None
        self._generation = 0

    @property
    def session(self):
        return self._session

    def record(self, file_id):
        return self._records.get(file_id)

    def has_proof(self, file_id):
        return file_id in self._proofs

    def requested(self, record):
        if record is not None and self._window.requests is not None:
            return record in self._window.requests
        return None

    def discard(self, file_id):
        self._records.pop(file_id, None)
        self._proofs.pop(file_id, None)

    def take_over(self, file_id, job_id):
        record = self.record(file_id)
        if record is not None and type(job_id) is int and job_id >= record.job[0]:
            self.discard(file_id)

    def retire(self, file_id, name, pair_id, job, binding: MoveBinding):
        identity = completion_job_identity(job)
        if identity is None or identity[1] != "pget" or not isinstance(name, str) or (
            os.path.basename(name) != name or name in ("", ".", "..") or "/" in name or "\\" in name
        ):
            return
        epoch = binding.lifecycle_epoch
        if type(epoch) is not int or epoch < 0 or not all(
            isinstance(path, str) and path for path in (binding.final_root, binding.staging_root)
        ):
            return
        self._proofs.pop(file_id, None)
        self._records[file_id] = RegularRetirement(
            file_id, name, pair_id, identity, datetime.now(), epoch,
            binding.final_root, binding.staging_root, binding.refresh_generation,
        )

    def current(self, file_id, authority: RegularAuthority, own_fence=None):
        proof = self._proofs.get(file_id)
        record = self.record(file_id)
        if proof is None or record is None or not authority.current(record):
            return None
        root = proof.get("root")
        if (proof.get("file_id") != file_id or proof.get("name") != record.name
                or proof.get("pair_id") != record.pair_id or proof.get("job") != record.job
                or completion_job_identity(proof.get("job")) is None
                or proof.get("retired_at") != record.retired_at
                or type(proof.get("lifecycle")) is not int or proof.get("lifecycle") != record.lifecycle
                or self._session != authority.session or proof.get("scan_session") != self._session
                or type(proof.get("scan_generation")) is not int or proof.get("scan_generation") != self._generation
                or datetime_strictly_after(proof.get("started_at"), record.retired_at) is not True
                or not isinstance(root, SystemFile) or root.is_dir or root.name != record.name
                or root.path_pair_id != record.pair_id or root.status_sidecar_ready or root.has_staging_collision
                or not isinstance(proof.get("source_identity"), tuple) or len(proof["source_identity"]) != 6
                or not isinstance(proof.get("root_authority"), dict) or not authority.permits(record, own_fence)):
            return None
        return proof

    def observe(self, result, generation, authority: RegularAuthority):
        session = authority.session
        if self._session != session:
            self._session, self._generation = session, 0
            self._window = RegularProbeWindow()
            self._proofs.clear()
        if (isinstance(result, ScannerResult) and isinstance(session, str) and session
                and result.session_token == session and type(result.generation) is int
                and self._generation < result.generation <= generation):
            # A successor supersedes all previous evidence, including on failure.
            self._generation = result.generation
            self._window.consumed()
            self._proofs.clear()
            incoming = getattr(result, "pending_regular_proofs", None)
            if not result.failed and isinstance(incoming, dict):
                for file_id, proof in incoming.items():
                    if file_id in self._records and isinstance(proof, dict):
                        self._proofs[file_id] = dict(proof, scan_session=session, scan_generation=self._generation)
        for file_id in tuple(self._proofs):
            if self.current(file_id, authority) is None:
                del self._proofs[file_id]
                self._window.invalidate()

    def schedule(self, authority: RegularAuthority, setter, force_scan):
        records = [record for file_id, record in sorted(self._records.items())
                   if file_id not in self._proofs and authority.current(record)]
        self._window.publish(records, setter, force_scan)
