"""Source binding and staged checkpoint eligibility for transfer recovery."""

from __future__ import annotations

from collections import Counter
from concurrent.futures import Future
from contextlib import suppress
from dataclasses import dataclass, field, replace
from enum import Enum, auto
from logging import Logger
from queue import Queue
import errno
import hashlib
import json
import math
import os
import stat
from threading import Thread
from typing import TYPE_CHECKING, AbstractSet, Callable, Container, Iterable, Iterator, Mapping, TypeVar

from common import Constants
from common.lftp_status import MAX_LFTP_PGET_STATUS_BYTES, parse_lftp_pget_status_bytes
from lftp import Lftp
from lftp.resume_gap import ResumeGap
from model.transfer import TransferKind, TransferStatus
from model import ModelFile
from scan_fs import stream_root_fingerprint
from system import SystemFile
from system.scanner import is_unlinked_fuse_file

from .placement_commands import retry_paths_overlap
from .persist_keys import has_persist_marker, marker_paths_for_pair
from .scan.authority import PairId, ScanToken
from .storage_geometry import safe_local_candidate

if TYPE_CHECKING:
    from common.path_pair import PathPair

    from .command import Command
    from .controller_persist import ControllerPersist


def pending_saved_folder(
        file_id: str, saved: tuple[str, str], reads: StartupStageReads | None, ingress: Queue[Command],
) -> bool:
    """A saved Queue owns its root across both command and proof handoffs."""
    from .command import Command

    request = reads.pending_folder(file_id) if reads is not None else None
    if request is not None and request.saved_identity == saved:
        return True
    with ingress.mutex:
        return any(command.filename == file_id and command.origin == "startup_recovery"
                   and command.action is Command.Action.QUEUE
                   and (command.saved_folder_result is None or
                        command.saved_folder_result.request.saved_identity == saved)
                   for command in ingress.queue)


class FileResumePermission(Enum):
    NONE = auto()
    SOURCE_BOUND = auto()
    LEGACY_GET = auto()


_NO_SOURCE_BINDING = object()


def file_resume_permission(
        file_id: str, is_dir: bool, source_identity: tuple[int, int] | None,
        source_bindings: Mapping[str, tuple[int, int]],
        confirmed_starts: Mapping[str, int | float] | None = None,
) -> FileResumePermission:
    if is_dir or not isinstance(source_identity, tuple) or len(source_identity) != 2 or \
            type(source_identity[0]) is not int or type(source_identity[1]) is not int:
        return FileResumePermission.NONE
    saved = source_bindings.get(file_id, _NO_SOURCE_BINDING)
    if saved is not _NO_SOURCE_BINDING:
        return FileResumePermission.SOURCE_BOUND if saved == source_identity else FileResumePermission.NONE
    # The v0.9.2 confirmed start can only authorize LFTP's guarded contiguous
    # GET path. A recorded binding, even a stale one, blocks this migration.
    if confirmed_starts is not None:
        started = confirmed_starts.get(file_id)
        if type(started) in (int, float) and math.isfinite(started) and source_identity[1] <= started:
            return FileResumePermission.LEGACY_GET
    return FileResumePermission.NONE


_TEMP_SUFFIX = Constants.LFTP_TEMP_FILE_SUFFIX
_STATUS_SUFFIX = ".lftp-pget-status"
SafeStageEntry = Callable[[str, str, bool], str | None]


def safe_recovery_staging_entry(root: str, name: str, is_dir: bool) -> str | None:
    """Return one non-link staging artifact of the expected type, or None."""
    candidate = safe_local_candidate(root, name)
    if candidate is None:
        return None
    try:
        root_stat = os.lstat(root)
        entry_stat = os.lstat(candidate)
    except OSError:
        return None
    reparse_point = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    if any((
            stat.S_ISLNK(root_stat.st_mode),
            stat.S_ISLNK(entry_stat.st_mode),
            reparse_point and getattr(root_stat, "st_file_attributes", 0) & reparse_point,
            reparse_point and getattr(entry_stat, "st_file_attributes", 0) & reparse_point,
    )):
        return None
    if bool(stat.S_ISDIR(entry_stat.st_mode)) != is_dir:
        return None
    return candidate


def _stage_entry_identity(info: os.stat_result) -> tuple[int, ...]:
    # Reading a sidecar can change atime. All content and replacement evidence
    # remains bound to the named entry.
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size, info.st_ctime_ns, info.st_mtime_ns)


@dataclass(frozen=True)
class FolderStageProof:
    entries: tuple[tuple[str, tuple[int, ...] | None], ...]
    bytes_by_path: tuple[tuple[str, int], ...]
    counted_paths: frozenset[str] = frozenset()
    resume_gaps: tuple[ResumeGap, ...] = ()

    def progress(
            self, source: SystemFile, fingerprint: str, excluded: set[str], local: SystemFile | None, final_bytes: int,
    ) -> FolderResumeProgress:
        """A segmented counter includes its checkpoint. A stream counts only new bytes."""
        staged = counted = 0
        for path, size in self.bytes_by_path:
            if path not in excluded:
                staged += size
                if path in self.counted_paths:
                    counted += size
        return FolderResumeProgress(source, fingerprint, staged, local, final_bytes, counted)

    def is_current(self) -> bool:
        for path, expected in self.entries:
            try:
                actual = _stage_entry_identity(os.lstat(path))
            except FileNotFoundError:
                actual = None
            except OSError:
                return False
            if actual != expected:
                return False
        return True


def verify_folder_stage(stage: str, source: SystemFile, single_stream_temp: bool) -> FolderStageProof | None:
    """Count verified retained Stage coverage while validating the restart."""
    try:
        root = os.lstat(stage)
        if not stat.S_ISDIR(root.st_mode):
            return None
    except FileNotFoundError:
        # A committed Queue can precede its first staged write.
        return FolderStageProof(((stage, None),), ())
    remote: dict[str, SystemFile] = {}
    pending = [("", source)]
    while pending:
        parent, node = pending.pop()
        remote[parent] = node
        if node.is_dir:
            pending.extend(((parent + "/" if parent else "") + child.name, child)
                           for child in node.iter_children())

    def propagate(error: OSError) -> None:
        raise error

    suffix = Constants.LFTP_TEMP_FILE_SUFFIX
    status_suffix = ".lftp-pget-status"
    retained_bytes: dict[str, int] = {}
    counted_paths: set[str] = set()
    resume_gaps: list[ResumeGap] = []
    interrupted_maps: set[str] = set()
    entries = {stage: _stage_entry_identity(root)}
    for directory, directories, filenames in os.walk(stage, onerror=propagate, followlinks=False):
        parent = os.path.relpath(directory, stage).replace(os.sep, "/")
        prefix = "" if parent == "." else parent + "/"
        filename_set = set(filenames)
        for name in directories:
            remote_dir = remote.get(prefix + name)
            path = safe_recovery_staging_entry(stage, prefix + name, True)
            if remote_dir is None or not remote_dir.is_dir or path is None:
                return None
            entries[path] = _stage_entry_identity(os.lstat(path))
        for name in filenames:
            relative = prefix + name
            if safe_recovery_staging_entry(stage, relative, False) is None:
                return None
            location = os.path.join(directory, name)
            local = os.lstat(location)
            if not stat.S_ISREG(local.st_mode):
                return None
            if is_unlinked_fuse_file(name, local):
                if relative in remote:
                    return None
                # Track the entry for revalidation, but never count it as payload.
                entries[location] = _stage_entry_identity(local)
                continue
            identity = _stage_entry_identity(local)
            if entries.setdefault(location, identity) != identity:
                return None
            if name.endswith(suffix) and name[:-len(suffix)] in filename_set:
                return None
            if relative not in remote and name.endswith(status_suffix):
                payload = name[:-len(status_suffix)]
                if payload not in filename_set:
                    if name.startswith(".seedsync-resume-"):
                        # Bind it to a verified map after the walk, independent
                        # of directory order. Never credit it as payload.
                        interrupted_maps.add(location)
                        continue
                    return None
                relative_payload = prefix + payload
                remote_payload = remote.get(relative_payload)
                if relative_payload.endswith(suffix):
                    alternate = remote.get(relative_payload[:-len(suffix)])
                    if remote_payload is not None and alternate is not None:
                        return None
                    if alternate is not None:
                        relative_payload = relative_payload[:-len(suffix)]
                        remote_payload = alternate
                flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
                with os.fdopen(os.open(location, flags), "rb") as handle:
                    if _stage_entry_identity(os.fstat(handle.fileno())) != identity:
                        return None
                    raw = handle.read(MAX_LFTP_PGET_STATUS_BYTES + 1)
                    status = parse_lftp_pget_status_bytes(raw)
                    if _stage_entry_identity(os.fstat(handle.fileno())) != identity:
                        return None
                payload_path = os.path.join(directory, payload)
                payload_info = os.lstat(payload_path)
                payload_identity = _stage_entry_identity(payload_info)
                if entries.setdefault(payload_path, payload_identity) != payload_identity:
                    return None
                if remote_payload is None or remote_payload.is_dir or status is None or \
                        status.total_size != remote_payload.size or \
                        not stat.S_ISREG(payload_info.st_mode) or \
                        not status.covered_size <= payload_info.st_size <= status.total_size or \
                        (status.base_segment_overrun and payload_info.st_size != status.total_size):
                    return None
                retained_bytes[relative_payload] = status.covered_size
                counted_paths.add(relative_payload)
                gap = ResumeGap.capture(relative_payload, location, local, payload_info, raw, status)
                if gap is not None:
                    resume_gaps.append(gap)
            elif name + status_suffix in filename_set:
                # The checkpoint's own entry verifies the exact payload.
                if relative + status_suffix in remote:
                    return None
            elif single_stream_temp and relative not in remote and name.endswith(suffix):
                # A one-connection mirror writes a contiguous .lftp partial
                # without a pget map. The caller has already matched the
                # saved source tree and the configured storage paths.
                base_name = name[:-len(suffix)]
                remote_payload = remote.get(prefix + base_name)
                if remote_payload is None or remote_payload.is_dir or \
                        remote_payload.mtime_ns is None or local.st_nlink != 1 or \
                        not 0 <= local.st_size < remote_payload.size or \
                        base_name + status_suffix in filename_set or \
                        relative + status_suffix in remote or \
                        prefix + base_name + status_suffix in remote:
                    return None
                if local.st_size and not Lftp.has_contiguous_prefix(location, local):
                    return None
                retained_bytes[prefix + base_name] = local.st_size
            else:
                remote_payload = remote.get(relative)
                if remote_payload is None or remote_payload.is_dir or \
                        remote_payload.mtime_ns is None or local.st_size != remote_payload.size or \
                        local.st_mtime_ns // 1_000_000_000 != remote_payload.mtime_ns // 1_000_000_000:
                    return None
                retained_bytes[relative] = remote_payload.size
    if interrupted_maps:
        resume_gaps = [gap.recover_preparation(interrupted_maps) for gap in resume_gaps]
        if interrupted_maps:
            return None
    return FolderStageProof(tuple(entries.items()), tuple(retained_bytes.items()), frozenset(counted_paths),
                            tuple(resume_gaps))


@dataclass(frozen=True)
class StartupCheckpoint:
    entry: str
    target: str
    is_dir: bool
    source_size: int | None
    source_identity: tuple[int, int] | None

    def disposition(
            self, final_root: str, stopped: AbstractSet[str], owned: AbstractSet[str], *, downloaded: bool,
    ) -> StartupCheckpointDecision:
        if downloaded:
            return StartupCheckpointDecision.SKIP
        if any(self.target == path or self.target.startswith(path + "/") or
               (self.is_dir and path.startswith(self.target + "/")) for path in stopped):
            return StartupCheckpointDecision.STOPPED
        if any(retry_paths_overlap(path, self.target) for path in owned):
            return StartupCheckpointDecision.OWNED
        # A completed Final file wins over stale Stage artifacts.
        if not self.is_dir:
            with suppress(OSError):
                info = os.stat(os.path.join(final_root, self.target))
                if stat.S_ISREG(info.st_mode) and info.st_size == self.source_size:
                    return StartupCheckpointDecision.SKIP
        return StartupCheckpointDecision.ADMIT


class StartupCheckpointDecision(Enum):
    REFRESH_NESTED_STAGE = auto()
    SKIP = auto()
    STOPPED = auto()
    OWNED = auto()
    ADMIT = auto()


class StartupRecovery:
    """Track which startup scopes still need an eligible recovery turn."""

    def __init__(self) -> None:
        self._inspected: set[PairId] = set()
        self._awaiting: set[PairId] | None = None
        self._deferred: set[PairId] = set()
        # A proven folder can start before its unrelated siblings settle.
        # Remember only these early admissions until the pair catches up.
        self._early: set[tuple[PairId, str]] = set()
        self._rechecked: set[tuple[PairId, str]] = set()

    @property
    def complete(self) -> bool:
        return self._awaiting is not None and not self._awaiting

    def recovered(self, pair_id: PairId) -> bool:
        return pair_id in self._inspected

    def pending(self, enabled: Iterable[PairId]) -> set[PairId]:
        return (set(enabled) or {None}) - self._inspected

    def admissions(self, enabled: AbstractSet[str], *, source_arrived: bool) -> set[PairId]:
        """Retain a named pair's trigger until inspection, never its scan authority."""
        if self.complete:
            return set()
        if source_arrived:
            scopes = self.pending(enabled)
            # Legacy admission requires the current drain's remote health.
            self._deferred = scopes - {None}
            return scopes
        return self._deferred.intersection(enabled)

    def inspect(self, enabled: Iterable[PairId], roots: Iterable[SystemFile], *,
                selected: AbstractSet[PairId] | None = None) -> dict[PairId, list[SystemFile]]:
        self._awaiting = self.pending(enabled)
        scopes = self._awaiting if selected is None else self._awaiting.intersection(selected)
        # A failed listing waits for new evidence rather than spinning on I/O.
        self._deferred.difference_update(scopes)
        return _startup_roots_by_pair(roots, scopes) if scopes else {}

    def finish(self, scopes: AbstractSet[PairId]) -> None:
        self._inspected.update(scopes)
        if self._early:
            self._early = {key for key in self._early if key[0] not in scopes}
        if self._rechecked:
            self._rechecked = {key for key in self._rechecked if key[0] not in scopes}
        if self._awaiting is not None:
            self._awaiting.difference_update(scopes)

    def admitted_early(self, pair_id: PairId, name: str) -> bool:
        return (pair_id, name) in self._early

    def admit_early(self, pair_id: str, name: str) -> None:
        self._early.add((pair_id, name))

    def retry_unsent(self, pair_id: PairId, name: str, enqueue: Callable[[Command], None]) -> None:
        """Recheck only this saved root once before waiting for a new scan."""
        from .command import Command

        key = (pair_id, name)
        if key in self._rechecked:
            self.retry(pair_id, name)
            return
        self._rechecked.add(key)
        # Re-enter normal admission with no carried proof. This also keeps
        # child moves behind the saved request while its new read is pending.
        enqueue(Command(Command.Action.QUEUE, ModelFile.build_file_id(name, pair_id), origin="startup_recovery"))

    def retry(self, pair_id: PairId, name: str | None = None) -> None:
        if name is not None:
            self._early.discard((pair_id, name))
        self._inspected.discard(pair_id)
        self._awaiting = None


    def recover(
            self, remote_files: Iterable[SystemFile], roots: StartupRecoveryRoots,
            listings: Mapping[PairId, StartupStageListing | OSError] | None, persist: ControllerPersist,
            callbacks: StartupRecoveryActions, logger: Logger, *, selected: AbstractSet[PairId] | None = None,
    ) -> None:
        scopes = self.inspect(roots.enabled, remote_files, selected=selected)
        if not scopes:
            return
        completed: set[PairId] = set()
        counts: Counter[StartupCheckpointDecision] = Counter()
        for pair_id, files in scopes.items():
            stage = roots.staging.get(pair_id) if files else None
            scope = StartupRecoveryScope(
                pair_id, files, frozenset(marker_paths_for_pair(getattr(persist, "folder_resume_intents", {}), pair_id)),
                stage, roots.enabled.get(pair_id) if pair_id is not None else None, roots.legacy_final,
            )
            result = recover_startup_scope(
                scope, listings, persist, counts, read_owned=callbacks.read_owned, safe_entry=callbacks.safe_entry,
                saved_folder=callbacks.saved_folder, submit=callbacks.submit,
            )
            if isinstance(result, OSError):
                logger.warning("Failed to inspect staging path '%s': %s", stage, result)
            elif result:
                completed.add(pair_id)
        self.finish(completed)
        logger.info(
            "Startup recovery attempted %d scope(s), submitted %d checkpoint(s), "
            "skipped %d stopped and %d owned candidate(s); %d scope(s) await reconciliation",
            len(scopes), counts[StartupCheckpointDecision.ADMIT], counts[StartupCheckpointDecision.STOPPED],
            counts[StartupCheckpointDecision.OWNED], len(self.pending(roots.enabled)),
        )


class StartupRecoveryOwners:
    """Retain an admitted startup owner from Queue through status handoff."""

    def __init__(self) -> None:
        self._claims: dict[str, tuple[str, PairId]] = {}
        self._completing: set[str] = set()
        self._handoff = False

    def __contains__(self, file_id: str) -> bool:
        return file_id in self._claims

    def __iter__(self) -> Iterator[str]:
        return iter(self._claims)

    def __bool__(self) -> bool:
        return bool(self._claims)

    def admit(self, file_id: str, name: str, pair_id: PairId, *, guarded: bool = False) -> None:
        self._completing.discard(file_id)
        self._claims[file_id] = (name, pair_id)
        self._handoff |= guarded

    def take_handoff(self) -> bool:
        """Yield one render opportunity per dispatch batch, never wait on the worker."""
        pending, self._handoff = self._handoff, False
        return pending

    def release(self, file_id: str) -> None:
        self._completing.discard(file_id)
        self._claims.pop(file_id, None)

    def retain(self, observed: Iterable[str], completing: Iterable[str] = ()) -> None:
        """Only a complete poll can transfer a missing writer to completion."""
        missing = self._claims.keys() - observed
        self._completing = missing.intersection(completing)
        for file_id in missing - self._completing:
            self.release(file_id)

    def settle(self, pending: Container[str]) -> None:
        # A healthy empty poll can be the last one until the next Queue.
        # Wait until the model turn has registered or finished the handoff.
        for file_id in tuple(self._completing):
            if file_id not in pending:
                self.release(file_id)

    def conflicts(self, file_id: str, name: str, pair_id: PairId) -> bool:
        return any(scope == pair_id and claimed_id != file_id and retry_paths_overlap(claimed_name, name)
                   for claimed_id, (claimed_name, scope) in self._claims.items())


@dataclass(frozen=True)
class FolderResumeProgress:
    source: SystemFile
    fingerprint: str
    stage_bytes: int
    local: SystemFile | None = field(repr=False)
    final_bytes: int
    counted_stage_bytes: int = 0


@dataclass(frozen=True)
class SavedFolderSource:
    file_id: str
    name: str
    source: SystemFile = field(compare=False)
    remote_path: str
    stage_root: str
    final_root: str
    endpoint: tuple[object, ...]
    excludes: str
    single_stream_temp: bool

    def paths(self) -> tuple[str, str] | None:
        stage = safe_local_candidate(self.stage_root, self.name)
        final = safe_local_candidate(self.final_root, self.name)
        return (stage, final) if stage is not None and final is not None else None

    def root_identities(self) -> tuple[tuple[str, str, int, int], ...] | None:
        roots = []
        for root in (self.stage_root, self.final_root):
            info = os.lstat(root)
            if not stat.S_ISDIR(info.st_mode):
                return None
            roots.append((os.path.abspath(root), os.path.realpath(root), info.st_dev, info.st_ino))
        return tuple(roots)

    def identity(self, roots: tuple[tuple[str, str, int, int], ...], *,
                 source_digest: str | None = None) -> tuple[str, str]:
        # Keep the existing persisted format portable across process and mounts.
        binding = (self.file_id, *self.endpoint[:-1], self.remote_path, self.endpoint[-1], self.excludes,
                   [root[:2] for root in roots])
        return source_digest or stream_root_fingerprint(self.source), hashlib.sha256(json.dumps(binding).encode("utf-8")).hexdigest()

    def verified_stage(
            self, saved_identity: tuple[str, str],
    ) -> tuple[tuple[tuple[str, str, int, int], ...], FolderStageProof] | None:
        paths = self.paths()
        roots = self.root_identities() if paths is not None else None
        if roots is None or self.identity(roots) != saved_identity:
            return None
        stage = verify_folder_stage(paths[0], self.source, self.single_stream_temp)
        return (roots, stage) if stage is not None else None

    def identity_for_current_roots(self, *, source_digest: str | None = None) -> tuple[str, str] | None:
        roots = self.root_identities() if self.paths() is not None else None
        return self.identity(roots, source_digest=source_digest) if roots is not None else None


@dataclass(frozen=True)
class SavedFolderRequest:
    source: SavedFolderSource
    pair_id: PairId
    saved_identity: tuple[str, str]
    scans: tuple[object, ...] | None = field(compare=False)
    refresh_generation: int
    lifecycle_epoch: int
    admitted_digest: str | None = field(compare=False, default=None)

    def matches_binding(self, other: SavedFolderRequest) -> bool:
        return self == other and (
            self.source.source is other.source.source or other.admitted_digest == self.saved_identity[0]
        )

    def matches(self, other: SavedFolderRequest) -> bool:
        return self.scans is not None and self.scans == other.scans and self.matches_binding(other)

    def awaiting_scans(self, previous: SavedFolderRequest | None) -> bool:
        return self.scans is None and (previous is None or previous.matches_binding(self))

    def read(self) -> SavedFolderProof | None:
        verified = self.source.verified_stage(self.saved_identity)
        return SavedFolderProof(self, *verified) if verified is not None else None


@dataclass(frozen=True)
class SavedFolderProof:
    request: SavedFolderRequest
    root_identities: tuple[tuple[str, str, int, int], ...]
    stage: FolderStageProof

    def stage_is_current(self) -> bool:
        source = self.request.source
        try:
            return source.root_identities() == self.root_identities and self.stage.is_current()
        except OSError:
            return False


@dataclass(frozen=True)
class SavedFolderReadResult:
    request: SavedFolderRequest
    proof: SavedFolderProof | OSError | None

    def proof_for(self, current: SavedFolderRequest) -> SavedFolderProof | None:
        if not self.request.matches(current) or self.proof is None:
            return None
        if isinstance(self.proof, OSError):
            raise self.proof
        return replace(self.proof, request=current)


class SavedFolderProofWait(Enum):
    REFRESH = auto()
    READ = auto()


def read_saved_folder_proof(
        request: SavedFolderRequest | None, completed: SavedFolderReadResult | None, *, asynchronous: bool,
) -> SavedFolderProof | SavedFolderProofWait | None:
    if request is None:
        return None
    if request.awaiting_scans(completed.request if completed is not None else None):
        return SavedFolderProofWait.REFRESH
    if request.scans is None:
        return None
    try:
        if not asynchronous:
            return request.read()
        return completed.proof_for(request) if completed is not None else SavedFolderProofWait.READ
    except OSError:
        return SavedFolderProofWait.REFRESH


@dataclass(frozen=True, eq=False)
class VerifiedSavedFolderProgress:
    """Display credit from the native Stage check, before transport acknowledgment."""

    request: SavedFolderRequest = field(repr=False)
    local: SystemFile | None = field(repr=False)
    stage_bytes: int
    final_bytes: int = 0


class SavedFolderQueueStatus(TransferStatus):
    """A display-only pending Queue row carrying the exact source proof."""

    def __init__(self, sequence: int, name: str, progress: VerifiedSavedFolderProgress | None):
        super().__init__(-sequence, TransferKind.FOLDER_WORK, TransferStatus.State.QUEUED, name)
        self.progress = progress

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SavedFolderQueueStatus) and super().__eq__(other) and self.progress == other.progress


def eligible_saved_folder(name: str, source: SystemFile | None, blocked_paths: AbstractSet[str]) -> bool:
    return source is not None and source.is_dir and not any(retry_paths_overlap(path, name) for path in blocked_paths)


def _startup_roots_by_pair(roots: Iterable[SystemFile], scopes: Iterable[PairId]) -> dict[PairId, list[SystemFile]]:
    grouped: dict[PairId, list[SystemFile]] = {pair: [] for pair in scopes}
    for root in roots:
        pair_id = getattr(root, "path_pair_id", None)
        if pair_id in grouped:
            grouped[pair_id].append(root)
    return grouped


def index_startup_sources(roots: Iterable[SystemFile], saved_folders: AbstractSet[str]) -> dict[str, SystemFile]:
    index: dict[str, SystemFile] = {}

    def add(source: SystemFile, relative: str) -> None:
        index[relative] = source
        children = getattr(source, "iter_children", None)
        if source.is_dir and callable(children):
            for child in children():
                add(child, relative + "/" + child.name)

    for root in roots:
        # Saved folder Queue verifies its own children against current Remote.
        if root.name in saved_folders:
            index[root.name] = root
        else:
            add(root, root.name)
    return index


def _stage_directory_identity(path: str) -> tuple[int, int, int, int]:
    info = os.stat(path)
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns


@dataclass(frozen=True)
class StartupStageListing:
    path: str
    identity: tuple[int, int, int, int]
    names: tuple[str, ...]
    nested_candidates: tuple[str, ...]

    def current_entries(self, path: str) -> list[str]:
        if self.path != path or _stage_directory_identity(path) != self.identity:
            raise OSError(errno.EAGAIN, "Startup staging directory changed before recovery")
        return list(self.names)


@dataclass(frozen=True)
class StartupStageBinding:
    path: str
    refresh_generation: int | None
    local_scanner: tuple[object, str | None, int | None]
    remote_scanner: tuple[object, ScanToken | None]
    local_token: ScanToken | None = field(compare=False)
    eligible: bool = field(compare=False)
    saved_folders: frozenset[str] = field(compare=False)


@dataclass
class _StageRead:
    requested: StartupStageBinding
    reading: tuple[StartupStageBinding, Future[StartupStageListing]] | None = None


@dataclass
class _FolderRead:
    command: Command
    requested: SavedFolderRequest
    reading: tuple[SavedFolderRequest, Future[SavedFolderProof | None]] | None = None


class StartupStageReads:
    """Keep staged directory reads scoped to their startup recovery authority."""

    _MAX_ACTIVE_READS = 2

    def __init__(self) -> None:
        self._work: dict[PairId, _StageRead] = {}
        self._folders: dict[str, _FolderRead] = {}
        self._closed = False

    def __bool__(self) -> bool:
        return bool(self._work)

    def requested(self, pair_id: PairId) -> bool:
        return pair_id in self._work

    def request(self, pair_id: PairId, binding: StartupStageBinding) -> None:
        if self._closed:
            return
        if pair_id in self._work:
            self._work[pair_id].requested = binding
        else:
            self._work[pair_id] = _StageRead(binding)

    def request_folder(self, command: Command, request: SavedFolderRequest,
                       wake: Callable[[], None] | None = None) -> None:
        if self._closed:
            return
        existing = self._folders.get(request.source.file_id)
        if existing is None:
            existing = self._folders[request.source.file_id] = _FolderRead(command, request)
        elif not existing.requested.matches(request):
            existing.command = command
            existing.requested = request
        # A completed scan can hand off to the verifier in this turn. Never
        # wait for another controller cycle just to launch the read.
        if wake is not None and existing.reading is None and self._active_reads() < self._MAX_ACTIVE_READS:
            existing.reading = request, _start_stage_read(request.read, wake)

    def protects_child(
            self, pair: PairId, root: str, saved: Mapping[str, tuple[str, str]], ingress: Queue[Command],
    ) -> bool:
        """Reserve just the saved folder while the initial listing hands off to Queue."""
        key = ModelFile.build_file_id(root, pair)
        identity = saved.get(key)
        return identity is not None and (
            self.requested(pair) or pending_saved_folder(key, identity, self, ingress)
        )

    def pending_folder(self, file_id: str) -> SavedFolderRequest | None:
        work = self._folders.get(file_id)
        return work.requested if work is not None else None

    def close(self) -> None:
        self._closed = True
        # In-flight readers are daemon threads and own no transfer or writes.
        self._work.clear()
        self._folders.clear()

    def advance_folders(
            self, wake: Callable[[], None],
    ) -> list[tuple[Command, SavedFolderReadResult]]:
        active = self._active_reads()
        ready = []
        for file_id, work in tuple(self._folders.items()):
            reading = work.reading
            if reading is not None and reading[1].done():
                if reading[0].matches(work.requested):
                    del self._folders[file_id]
                    try:
                        proof = reading[1].result()
                    except OSError as error:
                        proof = error
                    ready.append((work.command, SavedFolderReadResult(reading[0], proof)))
                    continue
                work.reading = None
            if work.reading is None:
                if active < self._MAX_ACTIVE_READS:
                    work.reading = (work.requested, _start_stage_read(work.requested.read, wake))
                    active += 1
        return ready

    def _active_reads(self) -> int:
        return self._active_folder_reads() + sum(
            work.reading is not None and not work.reading[1].done() for work in self._work.values()
        )

    def _active_folder_reads(self) -> int:
        return sum(work.reading is not None and not work.reading[1].done() for work in self._folders.values())

    def advance(
            self, current_binding: Callable[[PairId], StartupStageBinding | None], wake: Callable[[], None],
    ) -> dict[PairId, StartupStageListing | OSError]:
        ready: dict[PairId, StartupStageListing | OSError] = {}
        waiting: list[_StageRead] = []
        active = self._active_folder_reads()
        for pair_id, work in tuple(self._work.items()):
            reading = work.reading
            if reading is not None and not reading[1].done():
                active += 1
                continue
            current = current_binding(pair_id)
            if current is None or current != work.requested:
                del self._work[pair_id]
                continue
            # Local scan churn can postpone adoption without restarting the read.
            if not current.eligible:
                continue
            if current.local_token != work.requested.local_token:
                del self._work[pair_id]
                continue
            if reading is not None and reading[0] == current and reading[0].saved_folders <= current.saved_folders:
                del self._work[pair_id]
                try:
                    ready[pair_id] = reading[1].result()
                except OSError as error:
                    ready[pair_id] = error
                continue
            work.requested = current
            waiting.append(work)
        # A blocked read retains its slot while a second pair can advance.
        for work in waiting[:self._MAX_ACTIVE_READS - active]:
            binding = work.requested
            work.reading = (binding, start_startup_stage_listing(binding.path, wake, binding.saved_folders))
        return ready


def start_startup_stage_listing(
        path: str, wake: Callable[[], None], saved_folders: frozenset[str] = frozenset(),
) -> Future[StartupStageListing]:
    """Read immutable names and lexical hints for the owner's fresh checks."""

    def listing() -> StartupStageListing:
        identity = _stage_directory_identity(path)
        names = tuple(os.listdir(path))
        nested = tuple(
            _stage_relative_file(root, name)
            for root, files in _nested_stage_files(path, saved_folders)
            for name in _possible_pget_files(files)
        )
        if _stage_directory_identity(path) != identity:
            raise OSError(errno.EAGAIN, "Startup staging directory changed during enumeration")
        return StartupStageListing(path, identity, names, nested)

    return _start_stage_read(listing, wake)


_Read = TypeVar("_Read")


def _start_stage_read(job: Callable[[], _Read], wake: Callable[[], None]) -> Future[_Read]:
    result: Future[_Read] = Future()

    def read() -> None:
        try:
            result.set_result(job())
        except OSError as error:
            result.set_exception(error)
        except Exception as error:
            result.set_exception(OSError(errno.EIO, f"Startup staging enumeration failed ({type(error).__name__})"))
        finally:
            wake()

    try:
        Thread(target=read, name="SeedSyncStartupStage", daemon=True).start()
    except RuntimeError as error:
        result.set_exception(OSError(errno.EBUSY, str(error)))
        wake()
    return result


def _nested_stage_files(staging_path: str, saved_folders: AbstractSet[str]) -> Iterator[tuple[str, list[str]]]:
    for root, directories, files in os.walk(staging_path, followlinks=False):
        relative_root = os.path.relpath(root, staging_path)
        if relative_root in (".", ""):
            # The saved folder Queue validates its own staging tree.
            directories[:] = [name for name in directories if name not in saved_folders]
        else:
            yield relative_root, files


def _stage_relative_file(relative_root: str, name: str) -> str:
    return os.path.join(relative_root, name).replace(os.sep, "/")


def _possible_pget_files(files: list[str]) -> Iterator[str]:
    sidecar_stems = {name.removesuffix(_STATUS_SUFFIX) for name in files if name.endswith(_STATUS_SUFFIX)}
    return (name for name in files if name in sidecar_stems)


def _valid_stage_sidecar(staging_path: str, relative_file: str, safe_entry: SafeStageEntry) -> bool:
    sidecar = safe_entry(staging_path, relative_file + _STATUS_SUFFIX, False)
    return sidecar is not None and Lftp.is_valid_pget_status_file(sidecar)


def discover_nested_checkpoints(
        staging_path: str, entries: list[str], saved_folders: AbstractSet[str], safe_entry: SafeStageEntry,
        *, candidates: tuple[str, ...] | None = None,
) -> set[str]:
    nested_roots = set()
    paths = candidates if candidates is not None else (
        _stage_relative_file(root, name)
        for root, files in _nested_stage_files(staging_path, saved_folders)
        for name in files
    )
    try:
        for relative_file in paths:
            top = relative_file.split("/", 1)[0]
            if top not in saved_folders and _valid_stage_sidecar(staging_path, relative_file, safe_entry):
                entries.append(relative_file)
                nested_roots.add(top)
    except OSError:
        pass
    return nested_roots


def _interrupted_mirror(
        staging_path: str, directory: str, remote: Mapping[str, SystemFile],
        fresh_nested_check: SafeStageEntry | None,
) -> bool | StartupCheckpointDecision:
    try:
        has_temp_children = any(name.endswith(_TEMP_SUFFIX) for name in os.listdir(directory))
        for root, _, files in os.walk(directory, followlinks=False):
            relative_root = os.path.relpath(root, staging_path)
            # A checkpoint can appear inside the subtree after the read finished.
            if fresh_nested_check is not None and any(
                    _valid_stage_sidecar(staging_path, _stage_relative_file(relative_root, name), fresh_nested_check)
                    for name in _possible_pget_files(files)
            ):
                return StartupCheckpointDecision.REFRESH_NESTED_STAGE
            for name in files:
                if not name.endswith(_TEMP_SUFFIX):
                    continue
                relative_file = _stage_relative_file(relative_root, name)
                base_source = remote.get(relative_file[:-len(_TEMP_SUFFIX)])
                suffix_source = remote.get(relative_file)
                # A nested PGET temp belongs to its own checkpoint. A suffix
                # remote leaf alone is a payload that the mirror may resume.
                if base_source is not None or getattr(suffix_source, "is_dir", None) is not False:
                    return False
                has_temp_children = True
    except OSError:
        return False
    return has_temp_children


def classify_startup_checkpoint(
        staging_path: str, entry: str, *, entries: AbstractSet[str], remote: Mapping[str, SystemFile],
        nested_roots: AbstractSet[str], safe_entry: SafeStageEntry,
        permits_legacy: Callable[[str, tuple[int, int]], bool],
        prepared_nested: bool = False,
) -> StartupCheckpoint | StartupCheckpointDecision | None:
    target = entry
    is_dir = False
    needs_legacy_proof = False
    file_path = safe_entry(staging_path, entry, False)
    if entry.endswith(_TEMP_SUFFIX):
        target = entry[:-len(_TEMP_SUFFIX)]
        # A second local target or a literal suffix source makes the legacy
        # temp association ambiguous.
        if file_path is None or target in entries or remote.get(entry) is not None:
            return None
    elif (directory := safe_entry(staging_path, entry, True)) is not None:
        if entry in nested_roots:
            return None
        mirror = _interrupted_mirror(staging_path, directory, remote, safe_entry if prepared_nested else None)
        if mirror is StartupCheckpointDecision.REFRESH_NESTED_STAGE:
            return mirror
        if not mirror:
            return None
        is_dir = True
    else:
        if file_path is None:
            return None
        if not _valid_stage_sidecar(staging_path, entry, safe_entry):
            if any(candidate in entries for candidate in (
                    entry + _TEMP_SUFFIX, entry + _STATUS_SUFFIX, entry + _TEMP_SUFFIX + _STATUS_SUFFIX,
            )):
                return None
            needs_legacy_proof = True

    source = remote.get(target)
    if source is None or getattr(source, "is_dir", None) is not is_dir:
        return None
    size = getattr(source, "size", None)
    mtime_ns = getattr(source, "mtime_ns", None)
    identity = (size, mtime_ns // 1_000_000_000) if (
        not is_dir and type(size) is int and size >= 0 and type(mtime_ns) is int and mtime_ns >= 0
    ) else None
    if needs_legacy_proof:
        if identity is None or not permits_legacy(target, identity):
            return None
        assert file_path is not None
        try:
            info = os.lstat(file_path)
        except OSError:
            return None
        if not stat.S_ISREG(info.st_mode) or info.st_size > identity[0]:
            return None
    return StartupCheckpoint(entry, target, is_dir, size, identity)


def plan_startup_checkpoints(
        staging_path: str, entries: list[str], remote: Mapping[str, SystemFile], saved_folders: AbstractSet[str],
        safe_entry: SafeStageEntry, permits_legacy: Callable[[str, tuple[int, int]], bool], *,
        nested_candidates: tuple[str, ...] | None,
) -> Iterator[StartupCheckpoint | StartupCheckpointDecision | None]:
    nested_roots = discover_nested_checkpoints(staging_path, entries, saved_folders, safe_entry,
                                               candidates=nested_candidates)
    entry_names = set(entries)
    # Saved folder Queue owns its retained children. Check every other entry
    # as it is consumed, so earlier reservations can still fence later work.
    return (classify_startup_checkpoint(
        staging_path, entry, entries=entry_names, remote=remote, nested_roots=nested_roots, safe_entry=safe_entry,
        permits_legacy=permits_legacy, prepared_nested=nested_candidates is not None,
    ) for entry in entries if entry.split("/", 1)[0] not in saved_folders)


@dataclass(frozen=True)
class StartupRecoveryRoots:
    enabled: Mapping[str, PathPair]
    staging: Mapping[PairId, str]
    legacy_final: str


@dataclass(frozen=True)
class StartupRecoveryActions:
    read_owned: Callable[[PairId], set[str]]
    safe_entry: SafeStageEntry
    saved_folder: Callable[[PairId, str, bool], None]
    submit: Callable[[StartupCheckpoint, PairId, str, str | None], bool]


@dataclass(frozen=True)
class StartupRecoveryScope:
    pair_id: PairId
    roots: list[SystemFile]
    saved_folders: frozenset[str]
    staging_path: str | None
    path_pair: PathPair | None
    legacy_final: str


def recover_startup_scope(
        scope: StartupRecoveryScope, listings: Mapping[PairId, StartupStageListing | OSError] | None,
        markers: ControllerPersist, counts: Counter[StartupCheckpointDecision], *,
        read_owned: Callable[[PairId], set[str]], safe_entry: SafeStageEntry,
        saved_folder: Callable[[PairId, str, bool], None],
        submit: Callable[[StartupCheckpoint, PairId, str, str | None], bool],
) -> bool | OSError:
    """Inspect one scope and advance only checkpoints its current evidence allows."""
    pair = scope.pair_id
    if not scope.roots:
        for folder in scope.saved_folders:
            saved_folder(pair, folder, False)
        return True
    stage = scope.staging_path
    if stage is None:
        return True
    listing = listings.get(pair) if listings is not None else None
    if listings is not None and listing is None:
        return False
    if isinstance(listing, OSError):
        return listing
    try:
        entries = os.listdir(stage) if listing is None else listing.current_entries(stage)
    except OSError as error:
        return error

    remote = index_startup_sources(scope.roots, scope.saved_folders)
    owned = read_owned(pair)
    stopped = marker_paths_for_pair(markers.stopped_file_names, pair)

    def permits_legacy(name: str, identity: tuple[int, int]) -> bool:
        return file_resume_permission(
            ModelFile.build_file_id(name, pair), False, identity,
            markers.resume_source_identities, markers.downloaded_timestamps,
        ) is FileResumePermission.LEGACY_GET

    candidates = plan_startup_checkpoints(
        stage, entries, remote, scope.saved_folders, safe_entry, permits_legacy,
        nested_candidates=listing.nested_candidates if listing is not None else None,
    )
    blocked = owned | stopped
    for folder in scope.saved_folders:
        saved_folder(pair, folder, eligible_saved_folder(folder, remote.get(folder), blocked))

    path_pair = scope.path_pair
    final_root = path_pair.local_path if path_pair is not None else scope.legacy_final
    remote_root = path_pair.remote_path if path_pair is not None else None
    retry = False
    for checkpoint in candidates:
        if checkpoint is StartupCheckpointDecision.REFRESH_NESTED_STAGE:
            retry = True
        elif isinstance(checkpoint, StartupCheckpoint):
            decision = checkpoint.disposition(
                final_root, stopped, owned,
                downloaded=has_persist_marker(markers.downloaded_file_names, checkpoint.target, pair),
            )
            if decision is StartupCheckpointDecision.ADMIT:
                if not submit(checkpoint, pair, stage, remote_root):
                    continue
                owned.add(checkpoint.target)
            counts[decision] += 1
    return not retry
