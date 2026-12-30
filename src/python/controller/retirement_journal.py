"""Durable staged-source retirement and exact restart recovery."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import secrets
import stat
import tempfile
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from functools import cache
from heapq import nsmallest
from typing import Callable, ContextManager, Iterator, Literal, Optional, Protocol, TypedDict, cast

from common import Constants

from .placement_artifacts import StagingArtifactBlocked, StagingArtifactWitness
from .placement_manifest import retirement_entry
from .placement_namespace import file_metadata, file_stamp, is_no_replace_capability_error
from . import retirement_overlap
from .storage_geometry import linux_mountinfo_roots, path_is_within


class RegularRetirementTracker(Protocol):
    def mutated(self) -> None: ...

    def capture_regular_destination(self, path: str, identity: list[int], /) -> None: ...


class RetirementRoot(TypedDict):
    configured_path: str
    canonical_path: str
    parents: dict[str, list[int]]


RootAuthority = dict[str, RetirementRoot]
RetirementPhase = Literal["planned", "intent", "linked", "deleting", "settled"]
_MARKER_NAME = re.compile(r"\.seedsync-retirement-[0-9a-f]{64}\.json")
_NATIVE_PENDING_NAME = re.compile(r"\.seedsync-retirement-native-([0-9a-f]{64})-[0-9a-f]{64}\.pending")
_CLAIM_NAME = re.compile(r"\.seedsync-retire-[0-9a-f]{48}")
NATIVE_DIRECTORY_MANIFEST_LIMIT = 128
MAX_COPY_RECOVERY_FINAL_STAMPS = 2_048
MAX_COPY_RECOVERY_PAGE_NAMES = 8_192


class RetirementRecord(TypedDict):
    version: Literal[2, 3, 4, 5]
    source: str
    destination: str
    claim: str | None
    source_identity: list[int]
    source_snapshot: str | None
    final_snapshot: str
    root_authority: RootAuthority
    directories: dict[str, list[int]]
    phase: RetirementPhase
    context: list | None



def path_exists(path: str) -> bool:
    """Only a positive missing-path result establishes absence."""
    try:
        os.lstat(path)
        return True
    except FileNotFoundError:
        return False


def marker_path(config_path: Optional[str], file_id: str, src: str) -> str:
    directory = _config_directory(config_path)
    return os.path.join(directory, marker_name(file_id)) if directory else source_marker_path(src)


def placement_context(
        file_id: str, remote: str | None, source: str, final: str, roots: tuple[str, str],
) -> list[object]:
    return [file_id, remote, os.path.realpath(source), os.path.realpath(final),
            [os.path.abspath(root) for root in roots]]


def placement_journal(config: str | None, file_id: str, remote: str | None,
                      source: str, final: str, roots: tuple[str, str]) -> tuple[str, list[object]]:
    return marker_path(config, file_id, source), placement_context(file_id, remote, source, final, roots)


def _config_directory(config_path: str | None) -> str | None:
    return os.path.dirname(os.path.abspath(config_path)) if isinstance(config_path, str) and config_path else None


def marker_name(file_id: str) -> str:
    return _keyed_name(file_id.encode("utf-8"))


def native_root_key(root_id: str) -> str:
    return hashlib.sha256(root_id.encode("utf-8")).hexdigest()


def native_marker_name(root_id: str, child_id: str) -> str:
    return f".seedsync-retirement-native-{native_root_key(root_id)}-{native_root_key(child_id)}.pending"


def native_pending_names(config_path: str) -> dict[str, str] | None:
    """List pending native records without opening historical retirement files."""
    try:
        with os.scandir(os.path.dirname(os.path.abspath(config_path))) as entries:
            return {entry.name: match[1] for entry in entries if (match := _NATIVE_PENDING_NAME.fullmatch(entry.name))}
    except OSError:
        return None


def _keyed_name(key: bytes) -> str:
    return f".seedsync-retirement-{hashlib.sha256(key).hexdigest()}.json"


def source_marker_path(src: str) -> str:
    # Resolve descriptor-anchored child paths while their descriptors live.
    source = os.path.realpath(src)
    return os.path.join(os.path.dirname(source), _keyed_name(os.fsencode(os.path.basename(source))))


def names(config_path: str | None, *, max_entries: int | None = None) -> set[str] | None:
    """List keyed markers, distinguishing a complete empty scan from unknown."""
    directory = _config_directory(config_path)
    if directory is not None:
        try:
            with os.scandir(directory) as entries:
                markers = set()
                for index, entry in enumerate(entries):
                    if max_entries is not None and index >= max_entries:
                        return None
                    if _MARKER_NAME.fullmatch(entry.name):
                        markers.add(entry.name)
                return markers
        except FileNotFoundError:
            pass
        except OSError:
            return None
    return set() if max_entries is None else None


@dataclass(frozen=True)
class LegacyCleanupResult:
    path: str
    outcome: str
    reason: str
    directory_count: int = 0
    candidate_count: int = 1
    sidecar_present: bool = False
    error: OSError | None = None


def _journal_claims(markers: list[str], config_directory: str | None, limit: int) -> set[str] | None:
    """Refuse legacy cleanup when either journal namespace has an unknown owner."""
    try:
        if config_directory is not None:
            with os.scandir(config_directory) as entries:
                for entry in entries:
                    if _MARKER_NAME.fullmatch(entry.name):
                        markers.append(entry.path)
                        if len(markers) > limit:
                            return None
        excluded = set()
        for path in markers:
            record = read(path)
            if record is None or not _owned_claim(record["source"], record["claim"]):
                return None
            excluded.add(os.path.normcase(os.path.abspath(record["claim"])))
        return excluded
    except (OSError, ValueError, TypeError, KeyError):
        return None


def cleanup_empty_legacy_claims(
        config_path: str | None, source_parent: str, *, scan_limit: int, tree_limit: int,
        contains_mount: Callable[[str], bool], sync_parent: Callable[[str], None],
) -> Iterator[LegacyCleanupResult]:
    """Remove empty pre-journal residue with no collision sidecar or durable owner."""
    claims: list[str] = []
    markers: list[str] = []
    try:
        with os.scandir(source_parent) as entries:
            for entry in entries:
                if _MARKER_NAME.fullmatch(entry.name):
                    markers.append(entry.path)
                    if len(markers) > scan_limit:
                        return
                elif _CLAIM_NAME.fullmatch(entry.name):
                    claims.append(entry.path)
                    if len(claims) > scan_limit:
                        break
    except OSError:
        yield LegacyCleanupResult(source_parent, "skipped", "scan_error", candidate_count=0)
        return
    if not claims:
        return
    if len(claims) > scan_limit:
        yield LegacyCleanupResult(source_parent, "bounded", "scan_bound", candidate_count=len(claims))
        return
    config_directory = _config_directory(config_path)

    @cache
    def owned_claims() -> set[str] | None:
        # Only an empty tree can reach removal. Read the journals once for
        # this inventory, and only if a candidate reaches that boundary.
        return _journal_claims(markers, None if config_directory == source_parent else config_directory, scan_limit)

    for claim in claims:
        result = _cleanup_legacy_claim(claim, source_parent, tree_limit, contains_mount, sync_parent, owned_claims)
        if result is not None:
            yield result


def _cleanup_legacy_claim(
        claim: str, source_parent: str, limit: int,
        contains_mount: Callable[[str], bool], sync_parent: Callable[[str], None],
        owned_claims: Callable[[], set[str] | None],
) -> LegacyCleanupResult | None:
    sidecar = claim + ".json"
    directories: list[tuple[str, os.stat_result]] = []
    try:
        if path_exists(sidecar):
            return LegacyCleanupResult(claim, "skipped", "sidecar", sidecar_present=True)
        root = os.lstat(claim)
        reason = _legacy_directory_refusal(root, root.st_dev, "not_directory")
        if reason is not None:
            return LegacyCleanupResult(claim, "skipped", reason)
        if os.path.ismount(claim) or contains_mount(claim):
            return LegacyCleanupResult(claim, "skipped", "mount")
        reason = _inspect_empty_legacy_tree(claim, root, limit, contains_mount, directories)
        if reason is not None:
            outcome = "bounded" if reason == "tree_bound" else "retained"
            return LegacyCleanupResult(claim, outcome, reason, directory_count=len(directories))
        owned = owned_claims()
        if owned is None or os.path.normcase(os.path.abspath(claim)) in owned:
            return None
        for directory, expected in reversed(directories):
            if contains_mount(claim):
                raise OSError(errno.EXDEV, "Linux mount appeared during retired-source cleanup", claim)
            if (not os.path.samestat(os.lstat(directory), expected) or path_exists(sidecar) or
                    (directory != claim and not os.path.samestat(os.lstat(claim), root))):
                raise OSError(errno.EAGAIN, "retired-source cleanup identity changed", claim)
            os.rmdir(directory)
        sync_parent(source_parent)
        return LegacyCleanupResult(claim, "removed", "empty_tree", directory_count=len(directories))
    except OSError as error:
        reasons = {errno.EXDEV: "cross_device", errno.ENOTEMPTY: "nonempty", errno.EEXIST: "nonempty",
                   errno.ENOENT: "race", getattr(errno, "ESTALE", errno.ENOENT): "race", errno.EAGAIN: "race"}
        return LegacyCleanupResult(claim, "retained", reasons.get(error.errno, "rmdir_error"),
                                   directory_count=len(directories), error=error)


def _legacy_directory_refusal(info: os.stat_result, device: int, wrong_type: str) -> str | None:
    if not stat.S_ISDIR(info.st_mode):
        return wrong_type
    if getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0):
        return "symlink_reparse"
    return "cross_device" if info.st_dev != device else None


def _inspect_empty_legacy_tree(
        claim: str, root: os.stat_result, limit: int, contains_mount: Callable[[str], bool],
        directories: list[tuple[str, os.stat_result]],
) -> str | None:
    pending = [(claim, root)]
    while pending:
        if len(directories) >= limit:
            return "tree_bound"
        directory, expected = pending.pop()
        if directory != claim:
            if not os.path.samestat(os.lstat(directory), expected):
                return "race"
            if os.path.ismount(directory) or contains_mount(directory):
                return "mount"
        directories.append((directory, expected))
        with os.scandir(directory) as children:
            for child in children:
                info = os.lstat(child.path)
                reason = _legacy_directory_refusal(info, root.st_dev, "nonempty")
                if reason is not None:
                    return reason
                if len(directories) + len(pending) >= limit:
                    return "tree_bound"
                pending.append((child.path, info))
    return None


def _owned_claim(source: object, claim: object) -> bool:
    return (isinstance(source, str) and isinstance(claim, str) and
            os.path.dirname(claim) == os.path.dirname(source) and _CLAIM_NAME.fullmatch(os.path.basename(claim)) is not None)


def _bound_to(record: RetirementRecord, source: str, destination: str, context: list | None) -> bool:
    return (record["context"] == context and record["source"] == source and record["destination"] == destination
            and _owned_claim(source, record["claim"]))


def _no_link_stat(path: str) -> os.stat_result:
    value = os.lstat(path)
    if stat.S_ISLNK(value.st_mode) or getattr(value, "st_file_attributes", 0) & \
            getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0):
        raise OSError(errno.EAGAIN, "retirement path is a link", path)
    return value


def _journal_identity(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_mode]


def path_identity(path: str) -> list[int]:
    return _journal_identity(_no_link_stat(path))


def roots_proof(
        src: str, dst: str, retirement_roots: Optional[tuple[str, str]],
) -> RootAuthority:
    """Bind configured roots and contained no-follow leaf parents only.

    The caller supplies the exact validated roots. Container-owned parents
    above those roots are deliberately outside this persistent authority.
    """
    if not isinstance(retirement_roots, tuple) or len(retirement_roots) != 2 or \
            not all(isinstance(root, str) and root for root in retirement_roots):
        raise OSError(errno.EINVAL, "validated retirement roots are required")
    proof: RootAuthority = {}
    for side, leaf, root in zip(("staging", "final"), (src, dst), retirement_roots):
        configured_root = os.path.abspath(root)
        canonical_root = os.path.realpath(configured_root)
        leaf_parent = os.path.dirname(os.path.abspath(leaf))
        try:
            if os.path.normcase(os.path.commonpath([configured_root, leaf_parent])) != os.path.normcase(configured_root):
                raise OSError(errno.EAGAIN, "retirement parent is outside configured root", leaf)
        except ValueError as error:
            raise OSError(errno.EAGAIN, "retirement parent is outside configured root", leaf) from error
        relative_parent = os.path.relpath(leaf_parent, configured_root)
        components = [] if relative_parent == "." else relative_parent.split(os.sep)
        parents: dict[str, list[int]] = {}
        current = canonical_root
        for component in [None, *components]:
            if component is not None:
                if component in ("", ".", ".."):
                    raise OSError(errno.EAGAIN, "unsafe retirement parent", leaf)
                current = os.path.join(current, component)
            identity = path_identity(current)
            if not stat.S_ISDIR(identity[2]):
                raise OSError(errno.ENOTDIR, "retirement parent is not an ordinary directory", current)
            parents[current] = identity
        proof[side] = {
            "configured_path": configured_root,
            "canonical_path": canonical_root,
            "parents": parents,
        }
    return proof


def sync_directory(path: str, *, identity: list[int] | None = None) -> None:
    """Require durable journal directory entries; unsupported is not success."""
    directory_flag = getattr(os, "O_DIRECTORY", None)
    if os.name != "posix" or type(directory_flag) is not int:
        raise OSError(errno.ENOTSUP, "durable retirement directory sync unavailable", path)
    flags = os.O_RDONLY | directory_flag
    if identity is not None:
        flags |= getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags)
    try:
        if identity is not None:
            if _journal_identity(os.fstat(descriptor)) != identity:
                raise OSError(errno.ESTALE, "native retirement parent changed", path)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextmanager
def _durable_record_file(
        directory: str, record: RetirementRecord, *, bind_identity: bool = False,
) -> Iterator[tuple[str, tuple[int, ...] | None]]:
    descriptor, temporary = tempfile.mkstemp(prefix=".seedsync-retirement-write-", dir=directory)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(record, stream, ensure_ascii=True, separators=(",", ":"))
            stream.flush()
            stamp = file_stamp(os.fstat(stream.fileno())) if bind_identity else None
            os.fsync(stream.fileno())
        yield temporary, stamp
    finally:
        if os.path.lexists(temporary):
            os.unlink(temporary)


def write(path: str, record: RetirementRecord) -> None:
    # The record and its directory entry precede the destructive boundary.
    directory = os.path.dirname(path)
    with _durable_record_file(directory, record) as (temporary, _stamp):
        os.replace(temporary, path)
        sync_directory(directory)


def read(path: str) -> RetirementRecord | None:
    try:
        before = os.lstat(path)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(before.st_mode) or before.st_size > 16 * 1024 * 1024:
        raise OSError(errno.EAGAIN, "invalid retirement record", path)
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0))
    with os.fdopen(descriptor, "r", encoding="utf-8") as stream:
        if not descriptor_identity_matches(before, os.fstat(stream.fileno())):
            raise OSError(errno.EAGAIN, "retirement record changed", path)
        record = json.load(stream)
    if not isinstance(record, dict):
        raise OSError(errno.EAGAIN, "invalid retirement record", path)
    valid_v2 = record.get("version") == 2 and record.get("phase") in ("planned", "deleting", "settled")
    valid_v3 = record.get("version") == 3 and record.get("phase") in ("intent", "linked", "deleting", "settled")
    valid_v4 = record.get("version") == 4 and record.get("phase") in ("intent", "settled")
    valid_v5 = record.get("version") == 5 and record.get("phase") in ("intent", "settled")
    if record.keys() != RetirementRecord.__required_keys__ or not (valid_v2 or valid_v3 or valid_v4 or valid_v5):
        raise OSError(errno.EAGAIN, "invalid retirement record", path)
    return cast(RetirementRecord, record)


def _resettable(record: RetirementRecord, context: list[object] | None) -> bool:
    if record["context"] != context or record["phase"] != "settled":
        return False
    claim = record["claim"]
    return ((record["version"] == 4 and claim is None)
            or (isinstance(claim, str) and _owned_claim(record["source"], claim) and not path_exists(claim)))


def permits_fresh_file(path: str, context: list[object], source: str, destination: str) -> bool:
    """Check eligibility without clearing the previous receipt before submission."""
    try:
        initial = file_stamp(os.lstat(path))
    except FileNotFoundError:
        return True
    try:
        record = read(path)
        return (record is not None and record["source"] == source and record["destination"] == destination
                and _resettable(record, context) and initial == file_stamp(os.lstat(path)))
    except (OSError, ValueError, TypeError, RecursionError):
        return False


def reset_settled(path: str, context: list[object] | None, sync: Callable[[str], None], *,
                  current: Callable[[], bool] | None = None) -> None:
    try:
        initial = file_stamp(os.lstat(path))
    except FileNotFoundError:
        initial = None
    record = read(path)
    if record is not None and _resettable(record, context):
        if initial != file_stamp(os.lstat(path)) or (current is not None and not current()):
            raise OSError(errno.EAGAIN, "retirement journal changed during Queue", path)
        os.unlink(path)
        sync(os.path.dirname(path))


def _record_phase(path: str, record: RetirementRecord, phase: RetirementPhase) -> None:
    record["phase"] = phase
    write(path, record)


def _confirm_settled(path: str, record: RetirementRecord) -> None:
    if record["phase"] == "settled":
        sync_directory(os.path.dirname(path))
    else:
        _record_phase(path, record, "settled")


def _bind_copy_recovery(
        src: str, dst: str, context: list | None, roots: tuple[str, str] | None, record: RetirementRecord,
) -> tuple[str, str]:
    source, destination = os.path.realpath(src), os.path.realpath(dst)
    if (not _bound_to(record, source, destination, context) or path_exists(source)
            or record["root_authority"] != roots_proof(src, dst, roots)):
        raise OSError(errno.EAGAIN, "retirement publication identity changed", source)
    return source, destination


@dataclass(frozen=True)
class PreparedCopyRecovery:
    """A bound v2 directory record with no payload to retire."""

    source: str
    destination: str
    path: str
    roots: tuple[str, str]
    record: RetirementRecord
    marker_stamp: tuple[int, ...]
    final_stamp: tuple[int, ...]
    detached_confirmation: bool = False
    published: bool = False

    def namespace_is_current(self) -> bool:
        return (file_stamp(_no_link_stat(self.path)) == self.marker_stamp
                and file_stamp(_no_link_stat(self.destination)) == self.final_stamp
                and roots_proof(self.source, self.destination, self.roots) == self.record["root_authority"]
                and not path_exists(self.source) and not path_exists(self.record["claim"]))

    def confirm(self) -> bool:
        """Synchronous fallback when a restart record owns the resume."""
        if not self.namespace_is_current():
            return False
        matches, _ = self._observe_final(None, checkpoint=None)
        return matches and self.namespace_is_current()

    def prepare_confirmation(
            self, *, layout_is_disjoint: Callable[[], bool], checkpoint: Callable[[], None],
    ) -> Callable[[], bool] | None:
        """Check the manifest and bind its bounded observations to the final claim."""
        if not self.namespace_is_current():
            return None
        matches, observed = self._observe_final(None, checkpoint=checkpoint)
        if not matches or not layout_is_disjoint() or not self.namespace_is_current():
            return None

        def still_current() -> bool:
            # The worker may have waited for an ownership decision after the
            # walk. A parent directory stamp cannot witness edited descendants.
            return self._observations_are_current(observed, checkpoint) and self.namespace_is_current()

        return still_current

    def _observe_final(
            self, max_entries: int | None, *, checkpoint: Callable[[], None] | None,
    ) -> tuple[bool, list[tuple[str, tuple[int, ...]]] | None]:
        stamp_limit = MAX_COPY_RECOVERY_FINAL_STAMPS if checkpoint is not None else None
        page_limit = MAX_COPY_RECOVERY_PAGE_NAMES if checkpoint is not None else None
        observed = [] if max_entries is not None or checkpoint is not None else None
        snapshot = source_tree_snapshot(self.destination, max_entries=max_entries,
                                        max_pending_entries=page_limit, observed=observed, max_observations=stamp_limit,
                                        checkpoint=checkpoint)
        return snapshot.hex() == self.record["final_snapshot"], observed or None

    def _observations_are_current(
            self, observed: list[tuple[str, tuple[int, ...]]] | None, checkpoint: Callable[[], None] | None,
    ) -> bool:
        if checkpoint is not None:
            checkpoint()
        if observed is not None:
            return all(file_stamp(os.lstat(path)) == stamp for path, stamp in observed)
        assert checkpoint is not None
        snapshot = source_tree_snapshot(self.destination, max_pending_entries=MAX_COPY_RECOVERY_PAGE_NAMES,
                                        checkpoint=checkpoint)
        return snapshot.hex() == self.record["final_snapshot"]

    def settle(
            self, commit: Callable[[PreparedCopyRecovery, Callable[[], None]], ContextManager[None]],
            require_entries_current: Callable[[], None],
            *, checkpoint: Callable[[], None] | None = None,
    ) -> PreparedCopyRecovery:
        """Install the exact new phase, keeping the scoped grant through parent durability."""
        if checkpoint is not None:
            checkpoint()
        assert self.record["phase"] == "deleting"
        directory, marker_name = os.path.split(self.path)
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            identity = _journal_identity(os.fstat(descriptor))
            record = self.record.copy()
            record["phase"] = "settled"
            with _durable_record_file(f"/proc/self/fd/{descriptor}", record, bind_identity=True) as (temporary, temporary_stamp):
                assert temporary_stamp is not None
                marker_stamp = self.marker_stamp
                temporary_name = os.path.basename(temporary)

                def install() -> None:
                    nonlocal marker_stamp
                    if checkpoint is not None:
                        checkpoint()
                    if (_journal_identity(_no_link_stat(directory)) != identity
                            or file_stamp(os.stat(marker_name, dir_fd=descriptor, follow_symlinks=False)) != marker_stamp
                            or file_stamp(os.stat(temporary_name, dir_fd=descriptor, follow_symlinks=False)) != temporary_stamp):
                        raise OSError(errno.EAGAIN, "copy retirement marker changed before settlement", self.path)
                    os.replace(temporary_name, marker_name, src_dir_fd=descriptor, dst_dir_fd=descriptor)
                    marker_stamp = file_stamp(os.stat(marker_name, dir_fd=descriptor, follow_symlinks=False))
                    if marker_stamp[:-1] != temporary_stamp[:-1]:
                        raise OSError(errno.EAGAIN, "copy retirement settlement was replaced", self.path)

                require_entries_current()
                with commit(self, install):
                    os.fsync(descriptor)
                    if read(self.path) != record:
                        raise OSError(errno.EAGAIN, "copy retirement settlement changed during sync", self.path)
            return replace(self, record=record, marker_stamp=marker_stamp)
        finally:
            os.close(descriptor)


class _CopyRecoveryTreeLimit(Exception):
    pass


class CopyRecoveryPermitUnavailable(OSError):
    """The short publication permit was busy after the subtree was checked."""


def prepare_copy_recovery(
        src: str, dst: str, path: str, context: list | None, roots: tuple[str, str],
        accept: Callable[[PreparedCopyRecovery], bool],
        commit: Callable[[PreparedCopyRecovery, Callable[[], None]], ContextManager[None]],
        layout_is_disjoint: Callable[[], bool], *, checkpoint: Callable[[], None] | None = None,
) -> PreparedCopyRecovery | None:
    """Verify only no-payload directory replays. Other records keep the existing recovery path."""
    marker = _no_link_stat(path)
    record = read(path)
    if record is None:
        raise OSError(errno.EAGAIN, "retirement record disappeared", path)
    if record["version"] != 2 or record["phase"] not in ("deleting", "settled"):
        return None
    identity = record["source_identity"]
    if not isinstance(identity, list) or len(identity) != 3 or any(type(value) is not int for value in identity):
        raise OSError(errno.EAGAIN, "invalid copy retirement source identity", path)
    if not stat.S_ISDIR(identity[2]):
        return None
    source, destination = _bind_copy_recovery(src, dst, context, roots, record)
    if (src, dst) != (source, destination) or path_exists(record["claim"]):
        return None
    deleting = record["phase"] == "deleting"
    if deleting and not layout_is_disjoint():
        return None
    sync_directory(os.path.dirname(source))
    if not deleting:
        sync_directory(os.path.dirname(path))
    final = _no_link_stat(destination)
    if not stat.S_ISDIR(final.st_mode):
        raise OSError(errno.EAGAIN, "retirement destination changed", dst)
    detached = checkpoint is not None and (deleting or layout_is_disjoint())
    prepared = PreparedCopyRecovery(source, destination, path, roots, record, file_stamp(marker), file_stamp(final),
                                    detached_confirmation=detached)
    if detached and not deleting:
        return prepared
    detached_checkpoint = checkpoint if detached else None

    def require_entries_current() -> None:
        if not prepared._observations_are_current(entries, detached_checkpoint):
            raise OSError(errno.EAGAIN, "retirement publication identity changed", dst)

    def require_rename_current() -> None:
        require_entries_current()
        if not layout_is_disjoint():
            raise OSError(errno.EAGAIN, "copy retirement layout changed during settlement", dst)

    try:
        matches, entries = prepared._observe_final(None if detached else NATIVE_DIRECTORY_MANIFEST_LIMIT,
                                                   checkpoint=detached_checkpoint)
    except _CopyRecoveryTreeLimit:
        return None
    if not matches:
        raise OSError(errno.EAGAIN, "retirement publication identity changed", dst)
    require_entries_current()
    if deleting:
        # A successor belongs to this worker only after the parent sync and
        # exact record check. Its fresh Final proof precedes the final permit.
        prepared = prepared.settle(commit, require_rename_current, checkpoint=detached_checkpoint)
    if not detached and not accept(prepared):
        raise OSError(errno.EAGAIN, "retirement publication authority changed", dst)
    return prepared


def plan_copy_claim(
        src: str, dst: str, claim: str, source_mode: int, expected_snapshot: bytes | None,
        journal_path: str | None, context: list | None, roots: tuple[str, str] | None,
        expected_authority: RootAuthority | None, *, expected_final_snapshot: bytes | None = None,
) -> tuple[str, RetirementRecord]:
    """Record the verified publication and owned claim before source rename."""
    authority = roots_proof(src, dst, roots)
    if expected_authority is None or authority != expected_authority:
        raise OSError(errno.EAGAIN, "configured retirement roots changed before claim", src)
    source, destination = os.path.realpath(src), os.path.realpath(dst)
    path = journal_path or source_marker_path(source)
    if path_exists(path):
        raise OSError(errno.EAGAIN, "retirement record already exists", source)
    directories = {}
    if stat.S_ISDIR(source_mode):
        for parent, _children, _files in os.walk(src, followlinks=False):
            directories[os.path.relpath(parent, src)] = path_identity(parent)
    final_snapshot = source_tree_snapshot(dst)
    if expected_final_snapshot is not None and final_snapshot != expected_final_snapshot:
        raise OSError(errno.EAGAIN, "final changed before retirement claim", dst)
    record: RetirementRecord = {
        "version": 2, "source": source, "destination": destination,
        "claim": os.path.join(os.path.dirname(source), os.path.basename(claim)),
        "source_identity": path_identity(src),
        "source_snapshot": expected_snapshot.hex() if expected_snapshot is not None else None,
        "final_snapshot": final_snapshot.hex(),
        "root_authority": authority, "directories": directories, "phase": "planned", "context": context,
    }
    write(path, record)
    return path, record


def admit_copy_deletion(src: str, dst: str, path: str, record: RetirementRecord,
                        roots: tuple[str, str] | None) -> None:
    if roots_proof(src, dst, roots) != record["root_authority"]:
        raise OSError(errno.EAGAIN, "configured retirement roots changed before deletion", src)
    if source_tree_snapshot(dst).hex() != record["final_snapshot"]:
        raise OSError(errno.EAGAIN, "final changed before retirement", dst)
    _record_phase(path, record, "deleting")


def recover(
        src: str, dst: str, journal_path: Optional[str] = None,
        context: Optional[list] = None,
        retirement_roots: Optional[tuple[str, str]] = None,
        tracker: Optional[RegularRetirementTracker] = None, *,
        require_owned_directory: Callable[[str], None]) -> Optional[bool]:
    """Resume only an exact publication, removing owned empty directories.

    Directory recovery removes only owned empty directories. The regular
    route retires an exact link while its verified Final name persists.
    """
    path = journal_path or source_marker_path(src)
    record = read(path)
    if record is None:
        return None
    if record["version"] == 3:
        return _recover_regular_link(src, dst, path, context, retirement_roots, record, tracker, guarded=True)
    source, destination = _bind_copy_recovery(src, dst, context, retirement_roots, record)
    claim = record["claim"]

    def publication_current() -> bool:
        return (record["root_authority"] == roots_proof(src, dst, retirement_roots)
                and source_tree_snapshot(destination).hex() == record["final_snapshot"])

    if source_tree_snapshot(destination).hex() != record["final_snapshot"]:
        raise OSError(errno.EAGAIN, "retirement publication identity changed", source)
    if path_exists(claim):
        if record["phase"] != "deleting" or \
                path_identity(claim) != record["source_identity"]:
            return False
        sync_directory(os.path.dirname(path))
        require_owned_directory(claim)
        directories = record["directories"]
        if not isinstance(directories, dict):
            raise OSError(errno.EAGAIN, "invalid retirement directory inventory", claim)
        pending = [(claim, ".")]
        owned = []
        while pending:
            candidate, relative = pending.pop()
            if relative not in directories or path_identity(candidate) != directories[relative]:
                return False
            owned.append((candidate, relative))
            with os.scandir(candidate) as entries:
                for entry in entries:
                    if not entry.is_dir(follow_symlinks=False):
                        return False
                    pending.append((entry.path, os.path.relpath(entry.path, claim)))
        for candidate, relative in reversed(owned):
            if path_identity(candidate) != directories[relative]:
                return False
            # rmdir is deliberately the only payload mutation in recovery.
            os.rmdir(candidate)
    if record["phase"] == "planned":
        # No durable admission to deletion: absence cannot prove retirement.
        return False
    sync_directory(os.path.dirname(source))
    if path_exists(source) or path_exists(claim) or not publication_current():
        return False
    _confirm_settled(path, record)
    return True


def _regular_snapshot(info: os.stat_result) -> str:
    """Use the durable v3/v4 digest encoding for one regular-file name."""
    return hashlib.sha256(retirement_entry(".", info, None, ignore_root_ctime=True)).hexdigest()


def _regular_matches(path: str, identity: list[int], snapshot: str) -> bool:
    info = _no_link_stat(path)
    return _journal_identity(info) == identity and _regular_snapshot(info) == snapshot


def native_directory_digest(entries: Iterator[tuple[str, os.stat_result]]) -> str:
    digest = hashlib.sha256()
    for relative, info in entries:
        digest.update(retirement_entry(relative, info, None, ignore_root_ctime=True))
    return digest.hexdigest()


def _native_directory_matches(path: str, identity: list[int], snapshot: str,
                              observed: list[tuple[str, os.stat_result]] | None = None) -> bool:
    """Reopen only real directories and bind every exact descendant."""
    root = os.path.abspath(path)
    if any(path_is_within(point, root) for _, _, point in linux_mountinfo_roots()):
        return False
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    remaining = NATIVE_DIRECTORY_MANIFEST_LIMIT

    def entries(descriptor: int, relative: str, info: os.stat_result) -> Iterator[tuple[str, os.stat_result]]:
        nonlocal remaining
        remaining -= 1
        if remaining < 0:
            raise OSError(errno.EAGAIN, "native retirement inventory exceeded its bound", root)
        if observed is not None:
            observed.append((root if relative == "." else os.path.join(root, relative), info))
        yield relative, info
        if not stat.S_ISDIR(info.st_mode):
            return
        with os.scandir(descriptor) as children:
            names = []
            for entry in children:
                names.append(entry.name)
                if len(names) > remaining:
                    raise OSError(errno.EAGAIN, "native retirement inventory exceeded its bound", root)
        for name in sorted(names):
            child = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            rel = os.path.join(relative, name)
            if child.st_dev != identity[0] or not (stat.S_ISDIR(child.st_mode) or stat.S_ISREG(child.st_mode)):
                raise OSError(errno.EAGAIN, "native retirement entry is not contained", root)
            if stat.S_ISDIR(child.st_mode):
                child_fd = os.open(name, flags, dir_fd=descriptor)
                try:
                    if file_stamp(os.fstat(child_fd)) != file_stamp(child):
                        raise OSError(errno.EAGAIN, "native retirement directory changed", root)
                    yield from entries(child_fd, rel, child)
                finally:
                    os.close(child_fd)
            else:
                yield from entries(descriptor, rel, child)
        if file_stamp(os.fstat(descriptor)) != file_stamp(info):
            raise OSError(errno.EAGAIN, "native retirement directory changed", root)

    descriptor = os.open(root, flags)
    try:
        info = os.fstat(descriptor)
        return (_journal_identity(info) == identity
                and native_directory_digest(entries(descriptor, ".", info)) == snapshot
                and file_stamp(os.lstat(root)) == file_stamp(info))
    finally:
        os.close(descriptor)


class NativeRenameHasMultipleLinks(Exception):
    """The staged inode is ineligible for a detached rename."""


@dataclass(frozen=True)
class PreparedNativeRename:
    record: RetirementRecord | None
    marker: os.stat_result | None = None

    def marker_is_current(self, path: str) -> bool:
        current = file_stamp(os.lstat(path))
        return self.marker is not None and current == file_stamp(self.marker)


@dataclass(frozen=True)
class PendingNativeMarkerSync:
    marker: str
    directory: str
    identity: tuple[int, ...]

    def sync(self) -> None:
        if os.path.realpath(os.path.dirname(self.marker)) != self.directory or path_exists(self.marker):
            raise OSError(errno.EAGAIN, "native retirement journal location changed", self.marker)
        sync_directory(self.directory, identity=list(self.identity))


class NativeMarkerSyncError(OSError):
    def __init__(self, pending: PendingNativeMarkerSync, error: OSError) -> None:
        super().__init__(error.errno, error.strerror, pending.directory)
        self.pending = pending


@dataclass(frozen=True)
class NativeRenameBinding:
    """The stable child paths behind one descriptor-anchored native rename."""

    path: str
    context: list
    source: str
    final: str
    roots: tuple[str, str]
    directory: bool = False

    def prepare(self, expected_source: os.stat_result, *, directory_digest: str | None = None) -> PreparedNativeRename:
        version: Literal[4, 5] = 5 if self.directory else 4
        if self.directory != (directory_digest is not None):
            raise OSError(errno.EINVAL, "native retirement source kind changed", self.source)
        # Refuse unsupported durability before an intent can survive a crash.
        for directory in dict.fromkeys(map(os.path.dirname, (self.path, self.source, self.final))):
            try:
                sync_directory(directory)
            except OSError as error:
                if not is_no_replace_capability_error(error):
                    raise
                existing = read(self.path)
                if existing is not None and existing["version"] == version and (
                        self.directory or existing["phase"] == "intent"):
                    raise OSError(errno.EAGAIN, "native retirement is still pending", self.path) from error
                return PreparedNativeRename(None)
        authority = roots_proof(self.source, self.final, self.roots)
        info = _no_link_stat(self.source)
        identity = _journal_identity(info)
        snapshot = directory_digest if directory_digest is not None else _regular_snapshot(info)
        record: RetirementRecord = {
            "version": version, "source": self.source, "destination": self.final, "claim": None,
            "source_identity": identity, "source_snapshot": snapshot, "final_snapshot": snapshot,
            "root_authority": authority, "directories": {}, "phase": "intent", "context": self.context,
        }
        if path_exists(self.final):
            raise FileExistsError(errno.EEXIST, "destination already exists", self.final)
        source_current = (
            self._binding_current(record) and file_stamp(info) == file_stamp(expected_source)
            if self.directory else self.source_current(record, self.source, self.final, expected_source)
        )
        if path_exists(self.path) or not source_current:
            raise OSError(errno.EAGAIN, "native retirement source changed", self.source)
        write(self.path, record)
        return PreparedNativeRename(record, os.lstat(self.path))

    def _parent_identity(self, record: RetirementRecord, side: str) -> list[int]:
        parents = record["root_authority"][side]["parents"]
        path = self.source if side == "staging" else self.final
        return parents[os.path.realpath(os.path.dirname(path))]

    def parents_are_current(self, record: RetirementRecord, source: os.stat_result, final: os.stat_result) -> bool:
        return (self._binding_current(record)
                and _journal_identity(source) == self._parent_identity(record, "staging")
                and _journal_identity(final) == self._parent_identity(record, "final"))

    def source_current(
            self, record: RetirementRecord, source: str, final: str, expected_source: os.stat_result,
            *, require_single_link: bool = False,
    ) -> bool:
        def leaf_current(opened: os.stat_result) -> bool:
            if require_single_link and opened.st_nlink != 1:
                raise NativeRenameHasMultipleLinks()
            return (opened.st_nlink == expected_source.st_nlink
                    and descriptor_identity_matches(expected_source, opened)
                    and file_metadata(opened) == file_metadata(expected_source))

        opened = os.lstat(source)
        return (self._binding_current(record)
                and leaf_current(opened)
                and self._matches(self.source, record)
                and (source == self.source or (self._matches(source, record)
                                               and self._anchored_parent_current(record, source, "staging")))
                and not path_exists(self.final)
                and (final == self.final or (self._anchored_parent_current(record, final, "final")
                                             and not path_exists(final)))
                and leaf_current(os.lstat(source)))

    def _can_abandon_unmoved(self, record: RetirementRecord) -> bool:
        """Cancel only an untouched file intent after intermediate Final inode churn."""
        if self.directory or record["version"] != 4 or record["phase"] != "intent":
            return False
        previous = record["root_authority"]
        current = roots_proof(self.source, self.final, self.roots)
        old = previous.get("final") if isinstance(previous, dict) else None
        parents = old.get("parents") if isinstance(old, dict) else None
        new = current["final"]
        expected = new["parents"]
        root = new["canonical_path"]
        if (not isinstance(parents, dict) or parents.keys() != expected.keys()
                or parents[root] != expected[root] or parents == expected
                or previous != {**current, "final": {**new, "parents": parents}}):
            return False
        for path, identity in parents.items():
            if (not isinstance(identity, list) or len(identity) != 3 or not all(type(v) is int for v in identity)
                    or identity[0] != expected[path][0] or identity[2] != expected[path][2]):
                return False
        # The old proof cannot authorize a move. Check the entire current
        # layout again, including context, before retiring only the marker.
        return (os.lstat(self.source).st_nlink == 1 and not path_exists(self.final)
                and self._binding_current({**record, "root_authority": current}))

    def copy_fallback_current(self, record: RetirementRecord) -> bool:
        """After marker retirement only the original parents can use the prepared copy."""
        try:
            return self._binding_current(record)
        except OSError:
            return False

    def clear_rejected(self, prepared: PreparedNativeRename, *, confirmed_destination_conflict: bool = False,
                       confirmed_before_directory_rename: bool = False) -> bool:
        record, marker = prepared.record, prepared.marker
        if record is None or marker is None:
            return False
        if not self._binding_current(record) and (
                confirmed_destination_conflict or not self._can_abandon_unmoved(record)):
            return False
        # A live owned fallback can prove it stopped before the rename. Its
        # exact Stage directory may have acquired a new child in that interval.
        if confirmed_before_directory_rename:
            if not self.directory or path_identity(self.source) != record["source_identity"]:
                return False
        elif not self._matches(self.source, record):
            return False
        if ((confirmed_before_directory_rename or not confirmed_destination_conflict) and path_exists(self.final)
                or read(self.path) != record):
            return False
        self._retire_marker(marker)
        return True

    def _binding_current(self, record: RetirementRecord) -> bool:
        identity = record["source_identity"]
        snapshot = record["source_snapshot"]
        return (record["version"] == (5 if self.directory else 4) and record["claim"] is None and not record["directories"]
                and record["context"] == self.context and record["source"] == self.source and record["destination"] == self.final
                and isinstance(identity, list) and len(identity) == 3 and all(type(value) is int for value in identity)
                and (stat.S_ISDIR(identity[2]) if self.directory else stat.S_ISREG(identity[2]))
                and isinstance(snapshot, str) and record["final_snapshot"] == snapshot
                and record["root_authority"] == roots_proof(self.source, self.final, self.roots))

    def _matches(self, path: str, record: RetirementRecord,
                 observed: list[tuple[str, os.stat_result]] | None = None) -> bool:
        snapshot = record["source_snapshot"]
        try:
            if self.directory and snapshot is not None and observed is not None:
                return _native_directory_matches(path, record["source_identity"], snapshot, observed)
            verify = _native_directory_matches if self.directory else _regular_matches
            return snapshot is not None and verify(path, record["source_identity"], snapshot)
        except FileNotFoundError:
            return False

    def _anchored_parent_current(self, record: RetirementRecord, path: str, side: str) -> bool:
        return _journal_identity(os.stat(os.path.dirname(path))) == self._parent_identity(record, side)

    def recover(self, record: RetirementRecord,
                observed: list[tuple[str, os.stat_result]] | None = None) -> bool | None:
        """Clear a proved no-op, confirm exact durable Final, or retain ambiguity."""
        if path_exists(self.source):
            if record["phase"] != "intent":
                return False
            prepared = PreparedNativeRename(record, os.lstat(self.path))
            return None if self.clear_rejected(prepared) else False
        if not self._binding_current(record) or read(self.path) != record:
            return False
        if (self.directory and path_identity(self.final) != record["source_identity"]) or (
                not self.directory and not self._matches(self.final, record)):
            return False
        sync_directory(os.path.dirname(self.final), identity=self._parent_identity(record, "final"))
        sync_directory(os.path.dirname(self.source), identity=self._parent_identity(record, "staging"))
        if (not self._binding_current(record) or path_exists(self.source) or not self._matches(self.final, record, observed)
                or read(self.path) != record):
            return False
        _confirm_settled(self.path, record)
        return True

    def settle_pending(self) -> NativeRenameReceipt | Literal[False] | None:
        """Settle a pending intent and capture the exact durable Final for publication."""
        record = read(self.path)
        if record is None:
            return None
        observed = [] if self.directory else None
        outcome = self.recover(record, observed)
        if outcome is not True:
            return outcome
        settled: RetirementRecord = {**record, "phase": "settled"}
        witness = None
        if observed is None:
            final = os.lstat(self.final)
        else:
            final = observed[0][1]
            directories, files = [], []
            for path, info in observed:
                entries = directories if stat.S_ISDIR(info.st_mode) else files
                entries.append((path, file_stamp(info)))
            witness = StagingArtifactWitness(tuple(directories), tuple(files))
        marker = os.lstat(self.path)
        receipt = NativeRenameReceipt(self, settled, final, marker, witness)
        # The post-sync directory walk still proves exact names and mount
        # topology. Check the original receipt once after that walk to catch
        # changes while it ran and confirm that the settled marker is current.
        if (read(self.path) != settled
                or (self.directory and not self._matches(self.final, settled))
                or not receipt.is_current()):
            return False
        return receipt

    def handoff(self, receipt: NativeRenameReceipt, *,
                directory_publication_accepted: bool = False) -> None:
        """Retire the exact receipt after the caller has accepted publication."""
        record = read(self.path)
        if (record is None or record["phase"] != "settled"
                or (self.directory and not directory_publication_accepted)
                or receipt.binding != self or receipt.record != record or not receipt.is_current()):
            raise OSError(errno.EAGAIN, "native retirement handoff is not proved", self.path)
        self._retire_marker(receipt.marker)

    def _retire_marker(self, expected: os.stat_result) -> None:
        directory = os.path.realpath(os.path.dirname(self.path))
        name = os.path.basename(self.path)
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            marker = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
            if file_stamp(marker) != file_stamp(expected):
                raise OSError(errno.EAGAIN, "native retirement receipt changed before unlink", self.path)
            pending = PendingNativeMarkerSync(self.path, directory, tuple(_journal_identity(os.fstat(descriptor))))
            os.unlink(name, dir_fd=descriptor)
        finally:
            os.close(descriptor)
        try:
            pending.sync()
        except OSError as error:
            # Only the worker that removed this exact receipt may retry its sync.
            raise NativeMarkerSyncError(pending, error) from error


@dataclass(frozen=True)
class NativeRenameReceipt:
    binding: NativeRenameBinding
    record: RetirementRecord
    final: os.stat_result
    marker: os.stat_result
    directory_witness: StagingArtifactWitness | None = None

    def final_is_current(self) -> bool:
        if self.binding.directory:
            if self.directory_witness is None:
                return False
            try:
                self.directory_witness.require_current()
            except StagingArtifactBlocked:
                return False
        return (file_stamp(os.lstat(self.binding.final)) == file_stamp(self.final)
                and self.binding._binding_current(self.record)
                and not path_exists(self.binding.source))

    def is_current(self) -> bool:
        """Recheck bounded leaf and parent metadata without reopening the journal."""
        try:
            return (file_stamp(os.lstat(self.binding.path)) == file_stamp(self.marker)
                    and self.final_is_current()
                    and (self.binding.directory or self.binding._matches(self.binding.final, self.record)))
        except OSError:
            return False


def _require_regular_record(path: str, record: RetirementRecord) -> None:
    try:
        if read(path) == record:
            return
    except (ValueError, RecursionError):
        pass
    raise OSError(errno.EAGAIN, "regular link intent changed", path)


def _write_guarded_link(path: str, record: RetirementRecord, prior: RetirementRecord | None) -> None:
    """Install a fresh intent exclusively and rejoin each phase after its slow sync.

    The runtime lease and controller writer serialize application mutations.
    Reject a displaced marker even when it changed during preparation.
    """
    directory = os.path.dirname(path)
    before = file_stamp(os.lstat(path)) if prior is not None else None
    with _durable_record_file(directory, record, bind_identity=True) as (temporary, stamp):
        if file_stamp(os.lstat(temporary)) != stamp:
            raise OSError(errno.EAGAIN, "regular link temporary changed", temporary)
        if prior is None:
            os.link(temporary, path, follow_symlinks=False)
        else:
            _require_regular_record(path, prior)
            if file_stamp(os.lstat(path)) != before:
                raise OSError(errno.EAGAIN, "regular link journal replaced", path)
            os.replace(temporary, path)
    sync_directory(directory)
    _require_regular_record(path, record)


def _recover_regular_link(src: str, dst: str, path: str,
                          context: Optional[list], roots: Optional[tuple[str, str]],
                          record: RetirementRecord, tracker: Optional[RegularRetirementTracker] = None, *,
                          guarded: bool = False) -> Optional[bool]:
    """Recover only the exact same-inode regular-file publication."""
    claim = record["claim"]
    if not _bound_to(record, os.path.abspath(src), os.path.abspath(dst), context) or \
            record["root_authority"] != roots_proof(src, dst, roots):
        raise OSError(errno.EAGAIN, "regular link authority changed", src)
    identity, snapshot = record["source_identity"], record["source_snapshot"]
    if not isinstance(identity, list) or len(identity) != 3 or not stat.S_ISREG(identity[2]) or \
            not isinstance(snapshot, str) or record["final_snapshot"] != snapshot or record["directories"] != {}:
        raise OSError(errno.EAGAIN, "invalid regular link intent", path)

    def matches(candidate: str) -> bool:
        try:
            return _regular_matches(candidate, identity, snapshot)
        except FileNotFoundError:
            return False

    def advance(phase: RetirementPhase) -> None:
        if guarded:
            updated = record.copy()
            updated["phase"] = phase
            _write_guarded_link(path, updated, record)
            record["phase"] = phase
        else:
            _record_phase(path, record, phase)

    source_exists = path_exists(src)
    claim_exists = path_exists(claim)
    final_exists = path_exists(dst)
    if record["phase"] == "intent" and not final_exists and source_exists and not claim_exists and matches(src):
        # No link happened. Removing only our intent permits a normal retry.
        _require_regular_record(path, record)
        os.unlink(path)
        sync_directory(os.path.dirname(path))
        return None
    if not final_exists or not matches(dst):
        return False
    if source_exists and claim_exists:
        return False
    if source_exists:
        if record["phase"] not in ("intent", "linked") or not matches(src):
            return False
        if record["phase"] == "intent":
            sync_directory(os.path.dirname(dst))
            advance("linked")
        if roots_proof(src, dst, roots) != record["root_authority"] or \
                not matches(src) or not matches(dst) or path_exists(claim):
            return False
        os.rename(src, claim)
        retirement_overlap.source_retired(src)
        sync_directory(os.path.dirname(src))
        claim_exists = True
    if claim_exists:
        if record["phase"] not in ("linked", "deleting") or not matches(claim):
            return False
        advance("deleting")
        if roots_proof(src, dst, roots) != record["root_authority"] or \
                path_exists(src) or not matches(dst) or not matches(claim):
            return False
        os.unlink(claim)
        with suppress(Exception):
            retirement_overlap.unlinked(claim, *identity)
        sync_directory(os.path.dirname(src))
    elif record["phase"] != "deleting" and record["phase"] != "settled":
        return False
    if path_exists(src) or path_exists(claim) or \
            roots_proof(src, dst, roots) != record["root_authority"] or not matches(dst):
        return False
    sync_directory(os.path.dirname(src))
    if guarded and record["phase"] != "settled":
        advance("settled")
    else:
        _confirm_settled(path, record)
    if tracker is not None:
        tracker.capture_regular_destination(dst, identity)
    return True


def publish_regular_link(src: str, dst: str, journal_path: Optional[str],
                           context: Optional[list], roots: Optional[tuple[str, str]],
                           tracker: Optional[RegularRetirementTracker], *,
                           guard: Callable[[Callable[[], None]], None] | None = None) -> OSError | None:
    """Return a rejected link syscall only after durably clearing its untouched intent."""
    path = journal_path or source_marker_path(src)
    authority = roots_proof(src, dst, roots)
    info = _no_link_stat(src)
    if path_exists(dst):
        raise FileExistsError(errno.EEXIST, "destination already exists", dst)
    if not stat.S_ISREG(info.st_mode) or path_exists(path):
        raise OSError(errno.EAGAIN, "regular link precondition changed", src)
    identity, snapshot = _journal_identity(info), _regular_snapshot(info)
    claim = os.path.join(os.path.dirname(os.path.abspath(src)), ".seedsync-retire-" + secrets.token_hex(24))
    record: RetirementRecord = {"version": 3, "source": os.path.abspath(src), "destination": os.path.abspath(dst),
              "claim": claim, "source_identity": identity, "source_snapshot": snapshot,
              "final_snapshot": snapshot, "root_authority": authority, "directories": {},
              "phase": "intent", "context": context}
    if guard is None:
        write(path, record)
    else:
        try:
            _write_guarded_link(path, record, None)
        except OSError as error:
            if is_no_replace_capability_error(error) and not path_exists(path):
                return error
            raise
    link_attempted = False
    intent = file_stamp(os.lstat(path)) if guard is not None else None

    def intent_current() -> bool:
        return intent is None or file_stamp(os.lstat(path)) == intent

    def link() -> None:
        nonlocal link_attempted
        if not intent_current() or roots_proof(src, dst, roots) != authority or not _regular_matches(src, identity, snapshot):
            raise OSError(errno.EAGAIN, "regular link source or intent changed", src)
        link_attempted = True
        os.link(src, dst, follow_symlinks=False)

    if guard is not None:
        _require_regular_record(path, record)
    try:
        if guard is None:
            link()
        else:
            guard(link)
    except Exception as error:
        # A failing transport is not proof that it left no link behind.
        # Retain the intent unless the exact authority and source remain
        # intact and both destination and claim are positively absent.
        untouched = False
        try:
            untouched = roots_proof(src, dst, roots) == authority and \
                _regular_matches(src, identity, snapshot) and \
                not path_exists(dst) and not path_exists(claim) and intent_current()
        except OSError:
            pass
        if untouched:
            os.unlink(path)
            sync_directory(os.path.dirname(path))
            if link_attempted and isinstance(error, OSError):
                return error
        raise
    if tracker is not None:
        tracker.mutated()
    if not intent_current() or _recover_regular_link(
            src, dst, path, context, roots, record, tracker, guarded=guard is not None) is not True:
        raise OSError(errno.EAGAIN, "regular link retirement pending", src)
    return None


@dataclass(frozen=True)
class SourceTreeWitness:
    root_stat: os.stat_result
    snapshot: bytes
    claim_snapshot: bytes


class SourceTreeDigest:
    """Build the existing exact and rename-safe digests in sorted traversal order."""

    def __init__(self) -> None:
        self._snapshot = hashlib.sha256()
        self._claim = hashlib.sha256()

    def record(self, relative: str, info: os.stat_result, target: str | None = None) -> None:
        encoded = retirement_entry(relative, info, target)
        self._snapshot.update(encoded)
        self._claim.update(
            retirement_entry(relative, info, target, ignore_root_ctime=True) if relative == "." else encoded,
        )

    def witness(self, root: os.stat_result) -> SourceTreeWitness:
        return SourceTreeWitness(root, self._snapshot.digest(), self._claim.digest())


def _read_source_tree(
        path: str, record: Callable[[str, os.stat_result, str | None], None], *, max_entries: int | None = None,
        max_pending_entries: int | None = None,
) -> os.stat_result:
    # Charge discovered children before sorting, including any siblings already
    # pending. Total work and transient traversal storage have separate bounds.
    remaining = max_entries - 1 if max_entries is not None else None
    if remaining is not None and remaining < 0:
        raise _CopyRecoveryTreeLimit()
    pending = [(path, ".")]
    root = None
    while pending:
        candidate, relative = pending.pop()
        info = os.lstat(candidate)
        if root is None:
            root = info
        target = os.readlink(candidate) if stat.S_ISLNK(info.st_mode) else None
        record(relative, info, target)
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(candidate) as entries:
                names = []
                for entry in entries:
                    if max_pending_entries is not None and len(pending) + len(names) >= max_pending_entries:
                        raise _CopyRecoveryTreeLimit()
                    if remaining is not None:
                        if remaining == 0:
                            raise _CopyRecoveryTreeLimit()
                        remaining -= 1
                    names.append(entry.name)
            pending.extend((os.path.join(candidate, name), os.path.join(relative, name))
                           for name in sorted(names, reverse=True))
    assert root is not None
    return root


@dataclass(slots=True)
class _CopyDirectoryPage:
    path: str
    relative: str
    stamp: tuple[int, ...]
    names: list[str]
    after: str | None = None
    more: bool = True
    paged: bool = False

    def require_current(self) -> None:
        if self.paged and file_stamp(os.lstat(self.path)) != self.stamp:
            raise OSError(errno.EAGAIN, "retirement directory changed while paging", self.path)


def _read_worker_source_tree(
        path: str, record: Callable[[str, os.stat_result, str | None], None], *,
        name_limit: int, checkpoint: Callable[[], None],
) -> None:
    """Walk the legacy sorted order with a shared buffer of child names."""
    assert name_limit > 0
    frames: list[_CopyDirectoryPage] = []
    spare = name_limit

    def visit(candidate: str, relative: str) -> None:
        info = os.lstat(candidate)
        target = os.readlink(candidate) if stat.S_ISLNK(info.st_mode) else None
        record(relative, info, target)
        if stat.S_ISDIR(info.st_mode):
            frames.append(_CopyDirectoryPage(candidate, relative, file_stamp(info), []))

    def refill(frame: _CopyDirectoryPage) -> None:
        nonlocal spare
        # Reclaim older sibling pages before a descent can consume the whole
        # buffer. Their cursor is the last child actually walked.
        minimum = min(64, name_limit)
        for ancestor in frames:
            if spare >= minimum:
                break
            if ancestor.names:
                spare += len(ancestor.names)
                ancestor.names.clear()
                ancestor.more = ancestor.paged = True

        def remaining_names() -> Iterator[str]:
            with os.scandir(frame.path) as entries:
                for index, entry in enumerate(entries):
                    if index % 128 == 0:
                        checkpoint()
                    if frame.after is None or entry.name > frame.after:
                        yield entry.name

        frame.require_current()
        names = nsmallest(spare + 1, remaining_names())
        frame.more = len(names) > spare
        if frame.more:
            names.pop()
            frame.paged = True
        frame.require_current()
        names.reverse()
        frame.names = names
        spare -= len(names)

    checkpoint()
    visit(path, ".")
    while frames:
        checkpoint()
        frame = frames[-1]
        if not frame.names:
            if frame.more:
                refill(frame)
            if not frame.names:
                frame.require_current()
                frames.pop()
                continue
        name = frame.names.pop()
        frame.after = name
        spare += 1
        visit(os.path.join(frame.path, name), os.path.join(frame.relative, name))
    checkpoint()


def source_tree_snapshot(
        path: str, ignore_root_ctime: bool = False, *, max_entries: int | None = None,
        max_pending_entries: int | None = None,
        observed: list[tuple[str, tuple[int, ...]]] | None = None,
        max_observations: int | None = None,
        checkpoint: Callable[[], None] | None = None,
) -> bytes:
    """Return the no-follow digest, clearing optional stamps if their budget is exceeded."""
    digest = hashlib.sha256()

    def record(relative: str, info: os.stat_result, target: str | None) -> None:
        nonlocal observed
        if observed is not None:
            if max_observations is not None and len(observed) >= max_observations:
                observed.clear()
                observed = None
            else:
                observed.append((path if relative == "." else os.path.join(path, relative), file_stamp(info)))
        digest.update(retirement_entry(relative, info, target, ignore_root_ctime=ignore_root_ctime))

    if checkpoint is None:
        _read_source_tree(path, record, max_entries=max_entries, max_pending_entries=max_pending_entries)
    else:
        assert max_entries is None and max_pending_entries is not None
        _read_worker_source_tree(path, record, name_limit=max_pending_entries, checkpoint=checkpoint)
    return digest.digest()


def source_tree_witness(path: str) -> SourceTreeWitness:
    """Record exact and rename-safe witnesses from the same Stage inventory."""
    witness = SourceTreeDigest()
    return witness.witness(_read_source_tree(path, witness.record))


def descriptor_identity_matches(
        expected: os.stat_result, opened: os.stat_result,
) -> bool:
    """Compare the no-follow snapshot to the descriptor when identities exist.

    Windows filesystems which do not expose an inode report zero for it.
    Retain the prior lstat validation on those filesystems, but whenever
    either snapshot has a usable identity, require both to match exactly.
    This makes a supported identity mismatch a fail-closed recovery error.
    """
    expected_device = getattr(expected, "st_dev", None)
    expected_inode = getattr(expected, "st_ino", None)
    opened_device = getattr(opened, "st_dev", None)
    opened_inode = getattr(opened, "st_ino", None)
    expected_identity = (
        (expected_device, expected_inode)
        if type(expected_device) is int and type(expected_inode) is int and expected_inode != 0
        else None
    )
    opened_identity = (
        (opened_device, opened_inode)
        if type(opened_device) is int and type(opened_inode) is int and opened_inode != 0
        else None
    )
    if expected_identity is None and opened_identity is None:
        return True
    return expected_identity is not None and expected_identity == opened_identity


def settled_regular_final(
        src: str, dst: str, path: str, context: list | None, roots: tuple[str, str],
        size: int, scanned_final_mtime_ns: int | None,
) -> bool | None:
    """Return historical proof, current Final only, or unknown for a settled record.

    True confirms the original publication. False confirms the independently
    scanned Final and leaves the historical outcome unverified.
    """
    try:
        record = read(path)
        if record is None or record["phase"] != "settled":
            return None
        regular_link = record["version"] == 3
        claim = record["claim"]
        original = record["source_identity"]
        final_snapshot = record["final_snapshot"]
        source_snapshot = record["source_snapshot"]
        if (
            not _bound_to(record, os.path.abspath(src), os.path.abspath(dst), context)
            or record["directories"] != {}
            or not isinstance(original, list)
            or len(original) != 3
            or not all(type(value) is int for value in original)
            or not stat.S_ISREG(original[2])
            or not isinstance(final_snapshot, str)
            or re.fullmatch(r"[0-9a-f]{64}", final_snapshot) is None
            or (source_snapshot is not None and (
                not isinstance(source_snapshot, str) or re.fullmatch(r"[0-9a-f]{64}", source_snapshot) is None
            ))
            or (regular_link and source_snapshot != final_snapshot)
        ):
            return None
        current_roots = roots_proof(src, dst, roots)
        stored_roots = record["root_authority"]
        # Mounts may report new directory identities after replacement.
        # Match their paths here, with regular Final identity proven below.
        for side, current in current_roots.items():
            stored = stored_roots[side]
            if (
                current["configured_path"] != stored["configured_path"]
                or current["canonical_path"] != stored["canonical_path"]
                or current["parents"].keys() != stored["parents"].keys()
            ):
                return None
        final_identity = path_identity(dst)
        final_stat = os.lstat(dst)
        if (
            not stat.S_ISREG(final_stat.st_mode)
            or final_identity != [final_stat.st_dev, final_stat.st_ino, final_stat.st_mode]
            or final_stat.st_size != size
        ):
            return None
        historically_verified = (
            (final_identity == original if regular_link else current_roots == stored_roots)
            and source_tree_snapshot(dst, ignore_root_ctime=regular_link).hex() == final_snapshot
        )
        if not historically_verified and (
            type(scanned_final_mtime_ns) is not int or scanned_final_mtime_ns != final_stat.st_mtime_ns
        ):
            return None
        temp = src + Constants.LFTP_TEMP_FILE_SUFFIX
        if (
            any(path_exists(candidate) for candidate in (
                src, claim, temp, src + ".lftp-pget-status", temp + ".lftp-pget-status",
            ))
            or current_roots != roots_proof(src, dst, roots)
            or record != read(path)
            or not descriptor_identity_matches(final_stat, os.lstat(dst))
        ):
            return None
        return historically_verified
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return None
