"""Filesystem authority for exact Queue and placement collision claims."""

from __future__ import annotations

import errno
import json
from dataclasses import dataclass
from logging import Logger
import os
import secrets
import stat
from threading import Event
from typing import TYPE_CHECKING, Callable, Literal, NamedTuple, Optional

from . import placement_publication, retirement_journal
from .placement_observation import _MoveMutationTracker
from .queue_collision import Signature

if TYPE_CHECKING:
    from .scan.scanner_process import ScannerProcess

COMPARE_MAX_BYTES = 16 * 1024 * 1024 * 1024
_COMPARE_CHUNK_BYTES = 128 * 1024
_SIDECAR_MAX_BYTES = 4096

ClaimKey = tuple[str, str, Signature, Signature]
Comparison = tuple[str, Signature, Signature]


def _observe(diagnostic: Callable[..., None] | None, phase: str,
             error: Exception | None = None, **outcomes: str) -> None:
    if diagnostic is not None:
        try:
            diagnostic(phase, error, **outcomes)
        except Exception:
            pass


class CollisionClaim(NamedTuple):
    original: str
    private: str
    destination: str
    key: ClaimKey
    sidecar: str | None
    pair_id: str | None
    file_id: str | None

    def compare(self, cancelled: Event) -> Comparison:
        return compare_leaf(self.private, self.destination, self.source_signature, self.destination_signature, cancelled)

    @property
    def source_signature(self) -> Signature:
        return self.key[2]

    @property
    def destination_signature(self) -> Signature:
        return self.key[3]

    def restore_cancelled(self) -> None:
        restore_and_clear(self.original, self.private, self.sidecar, self.pair_id, expected_source=self.source_signature)


class CollisionSettlement(NamedTuple):
    disposition: Literal["equal", "terminal", "retry", "cancelled", "fallback", "proof_refused"]
    terminal_key: ClaimKey | None = None
    terminal_outcome: str | None = None


@dataclass(slots=True, kw_only=True)
class CollisionTerminalFence:
    root: str
    pair_id: str
    scanner: ScannerProcess
    invalidation: int
    tracker: _MoveMutationTracker
    retirement_pending: bool = False


class CollisionRetirementPending(OSError):
    """The admitted private leaf was unlinked before durability failed."""


def current_key(source: str, destination: str) -> ClaimKey:
    return cache_key(source, destination, path_signature(source), path_signature(destination))


def cache_key(source: str, destination: str, source_signature: Signature, destination_signature: Signature) -> ClaimKey:
    """Keep the complete path and stat identities in terminal keys."""
    return source, destination, source_signature, destination_signature


def matches_after_rename(actual: Signature, expected: Signature) -> bool:
    return actual[:4] + actual[5:] == expected[:4] + expected[5:]


def regular_signature(candidate: os.stat_result) -> Signature:
    if not stat.S_ISREG(candidate.st_mode):
        raise OSError(errno.EAGAIN, "collision leaf is no longer regular")
    return (
        candidate.st_dev, candidate.st_ino, candidate.st_size,
        candidate.st_mtime_ns, candidate.st_ctime_ns, candidate.st_mode,
    )


def path_signature(path: str) -> Signature:
    return regular_signature(os.lstat(path))


def signatures_match(
        actual: Signature,
        expected: Signature) -> bool:
    """Compare stable descriptor evidence on every supported platform.

    Windows changes the ctime reported through an open descriptor even for
    a read-only open.  The job still captures and keys full lstat
    signatures before and after the read; only the descriptor-local check
    omits that platform artifact.
    """
    if os.name == "nt":
        return matches_after_rename(actual, expected)
    return actual == expected


def compare_regular_files(
        claimed_source: str, expected_source_stat: os.stat_result,
        destination: str, expected_destination_stat: os.stat_result,
        cancel_event: Optional[Event] = None,
        compared_signatures: Optional[list[Signature]] = None) -> bool:
    """Compare claimed and final regular leaves without trusting metadata.

    Both public leaves are opened without following symlinks where the
    platform supports it, and their full descriptor identities are checked
    before and after bounded byte reads.  A race or I/O error raises so no
    source leaf is consumed on uncertain evidence.
    """
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    source_fd: Optional[int] = None
    destination_fd: Optional[int] = None
    try:
        source_fd = os.open(claimed_source, flags)
        destination_fd = os.open(destination, flags)
        source_before = os.fstat(source_fd)
        destination_before = os.fstat(destination_fd)
        source_before_signature = regular_signature(source_before)
        destination_before_signature = regular_signature(destination_before)
        if not signatures_match(
                source_before_signature,
                regular_signature(expected_source_stat),
        ) or not signatures_match(
                destination_before_signature,
                regular_signature(expected_destination_stat),
        ):
            raise OSError(errno.EAGAIN, "collision leaf changed before content comparison")
        if compared_signatures is not None:
            compared_signatures.extend((source_before_signature, destination_before_signature))
        if source_before.st_size != destination_before.st_size:
            return False

        remaining = source_before.st_size
        while remaining:
            if cancel_event is not None and cancel_event.is_set():
                raise OSError(errno.ECANCELED, "collision comparison cancelled")
            read_size = min(_COMPARE_CHUNK_BYTES, remaining)
            source_chunk = _read_chunk(source_fd, read_size)
            destination_chunk = _read_chunk(destination_fd, read_size)
            if len(source_chunk) != read_size or len(destination_chunk) != read_size:
                raise OSError(errno.EIO, "collision leaf changed during content comparison")
            if source_chunk != destination_chunk:
                return False
            remaining -= read_size

        source_after = os.fstat(source_fd)
        destination_after = os.fstat(destination_fd)
        if not signatures_match(
                regular_signature(source_after), source_before_signature,
        ) or not signatures_match(
                regular_signature(destination_after), destination_before_signature,
        ):
            raise OSError(errno.EAGAIN, "collision leaf changed during content comparison")
        return True
    finally:
        if destination_fd is not None:
            os.close(destination_fd)
        if source_fd is not None:
            os.close(source_fd)


def _read_chunk(file_descriptor: int, size: int) -> bytes:
    """Read exactly one bounded regular-file comparison chunk."""
    chunks: list[bytes] = []
    remaining = size
    while remaining:
        chunk = os.read(file_descriptor, remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def compare_leaf(
        source: str, destination: str,
        source_signature: Signature,
        destination_signature: Signature,
        cancel_event: Event) -> Comparison:
    if source_signature[2] > COMPARE_MAX_BYTES:
        return "over_budget", source_signature, destination_signature
    try:
        source_stat = os.lstat(source)
        destination_stat = os.lstat(destination)
        if regular_signature(source_stat) != source_signature or \
                regular_signature(destination_stat) != destination_signature:
            return "changed", source_signature, destination_signature
        compared_signatures: list[Signature] = []
        outcome = "equal" if compare_regular_files(
            source, source_stat, destination, destination_stat, cancel_event, compared_signatures,
        ) else "mismatch"
        if len(compared_signatures) != 2:
            return "error", source_signature, destination_signature
        compared_source_signature, compared_destination_signature = compared_signatures
        if outcome == "equal" and (
                not signatures_match(
                    path_signature(source), compared_source_signature,
                ) or not signatures_match(
                    path_signature(destination), compared_destination_signature,
                )
        ):
            return "changed", compared_source_signature, compared_destination_signature
        return outcome, compared_source_signature, compared_destination_signature
    except OSError:
        try:
            return "error", path_signature(source), path_signature(destination)
        except OSError:
            return "error", source_signature, destination_signature


def claim_sidecar_path(claimed_path: str) -> str:
    return claimed_path + ".json"


def _basename_is_valid(value: object) -> bool:
    if not isinstance(value, str) or not value or len(value) > 255 or "\x00" in value:
        return False
    return value not in (".", "..") and "/" not in value and "\\" not in value


def _owner_is_valid(value: object) -> bool:
    return value is None or (isinstance(value, str) and 0 < len(value) <= 512 and "\x00" not in value)


def read_sidecar(sidecar_path: str | None) -> Optional[tuple[str, Optional[str]]]:
    if sidecar_path is None:
        return None
    descriptor: Optional[int] = None
    try:
        sidecar_stat = os.lstat(sidecar_path)
        if not stat.S_ISREG(sidecar_stat.st_mode) or sidecar_stat.st_size > _SIDECAR_MAX_BYTES:
            return None
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(sidecar_path, flags)
        opened_stat = os.fstat(descriptor)
        if not stat.S_ISREG(opened_stat.st_mode) or \
                opened_stat.st_size > _SIDECAR_MAX_BYTES or \
                not retirement_journal.descriptor_identity_matches(sidecar_stat, opened_stat):
            return None
        payload = bytearray()
        read_limit = _SIDECAR_MAX_BYTES + 1
        while len(payload) < read_limit:
            chunk = os.read(descriptor, read_limit - len(payload))
            if not chunk:
                break
            payload.extend(chunk)
        if len(payload) > _SIDECAR_MAX_BYTES:
            return None
        data = json.loads(payload.decode("utf-8"))
        if not isinstance(data, dict) or set(data) != {"version", "original_basename", "path_pair_id"} or \
                data["version"] != 1 or not _basename_is_valid(data["original_basename"]) or \
                not _owner_is_valid(data["path_pair_id"]):
            return None
        return data["original_basename"], data["path_pair_id"]
    except (OSError, UnicodeDecodeError, ValueError, TypeError):
        return None
    finally:
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError:
                pass


def write_sidecar(
        sidecar_path: str, original_basename: str, path_pair_id: Optional[str],
        mutation_tracker: Optional[_MoveMutationTracker] = None,
) -> None:
    if not _basename_is_valid(original_basename) or \
            not _owner_is_valid(path_pair_id):
        raise OSError(errno.EINVAL, "invalid collision claim ownership")
    payload = json.dumps(
        {"version": 1, "original_basename": original_basename, "path_pair_id": path_pair_id},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("ascii")
    if len(payload) > _SIDECAR_MAX_BYTES:
        raise OSError(errno.E2BIG, "collision claim ownership metadata is too large")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    descriptor: Optional[int] = None
    try:
        descriptor = os.open(sidecar_path, flags, 0o600)
        offset = 0
        while offset < len(payload):
            written = os.write(descriptor, payload[offset:])
            if written <= 0:
                raise OSError(errno.EIO, "failed to write collision claim ownership metadata")
            offset += written
        os.fsync(descriptor)
    except BaseException:
        # The ownership sidecar may now be present but malformed or only
        # partly durable. Its subsequent recovery is deliberately
        # conservative, so this move cannot claim a proven no-mutation
        # outcome.
        if mutation_tracker is not None and descriptor is not None:
            mutation_tracker.uncertain()
        raise
    finally:
        if descriptor is not None:
            os.close(descriptor)
    try:
        placement_publication.sync_directory_if_supported(os.path.dirname(sidecar_path))
    except BaseException:
        if mutation_tracker is not None and descriptor is not None:
            mutation_tracker.uncertain()
        raise


def remove_sidecar(
        sidecar_path: Optional[str], mutation_tracker: Optional[_MoveMutationTracker] = None,
) -> None:
    if sidecar_path is None:
        return
    try:
        os.unlink(sidecar_path)
    except FileNotFoundError:
        return
    try:
        placement_publication.sync_directory_if_supported(os.path.dirname(sidecar_path))
    except BaseException:
        # ``unlink`` has changed the durable recovery record; a later
        # sync failure cannot prove an untouched collision attempt.
        if mutation_tracker is not None:
            mutation_tracker.uncertain()
        raise


def restore_source(
        claim: str, original: str, sidecar: Optional[str], owner: Optional[str],
        mutation_tracker: Optional[_MoveMutationTracker] = None,
        *, claim_diagnostic: Optional[Callable[..., None]] = None) -> None:
    """Restore an owned regular claim without replacing a public name.

    Rename or link changes ctime; every other identity field must survive
    that operation. A crash after link creation leaves both names; only
    this exact owned inode may complete that interrupted restoration.
    There is deliberately no copy or ordinary public-rename fallback.
    """
    if sidecar != claim_sidecar_path(claim) or \
            os.path.dirname(claim) != os.path.dirname(original) or \
            read_sidecar(sidecar) != (os.path.basename(original), owner):
        raise OSError(errno.EAGAIN, "collision claim ownership changed")
    sidecar_signature = path_signature(sidecar)
    before = path_signature(claim)
    if type(before[0]) is not int or type(before[1]) is not int or before[1] <= 0:
        raise OSError(errno.EAGAIN, "collision claim identity is unavailable")
    stable_before = before[:4] + before[5:]
    renamed = False
    if os.path.lexists(original):
        # An occupied foreign inode is never touched. The same inode is
        # the durable intermediate state of our earlier exclusive link.
        if path_signature(original)[:2] != before[:2]:
            raise FileExistsError(errno.EEXIST, "collision restore destination is occupied")
    else:
        try:
            placement_publication.rename_no_replace(claim, original)
            renamed = True
            if mutation_tracker is not None:
                mutation_tracker.mutated()
        except OSError as error:
            if not placement_publication.is_no_replace_capability_error(error):
                raise
            if not signatures_match(path_signature(claim), before) or \
                    not signatures_match(
                        path_signature(sidecar), sidecar_signature):
                raise OSError(errno.EAGAIN, "collision claim changed before restore fallback")
            os.link(claim, original, follow_symlinks=False)
            if mutation_tracker is not None:
                mutation_tracker.mutated()
    current_claim = path_signature(claim) if not renamed else None
    current_original = path_signature(original)
    if (current_claim is not None and current_claim[:4] + current_claim[5:] != stable_before) or \
            current_original[:4] + current_original[5:] != stable_before or \
            not signatures_match(
                path_signature(sidecar), sidecar_signature):
        raise OSError(errno.EAGAIN, "collision claim changed during restore")
    _observe(claim_diagnostic, "restore_sync")
    placement_publication.sync_directory_if_supported(os.path.dirname(original))
    # Keep the private name and sidecar if synchronization or identity
    # validation fails. No public replacement is removed by this cleanup.
    if (current_claim is not None and not signatures_match(
                path_signature(claim), current_claim)) or \
            not signatures_match(path_signature(original), current_original) or \
            not signatures_match(
                path_signature(sidecar), sidecar_signature):
        raise OSError(errno.EAGAIN, "collision claim changed before restore cleanup")
    if not renamed:
        os.unlink(claim)
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        placement_publication.sync_directory_if_supported(os.path.dirname(original))


@dataclass(frozen=True)
class PreparedCollisionSidecar:
    original: str
    private: str
    path: str
    identity: Signature
    merge_tree: placement_publication.FirstCollisionTree | None = None

    def discard(self, tracker: _MoveMutationTracker | None = None) -> None:
        """Remove only this durable reservation while its private leaf is absent."""
        try:
            os.lstat(self.private)
        except FileNotFoundError:
            pass
        else:
            raise OSError(errno.EAGAIN, "collision claim became present before cleanup", self.private)
        try:
            signature = path_signature(self.path)
        except FileNotFoundError:
            return
        if signature != self.identity:
            raise OSError(errno.EAGAIN, "collision sidecar replaced before cleanup", self.path)
        remove_sidecar(self.path, tracker)

    def recover_cancelled(self, pair_id: str | None, source_signature: Signature, *, may_have_moved: bool) -> None:
        try:
            os.lstat(self.private)
        except FileNotFoundError:
            if not may_have_moved:
                self.discard()
            elif os.path.lexists(self.path) and path_signature(self.path) != self.identity:
                raise OSError(errno.EAGAIN, "collision sidecar replaced before restore", self.path)
            elif not verify_returned(self.original, self.private, self.path, pair_id, source_signature):
                raise OSError(errno.EAGAIN, "collision source not verified after restore", self.original)
        else:
            if path_signature(self.path) != self.identity:
                raise OSError(errno.EAGAIN, "collision sidecar replaced before restore", self.path)
            restore_and_clear(self.original, self.private, self.path, pair_id, expected_source=source_signature)


def prepare_sidecar(
        source: str, pair_id: str | None, tracker: _MoveMutationTracker | None,
        observe: Callable[..., None] | None = None, cancelled: Event | None = None,
) -> PreparedCollisionSidecar:
    """Create a private receipt without changing the public Stage leaf."""
    _observe(observe, "reserve")
    if cancelled is not None and cancelled.is_set():
        raise OSError(errno.ECANCELED, "collision claim cancelled", source)
    source_parent = os.path.dirname(source)
    for _ in range(16):
        claimed_path = os.path.join(source_parent, ".seedsync-retire-" + secrets.token_hex(24))
        sidecar_path = claim_sidecar_path(claimed_path)
        if not os.path.lexists(claimed_path) and not os.path.lexists(sidecar_path):
            break
    else:
        raise OSError(errno.EEXIST, "could not reserve private collision claim", source)
    _observe(observe, "sidecar_create")
    write_sidecar(sidecar_path, os.path.basename(source), pair_id, tracker)
    return PreparedCollisionSidecar(source, claimed_path, sidecar_path, path_signature(sidecar_path))


def claim_source(
        source: str, mutation_tracker: Optional[_MoveMutationTracker] = None,
        *, pair_id: str | None = None, claim_diagnostic: Optional[Callable[..., None]] = None,
        cancelled: Event | None = None, expected_source: Signature | None = None,
        prepared: PreparedCollisionSidecar | None = None,
) -> str:
    step = "reserve"

    def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
        nonlocal step
        step = value
        _observe(claim_diagnostic, value, error, **outcomes)

    sidecar = prepared or prepare_sidecar(source, pair_id, mutation_tracker, mark, cancelled)
    claimed_path, sidecar_path = sidecar.private, sidecar.path
    source_parent = os.path.dirname(source)
    if sidecar.original != source:
        raise OSError(errno.EAGAIN, "collision sidecar belongs to another source", source)
    try:
        mark("claim_rename")
        if cancelled is not None and cancelled.is_set():
            raise OSError(errno.ECANCELED, "collision claim cancelled", source)
        before = path_signature(source)
        if expected_source is not None and not signatures_match(before, expected_source):
            raise OSError(errno.EAGAIN, "collision source changed before private claim", source)
        sidecar_signature = path_signature(sidecar_path)
        if not signatures_match(sidecar_signature, sidecar.identity):
            raise OSError(errno.EAGAIN, "collision sidecar replaced before claim", sidecar_path)
        try:
            placement_publication.rename_no_replace(source, claimed_path)
        except OSError as error:
            if not placement_publication.is_no_replace_capability_error(error):
                raise
            if type(before[0]) is not int or type(before[1]) is not int or before[1] <= 0 or \
                    os.path.lexists(claimed_path) or \
                    not signatures_match(path_signature(source), before) or \
                    not signatures_match(
                        path_signature(sidecar_path), sidecar_signature):
                raise OSError(errno.EAGAIN, "collision source changed before private claim")
            # This nonce sibling is private, with an exclusively created
            # ownership sidecar. As in retired-source cleanup, an external
            # noncooperating writer can race the rename; it is not kernel
            # no-clobber equivalence. Retain any mismatched moved object.
            if cancelled is not None and cancelled.is_set():
                raise OSError(errno.ECANCELED, "collision claim cancelled", source)
            os.rename(source, claimed_path)
        if mutation_tracker is not None:
            mutation_tracker.mutated()
        mark("claim_sync")
        placement_publication.sync_directory_if_supported(source_parent)
        after = path_signature(claimed_path)
        if after[:4] + after[5:] != before[:4] + before[5:]:
            raise OSError(errno.EAGAIN, "collision source changed during private claim")
    except Exception as error:
        mark(step, error)
        if os.path.lexists(claimed_path):
            # Moved data must retain its durable recovery authority even
            # when identity validation or parent synchronization failed.
            raise
        mark("sidecar_cleanup", cleanup="pending")
        try:
            sidecar.discard(mutation_tracker)
        except Exception as cleanup_error:
            mark("sidecar_cleanup", cleanup_error, cleanup="failed")
            raise
        mark("sidecar_cleanup", cleanup="completed")
        raise
    return claimed_path


def verify_returned(
        original: str, claimed: str, sidecar: Optional[str], owner: Optional[str],
        expected: Signature,
) -> bool:
    # A previous restore may have renamed the source before its directory
    # sync failed. Only its exact stable identity authorizes completion.
    original_signature = path_signature(original)
    if not matches_after_rename(original_signature, expected):
        return False
    if sidecar != claim_sidecar_path(claimed):
        return False
    sidecar_signature = None
    if os.path.lexists(sidecar):
        sidecar_signature = path_signature(sidecar)
        if read_sidecar(sidecar) != (os.path.basename(original), owner):
            return False
    placement_publication.sync_directory_if_supported(os.path.dirname(original))
    if os.path.lexists(claimed) or path_signature(original) != original_signature:
        return False
    if sidecar_signature is not None:
        if path_signature(sidecar) != sidecar_signature:
            return False
        remove_sidecar(sidecar)
    elif os.path.lexists(sidecar):
        return False
    return True



def restore_and_clear(
        original: str, claimed: str, sidecar: str | None, pair_id: str | None,
        tracker: _MoveMutationTracker | None = None,
        *, expected_source: Signature | None = None, observe: Callable[..., None] | None = None,
) -> None:
    """Return the admitted private inode and settle its recovery record."""
    try:
        if expected_source is not None and path_signature(claimed)[:2] != expected_source[:2]:
            raise OSError(errno.EAGAIN, "collision claim source identity changed")
        _observe(observe, "restore_rename", restore="pending")
        restore_source(claimed, original, sidecar, pair_id, tracker, claim_diagnostic=observe)
        _observe(observe, "restore_sync")
        placement_publication.sync_directory_if_supported(os.path.dirname(original))
        _observe(observe, "restore_sync", restore="completed")
        _observe(observe, "sidecar_cleanup", cleanup="pending")
        remove_sidecar(sidecar, tracker)
        _observe(observe, "sidecar_cleanup", cleanup="completed")
    except OSError:
        if expected_source is not None and not os.path.lexists(claimed) and os.path.lexists(original):
            try:
                if verify_returned(original, claimed, sidecar, pair_id, expected_source):
                    return
            except OSError:
                pass
        raise


def _retire_equal(
        claim: CollisionClaim, source_signature: Signature, destination_signature: Signature,
        tracker: _MoveMutationTracker | None, cancelled: Event | None = None,
) -> bool:
    """Consume only the claimed regular leaf checked by a completed comparison."""
    if claim.sidecar is None or read_sidecar(claim.sidecar) != (
            os.path.basename(claim.original), claim.pair_id) or not signatures_match(
            path_signature(claim.private), source_signature) or not signatures_match(
            path_signature(claim.destination), destination_signature):
        return False
    if cancelled is not None:
        try:
            os.lstat(claim.original)
        except FileNotFoundError:
            if cancelled.is_set():
                return False
        else:
            return False
    os.unlink(claim.private)
    if tracker is not None:
        tracker.mutated()
    try:
        placement_publication.sync_directory_if_supported(os.path.dirname(claim.private))
        remove_sidecar(claim.sidecar, tracker)
    except OSError as error:
        if cancelled is not None:
            raise CollisionRetirementPending(error.errno, "collision retirement requires recovery", claim.private) from error
        raise
    return True


def retired_collision_is_current(claim: CollisionClaim, *, sidecar_retained: bool = False) -> bool:
    """Confirm the exact Final witness and both absent Stage names."""
    if claim.sidecar is None:
        return False
    absent = (claim.original, claim.private) if sidecar_retained else (claim.original, claim.private, claim.sidecar)
    try:
        for path in absent:
            try:
                os.lstat(path)
            except FileNotFoundError:
                continue
            return False
        return signatures_match(path_signature(claim.destination), claim.destination_signature)
    except OSError:
        return False


def finish_collision_retirement(claim: CollisionClaim, tracker: _MoveMutationTracker) -> CollisionSettlement:
    """Finish the recovery record only for a receipt that observed the exact unlink."""
    if claim.sidecar is None or not retired_collision_is_current(claim, sidecar_retained=True):
        raise OSError(errno.EAGAIN, "collision retirement custody changed", claim.destination)
    try:
        sidecar_signature = path_signature(claim.sidecar)
    except FileNotFoundError:
        sidecar_signature = None
    if sidecar_signature is not None and read_sidecar(claim.sidecar) != (os.path.basename(claim.original), claim.pair_id):
        raise OSError(errno.EAGAIN, "collision retirement ownership changed", claim.sidecar)
    placement_publication.sync_directory_if_supported(os.path.dirname(claim.private))
    if not retired_collision_is_current(claim, sidecar_retained=True):
        raise OSError(errno.EAGAIN, "collision retirement custody changed", claim.destination)
    if sidecar_signature is not None:
        if path_signature(claim.sidecar) != sidecar_signature:
            raise OSError(errno.EAGAIN, "collision retirement sidecar changed", claim.sidecar)
        remove_sidecar(claim.sidecar, tracker)
    if not retired_collision_is_current(claim):
        raise OSError(errno.EAGAIN, "collision retirement custody changed", claim.destination)
    return CollisionSettlement("equal")


def settle_comparison(
        claim: CollisionClaim, comparison: Comparison | None, tracker: _MoveMutationTracker | None,
        *, cancelled: Event | None = None,
) -> CollisionSettlement:
    outcome = comparison[0] if comparison is not None else "error"
    if comparison is not None and outcome == "equal" and comparison[1] is not None and comparison[2] is not None:
        try:
            if _retire_equal(claim, comparison[1], comparison[2], tracker, cancelled):
                return CollisionSettlement("equal")
        except CollisionRetirementPending:
            raise
        except OSError:
            pass
        outcome = "changed"
    restore_and_clear(
        claim.original, claim.private, claim.sidecar, claim.pair_id, tracker,
        expected_source=claim.source_signature if cancelled is not None else None,
    )
    if cancelled is not None and cancelled.is_set():
        return CollisionSettlement("cancelled")
    key = current_key(claim.original, claim.destination)
    if outcome in ("mismatch", "error", "over_budget"):
        return CollisionSettlement("terminal", key, outcome)
    return CollisionSettlement("retry")


def begin_comparison(
        source: str, destination: str, pair_id: str | None, file_id: str | None,
        mutation_tracker: _MoveMutationTracker | None,
        expected_source_signature: Signature | None,
        expected_destination_signature: Signature | None,
        logger: Logger, claim_diagnostic: Callable[..., None] | None = None,
        *, cancelled: Event | None = None, prepared: PreparedCollisionSidecar | None = None,
) -> CollisionClaim:
    """Claim and bind the two current paths before scheduling a byte comparison."""
    step = "not_started"

    def mark(value: str, error: Optional[Exception] = None, **outcomes) -> None:
        nonlocal step
        step = value
        _observe(claim_diagnostic, value, error, **outcomes)

    mark("preclaim_source")
    if prepared is not None and prepared.merge_tree is not None and not prepared.merge_tree.verify(prepared.path):
        raise OSError(errno.EAGAIN, "collision merge namespace changed before claim", source)
    if expected_source_signature is not None and not signatures_match(
            path_signature(source), expected_source_signature):
        raise OSError(errno.EAGAIN, "collision source changed before claim")
    mark("preclaim_destination")
    if expected_destination_signature is not None and not signatures_match(
            path_signature(destination), expected_destination_signature):
        raise OSError(errno.EAGAIN, "collision destination changed before claim")
    if cancelled is None and prepared is None:
        claimed_source = claim_source(source, mutation_tracker, pair_id=pair_id, claim_diagnostic=mark)
    else:
        claimed_source = claim_source(source, mutation_tracker, pair_id=pair_id, claim_diagnostic=mark,
                                      cancelled=cancelled, expected_source=expected_source_signature, prepared=prepared)
    sidecar_path = claim_sidecar_path(claimed_source)
    try:
        mark("postclaim_source")
        source_signature = path_signature(claimed_source)
        mark("postclaim_destination")
        destination_signature = path_signature(destination)
        # Claim rename changes ctime. All other source identity fields
        # must still be those authorized by the root batch snapshot.
        mark("postclaim_source_validation")
        if expected_source_signature is not None and not matches_after_rename(source_signature, expected_source_signature):
            raise OSError(errno.EAGAIN, "collision source changed during claim")
        mark("postclaim_destination_validation")
        if expected_destination_signature is not None and not signatures_match(
                destination_signature, expected_destination_signature):
            raise OSError(errno.EAGAIN, "collision destination changed during claim")
    except OSError as error:
        mark(step, error)
        try:
            restore_and_clear(source, claimed_source, sidecar_path, pair_id, mutation_tracker, observe=mark)
        except OSError as restore_error:
            if step == "sidecar_cleanup":
                mark(step, restore_error, cleanup="failed")
            else:
                mark(step, restore_error, restore="failed")
            logger.error(
                "Retained collision claim '%s' for '%s' versus '%s': %s",
                claimed_source, source, destination, restore_error,
            )
        raise
    mark("cache_key")
    return CollisionClaim(
        source, claimed_source, destination, cache_key(source, destination, source_signature, destination_signature),
        sidecar_path, pair_id, file_id,
    )
