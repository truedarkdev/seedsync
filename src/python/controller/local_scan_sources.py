"""Own the exact Local source and its accepted scanner scope."""

from collections.abc import Callable
from dataclasses import dataclass, replace
import os
from typing import NamedTuple

from model import ModelFile
from system import SystemFile


PairID = str | None
RootBucket = dict[str, SystemFile]
SourceBuckets = dict[PairID, RootBucket]


class LocalScanToken(NamedTuple):
    session: str
    generation: int


class LocalRootProof(NamedTuple):
    session: str
    generation: int
    source: SystemFile


@dataclass(frozen=True, slots=True)
class _Scope:
    token: LocalScanToken
    retired_sessions: frozenset[str] = frozenset()
    directory_ids: frozenset[str] = frozenset()
    deleted_ids: frozenset[str] = frozenset()
    superseded_ids: frozenset[str] = frozenset()


@dataclass(slots=True)
class _DeletionWave:
    session: str
    generations: dict[str, int]
    retired_sessions: frozenset[str] = frozenset()

    def remaining_after(self, token: LocalScanToken) -> "_DeletionWave | None":
        if token.session != self.session:
            return None
        remaining = {file_id: generation for file_id, generation in self.generations.items()
                     if generation >= token.generation}
        return replace(self, generations=remaining) if remaining else None


class LocalAdoption(NamedTuple):
    previous: SourceBuckets
    incoming: SourceBuckets
    changed_proofs: dict[PairID, set[str]]


class LocalScanSources:
    """Bind directory proof membership to the same owner as its exact source."""

    def __init__(self) -> None:
        self.buckets: SourceBuckets = {}
        self._scopes: dict[PairID, _Scope] = {}
        self._deletion_waves: dict[PairID, _DeletionWave] = {}

    def get(self, pair: PairID, file_id: str) -> SystemFile | None:
        return self.buckets.get(pair, {}).get(file_id)

    def proof(self, pair: PairID, file_id: str) -> LocalRootProof | None:
        scope = self._scopes.get(pair)
        if scope is None or file_id not in scope.directory_ids:
            return None
        source = self.get(pair, file_id)
        if source is None or not source.is_dir or source.path_pair_id != pair:
            return None
        return LocalRootProof(*scope.token, source)

    def render_source(self, pair: PairID, file_id: str) -> SystemFile | None:
        """Resolve a scoped root directly unless a legacy alias can shadow it."""
        if None not in self.buckets:
            return self.get(pair, file_id)
        return next((bucket[file_id] for bucket in reversed(self.buckets.values()) if file_id in bucket), None)

    def has_proof(
            self, pair: PairID, file_id: str, session: object, generation: object,
            expected: SystemFile | None = None,
    ) -> bool:
        proof = self.proof(pair, file_id)
        return (
            isinstance(session, str) and type(generation) is int and generation >= 0
            and isinstance(proof, LocalRootProof) and proof.session == session and proof.generation == generation
            and (expected is None or proof.source is expected)
        )

    def has_scoped_proof(
            self, pair: str, file_id: str, expected: SystemFile, active_session: str,
            scope: tuple[str, int, int] | None,
    ) -> bool:
        proof = self.proof(pair, file_id)
        if proof is None or scope is None:
            return False
        session, upper, floor = scope
        return session == active_session and proof.session == session and floor <= proof.generation <= upper and \
            proof.source is expected

    def _retain_current_proofs(self, pair: PairID, previous: RootBucket, current: RootBucket) -> None:
        scope = self._scopes.get(pair)
        if scope is None or previous is current:
            return
        superseded = frozenset(file_id for file_id, root in previous.items() if current.get(file_id) is not root)
        if superseded:
            self._scopes[pair] = replace(
                scope, directory_ids=scope.directory_ids - superseded,
                superseded_ids=scope.superseded_ids | superseded,
            )

    def replace_snapshot(self, buckets: SourceBuckets) -> None:
        previous = self.buckets
        self.buckets = buckets
        for pair in self._scopes:
            self._retain_current_proofs(pair, previous.get(pair, {}), buckets.get(pair, {}))

    def replace_pair(self, pair: PairID, bucket: RootBucket) -> None:
        previous = self.buckets.get(pair, {})
        if bucket:
            self.buckets[pair] = dict(bucket)
        else:
            self.buckets.pop(pair, None)
        self._retain_current_proofs(pair, previous, bucket)

    def revoke_proofs(self) -> None:
        self._scopes = {
            pair: replace(scope, directory_ids=frozenset())
            for pair, scope in self._scopes.items()
        }

    def clear(self) -> None:
        self.buckets.clear()
        self._scopes.clear()
        self._deletion_waves.clear()

    def confirm_delete(
            self, pair: PairID, file_id: str, target_path: str | None,
            scan_cut: LocalScanToken | None = None,
    ) -> tuple[bool, list[tuple[str, tuple[str, ...]]]]:
        """Prune exact Local paths and fence replay of the current proof wave."""
        current = self.buckets.get(pair, {})
        updated = dict(current)
        paths = []
        fenced = {file_id}
        changed = updated.pop(file_id, None) is not None
        if not changed and target_path is not None:
            for root_id, source in current.items():
                prefix = source.name + os.sep
                if not target_path.startswith(prefix):
                    continue
                relative = tuple(target_path[len(prefix):].split(os.sep))
                if any(segment in ("", ".", "..") for segment in relative):
                    continue
                paths.append((root_id, relative))
                fenced.add(root_id)
                surviving = source.without_confirmed_path(relative)
                if surviving is not None and surviving is not source:
                    updated[root_id] = surviving
                    changed = True
                    break
        if changed:
            self.replace_pair(pair, updated)
        root_id = None
        if scan_cut is not None and target_path is not None:
            root_id = ModelFile.build_file_id(target_path.replace("\\", "/").split("/", 1)[0], pair)
            fenced.add(root_id)
        scope = self._scopes.get(pair)
        if scope is not None:
            self._scopes[pair] = replace(
                scope, directory_ids=scope.directory_ids - fenced,
                deleted_ids=scope.deleted_ids | fenced if scan_cut is None else scope.deleted_ids,
            )
        if scan_cut is not None and root_id is not None and (
            scope is None or scope.token.session != scan_cut.session or scope.token.generation <= scan_cut.generation
        ):
            wave = self._deletion_waves.get(pair)
            if wave is None:
                wave = self._deletion_waves[pair] = _DeletionWave(scan_cut.session, {})
            elif wave.session != scan_cut.session:
                wave = self._deletion_waves[pair] = _DeletionWave(
                    scan_cut.session, {}, wave.retired_sessions | {wave.session},
                )
            wave.generations[root_id] = max(wave.generations.get(root_id, -1), scan_cut.generation)
        return changed, paths

    @staticmethod
    def _incoming(sources: object) -> tuple[dict[PairID, LocalScanToken], SourceBuckets, set[PairID]]:
        tokens: dict[PairID, LocalScanToken] = {}
        roots: SourceBuckets = {}
        rejected: set[PairID] = set()
        if isinstance(sources, dict):
            for file_id, entry in sources.items():
                if not isinstance(file_id, str) or not isinstance(entry, tuple) or len(entry) != 3:
                    continue
                root, session, generation = entry
                if not isinstance(root, SystemFile) or not isinstance(session, str) or \
                        type(generation) is not int or generation < 0:
                    continue
                pair = root.path_pair_id
                if ModelFile.build_file_id(root.name, pair) != file_id:
                    continue
                token = LocalScanToken(session, generation)
                if tokens.setdefault(pair, token) != token:
                    rejected.add(pair)
                roots.setdefault(pair, {})[file_id] = root
        return tokens, roots, rejected

    def adopt(
            self, sources: object, *,
            publish_sources: Callable[[SourceBuckets, SourceBuckets, SourceBuckets], None],
            observe_proof_changes: bool = False,
            completed_pair_token: Callable[[PairID], tuple[str, int] | None] | None = None,
            incomplete: frozenset[str] = frozenset(),
    ) -> LocalAdoption:
        """Publish selected source changes before making their new proofs available."""
        previous = self.buckets
        old_scopes = self._scopes.copy()
        tokens, incoming, rejected = self._incoming(sources)
        next_scopes = old_scopes.copy()
        deleted_input = False
        deletion_updates: dict[PairID, _DeletionWave | None] = {}
        for pair, token in tokens.items():
            prior = old_scopes.get(pair)
            wave = self._deletion_waves.get(pair)
            if prior is not None and (
                token.session in prior.retired_sessions or
                (token.session == prior.token.session and token.generation < prior.token.generation)
            ):
                rejected.add(pair)
            if wave is not None:
                if token.session in wave.retired_sessions or (
                    prior is not None and token.session == prior.token.session != wave.session
                ):
                    rejected.add(pair)
            if pair in rejected:
                incoming.pop(pair)
                continue
            roots = incoming[pair]
            rejected_deleted_root = False
            if wave is not None and token.session == wave.session:
                replayed = {file_id for file_id in wave.generations.keys() & roots.keys()
                            if token.generation <= wave.generations[file_id]}
                for file_id in replayed:
                    del roots[file_id]
                if replayed:
                    rejected_deleted_root = True
                    deleted_input = True
                    if not roots:
                        incoming.pop(pair)
                        continue
            retained_ids = frozenset()
            if prior is not None and prior.token == token:
                if rejected_deleted_root:
                    retained_ids = prior.directory_ids
                for file_id in (prior.deleted_ids | prior.superseded_ids).intersection(roots):
                    if file_id in prior.deleted_ids or self.get(pair, file_id) is not roots[file_id]:
                        del roots[file_id]
                        deleted_input = True
                        retained_ids = prior.directory_ids
                scope = prior
            else:
                retired_sessions = prior.retired_sessions if prior is not None else frozenset()
                if prior is not None and prior.token.session != token.session:
                    retired_sessions = retired_sessions | {prior.token.session}
                if wave is not None:
                    retired_sessions = retired_sessions | wave.retired_sessions
                    if wave.session != token.session:
                        retired_sessions = retired_sessions | {wave.session}
                scope = _Scope(token, retired_sessions)
            if wave is not None:
                deletion_updates[pair] = wave.remaining_after(token)
            # Partial roots can refresh visible descendants but cannot attest
            # to whole-directory custody, exclusion, or completion.
            admitted_ids = frozenset(file_id for file_id, root in roots.items() if root.is_dir and file_id not in incomplete)
            next_scopes[pair] = replace(scope, directory_ids=retained_ids.difference(roots) | admitted_ids)

        if not rejected and not deleted_input:
            # A current empty or partial wave revokes omitted directory proof.
            # A replay rejected above cannot attest to absence in other scopes.
            for pair in old_scopes.keys() - tokens.keys():
                scope = old_scopes[pair]
                if scope.directory_ids:
                    next_scopes[pair] = replace(scope, directory_ids=frozenset())
            if completed_pair_token is not None:
                for pair, wave in self._deletion_waves.items():
                    if pair in tokens or (completed := completed_pair_token(pair)) is None:
                        continue
                    token = LocalScanToken(*completed)
                    if token.session == wave.session and token.generation <= min(wave.generations.values()):
                        continue
                    deletion_updates[pair] = wave.remaining_after(token)
                    # Even a completed scan with no roots advances the pair's
                    # floor. An older captured source cannot reopen that cut.
                    prior = next_scopes.get(pair)
                    if prior is None or prior.token.session != token.session or prior.token.generation < token.generation:
                        retired = wave.retired_sessions
                        if prior is not None:
                            retired = retired | prior.retired_sessions
                            if prior.token.session != token.session:
                                retired = retired | {prior.token.session}
                        if wave.session != token.session:
                            retired = retired | {wave.session}
                        next_scopes[pair] = _Scope(token, retired)

        updated = previous.copy()
        for pair, roots in incoming.items():
            if roots:
                baseline = previous.get(pair, {})
                if any(baseline.get(file_id) is not root for file_id, root in roots.items()):
                    updated[pair] = {**baseline, **roots}

        # Legacy unscoped names can be identical to a scoped ID. Preserve the
        # established last-bucket rebucket only where such aliases are possible.
        legacy_rebucket = None in updated and len(updated) > 1 and not rejected
        if legacy_rebucket:
            flattened = {file_id: (pair, root) for pair, bucket in updated.items() for file_id, root in bucket.items()}
            for pair, roots in incoming.items():
                flattened.update({file_id: (pair, root) for file_id, root in roots.items()})
            updated = {}
            for file_id, (pair, root) in flattened.items():
                updated.setdefault(pair, {})[file_id] = root
            for pair, scope in next_scopes.items():
                if scope.directory_ids:
                    next_scopes[pair] = replace(scope, directory_ids=scope.directory_ids.intersection(updated.get(pair, {})))

        old_changes: SourceBuckets = {}
        new_changes: SourceBuckets = {}
        changed_pairs = previous.keys() | updated.keys() if legacy_rebucket else incoming.keys()
        for pair in changed_pairs:
            old, new = previous.get(pair, {}), updated.get(pair, {})
            if old is new:
                continue
            changed_ids = old.keys() | new.keys() if legacy_rebucket else incoming[pair].keys()
            for file_id in changed_ids:
                before, after = old.get(file_id), new.get(file_id)
                if before is after or before == after:
                    continue
                if before is not None:
                    old_changes.setdefault(pair, {})[file_id] = before
                if after is not None:
                    new_changes.setdefault(pair, {})[file_id] = after

        # No transient proof may bind a newly published source before the
        # Builder's source-change hook finishes.
        if updated.keys() != previous.keys() or any(
            bucket is not previous[pair] for pair, bucket in updated.items()
        ):
            self.buckets = updated
        self._scopes = {
            pair: replace(scope, directory_ids=frozenset()) if pair in incoming else scope
            for pair, scope in old_scopes.items()
        }
        try:
            if old_changes or new_changes:
                publish_sources(previous, old_changes, new_changes)
        except Exception:
            self._scopes = {pair: replace(scope, directory_ids=frozenset()) for pair, scope in self._scopes.items()}
            raise
        self._scopes = next_scopes
        for pair, wave in deletion_updates.items():
            if wave is None:
                self._deletion_waves.pop(pair)
            else:
                self._deletion_waves[pair] = wave

        changed_proofs: dict[PairID, set[str]] = {}
        if observe_proof_changes:
            for pair in old_scopes.keys() | next_scopes.keys():
                before, after = old_scopes.get(pair), next_scopes.get(pair)
                before_ids = before.directory_ids if before is not None else frozenset()
                after_ids = after.directory_ids if after is not None else frozenset()
                changed = set(before_ids ^ after_ids)
                if before_ids and after_ids:
                    assert before is not None and after is not None
                    old, new = previous.get(pair, {}), updated.get(pair, {})
                    changed.update(file_id for file_id in before_ids & after_ids
                                   if before.token != after.token or old.get(file_id) is not new.get(file_id))
                if changed:
                    changed_proofs[pair] = changed
        return LocalAdoption(previous, incoming, changed_proofs)
