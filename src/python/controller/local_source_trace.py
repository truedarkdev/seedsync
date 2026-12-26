"""Report adoption of Local scan roots without participating in scan decisions."""

from collections.abc import Callable
from itertools import combinations
import json

from common.breadcrumb_trace import model_trace_enabled, opaque_trace_correlation
from system import SystemFile

from .local_scan_sources import LocalRootProof, RootBucket, SourceBuckets
from .model_render_trace import ModelRenderTrace


ProofReader = Callable[[str], LocalRootProof | None]


def _has_proof(roots: RootBucket, read: ProofReader) -> bool:
    for key, source in roots.items():
        proof = read(key)
        if (isinstance(proof, tuple) and len(proof) == 3 and isinstance(proof[0], str)
                and type(proof[1]) is int and proof[1] >= 0 and proof[2] is source):
            return True
    return False


def _describe_roots(groups: dict[str, RootBucket], selected: str | None) -> dict[str, object]:
    """Count direct roots only. Compare a selected item by identity, never by traversing it."""
    details: dict[str, object] = {}
    observed: dict[str, SystemFile | None] = {}
    for prefix, roots in groups.items():
        directories = sum(1 for root in roots.values() if root.is_dir)
        details[prefix + "_root_count"] = len(roots)
        details[prefix + "_directory_root_count"] = directories
        details[prefix + "_file_root_count"] = len(roots) - directories
        if isinstance(selected, str) and selected:
            root = observed[prefix] = roots.get(selected)
            size = getattr(root, "size", None)
            details[f"selected_{prefix}_present"] = root is not None
            details[f"selected_{prefix}_size"] = size if type(size) is int and size >= 0 else None
    if observed:
        details["selected_root_ref"] = opaque_trace_correlation(selected)
        for (left, a), (right, b) in combinations(observed.items(), 2):
            details[f"selected_{left}_same_{right}"] = a is b if a is not None and b is not None else None
    return details


def _emit(trace: ModelRenderTrace, stage: str, pair_ref: str, details: dict[str, object]) -> None:
    signature = json.dumps(details, sort_keys=True, separators=(",", ":"))
    key = ("local-source-adoption:" + pair_ref, stage)
    if trace.signatures.get(key) == "retained:" + signature:
        trace.signatures.move_to_end(key)
        return
    if trace.emitter is None:
        return
    outcome = trace.emitter.record(
        "model_builder", "local_source_adoption", details,
        stage="model_builder_local_source_" + stage, event_type="diagnostic",
        category="scan.root_shape", level="info", corr_id=pair_ref,
        trace_scope="aggregate", _coalesce_key=opaque_trace_correlation(signature),
    )
    trace.signatures.remember(key, signature, outcome == "retained")


def record_adoption(
        trace: ModelRenderTrace, stage: str, current: SourceBuckets, incoming: SourceBuckets,
        committed: SourceBuckets, *, proof: ProofReader, selected: str | None,
) -> None:
    """Emit one bounded record per pair after the builder commits its sources."""
    try:
        if not model_trace_enabled(trace.emitter, "scan.root_shape"):
            return
        pairs = current.keys() | incoming.keys() | committed.keys()
        for pair in sorted(pairs, key=lambda p: opaque_trace_correlation(p if isinstance(p, str) else "")):
            roots = committed.get(pair, {})
            known = _has_proof(roots, proof)
            if stage == "root_scan_proof_adoption" and not known:
                continue
            pair_ref = opaque_trace_correlation(pair)
            groups = {"current": current.get(pair, {}), "incoming": incoming.get(pair, {}), "committed": roots}
            _emit(trace, stage, pair_ref, {
                "schema": "model_builder.local_source_adoption.v1", "phase": stage,
                "path_pair_known": isinstance(pair, str), "path_pair_correlation": pair_ref,
                "source_generation_known": known, **_describe_roots(groups, selected),
            })
    except Exception:
        # Optional evidence must never invalidate a committed source.
        return
