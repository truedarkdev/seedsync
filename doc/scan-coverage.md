# Partial scan decisions

A successful directory listing proves membership only for that listing. Failure
to read an entry's metadata or enumerate a directory leaves that path and the
affected subtree unknown. Ancestors cannot prove whole-tree facts across that
gap. A sibling may have independent evidence, even under the same parent.

## Ownership and lifetime

* The filesystem scanner records denied components for each traversal. Final
  and Stage must both finish visiting their manifests before Local can describe
  the remaining coverage. A failed top-level listing or lost transport supplies
  no such evidence. Ordinary metadata scans do not read payload contents.
* The progressive accumulator admits a terminal traversal by side, pair,
  scanner session and generation. Its component index keeps gaps separate from
  visible rows. Prior rows inside gaps can survive for display. A missing row
  is usable only under a covered parent, with a raw namespace check for missing
  Local roots. Temporary names, status aliases, lossy names, collisions and
  move or deletion fences still limit operations.
* The builder adopts incomplete Local roots through its normal source writer
  without granting folder proof. ScanAccess checks the current scanner cohort,
  accepted inventory and builder source identity. A failure stays outstanding
  until successful reconciliation. A replacement session, later generation,
  invalidated source or failed adoption cannot borrow old permission.
* Scope data stays in memory. Persisted transfer and placement ownership still
  needs independent revalidation after restart. Scan health, library counts,
  and whole-pair reconciliation retain the existing failure signal. The scanner
  and placement traces carry bounded reasons and correlations. A rejection
  precedes dispatch and does not count as a copy attempt.

## Consumer audit

| Consumer | Evidence required |
| --- | --- |
| Inventory, summaries and reconciliation | Count a complete pair only after both inventory and its publication settle. Keep last observations behind the unknown overlay. Update readable rows through source adoption. |
| Manual Queue | Directory Queue requires a current whole-root proof or the existing direct Stage and Final absence check. File Queue checks its selected path before preflight and at transport handoff. Rescan acknowledgements still need the exact generation. |
| Auto-Queue | Consider only the selected covered root, preserving stop, lifecycle and exclusion checks. Apply the same preflight at execution. |
| Active progress and fast retirement | Active reads can report progress. A missing job needs a fresh complete poll and verified local identity and coverage for the selected dispatch before retirement. |
| Child placement | Check both sides for the canonical leaf on every dispatch. A folder with unknown descendants cannot reserve all of its children. The copy worker still verifies source identity, anchored parents, ownership and no replacement. An explicit retired child needs its own independent proof and cannot override a known denial. |
| Folder completion and retry | Require the full affected subtree and current source. A held retry, collision claim or batch that depends on a complete census cannot use a partial token. Existing root verification remains available for an independently proved folder. |
| Resume and restart | Saved folder requests can use their current exact root. A pair-wide startup pass enumerates unowned staging and reconciles missing intents, so it still requires complete authority. |
| Delete and automatic purge | Check the selected file or entire directory before starting a worker. Retain the native ownership, collision, active transfer and target checks. Metadata repair also requires the independent complete scan used to prove an absent failed move. |
| History, aggregate publication and diagnostic counts | Keep pair-level gates for negative conclusions across an unbounded set of roots, cache settlement, and whole-pair reporting. A fresh row cannot prove that an omitted root or marker should be retired. |
