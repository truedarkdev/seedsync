# Controller Rework finish checklist

This is the remaining work from local `controller-rework` at `ff786ffde`.
The finish line is **12 of 12 accepted**. Start this checklist at 0 of 12.
Earlier work is already in the baseline. The former 60% and 70% estimates
are retired. The count measures accepted outcomes, without predicting hours.

## How to run it

- The Manager owns this list. Two workers take the first independent open
  items, initially R01 and R02. One owner edits each boundary. The Manager
  reviews the actual diff, integrates locally and owns the shared verification.
- Mark a box only on the integrated branch. Put the accepted commit, test or
  receipt reference and result directly beneath it. Record the current owner,
  blocker and next action in Tasklist under `controller-rebuild`.
- Report accepted count, items in progress and next item. No partial credit
  for commits, line reductions, branch-only work, builds or test volume.
  Reopen a box if its check regresses. Keep the denominator fixed.
- For R01–R09, name the state and decisions that left the old owner, the
  narrow input and result, and the duplicated logic removed. Exercise each
  owner without a Controller, then test the real caller and a failure case.
  Forwarding wrappers, mixins, a generic context or a second giant coordinator
  do not qualify. Keep unrelated file and pair state independent.
- Use focused checks per change. Share the broad run across the combined
  candidate. Rerun affected checks after a correction. Review progress at
  least every two hours and redirect work that has no tested result.
- Fix defects that invalidate a box within that box. Track optional cleanup,
  extra instrumentation and unrelated stable fixes separately. Only an
  explicit maintainer scope change can add work to this checklist.

## Phase 1 — Split the update loop

- [x] R01 **Publish model differences.** A publication owner applies an
  ordered diff and owns completion, removal and callback ordering. Remove
  the per-diff decision loop from the updater. Verify that a stale candidate
  cannot change the current model or notify twice.
  Accepted in `b5975d17f`. ModelDiffPublisher checks the live subject before
  writing. ModelDiffCompletion runs effects after notification. The focused
  run passed 603 tests and 267 subtests. All seven final publication contract
  tests passed, including replacement during preparation and duplicate replay.
- [x] R02 **Own local scan sources.** One store controls root selection,
  replacement, invalidation and proof expiry. Replaying a captured map after
  deletion or a newer scan cannot restore the old root or its Queue proof.
  A same-name peer retains its valid evidence.
  Accepted in `75bed7019`. LocalScanSources owns roots and directory proofs
  together. One adoption result replaces separate map and proof updates. A
  confirmed deletion fences replay from the first captured map through a newer
  empty scan. All 22 integrated checks and two subtests passed.
- [x] R03 **Reconcile scan results.** One intake path turns active, local and
  remote generations into scoped accepted changes and unknown scopes.
  Remove scanner draining and pair reconciliation policy from the update
  method. Failed, partial and late scans cannot retire valid peer state.
  Accepted in `5faee1bef`. ScannerDrain and ReconciliationIntake turn
  session-bound observations into pair changes and unknown scopes. The updater
  consumes one plan, including deferred rendering. Controller, scan and updater
  checks passed 1,469 tests and 625 subtests with one permission skip.
- [x] R04 **Publish transfer progress.** One owner chooses between fresh
  transport rows, cached evidence, active deltas and full rebuilds. Remove
  competing overlay and progress-floor decisions from the update method.
  Verify monotonic progress within an attempt, replacement jobs, Stop and
  rejection of late counters.
  Accepted in `75b591b47`. ProgressPublication owns each poll's job identities,
  cached lease, counters and replacement choice. Direct, delta and structural
  updates share the same progress rules. The controller and model run passed
  1,509 tests and 646 subtests with one permission skip. All 41 final folder
  and owner checks passed, including late counters, replacement and Stop.
- [x] R05 **Settle completion and placement.** Route folder and leaf outcomes
  through the existing completion and placement owners. Remove duplicate
  move, retry and marker decisions from the update method. Exercise a stale
  scanner receipt, a partial download, a stopped sibling, a failed move and
  recovery with exact Stage and Final contents.
  Accepted in `7c2120f3e`. PlacementCycle orders admission and quiet retries.
  CompletionHistory reconciles five marker sets together. ChildReconciliation
  rechecks each leaf without pruning retries on discovery failure. The controller,
  updater and placement run passed 1,655 tests and 625 subtests with one permission
  skip, including partial Stage, failed copy, Stop, stale proof and Final recovery.
- [x] R06 **Reduce the update loop to orchestration.** After R01–R05, one
  update selects the phases, passes typed results and publishes once. No
  nested business-policy functions or direct filesystem work. The update
  entry point is at most 150 lines and its module at most 2,500. Exercise
  both the incremental and full-rebuild routes through the normal entry.
  Accepted in 45f88ec81. Scan, transfer and source evidence now select
  one route. Candidate owners settle moves, apply the diff and retain only
  exact invalidations. The module has 2,244 lines and the entry has 54.
  Controller and updater checks passed 1,523 tests and 691 subtests with
  one permission skip. Final cleanup passed 60 tests and 9 subtests.

## Phase 2 — Leave coordination at the application boundary

R07 and R09 can proceed alongside Phase 1 when their inputs are settled.

- [x] R07 **Finish command ownership.** Command admission, Queue, Stop,
  Delete Local, Remove Remote and Retry Move owners handle their own
  acceptance, cancellation and terminal replies. Controller routes commands.
  Verify duplicate Queue sends once, Stop wins against stale work, refused
  operations preserve files and each caller gets exactly one terminal reply.
  Accepted at a965c8df8. Queue admission uses separate readiness, issue,
  startup, status and reply owners. Stop, Delete and Retry Move own their
  execution. Tests cover duplicate sends, stale Stop, rollback, refusals,
  callback failure and mounted staged-folder Queue during a status poll.
- [x] R08 **Finish Controller.** After R07, give runtime owners responsibility
  for path-pair activation and rollback, worker start and shutdown, and
  draining pending operations. Controller wires services, schedules work
  and exposes entry points. Verify failed refresh restores the previous
  mapping and shutdown settles outstanding work. Cap the module at 3,500
  lines and the Controller class at 150 directly declared methods.
  Accepted in c0ede28a7, 1bd8e75e1 and 10f4e1774. PathPairActivation,
  RuntimeTurn and RuntimeShutdown own activation, execution and draining.
  StageExecution, PlacementAuthority, NativeRecovery and CopyRecoveryExecution
  own placement. Controller has 2,279 lines and 142 methods. The final focused
  run passed 58 checks and 10 subtests including failed refresh and shutdown.
- [x] R09 **Finish ModelBuilder.** After R02, separate source selection,
  child rendering and root state policy. A full rebuild and a scoped rebuild
  produce the same selected rows without changing peers. Test diagnostics
  off, enabled and failing. Cap the build entry point at 150 lines and the
  module at 3,500.
  Accepted in 7106b257a. Source owners select roots from scan and transfer
  evidence. Independent root and child renderers produce rows, with a single
  Final leaf proof. Builder and scan checks passed 540 tests and 196 subtests
  including scoped invalidation, peer identity and diagnostics. The module
  has 3,481 lines and the entry point has 92.

The size limits are guardrails against leaving a monolith. Measure physical
lines with Python `splitlines()`, method spans from `def` through the final
statement using Python AST line numbers, and methods directly in the class
body including properties. Apply the same limits to renamed replacements.
There is no total project line reduction quota.

| Baseline at ff786ffde | Module lines | Entry or class |
| --- | ---: | --- |
| Controller | 7,603 | 407 methods |
| ModelUpdater | 8,161 | 4,317 lines in the update method |
| ModelBuilder | 6,812 | 346 lines in the build method |

## Phase 3 — Verify and deliver

- [x] R10 **Prove isolation.** After R01–R09, hold a copy, scanner read and
  remote request in turn. Use the candidate reconciled with local master.
  For each, demonstrate a normal Queue action and
  observable progress on a disjoint same-pair file and a different-pair
  file before release. Conflicting paths stay fenced. Verify contention
  logging, an error during a hold over one second and prompt retryable
  refusal where an operation cannot proceed.
  Accepted on 9dd81f54d with master through 06cb66632. Four mounted cases
  passed. The same-pair and cross-pair peers both advanced on disk and in
  authenticated model reads during every hold. The contended operation
  returned 503 in 192 ms and the overdue error arrived before release.
- [x] R11 **Qualify the integrated candidate.** Record the candidate
  tree used for R10 and run the full suite and mounted transfer checks. Resolve failures
  and account for skips. Upgrade during two normal browser folder downloads.
  Verify automatic resume, hashes, retained files, empty completed staging,
  correct terminal status and no false Stop or lost progress. Report mean
  update interval, worst gap and restart gap separately. Investigate stalls
  over a second. Treat 100 ms as an aspiration.
  Accepted on 9dd81f54d, tree 673b1d61a. The full run passed 6,596 tests
  and 1,585 subtests. Of 254 skips, 128 are in the multi-path and final
  Retry groups exercised separately. The rest concern optional controller
  and transport fixtures, platform or permissions. Separate mounted runs
  passed 646 placement cases and all 71 multi-path cases with the test
  fixes in 97506e5bf. Both browser downloads resumed with matching hashes,
  preserved files, empty staging and no observed false Stop. Mean intervals
  were 329 and 403 ms, worst 817 and 883 ms. Restart gaps of 14.9 and 10.0 s
  included startup checks. One rounded counter corrected downward on
  reconnect without loss of staged data.
- [x] R12 **Deliver and stop.** Integrate the qualified tree into local
  master, verify the delivered source and browser assets and install the
  accepted build through the existing service update route. Confirm service
  health against the pre-update baseline, normal folder Queue through
  completion and unchanged unrelated services. Preserve evidence, retire
  disposable resources and close the task. No Git remote publication.
  Accepted on local master at 227222489, tree f899bd967. The normal
  folder Queue exposed two defects. Pending transfers now trigger fresh
  observations and Local scans (17d2fe767). An untouched file can retry
  after intermediate destination directories change identity (227222489).
  The mounted recovery run passed 312 tests and 66 subtests. Two local
  browser transfers resumed across replacement with matching hashes,
  preserved files, empty staging and no observed false Stop. Mean updates
  were 331 and 409 ms, worst 849 and 802 ms, excluding restart gaps of
  9.0 and 11.8 s. A rounded reconnect correction did not lose staged data.
  The installed build matched 335 backend files and 76 browser assets.
  Service configuration and unrelated containers were unchanged. Scan
  health matched baseline, including one previously stale Local scope.
  The live folder completed across updates without a second Queue or
  manual move. All four additions matched source hashes, prior files were
  unchanged and staging had no files. The first terminal browser check
  timed out. A fresh check confirmed stable Downloaded at 100%. This was
  not an uninterrupted live run. Large-folder lock holds and publication
  delay remain separate follow-up work.

At 12 of 12, end this rework. New feature requests and optional improvements
belong to separately prioritized tasks.
