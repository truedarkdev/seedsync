# Reading controller lock delays

Use the authenticated admin GET at `/server/admin/performance-diagnostics/v1`
with performance diagnostics enabled. Read `controller_locks` and
`peer_placement.native_polls` from the same response. The live view is
bounded and local to the process. Save it before reset or replacement.

1. For a stall, match `active_wait_sequences` to `waits[].sequence`.
   Inspect `role` for a waiting `writer`, `status_worker` or `other` caller.
   Check the waiter site, elapsed `wait_us`,
   initial owner site and thread, and the current `holds` entry for that
   lock. Owner handoff can occur during one acquisition. Use the existing
   contention log and the one-second hold alarm for the owner's code
   location. The lock snapshot reads no protected state. Preliminary runtime
   counters probe their locks without waiting.
2. For a completed native poll match `progress.accepted_ns` exactly to
   `native_polls.accepted_ns` in the same process and generation. Check
   adoption, health and completeness there. Use its opaque poll correlation
   with the progress breadcrumbs for publication and affected-root evidence
   when available. A poll can cover several roots. A missing join leaves
   the individual root unknown.
3. Compare `ready_to_harvest_us` (future callback to harvest) with
   `ready_to_harvest_wait_us`. The latter sums only the portions of actual
   controller writer acquisitions inside that interval, including a previous
   turn still running after the result became ready. Compare the writer
   waits after acceptance (`accepted_to_direct_wait_us`) and inside the
   direct counter attempt (`direct_wait_us` of `direct_us`). An attempt
   can reject or skip a counter. Confirm the actual model change and browser
   delivery separately.
4. Match each stage's `*_wait_sequences` directly to `waits[].sequence`
   for the contributing locks and owners. An empty list means no positive
   overlap and null means unknown. For an individual contribution intersect
   its `start_ns` and `end_ns` with the interval in question. These decimal
   strings are process monotonic timestamps. Durations truncate to whole
   microseconds. The blocking call includes scheduler wake latency.
   Initial owner hold time, logging before the blocking call, nonblocking
   probes, and simultaneous waits outside the writer are separate evidence.
   A long handoff with short writer waits still calls for examining the
   mandatory turn, rendering, command dispatch, CPU pressure or other work.

## Reading a late update

| Field on the progress row | Interpretation |
| --- | --- |
| `worker_dispatch_us` | Native submission to worker entry. Serial executor backlog and scheduling can both contribute. This interval precedes the measured worker mutex. |
| `worker_fence_wait_us` of `worker_fence_us` | Blocking on the status worker start fence. Match `worker_fence_wait_sequences` to the wait rows and check their native `submitted_ns`. Closing the executor also takes this fence. |
| `ready_to_harvest_wait_us` | Time the controller writer actually spent in contended acquisitions after the result was ready and before harvest. |
| `handoff_other_waits` and `handoff_probes` | Overlapping waits by other callers and failed nonblocking probes during the same handoff. Neither count is writer blocking time. |
| `handoff_unattributed_us` | The remaining handoff time. Check mandatory work, rendering, scheduling and unmeasured waits. Zero measured writer wait leaves the whole interval unattributed. |

A null field means unknown. Coverage for worker and bystander samples starts
at `worker_covered_from_ns` and `other_covered_from_ns` respectively.
An active worker may already have a wait row before it has an accepted
result. An unmatched request must remain separate from the latest poll.

Each generation retains up to 64 turns, 64 render publication attempts,
64 writer or native status contentions and 64 other contentions.
Sampling probes cannot evict a writer wait. An unfinished wait
has a null end. A null duration means a missing or reversed boundary, an
unfinished attempt, or timing before `covered_from_ns`. Check `last_gap_ns`
for disabled or busy collection and compare the oldest retained turn and
event sequences. Missing poll rows, a missing section and `snapshot_failed`
leave attribution unknown. An empty wait list alone proves nothing about
the time before capture. The watcher's independent overdue logging remains
active with performance sampling off.

## Updates during a private render

A controller can publish counters while a model build is still running.
Look in `controller_locks.render_publications` even if `progress` has no new
accepted poll. Each attempt to publish counters has its own `sequence` and
`turn_ns`. Check `duration_us`, `render_wait_us` and `render_wait_sequences`
for the model call itself. `ready_to_render_wait_us` covers the portion of
writer waits between the native completion callback and this attempt.
It is unknown if either native stamp is missing or the order is invalid.
Each attempt also carries the worker dispatch and start-fence fields,
including requests that never appear in the ordinary accepted poll list.
Intervals can overlap a later harvest or retry. Do not add them together.

Match `submitted_ns` to `peer_placement.render_previews` in the same process
and generation. A request can be revisited. Require a unique matching
preview whose observation interval encloses the attempt before attributing
its outcome. A running attempt can already show a waiting writer in
`waits`, with durations finalized only when it returns or is interrupted.
A returned call can reject counters or leave them unchanged. Neither the
attempt nor the preview is a receipt of ordinary status adoption.

For `sse_scoped` or `sse_summary` waits, inspect the callback site and
`initial_owner` on the wait itself. The live model can already have committed
a revision while the writer waits to notify a stream. The wait establishes
delay to synchronous notification and subsequent work. Check consumer
evidence separately for actual browser delivery. These are classes of
per-stream mutexes. No stream identity, pair or subscriber is retained.
The fixed `holds` map covers the twelve permanent locks only.
Likewise, `scanner_admission_remote`, `scanner_admission_local`,
`scanner_admission_active` and `scanner_admission_unknown` waits carry
their own initial owner. A scanner can hold admission while starting
a worker. Check the wait site to distinguish a blocking fingerprint
update from a failed nonblocking proof check.

## A delayed stream read

Match `delivery_wait_sequences` to `waits[].sequence`. An ID also in
`active_wait_sequences` is still waiting. These are server-side reads and
cleanup operations. They retain `role=other` so they never count as a
controller writer wait. Compare `delivery_phase` with the lock and site.

| Phase | Meaning |
| --- | --- |
| `scoped_register`, `summary_register` | Initial subscription. The fixed `model_subscriptions` mutex protects registration receipts. Ordinary detached page reads bypass it. |
| `scoped_dequeue`, `summary_dequeue`, `scoped_summary_request` | Reading coalesced notifications under an individual stream mutex. The same lock can block the writer in the opposite direction. |
| `scoped_close`, `summary_close` | Listener cleanup. A slow close does not establish a delayed update. |

A null phase means no recognized stream operation. The sequence list
indexes retained blocking waits only, excluding probes. These records
share the 64-entry other-caller history and can age out even while waiting.
A dynamic stream mutex has no permanent watchdog registration. Inspect the
waiter's and initial owner's overdue fields in a live sample. Registration
holds also use the controller watchdog. A dequeue can find no pending
event. No stream or payload identity is retained. The records cannot
prove which browser received an event or when it drew the update.

## Coverage

| Shared boundary | Evidence and limits |
| --- | --- |
| Controller work state, model, command flow, persistence state and turn admission | Monitored holds and contention. A rejected concurrent turn or other probe contributes zero blocking time. |
| Live model listener registry and download snapshot commit | Monitored as `model_listeners`. Detached builder models retain private locks. Listener callbacks run outside this registry lock. |
| Scoped and summary SSE listeners | Writer and stream reader waits on the per-stream callback mutex are measured separately from the registry. A callback for another scope can return without touching this lock. |
| Command queue, transfer settings, path refresh, move reservations | The command drain and configuration turn can block before the model update. The queue conditions share one mutex. Time asleep on a condition and the lifetime of a logical reservation are separate from lock ownership. |
| Native status worker start fence | A submitted status request is linked by its submission stamp. Other commands, probes and shutdown do not acquire a status identity. |
| Pair relocation reservations, download start registration, scan schedule and result queues, collision ownership, private frame capture and cleanup | Separate control paths. This view cannot measure waits on these mutexes. |
| Lazy child guards, stream shutdown registry, event internals and downstream consumers | Waiting for a notification, network writes and browser work remain outside this measurement. Check model versions and consumer timing. |

A zero means no measured blocking in that covered interval on the monitored
writer locks. It cannot rule out other serial work, asynchronous dependencies,
or waits on the uncovered locks above.
