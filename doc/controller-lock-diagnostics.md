# Reading controller lock delays

Use the authenticated admin GET at `/server/admin/performance-diagnostics/v1`
with performance diagnostics enabled. Read `controller_locks` and
`peer_placement.native_polls` from the same response. The live view is
bounded and local to the process. Save it before reset or replacement.

1. For a stalled controller inspect `waits` for `result=waiting` and a
   non-null `writer_turn_ns`. Check the waiter site, elapsed `wait_us`,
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

Each generation retains up to 64 turns, 64 writer contentions and 64 other
contentions. Sampling probes cannot evict a writer wait. An unfinished wait
has a null end. A null duration means a missing or reversed boundary, an
unfinished attempt, or timing before `covered_from_ns`. Check `last_gap_ns`
for disabled or busy collection and compare the oldest retained turn and
event sequences. Missing poll rows, a missing section and `snapshot_failed`
leave attribution unknown. An empty wait list alone proves nothing about
the time before capture. The watcher's independent overdue logging remains
active with performance sampling off.

## Coverage

| Shared boundary | Evidence and limits |
| --- | --- |
| Controller work state, model, command flow, persistence state and turn admission | Monitored holds and contention. A rejected concurrent turn or other probe contributes zero blocking time. |
| Live model listener registry and download snapshot commit | Monitored as `model_listeners`. Detached builder models retain private locks. Listener callbacks run outside this registry lock. |
| Status worker start fence and shutdown, scanner admission and publication, filesystem gates | Separate worker or scanner ownership. Inspect native worker and scan clocks. These ordinary locks have no individual wait records here. |
| Pair reservations, download starts, path refresh, move and collision ownership, transfer settings, queue and cleanup | Ordinary short locks and logical reservations can defer work. No per-lock timing in this view. |
| Model query registrations, lazy child guards, scoped and summary web listeners, SSE and downstream consumers | Reader and delivery synchronization, including callbacks invoked by the writer, remains outside this measurement. Check model versions and consumer timing. |

A zero means no measured blocking in that covered interval on the monitored
writer locks. It cannot rule out other serial work, asynchronous dependencies,
or waits on the uncovered locks above.
