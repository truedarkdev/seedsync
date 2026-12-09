# SeedSync performance lab

This lab is a tracked, synthetic-only Docker harness for reproducing scan and
model-update cost. It creates six enabled path pairs with 32,000 tiny files
per pair on each side. Shared branches produce about 214,974 expected merged
model-tree nodes. The fixture is stored in retained Docker named volumes and
is marked with a topology fingerprint; changing the requested topology on a
retained volume fails instead of regenerating it.

Set `PERF_PROFILE=mixed` for the split profile: pair 01 is a small ordinary
active pair with `auto_queue=false` and a deterministic remote-only
`remote-only-target.bin` at the pair root; pair 02 is a
200,000-files-per-side high-cardinality-idle pair. `PERF_HIGH_CARD_ENABLED=off`
disables only that pair in seeded config for an A/B run while retaining the
same filesystem and `fixture_fingerprint`; roles, counts, enabled state, and
the separate `config_fingerprint` are recorded in the manifest and
`path_pairs.json`. The default profile and six-pair behavior are unchanged.
The mixed profile seeds each LFTP transfer stream with the synthetic-only
64,000-byte/s limit so Queue/Stop progress remains observable even when the
configured parallel streams multiply aggregate throughput. Uniform keeps the
historical `rate_limit = 0`; the configured per-stream value is recorded in
`settings.cfg`, `path_pairs.json`, `run-manifest.json`, and fixture evidence.
Manifest topology records physical fixture expectations separately from
`enabled_expected_merged_model_tree_nodes` and
`enabled_expected_model_tree_file_count`; the former gates the >=200k fixture
requirement while the latter drives the enabled experiment's model target.

Set `PERF_PROFILE=cadence` for the active-download progress-cadence fixture.
It always creates six enabled Path Pairs: `path-pair-01` is the only
`ordinary-active` pair, has AutoQueue disabled, and exposes one neutral,
remote-only `remote-workload` directory at the `active-01` root. The target
descriptor records `kind=directory`, 1,199 real-byte files, 21 directories, maximum relative depth 3,
and a logical aggregate of 1,381,318,918,144 bytes
(about 1.381319 TB decimal). One thousand one 1,316 MiB files carry nearly all
of the bytes and most of the file count; the remaining 198 files are 64 KiB
each. The target uses
`storage_mode=real-bytes-hardlink-deduplicated`: each size band has one real
deterministic template and the other same-size paths are hardlinks, so logical
SFTP/LFTP bytes remain distinct while target storage is bounded to 1,379,991,552
bytes. At the synthetic 64,000-byte/s per-stream limit, the first four large
children remain active for about 6 hours across four MIRROR streams.
The full logical directory intentionally runs longer; the browser lane stops
after its visible `.size_info` forward-cadence evidence threshold rather than
waiting for full completion. Validation fails closed if the target does not expose the declared
cardinality, storage mode, or depth. The other five `sample-*` pairs are small
unrelated isolation roots.
Cadence config fixes MIRROR parallel files at 4, one connection per root or
directory file, and four total connections; mixed and uniform retain their
existing 4/4/16 connection settings.

The cadence seed has no staging artifact or file-only resume identity. The
remote-only directory is absent from the local fixture volume before Queue, so
Queue itself creates the active MIRROR state used for cadence measurement.
Generated local pair roots are owned by the legacy app UID:GID 99:100 with
mode 775, while remote pair roots use 1000:1000; this lets strict startup
preflight create each pair's `incomplete` and `complete` runtime directories.
The capture gate remains 200,000 merged nodes for uniform/mixed; cadence records
and uses a fixed 2,000-node floor because its intentionally small topology is
about 3,800 merged nodes.

The lab must be given the exact app image under test:

~~~sh
export PERF_IMAGE=seedsync:local
export PERF_PROFILE=mixed
export PERF_RUN_ID=baseline-$(date -u +%Y%m%dt%H%M%Sz)
export PERF_PROJECT=seedsync-perf-$PERF_RUN_ID
export PERF_DISPOSABLE=on
src/docker/test/performance/lab.sh prepare
src/docker/test/performance/lab.sh start
src/docker/test/performance/lab.sh status
src/docker/test/performance/lab.sh measure baseline
src/docker/test/performance/lab.sh stop
src/docker/test/performance/lab.sh dispose
~~~

Use a fresh project for an explicitly disposable single-use run. After exporting
any evidence needed from the stopped fixture, the Manager or an assigned local
fixture owner with the exact grant can run `dispose` on the local Docker context.
It inspects and rechecks the exact fixture plan before removal. To review or pin
targets separately, run `disposal-plan` and pass its digest to `dispose <digest>`.
Keep the project stopped between planning and execution. A change to the
inventory or run evidence requires a fresh plan. Execution retains the host
evidence and adds a receipt in the run artifact directory. `stop` alone retains
a project with an identified reuse need.

Disposable runs use the four lab services, three locally managed named volumes,
and the owned default network. An override may change local port or IPAM settings
and provide read-only seed inputs to fixture setup. The effective configuration
must keep the app loopback-only, preserve the app and remote mount sets, and keep
the configured images, remote build recipe, and Compose-generated resource names.
The default project, external networks, and older resources without the matching
run labels stay outside this route.

Worker self-check (implementation lane): run the focused
`src/docker/test/performance/tests/test_performance_lab.py` pytest file and
`git diff --check`. Verifier/final validation (acceptance lane) must run the
Docker-served app and Playwright against the exact image; worker self-checks
are not final verification.

For the cadence directory browser timeline, use a fresh unique `PERF_PROJECT`
for each browser run; the probe refuses a default/reused project and records a
one-run marker. Use the same `PERF_PROFILE=mixed` or `PERF_PROFILE=cadence` setting through `prepare`,
`start`, and `browser`. Set the
API key only in the environment and run the lab command below. The probe discovers the
`ordinary-active` pair and its `remote_only_targets` from the current manifest;
it does not contain fixture names or credentials.

~~~sh
export PERF_API_TOKEN=the-local-lab-key
export PERF_PROJECT=seedsync-performance-browser-unique  # choose a new value per browser run
export PERF_PROFILE=mixed
# Mixed keeps the legacy destructive Delete Local/requeue flow; set this only
# after the lab prints and you approve the synthetic target set.
export PERF_BROWSER_DESTRUCTIVE_APPROVED=on
src/docker/test/performance/lab.sh prepare
src/docker/test/performance/lab.sh start
export PERF_PLAYWRIGHT_MODULE=playwright       # optional module name
export PERF_NODE_PATH=/path/to/node_modules    # optional NODE_PATH
src/docker/test/performance/lab.sh browser candidate
~~~

For `PERF_PROFILE=cadence`, the directory target must be fresh remote-only and
queueable before `Queue`; stale, stopped, or locally materialized targets fail
closed. It clicks `Queue`, samples active progress, clicks `Stop`, and retains
the synthetic directory partial after Stop. Cleanup is stop-only and must prove the final
state is stopped and quiescent; it performs no `Delete Local` operation. The
retained volume can be inspected separately, but filesystem retention is not a
cleanup assertion. Do not rerun this directory lane against the same
project/volume. Legacy file targets (the committed mixed descriptor) keep the
existing reusable normalization, explicit `PERF_BROWSER_DESTRUCTIVE_APPROVED=on`
approval, `Queue` → active → `Stop` → `Delete Local` → requeue sequence, and
local-absent cleanup; their rerun behavior is unchanged.

After the cadence target observer attaches, the browser probe polls the
authenticated `/server/model/v1/summary` endpoint for the exact target Path
Pair until both `reconciled_local` and `reconciled_remote` are true. The
bounded readiness observations are retained in the browser artifact; `Queue`
is not attempted when the summary is unavailable or the target pair does not
reconcile in time. Every action checks its HTTP response before waiting for a
rendered state, so a rejected `Queue` is reported immediately and cannot enter
the measured latency or consume the state-wait timeout. Queue measurement
starts only after its accepted 2xx response. A rejected Queue that leaves the
fresh remote-only target unchanged is recorded as a quiescent cleanup no-op;
an accepted Queue retains the Stop cleanup obligation even if later progress
or rendering evidence fails.

The artifact is `tmp/pytest/performance-lab/<run-id>/candidate/browser-timeline.json`.
`PERF_NODE_BINARY` (default `node`) and `PERF_BROWSER_TIMEOUT_MS` (5,000 to
300,000 ms) are configurable. The probe uses the remembered-browser API-key
flow and never clicks the first-run claim. On failure it writes a generic
`browser-failure.png` beside the JSON artifact; screenshots are not retained
for passing runs.

Worker self-check (implementation lane; not verification):

~~~sh
node src/docker/test/performance/browser_probe.js --self-test
pytest -q src/docker/test/performance/tests/test_performance_lab.py \
  --junitxml=tmp/pytest/performance-diagnostics-instrumentation/worker-browser-harness/lab.xml
python -m py_compile src/docker/test/performance/seed_config.py
node --check src/docker/test/performance/browser_probe.js
git diff --check
~~~

Verifier/final validation (acceptance lane) must run `lab.sh browser <label>`
against the live Docker-served app with Playwright. The JSON reports relative
EventSource receive events, raw target transferred-byte records, rendered
target-row DOM mutations/cadence, raw transferred-byte samples, visible
`.size_info` changes, and bounded browser-main-thread heartbeat responsiveness
during the active transfer. EventSource apply
timestamps and bounded receive-to-apply/apply-to-DOM/
receive-to-DOM correlations,
per-action click-to-response and click-to-rendered-state timings, browser
errors, identities, thresholds, and pass/fail. Worker self-checks do not count
as verifier/final validation.

The browser experience limits keep ordinary interactions tight: Queue and Stop
must render within 250 ms; target DOM receive-to-render remains at 200 ms
p95 / 500 ms max; and visible `.size_info` progress requires at least 20 genuine
forward gaps (21 genuine forward-progress samples), with p50 <=150 ms, p95 <=200 ms, and max
<=1000 ms. The primary forward-cadence acceptance source is the rendered
`.size_info` value: it requires at least 20 genuine visible forward gaps (21
samples). Equal/status-only mutations and terminal/reset intervals are ignored.
Raw `transferred_size` samples from scoped model payloads remain an independent
backend cadence/monotonicity diagnostic and guard; rendered integer percent is
reported as a secondary visible diagnostic because it is intentionally coarse
for this aggregate directory.

`PERF_DIAGNOSTICS_MODE=on|off` controls the seeded performance diagnostics
recorder (default `on`) and is recorded in run/config evidence. For a same-image
diagnostics A/B, keep the retained fixture and image unchanged, run one label
with `PERF_DIAGNOSTICS_MODE=on PERF_BREADCRUMB_MODE=on`, then stop/reseed the
config and run the paired label with both modes `off`. The browser timeline
requires diagnostics on; use `measure` for the overhead A/B and reserve browser
actions for the diagnostics-enabled acceptance run.
The comparison records a one-way digest of Docker's immutable image ID and
fails unless both measurements use that same image identity as well as the
same fixture fingerprint; matching a mutable image tag alone is insufficient.
When diagnostics are off, `measure` uses the authenticated
`/server/model/v1/summary` endpoint for compact root cardinality and stable
model-version readiness. Both modes retain sanitized Docker CPU/memory point
samples for secondary distribution evidence, but the acceptance average comes
from sanitized target/end cgroup `cpu.stat` `usage_usec` counters for the `app`
and `remote-helper` containers. Off-mode readiness requires the expected root count and
model version to remain stable for two successful summaries plus three
consecutive app-container CPU samples at or below the hard `1.0%` gate; a
cardinality or version change resets that boundary. The readiness condition,
zero-based successful-summary target index, and required observation duration
are retained in the timing artifacts. The off-mode summary keeps the same
150-second post-target observation and timing/resource schema, but deliberately
has no stage attribution; diagnostics-on retains the full stage windows and
breadcrumb evidence.
Acceptance requires exactly one valid target/end cgroup boundary for both app
and remote helper, monotonic counters, matching phase timestamps, capture lag
no greater than five seconds, a complete 150-second observed interval, and an
unchanged healthy model at the end. Missing, duplicate, malformed, wrong-schema,
or inconsistent evidence fails closed.
The acceptance gate is the unrounded settled app-container CPU average, with an effective
default threshold of `1.0` percent of one core; the peak remains secondary
evidence. The threshold is recorded in each metrics summary and may be changed
for a worker check with `PERF_SETTLED_IDLE_CPU_PERCENT`, but final acceptance
must use the default.

By default, Compose creates an isolated project-scoped bridge network for the
lab. On a host whose Docker bridge address pools are exhausted, set
`PERF_EXTERNAL_NETWORK` to an existing test-only bridge network. The lab then
attaches its uniquely named containers to that network instead of creating a
new one; it never removes or modifies the external network. Also set
`PERF_REMOTE_ADDRESS` to that run's exact remote container name when the
external network can contain other Compose projects; this prevents the generic
`remote` service alias from resolving another retained fixture.

For an isolated local diagnostic topology, `PERF_COMPOSE_OVERRIDE` may name one
additional Compose file. The lab applies it after the base and optional external
network files for every command, including `prepare`, `start`, `status`, and
`stop`. Keep overrides scoped to a fresh `PERF_PROJECT`; the lab does not
validate that an override preserves fixture mounts or service ownership.

Run the candidate against the same retained fixture with a different run ID:

~~~sh
export PERF_RUN_ID=candidate-$(date -u +%Y%m%dt%H%M%Sz)
src/docker/test/performance/lab.sh start
src/docker/test/performance/lab.sh measure candidate
src/docker/test/performance/lab.sh stop
~~~

PERF_BREADCRUMB_MODE=on is the default and uses the bounded 128-entry
recorder. To perform the otherwise-identical breadcrumb A/B, stop the app,
set PERF_BREADCRUMB_MODE=off, run prepare (the fixture marker prevents
topology changes), then start and measure another run. The metric summary and
comparison include breadcrumb mode, retention, entry count, diagnostics stage
windows, process/cgroup CPU and memory, and Docker process/container/image
records.

Remote transport timing includes SSH setup, capability probing, helper
installation, and scan reads. Remote stages can overlap or nest while those
operations run, so their percentages are attribution signals and must not be
added as if they were disjoint shares of elapsed time.

`PERF_MOVE_FAILURE_MODE=stale` is the production-shaped default and seeds one
durable retry marker. Use `PERF_MOVE_FAILURE_MODE=none` only for the paired
trigger-isolation run against the same retained fixture; the run manifest
records which mode was used.

Each run is retained under
tmp/pytest/performance-lab/<run-id>/. The baseline summary rejects a
fixture unless the expected merged cardinality is present, the model file
count is within 15% of target, several consecutive samples are materially
busy, CPU is attributed to a fixed scanner/model-update stage, no duration
spans were dropped, and breadcrumb mode is recorded. It separately reports
cold start/full-scan timing and post-scan settled-idle windows, so a quiet
post-scan process is not confused with persistent lifecycle churn. The default
waits for six real diagnostics samples (about 30 seconds) after reaching the
model target before judging steady idle against the one-core CPU target. When a
target sequence is available, a baseline also needs a consecutive high-CPU,
fixed-stage post-target window to count as a persistent saturation result;
ordinary expensive scans followed by quiet idle are recorded but rejected.

The target boundary requires both the expected full model cardinality and a
complete diagnostics window with zero model builds, so a long startup build
cannot open the idle window while catch-up builds remain queued. The default
post-target observation lasts 150 seconds as well as at least six diagnostics
samples. This deliberately crosses the mirrored 120-second remote refresh
boundary; a short quiet gap before the next scan cannot satisfy the idle CPU
contract. `diagnostics-at-target.json` preserves the exact counter
baseline for refresh-delta analysis. `PERF_POST_TARGET_OBSERVATION_SECONDS`
may be shortened only for diagnostic worker self-checks, never final
performance acceptance.

Before the target, the observation loop requests only the latest retained
diagnostics sample (or the compact model summary when diagnostics are off).
After the target, both modes use the same resource-only loop: they sample
external Docker stats without serializing application model state. One final
model/diagnostics read proves the end state before the end cgroup counters are
captured; an invalid or changed end state resets the complete target window.
The full retained diagnostics history and breadcrumb snapshot are fetched only
after the timed window, so evidence collection does not become the recurring
idle load being measured.

After the final diagnostics window and final container resource snapshot,
`measure` requests the admin ownership census once and writes the sanitized
`ownership-final.json` artifact. The retained file contains only its fixed
numeric owner schema. Detailed totals are globally deduplicated; structural
file-graph totals are independently deduplicated per owner and can overlap
between the live, local, and remote roots. Both traversal kinds expose their
own truncation state. Request, schema, or validation failures produce an
explicit `capture_status` of `unavailable` without retaining the raw response.

The local fixture uses Linux Docker volumes and does not reproduce Unraid's
btrfs/FUSE mount mix. Run metadata records this limitation. Use the harness
only with local synthetic data. `stop` retains the fixture for reuse.
