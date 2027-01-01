# Usage

## Recommended Setup

To keep seeding, leave **Delete remote files after download** off when SeedSync watches your original files. If you want SeedSync to clear finished items from a separate inbox, use hard links as described below.

### How it works

1. Configure your torrent client (qBittorrent, ruTorrent, etc.) to hard link completed downloads into a dedicated directory. For example, if your client downloads to `/downloads/tv`, have it hard link completed files to `/downloads/complete`.
2. Point SeedSync at the completion directory (`/downloads/complete`).
3. Enable **Auto-queue**. Check that the watched directory contains only the extra links, with the originals still in the torrent client's directory. Only then enable **Delete remote files after download** if you want the extra links removed.

Hard links give the same data two names without storing a second copy. Removing a link from `/downloads/complete` leaves the original in place for seeding.

**Both directories must be on the same filesystem.** Across filesystems, use a separate copy instead. A copy takes additional space.

### Setting up hard links

- **qBittorrent**: Use [qbit-hardlinker](https://github.com/gravelfreeman/qbit-hardlinker) to automatically hard link completed downloads to your SeedSync directory.
- **ruTorrent**: Use a post-completion script that creates hard links. Note that the Autotools "Move to" option performs a *move*, not a hard link - this would break seeding since the original file is relocated.

### Example directory layout

```text
/downloads/
├── tv/              ← Sonarr downloads here, torrents continue seeding
├── movies/          ← Radarr downloads here
└── complete/        ← Hard links go here, SeedSync watches this directory
```

To start with new downloads only, leave existing files out of the completion directory.

## Dashboard

With one folder pair, the Dashboard opens the file list directly. With multiple enabled pairs, it shows the local file count, storage use and transfer progress for each library. Select a library in the sidebar to open its file list.

Search by name or filter by status. Select one file to see its actions. To work with several files or folders, tick their checkboxes and use the toolbar above the list. You can queue or stop downloads, extract archives and delete local or remote copies. The available actions depend on the items you select.

For a large library, choose 25, 50, 100, 500 or 1,000 items per page, or choose **All** to scroll through the full list. Search and sorting apply to the whole library, even when you browse one page at a time. SeedSync remembers your page size in this browser.

## Path Pairs

A path pair connects a remote folder to a local destination. In **Settings > Path Pairs**, choose **Add Path Pair**, give it a name and enter both paths. For example, map `/completed/films` on your seedbox to `/library/films` on the machine running SeedSync. In Docker, use the path inside the container.

Select **Enabled** to activate the pair. Turn on **Auto-queue** for folders you want SeedSync to watch for automatic downloads. Leave it off to queue items by hand.

To relocate an enabled local path without losing its path-pair identity or history, first expose the same
data under both the old and new container paths (for example, keep `/downloads/root-a` and add
`/data/root-a` as aliases for the same host directory). Wait until the pair has no queued or active
work, then change the local path in Settings. SeedSync checks that both paths exist and resolve to the
same directory; it does not copy or move data. A new container without the retained `/config` directory
also loses `path_pairs.json`, settings, controller and AutoQueue persistence, and API-key/browser-claim
state: reconfigure the instance and reclaim the browser before use. Historical timestamps and completion
markers are only part of that lost state. The new instance then performs normal fresh reconciliation. During
that reconciliation, a complete size-matched local file (including a zero-byte file) is recognized and is
not downloaded or deleted. Remote-only content queues only when that path pair has `Auto-queue` enabled;
otherwise it remains unqueued for manual action. Local-only content is left untouched, and partial or
conflicting local content is never silently overwritten.

Container-path prefixes do not change these rules. SeedSync requires write access only to roots currently
used by enabled path pairs and active staging/extraction settings. A disabled historical pair does not make
its old root mandatory, and `/downloads` remains the backward-compatible default rather than a universal
requirement.

## AutoQueue

AutoQueue adds newly discovered files and directories to the download queue. To narrow that selection, open **Settings > AutoQueue**, select **Restrict to patterns** and add filename patterns. For example, `*.flac` matches names ending in `.flac`, and `Trail Notes*` matches names beginning with `Trail Notes`.

The patterns are shared. When path pairs are enabled, each pair's **Auto-queue** switch replaces the global switch. You can still queue individual items manually.

## Staging downloads

To keep work in progress on fast storage, mount the drive in Docker at a path such as `/staging` and set **Settings > Connections > Staging Directory** (`lftp.staging_path`) to that path. SeedSync moves completed downloads to their final folders. Leave the field blank to use the `incomplete` directory under the local destination.

## Notifications

In **Settings > Notifications**, choose a webhook or the Apprise API. Select the events you want to hear about, such as a completed download or extraction. Save the settings and use **Test notification** to check delivery.

## Logs

Open **Logs** to see live messages or search history by text, severity, logger or time range. In Docker, use `docker logs <container-id>` to check startup problems. For a Debian installation, look under `~/.seedsync/log/seedsync.log` in the service user's home directory.

If you share a log excerpt, remove credentials, server addresses and private paths first.

## Breadcrumb Trace

Breadcrumb trace is a low-overhead, opt-in recent-context recorder for hard-to-diagnose failures.
It keeps a short bounded window of structured breadcrumbs in memory so operators can see the lead-up to a problem without turning on noisy debug logging.

Enable it in `Settings > General` with `Enable breadcrumb trace recorder`.
The same section controls its byte budget and optional entry cap. The byte budget is for retained,
sanitized evidence; child-process ingress has a separate small admission limit.

When you need the recent failure context, read the breadcrumb diagnostics endpoint with an authenticated admin session or an admin-scoped API key:

- `GET /server/breadcrumbs/get`
- add `since_version=<n>` to read only entries newer than a previous snapshot
- optionally add `limit`, `corr_id`, `flow_id`, `stage`, `event_type`, `path_pair_id`, `file_id`, and `order=asc|desc` for server-side filtering and bounded retrieval

Use breadcrumbs for the short sequence of state changes, retries, queue decisions, transfer steps, and extraction transitions around the failure.
Use normal logs for long-lived operational history and broad troubleshooting context.

Breadcrumb entries are intentionally bounded and designed to redact common sensitive values.
They are meant to explain what happened right before a failure, not to act as full command or payload logging or exhaustive secret scrubbing.

### Breadcrumb Trace API v1

The versioned API is admin-only and returns JSON with bounded request and response sizes. The page endpoint caps `limit` at 256 entries and the export endpoint caps it at 2048 entries, regardless of the configured in-memory retention depth. Both preserve the collector's version, reset, truncation, and gap metadata so clients can detect that a cursor must be restarted.

- `GET /server/breadcrumbs/v1/capabilities` describes supported filters and policy operations.
- `GET /server/breadcrumbs/v1/events` returns a bounded page. Filters include `category`, `category_prefix`, `level`, `correlation_id` (or legacy `corr_id`), `flow_id`, `source`, `stage`, `event_type`, `since_version`, `until_version`, `version`, `start_time_ms`, `end_time_ms`, `order`, and `limit`.
- `GET /server/breadcrumbs/v1/export` returns a bounded JSON export using the same filters. Add `format=jsonl` for bounded sanitized JSON Lines.
- `GET /server/breadcrumbs/v1/policy` reads the active retention policy and its persistence/worker-propagation status. Submit a policy object to `POST /server/breadcrumbs/v1/policy/validate`; submit it to `POST /server/breadcrumbs/v1/policy/apply` with optional `expected_revision` and `persist=true` for compare-and-swap updates. `POST /server/breadcrumbs/v1/policy/reset` restores the default policy and accepts the same controls.
- `POST /server/breadcrumbs/v1/clear` clears retained breadcrumbs. `GET /server/breadcrumbs/v1/stream` emits one bounded snapshot by default; add `follow=true` for bounded replay polling and heartbeat comments. `Last-Event-ID` or `since_version` resumes from a version when it is still available.

Only `/server/breadcrumbs/get` and `/server/breadcrumbs/reset` are compatibility routes. The newer diagnostics surface is v1-only.

## Performance diagnostics

Performance diagnostics collect a fixed, numeric, bounded resource window locally when enabled with `general.performance_diagnostics_enabled=true`. Disabled mode performs no procfs/cgroup reads or sample retention; enabled collection is bounded by the configured interval and retention depth. The detailed duration aggregates use only fixed in-code metric names. Local scanner attribution adds `local_scan_filesystem_traversal`, `local_scan_managed_extract`, `local_scan_staging_merge`, `local_scan_aggregation`, and `local_scan_progress_publication`; model-update attribution adds `model_update_state_preparation`, `model_update_scan_intake`, `model_update_status_ingestion`, `model_update_builder_sync`, `model_update_lifecycle_maintenance`, and `model_update_build_finalization`. Each reports bounded count, wall time, and (for completed spans) same-thread CPU time. Snapshots also expose numeric `active_stage_counts` and bounded `active_stages` wall-time attribution, plus `active_stage` (global longest stage) and `active_scanner_stage` (scanner-only longest stage). Active CPU fields are intentionally `null` because snapshots can run on a different thread than the scanner. The global in-flight span table is bounded; excess begins are dropped and counted in `duration_spans_dropped` without fairness guarantees across metric families.

Disabling diagnostics stops new collection but deliberately leaves prior numeric history available until reset or restart. Linux container metrics use cgroup v2 files; non-Linux and unavailable procfs/cgroup fields are reported as unknown. Breadcrumb diagnostics remain always-auth admin routes even when `general.disable_browser_auth=true`.

Admin sessions or admin-scoped API keys can read `GET /server/admin/performance-diagnostics/v1`, reset its retained window with `POST /server/admin/performance-diagnostics/v1/reset`, or request the bounded support form at `GET /server/admin/performance-diagnostics/v1/export`. The stable schema is `seedsync.performance-diagnostics.v1`; it contains no application, file, or path-pair identifiers, paths, commands, payloads, or credentials. Session and sequence values are bounded diagnostic cursors. `limit` and `since_sequence` only bound a retained numeric sample window. When diagnostics are enabled, `GET /server/admin/performance-diagnostics/v1/ownership` performs one bounded main-process ownership census; it reports only fixed owner labels and numeric object/byte totals, never file names, paths, keys, values, or credentials. Its detailed object totals are globally deduplicated and capped. Per-owner `graph_node_count` and `graph_shallow_bytes` separately count only `ModelFile`/`SystemFile` nodes through fixed child links, deduplicate within each owner, and may intentionally overlap between owners; `graph_truncated` reports their independent bounds.

### Root-only py-spy support

The runtime image contains the pinned `py-spy` 0.4.2 executable, but the operator wrapper is disabled unless `[General] py_spy_enabled = True` is explicitly configured. The wrapper is root-only (mode 0700) and must be invoked through an explicit `docker exec --user root` action. It accepts only these fixed modes:

* `seedsync-py-spy dump` takes a nonblocking instantaneous thread snapshot, never collects locals, and returns at most 1 MiB of captured dump output after the bounded profiler child exits.
* `seedsync-py-spy record [duration_seconds] [rate_hz]` records a nonblocking speedscope profile, including idle threads, for at most 30 seconds at at most 20 Hz. Both values default to 10 and are validated before the app target is selected. The generated profile is retained only as a root-readable, private file beneath the container's ephemeral `/tmp` storage and is size-limited. The owned profiler child is bounded to the requested duration plus a fixed grace period.

The wrapper resolves exactly one non-root SeedSync process whose script is `/app/python/seedsync.py`; zero or multiple matches fail closed. The configured local filesystem scanner runs inline in that selected Python process, so its local traversal work is in scope for this profile. External processes such as `lftp`, recycled scanner workers, and other subprocess work are not covered; subprocess capture is not implemented. It does not accept arbitrary py-spy options or output paths. Each attempt also leaves root-only, ephemeral `status` and capped `py-spy.stderr` sidecars; failed attempts retain those sidecars but no usable profile, while status reports timeout and stderr truncation. The bounded sidecar may not contain the full profiler diagnostic. Attach failures are reported generically, without forwarding config contents, paths, command lines, or credentials, and the wrapper does not mutate SeedSync state.
