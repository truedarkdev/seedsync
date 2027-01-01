[TOC]



# Environment Setup

## Install dependencies
1. Install [Node.js 24.x](https://nodejs.org/en/download) (comes with npm). The Angular toolchain here is validated against the current Node `v24.0.0` / npm `11.3.0` baseline, not the old Node 12-era setup.

2. Install [Poetry](https://python-poetry.org/docs/#installation):

3. Install docker and docker-compose:
https://docs.docker.com/engine/installation/linux/docker-ce/ubuntu/#install-docker-ce
https://docs.docker.com/compose/install/

4. Install docker buildx
   
    1. https://github.com/docker/buildx/issues/132#issuecomment-582218096
    2. https://github.com/docker/buildx/issues/132#issuecomment-636041307
    
5. Build dependencies

   ```bash
   sudo apt-get install -y jq
   ```

6. Install the rest:
   ```bash
   sudo apt-get install -y lftp perl libstring-crc32-perl python3-dev p7zip-full p7zip-rar rar
   ```

## Fetch code
```bash
git clone https://github.com/truedarkdev/seedsync.git
cd seedsync
```

## Setup Poetry project
```bash
cd src/python
poetry install
```

## Setup angular node modules
```bash
cd src/angular
npm ci --legacy-peer-deps
```

## Setup end-to-end tests node modules
```bash
cd src/e2e
npm install
```

# Build

1. Set up docker buildx for multi-arch builds

   ```bash
   docker buildx create --name mybuilder --driver docker-container --driver-opt image=moby/buildkit:master,network=host
   docker buildx use mybuilder
   docker run --rm --privileged multiarch/qemu-user-static --reset -p yes
   docker buildx inspect --bootstrap
   # Make sure the following architectures are listed: linux/amd64, linux/arm64, linux/arm/v7
   ```

2. Multi-arch docker images can only be stored in a registry.
   Create local docker registry to store multi-arch images

   ```bash
   docker run -d -p 5000:5000 --restart=always --name registry registry:2
   ```

3. Run these commands inside the root directory.
   ```bash
   make clean
   make
   make verify-deb-glibc
   ```
   `make docker-image` now builds the Angular web assets and `scanfs` binary
   inside the final image build; it no longer depends on separately pushed
   staged export images.
   `make verify-deb-glibc` extracts the built `.deb` and verifies the bundled
   `seedsync` and `scanfs` binaries stay within the active Ubuntu 20.04+
   compatibility floor (default max required GLIBC symbol version: `2.31`).

4. The .deb package will be generated inside `build` directory.
   The docker image will be pushed to the local registry as `seedsync:latest`. See if using:

   ```bash
   curl -X GET http://localhost:5000/v2/_catalog
   ```
   
   To inspect the architectures of image:
   
   ```bash
   docker buildx imagetools inspect localhost:5000/seedsync:latest
   ```
   
   To use a different registry during the build process, use `STAGING_REGISTRY=`.
   For example:
   
   ```bash
   make STAGING_REGISTRY=another-registry:5000
   ```
   
   To build a tag other than `latest`, use `STAGING_VERSION=`.
   For example:
   
   ```bash
   make STAGING_VERSION=0.0.1
   ```
   
   



## Docker Hub publication policy

Docker Hub permits only `latest`, the single testing tag `debugging`, and full
numeric release tags `X.Y.Z` (the CI `vX.Y.Z` Git tag with its `v` stripped).
Prereleases, `debugging-*`, staging tags and `cache` are forbidden there.
This allowlist does not grant publication authorization; image publication
requires separate authorization.

`make docker-image` rejects Docker Hub staging before Docker setup or build,
including implicit Hub destinations and registry aliases. Use the default
local registry or GHCR for staging and registry cache exports.
`make docker-image-release` requires a numeric release version before any
Docker call and retains promotion of the tested digest to that version and
`latest`. Reading a source image from Docker Hub remains permitted.
There is no new testing-tag publisher: obsolete temporary publishers that
require `debugging-*` must not be reused. Manual Docker commands and account
access can bypass repository guards, so operators must also follow this policy.

Run the no-network Make contract tests in a Linux environment with Bash, Make
and Python 3:

```bash
python3 src/docker/test/test_publication_tag_policy.py
```

## Transfer and final placement concurrency

Transfers and final placement own state by file or overlapping path. Work on
disjoint paths must proceed independently, even within the same path pair.
Shared coordination is limited to brief changes to scheduling, ownership, or
published state. Use immutable snapshots for aggregate progress. Run copying,
remote I/O, filesystem traversal, and expensive snapshot construction outside
shared locks. Recheck ownership and the input revision before publishing a
result computed in the background. Stop, Delete, and final placement must still
coordinate for the same or overlapping paths.

Log contended controller lock acquisitions. A shared lock that stays held for
one second must log an error while the hold is active. Reject blocked command
admission promptly with a retryable error before accepting work. Keep any
already accepted transfer or filesystem operation under its existing owner.

When changing these paths, hold a copy or scan in a regression test and verify
that the normal folder Queue and progress updates still work for a disjoint
path. Also verify that operations on overlapping paths preserve staged data
and do not publish competing results.

During active downloads, aim for visible progress updates every 100 ms to one
second. A single healthy transfer with advancing bytes should be toward the
faster end of that range when the implementation stays simple. Measure the
gaps between updates and the time from a fresh transfer sample to model
publication and browser display. Investigate gaps over one second and trace
them to the transfer source, controller scheduling, rendering, publication, or
browser delivery.

## Python Dev Build and Run

### Build scanfs

```bash
make scanfs
```

`SCANFS_PLATFORM` selects the architecture of the generated remote `scanfs`
binary. It defaults to `linux/amd64` because `scanfs` runs on the remote
seedbox, not the local build host. Override it for non-x86 remote servers, for
example:

```bash
make SCANFS_PLATFORM=linux/arm64 scanfs
make SCANFS_PLATFORM=linux/arm64 deb
make SCANFS_PLATFORM=linux/arm64 docker-image
```

If your build host is not already prepared for cross-architecture Docker
builds, `make scanfs` and `make deb` may need Docker BuildKit plus binfmt/QEMU
support first. See the multi-arch setup note in the Build section above.

### Run python

```bash
cd src/python
mkdir -p build/config
poetry run python seedsync.py -c build/config --html ../angular/dist --scanfs build/scanfs
```



## Angular Dev Build and Run

```bash
cd src/angular
node_modules/@angular/cli/bin/ng build
node_modules/@angular/cli/bin/ng serve
```

Dev build will be served at [http://localhost:4200](http://localhost:4200)



## Documentation

### Preview documentation in browser

```bash
cd src/python
poetry run mkdocs serve
```

Preview will be served at  [http://localhost:8000](http://localhost:8000)

### Deploy documentation

```bash
poetry run mkdocs gh-deploy
git push origin gh-pages
```



# Setup dev environment

## PyCharm
1. Set project root to top-level `seedsync` directory

2. Switch interpreter to virtualenv

3. Mark src/python as 'Sources Root'

4. Add run configuration

   | Config      | Value                                                        |
   | ----------- | ------------------------------------------------------------ |
   | Name        | seedsync                                                     |
   | Script path | seedsync.py                                                  |
   | Parameters  | -c ./build/config --html ../angular/dist --scanfs ./build/scanfs |

   

# Run tests

For the current lane inventory, minimum-evidence ladder, per-task update
rules, durable artifact guidance, freshness rules, and known gaps, see
[doc/testing-confidence.md](testing-confidence.md).

## Manual

### Python Unit Tests

Create a new user account for python tests, and add the current user to its authorized keys.
Also add the test account to the current user group so it may access any files created by the current user.
Note: the current user must have SSH keys already generated.

```bash
sudo adduser -q --disabled-password --disabled-login --gecos 'seedsynctest' seedsynctest
sudo bash -c "echo seedsynctest:seedsyncpass | chpasswd"
sudo -u seedsynctest mkdir /home/seedsynctest/.ssh
sudo -u seedsynctest chmod 700 /home/seedsynctest/.ssh
cat ~/.ssh/id_rsa.pub | sudo -u seedsynctest tee /home/seedsynctest/.ssh/authorized_keys
sudo -u seedsynctest chmod 664 /home/seedsynctest/.ssh/authorized_keys
sudo usermod -a -G $USER seedsynctest
```

Run from PyCharm

OR

Run from terminal

```bash
cd src/python
poetry run pytest
```

If you are running the live SSH/LFTP/controller suites, keep `src/python` as
the working directory and export `SEEDSYNC_LIVE_SSH_TESTS=1` first. The
default local pytest lane should leave that variable unset so the mock/unit
SSH and LFTP coverage still runs.

If you need junit XML for a local run, create the repo-root `tmp/pytest/`
tree first and write the file there. From `src/python`, a typical path looks
like:

```bash
mkdir -p ../../tmp/pytest
poetry run pytest --junitxml=../../tmp/pytest/python-unit.xml
```

### WSL bounded live Python lane

To run the meaningful live SSH/LFTP/controller tests and archive-backed tests,
use the tracked WSL lane from the repository root:

```bash
make run-tests-python-wsl
```

The lane starts or reuses the named `seedsync_test_e2e_remote` Docker service
with `SEEDSYNC_REMOTE_FILES_DIR` set explicitly, waits for `127.0.0.1:1234`,
checks the fixture `remoteuser`/`remotepass` login on port `1234` plus the
local `seedsynctest` SSH login on port `22`, then validates Poetry/pytest,
LFTP, Perl with its `String::CRC32` module (required by LFTP's
`verify-file` helper), `7z`, its RAR codec, and `rar` before enabling
`SEEDSYNC_LIVE_SSH_TESTS=1`. Missing test tools fail fast with an install
command (`perl`, `libstring-crc32-perl`, `p7zip-full`, `p7zip-rar`, and
`rar`); `--provision-test-tools` is an explicit opt-in to apt-based
provisioning (`--provision-archive-tools` remains a deprecated alias).
Provisioning is automation-safe: the lane uses direct apt as
root or noninteractive `sudo -n`; it never prompts for a sudo password. If
that is unavailable, use the reported `wsl.exe -u root -- bash -lc ...`
command and rerun preflight. Compose auth tokens are accepted from the
environment or generated ephemerally when absent; token values are never
printed or written to artifacts. Supplied tokens are scoped to Compose/auth
bootstrap and are cleared before Python collection in every invocation mode;
they are not used as
general pytest credentials. The runner requests mode `0700` for run
directories and `0600` for artifact files, on filesystems that honor POSIX
modes; Windows-backed WSL `/mnt/c` DrvFS commonly reports or applies
mount-derived permissions instead. Use Windows ACLs or a Linux-owned checkout
or artifact location when POSIX privacy guarantees are required. The runner
restores the caller's umask before pytest so fixture-created files remain
accessible to the test SSH user. No secret values are written to artifacts.
Pytest nodeids are collected once and run in batches of about
30 tests (not files), with collection and execution counts recorded. The lane
writes JUnit, logs, `progress.tsv`, `progress.txt`, `summary.txt`,
`failures.txt`, and the selected manifest under
`tmp/pytest/runs/<timestamp>/`.

For a worker self-check, run only the preflight or one selected nodeid:

```bash
make run-tests-python-wsl EXTRA_ARGS="--preflight-only"
bash src/docker/test/python/run_wsl_lane.sh --live-ssh --limit 1
bash src/docker/test/python/run_wsl_lane.sh --self-test
```

Without `--provision-test-tools`, preflight reports all host-side missing
prerequisites in one pass and never installs Python or test tooling implicitly.
The deterministic self-test
covers batch selection, the Perl CRC32 dependency decision, and treats a
simulated unexpected pytest exit as a harness error.

These checks are implementation feedback, not verification. The complete
`make run-tests-python-wsl` command is the verifier/final validation lane; do
not claim the WSL lane as final evidence unless every batch completes with a
zero-failure summary. The intentional
`test_download_with_excessive_connections` stress test remains skipped by its
existing marker.

### Linux/WSL SSH and Archive Baseline

Before chasing failures in the local Linux/WSL live SSH/LFTP, archive-backed,
or reusable remote fixture lanes, run the shared preflight helper from the
repo root:

```bash
make preflight-linux-wsl
# or, if you want the helper directly
bash src/docker/test/check_linux_wsl_baseline.sh
```

The helper defaults to the full baseline, but the direct script also accepts
lane flags when you only want one slice:

```bash
bash src/docker/test/check_linux_wsl_baseline.sh --live-ssh-lftp
bash src/docker/test/check_linux_wsl_baseline.sh --archive-backed
bash src/docker/test/check_linux_wsl_baseline.sh --reusable-remote-fixture
```

The helper checks host-side prerequisites in separate buckets:

* Live SSH/LFTP lane:
  * the current repo-supported Python range (`>=3.11,<3.13`)
  * the OpenSSH client
  * `lftp`
  * a non-interactive SSH login-style probe against `seedsynctest@127.0.0.1:22`

* Archive-backed lane:
  * `rar`
  * `unrar`

That SSH probe proves the live lane can complete a command over SSH without
interactive prompts while still accepting new host keys. It does not start or
validate the reusable remote fixture, and it does not need archive tooling.

Remote-fixture bootstrap expectations are separate:

* `127.0.0.1:1234` is the Compose-managed reusable remote fixture lane
* `--reusable-remote-fixture` only checks that the host-side endpoint is
  reachable; it does not bootstrap the fixture for you
* start it with `make run-remote-server` before you expect that endpoint to be
  reachable

Lane-specific notes:

* Python integration tests use the localhost SSH target on port 22. They need
  the live SSH/LFTP lane prerequisites above, but they do not need the archive
  tooling unless the test path actually creates or extracts rar-backed
  archives.

  The current host-side command remains:

  ```bash
  cd src/python
  poetry run pytest -p no:cacheprovider
  ```

* The reusable remote SSH fixture for the e2e lane is started with:

  ```bash
  make run-remote-server
  ```

  That service publishes SSH on port 1234. The preflight helper keeps the
  1234 reachability check separate from the host tool and SSH login probe so
  the host prerequisites and fixture bootstrap expectations stay distinct.

* Archive-backed extraction coverage depends on `rar` and `unrar` being
  installed on the Linux/WSL host. The extractor shells out to archive tooling,
  so a missing binary is an environment problem rather than a repo regression.
  The live SSH/LFTP lane does not depend on those archive tools.

See [src/e2e/README.md](../src/e2e/README.md) for the e2e lane-specific
command summary.

### Native Windows Backend Tests

Use this lane for host-native backend and unit tests on Windows. The repo
currently supports Python `>=3.11,<3.13`, so Python 3.11 or 3.12 is the
supported native Windows range here. Python 3.13 is the common drift case on
this machine and is outside the supported backend-test lane.

From a Windows shell:

```powershell
Set-Location C:\Git\seedsync\src\python
poetry install
poetry run pytest -p no:cacheprovider
```

If you need junit XML on the native Windows lane, create the repo-root
`tmp\pytest\` tree first and write the file there so the artifacts stay in
the gitignored temp tree.

## Annual Major-Version/Platform Upgrade Readiness

SeedSync uses an annual readiness push for major platform, framework, and
toolchain upgrades, beginning with the 2027 review tracked as
`platform-upgrade-readiness-2027`. The 2026 baseline remains the Debian-based
topology and Python `>=3.11,<3.13` support range described above.

Each readiness push inventories Python, Angular and other frameworks, Docker
base images, packaging/build tools, GitHub Actions, and material library
families. Candidates are assessed for upstream support and EOL dates, security
exposure, and ecosystem compatibility, then handled as separate scoped
migrations with their own validation. This is a readiness and planning cycle,
not an automatic mass upgrade; support claims must not change until the
corresponding migration is completed and validated.

Stable releases and long-term support take priority over adopting the newest
available version. The target is selected from versions available at review
time using local support, ecosystem, migration-risk, and maintenance evidence;
source-fork target choices are not inherited.

Routine safe direct dependency updates continue weekly through Dependabot.
Urgent security, EOL, or compatibility blockers may trigger an earlier,
dedicated upgrade outside the annual push.

If you already have GNU Make available on the Windows host, the repository
also provides a convenience wrapper:

```powershell
Set-Location C:\Git\seedsync
make run-tests-python-native
```

Keep using the Docker-based suite below for Linux-dependent integration
coverage. This native lane is only the supported host path for backend/unit
tests that can run on Windows.

### Angular Unit Tests

On this machine, the host Angular/Karma path has now been exercised
successfully on Node 24. The supported frontend closure lane is still the
Dockerized Angular/Karma path on Angular 21 / Node 24 / RxJS 7.

The validated local command path on Node 24 is:

```powershell
Set-Location C:\Git\seedsync\src\angular
$env:CHROME_BIN = "C:\Program Files\Google\Chrome\Application\chrome.exe"
npm ci --legacy-peer-deps
npm test -- --watch=false --single-run --browsers=ChromeHeadless
```

Set `CHROME_BIN` explicitly when Chrome is installed but not on `PATH`. The
headless launcher configured in `karma.conf.js` works without a GUI Chrome
session. This host run exercised the full Angular/Karma suite because the
attempted `--include` selection was ignored by the npm test path
(`npm warn invalid config include=...`). Use host proof as comparison evidence;
if the behavior is runtime-visible in the live app shell, browser, or
Docker-served runtime, pair it with live UI/runtime proof because host smoke
alone is not enough. If you want an interactive browser run for local
debugging, override the browser explicitly, for example:

```bash
npm test -- --browsers Chrome
```

### E2E Tests

[See here](../src/e2e/README.md)

## Docker-based Test Suite

```bash
# Python tests
make run-tests-python

# Angular tests
make run-tests-angular

# E2E Tests
#
# The e2e lane needs three non-secret fixture values. The examples below use
# dummy local values so the documented entrypoints work as written.
# Docker image (arch=amd64,arm64,arm/v7)
SEEDSYNC_E2E_API_TOKEN=seedsync-e2e-api-token \
SEEDSYNC_E2E_BROWSER_API_TOKEN=seedsync-e2e-browser-api-token \
SEEDSYNC_E2E_BROWSER_SESSION_SECRET=seedsync-e2e-browser-session-secret \
make run-tests-e2e STAGING_VERSION=latest SEEDSYNC_ARCH=<arch code>
# Debian package (active DEB e2e lane: `ubu2004`, using the Ubuntu 20.04 lane)
SEEDSYNC_E2E_API_TOKEN=seedsync-e2e-api-token \
SEEDSYNC_E2E_BROWSER_API_TOKEN=seedsync-e2e-browser-api-token \
SEEDSYNC_E2E_BROWSER_SESSION_SECRET=seedsync-e2e-browser-session-secret \
make run-tests-e2e SEEDSYNC_DEB=`readlink -f build/*.deb` SEEDSYNC_OS=ubu2004
```

By default images are pulled from `localhost:5000`. To test image from a registry other than the local, use `STAGING_REGISTRY=`.
For example:

```bash
SEEDSYNC_E2E_API_TOKEN=seedsync-e2e-api-token \
SEEDSYNC_E2E_BROWSER_API_TOKEN=seedsync-e2e-browser-api-token \
SEEDSYNC_E2E_BROWSER_SESSION_SECRET=seedsync-e2e-browser-session-secret \
make run-tests-e2e STAGING_VERSION=latest SEEDSYNC_ARCH=arm64 STAGING_REGISTRY=ghcr.io/truedarkdev
```

`SEEDSYNC_ARCH` is resolved through `src/docker/test/resolve_platform.sh`, so the
active E2E architecture codes remain `amd64`, `arm64`, and `arm/v7` while the
Docker platform string stays consistent across `make`, Compose, and CI.



# Release

## Continuous Integration

GitHub Actions builds and tests tagged releases, then promotes the exact tested
multi-architecture image to the versioned and `latest` Docker Hub tags. Deb
packages remain build- and E2E-tested but are not currently published.

The publication order is deliberately bounded to the tested candidate:

```text
private staging image -> exact-digest artifact/privacy gate -> live Docker/Playwright -> promote the same digest
```

The artifact gate resolves the staging tag, requires the recorded immutable
digest, exports that exact runtime rootfs, and rejects shipped application or
dependency test directories, `.pytest_cache`, apt/dpkg/alternatives logs, and
the build-only `/tmp/seedsync-bootstrap` sidecar. It is a tracked artifact
check; keep the separate source, build-context, and release-artifact privacy
review required by the release process.

Run it once for each runtime platform that will be tested, before the live
Docker/browser checks:

```bash
make docker-image-artifact-gate \
  STAGING_REGISTRY=<private staging registry namespace> \
  STAGING_VERSION=<tested image tag> \
  STAGING_DIGEST=sha256:<tested image digest> \
  SEEDSYNC_PLATFORM=<docker platform>
```

The amd64 Unraid acceptance lane is separate from a formal release. With
separate publication approval, use the single Docker Hub `debugging` tag or
private staging, run its exact-digest gate and live Docker/Playwright checks,
and leave version tags and `latest` untouched. A diagnostic image does not
establish a formal release. Formal releases cover `linux/amd64`, `linux/arm64`
and `linux/arm/v7` through the existing CI gates.

## Release checklist

1. Choose the numeric `X.Y.Z` version. In one coherent candidate update
   `src/angular/package.json`, the root `version` and `packages[""]` version in
   `src/angular/package-lock.json`, the first entry and release content in
   `src/debian/changelog`, and the expected version in
   `src/e2e/tests/about.page.spec.ts`. Retain the Python packaging placeholder
   unless evidence establishes that it supplies the runtime version.
2. Confirm the intended source commit and branch, inspect the complete candidate,
   and run the normal master Python and Angular unit gates against that exact
   source **before creating a public tag**. Resolve failures first. The maintainer
   explicitly authorizes the release through the existing CI route.
3. Check existing tags. Never move or recreate a published release tag to repair
   a release. Validate the exact `vX.Y.Z` grammar and bind the local tag to the
   chosen commit. Only the maintainer may publish Git refs. After the pre-tag
   unit gates pass, the maintainer deliberately publishes that exact verified
   `vX.Y.Z` tag/source, authorizing CI to build, test and automatically promote
   its same-run immutable artifact only after all supported platform gates pass.
   This authorizes the existing CI route; it does not authorize agent or manual
   image writes. A Git tag by itself does not establish that an image was released.
4. Retain the same-source build receipt and immutable staging manifest digest.
   Pass the existing package, artifact/privacy, compatibility and E2E gates
   across every supported platform. Preserve the CI dependencies that join
   the build output digest to all-platform testing and promotion.
5. Existing gated CI promotes its same-run tested digest to version/`latest`
   under that maintainer release authorization, without a separate post-build
   approval step. Manual or agent promotion requires separate approval of the
   concrete tested digest, source and target tags before any image write.
   `make docker-image-release` requires an explicit full
   `RELEASE_SOURCE_COMMIT` matching clean tracked HEAD and the local
   `refs/tags/vX.Y.Z` commit, plus matching runtime package, first changelog and
   About versions. It does not repair tags or metadata.
6. On a version tag push, CI creates a [GitHub Release](https://github.com/truedarkdev/seedsync/releases)
   after Docker Hub promotion verifies both public tags. The release uses the
   first changelog entry from the tested commit, the versioned Docker pull
   command and the tested manifest digest. Only this job needs `contents: write`.
   Branch pushes, pull requests and manual runs do not create GitHub Releases.
7. Check the release notes and tag against the tested commit. Retrieve the
   public version and `latest` manifests and confirm the approved digest and
   all supported platform entries. Debian packages remain CI artifacts only.
   If only the GitHub Release job fails, check the tag and any existing release
   before rerunning just that job. It leaves published releases unchanged and
   stops on a draft or prerelease.
8. If any gate, promotion or retrieval fails, report the completed and missing
   boundaries. Do not claim the release is complete, blindly rebuild, or retag
   an unrelated diagnostic image. Preserve receipts and investigate the first
   missing boundary before retrying an approved action.

The source guard does not prove that an arbitrary manually supplied
`STAGING_DIGEST` was built from that source. Retained same-source build and test
receipts are required independently. CI provides this binding through its
same-run build output and existing all-platform artifact/E2E dependencies.
The guard checks the canonical runtime version metadata; historical lockfile
metadata is not an additional runtime version oracle.

## Manual promotion

CI is the supported release route. Manual or agent promotion requires separate
approval of the concrete tested digest, source and target tags before any image
write, and must satisfy the same checklist and retained evidence. The tag
allowlist alone grants no publication permission and does not bypass gates.

### Docker image upload to Docker Hub

```bash
make docker-image-release \
  STAGING_REGISTRY=<tested registry namespace> \
  STAGING_VERSION=<tested image tag> \
  STAGING_DIGEST=sha256:<tested image digest> \
  RELEASE_VERSION=<version> \
  RELEASE_SOURCE_COMMIT=<full tested source commit> \
  RELEASE_REGISTRY=<release registry namespace>
```

This command does not rebuild the image. It verifies the staging tag still
matches the supplied tested digest, promotes that exact multi-architecture
manifest to both `<version>` and `latest`, and verifies both published tags
resolve to the same digest.



# Development

## Remote Server

Use the following commands to start and stop the reusable SSH test server for
development testing. This reuses the same Compose-managed `remote` service and
the same image used by the end-to-end tests.

```bash
make run-remote-server
make stop-remote-server
```

The supported startup path is `make run-remote-server`. That target
auto-supplies `SEEDSYNC_REMOTE_FILES_DIR` as the repo-root convenience
directory `build/docker-local/remote-files` unless you override it, so the
remote test server mounts the intended host folder into `/home/remoteuser/files`.

To point the server at a different host folder, override
`SEEDSYNC_REMOTE_FILES_DIR` when starting the supported make target:

```bash
SEEDSYNC_REMOTE_FILES_DIR=/path/to/local/files make run-remote-server
```

If you bypass the make target and call Compose directly with this file set,
set `SEEDSYNC_REMOTE_FILES_DIR` explicitly. Direct Compose runs require the
variable, and it should point at the host directory you want mounted as
`/home/remoteuser/files`.

On this workspace, the common local convenience choice is
`build/docker-local/remote-files` in the repo root, but it is a local choice,
not a global public default.

## Browser Access Model

The intended browser-access UX is:

- the first browser uses the bootstrap or handover flow to claim access
- once claimed, a remembered browser should behave like a durable trusted
  client
- that remembered-browser state is a hidden implementation detail of the API
  key credential
- normal return visits should reopen the app without sending the user back
  through `/bootstrap`
- `/bootstrap` should mainly appear for first claim or explicit recovery
- normal WebApp availability opens an 8-hour first-admin claim window; an
  unclaimed expired first-admin window is renewed only by a deliberate normal
  app restart
- setting a new non-empty `browser_handover_recovery_version` after an admin
  exists opens one 2-hour recovery window. The same expired value stays closed;
  use a new value to request another recovery window. A value that has opened
  a recovery window remains closed even if configuration later switches away
  and back to it.
- claim deadlines use the host wall clock. A forward clock correction can end
  a window early; invalid/unsafe retained state fails closed. Host clock and
  config-root control are privileged in this deployment.
- the config root is a single-writer application state directory. SeedSync
  does not support multiple processes concurrently writing the same root.
  Deliberately restoring or deleting its full retained state is an operator
  recovery action, equivalent to requesting fresh browser-recovery state; it
  is outside the unprivileged browser threat boundary.
- rotating, deleting or revoking the API key clears remembered-browser
  sessions tied to that key
- SeedSync stores SHA-256 verifiers for random browser cookies. On upgrade,
  it converts legacy sessions in ordinary timestamped auth backups and then
  the active store, replacing each file atomically. Existing cookies continue
  to work. A conversion failure blocks startup and preserves the failing file.
  Repair its permissions or restore a valid copy before restarting. Already
  converted files need no further conversion.
- Older releases see the API keys and an empty session list. A downgrade
  requires signing in again and may resume writing plaintext cookies.
  Immutable migration archives and external copies remain untouched.
  Protect older copies as credentials, and rotate the affected API keys if
  old copies may have been exposed.
- bootstrap and recovery sessions remain short-lived
- setting `general.disable_browser_auth = True` (or Docker
  `SEEDSYNC_DISABLE_BROWSER_AUTH=1`) intentionally restores the original fully
  open SeedSync surface. Anyone with network reach can use every UI and
  `/server` route, including API-key administration, history/diagnostics,
  notifications, admin streams, and migration recovery. Treat network or
  reverse-proxy isolation as mandatory; normal endpoint validation and
  destructive/migration confirmations still apply, but browser credentials do
  not provide a boundary in this mode. Unsafe requests with explicit
  cross-origin browser signals remain blocked; direct clients that omit those
  signals remain supported.

When investigating or changing this area, do not treat a persistent cookie by
itself as sufficient proof that the remembered-browser behavior is correct.
The browser cookie and the server-side authorization retention model both need
to match the intended durable-browser UX.

The connection parameters for the remote server are:

| Option         | Value                             |
| -------------- | --------------------------------- |
| Remote Address | localhost                         |
| Remote Port    | 1234                              |
| Username       | remoteuser                        |
| Pass           | remotepass                        |
| Remote Path    | /home/remoteuser/files            |

The SSH port is published on `localhost:1234` when the remote server is
started through the Compose helper above. Use that host address with the
manual helper; `host.docker.internal` is not needed for this loopback-only
bind.

## Stop/Resume Progress Trace

Enable **Enable breadcrumb trace recorder** under
`Settings > Other Settings > Diagnostics` before reproducing a pause or
stop/resume issue. Capture starts dynamically for all active, queued, stopped,
and recently retained transfers; no restart, environment variable, or per-file
setup is required. The bounded in-memory records correlate canonical file ids
through model arbitration/no-rebuild, LFTP/scan context, SSE enqueue/emit, and
Angular receipt/application timing.

Read retained entries after reproduction with
`GET /server/breadcrumbs/get?file_id=<encoded>&order=asc` (or omit `file_id` to
inspect the bounded window). Entries are state-change driven and deduplicated,
and later activity can evict older records when the retention limit is reached.
Use the stream correlation fields to distinguish model arbitration from server
queue pressure or browser-side lag; normal transfer commands, model delivery,
and UI behavior are unchanged when tracing is disabled.



## Run Docker Image

Use the following command to run the docker image locally:

```bash
docker run --rm -p 8800:8800 localhost:5000/seedsync:latest
```
