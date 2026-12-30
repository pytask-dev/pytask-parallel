(environment-provisioning)=

# Environment provisioning

Remote executors need three separate things on the worker: the right Python
dependencies, the current project code (including uncommitted edits), and the task's
declared input/product files. pytask-parallel keeps the last one on its existing
`Transport` and prepares the other two lazily on first use.

## Requirements and selection

Prepare host requirements: `uv` for uv projects, `pixi` for pixi projects, and the
matching `apptainer` or `singularity` binary for image environments. Preparation needs
network access unless the package caches are already populated; workers only need the
shared store and activation paths. The locked environment (or image) must contain
`pytask`, `pytask-parallel`, and `cloudpickle` so a worker can start; otherwise the
worker fails with an import error in its job log.

During configuration validation, executors opting into automatic provisioning look for
`uv.lock` or `pixi.lock` in the project root:

- one `uv.lock` and its `pyproject.toml`: prepare a locked uv environment;
- one `pixi.lock` and its pixi manifest: prepare a locked pixi environment;
- both lockfiles: configuration fails with a structured error naming the choices;
- neither: run in the existing environment, preserving the previous behavior.

Use `environment = "existing"` on an executor to opt out explicitly. Naming `"auto"` or
`"existing"` as an environment table name is reserved. Coiled manages its own
environments and is not modified by this layer.

pytask owns environment selection, deterministic identity, per-key locking, source
snapshots, activation and traceback mapping. Dependency resolution, installation,
package caching, platform compatibility, locked-project validation and interpreter
discovery are delegated to `uv` and `pixi`. pytask does not parse lockfiles or project
graphs.

## Configuration

Only executor plugins that register environment support can consume a named environment.
Set `environment = "project"` on such an executor to select the example below. Defining
the table alone does not launch a worker or change existing executors.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "auto"                # auto | uv | pixi | image
# groups = ["test"]          # uv dependency groups
# extras = ["plotting"]      # optional uv extras
# pixi_environment = "default"
# python = "3.12"            # optional interpreter requested from the tool
# store = "$SCRATCH/.pytask-store"
# image = { uri = "docker://...@sha256:...", runtime = "apptainer" }

[tool.pytask.ini_options.workspace]
sync = true                  # automatic snapshots (managed envs); false disables
# exclude = ["data/**"]

```

Local pools and threads keep using the current interpreter. `uv` selection passes the
listed `groups` and `extras` to uv. For pixi, the `default` environment is selected when
`pixi_environment` is omitted; select another declared environment explicitly. The
prepared environment is exactly the locked project environment; no additional packages
are installed afterward.

### Initial support matrix

| Capability                                         | Support                                                                      |
| -------------------------------------------------- | ---------------------------------------------------------------------------- |
| Existing interpreter                               | Yes                                                                          |
| Locked uv project                                  | Yes, single project root                                                     |
| Locked pixi project                                | Yes, single manifest (`pixi.toml` or `pyproject.toml` `[tool.pixi]`)         |
| uv named dependency groups and extras              | Yes                                                                          |
| Pixi environment selection                         | Yes (`pixi_environment`; defaults to `default`)                              |
| Explicit interpreter request                       | Yes (`python`, passed to uv as `--python`)                                   |
| Source snapshots                                   | Yes (project root and optional `src/` import root)                           |
| Cross-platform preparation                         | Prepare on the target host only; target must match the prepare host          |
| uv workspaces and path sources                     | Rejected initially with `PYTASK-ENV-104`                                     |
| Pixi workspace members and local path dependencies | Rejected initially with `PYTASK-ENV-104`                                     |
| Pixi activation scripts                            | Rejected initially with `PYTASK-ENV-104`; captured env vars/PATH still apply |
| Arbitrary environment provider plugins             | Not exposed; providers are internal adapters                                 |

## Prepare once, activate offline

1. **Configuration/detection** checks manifest and lockfile presence and rejects
   unsupported project shapes without running package managers or parsing lockfiles.
   Every declared environment is resolved here, even if no task uses it.

1. **Source snapshot** lazily hashes and archives the working tree (tracked, staged,
   unstaged and untracked files, respecting ignore rules) into a content-addressed
   `sources/<digest>/tree` directory on first submission. Configured store and executor
   scratch directories inside the project are excluded automatically.

1. **Preparation** runs through the owning package tool:

   - uv runs
     `uv sync --locked --no-install-project --no-install-workspace --no-install-local`
     into the private environment directory under `envs/<key>/`, passing selected
     groups, extras and an explicit `--python` request when configured;
   - pixi copies the manifest and `pixi.lock` into a private context directory, runs
     `pixi install --locked -e <environment>`, and obtains the environment variables and
     PATH prefixes from `pixi shell-hook --json --frozen --offline -e <environment>`.

   Lock freshness and platform/package validation are delegated to `uv`/`pixi` via their
   locked modes. The environment key covers the raw manifest and lockfile bytes
   (SHA-256), selection, target platform, explicit Python request, provider and schema
   version—not source code or runtime tool versions. A valid cache hit skips
   installation. Container mounts are chosen at activation so a reused image sees the
   current snapshot. A live lock refreshes a heartbeat and is never stolen, even if
   preparation takes longer than the lock timeout; ownerless or expired locks are reaped
   after a short grace period.

1. **Activation** is pure data: interpreter/container command prefix, environment
   variable delta, `PYTHONPATH` and `source_map`. It never invokes `uv`, `pixi`,
   `conda`, `pip` or `apptainer pull` on compute nodes.

Prepared environments, caches and snapshots live in the configured store (default
`.pytask/store`, relative to the project root). The store also contains tool caches
(`cache/uv`, `cache/pixi`, `pixi-home`, `apptainer-cache`), cross-process leases in
`leases/` and logs at `logs/<key>.log`; logs are retained when preparation fails and the
partial environment is removed. Active builds, source snapshots and queued jobs hold
renewed leases and per-item locks. The store is per-user and does not shrink
automatically; use `pytask env clean` (described below) or point `store` at scratch
space. On a shared filesystem, the store must be visible at the same absolute path on
the coordinator/submission host and compute nodes. On Unix, uv environments link to a
base Python interpreter that must also be accessible at the same path on compute nodes.
Local image files configured inside the project are excluded from source snapshots.

## Project code

Snapshots freeze the code used for a build. Workers import from the snapshot instead of
reading live project files, and traceback frames are remapped to the snapshot so source
excerpts match the frozen code. The worker's working directory remains the live project
root, so relative undeclared file I/O and declared task paths keep their normal meaning
on shared storage. Source-only changes create a new snapshot but reuse the prepared
dependency environment.

The snapshot does not install the project or workspace/local packages into the
environment; the project root and optional `src/` directory are added to `PYTHONPATH`
instead. Distribution metadata, console entry points, compiled assets and local path
package discovery are therefore not provided by pytask initially. Split a complex
workspace into a single project or prepare its environment outside pytask; unsupported
layouts fail with `PYTASK-ENV-104` rather than silently producing an incomplete
environment.

## Prebuilt container images

For stronger system-level isolation, an executor can use a prebuilt Apptainer or
Singularity image:

```toml
[tool.pytask.ini_options.environments.container]
type = "image"
image = { uri = "docker://ghcr.io/org/project@sha256:...", runtime = "apptainer" }
```

Local `.sif` files are resolved relative to the project root, hashed into the
environment key, and copied into the store during preparation. Remote URIs are pulled
into `envs/<key>/image.sif` on the prepare host using a per-user cache; pin immutable
digests for reproducible remote images. Workers run
`apptainer exec --bind <snapshot>:<snapshot> --bind <project>:<project> <sif> python`,
so the image must contain the project dependencies, `pytask`, and `pytask-parallel`, and
provide `python` on its `PATH`. Apptainer must be available on the prepare host and
compute nodes; image pulls never happen in jobs. The exported host environment is
preserved inside the container.

## Errors and limits

Provisioning failures use structured `PYTASK-ENV-*`, `PYTASK-WORKSPACE-*` and
`PYTASK-STORE-*` errors with the failing phase, command output tail, log path and a
remediation hint. One provisioning failure stops the build rather than repeating the
same failure for every task. `PYTASK-ENV-104` reports unsupported environment layouts or
options rejected by pytask; stale locks and package/tool failures reported by uv or pixi
are wrapped with the tool output and log path.

Pixi activation scripts are not executed or replayed on workers; only the environment
variables and PATH prefixes returned by `pixi shell-hook` are captured. Pixi workspace
members, local path dependencies and activation scripts are rejected initially, as are
uv workspaces and `[tool.uv.sources]` path/workspace entries.

Current limits: preparation runs on the coordinator only and uses the prepare host
platform; the configured target must match that host (`PYTASK-ENV-120`).
Shared-filesystem directory environments are the default. Executors opting into
provisioning consume the same pure `RuntimeHandle` / `Activation` contract; remote host
preparation layers are added by their owning executor integrations.
Apptainer/Singularity images are a separate experimental provider described above and do
not share the uv/Pixi provider adapters.

## Managing environments with `pytask env`

The `pytask env` command group loads project configuration from `pyproject.toml`
(`[tool.pytask.ini_options]`) like `pytask build`, but never collects or executes
project tasks. Commands accept `--root`/`--path`, `--config`, and `--store` overrides
and read the project from the current directory by default. Store paths and `--store`
overrides follow the same rules as build configuration: they must resolve to a dedicated
directory (not the project root) and must not traverse symlinks inside the project.
Existing stores whose root or layout directories are symlinks, junctions or reparse
points are rejected consistently by prepare, inspect, list, doctor and clean.

```console
pytask env list [--json]
pytask env prepare [NAME]... [--dry-run] [--json]
pytask env inspect <NAME|KEY> [--json]
pytask env doctor [--no-probes] [--json]
pytask env clean [--dry-run] [--older-than 7d] [--max-size 10G] [--all] [--json]
```

- `list` reports environments (key, provider, status, size, timestamps, active
  lease/lock), source snapshots (digest, manifest entry count, archive presence), logs,
  tool caches, locks, leases and scratch files plus total usage.
- `prepare` resolves configured environment names, targets, keys, stores and paths.
  `--dry-run` only computes the plan: it invokes no subprocess, package manager, network
  request or installation, and does not create the store. Real preparation reuses the
  runtime manager, key locks and caching; failures remove partial environment
  directories while retaining logs and error details. `--store` overrides the store for
  every selected environment, including `auto`; JSON metadata and error output are
  redacted like `inspect`.
- `inspect` accepts a configured environment name, a stored environment key or a source
  snapshot digest (optionally prefixed with `env:` or `source:`). It reports metadata,
  provider, selection, key inputs, paths, readiness/corruption issues, cache-hit state,
  source map, logs and an activation summary. Activation environment variables, flags,
  URLs, query parameters and log tails have credentials redacted.
- `doctor` checks lockfile/provider detection, required tool availability, store
  permissions and writable scratch space, environment and snapshot integrity (including
  manifest digests, missing entries and extra files), prepare-host platform
  compatibility, activation paths/source maps, and worker probes. Worker probes verify
  that the interpreter/activation command exists and can import `pytask`,
  `pytask_parallel` and `cloudpickle`, plus `distributed` when a Dask executor is
  configured. Probe timeouts and runner errors are reported as failed checks rather than
  configuration errors. `--no-probes` skips only the subprocess import checks. An
  ambiguous pair of lockfiles is a warning when all configured environments pin explicit
  providers. `--store` restricts store checks and worker checks to the given store.
- `clean` removes garbage and unreferenced cached data safely. With no policy flags it
  removes partial/corrupt environments and snapshots, temporary scratch entries, stale
  locks/leases, abandoned lease/lock tombstones and old orphaned logs, while keeping
  ready environments and snapshots. Partial/corrupt entries and temporary scratch
  entries are removed whenever their category is enabled unless they are locked or
  leased (or changed during cleanup); the recent-grace window does not protect them.
  Complete environments, snapshots, caches and logs are only removed by `--older-than`,
  `--all` or `--max-size`/`--target-size`, and are always grace-protected within
  `--recent-grace`. `--older-than` selects old complete entries, `--all` selects all
  unreferenced complete entries outside the grace window, and
  `--max-size`/`--target-size` evicts the oldest eligible entries until the store fits
  the byte budget. Category flags (`--envs`, `--sources`, `--logs`, `--cache`, `--tmp`
  and their `--no-*` forms) individually enable or disable categories without changing
  other defaults. `--dry-run` performs the exact same selection without deleting
  anything. `--recent-grace` adjusts the age window that protects recently active
  complete entries.

`list`, `inspect` and `doctor` (and `prepare`/`clean`) support `--json` for scripting.
Exit code `0` means success (including a successful dry run and a healthy doctor), `1`
signals an unhealthy diagnostic or failed preparation/cleanup, and `2` signals a
configuration, validation or lookup error.

### Garbage collection safety and limits

Every process that prepares or uses a store holds a lease file in `leases/` with a
heartbeat and the protected environment keys and source digests; `RuntimeManager` renews
the lease while a build is alive and releases it on `close()`. Queued jobs can pin the
same resources through `RuntimeHandle.pin()` or `RuntimeManager.acquire_lease()`.
Preparation and snapshot creation hold per-item `env-<key>` / `source-<digest>` locks
and shared cache/scratch maintenance locks; cache and temporary deletion takes the
matching exclusive maintenance lock under the per-item lock. Lease reads, writes,
ownership-checked updates, releases and stale reaping are serialized under the store
guard so concurrent refreshes cannot resurrect or remove another owner's record. Remote
lease staleness uses the lease file's filesystem modification time rather than the
remote owner's wall clock. Cleanup takes an exclusive store cleanup lock, reaps leases
only after their TTL expires (using same-host PID liveness plus process-start tokens to
detect PID reuse when available, otherwise falling back to heartbeat/TTL), and then
re-checks leases, locks and each candidate under a non-blocking per-item lock. A
candidate whose status, size or modification time changed between scanning and locking
is skipped as recently recreated; locked, leased, recently active or currently
referenced entries are never removed. Stale lease/lock reaping failures are reported as
still active or failed rather than removed, and abandoned `.stale-*` and `.released-*`
tombstones are swept under the store guard. Cleanup only deletes paths inside the store
layout; direct symlinks, junctions or reparse points under `envs/`, `sources/`, snapshot
trees or lock/lease metadata are rejected or skipped, and entries with invalid names are
rejected or skipped. Temporary scratch cleanup and tool-cache cleanup are skipped while
active leases or maintenance locks exist; cache recency uses the newest modification
time in the cache tree. Stale locks and leases are removed only after their age
thresholds, and entries whose owner PID and start token match a live same-host process
remain protected. Cleanup cannot make an environment or snapshot referenced by a future
job safe after it has already been deleted, so jobs must acquire their lease before
cleanup can run; the TTL/recent-activity window is not a substitute for a long-lived
lease. Tool caches are only removed when `--cache` (or `include_cache=True`) is
explicitly enabled, because they can be shared by concurrent preparations. The public
API lives in `pytask_parallel.environments.management` and is re-exported from
`pytask_parallel.environments`.
