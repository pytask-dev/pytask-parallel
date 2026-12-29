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

- one `uv.lock` and its `pyproject.toml`: prepare a frozen uv environment;
- one `pixi.lock` and its pixi manifest: prepare a frozen pixi environment;
- both providers or multiple pixi environments without an explicit choice: configuration
  fails with a structured error naming the choices (there is no interactive prompt);
- neither: run in the existing environment, preserving the previous behavior.

Use `environment = "existing"` on an executor to opt out explicitly. Naming `"auto"` or
`"existing"` as an environment table name is reserved. Coiled manages its own
environments and is not modified by this layer.

## Configuration

Only executor plugins that register environment support can consume a named environment.
Set `environment = "project"` on such an executor to select the example below. Defining
the table alone does not launch a worker or change existing executors.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "auto"                # auto | uv | pixi | image
# groups = ["test"]          # uv dependency groups (default includes dev)
# extras = ["plotting"]      # optional uv extras
# pixi_environment = "default"
# python = "3.12"
# store = "$SCRATCH/.pytask-store"
# image = { uri = "docker://...@sha256:...", runtime = "apptainer" }

[tool.pytask.ini_options.workspace]
sync = true                  # automatic snapshots (managed envs); false disables
# exclude = ["data/**"]

```

Local pools and threads keep using the current interpreter. `uv` selection uses the
project defaults plus the listed `groups` and `extras`. For pixi, the implicit `default`
environment always exists; if `[environments]` declares any additional environment,
choose one with `pixi_environment`. Preparation runs on the coordinator and uses the
current host platform. The prepared environment is exactly the frozen lockfile
environment; no additional packages are installed afterward.

## Prepare once, activate offline

1. **Configuration/detection** reads `pyproject.toml`/`pixi.toml` and the lockfile
   without running package managers. Every declared environment is resolved here, even
   if no task uses it.
1. **Source snapshot** lazily hashes and archives the working tree (tracked, staged,
   unstaged and untracked files, respecting ignore rules) into a content-addressed
   `sources/<digest>/tree` directory on first submission. Configured store and executor
   scratch directories inside the project are excluded automatically.
1. **Preparation** validates the lock (`uv lock --check` / `pixi lock --check`) and
   materializes the environment at its final path under `envs/<key>/`. Preparation uses
   the live project manifests; the environment key covers the lock digest, relevant
   manifest fields, selection, host target platform, Python, runtime versions and image
   identity - not the source code. Each build checks lock freshness once per requested
   environment, including cache hits. Valid cache hits skip installation. Container
   mounts are chosen at activation so a reused image sees the current snapshot. A live
   lock refreshes a heartbeat and is never stolen, even if preparation takes longer than
   the lock timeout; ownerless or expired locks are reaped after a short grace period.
1. **Activation** is pure data: interpreter/container command prefix, environment
   variable delta, `PYTHONPATH` and `source_map`. It never invokes `uv`, `pixi`,
   `conda`, `pip` or `apptainer pull` on compute nodes.

Prepared environments, caches and snapshots live in the configured store (default
`.pytask/store`, relative to the project root). The store also contains tool caches
(`cache/uv`, `cache/pixi`, `pixi-home`, `apptainer-cache`) and logs at `logs/<key>.log`;
logs are retained when preparation fails and the partial environment is removed. The
store is per-user and grows without automatic garbage collection; delete old keys
manually or point `store` at scratch space. On a shared filesystem, the store must be
visible at the same absolute path on the coordinator/submission host and compute nodes.
On Unix, uv environments link to a base Python interpreter that must also be accessible
at the same path on compute nodes. Local image files configured inside the project are
excluded from source snapshots; Pixi activation script contents contribute to the
environment key.

## Project code

Snapshots freeze the code used for a build. Workers import from the snapshot instead of
reading live project files, and traceback frames are remapped to the snapshot so source
excerpts match the frozen code. The worker's working directory remains the live project
root, so relative undeclared file I/O and declared task paths keep their normal meaning
on shared storage. Source-only changes create a new snapshot but reuse the prepared
dependency environment.

The snapshot does not install project/workspace/local path packages into the
environment; their import roots are added to `PYTHONPATH` instead. Distribution
metadata, console entry points, and compiled assets built by local packages are
therefore not installed in the prepared environment.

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
same failure for every task. A lockfile changed without relocking fails before
preparation with an actionable relock hint.

Pixi activation scripts are copied into the preparation context so `pixi shell-hook` can
inspect them, but script effects are not replayed on workers; only the captured
environment variables and PATH entries are activated. Pixi workspace members and local
path dependencies that are not copied into the preparation context must be expressible
through the source snapshot.

Current limits: preparation runs on the coordinator only and uses the prepare host
platform; shared-filesystem directory environments are the default. Executors
opting into provisioning consume the same pure `RuntimeHandle` / `Activation`
contract; remote host preparation layers are added by their owning executor
integrations.
