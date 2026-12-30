(environment-provisioning)=

# Environment provisioning

Remote executors need three separate things on the worker: the right Python
dependencies, the current project code (including uncommitted edits), and the task's
declared input/product files. pytask-parallel keeps the last one on its existing
`Transport` and prepares the other two lazily on first use.

## Requirements and selection

Prepare host requirements: `uv` for uv projects, `pixi` for pixi projects, and the
matching `apptainer` or `singularity` binary for image environments. Preparation needs
network access unless the native package caches are already populated; workers only need
the shared working directory, source snapshot and activation paths. The locked
environment (or image) must contain `pytask`, `pytask-parallel`, and `cloudpickle` so a
worker can start; otherwise the worker fails with an import error in its job log.

During configuration validation, executors opting into automatic provisioning look for
`uv.lock` or `pixi.lock` in the project root:

- one `uv.lock` and its `pyproject.toml`: prepare a locked uv environment;
- one `pixi.lock` and its pixi manifest: prepare a locked pixi environment;
- both lockfiles: configuration fails with a structured error naming the choices;
- neither: run in the existing environment, preserving the previous behavior.

Use `environment = "existing"` on an executor to opt out explicitly. Naming `"auto"` or
`"existing"` as an environment table name is reserved. Coiled manages its own
environments and is not modified by this layer.

pytask owns environment selection, source snapshots, activation and traceback mapping.
Dependency provisioning, validation, installation, interpreter discovery and package
caching are delegated to `uv` and `pixi`. pytask does not fingerprint manifests or
lockfiles, keep a persistent installation cache, repair cached environments, or parse
lockfiles. Each build uses native locked commands in isolated build directories.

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
are installed afterward. Project-manifest validation is delegated to `uv` and `pixi`;
failures are reported with the tool output. uv sync runs against the project root. The
pixi adapter copies only the manifest and lockfile into its isolated build context, so
projects that require additional files, workspace members or local path dependencies are
validated by pixi against that context and may fail rather than silently producing an
incomplete environment. Pixi activation scripts are not replayed on workers; if pixi
reports activation scripts in its frozen shell hook, preparation fails with
`PYTASK-ENV-104`.

## Prepare once per build, activate offline

1. **Configuration/detection** checks manifest and lockfile presence. Every declared
   environment is resolved here, even if no task uses it, without running package
   managers or parsing lockfiles.

1. **Source snapshot** lazily hashes and archives the working tree (tracked, staged,
   unstaged and untracked files, respecting ignore rules) into a content-addressed
   `sources/<digest>/tree` directory on first submission. Configured stores and executor
   scratch directories inside the project are excluded automatically. Source snapshots
   are independent of environment preparation and reused when their manifest digest
   matches.

1. **Environment preparation** happens lazily once per build for each requested
   environment and target, in a private build directory under `<store>/builds/` owned by
   that build:

   - uv runs `uv sync --locked --no-install-project` into the build directory's isolated
     environment, passing selected groups, extras and an explicit `--python` request
     when configured;
   - pixi copies the manifest and `pixi.lock` into a private context directory inside
     the build directory, runs `pixi install --locked -e <environment>`, and obtains the
     environment variables and PATH prefixes from
     `pixi shell-hook --json --frozen --offline -e <environment>`;
   - the image provider copies a local `.sif` or pulls a remote image into the build
     directory.

   The native tools use their normal user package caches. Their locked modes validate
   lock freshness and package/platform compatibility; failures are wrapped with the tool
   output. A requested target must match the preparation host (`PYTASK-ENV-120`). When
   the build shuts down, build directories owned by that build are removed unless the
   owning executor must retain them because queued or uncertain jobs still reference
   them. Environments are not reused across builds; a new build invokes the native
   locked command again. Source snapshots remain content-addressed artifacts; they are
   published atomically only after their tree, manifest and archive are complete.

1. **Activation** is pure data: interpreter/container command prefix, environment
   variable delta, `PYTHONPATH` and `source_map`. It never invokes `uv`, `pixi`,
   `conda`, `pip` or `apptainer pull` on compute nodes.

The configured `store` (default `.pytask/store`, relative to the project root) holds
source snapshots and short-lived per-build directories (`builds/`) and locks. It does
not hold pytask-managed package caches, environment metadata, leases or garbage
collection. Short source-snapshot publication locks use OS advisory file locks; on a
shared filesystem the store must be visible at the same absolute path on the
coordinator/submission host and compute nodes and the filesystem must support those
locks. On Unix, uv environments link to a base Python interpreter that must also be
accessible at the same path on compute nodes. Local image files configured inside the
project are excluded from source snapshots.

## Project code

Snapshots freeze the code used for a build. Workers import from the snapshot instead of
reading live project files, and traceback frames are remapped to the snapshot so source
excerpts match the frozen code. The worker's working directory remains the live project
root, so relative undeclared file I/O and declared task paths keep their normal meaning
on shared storage. Source-only changes create a new snapshot without changing the
prepared dependency environment within the same build.

The snapshot does not install the top-level project itself into the environment; the
project root and optional `src/` directory are added to `PYTHONPATH` instead.
Distribution metadata, console entry points and compiled assets of the top-level project
are therefore not provided by pytask. Dependency layouts such as workspaces and local
path dependencies follow the behavior of the native tool in the preparation context
described above.

## Prebuilt container images

For stronger system-level isolation, an executor can use a prebuilt Apptainer or
Singularity image:

```toml
[tool.pytask.ini_options.environments.container]
type = "image"
image = { uri = "docker://ghcr.io/org/project@sha256:...", runtime = "apptainer" }
```

Local `.sif` files are resolved relative to the project root and copied into the build
directory during preparation. Remote URIs are pulled into the build directory on the
prepare host; pin immutable digests for reproducible remote images. Workers run
`apptainer exec --bind <snapshot>:<snapshot> --bind <project>:<project> <sif> python`,
so the image must contain the project dependencies, `pytask`, and `pytask-parallel`, and
provide `python` on its `PATH`. Apptainer must be available on the prepare host and
compute nodes; image pulls never happen in jobs. The exported host environment is
preserved inside the container. The image build directory is owned by the build and
removed on clean shutdown.

Opt-in live coverage is provided by `tests/test_environment/test_image_live.py` and the
`apptainer-live` job in the `infrastructure` workflow. It builds a small test SIF from
`tests/fixtures/apptainer/Dockerfile`, sets `PYTASK_LIVE_APPTAINER=1` and
`PYTASK_LIVE_APPTAINER_IMAGE`, and verifies snapshot isolation, build-local image
copying and cleanup, and worker execution through the real Apptainer/Singularity
runtime. Real uv and Pixi coverage lives in `tests/test_environment/test_live.py` and
runs with `PYTASK_LIVE_UV=1` and `PYTASK_LIVE_PIXI=1`.

## Errors and limits

Provisioning failures use structured `PYTASK-ENV-*`, `PYTASK-WORKSPACE-*` and
`PYTASK-STORE-*` errors with the failing phase, command output tail and a remediation
hint. One provisioning failure stops the build rather than repeating the same failure
for every task. Lock freshness and project validation errors reported by uv or pixi are
wrapped with the tool output and redacted for credentials.

Current limits: preparation runs on the execution host and uses that host's platform;
the source store must be shared at identical absolute paths for shared-filesystem
executors. Shared-filesystem directory environments are the default. Executors opting
into provisioning consume the same pure `RuntimeHandle` / `Activation` contract; remote
host preparation layers are added by their owning executor integrations.
Apptainer/Singularity images are a separate experimental provider described above and do
not share the uv/Pixi provider adapters.
