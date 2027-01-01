(environment-provisioning)=

# Environment provisioning

Remote executors need the right Python dependencies, the project code and the task's
declared inputs and products on the worker. pytask-parallel keeps task inputs and
products on its existing `Transport` and prepares the environment lazily on first use.
The original project directory is the working tree for local and shared execution;
pytask does not copy, archive or hash project sources.

## Requirements and selection

Worker requirements depend on the selected environment:

- `uv`: `uv` is needed where preparation runs (local machine or prepare host). Workers
  launch the prepared interpreter directly and do not need `uv`. On Unix, uv
  environments link to a base Python interpreter that must also be accessible at the
  same absolute path on workers.
- `pixi`: `pixi` is needed where preparation runs and on every worker, because workers
  launch through `pixi run`. The project and `.pixi/envs/<environment>` must be visible
  at the same absolute paths on all hosts; Pixi environments are not relocatable.
- `image`: the `apptainer` or `singularity` runtime is needed on the prepare host and
  workers.
- `existing`: workers use an already available interpreter or `remote_python`.

Prepare hosts need access to the native package caches or network; workers do not
download packages. The selected environment must contain `pytask`, `pytask-parallel`,
`cloudpickle` and the task dependencies, or the worker fails with an import error in its
job log.

During configuration validation, executors opting into automatic provisioning look for
`uv.lock` or `pixi.lock` in the project root:

- one `uv.lock` and its `pyproject.toml`: prepare a locked uv environment;
- one `pixi.lock` and its pixi manifest: prepare a locked pixi environment;
- both lockfiles: configuration fails with a structured error naming the choices;
- neither: run in the existing environment, preserving the previous behavior.

Use `environment = "existing"` on an executor to opt out explicitly. Naming `"auto"` or
`"existing"` as an environment table name is reserved. Coiled manages its own
environments and is not modified by this layer.

The user is responsible for keeping project sources, environment specifications and
installed environments stable for the duration of a build, including outstanding remote
jobs. pytask does not monitor the project, snapshot sources, fingerprint environments,
write validity markers or repair environments. Package managers own installation, reuse
and activation.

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
# store = "$SCRATCH/.pytask-store"  # temporary image preparation directory
# image = { uri = "docker://...@sha256:...", runtime = "apptainer" }
```

Local pools and threads keep using the current interpreter. `uv` selection passes the
listed `groups` and `extras` to uv. For pixi, the `default` environment is selected when
`pixi_environment` is omitted; select another declared environment explicitly. Project
manifest and lock validation are delegated to `uv` and `pixi` in locked mode. No
additional packages are installed by pytask.

The local `isolated` executor opts into automatic provisioning and therefore prepares a
uv or pixi environment when a matching lockfile exists. Set `environment = "existing"`
on it to launch isolated worker processes with the current interpreter instead. Local
pools and threads keep using the current interpreter and do not consume environment
tables. Preparation runs on the coordinator and uses the current host platform.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.isolated]
type = "isolated"
n_workers = 2
environment = "project"     # "auto" by default; "existing" opts out
```

## Prepare once per build, launch offline

1. **Configuration/detection** checks manifest and lockfile presence. Every declared
   environment is resolved here without running package managers or parsing lockfiles.

1. **Environment preparation** runs lazily once per requested environment and target in
   each build:

   - uv runs `uv sync --locked --no-install-project` in the original project root with
     `UV_PROJECT_ENVIRONMENT=.pytask/envs/<configured-name>`, passing selected groups,
     extras and an explicit `--python` request when configured. The project `.venv` is
     never used or modified.
   - pixi runs `pixi install --locked -e <environment>` in the original project root and
     uses the native `.pixi/envs/<environment>` directory. This preserves local path
     dependencies and workspace members.
   - the image provider copies a local `.sif` or pulls a remote image into a temporary
     build directory under the configured store.

   Native environments persist in the project across builds and are never removed by
   pytask. A failed fresh preparation removes the partial directory it created;
   pre-existing environments are left for the package manager to reconcile on the next
   preparation. Locked commands validate lock freshness and platform compatibility;
   failures are wrapped with the tool output and redacted for credentials. A requested
   target must match the preparation host (`PYTASK-ENV-120`).

1. **Activation** produces offline launch data:

   - uv launches the prepared interpreter directly with `VIRTUAL_ENV` and the
     environment's `PATH` prefix. `uv` is not invoked on workers.
   - pixi launches
     `pixi run --as-is --executable -e <environment> --manifest-path <manifest> <absolute-env-interpreter>`.
     `--as-is` prevents lock or environment mutation, `--executable` bypasses Pixi task
     resolution, and the absolute interpreter path ensures a missing environment fails
     instead of falling back to a host Python. Pixi activation scripts and conda
     activation are applied natively on the worker.
   - the image provider binds the original project root into the container and runs the
     configured image runtime.
   - the existing provider uses the current interpreter or a configured remote
     interpreter.

No source snapshots, archives or content hashes are created. Workers run in the original
project directory, which must be visible at the same absolute path on the coordinator
and all shared-filesystem workers. Internal paths (`.pytask`, `.pixi`, configured stores
and executor work directories) are ignored by task collection. Relative undeclared file
I/O and declared task paths keep their normal meaning.

The top-level project itself is not installed into managed environments; the project
root and optional `src/` directory are added to `PYTHONPATH`. Distribution metadata,
console entry points and compiled assets of the top-level project are therefore not
provided by pytask. Workspace and local path dependencies are handled by the native
package manager in the original project root.

The configured `store` (default `.pytask/store`) is used only for temporary image
preparation directories in this implementation; uv and pixi use their native project
locations. It does not hold package caches, environment metadata, leases or garbage
collection. On a shared filesystem the project and store must be visible at identical
absolute paths on the coordinator and compute nodes. Image build directories are owned
by the build and removed on clean shutdown unless retained for uncertain jobs.

## Local isolated workers

The local `isolated` executor consumes prepared environments through the same
`RuntimeHandle`, `Activation` and `WorkerBootstrap` contract as remote backends. On the
first submission it prepares the selected environment and keeps using the original
project root; it never runs package managers during configuration or in `capacity()`.
Each worker is a separate interpreter process started from the activation's interpreter
prefix, environment delta, import paths and identity source map. Workers initialize the
bootstrap before decoding task data and enforce the runtime identity.

Workers are reused only while their environment, activation and worker policy match. One
task runs at a time in each process. Each worker initializes its bootstrap once and then
runs each task through pytask's base `TaskWorker.run` contract; there are no core worker
lifecycle hooks or shared session cache. Missing interpreters, activation failures and
worker startup failures (including the bounded `startup_timeout`) raise structured
`ProvisioningError` failures and stop the build so the same infrastructure failure is
not repeated for every task. A crashed or killed worker is replaced on the next task
with a fresh process.

Persistent workers reuse one interpreter process across compatible tasks. Process-global
state changed by a task, including the working directory, environment variables,
`sys.path` and imported module globals, remains visible to later tasks on that worker
and is not reset between tasks. Keep such changes task-scoped or use separate builds
when tasks require fresh interpreter state. Worker job directories are private (0700 on
POSIX and current-user ACLs on Windows); ACL or platform failures stop worker startup
instead of falling back to a shared directory, and permission setup happens outside the
pool lock so one slow ACL operation does not block other admissions. For image
environments each job directory is bind-mounted into the container in addition to the
project mount. Graceful-stop timeouts, nonzero teardown exits and job-directory removal
failures are surfaced as aggregated cleanup errors rather than ignored.

In-memory `PythonNode` values and return values are transferred with cloudpickle. Plain
values and values from modules available with matching versions in both environments
transfer safely. Classes from environment-specific modules are serialized by module
reference: unpickling fails clearly in the receiver when that module is unavailable. If
a receiver has a different version of the same module, Python resolves the class by
import name, so pass paths, bytes or primitive values between incompatible environments
instead of package-specific classes.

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
`apptainer exec --bind <project>:<project> <sif> python`, so the image must contain the
project dependencies, `pytask`, and `pytask-parallel`, and provide `python` on its
`PATH`. Apptainer must be available on the prepare host and compute nodes; image pulls
never happen in jobs. The exported host environment is preserved inside the container.
Isolated workers also bind-mount their private job directory so task requests and
results can cross the container boundary. The image build directory is owned by the
build and removed on clean shutdown.

Opt-in live coverage is provided by `tests/test_environment/test_image_live.py`. It
builds a small test SIF from `tests/fixtures/apptainer/Dockerfile`, sets
`PYTASK_LIVE_APPTAINER=1` and `PYTASK_LIVE_APPTAINER_IMAGE`, and verifies build-local
image copying and cleanup, original-project binding and worker execution through the
real Apptainer/Singularity runtime. Real uv and Pixi coverage lives in
`tests/test_environment/test_live.py` and runs with `PYTASK_LIVE_UV=1` and
`PYTASK_LIVE_PIXI=1`. Isolated worker live coverage in `tests/test_isolated_live.py`
runs manually with `PYTASK_LIVE_LOCAL_ISOLATED=1`; it is not part of scheduled CI.

## Errors and limits

Provisioning failures use structured `PYTASK-ENV-*` and `PYTASK-STORE-*` errors with the
failing phase, command output tail and remediation hint. One provisioning failure stops
the build rather than repeating the same failure for every task. Lock freshness and
project validation errors reported by uv or pixi are wrapped with tool output and
redacted for credentials.

Current limits: preparation runs on the execution host and uses that host's platform;
the project must be visible at identical absolute paths for shared-filesystem executors.
Native uv and Pixi environments are persistent project directories owned by the package
manager; concurrent builds modifying the same environment are outside pytask's
guarantees. Pixi activation scripts are executed by `pixi run` on workers as normal Pixi
behavior. Executors opting into provisioning consume the same pure `RuntimeHandle` /
`Activation` contract; remote host preparation layers are added by their owning executor
integrations. Apptainer/Singularity images are a separate experimental provider
described above and do not share the uv/Pixi provider adapters.
