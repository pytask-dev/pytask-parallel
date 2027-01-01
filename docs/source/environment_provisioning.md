(environment-provisioning)=

# Environment provisioning

Remote executors need the right Python dependencies, the project code and the task's
declared inputs and products on the worker. pytask-parallel keeps task inputs and
products on its existing `Transport` and prepares the environment lazily on first use.
The original project directory is the working tree for local and shared execution.
Nonshared remote hosts receive a direct streamed copy; no snapshots, archives or content
hashes are created.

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
# remote_store = "~/.pytask/store"   # optional nonshared remote host store
# image = { uri = "docker://...@sha256:...", runtime = "apptainer" }
```

Local pools and threads keep using the current interpreter. `uv` selection passes the
listed `groups` and `extras` to uv. For pixi, the `default` environment is selected when
`pixi_environment` is omitted; select another declared environment explicitly. Project
manifest and lock validation are delegated to `uv` and `pixi` in locked mode. No
additional packages are installed by pytask.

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

   Native uv/Pixi environments persist across builds: in the project directory for
   local/shared builds and in the persistent remote project workspace for nonshared
   builds. pytask cleanup never removes these environments; only per-build remote run
   artifacts are removed. A failed fresh preparation removes the partial directory it
   created; pre-existing environments are left for the package manager to reconcile on
   the next preparation. Locked commands validate lock freshness and platform
   compatibility; failures are wrapped with the tool output and redacted for
   credentials. A requested target must match the preparation host (`PYTASK-ENV-120`).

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
The image build directory is owned by the build and removed on clean shutdown.

Opt-in live coverage is provided by `tests/test_environment/test_image_live.py`. It
builds a small test SIF from `tests/fixtures/apptainer/Dockerfile`, sets
`PYTASK_LIVE_APPTAINER=1` and `PYTASK_LIVE_APPTAINER_IMAGE`, and verifies build-local
image copying and cleanup, original-project binding and worker execution through the
real Apptainer/Singularity runtime. Real uv and Pixi coverage lives in
`tests/test_environment/test_live.py` and runs with `PYTASK_LIVE_UV=1` and
`PYTASK_LIVE_PIXI=1`.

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
described above and do not share the uv/Pixi provider adapters. The experimental Dask
SSH deployment requires the same absolute shared project path (including persistent
environment directories) and store paths on all SSH hosts in shared mode (see
[Dask SSH clusters](dask.md#ssh-clusters-with-shared-storage-experimental)). Its Dask
Nanny workers keep their process alive across tasks and initialize the runtime once per
process through the worker preload, then run each task through the base `TaskWorker.run`
contract. Activation path prefixes are prepended to the inherited remote worker `PATH`
rather than replacing it.

## Remote preparation helper

Remote preparation uses a high-level host boundary instead of mirroring a filesystem API
over SSH. Nonshared SSH hosts receive a direct streamed copy of the project, one helper
invocation prepares the native environment, and structured cleanup removes the build's
remote files:

```text
python -m pytask_parallel._remote sync -
python -m pytask_parallel._remote prepare -
```

The sync action first reads one JSON header with the private remote store root,
workspace root and build run id, followed by a framed sequence of project directories,
files and safe relative symlinks. Internal `.git`, `.pytask`, `.pixi`, `.venv`,
`__pycache__` and tool-cache entries are skipped by the stream and protected from
deletion. The helper acquires an exclusive workspace lock, clears stale source entries
and mirrors the project into the persistent workspace. The default workspace is
`<remote_store>/projects/<project-directory-name>`; the Dask SSH deployment option
`remote_workspace` selects an explicit POSIX path. No archive, manifest, content digest,
source snapshot cache or reuse state is created.

The prepare action runs the normal local implementation on the target host:
`RuntimeManager`, providers (`uv`, `pixi`, `image`, `existing`), the persistent synced
workspace, activation planning, source maps, private per-run status directories and
wrapper scripts. Native uv and Pixi environments live in the workspace's `.pytask/envs`
or `.pixi` directories and are reused across builds by the native package managers. Its
response returns runtime metadata, activation data, the source map, status and env-file
paths and a cleanup handle under `<remote_store>/runs/<run_id>`. Each remote host is
synchronized and prepared independently; each host keeps its own persistent workspace
and native environments across builds. A concurrent build targeting an occupied
workspace fails immediately with `PYTASK-REMOTE-204`; no leases, reference counting or
garbage collection are used, and environment cleanup is the user/package manager's
responsibility.

`PreparationHost` is deliberately small:

- `describe()` validates the helper protocol version and reports target platform, home
  and interpreter details.
- `prepare(request)` streams the project copy (and a local `.sif` image when needed),
  runs the helper, and returns a `RemotePreparedRuntime`.
- `cleanup(handle)`, `status_records(handle)` and `probe_shared(paths, token)` cover
  per-build cleanup, worker diagnostics and `filesystem = "auto"` detection.

`SSHPreparationHost` implements this boundary with the local OpenSSH client and requires
no new Python dependency on the coordinator. `SSHConfig` configures the destination and
accepts only safe OpenSSH-compatible options: `user`, `port`, `identity_file` /
additional identity files, `known_hosts_file`, `strict_host_key_checking`,
`connect_timeout`, `server_alive_interval`, `control_master`/`control_path` and extra
`options`. Batch mode, no password prompts and strict host-key checking are the
defaults; password/passphrase options are rejected and credential values are never
logged. `known_hosts = null` disables verification only for isolated test
infrastructure.

The helper interpreter defaults to `remote_python` when configured, otherwise `python3`.
It must be a compatible Python environment with `pytask-parallel` installed at the same
protocol version (`REMOTE_PROTOCOL_VERSION = 1`). For actual task execution the remote
worker interpreter must also be compatible with the coordinator's Python version because
task definitions are cloudpickled (in practice use the same Python minor version). The
helper uses the host's normal local tools (`uv`, `pixi` or the configured container
runtime). Version mismatch, invalid JSON, missing helper module or nonzero exit returns
a structured error with redacted command/output details.

By default a nonshared host derives a per-user remote store at `~/.pytask/store`;
configure an absolute or home-relative path with the environment table's `remote_store`
option or the executor's `remote_store`. Configure an explicit remote project workspace
with the Dask SSH deployment option `remote_workspace`, or use the deterministic default
`<remote_store>/projects/<project-directory-name>`. A failed sync or preparation
releases the workspace lock and removes its partial per-run artifacts while preserving
the persistent workspace and its environments. Helpers create activation environment
files with mode `0600` and remove the whole `<remote_store>/runs/<run_id>` directory
(status, activation env file, wrappers and temporary image build store) on cleanup.

At activation time the helper runs `build_activation` locally and returns the same
package/executable launch information and source roots that shared preparation uses.
`source_map` maps coordinator-style original roots (including Windows and macOS paths)
to the POSIX remote workspace using the pure helpers in `environments.source_map`.
Workers use the persistent synced remote project workspace as their working directory. A
multi-token launch prefix such as `apptainer exec ... python` or `pixi run ...` is
materialized by the helper as a POSIX wrapper under
`<remote_store>/runs/<run_id>/wrappers`; the coordinator receives only its path.

The helper receives the user's `worker_options.env` values, merges them with the
activation environment and writes the resulting payload, including that host's
activation `PATH` prefixes, to a private `activation-env` file. Dask cluster options
contain only structural bootstrap, path-prefix, status-dir and env-file-path variables,
never the activation/user environment values; workers load their own host's env file, so
host-local environment paths stay host-local.

### Remote diagnostics

Provisioning failures use structured `PYTASK-ENV-*`, `PYTASK-STORE-*` and
`PYTASK-REMOTE-*` errors. `ProvisioningError` records phase, code, message, optional
host, command, exit code, output tail and remediation hint. One provisioning failure
stops the build rather than repeating the failure for every task.

| Code                | Meaning                                                                 |
| ------------------- | ----------------------------------------------------------------------- |
| `PYTASK-REMOTE-200` | SSH helper command failed, timed out, was cancelled or could not start  |
| `PYTASK-REMOTE-201` | Remote helper missing, version mismatch, invalid response or bad action |
| `PYTASK-REMOTE-202` | Unexpected helper exception or malformed helper request                 |
| `PYTASK-REMOTE-203` | Project/image stream, workspace write or remote file operation failed   |
| `PYTASK-REMOTE-204` | Remote workspace is already locked by another build                     |
| `PYTASK-REMOTE-206` | Invalid remote path, store root or cleanup component                    |

Helper-side provider errors retain their `PYTASK-ENV-*` and `PYTASK-STORE-*` codes.
`DaskSSHDeployment.summary()` exposes redacted host, platform, remote store, preparation
and source-mapping state.

### Current limits

- Remote hosts must run Linux/POSIX with an OpenSSH server and a compatible helper
  interpreter (`pytask-parallel` installed); native Windows remote hosts are not
  supported.
- The prepare host needs the provider tool (`uv`, `pixi` or the image runtime) and, for
  private image registries, its normal configured credentials. Local `.sif` images are
  uploaded with the preparation request; remote image URIs are pulled by the image
  runtime on the helper host.
- Hosts serving one executor must have a homogeneous target platform and consistent
  remote store/activation paths. Use separate executors for heterogeneous platforms.
- Nonshared remote project workspaces and their native uv/Pixi environments persist
  across builds; cleanup removes only per-run artifacts under
  `<remote_store>/runs/<run_id>` (status, activation env file, wrappers and temporary
  image build store). Concurrent builds for the same workspace fail immediately on the
  exclusive workspace lock; stale locks after an abrupt process kill are removed
  manually. No source snapshot, archive, content hash, environment cache or garbage
  collector is kept.
- `filesystem = "shared"` assumes identically mounted absolute project and store paths
  and keeps coordinator-side preparation; `filesystem = "nonshared"`/`auto` use the
  helper protocol. `auto` selects shared only when the helper targets match the local
  platform and coordinator-created sentinel files are visible on every host.
- Provider manifest validation, local path dependencies and activation scripts are
  delegated to uv and Pixi as described above.
- The experimental `dask` executor with an SSH deployment uses the same high-level
  helper boundary for nonshared workers. Dask Nanny workers keep their process alive
  across tasks and initialize the runtime once per process through the worker preload,
  then run each task through the base `TaskWorker.run` contract.
