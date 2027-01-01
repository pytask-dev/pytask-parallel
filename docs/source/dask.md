# Dask

For the experimental engine, see
[Dask destinations](experimental_execution.md#dask-destinations). The settings below
describe the legacy engine.

```{caution}
The legacy Dask backend requires workflow code organized in a
package due to how pytask imports your code and dask serializes task functions
([issue](https://github.com/dask/distributed/issues/8607)).
```

Dask is a flexible library for parallel and distributed computing. You probably know it
from its {class}`dask.dataframe` that allows lazy processing of big data. Here, we use
distributed that provides an interface similar to {class}`concurrent.futures.Executor`
to parallelize our execution.

There are a couple of ways in which we can use dask.

## Local

Using dask as the parallel backend will launch a {class}`distributed.LocalCluster` with
processes on your local machine.

`````{tab-set}
````{tab-item} CLI
```console
pytask --parallel-backend dask -n 2
```
````
````{tab-item} Configuration
```toml
[tool.pytask.ini_options]
parallel_backend = "dask"
n_workers = 2
```
````
`````

## Local or Remote - Connecting to a Scheduler

It is also possible to connect to an existing scheduler and use it to execute tasks. The
scheduler can be launched on your local machine or in some remote environment. It also
has the benefit of being able to inspect the dask dashboard for more information on the
execution.

Start by launching a scheduler in some terminal on some machine.

```console
dask scheduler
```

After the launch, the IP of the scheduler will be displayed. Copy it. Then, open more
terminals to launch as many dask workers as you like with

```console
dask worker <scheduler-ip>
```

Finally, write a function to build the dask client and register it as the backend.

```{important}
Place the following code in any module that will be imported when you are executing
pytask. For example, the `src/project/config.py` in your project, the
`src/project/__init__.py` or the task module directly.
```

```python
from pytask_parallel import ParallelBackend
from pytask_parallel import registry
from concurrent.futures import Executor
from dask.distributed import Client


def _build_dask_executor(n_workers: int) -> Executor:
    return Client(address="<scheduler-ip>").get_executor()


registry.register_parallel_backend(ParallelBackend.DASK, _build_dask_executor)
```

You can also register it as the custom executor using
{obj}`pytask_parallel.ParallelBackend.CUSTOM` to switch back to the default dask
executor quickly.

```{seealso}
You can find more information in the documentation for
[`dask.distributed`](https://distributed.dask.org/en/stable/).
```

## Remote

You can learn how to deploy your tasks to a remote dask cluster in
[this guide](https://docs.dask.org/en/stable/deploying.html). They recommend using
coiled for deployment to cloud providers.

[coiled](https://www.coiled.io/) is a product built on top of dask that eases the
deployment of your workflow to many cloud providers like AWS, GCP, and Azure.

If you want to run the tasks in your project on a cluster managed by coiled read
{ref}`this guide <coiled-clusters>`.

Otherwise, follow the instructions in
[dask's guide](https://docs.dask.org/en/stable/deploying.html).

(ssh-clusters-with-shared-storage-experimental)=

## SSH clusters: shared and nonshared hosts (experimental)

Use the named experimental `dask` executor with a nested `deployment.type = "ssh"` to
start a {class}`distributed.SSHCluster` lazily on the first submitted task. All Dask
destinations (local, external address/client and SSH) share one submission backend for
serialization, task keys, futures, cancellation and result handling. Each deployment
supplies its client and invocation through an explicit ownership context: owned clusters
and address clients are closed by the backend, while caller-owned clients (passed
directly or as `client = "current"`) are never closed.

The first entry in `hosts` runs the scheduler; every remaining entry runs one or more
Dask Nanny workers. Shared and execution host roles are explicit: only configured
preparation hosts receive environment/workspace preparation, while worker hosts execute
tasks. In shared mode, all machines must mount the project directory, the configured
environment store and any declared task inputs or products at the same absolute paths.
Coordinator and workers must also run on compatible operating systems and Python
platforms. In nonshared mode, remote hosts need only be reachable over SSH and provide
the required preparation tools. Provisioning, helper capability checks, workspace
uploads and SSH are never attempted while configuring executors or reporting capacity.

Install the optional `distributed` and `asyncssh` packages on the coordinator. Remote
interpreters must contain `distributed`, `pytask` 0.7.2 or newer, `pytask-parallel` and
`cloudpickle` (and any task dependencies). The backend uses distributed's SSHCluster, so
real remote hosts also need working SSH authentication and key configuration.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.cluster]
type = "dask"
n_workers = 4                               # total workers and admission limit
transport = "direct"                        # shared default; staged for nonshared/auto

[tool.pytask.ini_options.executors.cluster.deployment]
type = "ssh"
hosts = ["login1", "node1", "node2"]
connect_options = { username = "alice", known_hosts = "/home/alice/.ssh/known_hosts" }
filesystem = "shared"                       # shared | nonshared | auto
remote_python = "/shared/venv/bin/python"   # optional with a prepared environment
remote_store = "~/.scratch/pytask-store"    # optional; nonshared/auto only
remote_workspace = "~/projects/research"    # optional explicit persistent workspace
worker_options = { nthreads = 1 }
worker_class = "distributed.Nanny"
worker_start_timeout = 60                  # seconds for workers to become ready
```

- `hosts` is a nonempty list of host strings with a scheduler host followed by at least
  one worker host. `connect_options` is one dict for all hosts or one dict per entry in
  `hosts`. For `filesystem = "shared"`, options are passed unchanged to asyncssh. For
  `nonshared`/`auto`, the supported OpenSSH-mapped subset is `username`, `port`,
  `client_keys` (a path or list of paths), `known_hosts` (path or `null`),
  `connect_timeout`, `login_timeout` and `keepalive_interval`; password/passphrase
  authentication and unsupported asyncssh options are rejected with
  `PYTASK-DASK-SSH-007` rather than silently ignored. Credential values are never
  logged. Host key checking defaults to strict `StrictHostKeyChecking=yes`; configure a
  pinned `known_hosts` file (or a trusted default OpenSSH known_hosts file) for
  production hosts. Passing `known_hosts = null` explicitly disables host key
  verification and is intended only for isolated test infrastructure, never for
  untrusted networks. Control characters are rejected in identity, known_hosts,
  control-path and home paths.
- `filesystem = "shared"` is the default and preserves the shared-storage behavior:
  coordinator and workers mount the project, store and declared task paths at identical
  absolute paths and run compatible OS/Python platforms. The coordinator prepares the
  environment in the original project directory; no remote host is probed during
  construction. `direct` transport remains the default and direct or staged payloads are
  supported.
- `filesystem = "nonshared"` uses a high-level preparation helper on each remote
  preparation host (`python -m pytask_parallel._remote`). The coordinator streams a
  direct copy of the project (and a local `.sif` image if needed) over SSH; the helper
  runs the normal local environment/workspace implementation (providers, persistent
  native uv/Pixi environments inside the persistent remote project workspace, activation
  and wrappers) and returns the prepared runtime/source-map/status/env-file paths.
  Remote paths are used in activation, `WorkerBootstrap` and `source_map`, so a macOS or
  Windows coordinator can prepare and distribute a workspace to Linux workers.
  `remote_store` overrides the remote store root (also configurable via the environment
  table's `remote_store`); otherwise it derives a per-user `~/.pytask/store` on each
  host. `remote_workspace` optionally sets an explicit POSIX workspace path; otherwise
  the workspace defaults to `<remote_store>/projects/<project-directory-name>`.
  Nonshared hosts need a POSIX login shell, OpenSSH, the required provider tools (`uv`,
  `pixi` or the image runtime) and a compatible Python interpreter with
  `pytask-parallel` installed for the helper. The helper interpreter defaults to
  `remote_python` when configured, otherwise `python3`; protocol version mismatches fail
  with `PYTASK-REMOTE-201`. No project archive, manifest, content digest or remote cache
  is created.
- `filesystem = "auto"` queries helper `describe()` lazily and selects `shared` only
  when every host has a compatible OS, architecture, libc and Python implementation and
  can see coordinator-created sentinel files at the same project and configured
  environment store paths. Otherwise it selects `nonshared`; configuring `remote_store`
  also selects `nonshared` so the explicit store is never silently ignored. Auto
  defaults to staged `inline` transport because nonshared paths are not visible on
  workers; explicit `transport = "direct"` is rejected at initialization if auto
  resolves to nonshared.
- `n_workers` is the total number of Nanny workers and the executor's fixed admission
  limit. It must be a positive integer that divides evenly across the worker hosts, so
  each worker host starts `n_workers // (len(hosts) - 1)` Nannies. It defaults to one
  worker per worker host. Set `n_workers` on the executor, not in `worker_options`.
- `remote_python` is the Python executable on the SSH hosts, as one string for all hosts
  or a list matching `hosts` (including the scheduler entry). With a managed environment
  in shared mode it is derived from activation; with a managed environment in nonshared
  mode it is derived from the remote activation returned by the helper (multi-token
  launch prefixes such as container images or Pixi get a POSIX wrapper written by the
  helper in the remote store). It is required when no prepared environment supplies an
  interpreter, including `environment = "existing"`; the coordinator's `sys.executable`
  is never assumed to exist remotely. When set for nonshared preparation, it is also the
  default helper interpreter; otherwise `python3` is invoked with a compatible
  `pytask-parallel` installation. Use an absolute remote path or a command name on the
  remote `PATH`; a leading `~` is rejected because remote shells do not expand it in the
  quoted command. Values are shell-quoted before SSHCluster uses them.
- `worker_class` defaults to `distributed.Nanny`. A custom value must name an importable
  `distributed.Nanny` subclass so crashed workers restart with the same runtime and
  preload. Other worker classes are rejected. The class must be importable both in the
  coordinator environment for validation and in the remote worker environment.
- `worker_options` and `scheduler_options` are passed through to SSHCluster.
  `worker_options` may set normal Dask options such as `nthreads` or `memory_limit`,
  plus additional preload modules and environment variables. The backend reserves
  `n_workers`, `env`, `preload` and `preload_argv`: it merges its runtime preload and
  activation environment into them. Explicit user environment variables are merged
  first; activation variables override conflicting user keys. Activation import roots
  are prepended to a user `PYTHONPATH`. Only the runtime's environment delta and
  explicit user variables are sent, not the coordinator's unrelated environment or
  credentials. Those environment values are written to a private (mode `0600`)
  activation-env file in the shared or remote store and loaded by the pytask worker
  preload; only structural bootstrap, path-prefix, status-directory and env-file-path
  variables are placed in `worker_options.env`. Other `worker_options` and
  `scheduler_options` values are still serialized into the remote `dask_spec --spec`
  command line, so do not place secrets in them; prefer SSH keys or an agent for
  authentication.
- `worker_start_timeout` defaults to 60 seconds and bounds how long initialization waits
  for the requested number of Dask workers to register before raising
  `ProvisioningError`.

### Environments and activation

A `dask` executor with `deployment.type = "ssh"` resolves its environment policy from
that deployment configuration and defaults to `environment = "auto"`; local and external
Dask deployments leave provisioning to the caller. If the project contains a single
`uv.lock` or `pixi.lock` and manifest, the first submission prepares the native
environment once per build. In shared mode the coordinator prepares in the original
project directory and exposes the same shared project and environment paths to workers;
workers run in the original project directory. In nonshared mode each remote preparation
host mirrors the project into a persistent remote workspace over SSH, prepares the
native environment inside that workspace so uv/Pixi reuse it across builds, and runs
workers from the synced project path. Neither mode creates source snapshots, archives,
content digests or remote caches. An image or multi-token environment creates a POSIX
wrapper script that runs the activated command and forwards arguments to the Nanny
command; in shared mode the wrapper lives in the shared store, while in nonshared mode
it is written under the remote store's `runs/<run_id>/wrappers` directory. Use
`environment = "existing"` on the executor to opt out of managed provisioning and set
`remote_python` explicitly.

Worker preloads prepare and verify the runtime and required packages before any task
data is unpickled. Workers keep the remote interpreter's own `sys.path` and prepend the
project import roots. `WorkerBootstrap` identity includes the build-scoped environment
identity, workspace path, remote store/host worker set and target platform, activation
environment/paths, source map and working directory, so incompatible hosts cannot share
a runtime id. Traceback frames are remapped through `source_map` (coordinator original
paths to remote workspace paths); coordinator-side source lookup falls back to original
project files when a worker path is not locally available.

### Remote workspace synchronization and source maps

Nonshared hosts mirror the project into a persistent remote working directory without
archives, manifests, content hashes or cached source trees. By default the workspace is
`<remote_store>/projects/<project-directory-name>`; configure an explicit POSIX path
with the deployment option `remote_workspace` (for example
`/home/user/projects/research`). The coordinator streams directories, files and safe
relative symlinks to the helper, which validates paths, clears stale source entries and
writes the mirror into the workspace. Internal `.git`, `.pytask`, `.pixi`, `.venv`,
`__pycache__` and tool-cache entries are skipped by the stream and protected from
deletion, so persistent uv/Pixi environments survive synchronization. A simple exclusive
workspace lock fails immediately with `PYTASK-REMOTE-204` if another build currently
uses the workspace; an interrupted sync releases its lock and the next build
resynchronizes the mirror. `source_map` maps coordinator paths (including macOS and
Windows paths) to POSIX remote workspace paths for nested/relative files with traversal
guards; `map_source_path`, `unmap_source_path` and `source_map_candidates` are pure
lexical helpers. The helper creates private per-run status, activation-env and wrapper
artifacts under `<remote_store>/runs/<run_id>`. Cleanup removes only `runs/<run_id>`
(status, activation env file, wrappers and temporary image build store) and releases the
workspace lock; the persistent project workspace and its native uv/Pixi environments
remain and are owned by the user/package managers.

The backend never replaces the remote `PATH` with the coordinator's path. Activation
path prefixes are passed separately and prepended inside the worker (and inside
multi-token wrapper scripts) to the inherited remote `PATH`, or to a user-supplied
`worker_options.env["PATH"]`. Project import roots are included in the worker
`PYTHONPATH` even for `environment = "existing"`/no-runtime setups. The pytask worker
preload runs before user preload modules: at import time it adds the bootstrap import
roots to `sys.path` and prepends activation path prefixes, so user preload modules
located in the project root can be imported; its `dask_setup` then initializes the full
runtime and package verification, followed by user preload `dask_setup` hooks.

### Transports

`transport` defaults to `"direct"` for `filesystem = "shared"`: tasks read and write
declared paths directly on the shared filesystem at their original paths. Set
`transport = "inline"` to stage declared inputs and products through pytask's inline
transport using temporary worker directories, or set it to a named transport configured
under `[tool.pytask.ini_options.transports]` (for example a `shared` mount map with an
`inline` literal fallback or a named fallback). For `filesystem = "nonshared"` and
`"auto"`, the default is `"inline"`: declared inputs and products are staged through
pytask's transport machinery into temporary worker directories and restored on the
coordinator. Named transports configured under `[tool.pytask.ini_options.transports]`
also work, but explicit `transport = "direct"` is rejected with `PYTASK-DASK-SSH-006`
because coordinator paths are not visible on nonshared workers. Direct and staged tasks
both travel through `WorkerInvocation`, which checks runtime identity before
deserializing task bytes or staged payloads. Project synchronization is independent of
task input/product transport.

### Reusable worker processes

Dask Nanny keeps each worker process alive across task submissions. The worker preload
initializes the runtime once per process and verifies packages and shared paths before
any task is decoded. Each task invocation runs through `WorkerInvocation`, which checks
runtime identity before decoding task bytes or staged payloads and calls pytask's base
`TaskWorker.run` contract in that worker process. There is no core worker session cache,
worker lifecycle hook registry or setup/teardown resource layer; the backend owns
process lifetime and direct and staged tasks both use the same invocation path. A
restarted worker starts a fresh process that reruns the preload.

### Multi-host behavior

In nonshared/auto mode, worker hosts must present a consistent preparation target,
activation environment contract, source map, remote store root and workspace path so one
cluster runtime can serve them; host-local environment roots are normalized during
comparison and each host receives its own activation env file with its own activation
`PATH` prefixes. Incompatible worker hosts fail with `PYTASK-DASK-SSH-007` before
cluster creation and name the offending hosts. Use homogeneous worker hosts or separate
`dask` executors with SSH deployments for heterogeneous platforms. The scheduler host is
probed and, when no explicit `remote_python` is supplied for a managed environment,
prepared for its own interpreter entry.

### Diagnostics and limits

Workers run with `distributed.Nanny`, so a crashed worker is restarted with the same
bootstrap and activation environment; the restarted worker reruns the preload and
recovers. Each worker publishes a small preload status record during startup: shared
mode uses the shared store's `dask-ssh/status/<build-id>` directory, while nonshared
mode writes under each remote host's `<remote_store>/runs/<run_id>/status` and reads
status records over SSH. Startup and verification failures raise a structured
`ProvisioningError` that includes the configured hosts, worker addresses, preload
failure tails when available, and a remediation hint; the build stops on the first
provisioning error instead of retrying every task. Status directories and generated
shared activation wrappers are removed on clean shutdown and after failed
initialization.

Remote-specific failures preserve structured diagnostics: `PYTASK-REMOTE-200`
connect/command failures, `PYTASK-REMOTE-201` helper unavailability/version/invalid
response errors, `PYTASK-REMOTE-203` upload/write failures, `PYTASK-REMOTE-204` busy
workspace locks and `PYTASK-REMOTE-206` remote path/store validation issues. Helper-side
provider errors retain their `PYTASK-ENV-*` and `PYTASK-STORE-*` codes.
`PYTASK-DASK-SSH-006` reports transport rejections and `PYTASK-DASK-SSH-007` reports
remote configuration or multi-host consistency problems.

The executor closes its owned client and SSHCluster on shutdown or partial startup
failure; a second shutdown is safe, and caller-owned clients are never closed. Failed
startup never inspects or stops process-global distributed LoopRunner loops, so
unrelated clients keep running. Nonshared status directories, activation env files and
wrappers are created by the remote helper and removed through its cleanup operation on
shutdown or failed startup; multi-host diagnostics redact environment values. Tests
exercise the backend with distributed's `LocalCluster`, a fake SSHCluster/client harness
and the real remote helper subprocess, plus opt-in live SSH tests in
`tests/test_dask_ssh_live.py`. No unit test contacts external machines. Live SSH hosts
require `asyncssh`, a working OpenSSH client and server configuration; multi-token
activation wrappers are POSIX shell scripts, so image environments require POSIX remote
workers. Nonshared remote hosts need provider tools and a compatible helper Python
interpreter with `pytask-parallel` installed; task code is cloudpickled, so use a
compatible remote worker Python version (in practice the same minor version as the
coordinator). Nonshared remote project workspaces and their native uv/Pixi environments
persist across builds; cleanup removes only `runs/<run_id>` artifacts (status, wrappers
and temporary image builds), and environment cleanup remains the user/package manager's
responsibility. Concurrent builds targeting the same workspace fail immediately on the
exclusive workspace lock. Shared mode assumes identical absolute paths without verifying
mounts over the network.
