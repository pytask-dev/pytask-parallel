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

## SSH clusters with shared storage (experimental)

Use the named experimental `dask` executor with a nested `deployment.type = "ssh"` to
start a {class}`distributed.SSHCluster` lazily on the first submitted task. All Dask
destinations (local, external address/client, and SSH) share one submission backend for
serialization, task keys, futures, cancellation and result handling. Each deployment
supplies its client and invocation through an explicit ownership context: locally
created clusters and address clients are closed by the backend, while a caller-owned
client (passed directly or as `client = "current"`) is never closed. The first entry in
`hosts` runs the scheduler; every remaining entry runs one or more Dask Nanny workers.
All machines must mount the project directory, the configured environment store and any
declared task inputs or products at the same absolute paths. Coordinator and workers
must also run on compatible operating systems and Python platforms. Provisioning and SSH
are never attempted while configuring executors or reporting capacity.

Install the optional `distributed` and `asyncssh` packages on the coordinator. Remote
interpreters must contain `distributed`, `pytask` 0.7.2 or newer, `pytask-parallel` and
`cloudpickle` (and any task dependencies). The backend uses distributed's SSHCluster, so
real remote hosts also need working SSH authentication and key configuration.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.cluster]
type = "dask"
n_workers = 4                              # total workers and admission limit
transport = "direct"                       # direct | inline | named transport

[tool.pytask.ini_options.executors.cluster.deployment]
type = "ssh"
hosts = ["login1", "node1", "node2"]
connect_options = { username = "alice" }
remote_python = "/shared/venv/bin/python"   # optional with a prepared environment
worker_options = { nthreads = 1 }
worker_class = "distributed.Nanny"
worker_start_timeout = 60                  # seconds for workers to become ready
```

- `hosts` is a nonempty list of host strings with a scheduler host followed by at least
  one worker host. `connect_options` is one asyncssh options dict for all hosts or one
  dict per entry in `hosts`. Configure host key verification for production hosts;
  `known_hosts = null` disables verification and should be limited to isolated tests.
- `n_workers` is the total number of Nanny workers and the executor's fixed admission
  limit. It must be a positive integer that divides evenly across the worker hosts, so
  each worker host starts `n_workers // (len(hosts) - 1)` Nannies. It defaults to one
  worker per worker host. Set `n_workers` on the executor, not in `worker_options`.
- `remote_python` is the Python executable on the SSH hosts, as one string for all hosts
  or a list matching `hosts` (including the scheduler entry). It is required when no
  prepared environment supplies an interpreter, including `environment = "existing"`;
  the coordinator's `sys.executable` is never assumed to exist on remote hosts. With a
  managed environment, the interpreter is derived from the environment activation. Use
  an absolute remote path or a command name on the remote `PATH`; a leading `~` is
  rejected because remote shells do not expand it in the quoted command. Values are
  shell-quoted before SSHCluster uses them.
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
  activation-env file in the shared store and loaded by the pytask worker preload; only
  structural bootstrap, path-prefix, status-directory and env-file-path variables are
  placed in `worker_options.env`. Other `worker_options` and `scheduler_options` values
  are still serialized into the remote `dask_spec --spec` command line, so do not place
  secrets in them; prefer SSH keys or an agent for authentication.
- `worker_start_timeout` defaults to 60 seconds and bounds how long initialization waits
  for the requested number of Dask workers to register before raising
  `ProvisioningError`.

### Environments and activation

A `dask` executor with `deployment.type = "ssh"` resolves its environment policy from
that deployment configuration and defaults to `environment = "auto"`; local and external
Dask deployments leave environment provisioning to the caller. If the project contains a
single `uv.lock` or `pixi.lock` and manifest, the first submission prepares that frozen
environment and a content-addressed source snapshot on the coordinator, then exposes the
same shared store and project paths to the workers. An image environment creates a small
POSIX wrapper script in the shared store that runs the activated container command and
forwards arguments to the Nanny command. Use `environment = "existing"` on the executor
to opt out of provisioning; then set `remote_python` explicitly. The worker preload
prepares the runtime and verifies the required packages and shared paths before any task
data is unpickled. Workers keep the remote interpreter's own `sys.path` and prepend the
project or source snapshot import roots, so task modules and project helpers import on
the remote hosts. Workers run task imports from the same source snapshot and remap
traceback source paths like other provisioned executors.

The backend never replaces the remote `PATH` with the coordinator's path. Activation
path prefixes are passed separately and prepended inside the worker (and inside
multi-token wrapper scripts) to the inherited remote `PATH`, or to a user-supplied
`worker_options.env["PATH"]`. Project and snapshot import roots are included in the
worker `PYTHONPATH` even for `environment = "existing"`/no-runtime setups. The pytask
worker preload runs before user preload modules: at import time it adds the bootstrap
import roots to `sys.path` and prepends activation path prefixes, so user preload
modules located in the project root can be imported; its `dask_setup` then initializes
the full runtime and package verification, followed by user preload `dask_setup` hooks.

### Transports

`transport` defaults to `"direct"` for this shared-filesystem executor: tasks read and
write declared paths directly on the shared filesystem at their original paths. Set
`transport = "inline"` to stage declared inputs and products through pytask's inline
transport using temporary worker directories, or set it to a named transport configured
under `[tool.pytask.ini_options.transports]` (for example a `shared` mount map with an
`inline` literal fallback or a named fallback). Direct and staged tasks both travel
through `WorkerInvocation`, which checks runtime identity before deserializing task
bytes or staged payloads.

### Reusable worker processes

Dask Nanny keeps each worker process alive across task submissions. The worker preload
initializes the runtime once per process and verifies packages and shared paths before
any task is decoded. Each task invocation runs through `WorkerInvocation`, which checks
runtime identity before decoding task bytes or staged payloads and calls pytask's base
`TaskWorker.run` contract in that worker process. There is no core worker session cache,
worker lifecycle hook registry or setup/teardown resource layer; the backend owns
process lifetime and direct and staged tasks both use the same invocation path. Dask
keeps the worker process alive between tasks, and a restarted worker starts a fresh
process that reruns the preload.

### Diagnostics and limits

Workers run with `distributed.Nanny`, so a crashed worker is restarted with the same
bootstrap and activation environment; the restarted worker reruns the preload and
recovers. Each worker publishes a small preload status record under the shared store
(`dask-ssh/status/<build-id>`) during startup. Startup and verification failures raise a
structured `ProvisioningError` that includes the configured hosts, worker addresses,
preload failure tails when available, and a remediation hint; the build stops on the
first provisioning error instead of retrying every task. Status directories and
generated activation wrappers are removed on clean shutdown and after failed
initialization.

The executor closes its owned client and SSHCluster on shutdown or partial startup
failure; a second shutdown is safe, and caller-owned clients are never closed.
Failed-startup cleanup never inspects or stops process-global distributed LoopRunner
loops, so unrelated clients keep running. Tests exercise the backend with distributed's
`LocalCluster` and a fake SSHCluster harness without requiring external SSH hosts. Live
SSH hosts require `asyncssh` and a correctly configured SSH server; the test suite does
not contact external machines. Multi-token activation wrappers are POSIX shell scripts,
so image environments require POSIX remote workers. The coordinator and remote hosts
must share compatible path semantics and mount the project and store at identical
absolute paths; mounts are not verified over the network.
