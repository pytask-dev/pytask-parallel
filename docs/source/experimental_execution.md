# Experimental execution

These examples require the development versions of pytask and pytask-parallel. Enable
the shared scheduler in `pyproject.toml`.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true
```

With this flag, plain `pytask` runs one task at a time on the coordinator. It awaits an
async task before starting the next task. A synchronous worker uses a private event loop
for each awaitable result, so create loop-bound clients inside the task. Avoid calling
the synchronous build inside a running event loop.

## Overlap downloads with local work

Run `pytask --parallel-backend asyncio -n 8` to allow eight concurrent coroutines plus
one synchronous task on a separate worker thread. The default async limit is 100. Only
tasks with satisfied dependencies can overlap.

```python
import asyncio


async def task_download():
    await asyncio.sleep(1)


def task_local():
    return None
```

For simple parallelism, `pytask -n 4` still uses Loky. With the experimental flag,
specifying a parallel backend without a count selects `auto`. For threads, processes and
Loky this means one fewer than the CPU count, with a minimum of one.

## Select named executors

Alternatively, add these settings to the same file. Run `pytask` without `-n` or
`--parallel-backend`. Those options conflict with named executors.

```toml
[tool.pytask.ini_options]
default_executor = "local"
default_async_executor = "downloads"

[tool.pytask.ini_options.executors.local]
type = "threads"
n_workers = 1

[tool.pytask.ini_options.executors.downloads]
type = "asyncio"
n_workers = 8

[tool.pytask.ini_options.executors.compute]
type = "processes"
n_workers = 2
```

```python
from pytask import task


@task(executor="compute")
def task_fit(): ...
```

An explicit executor wins. Otherwise coroutine functions use `default_async_executor`
when configured. All other tasks use `default_executor`. A regular function returning an
awaitable follows the regular route, where the worker awaits its result. The asyncio
executor accepts only coroutine functions.

Task generators run on the coordinator even when you select a worker pool. The
coordinator awaits an async task generator before collecting its tasks. This also
happens during dry runs and when using `--explain`.

Generators run one at a time, even when the default executor is full. They follow the
same priority rules as other tasks. Assign an executor or an exclusive group to the
generated tasks. Setting either on the generator itself raises a collection error.

Defining named executors moves the implicit default to a single worker thread even if
task selection leaves every named destination unused. Workers start only on submission.
For main-thread-only libraries or interactive debugging, use a standalone sequential
build.

## Local isolated executors

Use `type = "isolated"` to run tasks in a bounded pool of separate interpreter
processes. Unlike the shared-memory thread and process backends, each slot owns a
persistent worker process that initializes a bootstrap and handles one task at a time.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.isolated]
type = "isolated"
n_workers = 2
startup_timeout = 30.0

[tool.pytask.ini_options.executors.project]
type = "isolated"
n_workers = 1
environment = "project"
```

`n_workers` accepts a positive integer or `"auto"`. The default environment policy is
`"auto"`: a project `uv.lock` or `pixi.lock` prepares a frozen environment through the
[environment layer](environment_provisioning.md); without a lockfile the current
interpreter is used. Set `environment = "existing"` to opt out of provisioning while
still running in isolated processes, or name an environment table to select a specific
prepared environment. Preparation, environment reuse and original project root behavior
follow the environment provisioning rules. Managed environments start without the
project tree on the import path and add the original project root to the worker import
path after bootstrap initialization. The implicit default route selected by
`pytask --parallel-backend isolated` follows the same automatic environment policy.

Sequential tasks with the same environment key, activation and worker policy reuse a
warm process. Each process initializes its bootstrap before decoding task data and runs
each task through pytask's base `TaskWorker.run` contract; there are no core worker
lifecycle hooks or shared session cache. Different runtimes never share a worker. If a
worker crashes or is killed, the next task starts a fresh process. Worker stdout,
stderr, logs and warnings are captured per task through pytask's `TaskWorker` and
`TaskResult`, including native file descriptor writes. Both regular and coroutine task
functions run in workers; a synchronous worker resolves awaitables with a private event
loop. `PythonNode` values and return values are pickled between processes. Values from
modules available only in one environment fail clearly when unpickled in the other
process; if both environments have the same module name with different versions, Python
resolves it in the receiving environment by import name. Prefer primitives, bytes or
paths when exchanging values across incompatible environments.

Persistent workers retain process-global state across compatible tasks. Working
directory changes, `os.environ` modifications, `sys.path` edits and imported module
globals made by one task are visible to later tasks on that worker and are not reset
between tasks. Keep process-global changes task-scoped or use separate builds when tasks
require fresh interpreter state.

Cancelling a queued submission removes it without starting a worker. Cancelling a
running task terminates its worker process tree and marks the future cancelled; a
replacement process is used by the next task. Shutdown drains submitted work, asks idle
workers to stop and exit, terminates lingering processes after a bounded graceful-stop
wait, and removes their private job directories; repeated shutdown is safe.
Graceful-stop timeouts, nonzero teardown exits and job-directory removal failures are
aggregated and surfaced as build cleanup errors. `startup_timeout` (default 30 seconds)
bounds worker readiness and raises a `ProvisioningError` with startup diagnostics on
timeout. Missing or incompatible interpreters, activation errors and worker startup
failures raise `ProvisioningError` reports that stop the build. Worker crashes, missing
or invalid results and task load, call or save failures produce failed task reports with
diagnostics.

Resource limits and `default_resources` work with isolated executors through the same
scheduler admission as other named routes; `n_workers` bounds the fixed worker pool. For
a single default route, `pytask --parallel-backend isolated -n 2` is equivalent.

## Dask destinations

With experimental execution, `pytask --parallel-backend dask -n 2` starts a private
local cluster on first use, even when a Dask client already exists. The local cluster
uses one thread per worker. For named routes, configure each destination explicitly.

```toml
[tool.pytask.ini_options.executors.local]
type = "dask"
n_workers = 2

[tool.pytask.ini_options.executors.compute]
type = "dask"
address = "tcp://scheduler:8786"

[tool.pytask.ini_options.executors.interactive]
type = "dask"
client = "current"
```

Include the interactive route only when a synchronous Dask client is available. pytask
looks it up on the coordinator before starting work. A missing current client raises an
error. When calling `pytask.build` you can pass a client object directly.

```python
import pytask
from distributed import Client

with Client() as client:
    pytask.build(
        experimental={"execution-engine": True},
        executors={"compute": {"type": "dask", "client": client}},
        default_executor="compute",
    )
```

pytask closes the local cluster and any client it created. You own clients passed
explicitly or selected with `"current"`. An external cluster controls its own worker
count. When you supply `client` or `address`, omit `n_workers`. pytask admits all ready
tasks and leaves scheduling to Dask. Only local Dask clusters accept `n_workers`.

The experimental adapter serializes standalone task definitions by value. Install
imported packages and pytask-parallel on workers. Dask uses contextual Python stream
capture, so native output goes to worker logs.

## Coiled Functions

Install Coiled and replace `@coiled.function` with `@task(executor="compute")` when
using the experimental engine. The legacy engine still supports the decorator.

```toml
[tool.pytask.ini_options.executors.compute]
type = "coiled"
region = "eu-central-1"
n_workers = [0, 100]
```

Each route creates one Coiled Function on first submission. The default single thread
per worker allows file descriptor capture. With multiple or automatic threads per
worker, each call captures Python streams only. Shared-worker warning restrictions apply
on the worker. An integer limits outstanding tasks. A range or omitted worker count lets
Coiled see the full backlog for adaptive scaling. Each executor stages at most eight
submissions concurrently. Dask learns durations by function definition across
parametrizations.

pytask waits for submitted tasks and leaves cluster cleanup to Coiled. Coiled chooses
the cluster name unless you supply one. Set `keepalive = "10 minutes"` to allow warm
starts after clients disconnect. In a long-lived Python process, Coiled may keep the
client connected between builds.

By default, declared local input files travel inline. Workers use a temporary directory
and return declared files before downstream tasks start. Keep files small enough to fit
in memory. Use the paths passed to your function because paths constructed at runtime
may still refer to the coordinator.

## Cluster startup

Each named Dask or Coiled executor starts its connection on the first submission. All
submissions share that startup attempt. While it runs, up to eight tasks per executor
can stage inputs. Direct execution skips staging and still lets the coordinator schedule
other work during startup. Cancelling one task leaves startup running for the others.
Shutdown waits for startup to finish.

## Named transports

A private local Dask cluster runs directly on the same filesystem. External Dask clients
and Coiled default to inline transfer. Set `transport = "direct"` on either backend to
skip staging and use the original paths. Choose direct execution only when every worker
can read and write the same files at identical paths. To stage local tasks explicitly,
set `transport = "files"` using the definition below.

Point multiple Dask or Coiled executors at the same transport by setting
`transport = "cluster"` in each executor table.

```toml
[tool.pytask.ini_options.transports.files]
type = "inline"

[tool.pytask.ini_options.transports.cluster]
type = "shared"
fallback = "files"

[[tool.pytask.ini_options.transports.cluster.mounts]]
local = "data"
remote = "/mnt/project/data"
```

Mount the same storage on both machines before running the build. Resolve relative local
paths against the project root and use absolute paths on workers. The most specific
matching mount wins. Workers read and write shared paths directly, so writes can remain
visible after failure. The fallback handles files outside all mounts. Omit it to reject
unmapped paths before submission.

Before writing any files, workers check that every mount used by the task exists as a
directory. They create product directories below these roots. This check cannot verify
that both machines see the same storage.

## Limits

Each asyncio instance shares one loop across its tasks. Blocking code inside a coroutine
stalls its peers. Keep background work scoped to the task, for example with
`asyncio.TaskGroup`.

Threads and coroutines capture Python stdout and stderr per task. Native and subprocess
writes pass through. Use a process executor for file descriptor capture.

Task-specific warning filters and warning reports in shared workers require Python 3.14
or later with context-aware warnings enabled. For example, run
`python -X context_aware_warnings=1 -m pytask`. Otherwise, build-wide filters apply,
warnings follow Python's normal output path, and a task with a `filterwarnings` mark
fails before its body starts. Process workers support individual filters on all
supported Python versions.

When a build reaches its failure limit, pytask stops scheduling new tasks. It asks all
unfinished futures to cancel before waiting for any executor to shut down. A running
thread can still finish. A coroutine can clean up or return a result after receiving a
cancellation request. Pytask processes late results and omits cancelled tasks from the
reports. If cancellation arrives while a thread is saving a coroutine's return value,
pytask waits for the write to finish and reports any write error. Remote cancellation
cannot guarantee that work has stopped on the worker or roll back external side effects.

## Budget resources on each executor

Suppose four threads share eight CPU cores and two software licenses.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.local]
type = "threads"
n_workers = 4
resources = { cpus = 8, licenses = 2, memory = "16GiB" }
default_resources = { cpus = 1, memory = "1GiB" }
```

```python
from pytask import task


@task(executor="local", resources={"licenses": 1, "memory": "8GiB"})
def task_fit(): ...
```

Each fit reserves one worker slot, one CPU, one license and 8 GiB. Two fits can run
together. An explicit zero overrides a default. Omitted limits leave requests
unconstrained. Each named executor tracks its own reservations, even when two routes use
the same machine.

The scheduler holds reservations from dispatch through staging, remote execution and
result handling. An external Dask cluster or adaptive Coiled route can have unlimited
worker slots and still use a finite license budget. Neither backend receives these names
as Dask worker restrictions.

These budgets control admission. They cannot pin CPU threads, restrict memory usage or
select GPU devices. Tasks at the highest ready priority can pass peers that do not fit.
Lower priorities wait, and a steady stream of small tasks can delay a large one.
