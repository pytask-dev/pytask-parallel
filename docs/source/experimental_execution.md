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

Defining named executors moves the implicit default to a single worker thread even if
task selection leaves every named destination unused. Workers start only on submission.
For main-thread-only libraries or interactive debugging, use a standalone sequential
build.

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

## Named transports

Point multiple Coiled executors at the same transport by setting `transport = "cluster"`
in each executor table.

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

Before writing any files, workers check that every mount used by the task exists
as a directory. They create product directories below these roots. This check
cannot verify that both machines see the same storage.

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
