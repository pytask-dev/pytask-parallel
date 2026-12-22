# Experimental execution

These examples require the development versions of pytask and pytask-parallel.
Enable the shared scheduler in `pyproject.toml`.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true
```

With this flag, plain `pytask` runs one task at a time on the coordinator.
It awaits an async task before starting the next task. A synchronous worker
uses a private event loop for each awaitable result, so create loop-bound
clients inside the task. Avoid calling the synchronous build inside a running
event loop.

## Overlap downloads with local work

Run `pytask --parallel-backend asyncio -n 8` to allow eight concurrent
coroutines plus one synchronous task on a separate worker thread. The default
async limit is 100. Only tasks with satisfied dependencies can overlap.

```python
import asyncio


async def task_download():
    await asyncio.sleep(1)


def task_local():
    return None
```

For simple parallelism, `pytask -n 4` still uses Loky. With the experimental
flag, specifying a parallel backend without a count selects `auto`. For
threads, processes and Loky this means one fewer than the CPU count, with
a minimum of one.

## Select named executors

Alternatively, add these settings to the same file. Run `pytask` without
`-n` or `--parallel-backend`. Those options conflict with named executors.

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
def task_fit():
    ...
```

An explicit executor wins. Otherwise coroutine functions use
`default_async_executor` when configured. All other tasks use
`default_executor`. A regular function returning an awaitable follows the
regular route, where the worker awaits its result. The asyncio executor
accepts only coroutine functions.

Defining named executors moves the implicit default to a single worker thread
even if task selection leaves every named destination unused. Workers start
only on submission. For main-thread-only libraries or interactive debugging,
use a standalone sequential build. Coiled-decorated functions currently
require simple mode.

## Limits

Each asyncio instance shares one loop across its tasks. Blocking code inside
a coroutine stalls its peers. Keep background work scoped to the task, for
example with `asyncio.TaskGroup`. Use a process executor for isolated output
and warning capture. Threads and coroutines share process state, so their
output and warning filters cannot be isolated reliably.

After a failure limit, the scheduler stops admitting new work. Cancellation
of a coroutine is cooperative. A thread or file write already in progress may
finish during shutdown. Cancellation cannot roll back external side effects.
