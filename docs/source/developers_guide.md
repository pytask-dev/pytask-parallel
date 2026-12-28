# Developer's Guide

`pytask-parallel` does not call the `pytask_execute_task_protocol` hook
specification/entry-point because `pytask_execute_task_setup` and `pytask_execute_task`
need to be separated from `pytask_execute_task_teardown`. Thus, plugins that change this
hook specification may not interact well with the parallelization.

Two PRs for CPython try to re-enable setting custom reducers which should have been
working but does not. Here are the references.

- https://bugs.python.org/issue28053
- https://github.com/python/cpython/pull/9959
- https://github.com/python/cpython/pull/15058

## Bootstrapping an owned worker

An executor opts in during configuration, before the parallel plugin's final
`pytask_post_parse` hook. For example, a plugin can declare its policy in
`pytask_parse_config` and bind a lazy handle in its executor factory.

```python
from pytask_parallel.environments.config import register_environment_support
from pytask_parallel.environments.manager import resolve_runtime

register_environment_support(config, "batch", default="auto", work_dir_option="scratch")
# In the executor factory, environment defaults to None after validation.
handle = resolve_runtime(session.config, environment)
```

Registration is scoped to the build. The default policy uses the existing interpreter.
Policy lookup also understands nested executor deployment configuration (for example a
`dask` executor with `deployment.type = "ssh"` resolves `dask:ssh`), so a factory's
environment default follows the selected deployment without running host probes or
provisioning during configuration. The optional directory setting excludes executor
scratch files from snapshots. Only call `handle.prepare()` on first use when the handle
is present.

The executor calls `plan_launch` with its prepared runtime, working directory and
exported environment. The resulting `ProcessLaunch` supplies the interpreter command,
environment changes and a `WorkerBootstrap`. The executor owns scheduling, cancellation
and cleanup. It calls `write_invocation` before submitting a job.

The shared-filesystem entry point
`python -m pytask_parallel.workers.process <directory>` reads `bootstrap.json` before
unpickling `input`. It sets the working directory, import paths and source map once per
process. A worker can accept repeated invocations for the same runtime. Start a fresh
interpreter when the environment or snapshot changes because Python caches imported
modules. Only initialize processes owned by the executor.

`WorkerInvocation` checks the runtime identity and calls pytask's short-lived
`TaskWorker.run` or, for `persistent=True`, the shared persistent session runner
(`run_persistent_task`, which reuses or closes worker sessions as needed). Direct tasks
arrive as serialized bytes. For a staged payload, the transport materializes inputs and
calls the same execution function before collecting products. Both paths remap failure
frames before serializing results. The process worker publishes a complete `result` by
renaming a temporary file. Job directories must be private and trusted because
unpickling can execute code.

Persistent workers use the shared `pytask_parallel.workers.session` adapter instead of
branch-specific caches. Core `pytask.WorkerSession` owns synchronization, cached setup
failures and teardown; the adapter only maps a deserialized callable's runtime identity
and worker policy to a session. Owned workers create an explicit `PersistentSessions`
registry with `owned_sessions()` and close it themselves, while deserialized distributed
callables use the worker-side fallback registry. Closing a registry blocks new sessions
and retries for the matching runtime/worker filter until teardown finishes, and failed
or closing sessions are replaced one key at a time without concurrent teardown races.
`WorkerInvocation(persistent=True)` reuses the same session for direct and staged tasks;
a setup failure requests a fresh worker session/process, and incompatible runtimes fail
before decoding task data.

`owned_sessions()` is a context variable rather than a process-global singleton. The
built-in thread pool and event-loop threads capture `contextvars.copy_context()` so
tasks submitted from inside `owned_sessions()` reuse the owner's registry. Custom thread
executors should similarly run their worker entry points inside a copied context, while
separate worker processes must enter and close their own registry independently.
Snapshots also exclude every configured in-project environment store and local image
path, not only the store of the environment currently being prepared.

## Execution requirements exposed by Slurm

The experimental [Slurm backend](slurm.md) uses the same worker and direct orchestration
path as other shared-filesystem executors. The following cases distinguish what the
backend handles from what the scheduler must guarantee.

### Validate before releasing consumers

Consider a local producer, a queued batch task and a local consumer. The batch task
copies its input into a product. Change the input after the worker writes its result but
before the coordinator receives it. An integrity check at build completion can flag the
batch task after the local consumer has already read the obsolete product. That consumer
might have sent a notification or published an artifact.

A useful engine acceptance test is to inject that write in the fake submission function
in `test_mixed_slurm`, immediately after the subprocess exits. Check that the producer
of the stale result fails, the consumer never starts and a later build retries the
invalidated task. Repeat with a directory gaining a matching file and with a late
producer appearing in a dynamic DAG.

For that guarantee the coordinator would need to retain dependency observations from
dispatch, compare them again before accepting the result and withhold the success report
and persistence update on a mismatch. Include queued time in the logical execution
interval. Keep the final graph check for edges discovered later. This is a proposed
guarantee. Checking at both boundaries still cannot detect an input that changes and
changes back, or undo a worker's external side effects. Those cases require immutable
inputs or isolation.

### Distinguish cancellation from loss of contact

An admission slot covers submission, queueing, execution and result retrieval. Keep the
slot and any exclusive group while cancellation is pending. A worker can finish during
cancellation. Reconcile a late successful result exactly once. A failed controller query
gives no proof that a job stopped. If observation times out, report the external job ID
and uncertain state. An engine that retries automatically would need to fence off
conflicting writes or establish that the previous attempt has stopped first.

### Share infrastructure without sharing admission limits

Two named resource profiles can query the same scheduler together while enforcing
independent limits and result deadlines. Shutting down one profile must leave the other
able to finish. The Slurm adapter shares a monitor per polling interval within a build.
Keep these controller details in the adapter. A general engine interface for progress
would let adapters publish the task, attempt, external ID and state before the final
result exists. Preserve worker duration separately from elapsed submission time, which
also includes polling and file transfer.
>>>>>>> e150582 (feat: run experimental tasks as Slurm jobs with PySlurm)
