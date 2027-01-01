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
scratch files from task collection. Only call `handle.prepare()` on first use when the
handle is present.

The executor calls `plan_launch` with its prepared runtime, working directory and
exported environment. The resulting `ProcessLaunch` supplies the interpreter command,
environment changes and a `WorkerBootstrap`. The executor owns scheduling, cancellation
and cleanup. It calls `write_invocation` before submitting a job.

The shared-filesystem entry point
`python -m pytask_parallel.workers.process <directory>` reads `bootstrap.json` before
unpickling `input`. It sets the working directory, import paths and source map once per
process. A worker can accept repeated invocations for the same runtime. Start a fresh
interpreter when the environment changes because Python caches imported modules. Only
initialize processes owned by the executor.

`WorkerInvocation` checks the runtime identity and calls pytask's `TaskWorker.run` task
execution contract. Direct tasks arrive as serialized bytes. For a staged payload, the
transport materializes inputs and calls the same execution function before collecting
products. Both paths remap failure frames before serializing results. The process worker
publishes a complete `result` by renaming a temporary file. Job directories must be
private and trusted because unpickling can execute code.

Worker process lifetime is backend-owned. A backend may keep a worker process or
subprocess alive and send repeated invocations for the same runtime, for example Dask
worker preload/reuse or the isolated executor's reusable subprocess, but it must start a
fresh process when the environment changes and must close its own resources. Every
invocation runs through the base `TaskWorker.run` / `TaskWorker.run_async` contract;
there are no core worker lifecycle hooks or shared session cache.

Workers use the original project root rather than source snapshots. Native uv and Pixi
environments persist in the project and are owned and reconciled by the package
managers. Temporary image build directories are owned by one build and removed when that
build shuts down unless the executor retains them for queued or uncertain jobs.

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
