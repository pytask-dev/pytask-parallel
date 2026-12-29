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
The optional directory setting excludes executor scratch files from snapshots. Only call
`handle.prepare()` on first use when the handle is present.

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

`WorkerInvocation` checks the runtime identity and calls pytask's `TaskWorker.run`.
Direct tasks arrive as serialized bytes. For a staged payload, the transport
materializes inputs and calls the same execution function before collecting products.
Both paths remap failure frames before serializing results. The process worker publishes
a complete `result` by renaming a temporary file. Job directories must be private and
trusted because unpickling can execute code.
