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
