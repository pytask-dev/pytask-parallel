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
