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

## Local infrastructure fixtures

Live integration tests use isolated, disposable fixtures described in
{ref}`local-infrastructure-fixtures`: a Docker-based real Slurm cluster with SSH and
accounting, and a nonprivileged WSL2 SSH endpoint for Windows-to-Linux remote tests.
See `infrastructure/README.md` for the short command reference and
`docs/source/infrastructure.md` for prerequisites, environment variables, bounded
timeouts, cleanup semantics, and CI workflows.
