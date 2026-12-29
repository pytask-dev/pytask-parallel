# Changes

This is a record of all past pytask-parallel releases and what went into them in reverse
chronological order. Releases follow [semantic versioning](https://semver.org/) and all
releases are available on [PyPI](https://pypi.org/project/pytask-parallel) and
[Anaconda.org](https://anaconda.org/conda-forge/pytask-parallel).

## Unreleased

- {pull}`238` adds an experimental [Slurm executor](slurm.md) for shared filesystems. It
  validates work-directory privacy before scanning, writes job scripts safely, blocks
  special-file reads, consumes late results after cancellation, chunks accounting
  queries, retries unresolved accounting failures per job, and documents work-directory
  and output-file trust limits.
- Add advanced Slurm options: opt-in compatible task arrays and batching, submission
  throttling and array concurrency limits, persistent allocation reuse, plus
  `pytask slurm` inspection, cancellation and reconciliation with safe startup cleanup.
  Persistent allocations require valid stopped markers for cleanup, honor
  `result_timeout` before failing completed allocations, throttle new allocation
  submissions, and preserve in-progress worker teardown with a configurable
  `allocation_teardown_timeout` and POSIX signal handling. Admin commands validate
  shared work-directory privacy and report cleanup failures; staging, assignment,
  submission-cancellation and worker-session cache races are hardened.
- Pin development pytask to the worker lifecycle branch (`4c53d1d`) and reuse
  persistent `WorkerSession` setup hooks, state, resources and teardown across tasks in
  persistent Slurm allocation workers through an explicit owned session registry over
  the shared worker session adapter. Short-lived Slurm jobs keep one-shot sessions.
- {pull}`240` replaces attrs with standard-library dataclasses and removes the direct
  dependency on attrs.
- Add lazy [environment provisioning](environment_provisioning.md) for opt-in executors
  with `uv.lock`, `pixi.lock`, or prebuilt Apptainer images and content-addressed source
  snapshots, resolving environment policy from nested deployment configuration without
  side effects during validation. Locked uv/Pixi environments delegate resolution,
  installation and validation to those tools; unsupported workspace, local-path and
  activation-script layouts fail explicitly in the initial support matrix.
  ({issue}`246`)
- Add a shared worker session/invocation adapter over pytask's `WorkerSession` for
  persistent workers, with explicit owned-worker registries and deserialized-callable
  fallback semantics instead of branch-specific session copies. ({pull}`251`)

## 0.6.0 - 2026-12-26

- {pull}`207` shows remote file paths, line numbers and source excerpts in worker
  tracebacks when the source is available on the worker.
- {pull}`206` returns structured tracebacks from local process workers for pytask to
  render. This requires pytask 0.7.1 or later.
- {pull}`220` reports the outcomes of tasks that were already running when the build
  reached its failure limit.
- {pull}`213` processes task reports before releasing dependent tasks and keeps
  `--explain` runs on the main process without submitting tasks to workers.
- {pull}`198` raises the minimum supported Python version to 3.11.

## 0.5.5 - 2026-08-23

- {pull}`165` explicitly sets the distribution name to `pytask-parallel`. Previously,
  the underscore-separated name was automatically hyphenated; it now needs to be
  configured explicitly.

## 0.5.4 - 2026-05-01

Properly releases changes from v0.5.3.

## [YANKED] 0.5.3 - 2026-05-01

- {pull}`153` adds compatibility with the new pytask 0.6.0 release.

## 0.5.2 - 2026-02-06

- {pull}`129` drops support for Python 3.8 and 3.9 and adds support for Python 3.14.
- {pull}`130` switches type checking to ty.
- {pull}`131` updates pre-commit hooks.
- {pull}`132` removes the tox configuration in favor of uv and just.
- {pull}`137` fixes pickling errors in parallel workers when task modules contain
  non-picklable globals. Fixes {issue}`136`.

## 0.5.1 - 2025-03-09

- {pull}`114` drops support for Python 3.8 and adds support for Python 3.13.

## 0.5.0 - 2024-05-26

- {pull}`85` simplifies code since loky is a dependency.
- {pull}`86` adds support for dask.
- {pull}`88` updates handling `Traceback`.
- {pull}`89` restructures the package.
- {pull}`92` redirects stdout and stderr from processes and loky and shows them in error
  reports.
- {pull}`93` adds documentation on readthedocs.
- {pull}`94` implements `ParallelBackend.NONE` as the default backend.
- {pull}`95` formalizes parallel backends and apply wrappers for backends with threads
  or processes automatically.
- {pull}`96` handles local paths with remote executors. `PathNode`s are not supported as
  dependencies or products (except for return annotations).
- {pull}`99` changes that all tasks that are ready are being scheduled. It improves
  interactions with adaptive scaling. {issue}`98` does handle the resulting issues: no
  strong adherence to priorities, no pending status.
- {pull}`100` adds project management with rye.
- {pull}`101` adds syncing for local paths as dependencies or products in remote
  environments with the same OS.
- {pull}`106` fixes {pull}`99` such that only when there are coiled functions, all ready
  tasks are submitted.
- {pull}`107` removes status from `pytask_execute_task_log_start` hook call.
- {pull}`109` improves the documentation.
- {pull}`110` prepares the release of v0.5.

## 0.4.1 - 2024-01-12

- {pull}`72` moves the project to `pyproject.toml`.
- {pull}`75` updates the release strategy.
- {pull}`79` add tests for Jupyter and fix parallelization with `PythonNode`s.
- {pull}`80` adds support for partialed functions.
- {pull}`82` fixes testing with pytask v0.4.5.

## 0.4.0 - 2023-10-07

- {pull}`62` deprecates Python 3.7.
- {pull}`64` aligns pytask-parallel with pytask v0.4.0rc2.
- {pull}`66` deactivates parallelization for dry-runs.
- {pull}`67` fixes parallelization with partialed task functions.
- {pull}`68` raises more informative error message when `breakpoint()` was uses when
  parallelizing with processes or loky.

## 0.3.1 - 2023-05-27

- {pull}`56` refactors the `ProcessPoolExecutor`.
- {pull}`57` does some housekeeping.
- {pull}`59` sets the default backend to `ProcessPoolExecutor` even when loky is
  installed.

## 0.3.0 - 2023-01-23

- {pull}`50` deprecates INI configurations and aligns the package with pytask v0.3.
- {pull}`51` adds ruff and refurb.

## 0.2.1 - 2022-08-19

- {pull}`43` adds docformatter.
- {pull}`44` allows to capture warnings from subprocesses. Fixes {issue}`41`.
- {pull}`45` replaces the delay command line option with an internal, dynamic parameter.
  Fixes {issue}`41`.
- {pull}`46` adds a dynamic sleep duration during the execution. Fixes {issue}`42`.

## 0.2.0 - 2022-04-15

- {pull}`31` adds types to the package.
- {pull}`36` adds a test for <https://github.com/pytask-dev/pytask/issues/216>.
- {pull}`37` aligns pytask-parallel with pytask v0.2.

## 0.1.1 - 2022-02-08

- {pull}`30` removes unnecessary content from `tox.ini`.
- {pull}`33` skips concurrent CI builds.
- {pull}`34` deprecates Python 3.6 and adds support for Python 3.10.

## 0.1.0 - 2021-07-20

- {pull}`19` adds `conda-forge` to the `README.rst`.
- {pull}`22` add note that the debugger cannot be used together with pytask-parallel.
- {pull}`24` replaces versioneer with setuptools-scm.
- {pull}`25` aborts build and prints reports on `KeyboardInterrupt`.
- {pull}`27` enables rich tracebacks from subprocesses.

## 0.0.8 - 2021-03-05

- {pull}`17` fixes the unidentifiable version.

## 0.0.7 - 2021-03-04

- {pull}`14` fixes some post-release issues.
- {pull}`16` add dependencies to `setup.py` and changes the default backend to `loky`.

## 0.0.6 - 2021-02-27

- {pull}`12` replaces all occurrences of `n_processes` with `n_workers`.
- {pull}`13` adds a license, versioneer, and allows publishing on PyPI.

## 0.0.5 - 2020-12-28

- {pull}`5` fixes the CI and other smaller issues.
- {pull}`8` aligns pytask-parallel with task priorities in pytask v0.0.11.
- {pull}`9` enables --max-failures. Closes {issue}`7`.
- {pull}`10` releases v0.0.5.

## 0.0.4 - 2020-10-30

- {pull}`4` implement an executor with `loky`.

## 0.0.3 - 2020-09-12

- {pull}`3` align the program with pytask v0.0.6.

## 0.0.2 - 2020-08-12

- {pull}`1` prepares the plugin for pytask v0.0.5.
- {pull}`2` better parsing and callbacks.

## 0.0.1 - 2020-07-17

- Initial commit which combined the whole effort to release v0.0.1.
