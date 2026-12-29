# Slurm experiments

The Slurm-backed experiment drivers use `pytask_parallel.slurm_cli.SlurmCLI` and the
Slurm CLI; the local benchmark uses a mock client. Run the following commands in an
environment containing this checkout and the pinned pytask. The local benchmark uses a
fake controller, writes payloads to temporary storage and never submits a job.

```sh
python -m experiments.slurm_local
```

On one cloud computer, 500 simulated submissions with 64 KiB payloads took 0.72 s.
Processing two snapshots including metadata writes took 0.28 s. This excludes worker
execution, real RPCs and shared network storage.

## Cluster checks

On an isolated test cluster with Slurm command-line tools available, run from a shared
checkout. Set the directory variable only on a trusted integration runner. The test
submits a one-CPU job to the default partition. Keep untrusted PRs off this runner. The
ordinary test suite uses a fake controller and skips the live job; the live test is also
skipped on Windows because it requires a POSIX batch shell.

```sh
export PYTASK_SLURM_TEST_DIR="$(mktemp -d "$PWD/slurm-ci.XXXXXXXX")"
python -m pytest -q tests/test_slurm.py
```

For the separate submission experiment use a disposable cluster. This command submits
eight individual jobs and one eight-element array. On a timeout inspect the printed IDs
and cancel outstanding jobs before repeating.

```sh
python -m experiments.slurm_benchmark --jobs 8
```

In an earlier prototype on a single Slurm 24.11.5 node, individual submissions took 13.9
ms and all outputs appeared within 3.52 s. The array took 1.7 ms to submit and 11.51 s
for all outputs. The array had a two-element concurrency limit and the individual jobs
used the site default. This is a submission experiment, not a controlled throughput
comparison. Output checks have 0.5 s resolution.

## Implications for pytask

- [Submitit](https://github.com/facebookincubator/submitit/blob/main/submitit/slurm/slurm.py)
  handles array ranges.
  [Nextflow](https://github.com/nextflow-io/nextflow/blob/master/modules/nextflow/src/main/groovy/nextflow/executor/SlurmExecutor.groovy)
  carries array identity into its executor. Group only ready tasks with identical
  resources and launch settings. Preserve independent futures, cancellation and output
  paths for each element. The default backend still submits individual jobs; opt-in
  `array_size`/`batch_window` productionizes the grouping described below, and
  `allocation = "persistent"` provides allocation reuse separately.
- [Snakemake](https://github.com/snakemake/snakemake-executor-plugin-slurm/blob/main/snakemake_executor_plugin_slurm/__init__.py)
  checks scheduler tool availability.
  [Parsl](https://github.com/Parsl/parsl/blob/master/parsl/providers/slurm/slurm.py)
  maps accounting states to job states. Here accounting is optional and a missing record
  is inconclusive. Do not retry an ambiguous submission. Requeuing would require
  attempt-specific results to avoid accepting an earlier attempt's output.
- [Dask Jobqueue](https://github.com/dask/dask-jobqueue/blob/main/dask_jobqueue/slurm.py)
  provisions workers for a cluster. A persistent allocation could amortize Python
  startup for tiny tasks but requires separate allocation and task lifetimes. The
  current admission estimate uses observed running jobs. The engine wakes on capacity
  changes so a profile can refill before a task completes.

## Accounting and interruption checks

With a working Slurm accounting database, set `PYTASK_SLURM_TEST_ACCOUNTING=1` alongside
`PYTASK_SLURM_TEST_DIR`. The live test uses the ID and name observed inside the batch
job. It then supplies an empty controller view and queries the real accounting service
for the matching completion record. Allow up to a minute for accounting lag. This does
not change cluster retention settings.

For a separate purge test on an isolated installation, submit one successful job, one
job exiting with a nonzero code and a third job that sleeps until cancelled. Wait for
all three IDs to disappear from the controller. Check that the adapter's batched lookup
returns COMPLETED, FAILED and CANCELLED for the matching names. Repeat with a wrong name
to check that an old ID cannot authorize cancellation.

The tests for ambiguous submission and recycled IDs use a fake client. Losing the
submission reply must preserve the initial record and input, with no second submission.
A serialization failure occurs before any RPC and must remove the partial payload
instead.

## When admission capacity changes without a completion

A local prototype extended pytask at `7519ffa` with an optional
`executor.capacity_changed() -> Future[None]`. The coordinator gets the signal
**before** reading capacity. It waits on signals alongside task completions and the
existing live log signal. A resolved capacity signal triggers another scheduling pass.
It never produces a task report or releases a dependency.

The prototype used a single Slurm profile. When the observed running count increased,
the monitor swapped in a fresh future and completed the previous one. This ordering
avoids losing a transition between reading capacity and entering the wait. Multiple
transitions can coalesce. A production implementation should use a signal per executor
and complete it outside the lock. A capacity change must never cause a busy loop for an
executor that stays full.

| Workload                         | Stock median | Wakeup median |
| -------------------------------- | -----------: | ------------: |
| 250 simulated builds per variant |      5.705 s |       1.665 s |
| 18 live builds per variant       |     40.945 s |      21.415 s |

The simulation used twelve independent tasks, four slots, one pending submission, a 20
ms poll, and controller states switching to running after 50 ms and completed after 450
ms. The timers model scheduler behavior only.

For the live comparison, each build used six independent tasks on a disposable three-CPU
Slurm node. Each task requested one CPU, recorded its start time, slept four seconds and
wrote its end time and job ID. Use three slots, one pending submission and a one-second
poll. Alternate the order of the two variants between pairs. The cluster also ran
accounting probes. Every stock build ran tasks serially. The prototype reached two
overlapping tasks in fourteen builds and three in four. It finished sooner in all
eighteen pairs. These measurements describe the backlog limit on this workload. They do
not predict performance without that limit.

The measurements used a separate local core prototype. The current implementation uses a
shared notifier and an injected callback. Slurm invokes it on transitions to RUNNING
when the pending limit can constrain admission.

## Multiple profiles and early stops

Use a local task to write a common input, then route twelve independent consumers evenly
across three Slurm profiles. Give each profile its own work directory, two slots and a
one-second polling interval. Request two CPUs in the profile and override that request
to one CPU on each task. Check the allocated CPU count in accounting and check
`SLURM_CPUS_PER_TASK` inside the worker. On the test node, the earlier controller
bindings requested the correct CPU count but left that variable unset, while `sbatch -c`
supplied it. The adapter now passes the resolved request explicitly.

Repeat the build in one coordinator process using fresh project directories. For each
build, require twelve distinct job IDs, no remaining successful job directories and no
surviving monitor or event loop thread. Count calls to `Jobs.load()` to verify that
three profiles at the same interval issue one query per poll.

For early stops, pair a slow task with one that raises a Python exception and run with
`-x`. Repeat with a worker that exits abruptly. In both tests the slow job was
cancelled. The Python exception reached the task report, while the abrupt exit produced
a FAILED record and retained job files. In a separate run both jobs exceeded their
one-minute limit and both TIMEOUT records were preserved.

## Restart while a worker is still running

Use an isolated test cluster and a fresh project with one Slurm task. Have it append
`SLURM_JOB_ID` to a separate log on entry, sleep for eight seconds and then write its
product. After the first entry appears, terminate only the submitting pytask process.
Run the same build immediately, using the same work directory. Check the log, the second
build's exit code and the controller before running again after completion.

The original backend admitted two jobs for that task. With the restart check the second
build failed before submission and printed the active job ID and record path. Only one
worker started during that interval. Once the first job completed, the next build
submitted a fresh job and succeeded. This experiment covers sequential coordinator
restarts. It does not test concurrent startup or result recovery.

## Can the executor batch tasks without an engine API change?

**Decision.** Use opt-in buffering inside the Slurm executor. The engine keeps
`submit(task)` and handles dependencies, scheduling and admission. Executor buffering
achieved the same reduction in submissions as explicit batching, so `submit_many` stays
private to the experiment.

Buffer consecutive admitted tasks with matching priorities and resource requests for up
to 50 ms from the first task. Flush earlier when full. Submit a single remaining task as
an ordinary job. Each task keeps its own future, result, cancellation and capacity
accounting, including while buffered. This experiment led to the opt-in production
`array_size` and `batch_window` executor options; the default of one job per task is
unchanged.

### Experiment

On a trusted disposable cluster with a shared checkout, working directory and Python
environment, run these commands twice each in alternating order from the repo root. They
submit real jobs and leave the printed directories for inspection.

```sh
python -m experiments.slurm_array_compare --jobs 6
python -m experiments.slurm_array_compare --jobs 6 --reverse
```

All three modes use the same experimental executor. Each task requests one CPU, sleeps
for 250 ms and writes its Slurm identity. The driver checks each output against its own
future. The buffered mode collects consecutive compatible tasks for up to 50 ms or until
full. The explicit mode gives a pre-admitted group to an experiment-only `submit_many`.
Neither mode changes the installed backend.

Medians over four runs per mode on three CPUs with Slurm 24.11.5 and Python 3.13,
without an array concurrency limit, were as follows.

| Mode       | Submissions | Total time inside submit RPCs | Time to all verified outputs |
| ---------- | ----------: | ----------------------------: | ---------------------------: |
| Individual |           6 |                       7.78 ms |                       5.16 s |
| Buffered   |           1 |                       1.70 ms |                       6.04 s |
| Explicit   |           1 |                       1.69 ms |                       6.04 s |

Both array modes reduced controller submissions. Neither showed a wall-time win on this
small workload. The driver starts with all tasks ready.

The simulated controller tests in `tests/test_slurm_arrays.py` separately exercise
engine dispatch, including dependencies, generated tasks and boundaries between
priorities and resource requests. Slurm controls the actual start order.

The array experiment uses one-based indices. Track the array ID and index together.
Pending elements can share a compressed controller row, and numeric job IDs need not
follow index order.

In a live three-element probe, cancelling one running element left its siblings free to
report a task exception and a success independently. In a separate six-element probe a
cancelled pending element disappeared without a terminal controller or accounting
record. Only the other five started. The prototype reports `ExecutionStateUnknownError`
after the grace period in that case. Check the cluster before retrying. The production
backend now integrates pending limits, element cancellation, array-aware accounting,
strict array records and restart/reconciliation checks for individual elements.

## Simulated advanced overhead

`experiments/slurm_advanced.py` is a reproducible local comparison for arrays, batching,
submission throttling and persistent allocation protocol overhead. It uses a fake
controller, real private payload/result files and no Slurm commands. The throttle entry
uses a fake clock; the persistent entry simulates an idle worker processing one task per
wave with four workers. It does not include Slurm queueing, real RPC latency, network
storage or Python interpreter startup.

```sh
python -m experiments.slurm_advanced --tasks 64 --array-size 8 --workers 4
```

Local simulated measurements on Windows with Python 3.12.2, a fake controller and a
local temporary filesystem. Values are medians of three runs (64 tasks, 64 KiB
payloads); all runs made the same number of submissions. Times are noisy on local
filesystems and are not live cluster measurements.

| Mode                   | Submissions / allocations | Submit s | Collect s |   Total s (range) |
| ---------------------- | ------------------------: | -------: | --------: | ----------------: |
| Per task               |                   64 jobs |     1.82 |      1.38 |  3.16 (2.98–4.15) |
| Array (size 8)         |                    8 jobs |     1.21 |      1.38 |  2.59 (2.43–3.10) |
| Persistent (4 workers) |             4 allocations |        — |         — |  3.22 (3.15–3.24) |
| Throttle (4 per 10 s)  |                   64 jobs |        — |         — | simulated 150.0 s |

For the throttle entry, the simulated window to admit 64 submissions is 150 seconds
under 4 submissions per 10 seconds (15 intervals of 10 seconds); limiter wall time was
under 1 ms. These numbers compare adapter/protocol overhead only. No live cluster
benchmark was run in this environment; the earlier live prototype numbers above remain
separate historical measurements. A local subprocess test in
`tests/test_slurm_persistent.py` executes two successful tasks and one failing task in
one persistent worker process to verify correctness, not throughput.
