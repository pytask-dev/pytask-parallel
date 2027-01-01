# Slurm experiments

The Slurm-backed experiment drivers use `pytask_parallel.executors.slurm.cli.SlurmCLI`
and the Slurm CLI; the local benchmark uses a mock client. Run the following commands in
an environment containing this checkout and the pinned pytask. The local benchmark uses
a fake controller, writes payloads to temporary storage and never submits a job.

```sh
python -m experiments.slurm_local
```

On one cloud computer, 500 simulated submissions with 64 KiB payloads took 0.72 s. This
excludes worker execution, environment preparation, real RPCs and shared network
storage.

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

## Implications for pytask

- [Snakemake](https://github.com/snakemake/snakemake-executor-plugin-slurm/blob/main/snakemake_executor_plugin_slurm/__init__.py)
  checks scheduler tool availability.
  [Parsl](https://github.com/Parsl/parsl/blob/master/parsl/providers/slurm/slurm.py)
  maps accounting states to job states. Here accounting is optional and a missing record
  is inconclusive. Do not retry an ambiguous submission. Requeuing would require
  attempt-specific results to avoid accepting an earlier attempt's output.
- [Dask Jobqueue](https://github.com/dask/dask-jobqueue/blob/main/dask_jobqueue/slurm.py)
  provisions workers for a cluster. The current admission estimate uses observed running
  jobs. The engine wakes on capacity changes so a profile can refill before a task
  completes.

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
