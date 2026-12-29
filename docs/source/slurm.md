# Run tasks on Slurm

Use a named Slurm executor to send individual tasks to a cluster while pytask runs the
rest of the workflow locally. Each ready Slurm task gets one batch job. Keep the
submitting process alive so it can collect results and schedule dependent tasks.

## Prepare the submission host

This experimental backend requires development versions of pytask and pytask-parallel
with the experimental execution engine. On a submission host where your site permits
long-running processes, check that `sinfo` shows your partition and that you can submit
a job. Load your site's Slurm environment first.

The backend runs the Slurm command-line tools `sbatch`, `squeue`, `sacct`, and `scancel`
as subprocesses on the submission host. Ensure they are on `PATH` and that the
submitting user can use them. No Python bindings are required. `sacct` is optional and
only needed with `accounting = true`.

```console
sbatch --version
squeue --user="$USER"
```

Compute nodes must see the same absolute paths for the Python interpreter, project,
working directory, dependencies, products and job files. Install your task dependencies
and both pytask packages in that environment. The backend runs the submitting
interpreter directly, without activating a shell profile or staging files.

Alternatively, use the experimental {ref}`environment-provisioning`: with a `uv.lock` or
`pixi.lock` in the project root, Slurm tasks automatically prepare a frozen dependency
environment and a working-tree source snapshot on first submission and activate them
offline on compute nodes. Set `environment = "existing"` on the executor to keep using
your preinstalled environment. To select a named environment, set
`environment = "project"` on the Slurm executor and define
`[tool.pytask.ini_options.environments.project]`. Custom `work_dir` directories inside
the project are excluded from source snapshots.

## Submit your first task

Save this configuration in `pyproject.toml`. Replace `debug` with a partition you can
use. Add an `account` on the executor if your site requires one.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.batch]
type = "slurm"
n_workers = 2
poll_interval = 10
result_timeout = 300
work_dir = ".pytask/slurm"
partitions = "debug"
time_limit = "00:05:00"
default_resources = { cpus = 1, memory = "256MiB" }
```

Save the following as `task_demo.py`.

```python
import os
from pathlib import Path

from pytask import task


@task(executor="batch")
def task_job(produces=Path("job.txt")):
    produces.write_text(os.environ["SLURM_JOB_ID"])
```

Run `pytask` from the project directory without `-n` or `--parallel-backend`. Batch jobs
start in the project root. Check `job.txt` for the job ID. A second run should skip the
unchanged task.

## Choose resources

- `n_workers` limits outstanding jobs on this executor, including queued jobs. The
  default is four. Each job runs one Python task. Requesting multiple CPUs only helps if
  your code can use them.
- Set `partitions`, `account`, `qos` and `time_limit` directly on the executor. Use
  `default_resources` for per-job CPU, GPU and memory defaults.
- `poll_interval` defaults to ten seconds and must be at least 0.001 seconds. The
  monitor checks result files and capacity at this interval. Executors with the same
  polling and status intervals share one monitor within a build.
- `status_interval` defaults to 60 seconds and controls how often controller state is
  queried. Queries use `squeue` for only the tracked job IDs and are reused between
  refreshes. When a refresh shows no state changes, the next query interval grows by 10
  seconds up to 180 seconds or the configured status interval if larger, then resets
  when a state changes or a job completes. Set `status_interval = 0` to query on every
  poll.
- `result_timeout` allows 300 seconds by default for a completed or missing job's result
  to appear, or for controller access to recover. After that grace period a job without
  a result fails: if Slurm reported `COMPLETED`, the missing result fails as a normal
  task failure; if the controller or accounting state remains unresolved, it fails as
  an unknown execution state. It does not limit queue time, runtime, or command
  timeout. Use `time_limit` to bound runtime.
- `command_timeout` defaults to 60 seconds for `sbatch`, `squeue`, and `sacct`;
  `cancel_timeout` defaults to 10 seconds for `scancel`. Each Slurm command runs in a
  subprocess and is terminated when its timeout expires. Monitor shutdown waits for an
  in-flight poll to finish, which is bounded by these command timeouts.

## Customize a batch job

Override a resource on one task with a single marker. The marker changes the named
profile for that submission only. It does not select the executor.

```python
from pytask import mark, task


@task(executor="batch", resources={"cpus": 4, "memory": "8GiB"})
@mark.slurm(time_limit="01:00:00")
def task_fit(): ...
```

The worker receives the requested CPU count in `SLURM_CPUS_PER_TASK`, or `1` when no CPU
request is set. For GPU jobs use a suitable partition and add `"gpus": 1` to the task
request. Configure the following optional settings directly on the executor.

- `max_pending = 2` starts with room for two submissions. At each scheduling decision
  the executor can admit up to two jobs beyond those observed running, still respecting
  `n_workers`. When polling shows a job has started, pytask checks for more work without
  waiting for that job to finish. This estimate can lag by a polling interval. Omit it
  to use the full admission limit immediately.
- `accounting = true` looks up missing controller records in Slurm's accounting database
  in batches, split into queries of at most 100 IDs or names. A failed chunk aborts the
  query as unavailable instead of returning partial history, so unresolved jobs are
  retried rather than treated as absent. Internal lookups query either IDs or names;
  when a caller supplies both large lists, results are merged by job ID. Known IDs are
  matched by ID and unique job name. Records without an ID are looked up by unique job
  name and creation time. Slurm returns `Submit` timestamps in the cluster's local time
  without an offset; run the coordinator with the same timezone when relying on idless
  lookup. If accounting is unavailable the executor continues checking result files.
  Leave it off on sites without slurmdbd.
- `export = ["PATH", "HOME", "LD_LIBRARY_PATH"]` forwards only the listed submission
  variables. Each must exist when a task is submitted. Inherited `SLURM_*` variables are
  excluded unless listed, while Slurm can add scheduler variables for the new job. The
  backend sets `PYTASK_SLURM_WORKER=1` for compatibility with legacy worker jobs and
  `SLURM_CPUS_PER_TASK`; current workers read `bootstrap.json` instead of that flag.
  Without `export` it passes the full environment. With `export = []` and no provisioned
  runtime, no `PATH` is forwarded, so the batch environment relies on Slurm's default
  `PATH` or paths must be absolute; include `PATH` explicitly or use environment
  provisioning when commands need the submitting `PATH`. Provisioned runtimes add their
  environment `PATH` explicitly.
- `launcher = ["/shared/bin/start-worker"]` prefixes the Python command with a site
  wrapper. For example, a wrapper can load modules and then run `exec "$@"`.
  Alternatively use `launcher = ["apptainer", "exec", "/shared/worker.sif"]` when the
  image and mounts expose the same interpreter and project paths. Each list item is one
  argument. Shell expressions are not expanded.

## Monitor jobs

Use `pytask` in an interactive terminal to see the latest observed state and Slurm job
ID. Use `pytask -v 2` to include pending reasons such as `Resources` or `Priority` when
Slurm supplies them. A queued job is waiting for Slurm. A job marked `retrieving` has
completed and pytask is collecting its result.

The display uses the existing polling interval. Brief states can pass between polls.
Changing state keeps the elapsed timer running, so the time includes queueing. When
using `pytask.build()`, read `report.progress.external_id` from a task's execution
report if `report.progress` is available. Use `report.outcome` for the final result.

Look for `job.json` in each job directory under `work_dir`. For example, from the
project root with the default configuration, run

```console
cat .pytask/slurm/*/job.json
```

Before calling Slurm, pytask writes the task name, a unique job name, a creation time
and the state `SUBMITTING`. After Slurm replies, pytask adds the job ID and updates the
state and pending reason as it polls. A failure to create the initial record prevents
submission. If a later update fails, pytask logs the ID and continues tracking the job
in memory.

If a record stays at `SUBMITTING` after a crash or network error, the job may already be
running. Search for the exact name from the record before retrying.

```console
squeue --user="$USER" --name="JOB_NAME"
sacct --name="JOB_NAME" --starttime=today
```

Adjust the start time for older submissions. Once you know the ID, use
`squeue -j JOB_ID`. Records disappear after successful result transfer but can outlive a
failed or interrupted job. Verify ownership and job name before cancelling an old ID.
Slurm can recycle IDs. The backend checks the name before cancellation and ignores
mismatched controller and accounting records.

Avoid editing inputs or project code while jobs are queued. Workers read shared files
when they run, possibly long after pytask checked those files. Write job files outside
directories that your tasks scan for inputs.

## Restart after an interruption

Before dispatching any tasks, including local tasks, pytask checks prior job records in
each configured Slurm `work_dir`. This check runs for every configured Slurm executor,
even when no task routes to that profile. `work_dir` expands `~` and environment
variables and is anchored at the project root; workspace snapshot exclusion uses the
same expansion. Existing paths are validated before their records are read:
symlinked paths, non-directories, work directories with group or world permissions,
and POSIX ancestor directories that are owned by another user or writable by group or
others without the sticky bit are rejected. Root-level platform symlinks that resolve
to a safe root-owned directory (for example `/tmp` on macOS) are accepted, but a
symlinked `work_dir` itself is not. Group-writable or differently owned shared project
roots do not meet the ancestor requirement; place `work_dir` in a directory owned by
you, such as a private directory under your home or scratch area on the same cluster.
Temporary directories under a normal root-owned sticky `/tmp` remain usable. Keep the
chosen path stable between builds. A job that is still active or whose termination
cannot be verified blocks the build. The message identifies the first conflicting
record.

1. Check the job name and ID using the commands above. Wait for active jobs to finish or
   cancel them after verifying ownership. Allow time for cancellation to complete.
1. If the controller has purged a record, `accounting = true` lets pytask check
   historical states by known ID and name, or by unique name and creation time for
   records without an ID. Use the same accounting setting for profiles sharing a
   directory.
1. If pytask still cannot verify the job, confirm independently that it has stopped
   before moving its entire job directory outside `work_dir`. Keep the files private.
1. Run pytask again. Tasks can run again even if a previous worker wrote outputs. Check
   for external side effects before restarting.

The check uses existing records. It cannot protect builds that start simultaneously
before either writes a record, jobs in a different directory, or missing records. Run
one coordinator at a time. Pytask does not resume or cancel earlier jobs.

## Diagnose a failed build

Use `squeue -u "$USER"` to check pending jobs and `sacct -j JOB_ID` for historical
status where accounting is available. Python task exceptions appear in the pytask
report. For infrastructure failures, inspect the reported job directory and `job.log` if
the batch script started. A missing result can mean a worker crashed, a path was
inaccessible or the filesystem was slow to publish a change.

Local option validation errors fail the task after removing its job files. If Slurm
submission fails after the request may have reached the controller, the job may already
be queued. If controller access or a missing job's status remains unresolved past
`result_timeout` and no result is available, a worker may still be writing files. In
either uncertain case pytask stops submitting tasks across all executors, even below
`--max-failures`. Check the recorded name or job ID before retrying. A confirmed
terminal failure follows the ordinary failure limit. Each Slurm command runs as a
subprocess with a configurable timeout, so a slow controller or accounting query cannot
block the coordinator indefinitely.

The backend requests cancellation when pytask cancels a submitted future. If the worker
publishes a valid result before cancellation is confirmed, pytask retrieves that late
result once and removes the job directory instead of discarding it. If the
coordinator dies or loses controller access, check for surviving jobs before restarting
and use `scancel JOB_ID` for any unwanted jobs. Builds cannot reattach to earlier jobs.

```{warning}
Use a trusted private shared directory for `work_dir`. Relative paths resolve
against the project root. Job files contain executable pickles and may include
sensitive task data. Limit environment export when the submitting process has credentials.
The backend writes `job.sh` with Unix line endings and mode `0600` via a private
temporary file and atomic replacement, so pre-existing symlinks are not followed, and
rejects a pre-existing symlinked `standard_output`. That `job.log` check is best-effort:
it cannot close a race between validation and the scheduler opening the file, and it
does not protect output paths whose parent directory is shared or untrusted. The
backend relies on the private job directory below `work_dir` for this protection. The
backend removes job files after reading a valid result. Inspect and remove leftover
directories only after confirming that their jobs have stopped.
```

## Resource accounting and migration

The scheduler reserves the requested quantities. Slurm receives `cpus_per_task`,
`memory_per_node` rounded up to whole MiB, and `gpus`. Rounding only affects the job
submission. Zero omits the option. Custom resources stay in pytask.

When upgrading experimental configurations, move job options out of the old `resources`
or `slurm_resources` table. Move CPU, memory and GPU settings to `default_resources`
using `cpus`, `memory` and `gpus`. Move partition, account, QoS and time limit to the
executor itself. Replace resource markers with `@task(resources=...)`. The executor's
`resources` table now limits aggregate reservations. For example,
`resources = { gpus = 1 }` limits the total to one GPU. Use
`default_resources = { gpus = 1 }` to request one GPU per job.
