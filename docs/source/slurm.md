# Run tasks on Slurm

Use a named Slurm executor to send tasks to a cluster while pytask runs the rest of the
workflow locally. Keep the submitting process alive so it can collect results and
schedule dependent tasks. By default each ready Slurm task gets one batch job. Opt in
explicitly to compatible task arrays, submission throttling, or persistent worker
allocations when that matches your workload.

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
  task failure; if the controller or accounting state remains unresolved, it fails as an
  unknown execution state. It does not limit queue time, runtime, or command timeout.
  Use `time_limit` to bound runtime.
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
  retried rather than treated as absent. A failed accounting query is recorded only for
  unresolved jobs; healthy jobs and array siblings with a known controller state keep
  their state and are not poisoned. Internal lookups query either IDs or names; when a
  caller supplies both large lists, results are merged by job ID. Known IDs are matched
  by ID and unique job name. Records without an ID are looked up by unique job name and
  creation time. Slurm returns `Submit` timestamps in the cluster's local time without
  an offset; run the coordinator with the same timezone when relying on idless lookup.
  If accounting is unavailable the executor continues checking result files. Leave it
  off on sites without slurmdbd.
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

All advanced options are validated before contacting Slurm. `batch_window` other than
its default requires `array_size > 1`; `max_tasks_per_allocation`,
`allocation_idle_timeout` and `allocation_teardown_timeout` other than their defaults
require `allocation = "persistent"`. Omitting options preserves the one-job-per-task
behavior of earlier versions. The option table is:

| Option                        | Default      | Purpose                                                        |
| ----------------------------- | ------------ | -------------------------------------------------------------- |
| `array_size`                  | `1`          | Maximum compatible tasks per Slurm array (`1` disables arrays) |
| `batch_window`                | `0.05`       | Seconds to wait for more compatible tasks before flushing      |
| `array_concurrency`           | `null`       | Optional `%N` limit passed in `sbatch --array`                 |
| `max_pending_arrays`          | `null`       | Maximum submitted arrays whose elements are not all finished   |
| `max_submissions`             | `null`       | Maximum `sbatch` submissions per `submission_window`           |
| `submission_window`           | `60`         | Rolling window in seconds for `max_submissions`                |
| `min_submission_interval`     | `0`          | Minimum seconds between consecutive `sbatch` calls             |
| `allocation`                  | `"per_task"` | `"per_task"` or `"persistent"` worker allocation reuse         |
| `max_tasks_per_allocation`    | `null`       | Tasks before a persistent worker exits and is replaced         |
| `allocation_idle_timeout`     | `300`        | Seconds an idle persistent worker stays alive                  |
| `allocation_teardown_timeout` | `10`         | Seconds to wait for persistent worker session teardown         |
| `reconcile`                   | `"check"`    | `"check"` or `"clean"` safe terminal records at build startup  |

## Arrays and batching

Set `array_size` above one to batch compatible tasks into one Slurm array job:

```toml
[tool.pytask.ini_options.executors.batch]
type = "slurm"
n_workers = 8
array_size = 4
batch_window = 0.05
array_concurrency = 2
partitions = "debug"
```

pytask stages each task in its own private payload directory under `work_dir`, then
groups tasks whose submission request is identical. The compatibility key includes the
resolved Slurm job options from the profile and task markers (partition, account, QoS,
time limit, CPU, memory and GPU request), the full task resource request, priority
markers (`try_first` and `try_last`), exported and activated environment values, the
launcher and the resolved runtime/working directory. Tasks with different resource
overrides or markers are never mixed in one array. A group of one task is submitted as
an ordinary job.

The buffer flushes deterministically when a group reaches `array_size`, when
`batch_window` elapses from the first buffered task, when `flush()` is called, or during
shutdown, which performs a final drain. Setting `batch_window = 0` disables batching.
Cancelling a buffered task removes its payload before submission without contacting
Slurm. Buffered tasks remain admitted against the executor's capacity, and
`max_pending_arrays` backpressure holds additional arrays until earlier arrays finish.
No group waits indefinitely: every buffered group has a finite window.

Array jobs use one-based indices `--array=1-N` (or `1-N%M` with `array_concurrency`).
The batch script maps `SLURM_ARRAY_TASK_ID` with an explicit shell `case` statement to
the corresponding private payload directory; an unexpected index exits with an error.
Each element has its own `job.json` with `array_task_id` and `array_size`, its own
future, result file, cancellation request identity (`JOBID_INDEX` in progress reports)
and its own payload and result directory. The first element directory holds the shared
`job.sh` until that element's result is collected. Slurm stdout/stderr uses per-element
log files with the `%A_%a` pattern directly below `work_dir`, outside all removable
element directories, so later elements can keep writing after earlier elements finish.
The array log files are removed together only after every element finishes; ambiguous
submission or unknown execution states preserve them with the diagnostic directories.

Monitoring queries the controller by array parent ID and resolves either exact element
rows or compressed pending ranges such as `1,3-5:2%2`. A failed, timed out or cancelled
element fails only its own future; sibling elements can still succeed. Cancelling one
element verifies its name before calling `scancel JOBID_INDEX`. Cancelling an array by
parent ID or job name is available through the inspection commands described below. If
an element disappears from the controller, accounting can supply terminal states when
`accounting = true`; without terminal evidence the element fails as unknown after
`result_timeout`, preserving its files instead of guessing success. Parent array rows
never authorize a missing element. Restart checks validate array element records under
the same strict rules as ordinary job records, including duplicate identities and mixed
array/non-array shapes.

## Throttling and limits

Submission rate limits apply to `sbatch` calls (one per ordinary job or array):

- `min_submission_interval` enforces a minimum delay between consecutive submissions.
- `max_submissions` allows at most that many submissions inside any rolling
  `submission_window` seconds.
- `array_concurrency` passes `%N` in `--array`, so Slurm limits concurrent elements of
  one array.
- `max_pending_arrays` limits how many submitted arrays (groups of two or more tasks)
  may have unfinished elements at once.

Limits are evaluated in FIFO order across compatible and incompatible groups, so tasks
are not starved by later arrivals. When a limit blocks a group, its tasks stay buffered
and capacity-accounted; when elements finish or are cancelled, the next group proceeds.
New persistent allocation submissions also obey `max_submissions` and
`min_submission_interval`; assigning a task to an existing allocation does not consume
submission capacity and is not delayed by the limiter. The limiter is a pure state
machine with an injectable clock, so tests do not need to sleep. Defaults disable all
throttling. Explicit `flush()` and final shutdown drain submit buffered groups
immediately so a shutdown cannot be held indefinitely by a rate limit; ongoing
scheduling respects the configured limits.

## Persistent allocations

Set `allocation = "persistent"` to let one Slurm allocation execute multiple tasks
sequentially. This is opt-in and cannot be combined with `array_size > 1`.

```toml
[tool.pytask.ini_options.executors.batch]
type = "slurm"
n_workers = 4
allocation = "persistent"
max_tasks_per_allocation = 20
allocation_idle_timeout = 300
allocation_teardown_timeout = 10
```

pytask submits a persistent allocation job per compatible resource request only when no
idle allocation is available. The allocation runs
`python -m pytask_parallel.workers.persistent` with the prepared runtime or interpreter.
Before decoding any task it initializes the worker bootstrap/runtime once (interpreter,
import paths, source map and working directory). The coordinator assigns tasks through
private per-allocation `inbox` files; the worker claims assignments atomically, verifies
that the task's runtime ID matches the allocation runtime, executes one task at a time,
and publishes each task result into that task's own payload directory. The worker also
writes `running`, `cancelled`, `stopped` markers and a `state.json` heartbeat for
diagnostics and recovery. Each allocation holds at most one active task, which bounds
shared-storage queue and memory use; parallelism comes from multiple allocations.
`max_tasks_per_allocation` limits reuse and `allocation_idle_timeout` lets an idle
allocation exit cleanly so resources are not held forever. Task results clean their
directories as usual. A normal allocation stop removes its allocation directory only
after a valid `stopped` marker confirms a clean stop with no worker session teardown
errors; missing, malformed, symlinked or unreadable markers and teardown failures
preserve the allocation directory and its diagnostics. Invalid markers never override an
active controller state or authorize cleanup.

Each allocation worker keeps one reusable pytask `WorkerSession` per runtime ID and
`TaskWorker` policy in the worker-owned `owned_sessions` registry. Worker setup hooks
and registered cleanup resources/state initialize once per allocation worker process,
task setup and task teardown hooks run for every task, and shared session
state/resources persist across tasks in that allocation. On a graceful allocation stop
(including idle timeout, task limit, coordinator shutdown or CLI cancel), the worker
closes its sessions, runs worker teardown hooks and unwinds resources in LIFO order.
Teardown failures are logged and recorded in `state.json` (`session_teardown_errors`),
`teardown.json` and the `stopped` marker (`teardown_errors`); the coordinator then
preserves the allocation directory and marks its record with a teardown error instead of
deleting diagnostics. A replacement allocation runs in a fresh worker process with a
fresh session. Sessions are keyed by runtime ID and worker policy, and tasks whose
bootstrap runtime differs from the allocation runtime fail before decoding. The
allocation compatibility key also includes the bootstrap runtime ID, so tasks using a
different provisioned runtime or snapshot start a separate allocation instead of reusing
an incompatible worker. Short-lived per-task and array jobs keep the default one-shot
session lifecycle.

`allocation_teardown_timeout` bounds how long coordinator shutdown waits for a worker to
finish closing sessions after observing the stop marker. On POSIX systems the persistent
worker installs `SIGTERM` and `SIGINT` handlers while running so an external stop
interruption runs the same session teardown and writes the `stopped` marker; subsequent
signals during teardown are ignored and the previous handlers are restored before exit.
Windows has no equivalent signal handler. If a fresh worker heartbeat or a `state.json`
in `stopping`/`stopped` shows that session teardown is still active when the timeout
expires, shutdown leaves the allocation running and preserves its directory instead of
calling `scancel` during teardown; inspect it with `pytask slurm` afterwards.

Task exceptions are ordinary per-task `TaskResult` failures and do not kill the
allocation, so later tasks can reuse it. Infrastructure failures have explicit
semantics:

- A known terminal allocation failure (`NODE_FAIL`, `TIMEOUT`, `FAILED`, `CANCELLED`)
  fails the assigned task with a `RuntimeError` naming the allocation state, preserving
  both directories.
- A missing controller record or controller outage past `result_timeout` fails the task
  as `ExecutionStateUnknownError`, records the allocation state as `UNKNOWN`, preserves
  all files and blocks the next startup until reconciled.
- A `COMPLETED` controller state or valid `stopped` marker without a task result keeps
  polling for the result up to `result_timeout`, then fails the active task as a normal
  `RuntimeError`; the allocation directory is removed only when a valid marker confirms
  a clean stop, and a later submission starts a fresh allocation.
- If the allocation is `CANCELLED` externally while a task is active without a task
  cancellation request, the task fails as `ExecutionStateUnknownError` and all files are
  preserved. If cancellation was requested for the task, confirmed cancellation is
  handled cooperatively as described below.
- Cancelling a persistent task writes a `cancel` marker. If the worker has not started
  the task it acknowledges with `cancelled` and the future is cancelled; if the task is
  already running, a completed result still wins. If cancellation is unconfirmed past
  `result_timeout`, the task fails as unknown and the allocation is retired. A retired
  allocation is never cleaned even if a later clean `stopped` marker appears: its
  directory and per-task files are preserved and the allocation record stays marked with
  a cancellation error. To stop a running task immediately, cancel its allocation with
  the CLI/admin tools (the active task then fails as unknown because it was terminated
  without a result).

Persistent reuse is not beneficial for a handful of tasks, when tasks have heterogeneous
resource requests or markers (each compatibility group needs its own allocation), or
when task runtime is large compared with interpreter startup. It also does not provide a
fresh interpreter per task: tasks run sequentially in one process, so process-global
changes such as `os.chdir`, `os.environ`, module globals or logging setup can outlive a
task. Each task still gets an independent result, capture context and payload directory,
and tracebacks remap through the same runtime source map, but choose `per_task` or
`array_size` when tasks require strict per-process isolation.

Environment provisioning and source snapshots work in both array and persistent modes:
the resolved runtime is baked into `bootstrap.json`, exported/activation environment and
launch command, and persistent workers refuse to decode a task whose runtime ID differs
from the allocation.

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

## Inspect, cancel and reconcile recorded jobs

The `pytask slurm` command group works without a running build and reads only records
directly below `--work-dir` (default `.pytask/slurm`). It never follows symlinked job
directories or records, and every admin entry validates `--work-dir` with the same
symlink, ownership and permission rules as the build restart check before reading any
records. JSON output is available with `--json` for scripts.

```console
pytask slurm jobs --work-dir .pytask/slurm
pytask slurm inspect 12345 --json
pytask slurm inspect JOB_NAME
pytask slurm cancel 12345 --dry-run
pytask slurm cancel 12345 --yes
pytask slurm cancel 12345_2 --yes
pytask slurm reconcile --action report
```

`jobs` lists each record's kind, task, job ID/array element ID, record state, age,
owning record path, classification and diagnostics. `inspect` shows the same detail for
a selector (numeric ID, `JOBID_INDEX`, job name, task name or directory). Add
`--accounting` to check Slurm accounting when the controller no longer has a record.

`cancel` always queries the controller again and verifies that the record belongs to
this work directory, that the controller row has the recorded job name and expected
ID/array element, and that the job is not already terminal. Recycled IDs, missing rows,
name mismatches, malformed records and controller failures are refused without calling
`scancel`. Select a parent array ID (or array job name) to cancel the whole array, or an
element ID `JOBID_INDEX` to cancel just that element. Cancelling a persistent task
verifies its allocation first and writes a cooperative cancel marker instead of calling
`scancel`. `--dry-run` performs all verification and prints planned actions without
cancelling. Without `--yes`, the CLI prompts for confirmation. `--all` selects every
valid record. The API exposes the same operations as `SlurmBackend.inspect_jobs()`,
`SlurmBackend.reconcile(action=...)`,
`SlurmBackend.cancel_jobs([...], dry_run=..., yes=...)` and the module functions in
`pytask_parallel.slurm_admin`.

Avoid editing inputs or project code while jobs are queued. Workers read shared files
when they run, possibly long after pytask checked those files. Write job files outside
directories that your tasks scan for inputs.

## Restart after an interruption

Before dispatching any tasks, including local tasks, pytask checks prior job records in
each configured Slurm `work_dir`. This check runs for every configured Slurm executor,
even when no task routes to that profile. `work_dir` expands `~` and environment
variables and is anchored at the project root; workspace snapshot exclusion uses the
same expansion. Existing paths are validated before their records are read: symlinked
paths, non-directories, work directories with group or world permissions, and POSIX
ancestor directories that are owned by another user or writable by group or others
without the sticky bit are rejected. Root-level platform symlinks that resolve to a safe
root-owned directory (for example `/tmp` on macOS) are accepted, but a symlinked
`work_dir` itself is not. Group-writable or differently owned shared project roots do
not meet the ancestor requirement; place `work_dir` in a directory owned by you, such as
a private directory under your home or scratch area on the same cluster. Temporary
directories under a normal root-owned sticky `/tmp` remain usable. Keep the chosen path
stable between builds. A job that is still active or whose termination cannot be
verified blocks the build. The message identifies the first conflicting record. For
array records, each element is checked independently through its parent array ID;
compressed pending rows count as active and parent accounting rows do not prove an
element stopped.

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

The default `reconcile = "check"` keeps this behavior and leaves terminal records on
disk. Set `reconcile = "clean"` on the executor to automatically clean records that are
provably terminal with a valid result or provably terminal without a result before the
same guard runs. Active and uncertain records still block the build; profiles sharing a
`work_dir` must use the same `reconcile` and `accounting` settings.

`pytask slurm reconcile` classifies every record without changing files for
`--action report` (the default), or removes safe records with `--action clean` and moves
them under `work_dir/.reconciled/` with `--action archive`. If a clean or archive
operation fails, the record reports `applied = "error"` with a diagnostic and the files
stay in place. It uses the same evidence as the restart guard:

- **terminal with valid result**: the record/controller/accounting proves the job ended
  and `result` is a readable `TaskResult`. Safe to clean or archive. Reconciliation
  never adopts this result into a new build or another task run; it only validates the
  file type and removes/archives the whole job directory. New task runs execute fresh
  submissions, and pytask's own skipping rules decide whether a task is up to date.
- **terminal without result**: the job is definitely terminal (record state, controller,
  accounting, or a valid allocation `stopped` marker without teardown errors) but has no
  result. Safe to clean or archive and allow a new run under your policy; check external
  side effects first. Allocation records with invalid stopped markers, non-empty
  `teardown_errors` or recorded allocation errors stay uncertain and block restart
  cleanup even when the controller reports a terminal state.
- **active**: the controller reports a pending or running job (including array elements
  represented by compressed pending rows). Protect and block it; cancel explicitly only
  after ownership/name verification.
- **uncertain**: the controller is unreachable, the record is missing/purged without
  accounting evidence, the name does not match (possibly a recycled ID), a record is
  malformed, a result file is invalid, an array element is missing, or a persistent task
  has no matching allocation record. Never resubmit or delete automatically; files stay
  in place with actionable diagnostics.

For persistent allocations, `job.json` tracks the allocation while each task has its own
`task.json` and result directory. Task classification follows its allocation: active or
uncertain allocations protect all their task directories; once the allocation is
provably terminal, task directories with valid results are terminal with result, those
without a result are terminal without result, and a missing allocation record is
uncertain.

Recovery procedure during an interruption at any boundary:

1. Run `pytask slurm jobs` (add `--accounting` if available) or `pytask slurm reconcile`
   to see the classification and diagnostics. A record after creation but before
   submission has no numeric ID; after submission but before state update it has an ID
   and name; during monitoring it carries the last observed state; after a result it has
   a valid result file.
1. Check active jobs by name and ID above. Wait for them to finish or cancel them after
   verifying ownership with `pytask slurm cancel ... --dry-run` and `--yes`. Allow time
   for cancellation to complete.
1. If the controller purged a record, `accounting = true` lets pytask check historical
   states by known ID and name, or by unique name and creation time for records without
   an ID, and by array parent/element identity.
1. Apply `pytask slurm reconcile --action clean` or `--action archive` only for safe
   terminal records, or automatically with `reconcile = "clean"`. Uncertain records must
   be resolved manually: confirm they have stopped before moving their directory outside
   `work_dir`. Keep files private.
1. Run pytask again. Tasks can run again even if a previous worker wrote outputs. Check
   for external side effects before restarting.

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

The backend requests cancellation when pytask cancels a submitted future. For arrays it
cancels only the affected element. If the worker publishes a valid result before
cancellation is confirmed, pytask retrieves that late result once and removes the job
directory instead of discarding it. Use `pytask slurm cancel` for a whole array or other
recorded jobs. If the coordinator dies or loses controller access, run
`pytask slurm reconcile` and inspect surviving jobs before restarting; use
`pytask slurm cancel JOB_ID --yes` (or `scancel` after verifying ownership) for unwanted
jobs. Builds cannot reattach to earlier jobs or adopt their results.

```{warning}
Use a trusted private shared directory for `work_dir`. Relative paths resolve
against the project root. Job files contain executable pickles and may include
sensitive task data. Limit environment export when the submitting process has credentials.
The backend writes `job.sh` with Unix line endings and mode `0600` via a private
temporary file and atomic replacement, so pre-existing symlinks are not followed, and
rejects a pre-existing symlinked `standard_output`. That `job.log` check is best-effort:
it cannot close a race between validation and the scheduler opening the file, and it
does not protect output paths whose parent directory is shared or untrusted. Single-job
and allocation output paths live in private job directories below `work_dir`; array
outputs use hidden `%A_%a` log files directly below `work_dir` and are removed only when
the array finishes with known states. The backend removes job files after reading a
valid result. Inspect and remove leftover directories or preserved array logs only
after confirming that their jobs have stopped.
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
