# Run tasks on Slurm

Use a named Slurm executor to send individual tasks to a cluster while pytask runs the
rest of the workflow locally. Each ready Slurm task gets one batch job. Keep the
submitting process alive so it can collect results and schedule dependent tasks.

## Prepare the submission host

This experimental backend requires development versions of pytask and pytask-parallel
with the experimental execution engine. On a submission host where your site permits
long-running processes, check that `sinfo` shows your partition and that you can submit
a job. Load your site's Slurm environment first.

Install [PySlurm](https://github.com/PySlurm/pyslurm) on the submission host. Match its
major and minor version to `sinfo --version`. Building the bindings requires the
matching Slurm headers and shared libraries. For Slurm 24.11, for example, use a 24.11.x
build of PySlurm. Verify access from the Python environment you use for pytask.

```console
python -c "import pyslurm; print(len(pyslurm.Jobs.load()))"
```

Compute nodes must see the same absolute paths for the Python interpreter, project,
working directory, dependencies, products and job files. Install your task dependencies
and both pytask packages in that environment. The backend runs the submitting
interpreter directly, without activating a shell profile or staging files.

## Submit your first task

Save this configuration in `pyproject.toml`. Replace `debug` with a partition you can
use. Add an `account` under `resources` if your site requires one.

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.executors.batch]
type = "slurm"
n_workers = 2
poll_interval = 10
result_timeout = 300
work_dir = ".pytask/slurm"

[tool.pytask.ini_options.executors.batch.resources]
partitions = "debug"
time_limit = "00:05:00"
cpus_per_task = 1
memory_per_node = "256M"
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

Run `pytask` from the project directory without `-n` or `--parallel-backend`. Check
`job.txt` for the job ID. A second run should skip the unchanged task.

## Choose resources

- `n_workers` limits outstanding jobs on this executor, including queued jobs. The
  default is four. Each job runs one Python task. Requesting multiple CPUs only helps if
  your code can use them.
- `resources` accepts PySlurm's `partitions`, `account`, `qos`, `time_limit`,
  `cpus_per_task`, `memory_per_node` and `gpus` options. Omit the table to use PySlurm
  and site defaults. Create another named executor for a different profile and select it
  with the task decorator. Limits apply separately to each profile.
- `poll_interval` defaults to ten seconds. Executors with the same interval share one
  controller query per poll within a build. Once Slurm confirms completion, the monitor
  checks only the result file for that job. Respect your site's polling guidelines,
  especially on large clusters.
- `result_timeout` allows 300 seconds by default for a completed or missing job's result
  to appear, or for controller access to recover. It does not limit queue time or
  runtime. Use `time_limit` to bound runtime.

## Monitor jobs

After submission, look for `job.json` in each job directory under `work_dir`. For
example, from the project root with the default configuration, run

```console
cat .pytask/slurm/*/job.json
```

Each record pairs a pytask task name with its Slurm job ID. Use `squeue -j JOB_ID` to
inspect a job. Records disappear after successful result transfer. A record can outlive
the job after a failure or interruption. Verify ownership and job name before cancelling
an old ID. If the submission host cannot write a record, it logs the ID and continues
tracking the job in memory.

Avoid editing inputs or project code while jobs are queued. Workers read shared files
when they run, possibly long after pytask checked those files. Write job files outside
directories that your tasks scan for inputs.

## Diagnose a failed build

Use `squeue -u "$USER"` to check pending jobs and `sacct -j JOB_ID` for historical
status where accounting is available. Python task exceptions appear in the pytask
report. For infrastructure failures, inspect the reported job directory and `job.log` if
the batch script started. A missing result can mean a worker crashed, a path was
inaccessible or the filesystem was slow to publish a change.

The backend requests cancellation when pytask cancels a submitted future. If the
coordinator dies or loses controller access, check for surviving jobs before restarting
and use `scancel JOB_ID` for any unwanted jobs. Builds cannot reattach to earlier jobs.

```{warning}
Use a trusted private shared directory for `work_dir`. Relative paths resolve
against the project root. Job files contain executable pickles and may include
sensitive task data. The backend exports the submission environment to each job.
The backend removes job files after reading a valid result. Inspect and remove
leftover directories only after confirming that their jobs have stopped.
```
