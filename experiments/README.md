# Slurm experiments

Run the following commands in an environment containing this checkout and the pinned
pytask. The local benchmark uses a fake controller, writes payloads to temporary storage
and never submits a job.

```sh
python -m experiments.slurm_local
```

On one cloud computer, 500 simulated submissions with 64 KiB payloads took 0.72 s.
Processing two snapshots including metadata writes took 0.28 s. This excludes worker
execution, real RPCs and shared network storage.

## Cluster checks

On an isolated test cluster with the matching PySlurm installed, run from a shared
checkout. Set the directory variable only on a trusted integration runner. The test
submits one job with site defaults. Keep untrusted PRs off this runner. The ordinary
test suite uses a fake controller and skips the live job.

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

On a single Slurm 24.11.5 node with PySlurm 24.11.0, individual submissions took 13.9 ms
and all outputs appeared within 3.52 s. The array took 1.7 ms to submit and 11.51 s for
all outputs. The array had a two-element concurrency limit and the individual jobs used
the site default. This is a submission experiment, not a controlled throughput
comparison. Output checks have 0.5 s resolution.

## Implications for pytask

- [Submitit](https://github.com/facebookincubator/submitit/blob/main/submitit/slurm/slurm.py)
  handles array ranges.
  [Nextflow](https://github.com/nextflow-io/nextflow/blob/master/modules/nextflow/src/main/groovy/nextflow/executor/SlurmExecutor.groovy)
  carries array identity into its executor. Group only ready tasks with identical
  resources and launch settings. Preserve independent futures, cancellation and output
  paths for each element. The current backend submits individual jobs.
- [Snakemake](https://github.com/snakemake/snakemake-executor-plugin-slurm/blob/main/snakemake_executor_plugin_slurm/__init__.py)
  checks scheduler tool availability.
  [Parsl](https://github.com/Parsl/parsl/blob/master/parsl/providers/slurm/slurm.py)
  maps accounting states to job states. Here accounting is optional and a missing record
  is inconclusive. Do not retry an ambiguous submission. Requeuing would require
  attempt-specific results to avoid accepting an earlier attempt's output.
- [Dask Jobqueue](https://github.com/dask/dask-jobqueue/blob/main/dask_jobqueue/slurm.py)
  provisions workers for a cluster. A persistent allocation could amortize Python
  startup for tiny tasks but requires separate allocation and task lifetimes. The
  current admission estimate uses observed running jobs. An engine wakeup for capacity
  changes would allow prompt refill without waiting for task completion.
