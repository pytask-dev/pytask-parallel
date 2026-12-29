# Architecture, constraints, and integration seams for reusable remote environment provisioning

Research for
[pytask-dev/pytask-parallel#246](https://github.com/pytask-dev/pytask-parallel/issues/246)
("Explore reusable environment provisioning for remote executors"), with context from
[#245](https://github.com/pytask-dev/pytask-parallel/issues/245) ("Support SSHCluster in
the Dask executor").

Scope of this subagent: existing architecture/constraints/integration seams in local
repositories only. No repository files or branches were modified. Snapshots were
extracted with `git archive` to
`C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\snap\*` and `...\pytask_main\*`;
small experiments are under `...\issue-246\experiments\`.

Unless stated otherwise:

- **[Observed]** = directly read in source/tests/docs or confirmed by an experiment.
- **[Analysis / Proposal]** = conclusion or design idea, not existing behavior.

## Revision map and repository state

| Repository / ref                                           | Commit / URL                                                                   | Notes                                                                                                                                                                                                                                                                         |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pytask-parallel` `origin/main`                            | `525d5ee` ([tree](https://github.com/pytask-dev/pytask-parallel/tree/525d5ee)) | New experimental execution adapters (`adapters.py`, `asyncio_executor.py`, `event_loop.py`, `execute.py`), but still uses legacy remote staging (`RemotePathNode`) and simple `ParallelExecutor`; no Slurm/Coiled named executors.                                            |
| `pytask-parallel` `origin/codex/resource-integration`      | `a39b589` ([tree](https://github.com/pytask-dev/pytask-parallel/tree/a39b589)) | Most complete combination inspected: named Dask/Coiled/Slurm executors, staged inline/shared transports, Slurm monitor/restart checks/resources/progress, canonical Slurm requests. Pins `pytask` rev `fa6dd59d8632a30366c846a1244fccf92eeb90f8` in `pyproject.toml:152-154`. |
| `origin/codex/slurm-spike`                                 | `6a76cf0`                                                                      | Slurm spike with automatic job arrays and launcher/export options; `docs/source/slurm.md`; `slurm.py`.                                                                                                                                                                        |
| `origin/codex/slurm-requests`                              | `3fd754b`                                                                      | Canonical Slurm request flattening; resource translation.                                                                                                                                                                                                                     |
| `origin/codex/slurm-progress` / local `review/slurm-inbox` | `b9f8fb8`                                                                      | Slurm progress/ID reporting and shared polling integration.                                                                                                                                                                                                                   |
| `origin/codex/remote-submission`                           | `1722e14`                                                                      | Bounded staging and cooperative submission cancellation; introduces `remote.py`/`transport.py`.                                                                                                                                                                               |
| `origin/codex/inline-transport`                            | `ae4d494`                                                                      | Inline task input/product staging indexed by manifest path.                                                                                                                                                                                                                   |
| `origin/codex/named-transports`                            | `d5db90a`                                                                      | Named inline/shared transport graph and worker mount checks.                                                                                                                                                                                                                  |
| `origin/codex/named-coiled`                                | `e66cb90`                                                                      | Named Coiled executors.                                                                                                                                                                                                                                                       |
| `origin/codex/composed-backends`                           | `559f4a4`                                                                      | Staged execution composed with a bound Coiled backend; `StagingExecutor`.                                                                                                                                                                                                     |
| `origin/codex/worker-integration`                          | `5674b05`                                                                      | Explicit local/external Dask clients, coordinator routing, startup overlap; `DaskBackend` in `adapters.py`.                                                                                                                                                                   |
| `pytask` local `origin/main`                               | `b564d324` ([tree](https://github.com/pytask-dev/pytask/tree/b564d324))        | Experimental executor protocol in `src/_pytask/executors.py` and `execution.py`; `TaskWorker`; lockfile `pytask.lock`.                                                                                                                                                        |
| `pytask` pinned by resource/Slurm branches                 | `fa6dd59`                                                                      | Has `get_task_resources`, `TaskProgress`, `ExecutionStateUnknownError`, capacity `limit`, `shutdown(pending)`; local clone has this object but it is not an ancestor of local `origin/main` (and `origin/main`'s `pytask-parallel` pin `16f5a6e5` is not present locally).    |

**[Observed] Branch topology:** `origin/main` (`525d5ee`) and the `codex/*` remote
branch series share merge-base `cb9b1de` (v0.6.0). The `codex/*` series contains the
richer remote/Slurm/Coiled work; `origin/main` evolved separately toward dataclasses and
a lazy event-loop runner. The resource/Slurm branches pin a newer `pytask` commit
(`fa6dd59`) whose executor API differs from local `origin/main`:

| API element                     | `pytask` local `origin/main` (`b564d324`)       | `pytask` pinned `fa6dd59`                                                         |
| ------------------------------- | ----------------------------------------------- | --------------------------------------------------------------------------------- |
| `Capacity`                      | `total`, `available` (`executors.py:43-57`)     | `total`, `limit`, `Capacity.fixed()/unlimited()` (`executors.py`)                 |
| `Executor.shutdown`             | `shutdown(self) -> None` (`executors.py:81-82`) | `shutdown(self, pending, /) -> None`                                              |
| Progress / resources            | no `TaskProgress` / `get_task_resources`        | `TaskProgress`, `TaskStatus`, route `resources`/`default_resources` normalization |
| `pytask-parallel` pyproject pin | `16f5a6e5...`                                   | `fa6dd59...`                                                                      |

**Implication:** an environment layer should sit behind the `pytask-parallel`
adapter/backend protocols rather than depending on unstable core details, and branch
choice matters for tests.

______________________________________________________________________

## 1. Current executor/transport protocol and lifecycle

### 1.1 Core executor protocol [Observed]

In `pytask@origin/main:src/_pytask/executors.py`:

- `Resources` / `Capacity`: worker-count admission snapshots (`lines 28-57`).
- `Executor` protocol (`lines 64-82`):
  - `capacity() -> Capacity`: **"Return a cheap snapshot without provisioning
    workers."**
  - `submit(task) -> Future[TaskResult]`: future settles even on worker failure;
    `cancel()` requests cancellation without waiting; if cancellation fails, eventual
    result remains available.
  - `shutdown() -> None`: "Wait for outstanding work to settle and release owned
    resources."
  - Class docstring (`lines 65-69`): "Instances are created at build startup. Defer
    worker provisioning until the first submission and support shutdown without a
    submission."
- `ExecutorRegistry` (`lines 136-239`):
  - Per-build registry. `register(name, factory, *, shared_memory, exclusive_process)`
    declares environment properties. If a factory accepts `notify_capacity_changed`, the
    core passes a thread-safe wakeup callback (`executors.py:143-169`;
    `execution.py:41-50, 123-128`).
  - `bind(config)` turns `config["_named_executors"]` into `partial(factory, **options)`
    while **not** calling factories (`executors.py:179-239`). A task's route is stored
    as `task.attributes["_executor"]` (`resolve_route`, `lines 242-269`).
  - Factories for registered executors that declare `shared_memory`/`exclusive_process`
    receive a prebuilt serializable `worker: TaskWorker` (`executors.py:231-238`;
    `task_worker.py:54-68`).
- `ExecutionLoop` (`pytask@origin/main:src/_pytask/execution.py`):
  - For every named executor, constructs the adapter object at the start of execution
    (`lines 116-129`) — **constructor creation is allowed; provisioning is not**.
  - Scheduler loop computes `capacity()` for every executor on **every scheduling pass**
    before waiting on futures (`lines 136-168`), so `capacity()` must be local, cheap,
    and side-effect-free.
  - `_dispatch` runs `decide_task` (skipping/freshness/explain) and `setup` hooks
    **before** calling `executor.submit(task)` (`lines 215-235`). A skipped task
    therefore never reaches `submit`. Exceptions from decide/setup/submit are recorded
    as a task `ExecutionReport` (`lines 230-232`).
  - `_shutdown` first calls `cancel()` on all pending futures (collecting errors with
    notes), then calls every executor's `shutdown()` in reverse executor order even
    after exceptions, then `_reconcile` checks all pending futures (`lines 170-213`).
    Any future still unsettled after shutdown produces `ExecutionStateUnknownError`
    (`lines 198-213`).
  - `_record` sets `session.should_stop = True` for `ExecutionStateUnknownError` or
    `KeyboardInterrupt` (`lines 276-292`); `pytask_execute_task_process_report` stops on
    failure limit (`pytask execute.py:360-385`).
  - Dry-run/explain substitutes `SequentialExecutor` and never resolves/instantiates
    registered executor factories (`execution.py:119-122`; test
    `tests/test_experimental_execution.py:111-123`).

**Where the protocol is constructed in `pytask-parallel` \[Observed\]:**

- `pytask-parallel@origin/main:src/pytask_parallel/adapters.py`:
  - `ParallelExecutor` constructor creates adapter state only, lazy `pool = None`
    (`lines 93-114`); pool is created on first `submit` (`lines 125-159`), root/import
    path configured then (`set_worker_root`), `capacity()` only counts pending futures
    (`lines 116-123`), `shutdown()` waits pool/pending (`lines 161-168`).
  - `AsyncioExecutor` starts its event-loop thread lazily in `EventLoopRunner.submit`
    (`event_loop.py:60-94`), drains on shutdown (`lines 105-119`); constructor does not
    start thread (`asyncio_executor.py:22-59`).
- `resource-integration:src/pytask_parallel/remote.py` generalizes this:
  - `TaskBackend` (`lines 40-47`) and `WorkerBackend` (`lines 50-60`) protocols have
    `initialize()` / `submit()` / `shutdown()`.
  - `OrchestratedBackend` (`lines 113-212`) returns futures on a lazily started
    `EventLoopRunner`; on first `submit`, creates one background
    `asyncio.to_thread(worker_backend.initialize)` task (single-flight,
    `lines 147-154`), allows up to 8 task submissions to stage concurrently via
    semaphore (`lines 123-125, 155-162`), and **overlaps staging with initialization**
    (`_prepare`, `lines 179-197`). `shutdown()` waits for initialization to settle even
    if all callers canceled or staging failed (`lines 134-140`); `_initialized`
    observes/logs background failure (`lines 142-145`).
  - `Executor` wrapper (`lines 83-110`) enforces closed state, drains pending futures
    passed to `shutdown(pending)`, then calls backend shutdown.
- `resource-integration:src/pytask_parallel/adapters.py` registers factories
  (`lines 61-88`): `asyncio`, `coiled`, `dask`, `slurm`, local backends.
  `pytask_unconfigure` clears registry, monitor/check config, and shuts `_remote_runner`
  (`lines 91-99`).
- `resource-integration:src/pytask_parallel/adapters.py` has lazy pools
  (`PoolBackend`/`_PoolBackend`, `lines 181-236`); `DaskBackend` lazy connect/owned
  cleanup via `ExitStack` (`lines 361-409`); `CoiledBackend` lazily creates the Coiled
  function on first `submit`/`initialize` (`lines 264-292`).

### 1.2 Contract tests / invariants [Observed]

Existing tests codify these invariants:

- `origin/main:tests/test_named.py:97-115` (`test_skipped_task_never_opens_pool`): a
  skipped task must not call `get_parallel_backend`; fails if provisioning happens
  before skip decision.
- `origin/main:tests/test_named.py:55-71` (`test_unused_named_executor`): unused named
  executor factory is never called.
- `origin/main:tests/test_adapters.py:47-61` and
  `pytask tests/test_experimental_execution.py:111-123`: dry-run/explain never
  instantiate/open executors.
- `origin/main:tests/test_named.py:118-147`: worker `KeyboardInterrupt` stops admission
  of later tasks.
- `resource-integration:tests/test_remote_submission.py:374-390`
  (`test_startup_failure_is_cached`): first startup failure is cached and observed for
  later submissions.
- `resource-integration:tests/test_remote_submission.py:391-...`: direct cancellation
  drains startup.
- `resource-integration:tests/test_slurm.py:375-423`
  (`test_cancel_during_submission_holds_capacity`): capacity stays reserved until Slurm
  confirms cancellation.
- `resource-integration:tests/test_slurm.py:475-526`: failed serialization removes
  partial payload; lost submission reply preserves identity/unknown state.
- `resource-integration:tests/test_dask_executor.py:179-193`
  (`test_cleanup_after_client_failure`): owned Dask resources close on partial startup
  failure.
- `resource-integration:tests/test_mixed_routes.py:237-240`
  (`test_submit_error_releases_license`): failed submission releases a route
  resource/license reservation.

### 1.3 Invariants an environment layer must honor [Analysis, anchored in observed tests]

1. **Cheap construction/config**: parse/validate environment configuration during
   `pytask_parse_config` / `post_parse` or `ExecutorRegistry.bind`; only local
   inspection (lockfile presence, config syntax, reference/cycle checks), never
   solving/installing/contacting remote hosts or Slurm. `config["root"]` is available
   (`pytask config_utils.py:166-218`), and `.pytask/` is created during parse
   (`pytask config.py:129-135`).
1. **Capacity is pure**: `capacity()` called before every dispatch must not trigger
   cache probing over network, SSH, or Slurm; if provisioning state affects admission,
   return cheap conservative capacity and wake scheduler via `notify_capacity_changed`
   only when allowed. (Existing `SlurmBackend.capacity` only reads in-memory
   `running_ids`/`Capacity`, `slurm.py:539-544`.)
1. **No provisioning before first real submit**:
   skipped/failed-freshness/dry-run/explain/unused routes must not provision.
   Constructor and `capacity()` must stay side-effect-free. For Dask/Coiled, first
   `submit` may stage task inputs concurrently with initialization (existing semaphore
   behavior); if environment activation is needed to start workers (SSHCluster/Slurm job
   launch), it must be ready **before** cluster/job launch, not merely before task code
   runs.
1. **Single-flight, cached initialization; failure observed**: concurrent first
   submissions must share one preparation attempt (existing
   `OrchestratedBackend._initialization` and `SlurmMonitor.initialize` lock model). A
   failure must settle waiting futures with an actionable error, not leave shutdown
   hanging; shutdown must wait for in-flight preparation even if all callers canceled
   and must not let shutdown release/delete resources while prepare is still running
   (`remote.py:134-145`).
1. **Partial-startup cleanup**: if preparation fails or is canceled, remove any
   half-created local cache temp dirs, remote temp/job dirs, cluster/client handles; do
   not delete a shared environment cache that another build/executor may use unless
   ownership is proven. Existing examples: `DaskBackend._connect` uses `ExitStack`
   callbacks (`adapters.py:391-405`); `SlurmBackend.submit` removes partial job dir on
   serialization/submission setup error (`slurm.py:485-494`).
1. **Cancellation semantics**: cancel requests must be forwarded to in-flight remote
   work; preparation might not be interruptible during solver download, so canceling one
   task should leave shared preparation running for other waiters (as staging/startup
   overlap tests expect). `future.cancel()` returning false means keep result; never
   discard late result (`adapters.py:117-150`, docs `experimental_execution.md:99-105`).
1. **Error taxonomy**: distinguish provisioning/config failure (bad lockfile, missing
   tool, platform mismatch, ambiguous groups), transport/worker launch failure, and task
   failure. Existing core catches any `submit`/future exception into task failure
   report; only `ExecutionStateUnknownError` stops the build
   (`execution.py:237-253, 276-292`; `pytask execute.py:377-384`). A provisioning
   failure that repeats for every task on a route should be cached and/or classified so
   users get one actionable error instead of N opaque failures.
1. **Offline compute nodes**: any environment preparation that needs network/package
   resolution must happen on a coordinator/login/prepare host and publish a complete
   activation artifact (path/tarball/image) visible to compute nodes; activation on
   compute nodes must be only environment variables/paths/interpreter selection and must
   not call `uv`/`pixi`/network. Slurm docs currently require same absolute
   paths/Python/interpreter/project on compute nodes
   (`resource-integration:docs/source/slurm.md:23-26`) and workers run
   `sys.executable -m pytask_parallel.slurm_worker` directly without shell profile
   (`slurm.py:495-513`; `slurm_worker.py:11-24`).
1. **Cross-platform/path contract**: current task/server path remapping handles only
   declared file nodes and path spelling; environment layer must reject incompatible
   platform/ABI before reuse or prepare target-compatible artifacts; see §2/§4.
1. **No global coordinator mutation**: local workers rely on coordinator
   `sys.path`/`PYTHONPATH`/cwd (`backends.py:36-55, 80-88`); do not alter coordinator
   interpreter/env for remote provisioning (e.g., don't `uv sync` the running
   environment in place), or local and remote semantics diverge.

### 1.4 Natural integration seam [Analysis / Proposal]

Most natural layering for the current architecture:

```
config parse / post_parse  -> resolve environment specs (local only; no network)
executor factory           -> create lazy EnvironmentController (per named executor or shared by spec/key)
OrchestratedBackend        -> first submit triggers single-flight prepare() on remote runner thread;
                              later submits lazy-activate via backend before worker/cluster/job launch
backend (Dask/Coiled/Slurm)-> obtains prepared activation contract:
                              interpreter/sys.executable, env vars/PATH, extra launcher args,
                              source snapshot path/sys.path entries; launches workers/tasks
worker                     -> receives prepared task/source paths; no solver/network
shutdown                   -> wait prepare, release worker/host resources, keep reusable env cache
```

Existing `OrchestratedBackend._initialization` is the closest existing "lazy prepare"
hook (`remote.py:113-212`). For Slurm, prep must occur before `SlurmBackend.submit`
writes job command/launch options; for Dask SSHCluster it must occur before creating
`SSHCluster`/workers; for Coiled, skip default environment layer and translate/forward
user options to Coiled itself.

______________________________________________________________________

## 2. How task code, arguments, local files, products, and traceback source are transported

### 2.1 Task collection and pickling [Observed]

- Task files are imported in-process by `import_path(path, root)`
  (`pytask path.py:173-214`):

  - regular packages import via package spec; standalone files get
    `spec_from_file_location` with module name derived from path relative to root
    (`_module_name_from_path`, `lines 430-459`), inserted in `sys.modules`; cached
    module reused only if same path (`_get_cached_module`, `lines 217-237`).
  - `pytask.collect.pytask_collect_file` only loads files matching `task_files` (default
    `task_*.py`) (`collect.py:269-292`; config `config.py:151-157`).
  - Task object stores absolute-ish `path`, function object, markers, attributes
    (`collect.py:360-417`; `Task` in `nodes.py:103-157`). Path nodes created from
    relative paths are resolved against task file parent or cwd (`collect.py:485-500`).
  - Annotation locals snapshots are cleared after collection because non-picklable
    objects would break cloudpickle (`collect.py:104-124`;
    `pytask-parallel utils.py:111-122`).
  - `@task(executor=...)` stores route on function metadata (`task_utils.py:171-321`,
    specifically `318-319`); pinned `fa6dd59` additionally accepts
    `@task(resources=...)` (stored in `task.attributes["resources"]`).

- Experimental engine serialization:

  - Local `TaskWorker` is a frozen dataclass holding only call/capture policy
    (`task_worker.py:54-68`), explicitly designed to be serializable.
  - For local pools, `prepare_task_for_serialization(task)` strips annotation locals and
    registers the task module for cloudpickle-by-value when its module cannot be found
    at the same file path (`pytask-parallel utils.py:124-166`; test
    `test_worker_loads_unpicklable_dependency` in
    `origin/main:tests/test_adapters.py:241-263`). `set_worker_root` puts project root
    on `sys.path` and `PYTHONPATH`; spawned local processes `chdir(root)`
    (`backends.py:36-55, 80-88`).
  - Distributed backends in `resource-integration` additionally force by-value pickling
    for standalone collected task files (`not module.__package__`) (`utils.py:151-166`)
    and send `cloudpickle.dumps(task)` around a worker callable wrapper
    (`adapters.py:249-261`; `DaskBackend.submit`/`CoiledBackend.submit`).
  - Task worker runs `worker.run(task)` which loads arguments **inside the worker** for
    local pools (`task_worker.py:123-138`): `load_task_arguments(task)` ->
    `task.execute(**kwargs)` -> `collect_task_products(task, out)`.
  - In old `origin/main` remote/submit path (`execute.py:218-274`),
    `create_kwargs_for_task(task, remote=True)` loads arguments on the coordinator and
    replaces local `PPathNode`s with `RemotePathNode` values; process wrappers
    materialize temp files on worker and delete after task
    (`wrappers.py:99-194, 216-248`; `nodes.py:16-76`). In new staged remote path, loads
    are replaced by `Payload`/`run_remote_task` (§2.2).

- Products:

  - `TaskResult` carries `carry_over_products`, warning reports, `exc_info`,
    stdout/stderr, logs, duration (`pytask task_result.py:43-61`).
  - `collect_task_products` in core: shared-memory nodes save directly;
    remote/non-shared `PPathNode` returns `CarryOverPath(bytes)` instead of saving
    locally, and `PythonNode`/return products are sent back (`task_result.py:64-90`).
    `apply_task_products` validates structure then writes paths/PythonNodes on
    coordinator (`lines 92-118`).
  - Legacy remote wrapper's `RemotePathNode` copies local input bytes to a tempfile on
    worker, patches node path, and returns output bytes via
    `collect_task_products(..., remote=True)` (`nodes.py:38-76`;
    `wrappers.py:137-166, 209-248`).
  - New transport `Restoration.restore` requires returned product keys to equal declared
    product IDs, writes only declared products atomically-ish (validation before writes;
    exceptions become task `exc_info`), and preserves failures from worker
    (`transport.py:141-161`).

### 2.2 New staged transport (`resource-integration`/`remote-submission`) [Observed]

`resource-integration:src/pytask_parallel/transport.py`:

- Protocols (`Transfer.stage/materialize`,
  `Transport.resolve(path) -> SharedPath | Transfer`) (`lines 31-54`).
- `InlineTransport` reads bytes, sends with task/result (`lines 56-72`).
- `Payload` (`task` serialized bytes, `paths` tuple, `mounts`,
  `inputs: id -> (Transfer, bytes)`, `products: id -> Transfer|None`) (`lines 74-83`;
  `RemoteResult` `85-91`).
- `stage_task(task, root, transport)` (`lines 164-205`):
  - only traverses declared `task.depends_on` and `task.produces` leaves that are
    `PPathNode` and local (`lines 172-177`);
  - deduplicates paths by absolute path; computes relative destination
    `project/<relative path>` if under root else `external/<index>/<name>`
    (`lines 97-100, 179-195`);
  - stages input bytes once on coordinator (`lines 192-193`);
  - resolves each path through transport; `SharedPath` leaves full worker path and mount
    (`lines 184-190`);
  - serializes task with `prepare_task_for_serialization(task, distributed=True)`
    (`line 196`).
- Custom pickle path substitution (`_dump`, `lines 103-122`):
  - cloudpickle `persistent_id` maps **only concrete local paths that are in the
    declared file `ids` map** to a `("file", index)` token; any other concrete path is
    preserved with its original spelling tagged `"windows"`/`"posix"` (`lines 106-115`).
  - `_load` converts tokens to workspace paths (declared files) or
    `PureWindowsPath`/`PurePosixPath` for others (`lines 125-138`).
  - **No general path remapping** for strings, code object filenames, module constants
    not wrapped in a `Path` matching a declared file, or undeclared files. Exception
    messages still refer to workspace/original paths.
- Worker `run_remote_task(payload, worker)` (`lines 256-280`):
  - creates `TemporaryDirectory(prefix="pytask-")` workspace; computes paths
    (`_worker_paths`) validating shared mounts exist before writing (`lines 208-242`);
  - materializes declared inputs, unpickles task with path mapping, calls
    `worker.run(task)`, stages declared products, returns `RemoteResult` with task
    result dump;
  - does **not** chdir into the workspace; relative project paths in task code resolve
    against worker process cwd (Slurm sets working dir to coordinator cwd `Path.cwd()`,
    `slurm.py:508`; Dask/Coiled worker cwd is whatever the worker process has).
- `SharedTransport` (`transports.py:21-42`): maps coordinator mount `local` path prefix
  to worker absolute `remote` path; resolves named transports with cycle/fallback checks
  before workers start (`lines 77-135`). Default transport for named Coiled/Dask staged
  mode is `InlineTransport`; `transport="direct"` bypasses staging and uses original
  paths (`adapters.py:340-358`; docs `experimental_execution.md:167-185`).

**[Observed] Gaps confirmed by experiment** (see §5):

- Sibling project helper module imported at module level fails while unpickling a
  by-value task in a fresh worker (`ModuleNotFoundError: helper`); helper imported
  inside function fails at task call. `prepare_task_for_serialization` only registers
  the task's own module, not project helper modules, package data, configs, etc.
- Declared input files travel and products restore, but a task reading
  `Path("data/project.txt")` relative to cwd fails when worker cwd is not project root
  even though project root has the file.
- A hardcoded absolute coordinator **string** path (and task `path`) is not remapped;
  after removing coordinator file (simulating non-shared worker), the declared input
  argument is still available in workspace but hardcoded path access fails
  `FileNotFoundError`.
- `Task.path` after `_dump/_load` remains the coordinator source path, not a workspace
  source copy; if coordinator source tree is absent at worker, source file does not
  exist at that path. This affects traceback source excerpts (`tracebacks.py:40-65` uses
  worker `Path(frame.filename).is_file()` / linecache) since `co_filename` of
  cloudpickled code retains coordinator path; no source excerpt or misleading filename
  on non-shared workers.

### 2.3 Slurm transport is **not** using the staged transport [Observed]

`resource-integration:src/pytask_parallel/adapters.py:519-523` returns
`_orchestrated(session, SlurmBackend(...), ..., None)` — transport mode is `None`, so
`OrchestratedBackend` passes `argument = task` directly to
`SlurmBackend.submit(task, argument)` (`remote.py:179-197`; `slurm.py:462-533`), not
`Payload`/`run_remote_task`.

- Slurm relies on a **shared filesystem and same absolute paths** on coordinator and
  compute nodes (`docs/source/slurm.md:23-26`, `src/pytask_parallel/slurm.py:495-513`):
  - writes serialized `sys.path`, worker, task to `<work_dir>/<job>/input`, writes
    `result.tmp` then renames to `result` (`slurm.py:485-494`, `slurm_worker.py:11-24`);
  - command is
    `*launcher, sys.executable, "-m", "pytask_parallel.slurm_worker", str(directory)`,
    `working_directory=str(Path.cwd())`, environment defaults to full `os.environ` or
    selected `export` keys, plus `PYTASK_SLURM_WORKER=1` and `SLURM_CPUS_PER_TASK`
    (`slurm.py:472-480, 495-513`);
  - job directory lives under `session.config["root"] / work_dir` resolved
    (`adapters.py:497`); directories created with mode `0700` (`slurm.py:457-460`); job
    record `job.json` and `job.log` written there; result read by coordinator from
    filesystem (`slurm.py:305-325`).
  - `slurm_worker.run` restores coordinator `sys.path` verbatim
    (`slurm_worker.py:13-15`), so every path in coordinator environment must exist on
    compute node; imports resolve there.
- No staged transports/mounts apply to Slurm; no input/product transfer, no source
  transfer, no path remapping. `user docs` explicitly warn compute nodes must see same
  paths and workers read shared files later while queued
  (`docs/source/slurm.md:23-26, 154-156`).

### 2.4 Dask/Coiled transport modes [Observed]

- `origin/main` classic Dask backend (`backends.py:113-136`) uses existing
  `Client.current()` or starts `LocalCluster`; registry marks Dask `remote=False`
  (`backends.py:253-262`), so submit wrapper gets `remote=False` but console options for
  tracebacks when `kind == DASK` (`execute.py:246-265`). No automatic local input
  staging; task/args must be picklable/importable on workers (docs `dask.md:3-7` warns
  package required due Dask serialization issue).
- `resource-integration`/`worker-integration` named Dask backend
  (`adapters.py:361-454`):
  - options: `n_workers` only for local cluster, `address` for external scheduler,
    `client` object or `"current"`; `n_workers` forbidden with external
    `client`/`address` (`config.py:15, 112-119`; `adapters.py:412-454`);
  - local Dask defaults to `transport="direct"` (same filesystem)
    (`adapters.py:447-448`); external Dask defaults to `InlineTransport` unless
    configured named transport (`adapters.py:340-358`; `transports.py:121-135`);
  - `DaskBackend._connect` only constructs
    `LocalCluster(n_workers=..., threads_per_worker=1, dashboard_address=None)` or
    `Client(address, set_as_default=False)` (`adapters.py:386-405`). **No `SSHCluster`,
    `hosts`, `remote_python`, SSH `connect_options`, or worker launcher options exist**
    (grep across inspected branch snapshots found no `SSHCluster`/`ssh` transport
    config; only docs link in #245 suggestion).
  - owned client/local cluster closed via `ExitStack` on `shutdown`
    (`adapters.py:407-409`); explicitly passed or `"current"` client is owned by user
    (`docs experimental_execution.md:120-123`).
- Coiled named backend (`resource-integration:adapters.py:264-331`):
  - takes `**options` validated by `inspect.signature(coiled.function).bind(**options)`
    (`lines 267-273`), leaves cluster naming/lifecycle/own provisioning to Coiled
    (`shutdown` no-op, `lines 291-292`; docs
    `experimental_execution.md:99-102, 149-152`);
  - one Coiled Function per route lazily created on `initialize`; `transport="direct"`
    sends `worker.run`/task directly; otherwise staged `run_remote_task` with default
    inline transport (`lines 295-331`; `adapters.py:340-358`);
  - existing legacy `@coiled.function` decorator is rejected in experimental engine
    (`adapters.py:102-110`) and migration docs tell users to configure named executor.

### 2.5 Traceback/source mechanism and assumptions [Observed]

- `TaskWorker` non-shared workers extract a Rich `Trace` on the worker
  (`task_result.py:112-121`); shared workers return live exception traceback
  (`lines 112-116`).
- `pytask-parallel` remote wrapper (`origin/main:wrappers.py:141-160`; resource branch
  same logic) computes Rich `Traceback`, renders to string on worker if Rich versions
  differ, otherwise sends structured trace + captures `SourceExcerpts` from worker files
  (`tracebacks.py:40-65`). Coordinator's `RemoteExecutionReport`/`_RemoteRichTraceback`
  renders worker filenames/line numbers and source excerpts (`tracebacks.py:77-138`).
- Assumption: worker source files are readable at the same `frame.filename` path as
  coordinator when excerpts are captured; on a non-shared worker with source synced
  elsewhere, `Path(frame.filename).is_file()` is false and excerpts are empty unless
  paths/filenames are remapped or code is staged at the same path. Cross-Rich rendering
  fallback still works with pre-rendered text.
- New staged transport's task serialization preserves code filenames and `task.path`
  (experiment C); `_load` only remaps declared file nodes, not
  `task.path`/`co_filename`.
- Docs `remote_backends.md:13-20` state cross-OS remote execution is currently
  unsupported because pathlib WindowsPath/PosixPath pickles fail across OS (issue #102).
  Newer `transport.py` `_dump/_load` mitigates path object pickling for paths in payload
  and `test_transport.py:69-75` tests PureWindows/PurePosix mapping, but cloudpickled
  task code/executables/wheels/OS-specific libraries still require platform
  compatibility.

### 2.6 Gaps for environment provisioning in transport [Analysis]

| Need from #246/#245                             | Current behavior                                                                                                                                   | Gap / seam                                                                                                                                                                                                                                                                             |
| ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sync project code including uncommitted changes | Only task function/module cloudpickled by value; helper modules imported by reference; Slurm/Dask direct rely on shared/preinstalled project paths | Need separate project source snapshot stage (tracked + untracked/uncommitted, ignore rules), publish to worker or shared path, make importable before task unpickle/import; coordinate with `task.path`/code filename/tracebacks; don't conflate with declared input/product transport |
| Keep task inputs/products with transport        | `InlineTransport`/`SharedTransport` for Dask/Coiled; `RemotePathNode` legacy; Slurm direct relies on shared FS                                     | If Slurm uses staged shared/inline transport, need path mapping for workspace and source; if keeping shared FS, env prep must also rely on shared mount and be validated like `SharedTransport` mount checks                                                                           |
| Worker activation offline                       | Slurm runs coordinator `sys.executable` + `-m pytask_parallel.slurm_worker` with exported env; Dask uses whatever Python cluster worker runs       | Need prepared activation contract (interpreter/executable, PATH/PYTHONPATH/env, launcher/container args, source sys.path); replace `sys.executable`/saved `sys.path` assumptions; ensure `pytask_parallel.slurm_worker`/dask worker deps available in prepared env                     |
| Tracebacks after source sync                    | `SourceExcerpts` reads worker path from frame filename; new transport preserves coordinator code filename                                          | Remap code filenames or sync source at same path, or render source from snapshot before remapping; test remote tracebacks with source-only changes                                                                                                                                     |
| Cross-platform files                            | Path-spelling mapping in new transport; docs otherwise disallow cross OS; platform-specific wheels/env not checked                                 | Platform/ABI detection before preparing/reusing env; reject or solve target-specific env; container path can isolate                                                                                                                                                                   |
| `SharedTransport` mount checks                  | Validates mount exists on worker before write (`transport.py:220-242`)                                                                             | Extend to environment/source snapshot paths and offline prepared cache; existence check can't prove identical storage                                                                                                                                                                  |

______________________________________________________________________

## 3. Existing Slurm and Dask SSH integration work

### 3.1 Branch feature map [Observed]

| Branch                                                                                                                              | What exists                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Limitations / assumptions                                                                                                                                                                                                                                                                                                                      |
| ----------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `origin/codex/slurm-spike`                                                                                                          | Named `type="slurm"` executor; `work_dir`, `n_workers`, `poll_interval`, `result_timeout`; PySlurm `JobSubmitDescription`; shared monitor; restart check; progress; **automatic job arrays** (buffers compatible ready tasks up to 50 ms / 64 tasks, array script); `export` allowlist; `launcher` prefix list; `@mark.slurm` resource overrides; `docs/source/slurm.md` documents all (`docs/slurm.md:28-139`, array docs `85-101`, launcher/export `131-139`).                                                                                                                               | Requires submission host with matching PySlurm (same major/minor as Slurm, `docs:14-21`); compute nodes same absolute interpreter/project/cwd/deps/products/job files (`docs:23-26`); directly runs submitting interpreter without shell profile/staging; uses shared FS for job input/results; no env detection/build.                        |
| `origin/codex/slurm-requests` / `resource-integration`                                                                              | Canonical/flattened Slurm requests: `partitions`, `account`, `qos`, `time_limit` on executor; CPU/memory/GPU from pytask resource requests/default_resources translated to `cpus_per_task`/`memory_per_node`/`gpus` (`slurm.py:173-214`); `validate_job_options` rejects native resource aliases (`lines 176-189`); cluster profiling via `@mark.slurm` still supported for non-resource options (`lines 192-201`); docs `slurm.md:65-114, 207-219`. Production backend submits **individual jobs**; array buffering moved to `experiments/slurm_arrays.py` (`experiments/README.md:152-163`). | Same shared-FS/interpreter/preinstalled-deps assumptions; `launcher` is raw arg prefix, e.g. `apptainer exec /shared/worker.sif`, with no image validation/pull/cache/mount handling (`docs:110-114`; `adapters.py:469-493, 516-518`); `export` default full `os.environ` or selected variables (`slurm.py:472-476`); no activation/env setup. |
| `origin/codex/slurm-progress` / `review/slurm-inbox`                                                                                | `SlurmJob.report_state`, `TaskProgress`/`TaskExecutionStatus` updates (SUBMITTED/PENDING/RUNNING/COMPLETED/CANCELLING/RETRIEVING) via `report_progress` (`slurm.py:42-49, 241-250`); pinned to coordinator-inbox pytask integration (`adapters.py` pyproject pin); docs monitoring `slurm.md:116-152`.                                                                                                                                                                                                                                                                                         | Depends on pinned newer pytask; progress is status only, no env prepare status API yet (could reuse `STAGING`/new status for environment prep).                                                                                                                                                                                                |
| `origin/codex/resource-integration`                                                                                                 | Combines canonical Slurm + progress + restart protection + resources/default_resources + per-route capacity; `SlurmBackend.capacity` honors `n_workers`/`max_pending` based on observed running IDs (`slurm.py:539-544`); tests `test_slurm.py`, `test_mixed_routes.py`, `test_slurm_arrays.py` (experiment).                                                                                                                                                                                                                                                                                  | Same runtime assumptions; Slurm bypasses inline/shared transports (`adapters.py:519-523`), so inputs/products/source/env all need shared FS.                                                                                                                                                                                                   |
| `origin/codex/worker-integration`, `composed-backends`, `named-coiled`, `named-transports`, `inline-transport`, `remote-submission` | Named Dask/Coiled executors; lazy cluster/client/function startup; direct vs inline/shared transport; bounded staging + cancellation; shared transport mount validation; explicit Dask `address`/`client`; `docs/experimental_execution.md` Dask destinations & startup/transports (`worker-integration` docs lines 84-127, 159-199; `composed-backends` docs 79-135).                                                                                                                                                                                                                         | Dask supports only `LocalCluster`/`Client(address)`/existing client; no SSHCluster/hosts/remote interpreter options; Coiled passes through Coiled options and owns provisioning; Dask/Coiled workers assumed to have Python/packages/pytask-parallel installed (`worker-integration docs:125-127`); no environment/lockfile detection.         |

### 3.2 Slurm launcher/export/job assumptions in detail [Observed]

From `resource-integration:src/pytask_parallel/slurm.py` and `adapters.py`:

- Factory signature (`adapters.py:457-472`): `n_workers`, `poll_interval`,
  `result_timeout`, `work_dir`, `accounting`, `max_pending`, `notify_capacity_changed`,
  `report_progress`, `export`, `launcher`, plus `**job_defaults` validated by
  `validate_job_options` (only `partitions`, `account`, `qos`, `time_limit`; resource
  keys rejected with guidance to use `default_resources`/task resources).
- Validation and side effects at executor construction/factory time
  (`adapters.py:474-524`):
  - validates options; resolves `work_dir` relative to `session.config["root"]`
    (`line 497`);
  - **calls `check_previous_jobs(directory, accounting=accounting)` immediately** when
    directory not yet checked in this build (`lines 498-501`) — before any task
    submission, and even if the Slurm executor is never used. If prior unfinished
    `job.json` records exist, this imports `pyslurm` and queries controller/accounting;
    raises `ExecutionStateUnknownError` if unresolved. This is a build-start side effect
    that needs reconciliation with "lazy provisioning" (it is safety check, not
    provisioning, but violates "no remote contact before first submit" if records
    exist).
  - creates/gets `SlurmMonitor` per `poll_interval` and stores in
    `session.config["_slurm_monitors"]` (`lines 502-504`); actual thread starts only on
    `SlurmBackend.initialize()` (`slurm.py:357-362`).
- `SlurmBackend.initialize()` (`lines 457-460`):
  `directory.mkdir(mode=0o700, parents=True, exist_ok=True)`; `monitor.initialize()`
  imports `pyslurm` and starts daemon monitor thread.
- `submit` (`lines 462-533`):
  - translates job options and builds environment (`dict(os.environ)` or selected
    `export` keys; sets `PYTASK_SLURM_WORKER=1`, `SLURM_CPUS_PER_TASK` if present)
    (`lines 472-480`);
  - `prepare_task_for_serialization(argument, distributed=True)` then host-side pickle
    `sys.path`, `(worker, task)` into job `input` file (`lines 481-494`);
  - job script
    `#!/bin/sh\nexec <launcher...> <sys.executable> -m pytask_parallel.slurm_worker <directory>\n`;
    `working_directory=str(Path.cwd())`; stdout/stderr -> `<directory>/job.log`;
    `is_requeueable=False`; environment sent to PySlurm (`lines 495-514`); submit
    failure loses reply => raises `ExecutionStateUnknownError` with job name/files
    preserved (`lines 515-522`).
- Worker (`slurm_worker.py:11-24`): loads `sys.path` then `(worker, task)` with
  cloudpickle, calls `worker.run(task)`, writes `result.tmp` and atomically replaces
  `result`; no activation, no source path adjustment, no environment validation.
- Slurm docs state explicitly:
  - compute nodes must see same absolute paths for interpreter, project, cwd,
    dependencies, products, job files; backend runs submitting interpreter directly
    without shell profile or staging (`docs/source/slurm.md:23-26`);
  - prepare host needs PySlurm matching Slurm major/minor (`docs:14-21`);
  - avoid editing inputs/code while jobs queued because workers read shared files at run
    time (`docs:154-156`);
  - `work_dir` must be trusted/private shared directory; job files contain executable
    pickles and may include task data (`docs:199-205`).
- Job arrays in spike (`origin/codex/slurm-spike:src/pytask_parallel/slurm.py:530-734`;
  docs `slurm.md:85-101`): buffer ready tasks with matching
  options/priority/environment, submit one array with script
  `case "$SLURM_ARRAY_TASK_ID"` selecting per-element job dir + `PYTASK_SLURM_WORKER`;
  one job dir/result/log per element; element ID as `job_id_index`; Slurm arrays
  controlled by site; not in production `resource-integration` backend (moved to
  experiment). If environment/source activation differs per task or requires per-task
  env path, array grouping by environment key becomes another compatibility dimension
  (current spike groups by `options` and `environment` dict; source snapshot/env
  activation paths should be part of same key).

### 3.3 Dask SSHCluster status [Observed]

- `origin/codex/worker-integration` and `resource-integration` named Dask executor
  supports only:
  - local `LocalCluster` with `n_workers` and 1 thread/worker (`adapters.py:391-405`);
  - external scheduler by `address`;
  - existing client object or `"current"`.
- No SSHCluster import, no `hosts`, SSH `connect_options`, remote executable/python,
  worker `nthreads`/memory options, or remote environment options in any inspected
  branch (searched snapshots; only docs mention remote Dask via Coiled or manual cluster
  deployment; `docs/dask.md:87-100`).
- Named executor config surface is straightforward to extend (factory kwargs become
  config table keys; validation happens in `create_dask_executor`), but reuse of
  transports/lazy cleanup must follow existing `DaskBackend` ownership/`ExitStack`
  pattern and `OrchestratedBackend` single-flight initialization. `SSHCluster` worker
  interpreter/SSH connection and Dask network requirements are all new work for #245.

### 3.4 What remote code currently assumes about Python environment [Observed summary]

| Expectation                                                                                                                                | Where                                                                                                       |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------- |
| Coordinator's `sys.executable` exists at same absolute path on compute nodes and is the right env                                          | `slurm.py:497-503`; docs `slurm.md:23-26`                                                                   |
| Same absolute project/cwd paths visible; source/task files and task deps importable on worker                                              | `docs/slurm.md:23-26, 154-156`; coordinator `sys.path` restored `slurm_worker.py:13-15`                     |
| `pytask` + `pytask_parallel` + task third-party deps already installed in worker interpreter                                               | `docs/slurm.md:24-25`; Dask docs `dask.md:3-7`; worker-integration docs `experimental_execution.md:125-127` |
| Task arguments/products either on shared FS (Slurm, direct Dask) or declared path nodes staged inline/shared; no general project tree sync | `transport.py:164-205`; `docs/remote_backends.md:29-48`; `docs/experimental_execution.md:104-107`           |
| Environment variables available from coordinator (Slurm default full env) or supplied by launcher/cluster                                  | `slurm.py:472-480`; docs `slurm.md:131-134`                                                                 |
| Worker can import project/helper modules by reference or cloudpickle task module by value only; no activation hook                         | `utils.py:151-166`; experiments §5                                                                          |
| Coiled environment provisioning delegated to Coiled options; Dask assumes worker environment pre-existing                                  | `adapters.py:264-331`; `worker-integration docs:125-127`                                                    |

______________________________________________________________________

## 4. Configuration/API surfaces, candidate integration points, and design questions

### 4.1 Existing configuration/API patterns [Observed]

- **TOML config**: `[tool.pytask.ini_options]` loaded by
  `pytask/config_utils.py:221-250`; root determination from paths/config/.git/pyproject
  (`lines 166-218`). Common keys: `paths`, `task_files`, `markers`, `executor`,
  `default_executor`, `default_async_executor`, `experimental.execution-engine`.
- **Experimental gate**: `experimental.execution-engine = true` required; core creates
  `ExecutorRegistry`, registers `sequential`, converts top-level `executors` table to
  `_named_executors` (`pytask config.py:86-123`;
  `pytask-parallel config.py:29-46, 112-140`).
- **Named executor table**: `[tool.pytask.ini_options.executors.<name>]` `type = "..."`
  plus factory kwargs. Existing examples:
  - local `type = "threads"|"processes"|"asyncio"`, `n_workers`;
  - named Dask `type="dask"`, `n_workers` (local), `address`, `client` (`"current"` or
    object programmatically), `transport`;
  - named Coiled `type="coiled"`, `n_workers` int or `[min,max]`, plus arbitrary Coiled
    function kwargs passed through (`region`, `keepalive`, etc.), optional `transport`;
  - named Slurm `type="slurm"`, `n_workers`, `poll_interval`, `result_timeout`,
    `work_dir`, `accounting`, `max_pending`, `export`, `launcher`, job-level
    `partitions`/`account`/`qos`/`time_limit`, `resources` (aggregate limits),
    `default_resources` (per-job defaults) (`resource-integration:adapters.py:457-472`;
    `config.py:102-125`; `docs/source/slurm.md:37-46, 65-114`;
    `docs/source/experimental_execution.md:84-127`).
- **Named transports table**: `[tool.pytask.ini_options.transports.<name>]` with
  `type="inline"` or `type="shared"`, `mounts = [{local="...", remote="..."}]`, optional
  `fallback` name; executor `transport = "<name>"` or `"direct"`; validated in
  `post_parse` before workers start (`transports.py:77-135`; docs
  `experimental_execution.md:167-195`). This is an excellent pattern for a named
  `environments` table.
- **Task-level routing/resources/markers**:
  - `@task(executor="name")` (stored in function metadata; `task_utils.py:171-321`);
    `@pytask.task` alias.
  - Custom markers registered in `config["markers"]` (plugin can add in
    `pytask_post_parse` e.g. `config["markers"]["slurm"] = ...`
    `resource-integration:config.py:75`); `@mark.slurm(...)` parsed in
    `slurm.py:192-201`.
  - Resource requests/defaults only in pinned `pytask` branch `fa6dd59`:
    `@task(resources={...})` -> `task.attributes["resources"]`; executor `resources`
    limits and `default_resources` normalized in `ExecutorRegistry._bind_instances`;
    `resolve_resources` applies route defaults/spelling warnings; `get_task_resources`
    returns resolved values including memory bytes (`resource_requests.py` at
    `fa6dd59`). Local `origin/main` does not have these; any environment proposal should
    not assume them without branch alignment.
- **Hooks** (`pytask hookspecs.py`):
  - `pytask_add_hooks` (`lines 35-46`),
    `pytask_configure`/`parse_config`/`post_parse`/`unconfigure` (`69-104`), collect
    hooks (`109-212`), execute hooks (`214-318`).
  - `pytask_unconfigure(session)` called after execution in `build` else block
    (`build.py:306`), used by `pytask-parallel` to reset registry/cleanup runner
    (`adapters.py:91-99`). Configuration failure path (`build.py:282-284`) does not call
    unconfigure.
  - `ExecutorRegistry.register` is plugin extension API (`executors.py:143-170`); custom
    executor can be registered in `pytask_post_parse`.
- **CLI**: only `-n/--n-workers` and `--parallel-backend` added by
  `pytask-parallel build.py:26-47`; no environment CLI flags yet.
- **Docs/deprecation patterns**: experimental docs use opt-in flag; migration errors
  with actionable text (`adapters.py:102-110`); Coiled legacy decorator still accepted
  only legacy mode.

### 4.2 Candidate integration points [Analysis / Proposal]

1. **Config schema and validation (local, side-effect-free)**

   - Add named `environments` table modeled on `transports`, e.g.
     `[tool.pytask.ini_options.environments.<name>]` with `type`/`source` (`auto`,
     `uv.lock`, `pixi.lock`, `existing`, `container`/`image`, `custom`), `lockfile`,
     `groups`, `pixi_environment`, `python`, `image`, `cache` policy,
     `prepare`/`activate` policy; executors reference `environment = "<name>"` or
     default `"auto"`; explicit opt-out (`"existing"`/`"none"`) for Coiled/user-managed;
     ambiguity (both `uv.lock` and `pixi.lock`, multiple Pixi envs/groups, monorepo
     multiple locks) raises actionable config error asking explicit selection.
   - Add reusable `EnvironmentRegistry`/resolver resolved in `pytask_post_parse` (like
     `configure_transports`, `config.py:65-88`) and expose through
     `config["_environments"]`; validate executor references before any worker starts.
   - Detect lockfiles relative to `config["root"]` (and possibly `paths`/project root)
     without provisioning; `.pixi/*`/`.venv/*` already ignored by collection
     (`pytask config.py:25`).
   - Avoid `uv`/`pixi` calls at parse time; pure local file parsing metadata only.
     Actual solve/prepare is lazy.

1. **Lazy environment controller attached to executor factories**

   - Let `create_*_executor` accept an `environment` reference/spec (and maybe
     `environment_options`) alongside transport; keep constructors cheap and only build
     a lazy handle.
   - Put single-flight prepare in `EnvironmentController.prepare()` called from
     `OrchestratedBackend` initialization path before backend `submit`/worker launch;
     reuse existing startup error caching/shutdown waiting (`remote.py:113-212`). For
     Dask/SSHCluster, ensure `prepare` returns activation/launch spec **before**
     `DaskBackend._connect()` creates cluster; for Slurm before `SlurmBackend.submit`
     writes job script; for Coiled skip by default or pass options.
   - Keep transport work independent: `OrchestratedBackend` currently stages task input
     while initialization runs; source-sync snapshot is another coordinator-side
     preparation that might need ordering relative to input staging (e.g., source
     snapshot needed for imports at worker launch). Prefer prepare env/source snapshot
     once per environment key, not per task; cache reusable prepared
     directories/artifacts.

1. **Prepared activation contract (separate prepare vs activate)**

   - `PreparedEnvironment` should expose (for coordinator/worker launch):
     - environment identity/cache key and platform metadata;
     - interpreter/executable path or container launch prefix/args;
     - environment variable dict/path additions (`PATH`, `PYTHONPATH`, `VIRTUAL_ENV`,
       `CONDA_PREFIX`, etc. minimal and offline);
     - source snapshot path and import path additions;
     - `activate_command(base_command)` / `launch_prefix` used by backend job/cluster
       command builder;
     - optional shared mount requirement/path checks.
   - Slurm: use activation to replace `sys.executable`/`-m pytask_parallel.slurm_worker`
     and avoid dumping coordinator `sys.path` that points to local venv; either set
     `PYTHONPATH` to prepared env/source or run inside prepared interpreter;
     `launcher`/`apptainer` can be composed; preserve offline-only activation (no
     `uv`/`pixi` invocation on compute). Ensure `pytask_parallel.slurm_worker` import
     path exists in prepared env or use `-c`/script path from env.
   - Dask SSHCluster: use activation to configure remote worker Python
     (`remote_python`/worker command as `SSHCluster` supports) and worker
     environment/source snapshot; prepare on coordinator/SSH host before starting
     workers; workers must import `distributed` version matching scheduler, `pytask`,
     `pytask-parallel`, task deps; network/port documentation for SSHCluster.
   - Coiled: if `environment` unset or `"existing"`/Coiled-managed, do not run local
     preparation; forward relevant user options (`environment`, `container`, `sync`,
     etc.) through existing `**options` validation; maybe add explicit
     `environment = "existing"` to opt out of auto detection even when lockfile present.
   - Prebuilt container (Slurm Apptainer): model as environment type with `image`
     (path/URI), introspect/cache digest, offline ensure image present on compute
     node/shared FS, generate `launcher`/activation args; docs example currently only
     raw list prefix (`docs/source/slurm.md:110-114`); questions about bind mounts, cwd,
     shared work_dir/env export into container, interpreter inside image, and
     `PYTASK_SLURM_WORKER`.

1. **Project source snapshot**

   - Separate from `Transfer` path nodes: create a source snapshot of project root
     (working tree incl. uncommitted/untracked; exclusions like `.git`, `.pytask`,
     `.venv`, `.pixi`, build artifacts; respect optional `.gitignore`/config; avoid
     symlink/permission issues). `pytask/git.py:39-42` only lists git-tracked files and
     is insufficient for uncommitted/new files; use filesystem walk/diff or dedicated
     sync.
   - Key by content digest; reuse across builds when unchanged; source-only changes must
     produce new snapshot but reuse prepared **environment** cache. Must align with
     pytask task state/lockfile: `pytask.lock` tracks task file states and dependencies,
     not helper modules; consider documenting/adding helper-source invalidation or
     include project snapshot digest in task execution/freshness? At least don't reuse
     stale env incorrectly.
   - For shared-FS Slurm, snapshot could be a content-addressed directory on shared FS
     (immutable, read-only ideally) and run with cwd/sys.path pointed to it; avoid
     workers reading live mutable checkout while queued
     (`docs/source/slurm.md:154-156`). For inline Dask/Coiled/SSH, push snapshot over
     existing transport or tarball on shared mount; ensure `SharedPath` mount validation
     and offline worker can access it.
   - Remap or preserve paths so `import` of package/helper modules works and traceback
     source excerpts point to snapshot; if snapshot mounted at same absolute path as
     coordinator, existing code works but conflicts with no-shared-FS/isolated
     containers; otherwise need path/filename mapping for task path, module globals, and
     traceback rendering.

1. **Cache and cross-build reuse**

   - Cache location: project-local `.pytask/` is already created and gitignored
     (`pytask config.py:129-135`); for shared-FS Slurm, putting prepared envs/snapshots
     under project root or configured shared path allows offline compute access;
     alternatively user cache dir cannot be assumed on cluster. Environment preparation
     should be cacheable by key across separate `pytask` processes/builds, with file
     locking/atomic publish to handle concurrent builds (Slurm docs currently advise one
     coordinator at a time; env cache should not rely on that if possible).
   - Key inputs: lockfile content digest, tool version, selected groups/Pixi env, Python
     version/platform/arch/libc, container digest, prebuilt image identity; source
     digest excluded from env key but included in source snapshot key. Platform mismatch
     should fail clearly before reusing an incompatible cache.
   - Lifecycle: `pytask_unconfigure`/executor `shutdown` should release per-build
     workers/clusters/monitors but preserve reusable env/source cache; partial prepare
     uses temp dir + atomic rename; garbage collection/cleanup policy and permissions
     required (Slurm docs warn private shared dir).
   - Coiled warm starts left to Coiled; Dask local cluster currently closed on shutdown
     (`DaskBackend.shutdown`), so cross-build cache refers to prepared env/source rather
     than running cluster unless explicit cluster reuse feature is added.

### 4.3 Questions the design must resolve

1. **Where does environment selection attach**: per named executor profile
   (`executors.<name>.environment`), project-global default plus per-executor override,
   or per task decorator/marker? Coiled defers; multiple Slurm profiles could share one
   environment and cache or have distinct ones. How to handle multiple projects/monorepo
   and config root vs task paths?
1. **Detection policy/ambiguity**: `uv.lock` vs `pixi.lock` both present, multiple Pixi
   environments/default environment, uv dependency groups/extras not implied by
   lockfile, Python version selection (`requires-python`, `.python-version`), absence of
   both -> existing env; how to prompt/ask for explicit selection in non-interactive
   builds vs actionable error? Exact opt-out syntax.
1. **Lazy trigger vs preparation ordering**: Is preparing on first `submit` early enough
   for Dask SSHCluster/Slurm worker launch, or should it happen at first route
   availability/`capacity()`? Existing contract forbids provisioning in `capacity`;
   existing `OrchestratedBackend` starts init on first submit and overlaps staging. Need
   define whether env prepare blocks task submission or returns pending provisioning
   state to scheduler (progress/status, capacity zero until ready) and whether a failed
   prepare fails only routed tasks or whole build.
1. **What is the separation boundary between prepare and activate** for each backend:
   - Slurm: prepare on submission host/login (network) -> shared FS env/source artifact;
     job script only activates (env vars/interpreter/container). How handle compute
     nodes lacking network and potentially different OS/arch from submission host? What
     if project root is not on shared FS with compute nodes? Does Slurm `work_dir`
     double as env/source cache or separate configured shared path?
   - Dask SSHCluster: which host runs prepare (coordinator local vs first SSH host)? How
     to push/upload artifact to all hosts? Offline activation on workers without
     solving; network ports/scheduler/worker connectivity to document.
   - Dask local / Coiled: local Dask uses same FS? Coiled own sync/provisioning; local
     Dask maybe skip auto provisioning or use existing coordinator env.
1. **Source sync semantics**: include all uncommitted changes/untracked files; respect
   `.gitignore`? Exclude huge/data files declared as task inputs? Relationship with
   `SharedTransport` mounts and declared path nodes (keep inputs/products with
   transport; source snapshot separate)? How to handle editable installs/compiled
   extensions/platform-specific source, symlinks, file permissions, `.env`, notebooks,
   task module caching in long-lived processes? Traceback path/source remapping?
1. **Cache compatibility/platform**: what exact key encodes compatibility; who detects
   remote platform (SSH probe, Slurm login query, Coiled metadata); can environment be
   cross-built on coordinator for Linux target (containers/uv target) or must prepare
   run on target; how to test/reject platform mismatch and corrupt partial caches; cache
   invalidation/GC and multi-user permissions; how to prove env reproducibility from
   lockfile (UV_PROJECT_ENVIRONMENT/PIXI env lock details, groups)? Does lockfile hash
   alone suffice when `pytask`/plugins themselves are deps?
1. **Prebuilt containers**: image source/registry/auth, offline availability (pre-pulled
   on compute nodes vs shared image file), digest pinning/caching, mount layout for
   project/source/work_dir/task inputs/products, interpreter inside image vs host
   `sys.executable`, env export into container, scheduler integration/launcher; how
   container mode interacts with Slurm arrays grouping.
1. **Errors/diagnostics**: error types/additional notes; progress output
   (`TaskExecutionStatus` currently has STAGING/SUBMITTING/...; could surface
   environment preparing); log retention for failed env build; preventing N repeated
   provisioning attempts; plain traceback vs task failure report; cleanup when prepare
   fails during `shutdown`; whether provisioning should mark
   `ExecutionStateUnknownError` to stop build.
1. **Reuse across builds**: what exactly is cached (installed env, downloaded
   wheels/solver cache, source snapshot, container image, prepared remote dir)?
   In-process/build vs cross-process; fresh `pytask` process each run uses per-build
   registry; avoid stale module imports in long-lived processes; interaction with
   `pytask.lock` incremental skipping.
1. **Offline constraints**: no solver/network on compute nodes; prepared env must be
   complete; environment variables/activation must work with non-login shell and `ssh`
   non-interactive semantics; avoid relying on user shell profiles (current Slurm docs
   explicitly say no profile activation).
1. **Compatibility with current architecture and branch divergence**: core protocol
   differences (`Capacity`/`shutdown` signatures, resources/progress availability); new
   environment layer should be optional/plugin-based and not break custom executors,
   legacy mode, or `@coiled.function`; interfaces "deferred until tried both backends"
   per issue #246.

### 4.4 Issue #246/#245 requirement conflicts with current design [Observed conflicts + Analysis]

| Requirement                                                              | Current design fact                                                                                                                                                                                                                                              | Conflict / decision needed                                                                                                                                                                                           |
| ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Detect `uv.lock`/`pixi.lock`, select groups/Pixi env; ask when ambiguous | No detection/staging/env code anywhere in branches; config has only executor/transport tables; local collection ignores `.venv`/`.pixi` but does not use locks                                                                                                   | New parser/validator and schema needed; must decide detection scope/ambiguity UX and lazy vs config-time behavior                                                                                                    |
| Reproduce locked environment                                             | Slurm runs submitting interpreter directly; Dask workers assumed preinstalled; Coiled only bespoke; local workers inherit parent env                                                                                                                             | Need environment preparation implementation and per-backend launch integration; cannot reuse `sys.executable`/coordinator `sys.path` on non-shared remote                                                            |
| Default existing env when no lockfile; explicit opt-out; defer Coiled    | Remote executors already require preinstalled env but have no explicit mode flag; Coiled accepts arbitrary options and manages lifecycle                                                                                                                         | Need explicit policy/mode and ensure default auto-detection doesn't accidentally provision for Coiled/user-managed environments; CLI/API error for unsupported                                                       |
| Lazy provision on first use                                              | Core constructs adapters at build start and calls `capacity()` every pass; `create_slurm_executor` contacts controller/reads prior records at construction (`adapters.py:497-501`); Dask factory imports/validates `distributed` eagerly (`adapters.py:426-443`) | Must keep all new detection/probe local and cheap; reconcile Slurm restart-check eager side effect and Dask eager import with strict "no provisioning/contact before first submit" test expectations                 |
| Cache compatible envs across builds                                      | Per-build `EventLoopRunner`, registry, Slurm monitor; `pytask_unconfigure` discards them; no env cache or compatibility metadata; `.pytask` only task hashes/gitignore                                                                                           | Need persistent cache, locking, keying/platform validation, cleanup; ensure reuse doesn't leak executables/secrets or stale source                                                                                   |
| Sync project code incl. uncommitted changes                              | Task function/module cloudpickled by value under limited conditions; helpers imported by reference; no project tree snapshot; Slurm/Dask direct relies on shared FS/preinstalled package; `path.import_path` caches modules                                      | Need separate source snapshot; helper/import and traceback path remapping; reconcile with pytask lockfile/behavior for untracked/ignored files; Slurm docs currently warn against edits while queued                 |
| Keep task inputs/products with transport                                 | New `InlineTransport`/`SharedTransport` exists for Dask/Coiled; Slurm bypasses transport and relies on shared FS; legacy `RemotePathNode` uses temp files; `_dump` only remaps declared files, not arbitrary paths/strings                                       | Decide whether Slurm adopts shared transport/mounts or keeps direct shared-FS mode; source/env artifacts need transport/mount awareness; runtime-created paths limitation must be documented/improved                |
| Prebuilt container (Apptainer on Slurm)                                  | Slurm supports raw `launcher` list prefix (docs example only) and `export`; no image lifecycle/pull/digest/mount/cache; worker command assumes same interpreter inside container paths/FS                                                                        | Need first-class container env or helper that composes launcher, validates offline image, handles mounts/cwd/env, and still ensures `pytask_parallel`/task deps in image                                             |
| Separate prepare from activation for offline compute                     | No prepare phase; Slurm `submit` only pickles task/input and launches worker; worker `sys.path`/interpreter from coordinator; no activation hook; Dask/Coiled workers started directly by cluster                                                                | Need coordinator/prepare-host preparation + offline activation contract; may require moving environment creation before cluster/job creation and rewriting worker command/sys.path; tests for offline compute nodes  |
| Reuse/source-only changes/incompatible platforms                         | No env cache; path serialization cross-platform limited (new transport path tokens, but OS pickles/wheels still fail; docs issue #102); no platform probe                                                                                                        | Need cache key separation env vs source, platform compatibility checks, tests across source-only changes/platform mismatch; environment must reject mismatches before submit/reuse                                   |
| Actionable provisioning errors                                           | Config validation errors are clear (`ValueError`); submit/future exceptions become task failure reports; only `ExecutionStateUnknownError` stops build; Slurm has `ExecutionStateUnknownError` for ambiguous job state                                           | Distinguish env errors from task failures; include lockfile/tool/target/log path; avoid repeated per-task duplicate failures; decide whether route/build stops                                                       |
| #245 SSHCluster named executor                                           | Named Dask supports only `LocalCluster`/`Client(address)`/`client="current"`; no SSH options; tutorials lack Dask SSH network requirements                                                                                                                       | Need add `SSHCluster` branch in `DaskBackend._connect`/`create_dask_executor` with owned cleanup, tests for partial startup/shutdown, SSH options, and env/transport integration; reuse lazy initialization contract |

______________________________________________________________________

## 5. Experiments run

All experiments used temporary files under
`C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\experiments\` and source snapshots
extracted from the repositories; no user repo files/branches were modified. Python
environments used existing repo `.venv` interpreters only to supply dependencies, with
`PYTHONPATH` / `sys.path` pointing at snapshots for source under test.

### Experiment 1 — Lazy executor provisioning (core `pytask@origin/main` b564d324)

Script: `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\experiments\exp_lazy.py`

Method: Each run creates a temp project with `experimental.execution-engine = true`, a
project hook module registering a `Probe` executor implementing the core `Executor`
protocol (`capacity`, `submit`, `shutdown`) and logging lifecycle events to a file; runs
`python -m pytask <root> --hook-module hooks.py -s` with snapshot `pytask_main/src`
first on `PYTHONPATH`:

- Case `skipped-probe`: a task routed to `probe` marked skipped.
- Case `submitted-probe`: a task routed to `probe` and executed.

Command:

```powershell
& C:\Users\tobia\git\pytask\.venv\Scripts\python.exe `
  C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\experiments\exp_lazy.py
```

Observed output:

```text
=== skipped-probe: exit=0 events=['init', 'capacity', 'shutdown']
=== submitted-probe: exit=0 events=['init', 'capacity', 'submit', 'shutdown']
```

Interpretation **[Observed + conclusion]**:

- Core constructs adapter instances (`init`) and calls `capacity()` during scheduling,
  and calls `shutdown()` even when no task was submitted.
- For a skipped task, `submit()` was never called — the skip decision in `_dispatch`
  happens before executor submission, confirming "no provisioning before first real
  submission" is enforceable if provisioning is placed strictly inside `submit` (or an
  init called from submit) rather than constructor/capacity.
- The probe itself only "provisions" inside its `submit` method; events show exactly the
  hook point available to an environment layer.

### Experiment 2 — Serialization/import and transport path behavior (`pytask@origin/main` snapshot + `pytask-parallel@origin/codex/resource-integration` snapshot)

Script:
`C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\experiments\exp_serialization.py`
(with child runner `child_runner.py`) Command:

```powershell
& C:\Users\tobia\git\pytask-parallel\.venv\Scripts\python.exe `
  C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\experiments\exp_serialization.py
```

Method: Build temp task modules with sibling `helper.py`; call
`prepare_task_for_serialization(task, distributed=True)`, cloudpickle task, and
unpickle/run in a fresh subprocess whose cwd is an unrelated empty directory and whose
`PYTHONPATH` contains only the pytask snapshot and resource-integration
`pytask_parallel` snapshot (no project root). Separately use
`stage_task(task, project_root, InlineTransport())`, pickle `Payload`, and run
`run_remote_task(payload, TaskWorker())` in the subprocess. Observed output (trimmed):

```text
A.task_a: {'child_exit': 1, ... "ModuleNotFoundError: No module named 'helper'"}   # module-level helper import; fails while unpickling task
A.task_b: {'ok': False, 'error': "ModuleNotFoundError: No module named 'helper'", 'task_path': '...\\proj_a\\task_b.py', ...}  # import inside task body; fails at call
B1 child: {'cwd': '...pt-exp-empty...', 'ok': True}
B1 out before restore exists: False
B1 restored exc_info: None out: declared-input-processed
B2 child (relative project file, cwd=empty): {'ok': True}
B2 task exc_info: ('FileNotFoundError', "[Errno 2] No such file or directory: 'data\\\\project.txt'")
B3 child (hardcoded coordinator string, declared arg still staged): {'ok': True}
B3 exc_info: ('FileNotFoundError', "[Errno 2] No such file or directory: '...\\proj\\input.txt'")
C child (source dir removed; declared input staged): {'ok': True}
C coordinator-path preserved in pickled task: ...\\proj_c\\task_c.py exists: False
```

Interpretation **[Observed + conclusion]**:

- By-value task serialization only handles the task module itself; sibling/helper
  modules and project files are not synced, and fail when project root is absent from
  worker import path/cwd. This is a direct gap for "sync local project code including
  uncommitted changes" in #246.
- Declared `PPathNode` inputs/products work across the inline boundary (B1: output not
  materialized until coordinator `Restoration.restore`, then correct content),
  confirming transport handles declared files only.
- Relative project files (`Path("data/project.txt")`) are not staged and resolve against
  worker cwd (B2: worker cwd empty; Slurm sets cwd to coordinator cwd, Dask/Coiled may
  differ); undeclared absolute path strings are preserved verbatim and fail when
  coordinator path is unavailable (B3); only concrete `Path` objects equal to declared
  file IDs are substituted by `_dump`/`_load` (`transport.py:103-138`).
- `Task.path` remains the coordinator path after `stage_task`/`_load` (C: source
  directory can be deleted and task still runs because function code is embedded;
  task.path does not point to workspace source). Tracebacks/source excerpts that look up
  worker `frame.filename` will not find source on non-shared workers unless
  environment/source sync also handles code filename/path mapping.

### Experiment 3 (not run as separate test; verified by code reading): Dask/SSH and Slurm

No Dask/Coiled/PySLurm packages/daemon are installed in the local `.venv`s
(`importlib.util.find_spec` showed no `distributed`, `coiled`, `pyslurm`), and no live
Slurm/SSH cluster was available. Conclusions about those are from source/tests/docs
cited above, not executed live.

______________________________________________________________________

## Appendix: Quick reference — key files and line anchors

| Topic                                                               | Location                                                                                                                                                                                                                |
| ------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Core Executor protocol, resources/capacity                          | `pytask@origin/main:src/_pytask/executors.py:28-82, 136-269`                                                                                                                                                            |
| Core execution loop / lifecycle / shutdown / reconcile              | `pytask@origin/main:src/_pytask/execution.py:80-292`                                                                                                                                                                    |
| Core TaskWorker (serializable policy, load/save, execution context) | `pytask@origin/main:src/_pytask/task_worker.py:54-149`                                                                                                                                                                  |
| Core task/result/product protocol                                   | `pytask@origin/main:src/_pytask/task_result.py:34-118`; `execute_utils.py:24-126`; `node_protocols.py:31-164`                                                                                                           |
| Core path import / task collection / relative node paths            | `pytask@origin/main:src/_pytask/path.py:173-250, 273-430`; `collect.py:104-124, 268-417, 480-509`                                                                                                                       |
| Core config root/config hooks/experimental gate                     | `pytask@origin/main:src/_pytask/config.py:86-123`; `config_utils.py:166-258`; `hookspecs.py:35-104`                                                                                                                     |
| Core traceback extraction/filtering                                 | `pytask@origin/main:src/_pytask/traceback.py:50-205`                                                                                                                                                                    |
| Core lockfile/portable IDs                                          | `pytask@origin/main:src/_pytask/lockfile.py:30-111`                                                                                                                                                                     |
| Core git helpers (tracked files only)                               | `pytask@origin/main:src/_pytask/git.py:39-59`                                                                                                                                                                           |
| `pytask-parallel` main adapters/pools/lazy construction             | `pytask-parallel@origin/main:src/pytask_parallel/adapters.py:32-168`; `backends.py:36-88, 113-136, 220-266`; `event_loop.py:60-119`                                                                                     |
| `pytask-parallel` resource/Slurm protocol/backends                  | `resource-integration:src/pytask_parallel/remote.py:40-212`; `adapters.py:61-99, 152-358, 361-454, 457-524`; `config.py:30-156`                                                                                         |
| Staged/transport protocol and path mapping                          | `resource-integration:src/pytask_parallel/transport.py:31-280`; `transports.py:21-135`                                                                                                                                  |
| Slurm backend/worker/docs                                           | `resource-integration:src/pytask_parallel/slurm.py:42-544`; `slurm_worker.py:11-24`; `docs/source/slurm.md:1-219`; spike arrays `slurm-spike:src/pytask_parallel/slurm.py:530-734`, `docs/source/slurm.md:85-101`       |
| Dask named destinations/transports docs                             | `worker-integration:docs/source/experimental_execution.md:84-127, 159-199`; `composed-backends:docs/source/experimental_execution.md:79-135`                                                                            |
| Existing tests for lazy/cleanup/cancellation                        | `origin/main:tests/test_named.py:55-115`; `tests/test_adapters.py:47-61`; `resource-integration:tests/test_remote_submission.py:332-390`; `tests/test_dask_executor.py:179-193`; `tests/test_slurm.py:375-526, 592-...` |
| Issue bodies                                                        | [#246](https://github.com/pytask-dev/pytask-parallel/issues/246), [#245](https://github.com/pytask-dev/pytask-parallel/issues/245)                                                                                      |
