# Explore reusable environment provisioning for remote executors (#246)

Synthesis of five parallel research tracks: pytask/pytask-parallel architecture, Coiled,
Dask/Nextflow/Snakemake/HPC containers, uv/pixi mechanics with local experiments, and
source-sync/cache/lifecycle prior art.

Detailed reports (with citations, source links, full commands, and experiment
artifacts):

- `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\01-architecture.md`
- `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\02-coiled.md`
- `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\03-systems.md`
- `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\04-env-mechanics.md`
- `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\05-design-prior-art.md`

______________________________________________________________________

## 1. Executive summary

The problem is **not** "install packages on a remote machine". It decomposes into
several largely independent concerns that should not share one cache key or lifecycle:

1. **Environment specification/selection** — turn project metadata (`uv.lock`,
   `pixi.lock`, manifest, groups/extras, Pixi environment, Python/platform) into a
   declarative, canonical `EnvironmentSpec`.
1. **Environment preparation** — network-capable, slow, retryable build of dependencies
   into an immutable, content-addressed artifact at its **final path**.
1. **Activation** — offline, read-only, cheap construction of interpreter path, env
   delta, and launcher prefix on compute nodes.
1. **Source/workspace synchronization** — immutable snapshot of the working tree,
   including staged/unstaged/untracked changes, separate from dependencies and from
   per-task input/product transport.
1. **Artifact cache and transport** — content-addressed store, locking/atomic publish,
   reuse across builds, GC, and a way to get bytes to shared-FS, SSH, or offline nodes.
1. **Executor lifecycle and UX** — lazy trigger on first real `submit()`, single-flight
   initialization, cancellation/shutdown, progress, structured actionable errors.

The central design recommendation is to split **environment**, **source**, and **data**,
and to split **prepare** from **activate**:

- **Environment key:** provider/recipe version, normalized lockfile digest, resolved
  selection (uv groups/extras/workspace or Pixi environment/features), target
  OS/arch/libc/conda subdir, Python implementation/version, optional external source
  hashes/image digest. **Source is deliberately excluded.**
- **Source key:** content hash of a manifest of the working tree (files, symlinks,
  executable bit). Source-only changes produce a new source snapshot but reuse the
  prepared dependency environment.
- **Data:** task inputs/products stay with pytask's existing `Transport` (declared path
  nodes). Do not fold them into the source snapshot.
- **Prepare:** only phase allowed to hit the network or run solvers/package managers;
  builds at the final absolute path with per-key locking and marker-last atomic publish.
- **Activate:** pure and offline; verify marker/interpreter/fingerprint, then construct
  launch args/env vars. Never invoke `uv`/`pixi`/conda solving on compute nodes.
- **MVP materialization:** directory environment on a shared filesystem (typical Slurm,
  and SSH where a shared path exists), prepared on coordinator/login host. Later add
  immutable bundle/Apptainer SIF materialization behind the same interfaces for
  no-shared-FS, read-only, and stronger-isolation sites. Container-first should not be
  the foundation.

Key observed constraints:

- The new executor protocol already enforces lazy provisioning if provisioning is put
  strictly inside first `submit()`: `capacity()` is called every scheduling pass and
  `shutdown()` is called even with no submission. A probe test confirmed
  `['init','capacity','shutdown']` for skipped tasks vs
  `['init','capacity','submit','shutdown']` for executed ones.
- Current remote code transport only cloudpickles the task function/task module by
  value; sibling helper modules, project packages, undeclared relative files, and
  uncommitted source are not synced. A fresh worker failed with
  `ModuleNotFoundError: No module named 'helper'`.
- Slurm currently assumes identical absolute interpreter/project/cwd paths, shared FS,
  preinstalled deps, and bypasses the new staged transport. Dask supports only local
  cluster, existing address/client; there is no `SSHCluster` support yet.
- `uv.lock` is universal across platforms and can be prefetched for another platform
  (`--python-platform`), but cache contents are platform-specific. `pixi` envs are
  explicitly non-relocatable and much larger (135–164 MB trivial env vs ~9 MB uv venv).
- `--frozen` silently ignores manifest drift in both uv and pixi; `--locked` /
  `* lock --check` fail with actionable messages. `uv run --no-sync --offline` can
  create an empty venv if the env is missing — activation must verify existence first.
- Coiled validates that a declarative env spec → immutable prepared artifact → workspace
  activation flow works, but its cloud build service, opaque 24h cache, cloud-storage
  dependency at worker startup, and three different code-sync mechanisms are not the
  model to copy for offline HPC/SSH.
- Nextflow/Snakemake/Apptainer/Spack/Globus Compute provide the closest HPC precedents:
  content-addressed env dirs with locks, prepare-on-login + offline compute, Apptainer
  SIF on shared FS, and separate endpoint setup vs worker init.

______________________________________________________________________

## 2. Problem dimensions

### 2.1 Executor lifecycle and integration seams

Observed in `pytask@main` and `pytask-parallel` (`origin/main`, `codex/*` branches):

- Core executor protocol: `capacity()`, `submit(task) -> Future[TaskResult]`,
  `shutdown()`. Instances are created at build startup; adapters must stay cheap and
  defer worker provisioning until first submission, supporting shutdown without a
  submission.
- `ExecutionLoop` calls `capacity()` each scheduling pass and always calls `shutdown()`
  after scheduling ends or on error. Skipped tasks never reach `submit()`, so a
  provisioning layer attached to `submit` automatically satisfies "lazy on first use"
  for skipped tasks. It must still handle concurrent submissions (single-flight future)
  and failure propagation to all pending futures once.
- `codex/resource-integration` adds `TaskBackend`/`WorkerBackend` with lazy
  `initialize()` and single-flight `OrchestratedBackend`, overlapping bounded input
  staging with backend startup. That is a good seam for "prepare environment + snapshot
  source before creating the Dask SSH cluster / writing the Slurm job script".
- **Branch divergence:** `origin/main` (525d5ee) and `codex/*` share a merge base but
  differ in `Capacity`, `shutdown(pending)`, `TaskProgress`, and resource APIs.
  Environment interfaces should live behind optional adapters so they do not depend on
  which line lands first.
- Existing Slurm construction calls `check_previous_jobs()` before submission and reads
  prior records/open controller state. The environment layer must not add more startup
  side effects; this eager check may need to be reconciled with strict lazy tests.
- Slurm worker command is `sys.executable -m pytask_parallel.slurm_worker` with a
  verbatim `sys.path` dump, `launcher` as a raw argv prefix, `export` defaulting to the
  full environment. It assumes same paths/interpreter on compute nodes and no activation
  phase.
- Dask named executor currently supports `LocalCluster`, `address`, or current client
  only; no hosts/remote Python/SSH options. Coiled integration delegates everything to
  `@coiled.function(**options)`.
- No environment detection/provisioning code exists on any inspected branch. Search
  found no `uv.lock`, `pixi.lock`, conda/venv/apptainer handling.

Implications:

- Put environment attachment in config (pure local parsing, side-effect-free), produce a
  lazy controller in executor construction, and trigger `ensure()` inside first
  `submit()`/backend `initialize()`.
- The coordinator owns preparation and artifact publication; workers only activate.
- Prepared environment result must give backends: interpreter/launcher, env-var delta,
  source snapshot path/PYTHONPATH/cwd, and validation requirements. For Slurm, this
  replaces the coordinator `sys.path` and raw interpreter path; for Dask SSH, it informs
  `remote_python`/worker env before cluster start.
- Coiled should opt out of local auto-provisioning by default (defer to Coiled) unless
  the user explicitly wires a provider.

### 2.2 Environment detection, selection, and drift

Observed behavior and recommended rules:

- Detect at project/workspace root (not at parse time with subprocesses; parse metadata
  purely locally):
  - `uv.lock` + `pyproject.toml`/workspace manifest.
  - `pixi.lock` + `pixi.toml` or `pyproject.toml` with `[tool.pixi]`.
  - If both ecosystems are present (or a manifest contains both), **ask/require explicit
    selection**; do not guess.
  - If neither exists: fall back to existing environment, log/record that choice, and
    allow explicit opt-out. Never auto-create a lockfile.
- **uv selection:**
  - Default is base deps + default group (`dev` unless `[tool.uv] default-groups`).
    Extras are opt-in. `--group g` adds to defaults; `--no-default-groups --group g`
    means base+group; `--only-group g` excludes base deps and project (observed:
    `--only-group test` installed only the test closure; it also conflicts with
    `--group`).
  - Source exclusion matters: `--no-install-project` excludes only the root package;
    workspace members/local deps still install.
    `--no-install-workspace --no-install-local` excludes all local/workspace sources
    (observed).
  - uv lock is universal; the same Windows-generated lock synced successfully on Linux
    with same hash, selecting per-Python versions via markers/forks. Target lacking
    wheels fails with actionable `no wheel/sdist` error; `--python-platform` preflight
    (`uv sync --frozen --dry-run --python ... --python-platform ...`) reproduced a
    Windows-only `pywin32` failure on the control host.
    `[tool.uv] required-environments` makes lock-time resolution reject unsupported
    platforms.
  - Workspace/monorepo may need explicit package selection (`--package`,
    `--all-packages`) or asking when ambiguous.
- **pixi selection:**
  - Lock is per-platform/environment, includes conda URL + sha256/md5, pypi URLs +
    sha256, virtual packages (e.g. `__glibc=2.28`), channels, features. Tasks and
    activation settings live in the manifest, not the lock; manifest is required for
    install (lock-only pixi install is not supported).
  - `pixi install` handles one environment at a time (`-e` or `--all`). If only
    `default`, use it. If multiple environments and config has not chosen, ask (or error
    in non-interactive mode) listing names/features; observed `pixi run shared` errors
    with `the task 'shared' is ambiguous` across `default, test, extra`.
  - Missing target platform yields `unsupported-platform` with a fix hint.
  - Local path packages have no hash in lock and source edits do not change the lock;
    exclude them from env prep (`--skip <package>`) and overlay source.
- **Lock drift:** `--frozen` ignores manifest changes silently in both tools; require a
  separate drift check (`uv lock --check`, `pixi lock --check`, or `--locked`) and
  default to actionable failure (show diff/cause + relock command). If user explicitly
  opts into warn/frozen, record that.
- **Missing lockfile:** fallback to existing env. If a manifest exists but lock is
  absent, do not solve implicitly during a remote build unless explicitly requested.

### 2.3 Preparation/materialization and reproducibility

- Never edit/solve lockfiles on compute or during build preparation. Commands:
  - uv: `uv sync --frozen --no-install-project` (or
    `--no-install-workspace --no-install-local` for workspaces) with explicit
    group/extra flags, `UV_PROJECT_ENVIRONMENT=<final-path>`,
    `--python <version/interpreter>`, `UV_CACHE_DIR=...`; `--offline` when using a
    prewarmed cache after optional drift check.
  - pixi: `pixi install --frozen -e <env> --skip <local-packages>` with
    `PIXI_CACHE_DIR`/`PIXI_HOME`, `--offline` when applicable; never use `pixi run` as
    the prepare primitive (it may install/update).
- **Do not copy/relocate environments.** uv venv scripts/shebangs and editable `.pth`
  are absolute-path sensitive; pixi explicitly errors
  `the environment directory has moved ... Environments are non-relocatable`.
  Materialize at the final shared path, or build a bundle/container at a fixed path.
  `--no-editable` on uv 0.14 reused a stale project wheel after source edits until
  `--reinstall-package`; editable overlay is required for cheap source updates.
- **Offline/caching:** warm uv cache reinstalled offline on Linux in ~110 ms (31 ms from
  prefetched cache); cold cache failed clearly. A 17 MB Windows cache populated with
  `--python-platform x86_64-unknown-linux-gnu` installed offline on Linux from ~12 MB
  copied cache; a native Windows cache did not. Pixi warm-cache offline reinstall took
  ~0.95 s on Windows, cold cache fails clearly; cache is platform-specific. Environment
  sizes: uv trivial ~9 MB vs pixi ~135–164 MB.
- **Relocation/materialization options** (detailed in report 04/05):
  - Shared-FS native env dir (recommended MVP; fastest, works with uv editable and pixi,
    but requires stable shared path and writable store from prepare host).
  - Bundle (`conda-pack` or future relocatable uv env) + per-node extract; handles
    no-shared-FS but `conda-unpack` is one-shot, OS-specific, and unmanaged files
    fragile.
  - Apptainer/SIF image (recommended later/optional): single-file, read-only,
    parallel-safe on shared FS, offline by construction; build/pull during prepare on
    login/build node, execute on compute. Apptainer cache dirs are per-user and must not
    be shared; `APPTAINER_CACHEDIR`/fakeroot tmp should be local FS not NFS/Lustre.
  - Container-first for everything: strongest isolation but heavy, needs Apptainer/
    fakeroot/build rights, larger storage, and site modules/system libs; not the MVP
    foundation.
- **Interpreters:** uv universal lock does not guarantee source deps support the target
  Python; Python version/implementation is environment-key input. Prepare host and
  compute node must agree on interpreter path/ABI. Options: rely on system/managed
  interpreter present on both, or prepare standalone Python in the store (later), or
  bundle in container. At minimum probe target and fail clearly.

### 2.4 Prepare vs activate and offline compute

This is a hard requirement from HPC reality (and issue #246):

- Compute nodes typically have no outbound network; login node may have network or may
  forbid heavy processes; home/scratch may be shared, quota-limited, read-only, or
  node-local.
- `prepare` is the only phase allowed to download/solve/install/build/pull. It runs on a
  chosen `PrepareHost`: coordinator, SSH login host, Slurm batch prepare job, or
  prebuilt in CI/registry. Batch-prepare mode is important where login nodes prohibit
  long builds or have no network.
- `activate` must be **pure, offline, read-only, fast**, and work in non-login shells
  (no `.bashrc`/module assumptions unless explicitly configured as a trusted prelude).
  It returns structured activation data, not shell snippets:
  - interpreter/launcher argv prefix (e.g. prepared `python`, or
    `apptainer exec --cleanenv --bind ... image.sif`);
  - env-var delta (e.g. uv `VIRTUAL_ENV`+`PATH`; pixi `CONDA_PREFIX`, `PATH`, manifest
    `activation.env`, activation script effects via
    `pixi shell-hook --json --frozen --offline`, sanitized so it does not bake the
    caller's ambient PATH);
  - source snapshot root / `PYTHONPATH` / cwd.
- Observed danger: `uv run --no-sync --offline` with a missing project venv created an
  empty venv and ran "successfully". Activation must verify env marker/fingerprint and
  interpreter before running, and must never invoke tools that might create/modify
  environments.
- `pixi shell-hook --json --frozen --offline` yielded machine-readable env including
  activation script effects in ~0.25 s, but embedded the caller's PATH; generate or
  sanitize it against the target context. Pixi env vars include `PIXI_*`, SSL cert vars,
  `CONDA_PREFIX`, etc.; uv only adds `VIRTUAL_ENV` and PATH.
- Lessons from systems:
  - Snakemake `--conda-create-envs-only` prepares on launch side, but its job activation
    still runs `conda info --json` on compute; non-interactive Slurm `sh` ignores
    `.bashrc`. Do not leave hidden tool calls in activation.
  - Nextflow conda caches envs with content hashes and file locks but originally raced
    on lock wait/recheck and did not include platform in key; its container cache keyed
    by URL (mutable tags stale) and pulled under lock/temp+atomic move.
  - Wave's key is closer to right: spec/container file + conda env + target platform/
    repository + context + config, optionally frozen to OCI/SIF in your registry.
  - Dask SSHCluster has no provisioning; worker uses `remote_python` (default
    `sys.executable` from client) and only inherits serialized dask config; its
    `UploadDirectory` zips whole tree (including `.venv`, no ignores) to nanny scratch
    and still doesn't make project importable by default. `PipInstall`/`CondaInstall`
    run inside already-started workers — anti-pattern for offline compute.
  - Globus Compute is closest HPC precedent: `endpoint_setup` (network/prepare) and
    `worker_init` (per-worker activation) hooks, per-Python/SDK-version venv with
    requirements hash in name under home/scratch, container mode via Apptainer.

### 2.5 Source/workspace synchronization (including uncommitted changes)

Current gaps observed:

- Task serialization cloudpickles the task function/module by value only under
  conditions; helper modules imported by reference, package source, undeclared data
  files, and `task.path` remain coordinator paths. Experiment on an isolated worker:
  module-level helper import raised `ModuleNotFoundError`; relative file access raised
  `FileNotFoundError` because worker cwd was empty; declared `PPathNode` input/output
  round-tripped correctly through `InlineTransport`.
- Source excerpts in tracebacks read `frame.filename` on the worker; unless the source
  snapshot is mounted at the same path or filenames are remapped, tracebacks lose
  source/line context.
- Slurm docs explicitly require shared paths and warn workers read shared files later
  while jobs are queued — editing source mid-build is racy. Dask/Coiled same concern.
- `git archive` is **not** sufficient: misses staged/unstaged/untracked files,
  submodules, LFS pointers, applies export-ignore/eol filters. `git stash` mutates
  state, excludes ignored files. Direct rsync into live tree races with running jobs;
  mtime/size quick-check misses same-size edits.

Recommended snapshot model:

- Walk project working tree (tracked + uncommitted + untracked) with ignore rules:
  built-in excludes (`.git`, `.hg`, `.svn`, `.venv`, `.pixi`, `__pycache__`, `.pytask`,
  caches, build/dist, egg-info, etc.), optional `.gitignore`/`.pytaskignore`, explicit
  include/exclude overrides. Default exclude `.git` history and env dirs; respect nested
  ignores; document precedence.
- Manifest entries: POSIX relative path, type (file/symlink), size, sha256, executable
  bit, symlink target (must stay inside root). Hash manifest deterministically
  (`snapshot_digest`); build archive from same read pass; detect file changes during
  snapshot and retry/error; deterministic tar headers; avoid following escaping
  symlinks; handle CRLF/EOL, LFS pointers, big files/size budget, path collisions on
  case-insensitive FS.
- Immutable snapshot + content-addressed storage. On shared FS, extract once into a
  read-only/snapshot dir on the shared store; on SSH/no shared FS, transfer tar.zst
  (once per snapshot key) and extract on target; later per-file CAS/rsync for large
  incremental sync.
- Keep task inputs/products on existing transport. Relative project files not declared
  as task inputs still need a policy (either users declare them or they live in source
  snapshot; explicit docs/tests).
- Source-only changes must produce a new snapshot key but reuse environment cache.
  Decide whether source snapshot digest participates in pytask task freshness/provenance
  (task lockfile currently tracks task inputs/products, not helper modules).
- Module caching: long-lived workers / `path.import_path` cache imports; source changes
  between builds need fresh processes or careful invalidation. Don't reuse worker pools
  across source snapshots unless subprocess isolation guarantees fresh imports.
- For Dask SSHCluster/no shared FS, source snapshot + env both need transport to each
  host; a worker-side materializer with per-node lock can unpack once per snapshot/env
  key.

### 2.6 Caching, reuse, concurrency, and store layout

Environment key should include:

- provider name and recipe/provider version (uv/pixi tool version, schema version);
- normalized lockfile digest (canonical parsed content or exact bytes after
  normalization) and manifest digest if it affects env/activation;
- resolved selection (uv groups/extras/workspace packages; pixi environment/features);
- target platform (OS, arch, libc/conda subdir), Python implementation/version/ABI;
- install policy (`--no-install-project` / workspace/local exclusions);
- canonical index/channel URLs **with credentials stripped**;
- optional external local/path/git source hashes if installed non-editably, base image
  digest/OS package set if container;
- **not** source code, timeout, cache path, hostnames, credentials.

Store layout (proposal):

```text
<store>/
  envs/<env-key>/
    env/                # materialized env at final path
    metadata.json       # key inputs, provider version, platform, interpreter, selection
    prepare.log
    marker              # written last after verify
  sources/<snapshot-digest>/
    manifest.json
    tree/               # extracted immutable snapshot
  blobs/sha256/ab/cdef...
  tmp/<uuid>/
  locks/<key>.lock
  logs/
```

- Prepare on cache miss in `tmp/` on the **same filesystem** as final path, verify,
  `rename` atomically (note NFS rename atomicity caveats; marker-last + lock is
  practical). Per-key lock (mkdir/`flock`/file lock) with stale takeover and re-check
  after acquiring. Handle partial/corrupt entries by quarantine/rebuild.
- Shared-writable caches are a security risk (RCE/poisoning); default per-user store
  under `$SCRATCH`/`$HOME/.cache` or project-adjacent private dir. Read-only shared
  caches can be supported later with trust/signature model.
- GC/TTL manual (`pytask env gc`), explicit size limits; never delete a live env.
- Reuse across builds means prepared envs and snapshots persist independent of per-build
  executors/registries. Interaction with `pytask.lock`/task skipping: if a task result
  was computed under env key A and lockfile changes to env key B, task outputs may be
  stale; open decision whether env key is part of task freshness.

### 2.7 Cross-platform/platform compatibility

- `uv.lock`/`pixi.lock` can represent target platforms, but:
  - uv cache is platform-specific; target prefetch possible with `--python-platform`,
    must match target Python ABI/glibc;
  - pixi lock embeds per-platform virtual packages/channels; manifest may not declare
    target platform; installing wrong platform fails with `unsupported-platform`;
  - `.pixi`/`.venv` are non-relocatable and OS-specific;
  - wheels/conda packages may lack target wheels/sdists; uv preflight dry-run can
    surface on coordinator;
  - task deserialization still suffers cross-OS `pathlib.WindowsPath`/`PosixPath`
    pickling (#102) and OS pickles; env provisioning alone does not fix that. MVP should
    assume Linux coordinator/target or WSL for Windows, document constraint, and probe
    target platform from SSH/Slurm (e.g. `uname`, Python ABI/libc) or allow explicit
    override; cache platform metadata with TTL.
- Target probe itself must stay lazy and side-effect-light; avoid provisioning or
  network calls at config/capacity time. Slurm compute nodes may differ from login node
  (arch, glibc, modules); allow batch prepare/probe or explicit target spec.

### 2.8 Error UX, diagnostics, observability

- Structure errors by phase and code, e.g.:
  - env selection/detection: missing manifest, ambiguous uv/pixi/multi-env, group
    conflict, unsupported platform;
  - lock drift: show added/removed/changed requirements + `uv lock`/`pixi lock` hint;
  - prepare: missing binary, network/auth failure, no wheel/sdist for target, build
    timeout, disk quota, log path/tail; retries only transient network errors, never
    deterministic build errors;
  - activation: env missing/moved/corrupt, interpreter not found on compute, offline
    tool invocation attempt, missing source snapshot/path/mount, permission denied.
- Environment failures are **infrastructure failures**, not per-task failures; single
  provisioning failure should settle all queued task futures and usually stop the build
  (or mark routed tasks failed with clear report) instead of retrying per task.
  Freeze/cached failure for the build; cleanup partial artifact, keep logs; support
  cancellation (terminate build subprocess / `scancel` prepare job) and `shutdown()`
  waiting.
- Add progress/status for "preparing environment <key> (uv, lock..., target...)" and
  optional `pytask env plan/prepare/list/verify/gc`, `pytask code plan` dry-run modes;
  verbose logs and log file location.
- Never put credentials/secrets in keys, metadata, argv, or logs; redact index URLs;
  execute via argv arrays, no shell interpolation of lock-derived strings; harden tar
  extraction against path traversal/symlink/special files (recent `tarfile` CVEs).
- Lockfiles/URLs are trusted executable input by nature; document threat model and don't
  share writable caches. Limit env export to compute jobs (`export` allowed variables in
  Slurm docs already warns).

### 2.9 Prior art and anti-patterns

- **Coiled** (see report 02): strong declarative spec + managed immutable build + worker
  activation; auto-detects only `uv.lock` (1.130.0), no pixi multi-env UX; package sync
  scans installed packages, builds wheels, uploads with MD5 dedup, cloud builds, opaque
  24h cache, requires artifact storage reachability from workers, no offline story.
  `@coiled.function` lazy cluster caching works; `Cluster`/`run` eager. Code sync split
  across wheels/Mutagen/heuristic file upload — inconsistent. Copy concepts, not the
  black box.
- **Dask distributed**: `SSHCluster` starts nanny/worker with `remote_python` and
  inherited dask config only; no env/code provisioning. `UploadDirectory` zips whole
  tree no ignores; `PipInstall`/`CondaInstall` mutate running workers. Use
  `remote_python`/env vars from prepared activation instead.
- **Nextflow**: conda env cache `env-<hash>` + FileMutex, explicit lock files skip
  solve, failed envs removed; key needs platform; container cache by URL/temp+atomic
  move, Wave uses rich content hash and can freeze to OCI/SIF, supports pixi frozen
  installs; Slurm/offline needs pre-pulled SIF on shared FS; does not sync dirty local
  code to non-shared compute.
- **Snakemake**: conda env MD5 over YAML/pins/post-deploy + realpath + image; envs on
  prefix with marker, partial cleanup; `--conda-create-envs-only` offline prepare but
  activation still runs conda info; `containerize` bakes envs into image with labels and
  `containerized:` verifies image env; good optional-prebuilt pattern.
- **Modal** separates image build (env) from startup code mounts; default
  `add_local_dir` mounts (not baked) so source changes don't rebuild image; snapshots
  and TTL show immutable artifact pattern.
- **Ray runtime_env** content-hashes working_dir, per-field node caches/ref counting,
  filelocks; `local://` mutable-path footgun documented. Good model for separate env and
  code caches and per-node agent, but agent installs on task demand (network on compute)
  — avoid for offline HPC.
- **Bazel/Nix/Spack/DVC**: separate content store (CAS) from derivation/action cache;
  input-addressed immutable paths; Nix/Spack show absolute-path relocation difficulty;
  Spack buildcache/signatures, DVC directory manifests useful for CAS; uv cache design
  (content-addressed buckets, symlinks, same-FS hardlinks) is a blueprint.
- **AiiDA/Parsl/jobflow/Flyte/Prefect**: clean separation of transport/scheduler/code/
  artifact storage; typed activation beats `prepend_text` shell snippets; remote runner
  daemon is heavier than direct SSH; Flyte image build vs fast code bundle split
  validates env/article separation.

______________________________________________________________________

## 3. Candidate solution architectures

### Candidate A — Protocol-first shared-FS provider (recommended MVP)

- New optional layer in pytask-parallel (or small dependency-light module) providing:
  - `EnvironmentSpec` (provider, lockfile/manifest digest, selection, target platform,
    python, materialization, config) and `WorkspaceSnapshot` (manifest digest, archive);
  - `EnvironmentProvider` with `detect()`, `check()`, `key()`, `prepare()`, `verify()`,
    `activate()`, `gc()`;
  - `ArtifactStore` (directory/blob store with locks, atomic publish, metadata/logs);
  - `Activation` structured object (argv prefix/interpreter, env delta, source root).
- Providers: `uv`, `pixi`, `existing` (opt-out/fallback); optional `image`/`apptainer`
  later behind same interface.
- Prepare on coordinator/login host into shared-FS store at final path; compute nodes
  only activate offline.
- Workspace snapshot working-tree tar.zst/content-addressed, separate from task data
  transport.
- Lazy `EnvironmentController.ensure()` single-flight inside executor first submit (or
  OrchestratedBackend init), failure cached for that build, cleanup on shutdown.
- CLI/dry-run `env plan/prepare/list/verify/gc`.
- Fits typical Slurm shared FS and SSH hosts with a shared mount; simple, uses native
  tools, fast cache hits.
- Weakness: needs writable shared path visible to workers; absolute-path/mount mismatch;
  NFS metadata/quota; not for read-only homes/no shared FS.

### Candidate B — Immutable bundle / SIF materialization (next, same protocols)

- Keep spec/key/store; add materialization `bundle` (conda-pack/pixi or future
  relocatable uv venv) or single-file Apptainer SIF/OCI image.
- Artifact is a content-addressed blob; compute node materializes into node-local
  scratch with per-node lock/marker, offline; SIF run directly from read-only shared
  store.
- Handles no-shared-FS SSH/Slurm setups, read-only/immutable software stacks, mount path
  differences, parallel-FS metadata latency; optional prebuilt container images (pin
  digest, pull/build during prepare only, never in jobs).
- Costs unpack/storage/build complexity; Apptainer needs user namespaces/fakeroot for
  builds; build temp dirs on local FS.

### Candidate C — Container-first always

- Every env is an Apptainer/OCI image built from lockfile in prepare, run in container.
- Strong isolation/reproducibility, but heavy build/startup/storage, site admin tools
  (Apptainer/Enroot/Pyxis) and build privileges requirements, system module packaging
  complexity. Keep as optional provider/materialization later, not foundation.

### Selected recommendation

Implement **A now with interfaces designed for B/C**. Ship `uv` + `pixi` + `existing`
providers, working-tree snapshot, shared store/locks, pure activation, structured
errors, lazy executor integration, and tests using fake SSH/Slurm targets. Then add
bundle/SIF materialization and image provider behind the same contracts.

______________________________________________________________________

## 4. Illustrative API/config shape (not final schema)

Config should be side-effect-free at parse time; actual preparation lazy.

```toml
[experimental]
execution-engine = true

[environments.project]           # named; executors reference it
provider = "auto"                # auto | uv | pixi | existing | image
# uv selection:
# groups = ["test"], extras = ["extra2"], all_groups = false
# pixi_environment = "default"
target = "auto"                  # probe SSH/Slurm login or explicit os/arch/libc/python
lock_drift = "error"             # error | warn
[environments.project.prepare]
where = "login"                  # coordinator | login | batch | existing
timeout = "30m"
[environments.project.cache]
dir = "$SCRATCH/.pytask/store"
# materialization = "dir"        # dir | bundle | sif
[code]
snapshot = "working-tree"
respect_gitignore = true
use_pytaskignore = true
include = ["src/**", "tasks/**", "pyproject.toml", "uv.lock", "pixi.toml", "pixi.lock"]
exclude = ["data/**", "docs/**"]
[executors.slurm]
type = "slurm"
environment = "project"
workspace = "project"
[executors.dask_ssh]
type = "dask-ssh"
environment = "auto"
# hosts = [...]
```

Protocol sketch:

```python
@dataclass(frozen=True)
class EnvironmentSpec:
    provider: str
    project_root: Path
    selection: Mapping[str, Any]
    target: TargetPlatform
    python: str | None
    materialization: str
    # ...


@dataclass(frozen=True)
class PreparedEnvironment:
    key: str
    path: Path
    platform: TargetPlatform
    metadata: Mapping[str, Any]
    activation: Activation

    def verify(self) -> None: ...


@dataclass(frozen=True)
class Activation:
    argv_prefix: tuple[str, ...]  # interpreter or container launch prefix
    extra_env: Mapping[str, str]  # PATH/VIRTUAL_ENV/CONDA_PREFIX/etc.
    source_root: Path
    pythonpath: tuple[str, ...]

    def command(self, args: Sequence[str]) -> list[str]: ...
```

Executor wiring:

- At config parse: detect candidates/resolve selection without running tools; validate
  named references and ambiguity; store environment spec on executor config.
- On first real `submit()`: single-flight `ensure()`; if cache miss run prepare
  (possibly via Slurm batch/SSH login helper), publish artifact + snapshot; then start
  backend workers/cluster/job using `Activation`; pending tasks await same future;
  failures settle all pending futures with environment infrastructure error.
- Shutdown before submission does nothing; shutdown during prepare cancels safely and
  cleans temp artifacts; prepared artifacts remain cached.

______________________________________________________________________

## 5. Roadmap and test matrix

### MVP

1. Lockfile/provider detection + selection resolution + ambiguity errors (pure local),
   target platform probe/override, drift checks, structured error taxonomy.
1. `uv` and `pixi` prepare at final path in per-user store; per-key lock, temp build +
   marker-last atomic publish, metadata/versioned key, logs; `existing` provider and
   explicit opt-out; Coiled deferred/opt-out.
1. Working-tree snapshot: manifest/hash/tar.zst, ignore rules, dirty/untracked,
   symlink/LFS/EOL/size guards, content-addressed store, shared-FS extract or transfer.
1. Pure activation descriptor: interpreter/argv/env/PYTHONPATH/cwd; offline verify; wire
   into Slurm worker command/launcher and Dask SSHCluster `remote_python`/worker env
   once #245 lands.
1. Lazy single-flight controller in executor first submit; cancellation/shutdown;
   progress/logging; `pytask env plan/prepare/list/verify/gc`.
1. Fake-remote integration tests for SSH/Slurm-free CI; docs for HPC/offline/security.

### Later

- Bundle and Apptainer/SIF materialization; prebuilt image provider with digest pinning
  and mounts; batch prepare jobs; node-local cache extraction; object store/registry
  adapters; incremental per-file CAS sync; read-only shared cache/trust/signing;
  prewarming in CI; env provenance in task lock/invalidation; `env shell`/update/diff;
  multi-user/admin tooling; cross-OS path serialization (#102).

### Required test scenarios (from issue #246)

- **Reuse across builds:** second build same lock/selection/target hits env cache;
  prepare not run; cheap verify only; source-only change creates new snapshot but reuses
  env; revert hits prior snapshot; two projects same lock share env; two executors in
  one build single-flight.
- **Lazy/cancellation:** skipped tasks never prepare/probe; concurrent submissions share
  one prepare; failure settles all pending once and cleanup; shutdown without submit is
  clean; cancellation terminates prepare/build and removes temp.
- **Source correctness:** tracked+staged+unstaged+untracked; ignores/defaults;
  submodules/LFS/CRLF/symlink escape/exec bits/case collisions; mid-snapshot change;
  safe archive extraction (malicious tar corpus); helper imports + traceback source
  resolution on isolated worker.
- **Platform compatibility:** Linux target from Windows/macOS coordinator (or explicit
  override); no wheel/sdist for target actionable error; glibc/arch/Python mismatch
  rejected before reuse; uv cross-platform prefetch cache; pixi missing platform.
- **Lock drift/ambiguity:** manifest changed without lock → error with relock hint; both
  uv/pixi → explicit selection required; multiple pixi envs/groups ask/error; missing
  lock falls back to existing with opt-out recorded.
- **Offline/read-only compute:** prepare on coordinator/login/batch; activation with
  network disabled and store read-only; no package manager/solver execution; uv/pixi
  activation env correctness (including pixi activation scripts, sanitized PATH);
  missing env error (no empty venv creation); Slurm non-login shell; Apptainer cache not
  shared/per-user; add-ons for batch prepare.
- **Security/errors:** secrets redacted from argv/logs/key; no shell injection via
  lock/paths/env; shared writable cache refused/documented; structured errors with
  phase/context/log tail/remediation; no per-task duplicate provisioning retries.

______________________________________________________________________

## 6. Open decisions for maintainers

1. **Package boundary:** environment layer in pytask-parallel vs separate
   `pytask-env`/shared module usable by Dask/Slurm and other plugins. Keep providers
   pluggable via registry.
1. **Config attachment:** per named executor + project default vs per task marker; exact
   table names (`[environments.*]`, `[code]`); how to express "Coiled manages it"
   opt-out.
1. **Selection UX:** uv default groups/extras vs explicit; when to prompt vs error in
   non-interactive builds; Pixi env choice; monorepo package selection.
1. **Env key & task invalidation:** should `env_key`/source snapshot enter `pytask.lock`
   task freshness/provenance by default? (Changing dependency versions can change
   outputs; currently pytask lock tracks task inputs/source/products, not helper modules
   or env.)
1. **Drift policy:** default hard error vs warn; whether `--frozen` escape hatch is
   allowed explicitly.
1. **Prepare host defaults/store:** Slurm login vs batch vs coordinator; `$SCRATCH` vs
   project dir vs `~/.cache`; shared-path mismatch handling; read-only fallback policy.
1. **Source sync ownership:** make working-tree snapshot the single source sync for
   remote executors and integrate/replace legacy file sync; decide defaults ignores,
   size budgets, submodule/LFS handling, and relative undeclared file semantics.
1. **Materialization default/auto:** shared dir vs bundle vs SIF; SSHCluster hosts may
   lack shared FS; auto-detect or require explicit; Apptainer build/pull workflow.
1. **Interpreter provisioning:** rely on target system Python vs managed standalone
   Python in store vs container-bundled; target probe details and glibc/ABI checks.
1. **Cross-OS prerequisite:** coordinate #102 (WindowsPath/PosixPath pickling) — MVP
   assumes Linux/Unix coordinator/target or WSL for Windows, unless portable path
   serialization is added.
1. **Trust/security model:** writable shared store support, signatures/allowlists,
   private indexes/credentials, container image digest/signature enforcement.

______________________________________________________________________

## 7. Key experiments and observations backing this

| Experiment                                      | Result                                                                                                                                                                                                                                |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Lazy executor lifecycle probe                   | Skipped task: `init, capacity, shutdown`; submitted: adds `submit`. Confirms first-submit hook point.                                                                                                                                 |
| Task serialization/transport on isolated worker | Declared `PPathNode` input/output round-trips; sibling `helper` module import fails `ModuleNotFoundError`; relative project file fails on worker cwd; hardcoded coordinator path fails; `task.path` stays coordinator path.           |
| uv universal lock across OS                     | Windows-generated lock synced on Linux with same hash; markers selected Python-specific package versions.                                                                                                                             |
| uv target platform prefetch                     | `uv sync --frozen --python 3.10 --python-platform x86_64-unknown-linux-gnu` filled 17 MB Windows cache; copied ~12 MB to Linux and installed offline in 31 ms. Native Windows cache did not work on Linux.                            |
| uv offline                                      | Warm cache install 110 ms; cold cache fails clearly with missing cache URL hint.                                                                                                                                                      |
| uv drift/frozen                                 | `--frozen` silently ignored added manifest dependency; `--locked`/`uv lock --check` failed with added requirement cause.                                                                                                              |
| uv non-editable stale wheel                     | `--no-editable` reused project wheel after source edit (value 50 vs 60) until `--reinstall-package`.                                                                                                                                  |
| uv missing env activation hazard                | `uv run --no-sync --offline` created an empty venv when env missing; activation must verify first.                                                                                                                                    |
| pixi offline/cache                              | Warm cache offline reinstall 948 ms Windows; cold cache clear error. Windows cache unusable on Linux.                                                                                                                                 |
| pixi relocation                                 | Moving env dir rejected: `the environment directory has moved ... Environments are non-relocatable`.                                                                                                                                  |
| pixi ambiguity                                  | `pixi run shared` with task across envs errors `task 'shared' is ambiguous` listing `default, test, extra`; `-e` needed.                                                                                                              |
| pixi activation                                 | `pixi shell-hook --json --frozen --offline` (~0.25 s) includes manifest `activation.env` and activation script effects, `CONDA_PREFIX`, `PIXI_*`, SSL vars; embeds caller PATH to sanitize.                                           |
| pixi local path package                         | Lock has no hash; missing local source gives confusing extension error; `--skip <pkg>` prepares deps only.                                                                                                                            |
| Dask `UploadDirectory`                          | Zips entire project tree including `.venv` (no ignores) to nanny scratch; default did not make project importable (`import pkg` failed).                                                                                              |
| Dask SSHCluster                                 | No env provisioning/code sync; `remote_python` defaults to coordinator `sys.executable`; only dask config inherited via env; generic startup error.                                                                                   |
| Snakemake/Nextflow source inspection            | Env cache hashes include path/url (Nextflow) or realpath/YAML (Snakemake), locks + atomic-ish publish; activation/conda info still runs on compute in Snakemake; container caches keyed by URL not digest; Apptainer caches per-user. |

______________________________________________________________________

## 8. Bottom line

The most valuable outcome of the research is a clean set of boundaries:

- **Environment spec/key** (lock + selection + target platform) ≠ **source snapshot**
  (dirty working tree) ≠ **task data transport** (declared inputs/products).
- **Prepare** (network, solver/package manager, possible batch/SSH login) ≠ **Activate**
  (offline, read-only, pure env/argv construction).
- **Provider** (uv/pixi/existing) ≠ **materialization** (shared directory / bundle /
  SIF) ≠ **executor** (Slurm / Dask SSH / Coiled) ≠ **artifact store**.
- **Laziness** belongs in first real `submit()`/backend init with single-flight failure
  propagation; config parsing stays pure and `capacity()` stays cheap.

That model matches what the pytask executor protocol already expects, covers both Slurm
shared-FS and SSHCluster/no-shared-FS paths without redesign, and leaves room for
prebuilt containers/Apptainer and container images later without turning the MVP into a
container build system.
