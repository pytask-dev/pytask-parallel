# Issue #246 — implementation plan

This plan assumes the experimental execution engine in `pytask-parallel`
(`origin/codex/resource-integration`: `TaskBackend`/`WorkerBackend`,
`OrchestratedBackend`, `InlineTransport`/`SharedTransport`, `SlurmBackend`) and `#245`
adding a named Dask `SSHCluster` executor. The environment layer is optional: local
pools, legacy execution and Coiled keep their current behavior.

## 0. Principles

1. **Three separate identities**
   - dependency environment: keyed by lockfile + selection + target platform + harness
     versions;
   - source snapshot: content hash of the working tree, including dirty/untracked files;
   - task data: existing per-task `Transport` (unchanged).
1. **Prepare once where network is allowed; activate everywhere offline.** `prepare()`
   may run package managers or pull images. `activate()` is pure data construction and
   verification; it never runs `uv`, `pixi`, `conda`, `pip` or `apptainer pull`.
1. **Lazy and single-flight.** Nothing happens in config parsing, `capacity()` or
   executor construction beyond cheap local metadata reads. The first real `submit()`
   starts one preparation per `(environment key, target, store)`.
1. **Environments are built at their final path.** `uv`/`pixi` venvs contain absolute
   paths and are not relocatable. Do not build in a temp directory and rename the env
   directory. Build in `envs/<key>/...` while holding the key lock, then write the
   completion marker last.
1. **Extensible behind protocols.** Shared-FS directory environments are the MVP.
   Bundle/SIF/image materializations plug in later behind the same `PreparedEnvironment`
   - `Activation` contract.

______________________________________________________________________

## 1. Suggested module layout

Create a new subpackage, initially private to `pytask_parallel`:

```text
src/pytask_parallel/environments/
    __init__.py          # internal exports
    types.py             # EnvironmentSpec, TargetPlatform, Activation, Prepared...
    errors.py            # ProvisioningError hierarchy + error codes
    config.py            # TOML parsing/validation, configure_environments()
    detection.py         # lockfile/provider selection, ambiguity rules
    manager.py           # EnvironmentManager, single-flight, build cache
    store.py             # ArtifactStore protocol + LocalDirectoryStore
    workspace.py         # WorkspaceSpec, snapshot manifest, archive/extract
    runner.py            # CommandRunner protocol, LocalRunner, SSHRunner, cancellation
    activation.py        # build Activation from Prepared metadata; command wrapper
    providers/
        base.py          # Provider protocol
        existing.py      # no-op / preinstalled env
        uv.py
        pixi.py
        image.py         # later: Apptainer/SIF/prebuilt image
    cli.py               # `pytask env plan|list|prepare|verify|gc` (optional phase)
```

Integrate in existing files:

| Existing file                                        | Change                                                                                                                                                                                         |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/pytask_parallel/config.py`                      | call `configure_environments(config)` in experimental `pytask_post_parse` after transports; validate executor references; resolve `auto` / default policies                                    |
| `src/pytask_parallel/adapters.py`                    | executor factories read `environment` option, attach environment/workspace request to backend; `pytask_unconfigure` clears per-build prepared handles (but never deletes persisted cache)      |
| `src/pytask_parallel/remote.py`                      | `OrchestratedBackend` already single-flights `initialize()`; optionally carry `runtime: PreparedRuntime` for backend access; catch `ProvisioningError` and mark build stopping via plugin hook |
| `src/pytask_parallel/slurm.py`                       | `SlurmBackend` accepts environment controller/request; `initialize()` prepares env + snapshot; `submit()` builds command from `Activation`, sets env/cwd/sys.path intentionally                |
| `src/pytask_parallel/slurm_worker.py`                | stop replacing `sys.path` with coordinator paths; install activation's explicit sys.path and source map before unpickling                                                                      |
| `src/pytask_parallel/transport.py` / `transports.py` | no change to task data transport; keep `SharedTransport` mounts independent from environment/source store paths (document whether env store may also be a shared mount)                        |
| `src/pytask_parallel/tracebacks.py`                  | `capture_source_excerpts` resolves worker frame paths through `Activation.source_map` / source-map env var                                                                                     |
| `src/pytask_parallel/build.py` / `cli.py`            | optional env maintenance commands                                                                                                                                                              |
| tests                                                | new unit + fake-target integration tests; extend `test_named.py`, `test_slurm.py`, `test_dask_executor.py`                                                                                     |

Do not add a runtime dependency for TOML parsing (`tomllib` in Python 3.11+ is already
required). Do not depend on `pytest`-style plugins or `pathspec` unless the ignore
walker warrants it; using `git` only as an ignore oracle is acceptable.

______________________________________________________________________

## 2. Core types and protocols

### 2.1 Serializable/immutable types (`types.py`)

```python
@dataclass(frozen=True)
class TargetPlatform:
    os: str  # "linux" | "darwin" | "windows"
    arch: str  # "x86_64" | "aarch64" | ...
    libc: str | None  # "glibc-2.28", "musl-1.2", None
    python_implementation: str  # "cpython"
    python_version: str  # exact, e.g. "3.12.8"
    conda_subdir: str | None  # "linux-64", "linux-aarch64", "win-64"


@dataclass(frozen=True)
class WorkspaceSpec:
    root: Path
    respect_gitignore: bool = True
    use_pytaskignore: bool = True
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    max_bytes: int | None = 200 * 1024 * 1024


@dataclass(frozen=True)
class Selection:
    # uv
    groups: tuple[str, ...] = ()
    only_groups: tuple[str, ...] = ()
    extras: tuple[str, ...] = ()
    all_groups: bool = False
    all_extras: bool = False
    packages: tuple[str, ...] = ()
    all_packages: bool = False
    # pixi
    pixi_environment: str | None = None


@dataclass(frozen=True)
class EnvironmentSpec:
    name: str
    provider: Literal["uv", "pixi", "existing", "image"]
    root: Path
    selection: Selection
    target: TargetPlatform | None  # None means probe lazily
    python: str | None  # version or path/constraint
    store: StoreConfig
    prepare: PrepareConfig
    harness: tuple[str, ...]  # exact runtime package requirements
    lock_digest: str | None  # SHA-256 of lock bytes
    manifest_digest: str  # SHA-256 of relevant manifest fields
    schema_version: int = 1


@dataclass(frozen=True)
class Activation:
    argv_prefix: tuple[
        str, ...
    ]  # e.g. (env/bin/python,) or (apptainer, exec, ..., sif)
    environment: Mapping[str, str]  # PATH/VIRTUAL_ENV/CONDA_PREFIX/PYTHONPATH/etc.
    source_root: Path  # immutable snapshot root (worker cwd/import root)
    extra_sys_path: tuple[str, ...]  # snapshot roots to import from
    source_map: Mapping[str, str]  # original coordinator root -> snapshot root

    def command(self, argv: Sequence[str]) -> list[str]: ...


@dataclass(frozen=True)
class PreparedEnvironment:
    key: str
    provider: str
    root: Path  # env dir or SIF
    activation: Activation
    metadata: Mapping[str, Any]
```

`Activation` must be JSON-serializable through metadata so cache hits and workers can
reconstruct the same launch behavior. All environment mutation is already done; a caller
only checks existence and prepends/merges paths.

### 2.2 Provider protocol (`providers/base.py`)

```python
class Provider(Protocol):
    name: str

    def resolve(self, context: ResolveContext) -> EnvironmentSpec:
        """Pure local metadata validation/selection; no subprocesses."""

    def key_inputs(
        self, spec: EnvironmentSpec, target: TargetPlatform
    ) -> dict[str, Any]:
        """Canonical dict hashed into the environment key."""

    def validate(self, spec: EnvironmentSpec, target: TargetPlatform) -> None:
        """Check lock drift/tool availability/platform before creating anything."""

    def prepare(
        self,
        spec: EnvironmentSpec,
        target: TargetPlatform,
        *,
        store: ArtifactStore,
        workspace: PreparedWorkspace,
        runner: CommandRunner,
        log: Path,
        cancel: threading.Event,
    ) -> PreparedEnvironment:
        """Materialize env at its final path; caller owns key lock."""

    def load_activation(
        self, spec, key: str, env_root: Path, metadata: Mapping[str, Any]
    ) -> Activation:
        """Pure reconstruction of activation data from stored metadata."""
```

`EnvironmentManager.prepare(...)` does:

1. Loop-lock on the store key lock (in-process `threading.Lock` + cross-process store
   lock).
1. If `envs/<key>/complete` exists, load metadata, cheap-verify, return activation.
1. Otherwise validate, create `envs/<key>/` at final path, run provider prepare, write
   metadata/log, run verify, write `complete` last. On failure remove incomplete
   directory (or move to a quarantine path) and keep log.
1. Cache the result in memory for the build.

### 2.3 Error hierarchy (`errors.py`)

```python
class ProvisioningError(RuntimeError):
    code: str  # e.g. PYTASK-ENV-101
    phase: str  # config | detect | target | drift | prepare | verify | activate
    details: str
    log_path: Path | None
    remediation: str
```

Examples:

- `PYTASK-ENV-101`: no lockfile / ambiguous providers — lists detected files.
- `PYTASK-ENV-110`: lock out of date — includes tool output + relock command.
- `PYTASK-ENV-120`: target has no wheel for platform — includes platform + package.
- `PYTASK-ENV-130`: prepare command failed — command, exit code, log tail/path.
- `PYTASK-ENV-140`: env directory missing/corrupt at activation — includes expected
  key/path.
- `PYTASK-WORKSPACE-200`: snapshot too large / file changed during snapshot / unsafe
  symlink / extraction rejected.

In `pytask_execute_task_process_report` (or the backend wrapper) set
`session.should_stop = True` when the report exception is `ProvisioningError`, so one
failed preparation does not produce N duplicate task failures. Keep the detailed error
visible in the report and print a single log location line.

______________________________________________________________________

## 3. Config and detection

### 3.1 TOML shape

```toml
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "auto"                     # auto | uv | pixi | existing | image
# optional selection
# groups = ["test"]               # uv groups in addition to project deps
# only_groups = []                # only these groups
# extras = ["extra2"]
# all_groups = false
# all_extras = false
# package = [] / all_packages = false
# pixi_environment = "default"
# python = "3.12"                 # version or interpreter path
store = ".pytask/store"           # or "$SCRATCH/.pytask-store"
prepare = "coordinator"           # coordinator | login | batch (phase 2)
lock_drift = "error"              # error | warn
target = "auto"                   # auto or { os, arch, libc, python }
# image = { runtime = "apptainer", uri = "docker://...@sha256:..." }

[tool.pytask.ini_options.workspace]
sync = "auto"                     # auto | snapshot | off
respect_gitignore = true
use_pytaskignore = true
# include = ["src/**", "tasks/**", "pyproject.toml", "uv.lock"]
# exclude = ["data/**"]
# max_bytes = 209715200

[tool.pytask.ini_options.executors.slurm]
type = "slurm"
environment = "project"
# ...

[tool.pytask.ini_options.executors.ssh]
type = "dask"                      # with #245 SSHCluster options
environment = "project"
```

Policy:

- `environment` may be a named table, `"auto"`, or `"existing"`/`"none"`.
- Default for remote executors created by `slurm`/future `dask-ssh`: `"auto"`. `"auto"`
  discovers at `config["root"]`; if exactly one lockfile ecosystem exists use it; if
  both or multiple Pixi environments -> actionable error; if no lockfile -> log once and
  use `existing`.
- Default for local pools and `coiled`: `"existing"` (do not provision; Coiled manages
  its own env). If a user explicitly configures `environment` for Coiled, reject with a
  clear message unless an explicit "external" mode is added later.
- Failed/unknown named reference is a configuration error before workers start.
- `configure_environments(config)` runs in `pytask_post_parse` after
  `configure_transports`; it must not execute `uv`/`pixi` or contact remote hosts.

### 3.2 Detection (`detection.py`)

At `root`:

- `uv.lock` + (`pyproject.toml` / workspace manifest). Read with `tomllib`:
  - `requires-python`, `tool.uv.default-groups`, `[dependency-groups]`,
    `[project.optional-dependencies]`, workspace members, `[tool.uv.workspace]`.
  - Selection config -> exact uv flags; validate conflicts (`only_groups` + `groups`,
    unknown group/extra names, unsupported platform config).
- `pixi.lock` + (`pixi.toml` or `pyproject.toml` with `[tool.pixi]`). Read
  lock/manifest:
  - environments/features/platforms; local editable path packages; activation config.
  - If `pixi_environment` omitted: choose `default` only if it is the only env; if
    multiple -> error listing env names and hint
    `environments.project.pixi_environment = ...`.
  - Missing target platform declared in manifest -> error/hint before install.
- Both uv and pixi lockfiles exist -> error asking explicit `type = "uv"|"pixi"` or
  prompt in interactive `pytask env` commands.
- Neither -> `existing`, no provisioning, workspace behavior from `[workspace]`.
- Lockfile without manifest for pixi -> error; for uv, require manifest in MVP (clear
  error) even if experimental lock-only sync exists.

### 3.3 Target platform

Probe lazily, once per target, before preparing:

```python
class TargetProbe(Protocol):
    def probe(self) -> TargetPlatform: ...
```

- Local/shared-FS Slurm MVP: run a short Python probe locally on the submission host
  with an explicit interpreter if configured (`platform.platform`, `platform.machine`,
  `os.confstr("CS_GNU_LIBC_VERSION")`, `sys.implementation`, `sys.version_info`,
  `sysconfig.get_platform()`/conda subdir mapping). For compute nodes that differ,
  support explicit `target = { os, arch, libc, python }` and later a Slurm batch probe;
  document that shared-FS directory envs assume compatible compute platform.
- SSH/Dask SSH: run the same probe through the SSH connection runner on each host. Cache
  in process for the build; optionally store a small JSON in store with TTL.

______________________________________________________________________

## 4. Environment keys and store

### 4.1 Key inputs

Canonical JSON (sorted keys, UTF-8, separators `(",", ":")`) hashed with SHA-256:

- `schema_version`, provider name, provider tool version (captured at prepare or
  configured; if tool version not known until prepare, include after resolving
  `uv --version`/`pixi --version` and use it in metadata; a changed tool version should
  change key or at least be recorded/verified);
- provider-relevant spec:
  - uv: lock SHA-256, normalized manifest input hash (requires-python, selected
    groups/extras/workspace settings, local/editable source paths, tool.uv settings
    affecting resolution), selection, python requirement, install flags;
  - pixi: lock SHA-256, relevant manifest digest (environments/features/platforms/
    activation), selected environment, platforms, python requirement;
- target platform fields (OS/arch/libc/conda subdir, Python implementation/version);
- harness requirement pins (pytask, pytask-parallel, cloudpickle, distributed for Dask
  worker);
- prepare-affecting options (e.g. extra index URL canonicalized with credentials
  stripped, container image digest);
- **not** source content, cache path, timeout, hostname, exported credentials.

`env_key = sha256(canonical_json(key_inputs))`. Store `key_inputs` in metadata so
`pytask env verify/explain` can show why keys differ.

### 4.2 Store (`store.py`)

```text
<store>/
  envs/<key>/
    env/                   # or project/.pixi/envs/<name> / image.sif
    metadata.json
    prepare.log
    complete               # marker written last
  sources/<digest>/
    manifest.json
    tree/                  # immutable extracted snapshot (marker complete)
    snapshot.tar.gz        # optional archive for transfer to remote hosts
  locks/<key>.lock/
    owner.json
  tmp/
  logs/
```

- `LocalDirectoryStore(root: Path)` implements lookup, lock, staging, publish, remove,
  and source materialization.
- **Locking:** portable mkdir lock (`locks/<key>.lock` with `owner.json` pid/host/time)
  with timeout and stale-lock takeover; re-check completion after acquiring (important
  for remote/parallel prepare). On POSIX shared FS prefer `O_EXCL` directory or `fcntl`
  if available; keep Windows fallback. Never trust a lock without rechecking marker. On
  failure, leave `prepare.log`, remove partial env; do not poison cache.
- **Permissions:** create store dirs 0700; refuse to use a store owned by another user
  unless explicitly configured trusted read-only; warn/error if world-writable.
- **Cache hit verification:** cheap verify = marker exists, metadata schema/key matches,
  env interpreter exists (and is executable), source tree exists. Deep verify command
  (`pytask env verify --deep`) can hash/install check later.
- **Paths must be identical on all nodes using a shared store.** Store the resolved env
  root in metadata; activation checks that the interpreter path exists on worker and
  emits `PYTASK-ENV-140` with remediation (mount path/bundle/SIF) if not.

### 4.3 Collision of workspaces and environments

Workspace snapshots are content-addressed and shared across builds/projects only if
identical manifest; env cache keys are per project spec. Two executors with the same
environment name/spec and target share one preparation via `EnvironmentManager`
single-flight; two builders in separate processes coordinate via store lock.

______________________________________________________________________

## 5. Workspace snapshot (`workspace.py`)

### 5.1 Snapshot at build start on first submission

`WorkspaceManager.snapshot(spec) -> PreparedWorkspace`:

1. Build file list from the live project root (never `git archive`):
   - If inside a git repo: use `git ls-files -z --cached --others --exclude-standard` as
     the initial candidate set (fast, handles nested `.gitignore` and negation); remove
     paths that do not exist on disk; add back tracked files listed as deleted? no
     (deleted files aren't part of live tree); `.pytaskignore` / explicit config filters
     applied by our matcher. Ensure global git excludes don't silently affect
     reproducibility (set isolated git config / verify).
   - Fallback non-git: `os.walk`/`os.scandir` with built-in excludes (`.git`, `.hg`,
     `.svn`, `.venv`, `.pixi`, `__pycache__`, `*.pyc`, `.pytest_cache`, `.mypy_cache`,
     `.ruff_cache`, `.pytask`, `.tox`, `.nox`, `*.egg-info`, `build`, `dist`) +
     `.pytaskignore`
     - `[workspace]` include/exclude. Document precedence and implement gitignore-like
       `!` negation where used.
   - Always exclude store/cache directories if inside root; include task modules, helper
     modules, config files (`pyproject.toml`, lockfiles), templates; large data files
     should be declared task inputs rather than snapshot (warn over `max_bytes`).
1. Walk sorted by POSIX relative path; `lstat` (do not follow symlinks); reject
   sockets/device files with explicit error; reject symlinks whose target escapes root
   (or record and reject at activation); normalize path encoding; detect case-fold
   collisions; record `file`/`symlink`, size, SHA-256, executable bit, symlink target.
1. Read each file once, hashing while writing deterministic tar headers (fixed
   mtime/uid/gid, sorted entries, normalized modes 0644/0755) to a temp archive; re-stat
   after read; if size/mtime/ctime changed -> retry once then fail
   `PYTASK-WORKSPACE-200`. Need same read pass to avoid inconsistent archive.
1. Canonical manifest JSON -> `digest = sha256(manifest_bytes)`. Store under
   `sources/<digest>/`:
   - `manifest.json`, `snapshot.tar.gz` (gzip via stdlib; optional zstd later), and
     `tree/` extracted if shared-FS local store. Publish via lock: extract into
     `sources/<digest>/tree.tmp` then rename `tree` (source tree paths don't contain
     absolute paths; safe to rename) and write marker. If archive preexists, skip.
   - Verify extraction safely: reject absolute/`..` members, special files, symlinks
     escaping root; use explicit file creation rather than trusting tarfile defaults.
1. Return `PreparedWorkspace(digest, root=<tree>, archive=<path>, source_map)`. All
   tasks in one build use this frozen snapshot. If source changes mid-build, it is not
   picked up until next build; document this and the test verifies queued jobs do not
   read live edits.

`source_map`: original `config["root"]` -> snapshot `tree` root. For tracebacks, worker
`capture_source_excerpts` receives/reads this map (via env var set by activation or
worker bootstrap) and maps `Path(frame.filename)` under original root to snapshot root
before reading lines; display can show original path with excerpt from snapshot.

Import paths: `Activation.extra_sys_path` includes snapshot roots for importable project
layout(s). Provider knows editable/workspace source roots from manifest/lock (e.g. uv
workspace member dirs, root `src` if present, pixi local editable packages); map each
relative root into snapshot. Do not rely on editable `.pth` inside env pointing back to
mutable source.

______________________________________________________________________

## 6. Providers

### 6.1 `uv` provider

Resolve/validate:

- flags from selection (verified against uv 0.14):
  - default: `uv sync --frozen --no-install-project` (project deps + default group)
  - workspace/local source exclusion: `--no-install-workspace --no-install-local` (or
    `--no-install-package` for selected exclusions); keep member/editable source paths
    for `extra_sys_path`;
  - groups: `--group g` adds; `--no-default-groups --group g` = base+group;
    `--only-group g` excludes project/defaults; never mix `--only-group` and `--group`;
  - extras: `--extra e`, `--all-extras`; all groups `--all-groups`; packages
    `--package`/`--all-packages` when workspace.
- lock drift: run `uv lock --check` in the source/project context (inspect behavior with
  `--offline` only if cache-free; otherwise allow network for check? check is
  metadata-only). If changed -> `PYTASK-ENV-110` unless `lock_drift = "warn"`.
- target preflight: before building, run
  `uv sync --frozen --dry-run --python <ver> --python-platform <triple>` if target
  differs from prepare host or to surface missing wheels; map target triple
  (linux/x86_64 etc., glibc constraints via `required-environments`/uv error). Do not
  accidentally install foreign wheels into a real env.
- interpreter: resolve configured Python path/version on prepare host; record actual
  path/version in metadata. If target compute lacks that absolute path, activation error
  (future: managed interpreter/bundle).

Prepare (`runner` executes with structured argv, no shell):

1. Ensure environment key dir; create `env_for_build` = `envs/<key>/env` (final path).
1. Set env: `UV_PROJECT_ENVIRONMENT=<final env>`, `UV_CACHE_DIR=<store>/cache/uv` (or
   user configured cache; don't put shared user credentials there), `UV_NO_PROGRESS=1`,
   `UV_PYTHON_DOWNLOADS=never`/configured, `--python <target python>`. Use `cwd` =
   prepared source snapshot root or a minimal copy of manifest/lock + workspace member
   manifests; prefer snapshot root so manifest matches snapshot and no live edits leak.
   Never write `uv.lock` (`--frozen`); keep cache isolated.
1. Run `uv sync --frozen ...` with log redirection (strip credentials from argv/env in
   logs; don't put secrets in command line).
1. Harness overlay: install exact `pytask`, `pytask-parallel`, `cloudpickle` (and
   `distributed` for Dask worker routes) required by the submitting coordinator.
   Options:
   - Preferred simple: `uv pip install --python <env python> <exact requirements>` after
     sync into the same env; resolve with `--no-deps` only if dependency closure is
     already verified in env; otherwise normal resolution and include harness
     requirement pins in env key. Detect conflicts and raise actionable error telling
     user to add compatible versions to lockfile (or set harness policy).
   - Alternative if env purity matters: install harness into a separate keyed
     `harness/<harness-key>` dir and prepend its path to `PYTHONPATH` via activation; or
     run a tiny harness env with prepared env site-packages on path. Decide during first
     PR spike; same env is simplest and matches existing docs expectation that
     pytask/pytask-parallel are installed in worker env.
1. Write metadata (key inputs, uv version, env root, python path/version, activation
   `VIRTUAL_ENV` + `PATH` = env bin + existing PATH, `extra_sys_path` mapped to source
   snapshot roots, `source_map`). Verify env python exists and import check if desired;
   write `complete` last.

Do not use `uv run` on compute; activation is direct env python + env vars.

### 6.2 `pixi` provider

Resolve/validate:

- Parse `pixi.lock` (platforms, environments, package URLs/hashes/virtual packages) and
  manifest. Select `pixi_environment`; error when multiple envs and none chosen.
- Drift: `pixi lock --check` (offline works if up to date); `--frozen` ignores changes.
- Validate target platform appears in manifest/lock; missing -> actionable error
  (`unsupported-platform` + `pixi workspace platform add` hint).

Prepare:

- Create `envs/<key>/project/` containing manifest/lock copies (and empty/stub local
  path package dirs if pixi requires them; verify `--skip` behavior). Run
  `pixi install --frozen -e <env> [--skip <local-path-package> ...]` in this project dir
  with `PIXI_HOME`/`PIXI_CACHE_DIR` configured. Env materializes at
  `envs/<key>/project/.pixi/envs/<env>` — final path stable, no move.
- Exclude all local editable/PyPI path packages from install and put their roots in
  `extra_sys_path`; copy source via snapshot.
- Capture activation during prepare:
  `pixi shell-hook --json --frozen --offline -e <env>` in the project context; parse env
  output; remove caller-specific PATH; store env delta with env bin paths + static vars
  (`CONDA_PREFIX`, `PIXI_*`, activation env/scripts effects). Sanitize dynamic
  variables; activation later merges with target PATH. Never run `pixi` on compute.
- Harness overlay: same policy as uv; may need uv/pip on prepare host for additional
  packages if pixi's environment supports `python -m pip`/uv pip; include harness pins
  in key and metadata; if unable, clear error with remediation (add pytask to pixi
  manifest).

### 6.3 `existing` provider

- No preparation; `activate` returns no argv/env overrides (or uses configured
  `remote_python` from executor for Dask SSH), and `WorkspaceSpec.sync` controls whether
  source snapshot is still transferred. Used when no lockfile, explicit opt-out, or
  Coiled.
- Log once: "No uv.lock/pixi.lock found; using the existing remote environment."

### 6.4 `image` provider (later phase, protocol-ready now)

- `uri` pinned digest or local `.sif`; resolve/pull during prepare on prepare host into
  store (`apptainer pull` with per-user local cache dir; never shared
  `APPTAINER_CACHEDIR`); verify digest/SIF exists; activation prefix
  `apptainer exec --cleanenv ... --bind <source_root>:<source_root> <sif>`. Require
  runtime detection; actionable errors.
- Prebuilt image contains project dependencies + harness; harness validation in image.
  Building images from lockfile is later optional; user-supplied prebuilt images first.

______________________________________________________________________

## 7. Integration into execution lifecycle

### 7.1 Sequence on first submit

```
Task routed to executor E (config has environment="project")
  → ExecutionLoop calls E.capacity(): cheap, no env/source work
  → first E.submit(task)
     → OrchestratedBackend creates one asyncio task for worker_backend.initialize() in thread
     → E.backend.initialize():
         1. target probe (cached in process)
         2. EnvironmentManager.ensure(spec, target):
              lock key → marker hit? load activation/verify → return
              miss → validate → provider.prepare at final path → publish marker
         3. WorkspaceManager.ensure(workspace_spec):
              snapshot working tree if not already this build; publish sources/<digest>
         4. build Activation (env launch + source paths + source map)
         5. inner backend init (Slurm monitor/dir; Dask SSH cluster start using activation)
     → meanwhile staging thread stages task input (payload) with existing Transport
     → await same initialization future; then inner submit using Activation
  → concurrent tasks await the same initialization future (single-flight)
  → failure: cached ProvisioningError; all waiting tasks fail with same infra error;
     plugin stops build; temp env removed, log retained; next build retries
  → shutdown: wait for initialization (as today), clean temp resources; keep complete
     store cache intact
```

Convention: if environment preparation cannot produce a usable activation, no worker
starts. If source snapshot fails, same.

### 7.2 Slurm backend changes

`create_slurm_executor`:

- accept `environment: str | None = None` and `workspace` config from config; resolve
  named environment from `config["_environments"]` (do not prepare).
- Construct `SlurmBackend(..., environment_request=..., workspace_request=...)`.
- Move `check_previous_jobs`? It remains current behavior or can be deferred to
  `initialize` to keep factory cheap (`test_named` lazy expectations); unrelated to env
  but avoid new eager work.

`SlurmBackend.initialize()`:

1. Resolve target (probe or config override).
1. `prepared = manager.ensure(...)`, `workspace = workspace_manager.ensure(...)`.
1. Compute `self.activation = build_activation(prepared, workspace)`.
1. `self.directory.mkdir(...)`, `self.monitor.initialize()` as before.

`SlurmBackend.submit()`:

- Build Slurm environment: start from `os.environ` filtered by `export` as now; overlay
  `activation.environment` (PATH prefix, VIRTUAL_ENV/CONDA_PREFIX, PYTHONPATH, etc.);
  set `PYTASK_SLURM_WORKER=1`, `SLURM_CPUS_PER_TASK`; do not leak secrets (existing
  warning remains). Ensure `PATH` env Python is used by job script.
- Command:
  `activation.command([*launcher?, "-m", "pytask_parallel.slurm_worker", str(directory)])`
  plumbed as argv; use `shlex.join`. Decide `launcher` composition: user launcher wraps
  activation command (e.g. site module loader) or activation wraps launcher; document
  and test with a fake launcher. For image activation, `launcher` may conflict; reject
  ambiguous combination with clear message.
- Working directory: set to `workspace.root` (immutable snapshot) **or** keep project
  root for shared task paths? Resolve explicitly:
  - task source/relative project files/helpers should resolve inside snapshot; set job
    `working_directory` to snapshot tree;
  - declared task inputs/products remain absolute original paths on shared FS (current
    Slurm direct mode) or transport paths; test relative declared paths behavior. If a
    task expects undeclared relative data files, document that snapshot excludes
    large/data unless `[workspace].include`; keep an option `workspace.cwd = "project"`?
    Make decision in tests with existing test tasks (`Path("data")` etc.): task input
    Path nodes passed as absolute/staged; if not, resolve them against original root
    during serialization so cwd can be snapshot.
- Serialization/bootstrap:
  - `slurm_worker.py` currently overwrites `sys.path` with coordinator `sys.path`.
    Replace with explicit `activation.extra_sys_path + env site-packages`, not
    coordinator paths. Payload should carry `activation` data or worker script read from
    input file.
  - Remove `cloudpickle.dump(list(sys.path))` from coordinator; instead dump
    activation/source map (or pass via env). Worker sets `PYTHONPATH`/`sys.path`, cwd,
    source map for tracebacks, then unpickles task and runs; ensure `pytask` and
    `pytask_parallel` importable from prepared env.
  - `SlurmBackend` currently bypasses `OrchestratedBackend` transport
    (`transport=None`); keep that for shared-FS mode; source snapshot + env store live
    on shared FS. If workspace/store not shared, require image/bundle mode later or
    error.
- Slurm job grouping/arrays: environment activation must be identical per array element;
  include env key/source digest in array grouping key if tasks could use different
  envs/workspaces (currently per-executor env so same; still safeguard).

### 7.3 Dask SSHCluster (#245) changes

Coordinate with #245: #245 starts with preinstalled remote Python. Once it exposes named
SSH executor config (`hosts`, `remote_python`, `connect_options`, cleanup), integrate:

- Executor config adds `environment`; default `auto`.
- `SSHBackend.initialize()` before constructing `SSHCluster`:
  - Probe target platform on login/first host via SSH runner (or explicit target).

  - If all hosts share filesystem with store/project, prepare once and use activation
    path; if hosts are independent, prepare per host (same key, per-host store path)
    using remote runner with `uv`/`pixi` available; upload source snapshot tar per host
    and extract to `sources/<digest>/tree` under host lock.

  - Use `Activation` to set `remote_python` to prepared env Python (or wrapper script in
    store) and pass worker environment/source paths through the SSHCluster/Nanny launch
    command support provided by #245. If SSHCluster only accepts `remote_python` string,
    materialize a small executable wrapper script during prepare/activate:

    ```sh
    # <store>/envs/<key>/python-wrapper (created at prepare, chmod 0755)
    #!/bin/sh
    export PATH="<env bin>:$PATH" VIRTUAL_ENV="<env>" ...
    export PYTHONPATH="<source paths>${PYTHONPATH:+:$PYTHONPATH}"
    exec "<env>/bin/python" "$@"
    ```

    (Prefer explicit env injection if #245 exposes it; wrapper is fallback; avoid shell
    interpolation of untrusted strings—quote static paths or write Python launcher.)

  - Ensure Dask worker runtime (`distributed`, `dask`, `cloudpickle`, `pytask`,
    `pytask-parallel`) is in prepared env harness keyed/pinned; version match with
    scheduler; actionable conflict error if lock pins incompatible version.

  - Task code/imports: workers get snapshot source roots on `sys.path`/PYTHONPATH before
    unpickling `_distributed_argument`; source map for tracebacks; task inputs/products
    stay on named `Transport` (`inline` default or `shared`).
- Non-shared SSH hosts with no remote `uv`/`pixi`: MVP error with remediation ("install
  uv/pixi on host or use an image/prebuilt environment"); bundle/SIF upload later
  handles no-tool hosts.

### 7.4 Coiled / local pools

- Coiled: environment layer disabled by default; all existing `**options` forwarded
  untouched. If user sets `environment` on Coiled, reject with message that Coiled
  provisions its own environment (`software=`, `container=`, etc. pass-through).
- Local threads/processes/loky: no environment provisioning; continue using coordinator
  interpreter. Do not auto-detect lockfiles for local routes.

______________________________________________________________________

## 8. CLI, progress, diagnostics

Add a `pytask env` click group in `pytask_extend_command_line_interface` (or
`pytask build --env-plan` first). Maintenance commands load config the same way build
does (without collecting/executing tasks if possible; otherwise use a lightweight helper
reading `pyproject.toml` + config table).

```console
pytask env plan [--json]        # show detected provider, selection, key, target, store
pytask env prepare <name>       # prepare eagerly (CI warming / pre-deploy)
pytask env list                 # list cached envs/sources with sizes, keys, dates
pytask env verify <key>         # cheap/deep verify interpreter + marker + manifest
pytask env gc [--older-than ...] [--max-size ...] [--dry-run]
```

Build progress:

- On cache miss log once per key:
  `Preparing environment <short-key> (uv, linux-x86_64, python 3.12) -> <path>; log: <store>/envs/<key>/prepare.log`.
- Stream or tail provider output at verbose level; keep full log file. On failure,
  include exit code, last lines, log path, and next command in error report.
- `pytask env plan` helps users see ambiguity/drift before running.
- Retain prepare logs on failure; on success maybe keep metadata + small log (cap size).

______________________________________________________________________

## 9. Testing strategy

### 9.1 Unit tests (fast, no network)

- `test_environment_detection.py`: uv/pixi manifest+lock parsing; both lockfiles ->
  error; no lock -> existing; pixi multiple envs -> error listing names; uv group/ extra
  selection maps to exact flags; drift check failure; target triple mapping; secrets
  redacted from key inputs.
- `test_environment_key.py`: changing lock/selection/platform/python/provider/harness
  changes key; changing source/cache path/timeout/credentials does not.
- `test_workspace.py`: tracked/staged/unstaged/untracked; ignore rules; defaults;
  `.pytaskignore`; symlink escape rejected; exec bit; CRLF preserved; mid-snapshot
  change; size limit; deterministic manifest/archive; safe extraction rejects malicious
  tar; source_map path remap.
- `test_store.py`: lock contention across threads/processes; marker-last publish;
  partial/incomplete env cleaned; corrupt metadata error; permissions; GC.
- `test_activation.py`: uv/pixi activation command/env reconstruction; `existing` no-op;
  env path missing -> PYTASK-ENV-140; no `uv`/`pixi` invocation during activation.

### 9.2 Fake target / fake provider tests (CI deterministic)

- Implement fake `Provider` that records prepare calls and writes dummy env dir/marker;
  fake `TargetProbe`; fake `CommandRunner` with controllable failure/timeout/cancel.
- Test lifecycle through real `OrchestratedBackend` or minimal executor:
  - skipped task never calls prepare/workspace snapshot;
  - first submit calls once; N concurrent submits share one future;
  - failure propagates to all waiters without repeated prepare; build stops once;
  - cancellation during prepare aborts subprocess (fake runner signal) and leaves no
    marker;
  - shutdown without submit clean; shutdown during prepare waits/cancels per contract;
  - cache hit across two builds does not call provider prepare.
- Existing `test_named.py` lazy guarantee test extended to environment.

### 9.3 Optional integration tests (skip if tools absent)

- Mark with skips for `uv`, `pixi`, Linux/shared FS maybe; use tiny projects with no
  network where possible (generated local wheel house? uv can install local project with
  no deps; test source-only reuse; test lock drift; test target mismatch with a fake
  platform-only package or Windows-only marker).
- Real `uv sync --frozen` on a local-path dummy package/no external deps to verify env
  creation; real `pixi install --frozen` if pixi available; mock `apptainer`.
- Slurm integration remains local/mocked (no real cluster in CI): fake runner produces
  expected job script/environment and verify activation command; inspect `SlurmBackend`
  submission arguments without PySlurm or with stubbed monitor as existing tests do.
- Dask SSHCluster tests use #245's test harness/fake SSH target; verify `remote_python`
  and env/source paths.

### 9.4 Test matrix from issue #246

| Scenario                    | Assertion                                                                                                          |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Reuse across builds         | second build cache hit, no provider prepare, activation works                                                      |
| Source-only change          | new `sources/<digest>`, same env key/cache; worker imports changed helper                                          |
| Dirty/untracked source      | snapshot includes them; uncommitted edits visible on isolated worker                                               |
| Dependency change           | lock changes -> new env key; old env still cached                                                                  |
| Incompatible platform       | fails before prepare with target/platform + package error; no partial env                                          |
| Missing lockfile            | existing env path used; no provisioning; info logged                                                               |
| Ambiguous provider/pixi env | configuration error listing options                                                                                |
| Lock drift                  | default error with relock hint; explicit warn prepares frozen                                                      |
| Offline compute             | activation works with fake runner denying any command execution/network; env missing -> clear error, no empty venv |
| Concurrent builds           | same key lock; one builds, other waits/reuses marker                                                               |
| Failure cleanup             | failed build removes partial env; log retained; next build retries                                                 |

Run targeted commands per repo conventions:
`uv run --group test pytest tests/... -k ...`, then `just lint` / `just typing` /
`just test`.

______________________________________________________________________

## 10. Delivery slices (PR sequence)

### Slice 1 — protocols, detection, store, workspace (no backend wiring)

- Add `environments/` types, errors, config parsing, detection for uv/pixi, key
  computation, `LocalDirectoryStore`, workspace snapshot/extract/verify + tests.
- No behavior change for builds; `pytask env plan` read-only CLI optional.
- This defines contracts and can be reviewed independently of executor branches.

### Slice 2 — uv and pixi providers with shared-FS prepare

- Implement runners (local/SSH), uv/pixi provider commands, harness overlay decision,
  activation metadata, validation/drift/target preflight; fake + optional real
  integration tests.
- `EnvironmentManager` single-flight in-process and cross-process store lock.

### Slice 3 — wire into Slurm backend

- `SlurmBackend` lazy `initialize()` prepares env + workspace; job command/env/cwd and
  `slurm_worker.py` use `Activation`; source path remap for tracebacks; error stop
  behavior; tests with fake runner/PySlurm.

### Slice 4 — wire into Dask SSHCluster when #245 lands

- Extend #245 backend with environment option; target probe via SSH; shared/per-host
  preparation; wrapper/remote_python and worker env; harness `distributed` pins; tests
  with #245 fake SSH harness.

### Slice 5 — UX, CLI, image provider

- `pytask env plan/prepare/list/verify/gc`, progress/log polish, docs (HPC offline
  guide, config reference), prebuilt Apptainer image provider + mounts, batch prepare
  (`prepare = "batch"` uses existing Slurm backend machinery to run prepare command).

### Later

- Relocatable bundle/SIF build from lockfile, node-local extraction, object-store
  artifact transfer, per-file incremental sync, env key in task provenance/freshness,
  cross-OS path serialization (#102), shared read-only signed caches.

______________________________________________________________________

## 11. Decisions to settle during implementation

1. **Harness package strategy** (same env vs separate overlay): test conflict cases with
   project lock pinning pytask/distributed; decide before Slice 2.
1. **Slurm prepare host default**: coordinator/submission host vs explicit login/batch;
   MVP default local probe + explicit override, batch prepare in Slice 5.
1. **Store default**: `<project>/.pytask/store` (shared FS natural for Slurm) vs
   `$SCRATCH/.pytask-store` vs user cache; choose safe default and require explicit for
   SSH/remote hosts.
1. **Workspace sync with `existing` env**: default snapshot vs preserve old shared-FS
   live behavior; recommended snapshot for managed envs, configurable for existing.
1. **Slurm cwd semantics**: snapshot tree vs original project root for relative
   undeclared data files; tests will pin behavior; declared inputs must remain with
   transport/shared absolute paths.
1. **Environment key in task freshness**: whether env key/source digest should
   invalidate skipped task results in `pytask.lock`; decouple first, add later via
   config.
1. **Image build vs prebuilt images**: first support pinned prebuilt URI/SIF only;
   building from lockfile later.
