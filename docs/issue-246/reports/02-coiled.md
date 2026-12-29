# Coiled / Dask cloud environment provisioning: deep dive for pytask-parallel #246

Date: 2026-12-28 Scope: Coiled (`coiled` Python client 1.135.7, released 2026-11-25),
official docs/blog, and closely related Dask mechanisms. No cloud operations were run;
findings are from official docs, published posts, and reading the installed `coiled`
package source (installed into a scratch venv under
`C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\coiled`).

Evidence labels used below:

- **Observed**: directly stated in official docs or visible in `coiled` 1.135.7 source.
- **Inferred**: deduced from source/docs but backend behavior is closed-source and could
  not be directly verified.
- **Proposed**: recommendation for pytask-parallel, not a Coiled behavior.

______________________________________________________________________

## 1. Executive summary

Coiled's core insight is that **environment provisioning is a separate concern from
cluster/executor provisioning**: the client derives a declarative software
specification, Coiled's backend builds an immutable environment artifact on dedicated
builder infrastructure, stores it, and workers later download/extract it. The cluster
only references an environment ID/name. This is exactly the prepare/activate split that
remote executors need, and it is the most reusable idea in Coiled for pytask-parallel.

However, Coiled's *environment detection* is deliberately magical and cloud-centric:

- It scans the entire local Python environment (conda metadata + importlib.metadata/PEP
  610 + sys.path `.py` files), approximates versions on the server, builds local wheels
  for editable/local packages, uploads them to cloud storage, and lets a closed-source
  service solve/build the remote env.
- It is not lockfile-first in practice: package sync only automatically detects
  `uv.lock` (as of 1.135.7; via upward search); `pixi.lock` groups/environments and
  `conda-lock` are not detected/selected by the client. Manual environments accept
  `conda`/`pip` specs and containers, and an internal API supports `uv.lock`,
  `pylock.toml`, `conda-lock.yml`, but there is no group/extras-aware UX or ambiguity
  prompt.
- It depends on Coiled control plane + object storage/registry access from workers;
  there is no user-facing offline prepare-then-activate workflow. Workers must reach
  S3/registry (or artifact storage) and environment builds happen in Coiled's cloud, not
  on a Slurm login node.
- Code transport is split across mechanisms: local `.py` files/editable packages are
  snapshotted into wheels for package sync; `coiled run` uploads command-referenced
  files, `--sync` uses live Mutagen SSH sync; `coiled batch run` uses implicit file
  discovery or cloud filestore upload/download. It is not a coherent "git snapshot
  including uncommitted changes" abstraction.
- Caching/reuse exists (`package-sync-*` aliases, spec-MD5 dedup, 24h performance cache
  per docs, upload MD5 dedup), but is largely opaque and tied to Coiled's
  account/workspace/region.

**For pytask-parallel**: implement the prepare/activate split, immutable
content-addressed environment cache, explicit environment resolution policy
(lockfile-first, ask when ambiguous, fallback with warning), per-build code snapshot
with uncommitted changes, and worker-side offline activation. Do **not** copy Coiled's
full-environment scanning as the primary path, its black-box build/cache, its 24h opaque
cache semantics, its split code-sync mechanisms, or its dependency on cloud
bucket/registry access at worker runtime.

______________________________________________________________________

## 2. Coiled architecture: where environments fit

Coiled (Observed, docs/blog) uses:

- A centralized **Coiled control plane** (SaaS) that brokers cloud resources in the
  user's AWS/GCP/Azure account.
- **Raw cloud VMs** rather than Kubernetes, using EC2 fleets / GCP instances. From "Why
  Coiled?" and "Coiled Cloud Architecture" (2022-01-01): raw EC2/S3, assembled in a
  minute, torn down immediately.
- A **platform build service** for software environments. Package sync docs: "The
  package metadata is then used to create an equivalent environment suitable for the
  remote machine. Our cluster of high end machines then creates an artifact that your
  remote machine downloads and installs." (Observed,
  `docs.coiled.io/user_guide/software/sync.html`).
- **Object storage / registries**: local/compiled wheels uploaded to a private
  Coiled-owned S3 bucket (or user S3 bucket by arrangement); package artifacts/builds
  stored per region; custom containers pulled from Docker Hub/ECR/GAR/other private
  registries (as of Jan 2025 cloud notes).
- **Workers** that download/extract the software environment artifact and then start
  Dask worker processes. Coiled's cluster progress model has a distinct worker state
  `downloading` between `instance_running` and `ready` (`coiled/v2/states.py`
  `CombinedProcessStateEnum.downloading`), and the rich widget displays a
  "downloading/extracting" phase. This is observed evidence of prepare (build +
  artifact) vs activate (worker download/extract/start), though not exposed as user
  commands.
- **Auth/credentials**: data access credentials are forwarded from the client to the
  cluster after Coiled's control plane steps out; package-build credentials (private
  pip/conda indexes) are discovered client-side and used by the build service. Cloud IAM
  needs EC2/CloudWatch/ECR-style permissions; no data-store credentials given to Coiled.
  (Observed, `coiled.io/security` and docs.)

Key architectural lesson: **the control plane owns orchestration and build; worker nodes
own only artifact download/extraction/activation**. That separation is why Coiled can
keep clusters fast and make package sync "just work" for many users. The cost is that
environment builds are closed-source, remote, and network-dependent.

______________________________________________________________________

## 3. Coiled software environment forms and UX

### 3.1 `software=` / `container=` / default package sync

From `coiled/v2/cluster.py`, `coiled/v2/cluster.py` class docs, docs
`software/index.html`, `software/manual.html`, `software/docker.html`,
`clusters/software.html` (Observed):

| User call                                                                              | Meaning                                                                                                                                                                 | Precedence/validation                                                                                                                                                                                                                                                                                                             |
| -------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `coiled.Cluster(...)` with none of `software`, `container`, `package_sync`             | **Package sync is the default**                                                                                                                                         | `self.package_sync = True` when no explicit env is given                                                                                                                                                                                                                                                                          |
| `coiled.Cluster(software="my-env")`                                                    | Use existing named Coiled software environment. `<workspace>/<name>` or bare name resolved in default workspace. Reuse across clusters/users/workspaces (if permitted). | Disables package sync; cannot combine with `container`; name must be lowercase identifier-like (regex guidance warns if it looks like a container URL)                                                                                                                                                                            |
| `coiled.Cluster(container="image:tag")`                                                | Use a prebuilt container image as the software environment                                                                                                              | Creates an **ad-hoc named software environment** from `image_and_tag + arch + uuid5(NAMESPACE_DNS, image)` and then references it. Cannot combine with `software` or `package_sync`. Container must include `dask` and `distributed` for Dask clusters; `use_entrypoint` / `ignore_container_entrypoint` toggles image ENTRYPOINT |
| `coiled.Cluster(package_sync=...)`                                                     | Deprecated; package sync is always on when no container/software. Lists or `package_sync_only` limit packages.                                                          | Raises FutureWarning; cannot combine with explicit env                                                                                                                                                                                                                                                                            |
| `@coiled.function(software=..., container=..., package_sync_ignore=...)`               | Same env choices per function; cluster lazily created on first access/call                                                                                              | `extra_kwargs` can pass additional Cluster kwargs; software cannot be combined with package sync/container                                                                                                                                                                                                                        |
| `coiled run --software ... --container ...`                                            | Same choices for CLI job VM                                                                                                                                             | If neither, package sync                                                                                                                                                                                                                                                                                                          |
| `coiled batch run --software ... --container ...`                                      | Same choices for batch tasks                                                                                                                                            | Custom container need not have Dask; `--dask-container` controls minimal scheduler container; `!` suffix or `--ignore-container-entrypoint` ignores entrypoint                                                                                                                                                                    |
| `coiled.create_software_environment(name=..., conda=..., pip=..., container=..., ...)` | Explicitly create/update a named environment                                                                                                                            | See §3.2                                                                                                                                                                                                                                                                                                                          |
| `coiled.create_package_sync_software_env(...)`                                         | Explicitly pre-create a package-sync environment from current local env (`scan_and_create`)                                                                             | Useful for prebuilding without creating a cluster                                                                                                                                                                                                                                                                                 |

Observed env-related kwargs on `Cluster`/`function`/CLI:

- `package_sync_strict`, `package_sync_ignore`, `package_sync_only`,
  `package_sync_conda_extras`, `package_sync_fail_on` (`"critical-only"`,
  `"warning-or-higher"`, `"any"`), `package_sync_use_uv_installer` (default true).
- `gpu_enabled` / GPU cluster flag, `arm`/`architecture`, `region_name`.
- `environment` vars (`environ`) are separate from software env; private vars via
  `send_private_envs` after cluster is up.
- Dask config can globally set `coiled.software`, `coiled.container`,
  `coiled.package_sync.use_lockfile.uv`, `coiled.package_sync.always_upload`,
  `coiled.wheel-creation-timeout`, etc.

### 3.2 Manual software environments (`create_software_environment`)

Observed from `coiled/core.py` (`Cloud._create_software_environment`,
`_create_software_environment_v2`, `_create_senv_package`, `_tail_software_build_logs`),
`coiled/software.py` (`parse_conda`, `parse_pip`, `create_env_spec`), and docs:

Accepted inputs:

- `conda`: list of specs, dict `{channels, dependencies}`, or path to `environment.yml`.
  `environment.yml` must contain `channels` (KeyError if absent in `parse_env_yaml`) and
  `dependencies`; default channel `https://conda.anaconda.org/conda-forge`. Dependencies
  may include nested `{"pip": [...]}`; those are extracted to `raw_pip`. Supports
  channel-qualified specs `channel::pkg`.
- `pip`: list of requirement strings or path to requirements file (parsed with
  `pip-requirements-parser`, nested `-r` included). Editable and local-path requirements
  are warned and ignored; VCS URLs are passed through to the backend in `raw_pip`. If no
  conda Python is specified, backend adds `python==<current Python version>` and
  conda-forge + anaconda main channels; if any pip packages are present without a conda
  `pip`, adds conda `pip`.
- `container`: Docker image reference. Cannot combine with `pip`/`conda`; cannot combine
  with `include_local_code` (raises `TypeError`). Min requirements for clusters: `dask`,
  `distributed`. Verification recipe in docs:
  `docker run --rm <image> python -m distributed.cli.dask_spec --spec '{"cls":"dask.distributed.Scheduler", "opts":{}}'`
  (and with `--entrypoint ""` if entrypoint needs bypass; set `use_entrypoint=False`).
- `include_local_code=True`: scan local env and build wheels for editable/local packages
  and local `.py` files, upload as package files into the explicit env spec.
  `ignore_local_packages` excludes local packages by name. This is how a manual env can
  include local source code.
- Internal-only `lockfile_path`: accepted filenames ending in `uv.lock`, `pylock.toml`,
  `conda-lock.yml`; warns otherwise. Cannot combine with `pip`/`conda`. **Not exposed on
  public `coiled.create_software_environment()` signature or `coiled env create` CLI**
  (Observed in 1.135.7; method overload omits it).
- `force_rebuild`: docs state repeated calls with same inputs are a no-op; changed
  inputs rebuild; `force_rebuild=True` skips existing-build checks.
- `wait_build=True` default: tails server build logs one second poll, prints "--- Logs
  from remote build follow ---", final error raises
  `BuildError("The software environment failed to build")`, logs may be truncated with
  URL to full build logs.
- `region_name` controls where the environment artifact is stored (default us-east-1 AWS
  / us-east1 GCP); `architecture`/`arm` controls build arch; `gpu_enabled` sets CUDA
  virtual package for conda; `use_uv_installer` toggles uv for PyPI package
  installation.
- `list_software_environments(account/workspace)`,
  `delete_software_environment(name=...)`, `coiled env list/inspect/delete`,
  `coiled inspect("coiled/default")`; curated public environments live in
  `github.com/coiled/software-environments` and are auto-built via GitHub Actions
  (README).
- Private repos: docs recommend literal placeholder `GIT_TOKEN` in pip URL
  (`git+https://GIT_TOKEN@github.com/...`); Coiled substitutes the user's personal
  access token from their Coiled profile when building. Private custom PyPI index URLs
  are discovered from env vars/config/local netrc/keyring; private conda channels via
  `conda auth login`, `mamba auth login`, `.netrc`, `NETRC`, configurable cred sources
  (`netrc`, `keyring`, `conda`, `mamba`, `rattler`). (Observed docs +
  `software_utils.py`.)

Client-side spec hash:

- `_create_software_environment_v2` sends `md5 = md5(json.dumps(senv, sort_keys=True))`
  with the payload (`name`, `container`, `force_rebuild`, `use_entrypoint`,
  `gpu_enabled`, `architecture`, `region_name`, `enable_experimental_installer`,
  `lockfile_*`, `packages`, `raw_conda`, `raw_pip`). The backend uses this for
  idempotency/dedup. (Observed client; backend dedup behavior inferred from docs no-op
  statement.)
- Uploaded local wheels: `_create_senv_package` asks the server whether to upload given
  file name + MD5 (md5 of file and base64 md5 "wheel_md5"); if `should_upload` is false,
  upload is skipped (`coiled.package_sync.always_upload` overrides). Upload goes to a
  pre-signed object-store URL with HTTP/2 and chunked streaming for >2GB files.
  (Observed.)

### 3.3 Package sync (default) mechanics

Observed from `coiled/capture_environment.py`, `scan.py`, `software_utils.py`,
`v2/core.py`, `scan.py`, docs `software/sync.html`, `package-sync-advanced.html`,
`package_sync_limitations.html`, `package_sync_compatibility.html`,
`package_sync_production.html`, blog "Just in time Python environments" (2023-02-23) and
"How many PEPs does it take to install a package?" (2023-01-17):

Lifecycle at cluster creation (`Cluster._start` -> `_package_sync_scan_and_create` ->
`scan_and_create`):

1. Get package priority/severity levels from Coiled server (`_fetch_package_levels`),
   e.g., `CRITICAL`, `STRICT_MATCH`, `WARN`, `LOOSE`, `IGNORE`, `MATCH_MINOR`,
   `IGNORE_UNLESS_REQUESTED` (`types.PackageLevelEnum`). Critical packages include
   `dask`, `distributed`, `tornado`, `cloudpickle`, `msgpack` (docs also mentions
   Python; `_check_halting_issues` uses server list).
1. Apply `package_sync_ignore` (exact names, both conda/pip) and
   `package_sync_conda_extras` (forces at least LOOSE if ignored), `package_sync_only`
   (always adds critical packages: cloudpickle, dask, distributed, msgpack-python,
   msgpack, python, tornado).
1. Scan local environment:
   - conda: reads `sys.prefix/conda-meta/*.json`; converts conda names to PyPI names
     where mapped; extracts channel URL (with auth injected), subdir, requested flag.
   - pip/Python: discovers distributions across `sys.path` (expanding `.pth` and
     `.egg-link`), reads `INSTALLER`; conda-installed placeholders are reconciled
     against importable pip distributions; PEP 610 `direct_url.json` handles VCS (pins
     commit if available), archive URL, local directory (editable flag); `egg-link`;
     `.egg-info`.
   - local code: directories on `sys.path` outside prefix/base prefix/site-packages
     containing importable `.py` files become pseudo-packages named
     `coiled_local_<sanitized_dirname>` (version `0.0.0`) unless a pip package already
     points at the same git remote; heuristic `recurse_importable_python_files` prunes
     non-identifier dirs, very deep Python-less dirs, and platform-specific home dirs.
     This is how "`.py` files in your working directory" get synced.
   - compares duplicate dist-info directories using RECORD hashes to pick what is
     actually importable.
1. Runs `pip check` locally; collects dependency-conflict strings and sends them to
   server.
1. Reads local lockfile if any: `get_lockfile()` searches **upward up to 10 directory
   levels** for `uv.lock` (controlled by `coiled.package_sync.use_lockfile.uv`, default
   true). No `pixi.lock` or `conda-lock.yml` detection in package sync; no local parsing
   for groups/extras/environments. Lockfile name/content is sent to server in both
   `/approximate-packages` and environment create payload. (Observed; backend lockfile
   behavior is opaque, changelog 1.130.0, release date 2025-12-15, says package sync
   "detects uv.lock files and uses the environment specified there to create an
   environment on the VMs".)
1. Gathers pip index URLs from env vars (`PIP_INDEX_URL`, `PIP_PYPI_URL`,
   `PIP_EXTRA_INDEX_URL`, `UV_INDEX_URL`, `UV_EXTRA_INDEX_URL`), `pyproject.toml`
   (`[tool.poetry.source]`, `[tool.uv.pip]`, `[tool.pixi.pypi-options]`),
   `uv.toml [pip]`, `pixi.toml [pypi-options]`, pip config; injects netrc/keyring auth
   where found; filters localhost/`.local`; conda auth via
   netrc/keyring/conda/mamba/rattler configs.
1. Sends approximation request to Coiled
   `/api/v2/software-environment/approximate-packages`: every package with
   name/source/channel/Python version/requested/wheel_target/priority override,
   architecture, local platform metadata, index URLs, pip check errors, GPU flag,
   lockfile name/content. Server returns resolved package rows with `include`, `note`,
   `error`, `specifier`, `channel_url`.
1. Client builds wheels for local packages/code in parallel-ish with locking:
   - local files -> `create_wheel_from_src_dir`: copies importable `.py` files into a
     fake `name-version.dist-info` package and runs `python -m wheel pack`; validates
     wheel and computes MD5 over wheel file CRCs excluding `dist-info`.
   - editable/local dir packages -> `create_wheel`:
     `python -m pip wheel --no-deps --use-pep517 --no-cache-dir <src>`; validates wheel;
     1-minute default timeout configurable `coiled.wheel-creation-timeout`.
   - `.egg` conversion supported but deprecated.
   - wheel build errors are surfaced as package `error`/`note`, and `include=True` only
     if wheel built; wheel validation warns if source `.py` files missing from wheel.
1. Uploads local wheel bytes with MD5 dedup (pre-signed upload; server tells
   `should_upload`).
1. Calls create-environment v2 with
   `{packages, raw_pip: None, raw_conda: None, lockfile_name, lockfile_content}`,
   `gpu_enabled`, `architecture`, `region_name`, `use_uv_installer`. Gets
   `SoftwareEnvironmentAlias` (`id`, `name`, likely `package-sync-<hash>`; client checks
   prefix `package-sync-` to display "Synced local Python environment:
   <lockfile or venv name>"). The server builds the environment artifact.
1. Checks halting issues locally for critical packages (missing or `include=False` or
   error above `package_sync_fail_on`); raises a `RuntimeError` with actionable
   fresh-environment instructions if conflicts. Non-halting notes/errors are shown in
   rich progress widget or logged.
1. Cluster create request includes `senv_v2_id=package_sync_env_alias["id"]` and
   `software_environment=self.software_environment`. Backend references/attaches env;
   workers download/extract and start.
1. Package sync is known limitations (Observed docs): system packages from apt/brew are
   not synced; dependencies do not update on running clusters (must recreate cluster; or
   use Dask `PipInstall` worker plugin for live changes); unsolvable envs fail; packages
   missing PEP 517 build-time requirements fail. Best practices: fresh env, use conda
   for non-Python libs, don't mix conda channels, use conda-forge. Production:
   same-platform client gives exact package versions; cross-platform falls back to
   looser version matching except mandatory packages match exactly; launch production
   clusters from Linux for determinism. Compatibility tested:
   apt/conda/mamba/micromamba/poetry/venv/yum across Linux/macOS/Windows.
1. GPU package sync automatically translates CPU package metadata to GPU variants (e.g.,
   torch) when target cluster is GPU; GPU envs auto-include `pynvml`; conda CUDA version
   set (cloud notes Oct 2024 CUDA 12.4 instead of 12.1). Architecture separate (ARM/x86
   builds are distinct; x86/ARM mixed instance types rejected). Cross-platform
   dependency differences lead to server approximation "fuzzing".

Performance / cache facts:

- Docs: "If you don't change any packages locally, re-launching a cluster using the same
  environment is faster for the following 24 hours as we cache your environment."
  (Observed wording; underlying cache implementation/expiry semantics not documented.)
- Docs: internet connection speed is not important for package sync because cluster
  downloads packages directly from conda channels/PyPI; only local dependencies are
  uploaded from the client. (Observed; note this describes building from package specs,
  not the later direct artifact download from S3.)
- Blog "Just in time Python environments" (2023-02-23): Coiled 0.4 replaced Docker
  builds with mamba environments built on a large build machine, converted to
  **LZ4-compressed tarballs**, streamed into S3 in 16 MB chunks, then
  downloaded/extracted directly on cluster VMs. Mamba envs are non-relocatable, so
  Coiled **uses the same filesystem path on builder and workers** (they point out "Mamba
  environments are portable if you keep them in the same location on the filesystem, and
  we control the filesystem on our clusters"). Build paths allocate RAM disk for package
  cache, download concurrently, use uv on build servers (cloud notes Aug 2024: "we now
  use `uv` on our build servers" for pip-heavy package sync envs). Old Docker
  build/push/pull timings ~155s build + 126s push + 163s pull; new mamba+LZ4+stream path
  ~\<2 min total. This is a key design pattern: artifact format optimized for
  extraction, not a container image, and fixed mount/prefix path.
- Uploads are region-aware: changelog entry "Package sync will now upload software
  environments to the same region as the cluster, which can improve performance."
  `region_name` passed to env creation and package upload.

______________________________________________________________________

## 4. Code and local source transport

Coiled has several distinct mechanisms; understanding them matters because
pytask-parallel needs one coherent snapshot/transport model.

### 4.1 Package sync: local code as wheels (snapshot)

- Local editable installs (`pip install -e`) are detected from PEP 610
  `dir_info.editable` or egg-link; `wheel_target` is local dir; client builds wheels via
  `pip wheel` (no deps) and uploads them as part of env build. (Observed.)
- Importable `.py` files in working dir/sys.path become `coiled_local_<dirname>`
  pseudo-package wheel, version 0.0.0, built with `wheel pack`. This captures a
  **snapshot at cluster creation time**, including uncommitted local files that are
  importable. No git commit/diff metadata is used for local files; VCS packages
  installed from git use PEP 610 `direct_url.json` and pin the commit if recorded
  (`@commit`), with note that uv \<0.5.23 doesn't record commit_id and pip may need
  `--use-pep517` for metadata. (Observed.)
- `coiled.create_software_environment(..., include_local_code=True)` uses same
  wheel-building path for explicit environments. `ignore_local_packages` excludes named
  packages.
- Package sync **does not update already-running clusters**; new local code/packages
  require recreating cluster. (Observed docs.)
- Package sync cannot handle non-Python system libraries not in conda packages; docs
  recommend conda or Docker. (Observed.)

### 4.2 `coiled run` / CLI jobs

Observed from `coiled/cli/run.py`:

- Starts a cluster (by default scheduler-only: `n_workers=0`,
  `extra_worker_on_scheduler=True`) using `software=`/`container=`/package sync; then
  connects over SSH using key from control plane to run the command via `docker exec`
  (even for package sync: the VM runs a Dask/cloud-env container; for package sync
  entrypoint hack uses `micromamba run -p /opt/coiled/env`).
- Uploads implicit local files: scans command args for existing files (`python foo.py`,
  `echo data.txt` etc.), uploads each via SFTP to `/scratch/<relative-path>` preserving
  path relative to cwd, rewrites command args to `/scratch/...` paths. Also `--file/-f`
  accepts files/directories, recursively uploads, preserves relative paths (relative to
  cwd for files inside cwd, or relative to given root for dirs outside cwd); warns if
  \>1MB.
- `--sync` uses external **Mutagen** binary to continuously sync local working dir to
  `/scratch/synced` on the scheduler VM over SSH:
  - requires `mutagen` and `ssh`/`ssh-keygen` on local PATH;
  - default `--ignore-vcs` (ignores git/VCS dirs) unless `include_vcs` (not a CLI flag
    in run? code param default false); always ignores `.venv`; `--sync-ignore` adds
    paths; `--max-staging-file-size=1 GiB`; makes synced files mode 666/dirs 777;
    symlinks `/scratch/synced` into Docker container workdir
    (`docker exec tmp-dask-1 ln -s ...`).
  - Mutagen session is labeled `managed-by=coiled,cluster-id=<id>`, named `coiled-<id>`;
    `--sync` and `--file` mutually exclusive; `--sync` and `--detach` mutually
    exclusive; workdir becomes `/scratch/synced`; waits for flush and terminates sync
    after command for non-detach.
  - The docs/blog call this copying "files in current directory" and "edit on cluster
    still available locally"; it is live bidirectional sync, not a reproducible
    snapshot.
- No git checkout / clone behavior; no commit hash embed. Output text files generated
  remotely are not automatically downloaded (unless via sync or explicit file handling).
- `--env` etc. forwarded; `--container` can use non-Dask images for run (bash required);
  `ca-certificates` auto-install hack for uv containers.

### 4.3 `coiled batch run`

Observed from `coiled/cli/batch/run.py`, `coiled/batch.py`, docs:

- Submits compressed JSON job spec to `/api/v2/jobs/compressed` (limit 2.4 MiB
  compressed) then creates a cluster with `batch_job_ids`; user command runs inside a
  user container (or host with `--run-on-host`) and a Dask container on scheduler.
- **Implicit file upload**: scans command args for existing files; only auto-uploads
  `.py`/`.sh` unless other supported types
  (`UPLOAD_FILE_TYPES = .py,.sh,.yml,.yaml,.txt,.csv,.tsv,.json`) are under 32 kB;
  prints warning for too-large non-.py/.sh; recursively scans first-level script content
  for `python ...` / file path tokens and uploads referenced files.
  `--no-implicit-file-upload` disables recursive search. This is heuristic, not
  manifest-based.
- Explicit data/file transport: `--upload <path>` (file or dir), `--download <path>`,
  `--sync <local_dir>` (upload+download file store; equivalent to both with same dir),
  `--input-filestore`/`--output-filestore`, `--pipe-to-files`. Uses cloud filestore
  objects (creates default `<name>-input`/`<name>-output` filestores in
  workspace/region; initially AWS only; attachment paths `/scratch/batch/`; `--sync`
  with `--wait` downloads results after completion). Changelog says filestore upload
  skips unmodified files already present.
- No git ref clone; no live sync; files are copied into job cluster workdir
  `/scratch/batch`; env is package sync by default or explicit software/container.
- `--host-setup-script` runs on each VM before tasks; `--max-retries`, `--job-timeout`;
  `COILED_BATCH_*` env vars.

### 4.4 Dask-native context

- Dask SSHCluster: `remote_python` specifies path to Python executable on remote node
  (same path assumed on all hosts; issue #4063 notes path matching problem). Dask docs
  on software environments warn client and workers must use the same environment; Dask
  `PipInstall` worker plugin can live-install packages on running workers (used by
  Coiled docs as the escape hatch for updating dependencies without recreating
  clusters).
- `dask-jobqueue.SLURMCluster(python=...)` lets users specify the Python executable used
  to launch workers, so an environment at a fixed absolute path on a shared filesystem
  can be activated by pointing `python` at `<env>/bin/python` (and scheduler similarly),
  without `conda activate`/shell init. This is directly analogous to Coiled's fixed-path
  mamba env trick and is the most portable activation mechanism for pytask-parallel.

______________________________________________________________________

## 5. Lifecycle and laziness

| Trigger                                             | When env work happens                                                                                                                                | When cluster/worker starts                                                                                                           | Notes                                                                                                                                                                                  |
| --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `coiled.Cluster(...)`                               | Eager: during `Cluster` construction `_start()` determines env, runs `scan_and_create` / `create_software_environment`, then calls `_create_cluster` | Eager (cluster created in constructor; `wait_for_workers` defaults 0.3?)                                                             | `create_software_environment` waits for remote build logs by default before cluster create. `package_sync` env build request issued before cluster create; worker waits/downloads      |
| `coiled.create_software_environment`                | Explicit; builds/tails logs immediately (`wait_build=True`)                                                                                          | None                                                                                                                                 | Can prebuild named env independent of cluster; repeated same spec no-op                                                                                                                |
| `coiled.create_package_sync_software_env`           | Explicit package-sync env creation, no cluster                                                                                                       | None                                                                                                                                 | Useful prewarm hook                                                                                                                                                                    |
| `@coiled.function`                                  | Lazy: `Function.cluster` property creates `coiled.Cluster` on first call/submit/map (or `.cluster` access)                                           | Lazy on first use; cluster cached per deterministic function name in module-level `_clusters`/`_clients`; shutdown on terminal state | Docs: first call ~1–2 minutes; `keepalive` default 30s, `idle_timeout` 6h; warm start via keepalive; `.local` runs locally                                                             |
| `coiled run`                                        | Eager once command submitted; cluster created before SSH command                                                                                     | Scheduler-only VM created before command; package sync env built at cluster creation                                                 | `--sync` starts mutagen after cluster ready                                                                                                                                            |
| `coiled batch run`                                  | Eager: job submitted, then `Cluster` created                                                                                                         | Cluster created before tasks; `--wait` only waits on job                                                                             | Can prebuild via env API                                                                                                                                                               |
| Nested `coiled.Cluster` inside `coiled run` / batch | Reuses package-sync env if `DASK_COILED__SOFTWARE` points to `package-sync-*` and GPU flag matches and arch matches                                  | Cluster created using inherited env name, avoiding rescan                                                                            | `run.py` sets `DASK_COILED__SOFTWARE` and `DASK_COILED__SOFTWARE_IS_GPU_CLUSTER`; `cluster.py` detects arch mismatch -> re-sync; GPU discrepancy -> re-sync; container ad-hoc env next |

Function naming/caching subtlety:

- `Function.__init__` computes `name = f"function-{token[:8]}"` where
  `token = tokenize(sys.executable, local, environ, keepalive, **cluster_kwargs)`.
  `cluster_kwargs` includes software/container/vm specs; source has
  `# TODO: include something about the software environment` because package-sync env
  changes are not represented in the name token (observed). This means function cluster
  reuse can be stale relative to local package sync changes, though creating the cluster
  from scratch would rescan. Learned lesson: include an explicit env fingerprint + code
  snapshot fingerprint in any reuse key.
- `Function` caches clusters per name in-process; `_clear_terminal_cluster` drops
  terminating/closed clusters so next call recreates.

Laziness vs eager env:

- Coiled's default `Cluster` is eager; for pytask-parallel #246's desired "lazily
  provision on first use", the `@coiled.function` model is the relevant precedent
  (constructor does cheap closure/config work; first actual use triggers cluster/env).
  However, Coiled's function name is computed at decoration time from local specs and
  not from local code hash, so a lazy design must still recompute/validate environment +
  code snapshot at first submission (and whenever inputs change), not cache too
  aggressively.

______________________________________________________________________

## 6. Prepare vs activate, network requirements, offline support

Observed:

- Environment **resolution/build** happens on Coiled's build servers (not on the worker
  VM), using the client's submitted package spec/lockfile/wheels. Manual
  `create_software_environment` can be called before cluster creation; `wait_build=True`
  blocks on build logs. Package sync env creation happens before `_create_cluster`.
- **Activation**: worker VM starts, downloads/extracts the prepared artifact (cluster
  progress has `downloading` state + UI label "downloading/extracting"), then worker
  process starts and becomes ready. Container images may need registry pull; custom
  images are referenced from registries.
- **Network requirements**:
  - Client -> Coiled control plane (HTTPS API, websockets for cluster events).
  - Coiled backend -> conda channels / PyPI / private indexes (using credentials
    supplied from client) during build.
  - Client -> object storage (pre-signed upload URLs) for local wheels.
  - Worker -> artifact object storage (S3/cloud storage) to download env; worker ->
    container registry if `container=`; client \<-> scheduler/workers for Dask
    communication; `coiled run` additionally requires client \<-> scheduler SSH
    (`allow_ssh_from` default "me", port 22) and mutagen local binary.
  - Docs state package sync client internet speed doesn't matter because packages are
    fetched by Coiled's cluster/build rather than uploaded from laptop (except local
    deps); but compute nodes still must fetch from storage/registry.
- **Offline support**: Not an advertised Coiled feature. There is no CLI/API to export
  an environment artifact to a local file for offline worker installation, nor a
  documented `prepare` on a login node followed by offline activation. Package sync docs
  explicitly mention system dependencies can't be synced and suggest Docker image as
  alternative; docs mention security-restricted orgs expecting only prebuilt Docker
  images should use `container=`. Prebuilt `container=` plus pre-pulled images/registry
  mirrors is the only path toward offline/air-gapped infrastructure, and Coiled still
  downloads env artifacts via its storage layer for package-sync envs. (Observed docs;
  offline limitation inferred from architecture.)
- **Preparation/activation separation**: Conceptually yes: `create_software_environment`
  (build + store artifact) is separate from cluster creation (consume env by name/ID).
  This is the key reusable idea. `coiled.create_package_sync_software_env` and named
  software envs let users prebuild; `coiled run`/`batch` also reuse
  `DASK_COILED__SOFTWARE` env from parent. But build is not exposed as "build an
  artifact file locally"; it is a service call.

______________________________________________________________________

## 7. Caching, reuse, storage, dedup, TTL

Observed/inferred synthesis:

| Layer                          | Mechanism                                                                                                                                                                                                                                                                                                                                                  | Evidence                                                                                                            |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| Explicit named env cache       | Same name + same spec (`conda`/`pip`/`container` etc.) -> repeated `create_software_environment` is no-op; changed inputs rebuild; `force_rebuild=True` forces rebuild; server stores `latest_spec` + `latest_build` with state (`built`/`error`), build IDs, logs                                                                                         | Docs `manual.html#update`; `core.py` `_create_software_environment`, `_tail_software_build_logs`, `cli/env.py` list |
| Spec hash                      | Client computes MD5 of canonical `senv` JSON (`sort_keys=True`) and sends `md5` to create endpoint                                                                                                                                                                                                                                                         | `core.py` `_create_software_environment_v2`                                                                         |
| Package sync env reuse         | Package sync creates an environment alias named `package-sync-...` (server-named; client checks prefix). Docs say environment is cached for 24 hours for faster relaunch if local packages unchanged. No exposed local cache directory/artifact filename; cache is server-side and scoped to workspace/region/account                                      | Docs `sync.html#performance`; `v2/widgets/rich.py`; `v2/cluster.py`; backend inferred                               |
| Local wheel dedup              | Pre-signed upload flow asks server `should_upload` based on name + MD5; server returns existing file `id` if duplicate; `coiled.package_sync.always_upload` forces re-upload                                                                                                                                                                               | `core.py` `_create_senv_package`; changelog 1.133.2 `always_upload`                                                 |
| Container env reuse            | `Cluster(container=...)` maps image string -> deterministic alias name `lower(re.sub(non-alnum, image_tag + "-" + arch + "-" + uuid5(NAMESPACE_DNS, image)))`; env spec dedup via MD5/backend; registry image tags themselves are mutable, so immutable digests recommended by inference (not enforced client-side)                                        | `v2/cluster.py` lines ~1572-1589                                                                                    |
| Nested/reused env              | `coiled run` / `coiled batch run` set `DASK_COILED__SOFTWARE` to actual env name + GPU flag; nested clusters reuse package-sync env when arch matches and GPU flag matches; arch/GPU mismatch triggers fresh package sync; explicit `software=` wins                                                                                                       | `cli/run.py`, `v2/cluster.py` ~1549-1570                                                                            |
| Artifact storage               | Compressed local wheels uploaded to private Coiled-owned S3 bucket (or customer bucket by arrangement); environment builds/artifacts stored in user-selected region; old blog says LZ4 tarballs in S3; container envs use registries (Docker Hub/ECR/GAR/private registry); curated shared envs in `coiled/software-environments` built via GitHub Actions | docs advanced/security, blog 2023-02-23, cloud notes                                                                |
| GPU/architecture compatibility | Cache/reuse key includes architecture (x86_64 vs ARM64) and GPU flag; package sync sends `gpu_enabled`/`architecture`; cross-platform version matching looser except mandatories; mixed-arch instance types rejected                                                                                                                                       | `v2/cluster.py`, `capture_environment.py`, docs advanced/production                                                 |
| Region locality                | Envs stored in region; `region_name` passed; package sync uploads to cluster region; docs mention region storage default                                                                                                                                                                                                                                   | `core.py`, changelog                                                                                                |
| Local wheel build cache        | In-memory `WHEEL_BUILD_LOCKS` caches built wheels in temp dirs **per process**; file + thread locks prevent concurrent builds of same package; no persistent local wheel cache in client (temp dir cleaned); multiple processes block on file lock but don't reuse wheel from another process (comment in source)                                          | `software_utils.py` `create_wheel`, `create_wheel_from_src_dir`, `async_lock`                                       |

What is missing vs pytask-parallel desiderata:

- No documented content-addressed artifact layout, no local cache one can inspect/copy
  to workers, no artifact checksum/verification protocol visible to users.
- No group/extras/env selection for uv.lock/pixi.lock; no ambiguity UX; no
  ask-on-ambiguous decision tree; no "fallback to existing environment" policy
  configurable (default package sync replicates local env; fallback is manual).
- 24h cache TTL is performance-only, not a guarantee of retention; explicit named envs
  persist until deleted, but package-sync envs are opaque.
- No build cache key exposed for debugging, no distributed lock in client across
  processes for env creation (server dedups by spec MD5 inferred), no retention/size
  limit user control.

______________________________________________________________________

## 8. Failure modes and diagnostics observed in Coiled

| Failure                                                                        | Coiled detection/UX                                                                                                                                                                                                                               | Lesson for pytask-parallel                                                                          |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| Missing critical package (`dask`, `distributed`, etc.) or conflicting versions | `_check_halting_issues` raises RuntimeError listing package errors and suggests creating fresh conda/pip env + link to best practices                                                                                                             | Validate mandatory runtime packages (pytask-parallel/dask) early; actionable remediation            |
| Pip dependency conflicts                                                       | `pip check` locally, server returns package notes/errors, fail_on levels (critical-only default; warning-or-higher; any)                                                                                                                          | Run package manager check locally + in built env; distinguish fatal vs warning                      |
| Package not installed on Linux (e.g., macOS-only package or system lib)        | Server approximation may drop/replace orders; package sync cannot sync apt/brew system libs; docs recommend conda or Docker                                                                                                                       | Validate target platform; reject/warn on system deps; container fallback                            |
| Local wheel build failure/timeout                                              | `create_wheel`/`create_wheel_from_src_dir` prints build log stdout, returns package error with include=False; wheel timeout raises actionable error mentioning config `coiled.wheel-creation-timeout`; `validate_wheel` warns missing `.py` files | Build local project explicitly with logs; fail fast with command to reproduce; timeout configurable |
| Unsolvable environment                                                         | Backend build logs tailed; BuildError generic after logs; docs list unsolvable example `dask==X` + `distributed==Y`                                                                                                                               | Show solver/installer stderr tail + suggest lockfile refresh/fresh env                              |
| Non-Python build requirements missing                                          | PEP 517 build fails; limitations doc example `crick` setup.py imports numpy/Cython without declaring                                                                                                                                              | Build wheels in controlled builder env with declared build deps; error includes package/build log   |
| Cross-platform mismatch                                                        | Looser version match; expected differences advisory; production recommends Linux client; mandatory packages exact                                                                                                                                 | Compute fingerprint with platform; warn/require exact pins for compatibility-critical packages      |
| Env changed after cluster start                                                | Not updated; docs say recreate cluster or use `PipInstall` worker plugin                                                                                                                                                                          | Document immutability; expose explicit refresh/recreate; don't silently rely on stale env           |
| Editable/local files not captured                                              | `.py` recursion heuristics; editable wheel failures; `.egg` deprecated; package_sync_only/ignore; maybe missing root files; `coiled run --sync` needed for live edits                                                                             | Deterministic include/exclude manifest, don't rely on sys.path heuristics                           |
| Batch implicit file too large/missing                                          | Warns for non-py/sh >32kB; warns if filename not found; scans script text heuristically; 2.4MiB compressed job limit                                                                                                                              | Explicit file manifest or archive; warn on oversized; never silently upload/omit                    |
| `--sync` prerequisites missing                                                 | Mutagen/ssh missing prints install instructions; mutagen errors returned; `.venv` always ignored; VCS ignored by default; not reproducible                                                                                                        | Don't require local mutagen; use snapshot transport by default                                      |
| Auth to private index/conda channel missing                                    | Client collects configs/netrc/keyring/conda/mamba/rattler; `GIT_TOKEN` placeholder; changelog bugfixes for pixi/private conda; local config used on builder                                                                                       | Fail early with explicit credential source diagnostics; never write secrets into artifact/lock      |
| Build log truncation                                                           | Logs stream with nextToken; UI link to full logs; `BuildError` only after failures                                                                                                                                                                | Persist full build log to cache dir; print path + tail                                              |
| Container missing dask/distributed / bad entrypoint                            | Docs provide `dask_spec` verification command; `use_entrypoint=False`; batch custom container doesn't need dask                                                                                                                                   | Validate container contract before scheduling workers; store probe result                           |
| `coiled run` connection timeout                                                | Detects and suggests local/remote `dask`/`distributed` version mismatch and upgrade command                                                                                                                                                       | Check versions handshake and report mismatch clearly                                                |

______________________________________________________________________

## 9. Security and credential handling

Observed:

- Coiled's control plane has broad permissions to manage user cloud resources (EC2,
  CloudWatch, optional ECR) but is designed not to receive data access credentials; data
  credentials are forwarded client -> cluster after control plane connection is
  established (`coiled.io/security`). AWS creds forwarding uses STS tokens
  (`use_aws_creds_endpoint`), instance profiles recommended for long jobs; GCP ADC
  forwarding optional.
- Local source code/wheels uploaded to **Coiled-owned private S3** by default; docs
  explicitly warn this may violate org policy and offer user-owned S3 bucket
  arrangement. This is a vendor-trust issue pytask-parallel should avoid (keep code/env
  artifacts in user-controlled shared FS or user object store).
- Package sync collects pip/conda credentials from local environment (env vars, config
  files, netrc, keyring, conda/mamba/rattler auth) and sends auth-bearing index URLs to
  server; docs warn not to put actual token in `create_software_environment(pip=[...])`
  spec; use `GIT_TOKEN` placeholder for explicit envs. Changelog mentions fixes for not
  leaking/configuring auth, ignoring localhost URLs, `SSL_CERT_FILE`, etc.
- Container registries: private images limited by account registry choice historically;
  Jan 2025 cloud note allows any private registry auth. Docker image entrypoint can be
  ignored; images can run arbitrary code as build/runtime.
- Package sync lineage: if a package installed from a private Git repo is detected via
  PEP 610, backend build may need Git credentials (client collects URLs/tokens, backend
  plausibly uses authenticated index or forwarded credential; not fully visible). For
  pytask-parallel, resolve/build on a trusted builder with user's own network identity
  and never forward long-lived secrets to compute nodes unless task explicitly requires
  them.

______________________________________________________________________

## 10. Feature vs mechanism/requirements table

| Coiled feature                 | UX                                                                                                 | Underlying mechanism (observed/inferred)                                                                                                               | pytask-parallel requirement/generalization                                                                                                                        |
| ------------------------------ | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Default package sync           | Zero config `Cluster()` / `@coiled.function`                                                       | Scan local conda+pip+PEP610+sys.path; server approximation; local wheel builds/upload; server mamba/uv build; LZ4/S3 artifact; worker download/extract | Optional fallback/diagnostic only; prefer lockfile/explicit spec for determinism. Reuse scan plugin concept for detecting installed env/versions                  |
| `uv.lock` detection            | Auto when present                                                                                  | Upward search `get_lockfile()`; sends lockfile name/content; server builds from lockfile; config toggle `use_lockfile.uv`                              | Primary path for uv projects; extend to pixi.lock/pyproject groups/Pixi envs; local parse/ask ambiguity; validate lock freshness                                  |
| `conda`/`pip` explicit env     | `create_software_environment(name=..., conda=..., pip=...)`; `environment.yml`, `requirements.txt` | Client parses to package schemas + raw specs; server builds; idempotent spec MD5; logs tailed                                                          | Support declarative spec + named/pinned env; local builder can use same spec (mamba/uv/pixi)                                                                      |
| Container image env            | `container=` or named env                                                                          | Ad-hoc alias `image-arch-uuid5`; registry pull on workers; entrypoint toggle; min dask/distributed check manual                                        | Prebuilt Apptainer/Singularity images as first-class offline env; verify contract; pin digest not mutable tag                                                     |
| Local source/editable code     | Included by default in package sync; `include_local_code=True` for manual env                      | Build wheel via `pip wheel` / `wheel pack`; upload; install; snapshot at cluster creation                                                              | Separate code snapshot from env; deterministic archive including uncommitted changes, include/exclude rules; build local project wheel once into env or overlay   |
| `coiled run --sync`            | Live files sync                                                                                    | Mutagen over SSH, ignores VCS/.venv, requires local binaries, target /scratch/synced                                                                   | Do not depend on external daemon; snapshot upload + unpack; optional explicit live sync later                                                                     |
| `coiled batch --sync/--upload` | File/dir copy via cloud filestore                                                                  | Cloud object store input/output filestores; upload unmodified skip; download after wait                                                                | Transport inputs/products independently of env; use shared FS / rsync / tar over SSH / optional object store adapter                                              |
| Lazy clusters                  | `@coiled.function` first call                                                                      | In-process cluster cache keyed by deterministic name; first call creates env + cluster; keepalive/idle shutdown                                        | Lazy prepare/provision on first task submission; key cache by env+code fingerprint, not just decoration args                                                      |
| Env cache                      | Same spec no-op; 24h faster relaunch                                                               | Server-side md5 dedup; bucket/registry artifacts; package upload md5; opaque                                                                           | Content-addressed cache on user-owned shared FS: `envs/<sha256>/`, manifest, atomic commit, lock, GC; optionally TTL for speed cache vs retention for pinned envs |
| Private auth                   | Local config/netrc/keyring/conda auth; `GIT_TOKEN` placeholder                                     | Client collects credentials from local config; server uses them to build                                                                               | Builder runs with user's existing auth (no secret copying into artifacts); redact logs; record auth source in errors                                              |
| GPU/arch                       | `--gpu`, GPU instances, `--arm`; GPU package translation                                           | Env spec includes gpu_enabled + architecture; `pynvml` auto-add; CUDA version set; Linux-only workers; arch auto-detected from VM types                | Include platform/arch/GPU/CUDA in env fingerprint; separate caches per target; fail clear if lock lacks compatible wheels                                         |
| Build logs/diagnostics         | Progress widget, build log tail, URLs, package notes/errors                                        | Server build event pagination; client polling; pip check; fail_on thresholds                                                                           | Structured phase logs stored locally; dry-run/plan output; actionable errors with exact failing command + log path                                                |
| Cross-platform determinism     | Same-platform exact; cross-platform looser                                                         | Server approximation per target arch; mandatory exact; production recommends Linux client                                                              | Always build for target executor platform, not controller platform; validate lock has target wheels/sdists                                                        |
| Offline/air-gapped             | Not supported                                                                                      | Build in cloud + worker downloads S3/registry                                                                                                          | `prepare` on login/builder writes all artifacts to shared FS; `activate` offline on compute nodes; no runtime downloads                                           |

______________________________________________________________________

## 11. Concrete algorithms for pytask-parallel (Proposed)

These are informed by Coiled's strengths (declarative env ID, separated
build/activation, fixed prefix path, deterministic archive, dedupe, immutable env reuse,
lazy function start) while fixing its gaps (lockfile/groups ambiguity, local artifact
control, offline activation, coherent code snapshot, cache transparency).

### 11.1 Environment spec resolution and fingerprint

Inputs: project root, explicit config
(`environment = auto|uv|pixi|conda|venv|container|existing`), selected Pixi
environment/uv groups/extras, target platform (`os`, `arch`, `libc`/ABI, GPU/CUDA if
relevant), builder tool versions.

Resolution precedence:

1. Explicit user env strategy/config or CLI/API argument (`EnvironmentSpec`).
1. Lockfiles in project root (walk up only if explicitly allowed / configurable root):
   - `uv.lock` + `pyproject.toml` -> extract project metadata, default groups, optional
     extras; if groups/extras ambiguous and interactive, ask; if non-interactive, use
     documented default and print warning, or error under `strict`.
   - `pixi.lock` + `pixi.toml` -> list environments; if >1 and no selection, ask
     interactive / default `default` with warning / error non-interactive; capture
     feature/group names in spec.
   - `conda-lock.yml` -> select platform/group; `environment.yml`/`requirements.txt`
     only in explicit mode (not fully locked -> warn).
1. Existing environment fallback: if no lock and `fallback="existing"` allowed, record
   current interpreter/prefix + package versions (like Coiled scan but simpler) and
   label as `source=existing`; warn non-deterministic; maybe refuse in production strict
   mode.
1. Container image (`Apptainer`/`docker://`) if requested -> env spec type container, no
   package build.

Fingerprint (sha256 hex) over canonical JSON:

```
schema_version = "pytask-env-v1"
strategy = "uv"|"pixi"|"conda"|"venv"|"container"|"existing"
target = {os:"linux", arch:"x86_64"|"aarch64", libc:"glibc2.36", gpu:"none"|"cuda12.4"...}
tool = {name:"uv"|"pixi"|..., version:"..."}          # installer changes can alter env
spec = {
  "lockfile_sha256": "...", "lockfile_name": "uv.lock",
  "pyproject_sha256": "...", "groups": [...], "extras": [...],
  "pixi_environment": "default", "pixi_features": [...],
  "python_version": "3.12.7", "channels": [...],
  "extra_conda": [...], "extra_pip": [...],
  "exclude_packages": [...], "platform_selector": [...]
}
```

- Do **not** hash absolute paths, timestamps, usernames, or unpinned local path strings;
  normalize editable/local project references to their code snapshot hash (see 11.4) if
  code is baked into env, or exclude from env and inject via code snapshot/PYTHONPATH
  overlay.
- Cache key visible: `env_<fingerprint[:16]>`; store full spec.json + fingerprint in
  cache dir.
- Container fingerprint = image digest (resolve tag -> digest on builder; fail if
  offline and tag not cached), runtime options, arch/GPU.
- Existing-env fallback fingerprint = platform+python+normalized installed distributions
  (like Coiled scan, but hash canonicalized list), marked `mutable/fallback`.

### 11.2 Prepare/build algorithm (`pytask-parallel prepare` / lazy build)

```
prepare(spec, target, cache_root, offline=False):
  fp = fingerprint(spec, target)
  final_dir = cache_root/envs/<fp>
  if exists(final_dir/COMPLETE.json) and verify_manifest(final_dir, quick=True):
       return PreparedEnvironment(fp, final_dir)
  if offline: raise ActionableError("env not prepared; run prepare on login/builder")
  acquire file lock cache_root/locks/<fp>.lock (flock; atomic mkdir fallback)
  re-check final_dir after lock
  staging = cache_root/tmp/<fp>-<uuid>
  build in staging:
    uv:    copy lock/pyproject + local project manifest; `uv sync --frozen --no-dev` (or groups/extras selected) into staging/venv
           use `--link-mode=copy` for portability; `UV_PROJECT_ENVIRONMENT=staging/venv`
    pixi:  `pixi install --environment <env> --frozen` into staging/pixi-env (or `pixi` prefix path); pin prefix path
    conda: `mamba create -p staging/env --file lock/spec --yes`; conda-pack/relocatable or fixed path
    container: `apptainer build staging/image.sif docker://image@digest` (or copy prebuilt .sif)
  validate: run `<env>/bin/python -c 'import sys; import dask, distributed, pytask...; assert versions'`
  write environment.yml/freeze.json with exact versions + tool versions + target metadata
  compute artifact digest over extracted tree or archive: sha256 manifest {path,size,sha256,mode}
  chmod read-only-ish; atomic rename staging -> final_dir; write COMPLETE.json last
  release lock
```

Fixed prefix trick: To avoid relocatable-env issues, use a **deterministic prefix path**
shared by builder and workers. On Slurm/shared FS: `cache_root/envs/<fp>` same absolute
path on all nodes (mount at same path). On SSH/local per-host FS: fake same prefix via
container mount or `proot`/Apptainer, or use relocatable env (uv `--relocatable` /
conda-pack) and rewrite shebangs; or use Apptainer image with `/opt/env` inside. Coiled
does fixed path `/opt/coiled/env`/builder path via mamba and says it controls
filesystem; we can control path by convention (`/scratch`/shared mount) or container.
Document requirement clearly.

No network on workers: builder does all downloads; artifact prepared. Worker activation
command only verifies digest and extracts/uses artifact.

### 11.3 Activate algorithm (compute node / SSH worker bootstrap)

```
activate(fp, cache_root, workdir):
  env_dir = cache_root/envs/<fp>
  if not exists(env_dir/COMPLETE.json):
     artifact = cache_root/artifacts/<fp>.tar.zst (or source from transport)
     extract to cache_root/tmp/<fp>-<uuid>; verify sha256 manifest; atomic rename to env_dir
  elif unsafe/untrusted: verify manifest digest
  exec worker with:
    PATH=env_dir/bin:$PATH
    VIRTUAL_ENV/CONDA_PREFIX=env_dir (if venv/conda)
    PYTHONNOUSERSITE=1
    PYTHONPATH=workdir/src (code snapshot) + any overlay
    LD_LIBRARY_PATH=env_dir/lib:$LD_LIBRARY_PATH (if needed)
  python = env_dir/bin/python   # pass directly to Dask SSHCluster(remote_python=...) / SLURMCluster(python=...)
```

- Avoid shell activation scripts; invoke interpreter directly. If container:
  `apptainer exec --bind cache:/cache --bind workdir:/work <sif> python ...`.
- Activation is idempotent, read-only, parallel-safe; multiple workers on same node
  share cache via lock+atomic rename.
- For Slurm: run `prepare` once on login node (or a dedicated build job with correct
  arch) writing to shared FS; worker prolog checks `COMPLETE.json` and activates; no
  Slurm compute-node network needed. For SSH: controller builds/env archive then
  distributes via rsync/scp (or shared NFS); worker unpacks to per-host cache;
  optionally preflight check.

### 11.4 Code snapshot transport (including uncommitted changes)

Coiled's lesson: environment and code are separate, but code must be captured
deterministically. Snapshot algorithm:

```
snapshot(project_root, include/exclude):
  inputs:
    - tracked + untracked non-ignored files in project (use git ls-files -co --exclude-standard if git repo, plus explicit includes; or deterministic walk respecting .gitignore + config)
    - ALWAYS include uncommitted modifications to tracked files (working tree bytes), not git HEAD
    - exclude default: .git, .venv/venv, __pycache__, .pytest_cache, build/dist, *.egg-info, node_modules, task products dirs, large data unless explicit
    - include rule overrides (e.g., pyproject.toml, uv.lock, src/**)
  normalize: relative POSIX paths, stable mtime=0, sorted entries, deterministic uid/gid/mode; do not follow symlinks outside root (or record as symlinks)
  compute sha256 over tar stream or file manifest
  write .snapshot.json {version, sha256, git_head?, git_dirty?, included_paths, excluded_count, created_at? no—exclude timestamp from hash}
  tar (zstd) -> cache_root/snapshots/<sha>.tar.zst (or upload once to shared location)
  worker extracts atomically to workdir/<sha>/ and sets cwd/PYTHONPATH
```

- If project has installed local packages: either build wheels into env (Coiled style)
  or include dependency on source snapshot via `PYTHONPATH`/editable install in env
  pointing at snapshot path. Simpler/reproducible: build local project wheel into env
  only if lock/project config static, and snapshot source separately for scripts/tests;
  or create a thin overlay `sitecustomize`/path injection to put synced source first.
  Explicitly define precedence so local code overrides env copy (Coiled fixed a bug
  where package sync wheel overrode `--sync` files).
- Never use live sync by default; optionally add `--watch`/`--sync-live` explicitly
  documented as non-reproducible.
- Transport task inputs/products separately: pytask-parallel should not stuff user task
  inputs/products into environment artifacts; reuse transport layer (shared
  FS/rsync/object store) with manifests/hashes. Coiled's batch filestore is analogous.

### 11.5 Cache layout proposal

```
<cache_root>/
  envs/<fingerprint>/
    COMPLETE.json            # schema, fingerprint, created_by, tool versions, validation output
    env/                     # venv / conda prefix / extracted tree
    manifest.sha256.json     # per-file hashes/modes (for integrity, lazy verify)
    env-spec.json            # canonical resolved spec (no secrets)
    build.log                # full log
    freeze.txt / lock copy
  envs/<fingerprint>.meta.json  # optional symlink/alias metadata
  snapshots/<sha256>.tar.zst
  snapshots/<sha256>.json
  artifacts/<fingerprint>.tar.zst  # optional compressed transfer artifact
  artifacts/<sha256>.sha256
  locks/<fingerprint>.lock
  tmp/<fingerprint>-<uuid>/
```

- Atomic: build in `tmp`, fsync, rename to `envs/<fp>`; `COMPLETE.json` written last;
  readers require it.
- Validation: on read verify `COMPLETE.json` fingerprint matches spec; full manifest
  verify optional/periodic or configurable; builder marker `builder-host` to distinguish
  completeness.
- GC: `prepare --gc`/automatic cap; never delete envs referenced by active/pinned/saved
  manifests; TTL for ephemeral speed cache (e.g., 7d default) vs persistent named envs
  (not auto-deleted); record last_used.
- Sharing across builds: env cache independent of build/task IDs; multiple projects with
  same lock+target share env. Code snapshots independent of env (unless local package
  baked in -> include snapshot hash in env fingerprint).
- Named/pinned env: optional `pytask-parallel env save <name>` mapping name ->
  fingerprint; reproducible production pins `environment = "name@fingerprint"`;
  container digest pin.

### 11.6 Poor man's Coiled without a managed service

A minimal implementation needs:

1. **Spec detector/resolver** (uv/pixi/conda/container; interactive ambiguity; strict
   mode; existing-env fallback probe via `importlib.metadata` + conda-meta as in Coiled
   scan, simplified).
1. **Local builder** (`prepare` on login/controller) using uv/pixi/mamba/Apptainer
   subprocesses with captured logs; content-addressed cache + lock + atomic commit;
   validation imports.
1. **Artifact transport**:
   - Slurm: shared filesystem path (same absolute path on compute nodes); no transfer
     needed; compute-side activation only.
   - SSH: `rsync`/`scp`/tar-over-ssh from controller to worker cache or shared NFS;
     per-host unpack; checksum verify.
   - Optional S3/GCS adapter for multi-site (but not required).
1. **Worker bootstrap/activation**: executable path injection into Dask
   `SSHCluster(remote_python=...)`/`SLURMCluster(python=...)` or job script; env vars;
   container exec wrapper; offline verification.
1. **Code snapshot packager**: deterministic tar+zstd of working tree with
   include/exclude and `.snapshot.json`; ship via same transport; unpack to workdir;
   optional git metadata for provenance. Do NOT depend on live sync.
1. **Lazy provisioning hook**: pytask-parallel executor object stores desired spec; on
   first task submission/resolve, run prepare (or check cache), snapshot code,
   create/start remote workers; cache handle keyed by (env fingerprint, code snapshot
   hash, worker spec); CLI `prepare`/`plan` for eager prewarm/CI.
1. **Diagnostics**: phase output (detect, resolve, plan, build, package, upload, verify,
   activate), branch on lockfile ambiguity, show exact command on failure, full log
   path, dry-run output, structured exceptions.
1. **Security**: builder uses local credentials only; artifacts stored in
   user-controlled location with restrictive perms; no tokens in spec/cache/log; redact
   URLs; verify checksums before activation; document untrusted archives.
1. **Prebuilt container escape hatch** (Apptainer):
   `environment = {container = "path/oras://..."}`; skip Python env build; verify
   runtime imports (dask/distributed if needed); GPU flags via `apptainer --nv`; cache
   prepared `.sif` in shared cache.
1. **Fallback existing environment**: if no lock and user opts in (or default fallback),
   record current interpreter+packages, warn; for SSH/Slurm pre-flight check target
   Python/platform; never silently mutate remote env during task run; optionally use
   Dask `PipInstall` plugin only as explicit experimental mode.

______________________________________________________________________

## 12. What is cloud-specific vs generalizable

| Coiled piece                                                                     | Cloud-specific?                                                    | Generalizable mechanism for SSH/Slurm/open source                                                                                                          |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| EC2/GCP instance fleet, IAM, security groups, spot/VM selection, CloudWatch logs | Yes (AWS/GCP/Azure APIs, IAM, billing)                             | Not needed; Slurm/SSH handles scheduling; logging can be local/centralized                                                                                 |
| Coiled SaaS control plane (API server, workspaces, tokens, quotas, web UI)       | Yes                                                                | Local CLI/state dir + shared FS metadata; optional small coordinator service if multi-user                                                                 |
| Server-side package build farm                                                   | Cloud service, but concept generalizes                             | Build on login/controller/builder node or a Slurm prepare job; capture logs; run `uv`/`pixi`/`mamba` locally                                               |
| S3/object-store artifact storage + pre-signed uploads                            | Cloud object store; concept generalizable                          | Content-addressed shared FS dir (`cache_root/artifacts`) or rsync/scp; object store optional adapter                                                       |
| Container registry pull (Docker Hub/ECR/GAR)                                     | Registry infra; generalizable via Apptainer `.sif`/local OCI cache | Build/pull `.sif` during `prepare`; compute nodes read shared FS offline; support digest pinning                                                           |
| Fixed absolute prefix path for mamba env                                         | Filesystem detail; generalizable                                   | Shared FS mounted at same path (Slurm), symlink/chroot-like prefix, or Apptainer `/opt/env`; or relocatable envs                                           |
| Worker download/extract before process start                                     | Generalizable                                                      | Worker bootstrap script + cache verify/extract; scheduler wait until ready; separate activation                                                            |
| Package scan / PEP 610 / conda-meta parsing                                      | Generalizable Python logic                                         | Reuse/adapt ideas (or simplified importlib.metadata/conda-meta inventory) for diagnostics/fallback; not primary resolution                                 |
| Lockfile/uv.lock detection                                                       | Generalizable                                                      | Extend to pixi.lock groups/envs, conda-lock, pyproject; local parsing + ambiguity resolution                                                               |
| MD5/spec dedup, 24h cache                                                        | Generalizable concept, implementation differs                      | SHA-256 content-addressed keys, explicit cache retention/GC, user-visible cache                                                                            |
| Package-sync `package-sync-*` alias reuse across nested run                      | Generalizable                                                      | Pass prepared env fingerprint via env var/config to nested executor; validate target platform/GPU                                                          |
| Lazy `@coiled.function` cluster creation + keepalive/idle timeout                | Generalizable                                                      | Lazy executor start on first submit; cache by env+code fingerprint; explicit shutdown/TTL                                                                  |
| Credential forwarding (STS/ADC/env vars)                                         | Cloud-specific tokens; generalizable principle                     | Use local builder credentials only; never bake into artifact; for task data access use existing cluster/SSH/Slurm credentials or explicit secret injection |
| Filestores / cloud upload-download for batch                                     | Cloud-specific storage backend; concept generalizable              | Shared FS / rsync / transport adapter for task inputs/products, separated from env/code artifact                                                           |

______________________________________________________________________

## 13. What NOT to copy from Coiled

1. **Don't make whole-environment scanning the primary provisioning strategy.** Coiled's
   own docs say messy environments fail, recommend fresh envs, warn system deps not
   synced, and production determinism only holds if you launch from Linux with a locked
   client env. For pytask-parallel, lockfile-first + explicit spec should be primary;
   scanning is a fallback/diagnostic.
1. **Don't hide build/cache behind a remote black box.** Coiled's build occurs on a
   service; errors are tailed logs plus generic `BuildError`, artifacts/cache keys
   aren't inspectable, 24h TTL is opaque, and private code goes to a vendor S3 bucket by
   default. Local, content-addressed, inspectable cache with full logs is better for
   SSH/Slurm and reproducibility.
1. **Don't require worker network access at activation when offline support matters.**
   Coiled builds remotely and workers download artifacts/registries; there is no offline
   artifact export. Prepare on login/builder and activate offline from shared cache.
1. **Don't use mutable tags/fixed-path assumptions without validation.** Coiled's
   container env alias is derived from image string + uuid5; mutable tags can change
   under the same env name. Pin image digests; record builder path; verify checksums;
   test target arch/GPU.
1. **Don't copy the split/inconsistent code transport.** Coiled uses wheel snapshot for
   package sync, implicit file upload for `run`/`batch`, live Mutagen sync for
   `run --sync`, and cloud filestore for batch `--sync`. This causes bugs/confusion
   (e.g., changelog fix where package-sync wheel overrode `--sync` files; implicit batch
   file discovery scans script text with 32kB limit). Use one deterministic project
   snapshot (including uncommitted changes) + explicit include/exclude rules.
1. **Don't rely on importable `.py` heuristics as a full project sync.** Coiled's local
   wheel builder walks sys.path/cwd with heuristics and skips non-importable dirs/depth;
   it can miss data files/configs/notebooks and depends on cwd. Manifest-based snapshot
   is safer.
1. **Don't defer or omit lockfile/group UX.** Coiled package sync only auto-detects
   `uv.lock`; no `pixi.lock` / group selection / ask-when-ambiguous in the client (as of
   1.135.7). Issue #246 explicitly wants pixi.lock detection and selection/ambiguity UX;
   build that explicitly.
1. **Don't silently fall back without telling the user.** Coiled defaults to package
   sync; if it can't reproduce, users hit errors or must know to use Docker/manual env.
   pytask-parallel should ask when ambiguous, warn when falling back to existing env,
   and label env source in task/build metadata.
1. **Don't make environments mutable on running executors.** Coiled docs: dependencies
   don't update on running clusters; recreate clusters or use `PipInstall` plugin. Keep
   prepared envs immutable; explicit refresh/recreate; don't let a worker pick up
   half-updated env.
1. **Don't couple environment artifacts to task inputs/products.** Coiled batch mixes
   env sync, file upload, and filestore; pytask-parallel should keep environment
   provisioning, code snapshot, and task data transport as separate layers (even if they
   share transport primitives).
1. **Don't assume a single shared absolute path without enforcing it.** Coiled controls
   builder+worker filesystem path for mamba portability. On Slurm, shared FS path may
   differ between login and compute nodes or not be mounted; on SSH, paths per host
   differ. Design explicit prefix/mount strategy or container image; validate on
   activation.
1. **Don't leak credentials into env specs/logs/artifacts.** Coiled handles
   placeholders/netrc/keyring/conda auth with many fixes; any implementation should
   avoid embedding tokens in URLs saved to cache/lock/manifest and should redact logs.
1. **Don't use wheel-rebuilding of entire local env as a cache strategy for editable
   code that changes often.** Coiled builds local wheels every cluster creation and has
   a 1m timeout/locking complexity; separate env dependencies (stable fingerprint) from
   code snapshot (changes per commit/dirty state) so code edits don't force env rebuild
   unless env includes local package code.

______________________________________________________________________

## 14. Explicit recommendations for pytask-parallel #246

Prioritized, concrete:

P0 — Design/API:

1. Introduce explicit model: `EnvironmentSpec` (declarative request:
   lockfile/tool/groups/container/existing) -> `EnvironmentFingerprint` (sha256
   canonical spec+target) -> `PreparedEnvironment` (local path, manifest, logs) ->
   `EnvironmentActivation` (command/env vars/interpreter path). Keep executor lifecycle
   independent: `provision_on_first_use` lazy hook by default, plus `prepare`/`plan` CLI
   for eager/CI use.
1. Resolution policy: lockfile-first (`uv.lock`, `pixi.lock`, `conda-lock.yml`); parse
   locally to know groups/extras/Pixi envs; if >1 valid choice and interactive TTY ask
   with clear options/default; if non-interactive require explicit config/CLI selection
   or error (do not silently guess). Fall back to current/existing interpreter only when
   user allows, mark `source=existing`, warn about non-determinism, and record resolved
   package versions/platform for diagnostics. Never use Coiled-style full env scan as
   default.
1. Target-platform awareness: environment is built for worker target (`os=linux`, arch
   from SSH/Slurm nodes, GPU/CUDA) not controller; include in fingerprint; validate
   lockfile has compatible distributions (`uv sync`/`pixi install` will fail clearly;
   surface exact error). Support ARM and GPU options; keep caches per target.
1. Separate code snapshot from env: deterministic archive of project working tree
   including uncommitted changes and untracked non-ignored files, with `.gitignore` +
   explicit include/exclude rules and manifest/hash; no live sync by default. Store
   snapshot hash with build metadata; unpack to workdir per snapshot. Keep task
   inputs/products on existing transport layer.

P0 — Prepare/activate for SSH & Slurm: 5. Implement `prepare` on
controller/login/builder: build into staging dir under `<cache_root>/envs/<fingerprint>`
using `uv`/`pixi`/`mamba`/`apptainer`, run validation import/probe, write
`COMPLETE.json` + manifest + full log, atomic rename, file lock for concurrent prepares;
content-addressed reusable across builds/projects. 6. Implement offline `activate` on
worker: verify/extract artifact if needed, set
`PATH`/`VIRTUAL_ENV`/`CONDA_PREFIX`/`PYTHONPATH`/`LD_LIBRARY_PATH`, invoke interpreter
by absolute path. For Slurm use shared filesystem at same absolute path; pass Python
path into `SLURMCluster(python=...)`/job script or prepend activation script. For SSH
use rsync/scp/tar to per-host cache (or NFS) and pass
`SSHCluster(remote_python=<env>/bin/python)`. Support Apptainer `.sif` via
`apptainer exec --nv` wrapper for containers/GPU/relocatability. 7. Ensure activation
does zero network I/O and no package manager calls; add `--offline`/air-gap
documentation. Provide prewarm/prepare command and cached artifact export/import if
workers cannot share FS.

P1 — Cache, code, errors, security: 8. Cache layout as §11.5 with GC (`last_used`,
pinned guard), integrity verification, and human-readable `env inspect` showing
fingerprint, source spec, tool versions, freeze, log path, builder host/time. Allow
named pinned envs and container digest pins. 9. Code snapshot algorithm §11.4; explicit
default excludes (`.git`, `.venv`, build dirs, task products), explicit include paths;
local package code handling documented/predictable (either wheel into env with snapshot
hash in env fingerprint, or overlay source; choose one, avoid Coiled ambiguity). 10.
Diagnostics: structured phases + timing + logs, dry-run/plan
(`show commands and cache hit/miss`), fail-fast on missing lock/tool/platform
mismatch/ambiguous group, actionable error messages with remediation commands and log
paths. Distinguish warnings from failures; expose `strict`/`fail_on` style policy
sparingly. 11. Security: run builds with user's local credentials/config (pip/uv index
env/configs, netrc/keyring, conda auth) on trusted builder; never copy secrets into
lock/spec/cache/log; redact URLs; keep artifacts in user-controlled cache/shared FS with
restrictive perms; verify checksums before activation; document trust for container
images and lockfile source URLs.

P2 — Nice-to-haves: 12. Optional object-storage adapter (S3/SSH server/rsync) for
multi-site artifact transport; optional explicit live code sync mode clearly labeled
non-reproducible; Dask `PipInstall` plugin only as explicit experimental escape hatch;
prebuilt shared env catalog analogous to `coiled/software-environments` but locally
cacheable. 13. Keep a small inventory scanner (conda-meta + importlib.metadata/PEP610)
only for fallback/diagnostics/plan output, not as build source; reuse its lessons
(PEP610 git/archive/local detection, pip check) to explain why existing env isn't
reproducible.

Acceptance criteria to test:

- Same lockfile + target = cache hit after first prepare; second build has zero network.
- Editing a tracked file (uncommitted) changes snapshot hash/workdir contents; editing
  lockfile changes env fingerprint; editing unrelated README (excluded) does not.
- Ambiguous pixi env or uv group prompts interactively and fails cleanly
  non-interactively.
- Worker activation succeeds with network disabled and no package manager installed on
  compute node (only cache artifact + toolchain for extraction/container if applicable).
- Concurrent `prepare` calls for same fingerprint produce one build and no corruption.
- Missing lockfile/no tool/target arch mismatch/private index auth failure produce
  actionable errors with log path and command to reproduce.
- Apptainer image digest pin change creates new env fingerprint; mutable tag change does
  not silently reuse wrong image.

______________________________________________________________________

## 15. Citations (URLs, dates where available)

Docs and release notes:

- Coiled "Package Sync": https://docs.coiled.io/user_guide/software/sync.html (accessed
  2026-12-28; states 24h cache, build artifact on high-end machines, cluster downloads
  packages directly from sources)
- Coiled "Package Sync Best Practices":
  https://docs.coiled.io/user_guide/software/package_sync_best_practices.html
- Coiled "Advanced Usage" (local packages/git, private software, GPU, extras/ignore,
  cross-platform, mandatory packages):
  https://docs.coiled.io/user_guide/software/package-sync-advanced.html
- Coiled "Package Sync Limitations":
  https://docs.coiled.io/user_guide/software/package_sync_limitations.html
- Coiled "Package Sync Compatibility":
  https://docs.coiled.io/user_guide/software/package_sync_compatibility.html
- Coiled "Using Package Sync in Production":
  https://docs.coiled.io/user_guide/software/package_sync_production.html
- Coiled "Manual Software Environments":
  https://docs.coiled.io/user_guide/software/manual.html
- Coiled "Docker": https://docs.coiled.io/user_guide/software/docker.html
- Coiled "Manage Software": https://docs.coiled.io/user_guide/software/index.html
- Coiled "Software Environment" cluster page:
  https://docs.coiled.io/user_guide/clusters/software.html
- Coiled "GPUs": https://docs.coiled.io/user_guide/clusters/gpu.html
- Coiled "Serverless Functions": https://docs.coiled.io/user_guide/functions.html
- Coiled "Batch Jobs": https://docs.coiled.io/user_guide/batch.html
- Coiled "Why Coiled?": https://docs.coiled.io/user_guide/why.html
- Coiled "Configuration" (coiled config env vars):
  https://docs.coiled.io/user_guide/reference/configuration.html
- Coiled Client Release Notes (changelog):
  https://docs.coiled.io/user_guide/changelog.html (notable: 1.38.0 uv default PyPI
  installer 2024-08-05; 1.120.0 batch filestore sync 2025-09-12; 1.130.0 uv.lock
  detection 2025-12-15; 1.133.2 always_upload 2026-04-09; 1.135.3 pixi private channel
  auth 2026-08-14; 1.135.7 latest 2026-11-25)
- Coiled Cloud Release Notes: https://docs.coiled.io/user_guide/cloud_changelog.html
  (Aug 2024 uv build servers; May 2023 ARM env support; Oct 2024 CUDA 12.4; Jan 2025
  private registries; June 2025 Ubuntu 24 host OS)
- Coiled security page: https://www.coiled.io/security (control plane/cloud
  permissions/data credentials/metadata)
- Coiled curated environments repo: https://github.com/coiled/software-environments
  (README: auto-built via GitHub Actions; `cloud.coiled.io/coiled/software`)

Blog posts:

- "Just in time Python environments", Samantha Hughes & Sarah Johnson, 2023-02-23:
  https://docs.coiled.io/blog/just-in-time-python-environments.html (Docker slow; mamba
  build + LZ4 tarballs + S3 16MB chunks; fixed mamba path; timing ~155s build/126s
  push/163s pull vs \<2 min total)
- "How many PEPs does it take to install a package?", 2023-01-17:
  https://docs.coiled.io/blog/package-sync-integration-test.html (PEP 610/PEP
  660/eggs/egg-link/.pth/importlib.metadata quirks; 29 OS/package-manager/Python combos
  testing)
- "Coiled Cloud Architecture", 2022-01-01:
  https://docs.coiled.io/blog/coiled-cloud-architecture.html (SaaS control plane, user
  cloud accounts, raw VMs not Kubernetes, S3/registries, credential forwarding, logs)
- "uv and Coiled for easy Python scripts on the cloud", James Bourbeau, 2025-06-30:
  https://docs.coiled.io/blog/uv-coiled-cloud-scripts.html (uv container + PEP 723
  script + `coiled batch run uv run ...` as alternative to package sync)
- "Running marimo on the cloud with Coiled and uv", Nat Tabris & Alexandre
  Chabot-Leclerc, 2025-08-21: https://docs.coiled.io/blog/marimo-on-coiled.html
  (`coiled run --sync` usage, package sync local-only package footnote, uv container)
- "Coiled 2024 in Review", Matthew Rocklin, 2025-01-02:
  https://docs.coiled.io/blog/2024-eoy.html (product evolution, batch jobs,
  prebuilt/cloud context)
- "Building a scientific Python stack with Coiled", 2025-08-26:
  https://docs.coiled.io/blog/building-a-scientific-python-stack.html (UX positioning;
  environment synchronization claims)
- Astral uv docs "Using uv with Coiled":
  https://docs.astral.sh/uv/guides/integration/coiled/ (accessed 2026-12-28; uv + Coiled
  batch container workflow)

Related Dask docs/source:

- Dask software environments guidance:
  https://docs.dask.org/en/latest/software-environments.html
- Dask SSH deployment (`remote_python`):
  https://docs.dask.org/en/latest/deploying-ssh.html and issue about path mismatch
  https://github.com/dask/distributed/issues/4063
- Dask-jobqueue SLURMCluster (`python` argument):
  https://jobqueue.dask.org/en/latest/generated/dask_jobqueue.SLURMCluster.html
- Dask distributed `PipInstall` worker plugin (live package install on running workers;
  Coiled docs mention it as workaround):
  https://distributed.dask.org/en/stable/api.html#distributed.diagnostics.plugin.PipInstall
  (source inspected in scratch `distributed.diagnostics.plugin.PipInstall`)

Installed package source inspected (coiled 1.135.7, downloaded from PyPI 2026-12-28;
scratch path `.../issue-246/coiled/pkg/coiled`):

- `v2/cluster.py` (package sync selection, container ad-hoc env naming uuid5, nested
  package-sync reuse, GPU/arch checks)
- `capture_environment.py` (`scan_and_create`, `approximate_packages`,
  `create_environment_approximation`, `_check_halting_issues`, lockfile reading)
- `scan.py` (`scan_prefix`, conda/pip scanning, PEP 610 handling, local importable code
  detection, duplicate dist-info resolution)
- `software_utils.py` (wheel builds, locks/timeouts, pip check, index URL/auth
  discovery, `get_lockfile` uv.lock upward search)
- `core.py` (`_create_senv_package` MD5 upload dedup, `_create_software_environment`,
  lockfile validation `uv.lock`/`pylock.toml`/`conda-lock.yml`, build log tailing,
  `_create_software_environment_v2` spec MD5)
- `v2/core.py` (`_create_package_sync_env` upload + create request,
  `create_package_sync_software_env`)
- `software.py` (`parse_conda`, `parse_pip`, `create_env_spec`; editable/local path
  ignored; lockfile internal)
- `function.py` (lazy cluster property, deterministic function name token,
  keepalive/idle/timeout behavior)
- `cli/run.py` (`coiled run`, implicit files, `--sync` Mutagen invocation, workdir
  `/scratch/synced`, cluster reuse env vars)
- `cli/batch/run.py`, `batch.py` (implicit file scan/32kB limit, job spec
  compression/2.4 MiB, `--upload/--download/--sync` filestore flow, retries)
- `cli/sync.py` (Mutagen sync implementation, ignores, labels, symlink into container,
  known_hosts edits)
- `cli/package_sync.py`, `cli/env.py` (`package-sync scan/debug/indexes`,
  `env create/list/inspect/delete`)
- `v2/states.py` (worker `downloading` state between instance running and ready)
- `v2/widgets/rich.py` (`package-sync-` prefix display as "Synced local Python
  environment")

PyPI release dates retrieved via `https://pypi.org/pypi/coiled/json` (2026-12-28).
