# 03 — Systems research: reusable environment provisioning for remote executors

**Issue:** pytask-dev/pytask-parallel#246 — "Explore reusable environment provisioning
for remote executors"\
**Author:** Subagent 3 / 5\
**Date:** 2026-12-28\
**Scope:** Dask distributed (`SSHCluster`, Nanny, worker plugins/uploads),
dask-jobqueue, dask-cloudprovider, dask-mpi, Coiled; Nextflow (conda, containers,
Apptainer/Singularity/Charliecloud, Spack, Wave, Fusion, Slurm, offline); Snakemake
(conda, Apptainer, `containerize`, remote executors, shared-FS/source deployment); HPC
runtimes (Apptainer/Singularity, Enroot + Pyxis, Charliecloud); Spack and conda-pack.\
**Evidence convention:** `[Observed]` = read directly in installed source, official
docs, or run locally; `[Inference]` = reasoned from observed code/docs, not directly
demonstrated. Every recommendation is `[Inference]` unless backed by a cited fact.

Primary local sources inspected (do not modify user's repo):

- installed `distributed 2026.1.0` under `.venv/Lib/site-packages/distributed/`
- downloaded `snakemake 9.27.2` sdist into the scratch venv `smk-venv/` (source
  inspected; not executed)
- `uv 0.14.0`, `pixi 0.87.0` CLI help
- Nextflow current `master` source files fetched from GitHub (docs accessed 2026-12-28;
  docs reflect a 2026 release line, including planned/current mentions of 27.x)
- web docs for Dask, dask-jobqueue 0.9.0, dask-cloudprovider 2025.9.0+5, dask-mpi,
  Coiled, Nextflow, Snakemake 9.27.2, Apptainer, Enroot, Charliecloud 0.45.2, Spack,
  conda-pack
- local Dask LocalCluster experiment script `systems/exp_dask.py` (Windows;
  `distributed 2026.1.0`, `dask 2025.12.0`)

______________________________________________________________________

## 0. Concise summary (10–15 bullets)

1. **Only Coiled and (partly) Nextflow Wave really hide environment provisioning from
   the user.** Coiled's default package sync inspects the local environment and builds a
   remote equivalent, caching unchanged environments for ~24 h; Wave builds
   content-addressed container images from conda/pixi/Dockerfile inputs and caches them
   by a 16-char build ID. Dask SSHCluster/jobqueue/mpi, Snakemake, and Nextflow
   conda/container directives expect the user to provide or pre-create the environment.
1. **Dask `SSHCluster` does no provisioning.** It runs
   `remote_python -m distributed.cli.dask_spec` on each host (`remote_python` defaults
   to the *local* `sys.executable`), defaulting to `distributed.Nanny`. It has no env
   creation, no code sync, no `module load`, no wrapper command option, and only passes
   serialized `dask.config.global_config` via `DASK_INTERNAL_INHERIT_CONFIG`.
   `[Observed: distributed/deploy/ssh.py]`
1. **Dask's code-moving plugins are weak models for project sync.** `upload_file`
   handles one `.py`/`.egg`/`.zip` into worker `local_directory` and adds it to
   `sys.path`; `UploadDirectory` zips an entire tree *once at registration*, has no
   gitignore/git awareness, excludes only path substrings like `.git`, `tests`, `docs`
   and `.pyc`, and by default extracts into the **nanny's** scratch directory without
   adding it to the worker import path. Our LocalCluster test confirmed `import pkg`
   failed after default `UploadDirectory(project)`.
   `[Observed: distributed/diagnostics/plugin.py + local experiment]`
1. **Dask's built-in install plugins are explicitly not provisioning.** `PipInstall` /
   `CondaInstall` run inside the worker (after `distributed` is already imported), only
   restart workers if `restart_workers=True`, install into the running interpreter, and
   Dask's own docs say "including libraries in the worker environment or image" is
   preferred; these plugins are "primarily intended for experimentation and debugging."
   `[Observed: docs + plugin.py]`
1. **Snakemake conda is content-addressed with deliberate path sensitivity.** Env cache
   key = MD5 of env-file content + optional `.<platform>.pin.txt` content + optional
   `.post-deploy.sh` content + (for non-containerized envs) the **realpath of the env
   directory** and container image URL. Result stored at `<prefix>/<hash[:8] or hash>`,
   materialized with `.env_setup_done` marker; failed/partial envs are deleted and
   retried. Moving the workdir intentionally invalidates all envs because conda binaries
   contain absolute RPATHs. `[Observed: snakemake/deployment/conda.py 9.27.2]`
1. **Snakemake creates envs on the launch side, not on compute nodes, by default.**
   `--sdm conda --conda-create-envs-only` prepares all envs and exits; later runs with
   shared `--conda-prefix` work offline. **But activation still shells out to
   `conda info --json`** (via `Conda.__init__`) inside the job to compute the activation
   script, so `conda` must be on the compute node's PATH (or inside the container) even
   when creation was pre-done.
   `[Observed: source; inference for remote PATH failure mode]`
1. **Nextflow conda is lazy + content-addressed + explicitly locked.** `conda` directive
   accepts package string, `.yml/.yaml`, `@EXPLICIT` `.txt` lock file, or existing
   prefix. Cache dir is `conda.cacheDir` / `NXF_CONDA_CACHEDIR` / default
   `$workDir/conda`; env path is `env-<content hash>`; a FileMutex `.env-<hash>.lock`
   with 20-minute default timeout guards creation; failed creation deletes the prefix.
   Real bug #6140 showed path-hash caching caused rebuilds on every Seqera run and a
   wait-then-recreate race; source now uses content hash and rechecks after acquiring
   the lock. `[Observed: CondaCache.groovy, issue #6140]`
1. **Nextflow/Snakemake container caches check local files/shared caches before pulling,
   which is the key offline pattern.** Nextflow checks local path, then read-only
   `libraryDir`, then writable `cacheDir`; pulls on the launch host into a temp file
   then atomically renames under a lock. Snakemake checks `<prefix>/<md5(url)>.simg`
   then runs `singularity pull`; a local file path bypasses pulling. Both key by
   **URL/string, not digest** — mutable tags can be stale and pulling the same Docker
   tag later is not detected.
   `[Observed: SingularityCache.groovy, Snakemake singularity.py]`
1. **Optional prebuilt Apptainer images are an excellent separation of "prepare" and
   "activate" on Slurm.** Build/pull `.sif` once on a login/build node (or via Wave
   freeze/`apptainer pull`), store it read-only on shared filesystem; compute jobs only
   `apptainer exec <sif> ...`. Apptainer SIF is read-only by default, parallel-safe, no
   daemon/root; caches are per-user (cannot be shared across users) but SIF files can.
   Host `/tmp`, `$HOME`, cwd, and env vars are mounted/propagated by default — use
   `--cleanenv`, `--no-home`/`--containall`, explicit binds for isolation.
   `[Observed: Apptainer docs]`
1. **Wave's build ID is the best model for cache keys:** hash of container file/spec,
   conda env file, target platform, target repository, build context, and container
   config. Freeze pushes a stable OCI image (or `oras://` SIF) to a registry you
   control; Wave Lite is self-hostable for air-gapped augmentation/inspection/auth, but
   on-demand builds require full Wave (currently AWS/EKS-backed) or prebuilt/frozen
   images. Wave conda builds can use `pixi` and produce `pixi.lock`; Wave can build
   directly from a `pixi.lock` with `pixi install --frozen`.
   `[Observed: Seqera Wave docs]`
1. **Nextflow has no code sync to compute nodes beyond the shared `workDir`** (task dirs
   contain symlinked/copied inputs, `.command.sh`, `.command.run`; Slurm executor runs
   `sbatch .command.run` from the shared task dir). Snakemake similarly assumes a shared
   filesystem by default (`--shared-fs-usage`); only when `sources` sharing is disabled,
   `--job-deploy-sources` is enabled (CLI default false), the executor cannot transfer
   files, and a storage plugin is configured does it upload a checksum-addressed source
   tarball (`snakemake-workflow-sources.<checksum>.tar.xz`) that remote jobs download
   via `--deploy-sources`.
   `[Observed: nextflow SlurmExecutor.groovy; snakemake workflow.py/spawn_jobs.py/cli.py]`
1. **HPC package/build caches are not relocatable by accident.** Snakemake includes the
   absolute env-dir path in its hash specifically because conda binaries embed RPATHs;
   conda-pack exists because conda envs are not relocatable (and cannot cross OS). Fix
   the target prefix path to a stable shared path (login node and compute nodes must see
   the same path) or use a container. `[Observed: Snakemake source, conda-pack docs]`
1. **Dask SSHCluster and Slurm-jobqueue failures are often generic.** SSHCluster startup
   logs remote stderr lines at INFO and raises `Exception("Worker failed to start")`
   (and even `Scheduler` raises the same string); no timeout on the read loop.
   Coiled/Nextflow/Wave/CloudProvider errors are richer (command, stdout/stderr, cache
   path, lock/timeout, hint). `[Observed: ssh.py; nextflow source; cloudprovider docs]`
1. **Offline preparation is consistently a two-phase problem:** prepare
   (solve/install/pull; needs network and sometimes conda/git/Apptainer) and activate
   (no solve/network; cheap, deterministic). Snakemake's explicit
   `--conda-create-envs-only`, Nextflow's lock/prebuilt caches + `NXF_OFFLINE`, Wave
   freeze, and HPC SIF-on-shared-FS all implement pieces of this; none gives a generic
   `prepare`/`activate` abstraction for arbitrary lockfiles. That gap is what #246
   should fill. `[Inference + observed patterns]`
1. **Recommended core abstraction for #246:** a lock-derived, platform-aware
   `EnvironmentSpec` → content-addressed cache key → `prepare()` (builder/login node,
   atomic + locked + marker) → serializable `Activation` descriptor (env vars/PATH/argv
   prefix/container exec) that can be used offline on compute nodes; plus a separate
   deterministic project-source snapshot (tracked + uncommitted + untracked, honoring
   `.gitignore`, excluding env/cache/data) that is content-addressed and materialized
   once per build. `[Inference from all above]`

______________________________________________________________________

## 1. Mechanism matrix

### 1.1 Environment provisioning matrix

Legend: **(I)** = inference from source/docs; unmarked = observed in cited docs/source;
**N/A** = not provided by the mechanism.

| System / mechanism                                                                                                        | Local vs remote responsibilities                                                                                                                                                                                                                                                                                                          | When env is created                                                                                                                                                                                                                          | Cache key / invalidation                                                                                                                                                                                                                                                                                                                                                               | Artifact format & location                                                                                                                                                                                                                                                                                       | Activation                                                                                                                                                                                                                                                                                                              | Offline support                                                                                                                                                                                                                                  | Failure UX                                                                                                                                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Dask `SSHCluster`** (base)                                                                                              | Client invokes remote Python; remote runs scheduler/Nanny/worker. No env/code transfer. `remote_python` default = client `sys.executable`.                                                                                                                                                                                                | Never. User must have Python + `distributed` + task deps on every host.                                                                                                                                                                      | None built in.                                                                                                                                                                                                                                                                                                                                                                         | None. Remote processes use whatever interpreter path `remote_python` names.                                                                                                                                                                                                                                      | `remote_python -m distributed.cli.dask_spec`; Nanny spawns worker subprocess with same interpreter; env vars via remote shell + `DASK_INTERNAL_INHERIT_CONFIG` (serialized `dask.config.global_config`) + Nanny `env`/config.                                                                                           | Works offline if envs + Python + `distributed` are already on remote hosts/shared FS; no network needed by Dask itself (SSH excepted).                                                                                                           | Generic `Exception("Worker failed to start")` on blank/EOF stderr; logs stderr at INFO; no retry/probe/timeout; scheduler path also says "Worker failed to start". `asyncssh` missing gives clear ImportError.                                                                                |
| **Dask uploads/plugins** (`Client.upload_file`, `UploadFile`, `UploadDirectory`, `PipInstall`, `CondaInstall`, `Environ`) | Client-side plugin pickled and sent via scheduler to workers/nannies. `UploadDirectory` zips client dir in constructor; `PipInstall`/`CondaInstall` install inside worker/nanny.                                                                                                                                                          | Lazily when user registers plugin (code snapshot then; pip/conda at setup). No caching across builds/sessions.                                                                                                                               | None (zip bytes/plugin payload; each `upload_file` gets UUID-named plugin).                                                                                                                                                                                                                                                                                                            | `UploadFile`/`upload_file`: single `.py`/`.egg`/`.zip` into worker `local_directory`, added to `sys.path`. `UploadDirectory`: zip extracted into **nanny** `local_directory` (runner scratch root in our test). `PipInstall`/`CondaInstall`: mutate running env.                                                 | Worker plugin `setup` runs after worker connects; Nanny plugin can modify nanny env and restart worker (`Environ.restart=True`). `UploadDirectory` default `update_path=False`, `restart_workers=False`.                                                                                                                | Poor: pip/conda installs need network; uploads work offline once payload exists but no reuse/cache.                                                                                                                                              | Setup exceptions propagate to `Client.register_plugin` as the plugin's exception (our `Boom` test raised `RuntimeError: boom during setup`); remote setup errors logged. `UploadDirectory` silently leaves files off `sys.path` by default (observed).                                        |
| **dask-jobqueue** (`SLURMCluster`, etc.)                                                                                  | Scheduler runs locally (submit node); each worker job submitted via scheduler command (`sbatch` etc.). Job script = shebang + scheduler header + `job_script_prologue` + worker command + epilogue. No env or code provisioning.                                                                                                          | Never. User pre-installs env on shared FS and points `python`/prologue at it.                                                                                                                                                                | None built in.                                                                                                                                                                                                                                                                                                                                                                         | None; generated temporary `.sh` job script only.                                                                                                                                                                                                                                                                 | `python -m distributed.cli.dask_worker`; prologue can `module load`, `source activate`, `cd`; `python` defaults to client `sys.executable`; `job_script_prologue` runs every job.                                                                                                                                       | Offline-friendly if shared env and shared FS; job submitter itself is local.                                                                                                                                                                     | Submission/command failures raise `RuntimeError` with exit code, command, stdout, stderr. Worker startup failures surface via scheduler/job logs; `--lifetime`/stagger recommended to avoid `KilledWorker` at walltime.                                                                       |
| **dask-cloudprovider** (ECS/Fargate/EC2/AzureVM)                                                                          | Creates cloud resources; pushes Docker image / VM image; scheduler and workers run that image; `env_vars`/`environment`.                                                                                                                                                                                                                  | At cluster creation: pulls/starts Docker image (default `daskdev/dask:latest` or RAPIDS for GPU). ECS default image supports `EXTRA_CONDA_PACKAGES`, `EXTRA_PIP_PACKAGES`, `EXTRA_APT_PACKAGES` env vars (runtime installs, not lock-based). | Container image tag/URI only; no lock detection.                                                                                                                                                                                                                                                                                                                                       | Docker image; VM Docker container. For ECS cluster, optional EFS volumes/mounts.                                                                                                                                                                                                                                 | Container entrypoint/command (`dask-scheduler`, `dask-worker` / `dask-cuda-worker`); `env_vars`/`environment`; `worker_options`.                                                                                                                                                                                        | Not offline; relies on cloud registry/network and runtime installs.                                                                                                                                                                              | Cloud API errors propagate; missing `distributed` in custom image fails worker startup (Coiled Docker docs show verification via `python -m distributed.cli.dask_spec` and expected error).                                                                                                   |
| **dask-mpi**                                                                                                              | Runs scheduler/workers/client inside one MPI job launched by `mpirun`/`mpiexec`; scheduler file on shared FS for separate clients.                                                                                                                                                                                                        | Never; environment comes from batch/module/conda loading before `mpirun`.                                                                                                                                                                    | None.                                                                                                                                                                                                                                                                                                                                                                                  | None.                                                                                                                                                                                                                                                                                                            | `dask_mpi.initialize()` inside MPI-launched Python, or `mpirun -np N dask-mpi --scheduler-file ...`; `Client(scheduler_file=...)`.                                                                                                                                                                                      | Offline if MPI env and Python env are preloaded in allocation.                                                                                                                                                                                   | MPI launcher errors; Python import errors on compute nodes; no environment diagnostics.                                                                                                                                                                                                       |
| **Coiled**                                                                                                                | Client scans local Python env (conda/pip metadata, editable/local packages, `.py` files) and asks service to build remote equivalent; or uses named software env (conda/pip/container) or Docker image.                                                                                                                                   | Lazily on cluster creation by default; named envs built on first `create_software_environment` or on input change.                                                                                                                           | Package metadata/content; unchanged env cached ~24 h (new cluster launch faster). Named env: same inputs = no-op; changed inputs rebuild; running clusters do **not** update.                                                                                                                                                                                                          | Service-built environment artifact (docs: cluster downloads packages from source repos; blog describes mamba env packed into LZ4 tarballs in S3) or OCI image from user registry.                                                                                                                                | Coiled installs/mounts env and starts Dask workers in it.                                                                                                                                                                                                                                                               | Needs service/registry/source package access; not offline.                                                                                                                                                                                       | Rich docs on limitations (system packages not synced, unsolvable envs, missing build deps, no updates on running cluster); recommends fresh conda/venv; `force_rebuild`; clear "rebuild on restart" semantics.                                                                                |
| **Nextflow conda**                                                                                                        | Main Nextflow process (launch/login node) creates env; task script activates it on compute node.                                                                                                                                                                                                                                          | Lazily when first task requires env (not at parse time).                                                                                                                                                                                     | `CacheHelper` hash of directive content: local `.yml/.yaml` file text, explicit-file text, package string, remote YAML **URL string** (not fetched content), or existing prefix passthrough. Cache dir = `conda.cacheDir` / `NXF_CONDA_CACHEDIR` / `$workDir/conda`; path `env-<hash>`. No platform/arch in key (I) → unsafe to share across heterogeneous architectures.              | Conda prefix created with `conda/mamba/micromamba env create --prefix`. `env-<hash>` under cache dir.                                                                                                                                                                                                            | Task wrapper activates the prefix (docs: "created and activated when process is executed"); requires conda env layout.                                                                                                                                                                                                  | Pre-create/cache on shared FS; lockfile `.txt @EXPLICIT` skips solver; docs note subsequent runs reuse cache if cacheDir stable. `NXF_OFFLINE` only prevents repo/plugin downloads, not env creation.                                            | Error includes command, status, and captured output (`Failed to create Conda environment ...`); deletes failed prefix; FileMutex wait message + timeout (`conda.createTimeout`, default 20 min); rejects remote/object-store workdir cache path with clear IOException.                       |
| **Nextflow containers** (Apptainer/Singularity, similar Charliecloud/Sarus/Shifter)                                       | Nextflow resolves image on launch host: local path → `libraryDir` → `cacheDir`; pulls if absent (requires runtime on launch host; compute node needs runtime to exec).                                                                                                                                                                    | Lazily on first task needing image.                                                                                                                                                                                                          | Cache filename from image URL (`simpleName`: strip scheme, replace `:`/`/` with `-`, `.img`/`.sif`); no digest (I: mutable tags stale until cache cleared). Pull under `.name.lock`, temp file then atomic move.                                                                                                                                                                       | SIF/img file in mutable `cacheDir`; read-only images in `libraryDir`; local `.sif` path passthrough. Default `$workDir/{apptainer,singularity}`; docs recommend shared `NXF_APPTAINER_CACHEDIR`.                                                                                                                 | `apptainer exec`/`singularity exec` in `.command.run` with automatic binds (requires `user bind control`), auto mounts disabled since 23.10; symlinks must be in same dir for container visibility.                                                                                                                     | Pre-pull to `libraryDir`/shared cache or reference local SIF; avoid network on compute nodes. `ociAutoPull` default false keeps pulling on launch side.                                                                                          | Pull error includes command, status, stderr, hint to increase `pullTimeout`; warning if cacheDir undefined (suggests `NXF_*_CACHEDIR`); missing image/library errors clear.                                                                                                                   |
| **Nextflow Wave / Fusion**                                                                                                | Wave (SaaS or self-hosted) builds/augments/mirrors containers from Dockerfile/conda/pixi/lock/etc.; Nextflow receives image URI. Fusion provides POSIX layer over object store inside container (cloud batch/k8s, license).                                                                                                               | Lazy on task request; Wave computes build ID and reuses existing image; builds async in background, pull waits (proxy) or fails fast (freeze/mirror before build done).                                                                      | 16-char build ID from container file, conda env file, target platform, target repo, build context, container config; identical inputs reuse; ephemeral images kept ~7 days (hosted Wave; docs also mention 90 days CDN / token TTL); freeze pushes stable registry tag; no local cache unless configured.                                                                              | OCI image in registry (Wave build repo or your registry; SIF via `oras://` for Singularity/Apptainer freeze).                                                                                                                                                                                                    | Standard container runtime pulls returned URI; SIF `oras://` pulled by Singularity/Apptainer.                                                                                                                                                                                                                           | Not offline by default. Freeze/mirror + pre-pull gives offline runtime; Wave Lite self-hosted handles augmentation/inspection/auth but **not builds**; full self-hosted builds need AWS/EKS. Fusion is licensed and cloud-object-store oriented. | Build logs + errors; rate/memory/time limits (hosted: 3.6 GB build memory, 15 min default / 25 min freeze); security scanning can fail run; failed pull messages from runtime.                                                                                                                |
| **Snakemake conda**                                                                                                       | Main Snakemake process creates env (on launch/login node by default); job shell activates it on compute node.                                                                                                                                                                                                                             | Ahead of execution in `workflow.py` before scheduling, or explicitly with `--sdm conda --conda-create-envs-only`; only for envs present in DAG and shared-deployment assumptions.                                                            | MD5 of env YAML content + optional `.<platform>.pin.txt` + optional `.post-deploy.sh` + realpath(env prefix dir) + optional container image URL for non-containerized; containerized envs use content hash only. Prefix default `.snakemake/conda`, overridable `--conda-prefix`/`SNAKEMAKE_CONDA_PREFIX`; prefers legacy 8-char hash dir if present. Moving workdir invalidates envs. | Conda prefix `<prefix>/<hash>` with sibling `.yaml`/`.pin.txt`/`.post-deploy.sh`; `.env_setup_done` marker; failed/partial envs deleted.                                                                                                                                                                         | `source <conda base>/bin/activate '<env path>'; <cmd>` (inside `singularity exec` if container also used); `Conda()` constructor runs `conda info --json` in each job (I: compute node must have conda on PATH or in container). Blocks `R_LIBS`, `PYTHONPATH`, `PERLLIB`, `PERL5LIB` when conda env active by default. | `--conda-create-envs-only` prebuilds; shared `--conda-prefix` lets compute nodes reuse without internet. Still needs conda CLI for `conda info` at activation (I).                                                                               | Clear errors include env file, command, output; retries pin file then falls back to YAML with warning and hint to run `snakedeploy pin-conda-env`; partial env removal; missing conda gives actionable message; no cross-process env lock found (I: concurrent runs sharing prefix can race). |
| **Snakemake Apptainer / `containerize` / `containerized`**                                                                | Main process pulls image (if not local) into shared prefix; job runs `apptainer/singularity exec`; `--containerize` emits Dockerfile/Apptainer def with per-rule envs baked into `/conda-envs/<content_hash>`; `containerized:` directive uses that prebuilt image with no package download.                                              | Lazy pull before jobs for DAG images; build via `--containerize` is manual/CI step.                                                                                                                                                          | Image cache key = MD5(image URL string), path `<prefix>/<md5>.simg`; local path passed through; containerized env hash = env content hash (no prefix path/image URL); container image existence verified inside image via `[ -d '<env_path>' ]`.                                                                                                                                       | SIF `.simg` files under prefix; generated Dockerfile/`.def`; prebuilt OCI/SIF image for `containerized:`.                                                                                                                                                                                                        | `singularity/apptainer exec --home <cwd> --bind ... image sh -c '...'`; conda activation is done inside container by `singularity.shellcmd`; Apptainer propagates host env vars by default (unlike Docker) → `--apptainer-args '--cleanenv'` optional.                                                                  | Pre-pull on shared prefix or use local `.sif`/containerized image; compute nodes need apptainer runtime and shared image path; offline works afterward.                                                                                          | Clear error if apptainer/singularity missing or version too old (`>=1.0.0` apptainer / `>=2.4.1` singularity); pull failure includes stderr; containerized missing env gives specific "modified without containerizing again" hint with command; `--apptainer-prefix` path warnings.          |
| **Snakemake remote executors + shared FS/source deploy**                                                                  | Main process on submit/login node; executor plugin submits remote jobs that run Snakemake (or wrappers) on compute nodes. Shared FS assumptions drive env/source handling.                                                                                                                                                                | Envs created on main node if `software-deployment` shared; if excluded from `--shared-fs-usage`, inner remote job may re-run deployment on node (I from spawn args).                                                                         | Env/source cache keys as above; shared-FS settings (`--shared-fs-usage` choices: input-output, persistence, software-deployment, software-deployment-cache, source-cache, sources, storage-local-copies, none) control which parts are assumed shared.                                                                                                                                 | Source archive uploaded to default storage provider as `snakemake-workflow-sources.<checksum>.tar.xz` only when `sources` not shared, `--job-deploy-sources` enabled (CLI default false), executor `can_transfer_local_files` false, storage plugin present; remote job fetches/verifies via `--deploy-sources`. | Remote job executes commands with shared paths or container/conda prefixes; Slurm plugin uses non-interactive `sh` (no `.bashrc`/`$ENV` unless `--precommand '. $ENV'`).                                                                                                                                                | Offline if shared env/source/image paths are on shared FS; otherwise on-node env creation needs network/cache (common failure mode).                                                                                                             | SLURM plugin preserves failed job logs for 10 days, deletes successful logs by default; `--show-failed-logs`; clear submission errors from plugin; shared FS mismatches often surface as "missing file"/env re-creation on node.                                                              |
| **Apptainer/Singularity (standalone HPC runtime)**                                                                        | User/admin installs runtime on nodes; user builds/pulls SIF on build/login host; compute node only executes. No build service.                                                                                                                                                                                                            | Manual (`apptainer pull`/`build`), or runtime auto-pull if URL passed at exec (avoid on compute).                                                                                                                                            | Cache content-hash addressed under `APPTAINER_CACHEDIR` (per-user; default `$HOME/.apptainer/cache`), but `apptainer pull docker://...` output SIF is **not byte-identical** across pulls (metadata dates differ) — hash SIF yourself for content key. No ref→digest refresh in path.                                                                                                  | Single-file read-only SIF (squashfs); sandbox dir; OCI archive; docker/OCI pull. `APPTAINER_TMPDIR` needed on disk for build.                                                                                                                                                                                    | `apptainer exec [--cleanenv] [--containall/--no-home] [--bind ...] image.sif <cmd>`; or `apptainer run`; `--fakeroot` for unprivileged builds; `--mpi`/host MPI compatibility.                                                                                                                                          | Excellent once SIF is on shared FS: no daemon/root/network. Build requires network/registry (or `docker-archive`/local image).                                                                                                                   | Fatal errors for architecture mismatch, missing image, read-only filesystem writes; docs describe troubleshooting (read-only root, `--contain`, `--cleanenv`, tmpfs size).                                                                                                                    |
| **Enroot + Slurm/Pyxis**                                                                                                  | User imports Docker image to `.sqsh` (`enroot import`) and/or `enroot create` per-user sandbox; Pyxis SPANK plugin lets `srun`/`sbatch` use `--container-image` transparently on compute nodes.                                                                                                                                           | Manual `enroot import` then `create` (or Pyxis imports on first use/caches).                                                                                                                                                                 | Enroot cache/per-user data under XDG paths (`ENROOT_CACHE_PATH`, `ENROOT_DATA_PATH`, `ENROOT_RUNTIME_PATH`); Pyxis layer cache/sharing across users is a plugin feature; no content key for user-level `enroot create` names beyond image name.                                                                                                                                        | `.sqsh` SquashFS image; per-user unpacked sandbox directory; Pyxis can mount `.sqsh` path directly (`--container-image=/path/file.sqsh`).                                                                                                                                                                        | `enroot start [--rw] name cmd` or Pyxis `srun --container-image=... [--container-mounts=...] [--no-container-mount-home] [--container-env=...]`.                                                                                                                                                                        | Good if `.sqsh`/SIF is on shared FS and Pyxis/Enroot installed on nodes; no network at run.                                                                                                                                                      | Requires Enroot >=3.1.0 and Pyxis compiled against exact Slurm release (version mismatch blocks plugin load); import/start errors from runtime; admin dependency.                                                                                                                             |
| **Charliecloud**                                                                                                          | Fully unprivileged user namespaces; `ch-image` builds from Dockerfile into per-user storage; `ch-convert` converts formats; `ch-run` runs on compute nodes.                                                                                                                                                                               | Manual builds/imports on build node; Nextflow integration is marked experimental.                                                                                                                                                            | Build cache is Git-based, layer-free; image reference is path/name; no remote registry locking/cache metadata built in.                                                                                                                                                                                                                                                                | Directory/flat image, SquashFS (`.sqfs`), tar; SquashFS recommended on Lustre/shared FS to avoid metadata storms.                                                                                                                                                                                                | `ch-run [--join] [--cd ...] [-b src:dst] image -- cmd`; no root/daemon/setuid.                                                                                                                                                                                                                                          | Good for offline/shared FS if image is pre-converted to SquashFS; build needs base layers/network.                                                                                                                                               | Runtime/namespace errors; docs warn directory images + storage on Lustre; MPI needs compatible PMI/MPI or injection.                                                                                                                                                                          |
| **Spack + containerize**                                                                                                  | Spack package manager is installed on HPC (or in container); `spack.yaml` + `spack.lock`; env is symlink view into global install tree; `spack containerize` generates Dockerfile/Singularity definitions; `spack buildcache push` exports OCI layers; Nextflow has first-class `spack` directive; Snakemake uses env modules, not Spack. | Manual `spack env create/install` (hours from source) or prebuild; Nextflow `spack` directive lazily creates env on launch node; docs recommend prebuilding.                                                                                 | Spack concretization lock (`spack.lock`) pins spec hashes; Spack buildcache content-addressed; Nextflow caches Spack env by `spack.cacheDir`/`NXF_SPACK_CACHEDIR` + content (source: likely directive content; no platform in key, I).                                                                                                                                                 | Spack install tree + symlink view; env dir under `spack.cacheDir`; container image built by `spack containerize`/`buildcache push`; Nextflow detects existing env dir as cache.                                                                                                                                  | `spack env activate`/generated `activate.sh`; container entrypoint sources activation script; Nextflow wraps task to activate.                                                                                                                                                                                          | Prebuild on shared FS/container; Spack mirrors/buildcache can serve offline; building from source needs compiler/network (unless buildcache).                                                                                                    | Long build times; compilation failures; docs recommend prebuild/stub; Nextflow requires `spack.yaml` extension; no fine-grained config in Nextflow.                                                                                                                                           |
| **conda-pack**                                                                                                            | Packs an existing conda prefix into a relocatable archive; user unpacks on target and runs `conda-unpack`.                                                                                                                                                                                                                                | Manual/CI pack step; no solver/lockfile integration.                                                                                                                                                                                         | Archive is your own artifact; no built-in content-addressed cache or platform tagging.                                                                                                                                                                                                                                                                                                 | `.tar.gz`/`.tar.bz2`/zip (and optional single executable); unpack to target prefix and run `conda-unpack`.                                                                                                                                                                                                       | `source <prefix>/bin/activate` / `./env/bin/python` (after `conda-unpack` to rewrite prefixes).                                                                                                                                                                                                                         | Good offline relocator when source and target OS match and target arch/ABI compatible; no network.                                                                                                                                               | Requires conda + package cache at pack time; caveats: OS must match; once unpacked + `conda-unpack` cannot relocate again; not for archived old envs; failures from prefix rewriting/script shebangs.                                                                                         |

### 1.2 Code/workdir sync matrix (supplement)

| System                                | Code sync behavior                                                                                                                                                                                            | Notes / failure modes                                                                                                                                                                                                          |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Dask `SSHCluster`                     | None. Remote processes run in their login/cwd; code must exist on remote FS or be uploaded with plugins.                                                                                                      | CWD and `sys.path` come from remote login shell/Python; local project path not mirrored.                                                                                                                                       |
| Dask `UploadFile` / `UploadDirectory` | Payload embedded in plugin, sent via scheduler; snapshot at registration time.                                                                                                                                | No gitignore, no change detection after registration, no delete/unregister of files on worker, no cleanup; `UploadDirectory` snapshot includes `.venv` etc. unless custom `skip`; default not importable from task (our test). |
| Dask-jobqueue                         | None; jobs run with shared FS path assuming same workdir.                                                                                                                                                     | `job_script_prologue` can `cd`/copy/sync manually; not managed.                                                                                                                                                                |
| Nextflow (any executor)               | Task inputs staged/symlinked into per-task `workDir/<hash>`; project scripts and `.command.sh`/`.command.run` written there; code must be visible via shared `workDir` or container image/Wave build context. | Slurm executor submits `.command.run` from task dir on shared FS. Cloud/object-store workdirs need Fusion/cloud cache.                                                                                                         |
| Snakemake                             | Default shared FS project/workdir; source archive upload only with non-shared `sources` + `--job-deploy-sources` + storage plugin.                                                                            | Remote jobs are spawned Snakemake processes; no git-aware local-to-remote sync.                                                                                                                                                |
| Apptainer/Enroot/Charliecloud         | Code is either bind-mounted from shared FS or copied into image; container image is immutable.                                                                                                                | Bind path visibility inside container is explicit/implicit (`cwd` auto-bound by Apptainer; symlink caveats).                                                                                                                   |

______________________________________________________________________

## 2. Detailed notes

### 2.1 Dask distributed / `SSHCluster`

**Versions studied:** installed `distributed 2026.1.0`, `dask 2025.12.0`; docs
`docs.dask.org/en/latest/deploying-ssh.html`,
`distributed.dask.org/en/stable/plugins.html`, `api.html`; source
`.venv/Lib/site-packages/distributed/{deploy/ssh.py,deploy/spec.py,nanny.py,diagnostics/plugin.py,client.py,cli/dask_spec.py,cli/dask_worker.py,versions.py}`.

#### Launch model `[Observed: ssh.py]`

- `SSHCluster(hosts, connect_options, worker_options, scheduler_options, worker_class="distributed.Nanny", remote_python=None, **kwargs)`
  returns a `SpecCluster`.
  - `hosts[0]` is scheduler; `hosts[1:]` are workers. Each worker entry is one `Worker`
    process wrapper hosting a `worker_class` (default `Nanny`). Multiple workers per
    host require repeating host entries.
  - `connect_options`: dict shared by all hosts, or list per host, passed to
    `asyncssh.connect()`. Docs suggest `known_hosts=None` in examples (weak host
    verification; only safe for tests/trusted networks).
  - `worker_options` / `scheduler_options` dicts become the `**opts` passed to the
    remote class (`Nanny`/`Worker`/`Scheduler` or `worker_class`). For Nanny, this
    includes `env`, `nthreads`, `memory_limit`, `local_directory`, `preload`, etc.
  - `remote_python`: string or per-host list; default is `sys.executable` **as seen on
    the client machine**, not resolved on the remote host. This is a major failure mode
    when client and remote have different Python locations (e.g. Windows/macOS client vs
    Linux HPC, or a login node venv path not present on compute nodes).
  - `worker_class`: string class imported on the remote via `import_term` in
    `distributed/deploy/spec.py` / `init_spec`. Must be importable by the chosen
    `remote_python`; e.g. `dask_cuda.CUDAWorker` requires `dask-cuda` there.
- Remote command construction:
  - Unix:
    `env DASK_INTERNAL_INHERIT_CONFIG="<serialized dask.config.global_config>" <remote_python> -m distributed.cli.dask_spec <scheduler> --spec '<json spec>'`
  - Windows branch uses `cmd /c ver` and `set ... &&`.
  - Worker spec injects `{"cls": worker_class, "opts": {...worker_options}}` for each
    worker index.
- Readiness: wrapper reads remote stderr lines until `"worker at"` / `"Scheduler at:"`
  appears; logs lines with `logger.info`; if a line is empty (`not line.strip()`) raises
  `Exception("Worker failed to start")` — including in the `Scheduler` class (copy/paste
  string). No timeout around this loop. `[Observed: ssh.py]`
- `DASK_INTERNAL_INHERIT_CONFIG`: read by `dask.config.collect_env()` on remote; carries
  config loaded from config files/env vars and the current `dask.config.global_config`
  (our test showed a `dask.config.set(...)` value is present in `global_config` while
  the context is active). It does **not** carry arbitrary local OS environment
  variables; `DASK_*` env vars on the remote are also parsed, and
  `distributed.nanny.environ` / `pre-spawn-environ` config keys configure the Nanny's
  worker subprocess env. `[Observed: dask/config.py, distributed/nanny.py, exp_dask.py]`
- No environment discovery/provisioning, no `module load`, no prologue/activation hook,
  no file sync, no package lock detection, no remote validation.
  `[Observed: absence in ssh.py]`
- `SSHCluster` can pass a custom `worker_class` that runs in Python, so a custom Nanny
  subclass could theoretically perform checks/setup before spawning workers, provided it
  is importable by `remote_python` and distributed is already working. `[Inference]`
- Because `remote_python` is string-concatenated into a shell command without
  quoting/argument separation (`" ".join([set_env, self.remote_python, "-m", ...])`), a
  string containing spaces could act as a command prefix (e.g.
  `apptainer exec img python`), but this is **undocumented and fragile**; prefer a
  generated wrapper script on remote/shared FS or a real environment Python path.
  `[Observed code; inference on workaround risks]`

#### Config / env propagation into Nanny and Worker `[Observed: nanny.py + exp_dask.py]`

- `Nanny.__init__(..., env=None, worker_class=None, ...)`:
  - `self.pre_spawn_env = _get_env_variables("distributed.nanny.pre-spawn-environ")`;
    default config in `distributed.yaml` includes `MALLOC_TRIM_THRESHOLD_=65536`,
    `OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`, `OPENBLAS_NUM_THREADS=1`; adds
    `PYTHONHASHSEED=6640` if unset/0.
  - `self.env = merge(pre_spawn_env, _get_env_variables("distributed.nanny.environ"), explicitly-passed env)`
    (stringified). `pre_spawn_env` is applied with `os.environ.update(...)` in the Nanny
    before spawning; regular `env` is passed to the worker subprocess.
  - Worker subprocess is a `multiprocessing` process via
    `distributed.process.AsyncProcess` using the same Python executable as the Nanny; no
    separate interpreter switch.
  - Our LocalCluster experiment (Windows):
    - `worker_options/Environ` plugin `Environ({"MY_ENV_TEST": "env-plugin-value"})`
      restarted the worker (`distributed.nanny - WARNING - Restarting worker`) and
      `os.environ` on the new worker contained the value.
    - `local_directory` for worker was `...\dask-scratch-space\worker-fs5sasl8`; cwd was
      inherited from the client process (`...\systems\dask_exp_...`), because local
      cluster ran in same cwd.
  - `[Inference]` On `SSHCluster`, the Nanny process itself still needs Python +
    distributed; setting Nanny `env`/plugins cannot repair a missing interpreter,
    missing `distributed`, or missing shared libraries at Nanny startup. Compute nodes
    often do not source `.bashrc`/`.profile` in non-interactive SSH; modules/conda path
    setup must be inside a wrapper script or absolute paths.

#### Code / dependency uploads & plugins `[Observed: plugin.py, client.py, exp_dask.py]`

- `Client.upload_file(filename, load=True)`:
  - Registers `SchedulerUploadFile` (feeds scheduler's `upload_file`) and `UploadFile`
    worker plugin under `name = filename + str(uuid.uuid4())`; synchronous.
  - `Worker.upload_file` puts bytes in worker's `local_directory` and (with `load=True`)
    adds that directory to `sys.path`. Our test confirmed `single_mod.py` existed in
    worker `local_directory` and that directory was at `sys.path[0]`; `UploadFile`
    handles `.py`, `.egg`, `.zip`.
  - It does not upload directories; no dependency resolution, no version pinning, no
    cleanup, no reuse across sessions. Every call embeds base64/pickle bytes through the
    scheduler.
- `UploadDirectory(path, restart_workers=False, update_path=False, skip_words=(".git",".github",".pytest_cache","tests","docs"), skip=lambda fn: ext==".pyc", mode="workers")`:
  - Subclasses `SchedulerPlugin`; **zips the directory in `__init__` on the client**
    using `os.walk` (no .gitignore; includes untracked, ignored, `.venv`, data files
    unless matching skip words/predicate).
  - Archive names include the top directory name relative to `path/..` (e.g.
    `myproj/pkg/mod.py`).
  - On start, sends a `_UploadDirectoryNannyPlugin` to all nannies (and optionally
    extracts on scheduler for `mode` `all`/`scheduler`). Nanny plugin `setup` extracts
    into **`nanny.local_directory`**, not worker `local_directory`, and if
    `update_path=True` inserts `<nanny.local_directory>/<path>` into the nanny's
    `sys.path` (not running worker's) and restarts workers only if
    `restart_workers=True`.
  - Observed experiment: after `client.register_plugin(UploadDirectory(proj))`, the zip
    extracted to `C:\Users\...\Temp\dask-scratch-space\myproj` (nanny scratch root),
    while `dask_worker.local_directory` was `...\dask-scratch-space\worker-fs5sasl8`.
    `os.path.exists(worker.local_directory/myproj)` was `False`; `import pkg` raised
    `ModuleNotFoundError`; `worker.local_directory` was not where files lived. (On a
    real scheduling cluster, nanny and worker likely share the same host scratch root,
    but this still puts code under nanny scratch, not project cwd, and does not make
    `pkg` top-level importable.)
  - No incremental update/change detection after registration; files deleted locally
    remain remotely; no cleanup; could be huge over WAN/SSH.
- Worker plugin lifecycle:
  - `Client.register_plugin(plugin)` dispatches
    `WorkerPlugin`/`NannyPlugin`/`SchedulerPlugin`; scheduler records and applies to
    current and future workers/nannies. `setup(worker)` runs on connect/registration,
    `teardown(worker)` on worker close/removal; runs in worker main thread (warning in
    docs: slow setup blocks worker).
  - Plugin instances are pickled (`distributed.protocol.pickle.dumps`);
    classes/functions must be serializable (cloudpickle for local classes works, but
    importing dependencies on worker requires them already present).
  - Our test with a `WorkerPlugin.setup` raising `RuntimeError("boom during setup")`:
    `client.register_plugin(Boom())` raised `RuntimeError: boom during setup` in the
    client, while worker logged "failed to setup" traceback. So registration errors are
    surfaced synchronously for existing workers (for future workers, likely
    logged/worker fails to start/connects without plugin — see open questions).
  - Built-in `InstallPlugin`/`PipInstall`/`CondaInstall`: `PipInstall` writes a temp
    requirements file and runs `[sys.executable, -m, pip, install, ...]` **on the
    worker**; `CondaInstall` calls conda Python API on the worker; `restart_workers`
    defaults False, only works if Nanny present. Docs explicitly say "including
    libraries in the worker environment or image" preferred; intended for
    experimentation/debugging.
  - `Environ` NannyPlugin sets `nanny.env.update(...)` and `restart=True`, which
    restarts the worker process; Nanny itself already running. Useful for adding env
    vars to workers, not for changing interpreter.
- Version checks: `distributed/versions.py` checks scheduler-relevant packages `dask`,
  `distributed`, `cloudpickle`, `tornado`, `toolz`, `lz4`, `python` (excludes
  `msgpack`); `Client` connection emits `VersionMismatchWarning` with a table of
  source/scheduler/worker versions, but does not block.
  `[Observed: versions.py, client.py]` Incompatible protocol/import errors can still
  cause startup failures. `[Inference]`

#### Implications for #246 `[Inference]`

- SSHCluster cannot be a provisioning layer by itself; at best it can consume an
  already-working environment selected by `remote_python` (shared env path or wrapper
  script) and then apply code via a Nanny/Worker plugin.
- Code sync must happen **before** tasks import project modules; either (a)
  upload/extract and set `PYTHONPATH`/cwd during Nanny/worker setup before scheduling
  tasks, and restart/ensure workers see it, or (b) materialize code on shared FS before
  cluster start and pass path via `worker_options["env"]["PYTHONPATH"]` / config.
  `UploadDirectory` is not sufficient.
- Preflight validation should occur before creating the cluster: SSH connectivity,
  `remote_python -c "import sys, distributed; ..."`, `distributed`/`dask` versions,
  import of `worker_class`, existence/writability of cache/local directories, arch/OS
  match, and lockfile platform support. This turns opaque `"Worker failed to start"`
  into actionable errors.
- Do not call `SSHCluster` with default `remote_python` on a heterogeneous setup;
  defaulting to local `sys.executable` will almost always be wrong when client is
  macOS/Windows/dev machine. Require/derive remote Python explicitly.

______________________________________________________________________

### 2.2 Dask ecosystem deployers

#### dask-jobqueue 0.9.0 `[Observed: docs + dask_jobqueue/core.py]`

- `JobQueueCluster` runs a local `Scheduler` in the client process, and each worker job
  is a separate batch job. `SLURMCluster` (`sbatch`), PBS, SGE, LSF, HTCondor, Moab, OAR
  variants share `Job` base.
- Job script template:
  ```
  <shebang>
  <#SBATCH header directives>
  <job_script_prologue lines>
  <python> -m distributed.cli.dask_worker <scheduler address> --name ... --nthreads ... --memory-limit ... --nanny ... [extra args]
  <job_script_epilogue lines>
  ```
- `python` default = `sys.executable` (same local-path pitfall as SSHCluster);
  `worker_command` default `distributed.cli.dask_worker`; `nanny=True` default;
  `processes` splits job into multiple worker processes; `job_script_prologue` (formerly
  `env_extra`) is the documented place for `module load`, `source venv/bin/activate`,
  `cd /path`; `job_extra_directives` for scheduler flags; `job_directives_skip` to drop
  unsupported generated lines.
- No env solving/creation/caching, no project code sync; docs assume shared FS and
  user-managed environment. `job_script()` prints generated script for debugging;
  `print(cluster.job_script())` is the recommended diagnostic.
- Failures: `_call` raises `RuntimeError` with exit code, full command, stdout, stderr;
  job ID parse errors show command output and expected regex. Worker startup failures
  after submit surface via Dask scheduler logs/worker timeout;
  `worker_extra_args=["--lifetime", "55m", "--lifetime-stagger", "4m"]` recommended with
  walltime/adapt to avoid `KilledWorker`.
- Lesson: the **generated batch-script abstraction** is simple and portable: header +
  prologue + activation + worker command + epilogue, with user-controlled activation
  lines (`job_script_prologue`) and a way to print the script for debugging. Good model
  for pytask's Slurm executor.

#### dask-cloudprovider 2025.9.0+5 `[Observed: docs]`

- `FargateCluster`, `ECSCluster`: run scheduler/worker tasks from a Docker image
  (`image`, default `daskdev/dask:latest` or RAPIDS for GPU); `environment` dict for ECS
  tasks supports `EXTRA_CONDA_PACKAGES`, `EXTRA_PIP_PACKAGES`, `EXTRA_APT_PACKAGES` for
  the default image (runtime bootstrap, not reproducible/lock-based).
  `EC2Cluster`/`AzureVMCluster` launch VMs running Docker (`docker_image`), with
  `worker_command`, `env_vars`; custom AMI/VHD + `bootstrap=False` avoids runtime Docker
  install.
- No lockfile detection, no package sync, no cache keying beyond Docker image reference;
  docs recommend building/pinning package versions in custom image and mention exporting
  `conda list --export` to reproduce in Dockerfile.
- Lesson: even cloud-native Dask defer to Docker image as the environment contract;
  "extra packages" env vars are convenient but lockfile-unfriendly (non-reproducible,
  slow, network-dependent at boot).

#### dask-mpi `[Observed: docs]`

- `dask_mpi.initialize()` runs scheduler/workers inside an MPI program
  (`mpirun -np 4 python my_client_script.py`), or
  `mpirun -np 4 dask-mpi --scheduler-file ~/dask-scheduler.json`; client connects via
  scheduler file on shared FS.
- Environment is whatever `mpirun` launches (modules/conda loaded in job allocation); no
  per-task env, no creation/caching/sync. Good for single-allocation HPC runs where all
  processes share one env; poor fit for heterogeneous per-task environments (the
  pytask-parallel problem).

#### Coiled `[Observed: docs, blog 2023-02-23]`

- Default **Package Sync**:
  - Scans local Python environment (conda + pip packages, non-Python conda packages,
    editable/local packages, `.py` files in working directory) and emulates it remotely;
    cluster downloads packages directly from their sources, not from the client (except
    local deps).
  - "If you don't change any packages locally, re-launching a cluster using the same
    environment is faster for the following 24 hours as we cache your environment."
  - Limitations (docs): system packages (apt/brew) not synced; running clusters don't
    update; unsolvable environments fail; packages lacking PEP 517 build requirements
    fail. Recommends fresh conda/venv.
  - Named manual environments:
    `coiled.create_software_environment(name=..., conda=/pip=/container=...)`; conda
    spec (list/dict/environment.yml), pip (list/requirements.txt), or Docker image (must
    include `dask` + `distributed`; `use_entrypoint=False` to bypass entrypoint). Same
    inputs -> no-op; changed inputs -> rebuild and future clusters use new env; running
    clusters must be closed/restarted; `force_rebuild=True`.
  - Docker verification tip: run
    `python -m distributed.cli.dask_spec --spec '{"cls":"dask.distributed.Scheduler","opts":{}}'`
    inside container; failure shows exact
    `ModuleNotFoundError: No module named 'distributed'`.
- Architecture blog (Coiled 0.4, Feb 2023): dropped Docker build/push/pull (bzip2 slow,
  ~8 min); instead mamba solve on big builder, pack env into LZ4-compressed tarballs
  uploaded to S3, stream/extract directly on cluster; cluster start ~1–2 min; env builds
  cached; `conda`/`mamba` envs must keep same filesystem path to be relocatable (Coiled
  controls path).
- Lesson for #246 UX: zero-config default (detect local env/lock), fast cached reuse,
  explicit escape hatches (named env, container), clear limitation docs, and
  "environment changes require restarting workers/cluster" semantics.

______________________________________________________________________

### 2.3 Nextflow

**Docs versions:** current Nextflow docs (accessed 2026-12-28; references features from
23.04 through 27.04). Source inspected from `nextflow-io/nextflow` `master`:
`CondaCache.groovy`, `SingularityCache.groovy`, `ApptainerCache.groovy`,
`SlurmExecutor.groovy`.

#### Conda environments `[Observed: Nextflow conda docs, CondaCache.groovy, config conda docs, issue #6140]`

- Directive forms:
  - package names: `conda 'bwa=0.7.15 bioconda::samtools'`; default channels since 26.04
    are `conda-forge,bioconda`; override `conda.channels`.
  - environment YAML `.yml`/`.yaml` (including pip section; `pip` must be listed as
    dependency).
  - plain `.txt` package list (one package per line).
  - conda explicit lock file `.txt` containing `@EXPLICIT` within first 20 lines
    (generated by `conda list --explicit > spec-file.txt` or
    `micromamba env export --explicit`); package URLs + optional MD5 hashes.
  - existing conda env prefix path (contains `/`) — no creation, just used.
- Enable via `conda.enabled = true`, `-with-conda`, or `NXF_CONDA_ENABLED=true`.
  Requires conda/mamba/micromamba on launch host; `conda.useMamba` /
  `conda.useMicromamba` (mutually exclusive), `conda.createOptions`,
  `conda.createTimeout` (default 20m).
- Cache (`CondaCache.groovy`):
  - Cache dir resolution: `conda.cacheDir` > `NXF_CONDA_CACHEDIR` > `$workDir/conda`.
    Error if path is not default POSIX filesystem: "Cannot store Conda environments to a
    remote work directory -- Use a POSIX compatible work directory or specify an
    alternative path with `conda.cacheDir`".
  - Env path: `getCacheDir().resolve("env-$hash")`, where
    `hash = CacheHelper.hasher(content).hash().toString()`.
  - Content selection: local YAML file text; explicit file text; package spec string;
    **remote YAML URL string** (hash of URL, content not fetched)
    `[Observed code; inference: mutable URL won't invalidate]`; existing prefix returns
    itself.
  - No platform/architecture in hash -> sharing one cache dir across mixed amd64/arm64
    nodes would alias environments and break `[Inference from source]`.
  - Symlink/prefix naming fixed as `env-*`; no human-readable rule/process name.
- Creation (`createLocalCondaEnv0`):
  - YAML:
    `conda env create [--yes for mamba/micromamba] --prefix <prefix> --file <abs env file>`
    (remote URL supported directly).
  - explicit file:
    `conda create ... --yes --quiet --prefix <prefix> --file <abs lock file>`.
  - package string: `conda create ... --prefix <prefix> -c <channel>... <string>`.
  - Wrapped in `synchronized(condaLock)` inside JVM (Conda parallel corruption
    workaround, issues #4233/#13037), plus filesystem `FileMutex` at
    `<cacheDir>/.env-<hash>.lock` for cross-process locking (wait message, timeout,
    error message).
  - On any failure: `prefixPath.deleteDir()` to avoid corrupt env; then throw
    `IllegalStateException` with command/status/stderr indent. Logs "Creating env using
    conda: ... [cache ...]" and `conda env create complete`.
  - `getLazyImagePath` memoizes prefix creation per env path in `condaPrefixPaths`;
    `computeIfAbsent` on lazy value prevents duplicate creation within one JVM.
- Concurrency bug history (#6140, May–June 2025, versions 24.10.5/25.05.0-edge):
  - A previous change keyed cache by parallel `(content hash, path hash)` to avoid
    `OverlappingFileLockException` when same content existed at two paths; Seqera
    Platform copies pipelines into a new `.nextflow/pipelines/<id>/...` path each
    launch, so path hash changed every run -> conda env recreated every run.
  - In the reproduced fix attempt, two workflows starting concurrently created same env;
    second waited on lock, then after first finished it still tried
    `conda env create --prefix <existing>` and failed
    `CondaValueError: prefix already exists`; fix rechecks directory existence after
    acquiring lock (PR #6166) and reverted to content-only hash. Current source has
    `if( prefixPath.isDirectory() ) return prefixPath` inside both outer and locked
    creation paths.
- Failure UX: command + status + captured output, timeout hint; lock wait message tells
  user another instance is creating env; failed env deleted; `conda.env create` timeout
  configurable.
- Offline: explicit `.txt` lock avoids solving (package URLs still need package files
  unless cached); pre-created env in shared cache + `cacheDir` works without network;
  `NXF_OFFLINE=true` only prevents downloading/updating remote projects/plugins (and
  version check), it does **not** stop conda/container pulls — need pre-populated
  caches/registries. `[Observed: env-vars docs]`

#### Containers (Apptainer/Singularity/Charliecloud) `[Observed: docs, SingularityCache.groovy, ApptainerCache.groovy]`

- `container` directive per process, or `process.container` config; runtime enabled with
  `apptainer.enabled=true` / `-with-apptainer` / `NXF_APPTAINER_*`. Apptainer requires
  `apptainer` on execution nodes; docs state pulling remote images "requires Apptainer
  in the launch environment, not on the compute nodes" — because Nextflow resolves/pulls
  on launch host by default.
- Resolution order: if specified container name is an existing local file path, use it;
  else check `libraryDir` (read-only catalog) then `cacheDir` (writable); else pull.
  `file:///abs/path.sif` forces local only; `docker://`, `shub://`, `docker-daemon://`,
  `oras://` supported via runtime.
- `SingularityCache` internals:
  - `cacheDir`: config `apptainer.cacheDir`/`singularity.cacheDir` >
    `NXF_APPTAINER_CACHEDIR`/`NXF_SINGULARITY_CACHEDIR` > `<runtime>_PULLFOLDER` >
    `$workDir/{apptainer,singularity}` (if workDir is remote non-local FS, falls back to
    local app cache dir). Warns if cacheDir not explicitly defined:
    `"cache directory has not been defined -- Remote image will be stored in the path ... Use NXF_..._CACHEDIR"`.
    Creates dirs if missing; errors if path is file/wrong permissions.
  - `libraryDir`: config `apptainer.libraryDir`/`singularity.libraryDir` >
    `NXF_*_LIBRARYDIR`; must exist else `Missing ... library directory`. Docs: read-only
    repository checked before writable cache.
  - `simpleName(url)`: strips scheme (`docker://` etc.), replaces `:` and `/` with `-`,
    extension `.img` or `.sif` (if path ends `.sif` or contains `.sif:`). No digest
    incorporation.
  - `downloadContainerImage`: if library path exists -> return; if cache path exists ->
    return (no refresh of mutable tags); else `FileMutex` lock at
    `<cacheDir>/.<filename>.lock` with wait message ("Another Nextflow instance is
    pulling ...") and timeout `pullTimeout` (default 20m); inside lock recheck then
    `apptainer pull --name <tmp name> <url>` in cache dir, then
    `Files.move(tmp, target)` atomic rename; on failure delete temp; command error
    includes command/status/hint/message.
  - `ociAutoPull` (Apptainer, added 24.04) default false: when true, Apptainer runtime
    pulls OCI/Docker images itself on the node instead of Nextflow on launch host; docs
    warn to disable when building native SIF with Wave.
  - Apptainer auto-mounts host paths requires `user bind control`;
    `apptainer.autoMounts` false to disable; since 23.10 home directory not mounted by
    default (override `NXF_APPTAINER_HOME_MOUNT=true`); symlinked inputs must live in a
    bind-accessible host directory; `--cleanenv`/`apptainer.envWhitelist`/`env` controls
    env var propagation; `libraryDir`/`cacheDir` doc requires shared FS on clusters.
  - `apptainer.runOptions`/`engineOptions`, `resourceLimits` etc. advanced.
- Charliecloud Nextflow support: runtime `ch-run`, requires Charliecloud 0.28+, marked
  **experimental** / not recommended for production; pulls/converts Docker images to
  Charliecloud format; absolute path requires Charliecloud flat directory format.
  `NXF_CHARLIECLOUD_CACHEDIR`.

#### Spack `[Observed: Nextflow Spack docs, Spack container docs]`

- Added Nextflow 23.04; `spack` directive accepts package specs (`bwa@0.7.15`),
  `spack.yaml` env file, or existing env directory; `spack.enabled` / `-with-spack` /
  `NXF_SPACK_ENABLED`; cache `spack.cacheDir` / `NXF_SPACK_CACHEDIR` / default workdir;
  shared FS required; not supported with remote object-store workdir.
- Spack installs packages into its own directories; Nextflow env only contains symlinks
  (small); view enabled automatically; docs recommend prebuilding env outside Nextflow
  (`spack env create/activate/concretize/install`) or stub run; Nextflow does not allow
  fine-grained Spack configuration.
- Spack ecosystem: `spack.yaml` + `spack.lock` pin concretization; `spack containerize`
  emits Dockerfile or Singularity definition;
  `spack buildcache push --base-image ... --tag ...` exports installed packages as OCI
  image layers (one layer per dependency, efficiently shared; `--env-view` optional);
  `spack env activate --sh -d . > activate.sh` pattern.

#### Wave and Fusion `[Observed: Seqera Wave docs / Nextflow Wave docs]`

- Wave = container provisioning service; Nextflow integration via `wave.enabled=true` (+
  optional Seqera token); returns image URI; pipelines declare deps and Wave
  builds/augments/mirrors on demand.
- Build inputs: module `Dockerfile` (module `resources/` becomes build context; no host
  `ADD`/`COPY`), `conda` directive (package names, environment.yml, conda lock file),
  Singularity recipes, CRAN packages, raw Dockerfile/context, existing container
  augmentation. Conda build templates: `conda/micromamba:v2` default (multi-stage, emits
  `environment.lock`), `conda/micromamba:v2-fast` (layered ≤512 MB), `conda/pixi:v1`
  (Pixi, emits `pixi.lock`), `conda/pixi:v1-fast`, `conda/pixi:v1-lock` (installs from
  existing `pixi.lock` using `pixi install --frozen`, only default env, variables from
  original pixi.toml not applied). Build context files ≤1 MB each, dirs ≤10 MB; builds
  capped 3.6 GB memory, 15 min (25 min with freeze token).
- Build ID: 16-char checksum from container file, conda env file, target platform,
  target repo, build context, container config; identical inputs resolve to same URI;
  concurrent requests share one build. Ephemeral URI includes access token +
  `wave/build:<checksum>`; hosted Wave cleans hero images after ~7 days (docs elsewhere
  mention 90-day CDN cache; ephemeral token TTL 36 h / workflow-bound up to 48 h);
  default pull path is proxy through Wave. Freeze writes stable tag `<repo>:<checksum>`
  to your registry and returns direct registry URI; pulls bypass Wave; SIF freeze via
  `oras://`; mirror preserves digest in your registry.
- Self-hosted: **Wave Lite** (Docker Compose or Kubernetes) gives augmentation,
  inspection, private registry auth; **full Wave** (builds/freeze/mirror/scan) currently
  starts from Wave Lite on Amazon EKS + AWS build service; suitable for
  air-gapped/private sites needing local service, but full on-demand builds still need
  implementation from AWS/EKS (so for truly offline HPC, freeze/prebuilt image remains
  the answer). `NXF_DISABLE_WAVE_SERVICE` only for Fusion requirement;
  `wave.build.repository`/`cacheRepository` for storage/layers.
- Fusion: virtual POSIX filesystem over cloud object store (S3/GCS) for containerized
  tasks; requires container runtime/platform (Kubernetes, AWS/Azure/GCP Batch), Wave
  enabled, Fusion license; not a Slurm/SSH construct. Useful conceptually: environment
  in container + data via separate storage layer, avoiding shared-FS assumption.

#### Slurm execution and offline notes `[Observed: Nextflow Slurm docs, SlurmExecutor.groovy, env-vars docs]`

- Slurm executor `sbatch` each task from the launch directory; task work dir contains
  `.command.sh`, `.command.run`, `.command.out`/`.err`/`.log`;
  `SlurmExecutor.getSubmitCommandLine` returns `["sbatch", scriptFile.getName()]` unless
  Fusion is enabled, then pipes script via stdin. Directives include `-J` job name, `-o`
  task log, `--no-requeue`, `--signal B:USR2@30` (unless user sets `--signal`), `-c`
  CPUs, `-t` time, `--mem` or `--mem-per-cpu` (`executor.perCpuMemAllocation`), `-p`
  queue, `clusterOptions`, `-A` account. Status via `squeue`/`sacct`; `SLURM_CLUSTERS`
  for multi-cluster; no native multi-cluster support.
- Nextflow tasks run on compute nodes in task workdir; task inputs are staged/symlinked
  from shared FS; project binaries/scripts are copied into task dir or referenced via
  shared launch dir; no automatic upload to compute nodes unless using cloud object
  storage/Fusion/Wave container build context. `NXF_OFFLINE=true` prevents automatic
  downloading/updating of remote project repos and plugins; plugins must have pinned
  versions; it does **not** pre-populate container/conda caches.
- Air-gapped practical recipe `[Inference from docs]`: pre-pull containers to
  `libraryDir`/shared SIF path; pre-create conda envs or use explicit lock files +
  shared `conda.cacheDir`; ensure Nextflow + plugins installed offline
  (`NXF_PLUGINS_DIR`, pinned versions); use local SIF paths (`file:///...` or absolute
  path) and plain paths; avoid `docker://`/`https://` fetches in tasks; use
  `NXF_OFFLINE=true` for repo/plugins only after caches are populated.

______________________________________________________________________

### 2.4 Snakemake 9.27.2

**Sources:** docs `snakefiles/deployment.html`, `executing/cli.html`,
`executing/executors.html`, `executing/caching.html`, `snakefiles/storage.html`,
`project_info/faq.html`, SLURM plugin catalog page; installed sdist source
`snakemake/deployment/{conda.py,singularity.py,containerize.py}`, `workflow.py`,
`dag.py`, `spawn_jobs.py`, `shell.py`, `settings/types.py`, `cli.py`.

#### Conda environments `[Observed: deployment docs + conda.py]`

- `--sdm conda` / `--use-conda`; rule `conda: "envs/x.yaml"` or named env / absolute env
  path; `conda` directive relative to Snakefile; supports `script`, `notebook`,
  `wrapper`, `shell`; `run` directive's conda only affects `shell()` calls inside run
  block (docs say not usable with run block in FAQ, source handles special case).
- File-based env hash (`Env._get_hash`):
  - MD5(`env_file` content) + optional `.<platform>.pin.txt` content (explicit spec file
    format; tried first; if creation from pin fails, warning + hint to update pin with
    `snakedeploy pin-conda-env`, falls back to YAML) + optional `.post-deploy.sh`
    content.
  - If not containerized: also MD5 realpath of env dir (`_envs_dir`) and container image
    URL (if combined `conda + apptainer`).
  - Containerized env: hash = `content_hash` only (no path, no container image URL).
- Cache layout:
  - Default env dir `.snakemake/conda` relative invocation dir; override
    `--conda-prefix` or `SNAKEMAKE_CONDA_PREFIX` (absolute/expanded).
  - Candidate paths: `[hash[:8], hash, hash+"_"]`; picks existing legacy 8-char env if
    present, else full hash (or full hash on Windows-style no-shortcuts); containerized
    always full hash.
  - Stores `<env_path>.yaml`/`.pin.txt`/`.post-deploy.sh` copies alongside prefix so env
    directory is self-describing; writes sibling `.env_setup_done` marker.
  - If env dir exists without marker -> removes as incomplete and recreates; on
    `CalledProcessError` removes env dir and raises `CreateCondaEnvironmentException`
    with env file, command, output.
  - Post-deploy script runs with `$CONDA_PREFIX` via shebang interpreter or `sh`; docs
    warn about `R_LIBS_USER` etc.; Windows unsupported error.
  - Cleanup manual: `--conda-cleanup-envs`, `--conda-cleanup-pkgs tarballs|cache`; docs:
    "you need to clean up environments manually for now."
- Creation:
  - `conda env create --yes --quiet --no-default-packages --file <copied env file> --prefix <path>`;
    if pin file valid uses `conda create --file pin.txt`; if env archive exists (from
    `--archive`/create_archive, packages downloaded to
    `.snakemake/conda-archive/<content_hash>`) uses
    `conda create --prefix ... <downloaded package files>`.
  - With `--sdm conda apptainer`: runs conda commands *inside* the container image
    (pulling image first); env hash includes container image URL so changing image
    creates new env; at job runtime enters container then activates env. Docs: "both
    packages and OS controlled without creating specialized images."
  - `--conda-frontend mamba` deprecated in 9.27.2 source (warning: support deprecated;
    conda releases use libmamba; ignored and reset to conda). Docs still list
    conda/mamba; note version-specific.
  - Minimum conda version 24.7.1; requires `conda` on PATH (or inside container) and
    checks `type conda`, `conda --version`,
    `conda config --get channel_priority --json`; warns if channel priority not strict.
- Activation in job (`snakemake/shell.py`):
  - `Conda(container_img=..., prefix_path=conda_base_path).shellcmd(env, cmd)` returns
    `source <conda_base>/bin/activate '<env_path>'; <cmd>` (bash); inside
    `singularity.shellcmd` if container.
  - `Conda.__init__` always runs `conda info --json` (unless singleton already
    initialized in same process) to determine `conda_prefix` and `platform`.
    `[Observed source]` Thus a new compute-node Python process running the job still
    executes `conda info --json`; if `conda` is absent from non-interactive PATH (even
    with shared prebuilt env), activation fails. `orb` SLURM docs note non-interactive
    `sh` ignores `.bashrc`/`$ENV`; `--precommand '. $ENV'` needed.
    `[Observed source + docs; failure inference]`
  - Blocks `R_LIBS`, `PYTHONPATH`, `PERLLIB`, `PERL5LIB` in job env when conda active
    unless `--conda-not-block-search-path-envvars`.
- Offline/air-gapped:
  - `--sdm conda --conda-create-envs-only` creates all envs then exits; docs explicitly:
    subsequent runs with `--sdm conda` use local envs without internet.
  - Needs shared `--conda-prefix` path visible identically on all nodes; if
    `--shared-fs-usage` excludes `software-deployment`, remote spawned jobs may attempt
    local deployment on node (source passes deployment args; `conda_base_path` etc.
    conditional).
  - `--archive` creates self-contained workflow tarball (git-tracked files + inputs +
    conda env packages), platform-specific; but runtime archive workflow is separate
    from `--conda-create-envs-only`.
- Known pain points:
  - Moving working directory changes absolute env path -> all envs invalidated/recreated
    (explicitly intentional due RPATHs). Use stable absolute `--conda-prefix` shared
    path.
  - Env creation runs on login/launch node by default; heavy solver can trigger
    login-node policies (SLURM plugin docs mention `/usr/bin/time -v` and login-node CPU
    measurement; CCL blog warns login-node conda installs get killed).
    `--conda-create-envs-only` can be run in an interactive allocation or builder, but
    Snakemake still needs to find same prefix.
  - No cross-process lock around `Env.create` in inspected source (only `Conda`
    singleton lock in-process); two Snakemake runs sharing prefix can race creating same
    env `[Inference from source]` (same class of bug as Nextflow #6140).
  - Hash is MD5 (not cryptographic collision concern for cache naming but not content
    integrity); no file lock/checksum verification of existing env beyond
    `.env_setup_done`; corrupted/modified env after marker is not detected.
  - Activation requires `conda` CLI on compute node (`conda info`) as above; not pure
    offline/self-contained unless using `containerized:` or avoiding conda.
  - Manual cleanup; stale envs accumulate; no `--conda-prefix` GC interaction with
    concurrent runs.
  - `--shared-fs-usage` complexity: misconfigured assumptions lead to files/envs not
    found on compute nodes or duplicated on-node env creation.
  - Docs note `--sdm` CLI choices only `apptainer`, `conda`, `env-modules`; container
    engine is selected via `apptainer` flag (terminology "container" in prose).

#### Containers, `--containerize`, `containerized` `[Observed: deployment docs, singularity.py, containerize.py]`

- `--sdm apptainer` / `--use-apptainer`; per-rule `container:` URL (Docker `docker://`,
  `shub://`, local path, callables/wildcards), global `container:` plus per-rule
  `container: None` opt-out; `--apptainer-prefix` / `APPTAINER_CACHEDIR` storage dir;
  `--apptainer-args` e.g. `--cleanenv` (Apptainer passes host env by default unlike
  Docker) or `--contain`.
- `Image`:
  - `is_local` via `is_local_file(url)`; local files used directly, no pull.
  - `hash = md5(url.encode())`, cache path `<container_img_path>/<hash>.simg`; `path`
    for local is parsed path.
  - `pull`: requires apptainer/singularity binary (prefers `apptainer` if both); min
    versions apptainer 1.0.0, singularity 2.4.1; calls
    `<binary> pull --name <hash>.simg <url>` in image cache dir; if file exists skip;
    failure raises
    `WorkflowError("Failed to pull singularity image from URL:\n<stdout>")`.
  - `shellcmd`: builds `SINGULARITYENV_*` env prefix (legacy vars),
    `apptainer exec --home <cwd> [--bind runtime paths/search paths] --pwd <workdir> <image> <shell> -c '<cmd>'`;
    binds Snakemake search paths for Python scripts; `--bind` only existing paths; uses
    `os.getcwd()` as home; envvars passed via `SINGULARITYENV_` names (works for
    apptainer compat).
- `--containerize`:
  - `snakemake --containerize > Dockerfile` or
    `snakemake --containerize apptainer > workflow.def`; output includes labels
    `io.github.snakemake.containerized="true"` and
    `io.github.snakemake.conda_env_hash="<env content hash>"`; conda envs built into
    `/conda-envs/<content_hash>` in image; Dockerfile uses base image (e.g.
    condaforge/miniforge) + env specs; Apptainer format converts Dockerfile-like steps;
    builds conda envs at image build time.
  - `containerized: "docker://user/image:tag"` global or per-rule directive pairs with
    `conda:` directives; `Env.is_containerized` true -> env address inside image
    `/conda-envs/<content_hash>`; `Env.create` verifies `[ -d '<env_path>' ]` inside
    image via `singularity.shellcmd`, does not create/download packages; failure error
    tells user env may have changed without re-containerizing and references
    `snakemake --containerize`.
  - Hash for containerized env excludes prefix path and container URL, so same env spec
    maps into image by content; changing env file changes expected path and fails if
    image wasn't rebuilt -> clear invalidation signal.
  - Docs advantages: transparent human-readable env specs, can still run without
    container, build image once per release; OS + packages controlled.
- `--apptainer-args`/`--singularity-args`, `--apptainer-prefix`;
  `--container-cleanup-images` cleanup; `APPTAINER_CACHEDIR` env respected if prefix not
  set (`DeploymentSettings.__post_init__`).

#### Remote executors, shared FS, source/workdir sync `[Observed: workflow.py, spawn_jobs.py, cli.py, storage docs, SLURM plugin docs]`

- `--shared-fs-usage` defaults to all usages (`input-output`, `persistence`,
  `software-deployment`, `software-deployment-cache`, `source-cache`, `sources`,
  `storage-local-copies`, `none` disables); executor plugin can set defaults
  (`spawned_jobs_assume_shared_fs`).
- In `workflow.py` before executing: if `software-deployment` shared OR (`remote_exec`
  and not shared): pull container images if apptainer, create conda envs if conda. So
  main process always touches deployment for remote exec; when shared assumed, paths
  created on shared FS and reused by jobs; when not shared, remote job receives
  deployment flags/prefix and can re-run setup on compute node
  `[Inference from spawn args]`.
- Source deployment:
  - `should_deploy_sources = sources not in shared_fs_usage AND exec_mode == DEFAULT AND remote_execution_settings.job_deploy_sources AND not executor_plugin.common_settings.can_transfer_local_files AND not dryrun AND len(dag)`.
  - `workflow.upload_sources()` creates local archive, checksum (sha256?), uploads to
    default storage provider under `snakemake-workflow-sources.<checksum>.tar.xz`;
    precommand in spawned remote job runs
    `python -m snakemake --deploy-sources <query> <checksum> ...` to download and
    verify.
  - CLI `--job-deploy-sources` is `action="store_true"` (default False in CLI; dataclass
    default True for internal settings — docs CLI default False). Requires storage
    provider (`default_storage_provider` etc.) and executor that cannot transfer local
    files itself (Kubernetes/cloud executors typically set
    `shared_fs_usage none`/can_transfer flags).
  - With normal Slurm executor, shared FS is assumed; code sits in shared working dir,
    no upload. Storage plugin `fs` can stage inputs/outputs to node-local scratch; SLURM
    docs recommend
    `shared-fs-usage: [persistence, software-deployment, sources, source-cache]` +
    `default-storage-provider: fs` + `remote-job-local-storage-prefix` for node-local
    staging, keeping code/env on shared NFS.
- SLURM executor plugin (`snakemake-executor-plugin-slurm`):
  - Runs Snakemake itself as the submitted job (not tiny worker scripts), so cluster
    nodes rerun DAG/job logic; `sbatch` job name UUID + prefix, comments encode
    rule/wildcards; job arrays supported; logs in workflow dir (failed kept 10 days by
    default, successful deleted unless `--slurm-keep-successful-logs`);
    `--slurm-requeue` etc.; non-interactive sh environment, env vars passed from
    submitting shell; `--precommand '. $ENV'` for profile; recommends
    `--conda-prefix /other/filesystem` when HOME quota small and `--conda-cleanup-pkgs`.
  - Snakemake `--sdm env-modules` and combination with conda/apptainer as fallback; env
    modules loaded per rule before shell execution; recommended fallback conda/container
    for portability.
- Global code sync verdict: neither Snakemake nor Nextflow solves "sync local
  uncommitted project to non-shared remote compute node" out of the box; both are
  designed around shared `workDir` (HPC) or object storage/containers (cloud). This is
  exactly the gap #246 should fill for SSH/Slurm with non-shared or partially shared
  setups.

#### Snakemake between-workflow caching `[Observed: docs caching.html]`

- Not environment-specific but informative: rule cache hash is a Merkle tree over rule
  inputs, params, code, and **software stack (conda env or container)**;
  `cache: True`/`"all"` includes software, `"omit-software"` excludes it; caches outputs
  in `SNAKEMAKE_OUTPUT_CACHE` (shared filesystem or storage provider). Illustrates
  content-addressing env as part of task identity; don't conflate with env cache.

______________________________________________________________________

### 2.5 HPC container runtimes

#### Apptainer / Singularity `[Observed: Apptainer user docs, accessed 2026-12-28]`

- Rootless, no daemon, SIF single-file read-only SquashFS image; can run from shared FS
  in parallel; `apptainer exec` directly on SIF requires only runtime + readable image,
  no network/cache writes if image path used directly.
- Pull/cache:
  - `$HOME/.apptainer/cache` default (`blob`, `library`, `net`, `oci-tmp`, `shub`);
    override `APPTAINER_CACHEDIR`; cache directories "cannot be shared across users"
    (permissions for private images); may be on `$HOME` with quota problems → point to
    scratch.
  - `APPTAINER_TMPDIR` for build temp (default `/tmp`, but if tmpfs may use `/var/tmp`);
    build needs space for uncompressed image.
  - Warning: if `$HOME`/`APPTAINER_CACHEDIR` FS does not support atomic rename (or
    network FS interruptions → BoltDB corruption), do not run Apptainer in parallel
    using remote container URLs; instead `apptainer pull` a local SIF and run the SIF in
    parallel (or `--disable-cache`, which re-fetches each time).
  - `apptainer pull docker://...` runs build behind the scenes; output SIF is **not
    identical** across two pulls (metadata dates vary); pulling a native SIF
    (`library://`/`oras://`) gives exact copy. Docker Hub anonymous API rate limits on
    shared systems — pull once to SIF and reuse.
  - `apptainer cache list/clean --days/--type`; BoltDB corruption workaround delete
    `~/.local/share/containers/cache/blob-info-cache-v1.boltdb`.
- Execution/isolation:
  - Default binds: `$HOME`, CWD, `/dev`, `/etc/hosts`, `/etc/localtime`, `/proc`,
    `/sys`, `/tmp`, `/var/tmp`, `/etc/resolv.conf`, `/etc/group`, `/etc/passwd`;
    `--no-mount`, `--no-home`, `--contain`/`--containall` (tmpfs home/tmp, minimal
    `/dev`), `--bind src[:dest[:ro]]`, `--mount type=bind,...`, env
    `APPTAINER_BIND`/`APPTAINER_BINDPATH`.
  - Host env vars propagated by default (unlike Docker); `--cleanenv` only passes
    `APPTAINERENV_*`; `ENV` from Dockerfile respected; `APPTAINERENV_*`, `--env`,
    `--env-file`; `--no-eval` to avoid shell evaluation of arg/env; `--compat` =
    `--containall --no-init --no-umask --writable-tmpfs --no-eval` (Docker-like), does
    not use user/net namespaces.
  - SIF read-only by default; write via bind, `--writable-tmpfs` (default 64 MiB
    sessiondir; parallel-safe), writable sandbox, or ext3 writable overlay (not
    parallel-safe; refuses concurrent use). Dockerfile `USER` ignored; `--fakeroot` maps
    root to user (requires userns/subuid setup; auto-implied for unprivileged build);
    best practices: don't require specific user, install under `/usr`/`/opt` not `/root`
    or home, support read-only FS, be careful with `/tmp`, run `ldconfig`.
  - OCI/registry: `docker://`, `docker-archive:`, `--arch`/`--arch-variant` for
    pull/build; CPU emulation via binfmt/QEMU for cross-arch (slow, testing only);
    architecture mismatch fatal error at run.
- MPI: host MPI “hybrid” model (`mpirun -n N apptainer exec image /opt/mpitest`) or bind
  model; MPI version/PMI compatibility required (e.g. Slurm srun PMIx vs container MPI
  PMI2); `--sharens` for unprivileged userns same-host MPI; interconnect libs may need
  binding; `--contain` minimal `/dev`; Slurm batch example
  `srun`/`mpirun -n $NP apptainer exec /shared/image.sif ...`.
- Slurm practice `[Inference]`: build/pull SIF on login/build node where network +
  runtime available (or CI/Wave freeze), store on project/shared FS (read-only), job
  scripts call
  `apptainer exec [--cleanenv --containall] --bind workdir:/work --bind env:/env /shared/sif/image.sif ...`;
  never rely on `APPTAINER_CACHEDIR` in read-only HOME on compute; keep per-job writable
  scratch via bind/TMPDIR; prefer absolute SIF path over `docker://` in job script.

#### Enroot + Pyxis `[Observed: Enroot README/usage/configuration, Pyxis README]`

- Enroot: unprivileged, no daemon, no setuid, user/mount namespaces;
  `enroot import docker://...` downloads and converts to SquashFS `.sqsh`;
  `enroot create [--name NAME] IMAGE.sqsh` unpacks into per-user sandbox under
  `ENROOT_DATA_PATH` (default `${XDG_DATA_HOME}/enroot`);
  `enroot start [--rw] NAME cmd`; `enroot export/remove/list`; cache `ENROOT_CACHE_PATH`
  (default `${XDG_CACHE_HOME}/enroot`), runtime `${XDG_RUNTIME_DIR}/enroot`, temp
  `ENROOT_TEMP_PATH`.
- Config: `/etc/enroot/enroot.conf` + `enroot.conf.d/*.conf`; env vars override;
  per-user/system dirs `environ.d/*.env`, `mounts.d/*.fstab`, hooks `hooks.d/*.sh`
  (pre-start hooks before root switch with `ENROOT_PID`, `ENROOT_ROOTFS`, etc.); user
  can `start --root --rw` to modify sandbox and export `.sqsh`; root remapping; GPU
  support via libnvidia-container.
- Pyxis: SPANK plugin for Slurm; `srun`/`sbatch` options:
  - `--container-image=[USER@][REGISTRY#]IMAGE[:TAG]|PATH` (path to squashfs on remote
    host or enroot URI; default unnamed containers removed after task;
    `--container-name` preserves/reuses)
  - `--container-mounts=SRC:DST[:FLAGS]` (including `ro`), `--container-workdir`,
    `--container-save`, `--container-mount-home`/`--no-container-mount-home`,
    `--container-remap-root`, `--container-entrypoint`, `--container-env`,
    `--container-readonly`/`--container-writable`, `--container-unshare=net|ipc|uts`.
  - Benefits: unprivileged container tasks via srun, fast layer caching/sharing across
    users, multi-node MPI via PMI2/PMIx, works with shared FS, no cluster-wide subuid
    management; requires Enroot ≥3.1.0 and Pyxis compiled against matching Slurm release
    (since 21.08; mismatch gives `Incompatible plugin version`).
- Lesson: on Slurm clusters with Pyxis/Enroot, the native integration
  (`srun --container-image=/shared/file.sqsh`) can replace explicit `apptainer exec`
  wrapper; but availability is admin-dependent, so executor should probe and offer both.
  `[Inference]`

#### Charliecloud `[Observed: charliecloud.io 0.45.2 docs]`

- Fully unprivileged end-to-end using Linux user namespaces; no root/sudo/setuid/setcap
  helpers; "minimal isolation"; build cache is Git-based layer-free; Dockerfiles parsed
  formally; root emulation via seccomp for unprivileged build; SquashFS mounts
  internally via libsquashfuse.
- Commands: `ch-image build`; `ch-convert`; `ch-run [--join] [--cd] [-b]`;
  `ch-fromhost`; `ch-checkns`; images can be directory/flat, tar, squashfs;
  `ch-run-oci`.
- Best practices: directory images + storage dir create metadata traffic; don't store
  them on Lustre; SquashFS images suitable for any FS including Lustre. File copy
  optimizations (in-kernel copy, NFS server-side copy, reflink) depend on FS; large file
  copies matter.
- MPI: recommends libfabric + PMI matching host batch system + compatible MPI; same-host
  ranks need `ch-run --join` to share container namespaces/memory; no built-in workload
  manager → rely on Slurm/Pyxis-like integration.
- Nextflow supports Charliecloud (`ch-run`, requires ≥0.28) but marks experimental/not
  production.

______________________________________________________________________

### 2.6 Spack and conda-pack (patterns relevant to locking/preparation)

- **Spack** `[Observed: Spack container docs, Nextflow Spack docs]`:
  - `spack.yaml` (specs/compiler/config) + `spack.lock` concretization; environment view
    makes one prefix of symlinks for PATH/manpath; packages installed in Spack's own
    store, possibly shared/upstream; buildcache can provide binaries.
  - `spack containerize > Dockerfile` or `singularity` format; multi-stage build
    installs from `spack.yaml`, copies Spack store + view + `activate.sh` to minimal
    final image; `spack buildcache push --base-image ... --tag ...` exports installed
    specs as OCI layers directly from existing installs (rootless, faster) with
    per-package layers and optional `--env-view`; supports local
    `oci+http://localhost:5000` registry.
  - Lock key is spec hash/concretization; strong reproducibility if compilers/external
    packages pinned; slow to solve/build from source (docs recommend prebuild or stub).
- **conda-pack** `[Observed: conda-pack docs]`:
  - Conda envs are not relocatable because shebangs/RPATHs embed absolute prefix;
    `conda-pack` archives env from original package sources and reproduces relocation
    logic; unpack + run `conda-unpack` rewrites prefixes.
  - Caveats: conda must be installed at pack time and package cache must contain
    packages; OS of build must match target (Windows→Linux impossible); once unpacked
    and `conda-unpack` run, cannot relocate again; not suitable for archiving old envs.
  - Useful as a **prepare-phase exporter** if target is same OS/arch and prefix path may
    differ; but for multi-node shared HPC simplest is fixed shared prefix path
    (`conda create -p /shared/...`) or container. If packing, include archive hash in
    cache key and store `conda-unpack` marker.
- **uv/pixi observed locally** `[Observed CLI help 2026-12-28]`:
  - `uv 0.14.0`: `uv sync` supports `--frozen` (sync without updating lock), `--locked`
    (assert lock up-to-date), `--no-install-project`, `--python-platform`, `--active`,
    `--compile-bytecode`;
    `uv export --frozen/--locked --format requirements.txt|pylock.toml|cyclonedx1.5 --no-hashes -o ...`.
    No `--prefix` in `uv sync --help`; target env is selected via
    `UV_PROJECT_ENVIRONMENT`/active env (I) or export+install. `uv sync --frozen` still
    needs `pyproject.toml` + `uv.lock`; `uv export` allows installing requirements
    without exposing project source.
  - `pixi 0.87.0`: `pixi install --frozen` (install as defined in lock without
    updating), `--locked` (abort if lock out of date), `-e/--environment`,
    `-p/--platform`, `-m/--manifest-path`; `pixi shell-hook --json` emits activation env
    vars (support bash/zsh/xonsh/cmd/powershell/fish/nushell); multi-env workspaces
    default env only unless selected. Lock is manifest-coupled; Wave pixi-lock template
    synthesizes minimal `pixi.toml` from lock and installs `default` env only with
    `--frozen`, so warnings about non-default envs/activation variables apply.

______________________________________________________________________

### 2.7 Local experiments and checks

#### Experiment A — Dask LocalCluster plugin/upload behavior (run 2026-12-28)

Command:
`.venv\Scripts\python.exe C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\systems\exp_dask.py`
(script kept in `systems/exp_dask.py`). Environment: Windows, Python 3.13.11
(uv-managed), `dask 2025.12.0`, `distributed 2026.1.0`;
`LocalCluster(n_workers=1, processes=True, dashboard_address=None)`.

Observed output (abridged):

```
global has nanny.environ? True
config has nanny.environ? True
workers ['tcp://127.0.0.1:63751']
before upload: {
 'cwd': '...\\systems\\dask_exp_366ldux5',
 'local_directory': '...\\Temp\\dask-scratch-space\\worker-2mhtqelp',
 'sys_path_head': ['...\\worker-2mhtqelp', '...\\dask-scratch-space', '...\\scheduler-794flx16', ...],
 'FOO_FROM_SET': None, 'my_env_test': None}
after Environ plugin: {... 'local_directory': '...\\worker-fs5sasl8', 'my_env_test': 'env-plugin-value'}
after UploadDirectory: {
 'base': '...\\worker-fs5sasl8\\myproj', 'exists': False, 'files': [],
 'pkg_value': "ModuleNotFoundError(\"No module named 'pkg'\")", 'sys_path_has_base': False}
after upload_file: {'exists': True, 'sys_path_head': ['...\\worker-fs5sasl8', '...\\dask-scratch-space', ...]}
plugin error propagated: RuntimeError boom during setup
```

Additional filesystem check after run:
`C:\Users\tobia\AppData\Local\Temp\dask-scratch-space\myproj\untracked.txt` existed,
confirming extraction into **nanny scratch root**, not worker `local_directory`.

Caveats for interpretation: platform is Windows (spawn); exact nanny/worker
local_directory relationship may differ on Linux, but source clearly targets
`nanny.local_directory` and does not set worker path/cwd; the `pkg` import failure is
direct evidence that default `UploadDirectory` is not a reliable import mechanism. Also
note `global_config` contained the `dask.config.set` key while inside the context,
supporting that config-set values can be serialized by SSHCluster if set before cluster
creation.

#### Experiment B — source inspection (no cluster jobs launched)

- `snakemake 9.27.2` sdist installed into `systems/smk-venv` with minimal plugin
  interface deps; inspected files listed above; no conda/mamba available locally, so no
  env creation was run.
- `nextflow` and `apptainer`/`singularity`/`snakemake` binaries not present on this
  Windows machine; no Nextflow/Snakemake execution. Nextflow facts are from current docs
  \+ `master` source files fetched from GitHub.
- `uv --version` = 0.14.0; `pixi --version` = 0.87.0; `uv sync/export --help`,
  `pixi install/shell-hook --help` inspected. `dask-jobqueue`, `dask-cloudprovider`,
  `dask-mpi`, `coiled` not installed; facts from docs and dask-jobqueue `core.py` on
  GitHub.

______________________________________________________________________

## 3. Lessons and recommended patterns for pytask-parallel #246

All recommendations below are `[Inference]` synthesized from the observed mechanisms;
each references the pattern it borrows.

### 3.1 Core design: separate prepare from activate

1. **Introduce explicit environment spec + prepared artifact + activation descriptor**
   (three distinct objects):
   - `EnvironmentSpec`: source of truth discovered from project: `uv.lock` (+
     `pyproject.toml`), `pixi.lock` (+ `pixi.toml`/workspace manifest), optional
     explicit container image/sif path/URI, optional manual env/prefix. Include target
     platform constraints (OS, arch, Python/ABI/libc if known). Snakemake and Nextflow
     both separate env description from cache location; Wave and Coiled separate build
     from run.
   - `prepare(spec, target)` → materializes env/container on builder/login node, writes
     metadata sidecar (key, source hashes, platform, tool versions, timestamp, status),
     atomic + locked. Borrow Snakemake `.env_setup_done`, Nextflow FileMutex + recheck +
     temp atomic move, Wave content-addressed build IDs.
   - `Activation`: cheap serializable recipe: executable/argv prefix (e.g.
     `env/bin/python`, `apptainer exec ... image.sif python`, or PATH/env delta) + env
     vars; must not solve, download, create env, or invoke package manager. This matches
     `pixi shell-hook --json`, conda-pack `activate` after unpack, and Snakemake's
     `source activate` idea (but avoid Snakemake's runtime `conda info` dependency).
1. **Cache key = content hash of all reproducibility inputs + target platform +
   schema/tool versions**:
   - lockfile bytes + manifest bytes (channels/features/extras) + target OS/arch +
     solver/tool version + optional prefix path if env is path-dependent.
   - Include prebuilt container identity by **digest** (OCI digest or SIF content
     checksum), not mutable tag; Wave includes target platform/repo/context/config;
     Nextflow's container URL-only key and old conda path-hash bug are counterexamples.
   - Add cache schema version to allow invalidation when activation/layout changes.
     `[Inference]`
1. **Stable shared env root + read-only prebuilt layers vs writable cache**:
   - Support `--env-cache-dir` (or config/env var) pointing to a shared, stable path
     identical on login and compute nodes; default to project-local/XDG path for
     single-machine use; on HPC recommend absolute path (Snakemake `--conda-prefix`;
     Nextflow `conda.cacheDir`/`NXF_CONDA_CACHEDIR`; Apptainer shared SIF dir).
   - Conceptually split `library`/`prebuilt` read-only directory (prepared
     images/SIFs/env bundles; e.g. Nextflow `libraryDir`) from writable `cache` (lazy
     builds; `cacheDir`), so compute nodes can run offline from read-only artifacts.
     `[Inference from Nextflow/Apptainer]`
   - Allow container refs from local `.sif` path, registry digest, or Wave/Aptainer
     build; for offline compute, prepare resolves to a local path (`.sif`) and
     activation uses that path, never pulls.
1. **Atomic, race-safe materialization**:
   - Create under temp dir adjacent to final path; write marker/metadata last;
     `os.replace`/rename; per-key lock file with wait message + timeout; **recheck
     existence after acquiring lock** (Nextflow #6140); clean partial dirs on failure;
     remove stale temp dirs; allow `--force-rebuild`.
   - Use lock friendly to shared FS (e.g. `fcntl.flock` on POSIX; HPC NFS lock caveats;
     fallback atomic mkdir lock with PID/hostname heartbeat). Don't hold global lock
     while solving (Nextflow serializes only creation; lock per env).
   - Provide `status`/`doctor`/`gc` commands analogous to Apptainer cache list/clean and
     Snakemake cleanup flags.
1. **Lazy on first use but preflightable**:
   - Default: lazily prepare env on first task/worker need (Coiled/Nextflow/Snakemake
     pattern), with progress logs showing key, cache hit/miss, builder host, command,
     elapsed time.
   - Also provide explicit `prepare` command for offline/CI/login-node preparation, and
     ensure `prepare` can be run on a login/build node while compute nodes only activate
     (Snakemake `--conda-create-envs-only`; Nextflow `-stub`/prebuild; Wave freeze).
   - Check up front whether `activation` needs network/write access; fail with a clear
     message if prepare wasn't run and compute node is offline.

### 3.2 Lockfile-specific guidance (uv/pixi) `[Inference; verified local CLI flags]`

- **uv.lock**:
  - Detect `uv.lock` + `pyproject.toml`; key includes both plus target platform.
  - Prepare on target platform (don't copy local Windows env to Linux): on builder run
    `uv sync --frozen --locked --no-install-project` into a stable
    `UV_PROJECT_ENVIRONMENT` path (or `uv export --frozen --format requirements.txt` →
    install into target env). Keep project code separate so code sync doesn't invalidate
    env.
  - Check `uv.lock` supports target platform; actionable error if not ("lock has no
    solution for linux-64/aarch64; run `uv lock --python-platform ...`/re-lock").
  - Offline activation: set PATH to `<env>/bin` and virtualenv env vars (from `uv`/venv
    metadata), or emit wrapper script; use `pixi shell-hook --json`-style precomputed
    env dict; avoid running `uv` at activation.
- **pixi.lock**:
  - Detect `pixi.lock` + `pixi.toml`/`pyproject.toml` workspace; choose environment
    (`default`), platform; key includes lock + manifest + env name + platform.
  - Prepare: `pixi install --frozen` (or `--locked`) with `-m` manifest path; preserves
    lock, installs into `.pixi/envs/<env>` (relocate/copy? better prepare directly at
    stable target path via `PIXI_...` or copy/symlink; if copying check prefix
    assumptions; containers avoid relocation issues).
  - Activation: `pixi shell-hook --json -e <env>` evaluated during prepare and cached as
    env-var dict/wrapper; do not run pixi on compute at activation. Note
    `pixi shell-hook` warns default activation cache experimental; prefer explicit
    `--force-activate` or compute at prepare time.
  - If only `pixi.lock` is transferred (like Wave template), note it needs a synthesized
    manifest and only default env/limited variables; better send both manifest+lock.
- **Cross-platform**: reject or clearly warn when lockfile platforms don't include
  target; recommend container if OS/arch/ABI differs (Snakemake `containerize`/Wave
  frozen SIF/Apptainer). Don't attempt conda-pack or env copy across OS; conda-pack
  caveats.
- **Offline wheel/package cache**: optional prepare flag to prefetch/ship wheels or
  conda pkgs (`uv export` + wheelhouse; conda lock explicit urls + offline pkg cache);
  for Slurm shared FS env on disk is enough once prepared.

### 3.3 Project code sync including uncommitted changes `[Inference]`

Model requirements: include tracked files, uncommitted modifications, untracked
non-ignored files; exclude `.git`, env dirs, caches, build artifacts, large data;
deterministic content hash; snapshot once per build; materialize remote; no silent
mutation; cleanup old snapshots.

- **Do not reuse Dask `UploadDirectory` as-is** (no gitignore, includes `.venv`,
  snapshot at registration, extracted into nanny scratch, no cleanup, no import path
  guarantee). Borrow its convenience only.
- Recommended snapshot algorithm:
  - In a Git repo: list tracked + untracked non-ignored with
    `git ls-files -z --cached --others --exclude-standard`, filter deleted paths from
    index that no longer exist, add explicit extra files if configured, then hash file
    contents/modes/symlinks; build tar/zip with deterministic ordering/mtime (or
    manifest + per-file hash). This captures uncommitted edits and untracked files while
    honoring `.gitignore`; note ignored-but-needed files must be force-addable via
    config.
  - Non-Git fallback: walk project with ignore rules (`.gitignore` if present or default
    excludes `.venv`, `__pycache__`, `.pytest_cache`, `.snakemake`, `.nextflow`,
    `.pixi`, build/dist, data dirs configurable).
  - Tests: snapshot hash changes when tracked file edited or new untracked non-ignored
    file appears; unchanged when only ignored artifacts change; deleted file disappears.
- **Transport & materialization**:
  - Shared FS (Slurm/Nextflow/Snakemake default): could use project path directly if
    identical visibility; still compute snapshot hash for provenance and for non-shared
    fallback. But requirement "sync local project code incl. uncommitted changes"
    suggests always ensuring remote sees the snapshot; for same shared FS path, prepare
    a content-addressed snapshot dir and point workers' `PYTHONPATH`/cwd at it without
    copying (or copy once atomically).
  - Non-shared (SSHCluster / no-shared-fs Slurm): upload one archive per snapshot hash
    to a per-user remote cache (e.g. `~/.cache/pytask/envs/sources/<hash>` or shared
    project cache), using SSH/SFTP or scheduler staging; verify hash; atomically
    extract; marker file; reuse if exists. Avoid per-task uploads; upload once per
    build.
  - For Apptainer containers: either bind snapshot dir into container at same absolute
    path (ensuring path exists both sides; Nextflow/Snakemake bind host workdir) or copy
    source into container at build/wave build context (Wave includes module `resources/`
    and `bin/`; Snakemake containerize only envs, code remains bind/working dir). Prefer
    bind-mount content-addressed snapshot read-only to avoid rebuilding image per commit
    (Wave build context is better for immutable release images, but expensive per edit).
- **Activation must set import path/cwd explicitly**:
  - Worker plugin/preload or worker wrapper should set `PYTHONPATH`/`sys.path` and cwd
    to snapshot dir before task imports; do not rely on remote login cwd. With Dask
    SSHCluster, either pass `worker_options={"env": {"PYTHONPATH": ...}}` for the worker
    subprocess or have Nanny/Worker plugin setup insert path (worker plugin runs in
    worker main thread before tasks; verified setup runs synchronously during
    registration and exceptions propagate). For code imports needed by the Nanny/dask
    worker startup itself (e.g. custom worker_class/module-level imports),
    upload/extract before starting the cluster or use an entry wrapper. `[Inference]`
  - With Slurm job scripts (dask-jobqueue-style), pass activation + `PYTHONPATH`/`cd` in
    prologue or command env; with `apptainer exec`, pass `--bind snapshot:snapshot` and
    run inside same path; set `PWD`/`--pwd` appropriately.

### 3.4 Optional prebuilt containers on Slurm (Apptainer) `[Inference from Apptainer/Snakemake/Nextflow]`

- Activation representation for container mode: argv prefix
  `["apptainer", "exec", "--cleanenv", "--no-home"? , "--bind", f"{workdir}:{workdir}", "--bind", f"{snapshot}:{snapshot}", "--pwd", workdir, sif_path]`
  \+ command inside. Decide default isolation carefully:
  - Apptainer default binds `$HOME`, cwd, `/tmp` and propagates host env vars. For
    reproducible Python runs, at least `--cleanenv` + explicit `APPTAINERENV_*` /
    `--env` (or `--env-file`) and explicit binds; `--no-home`/`--containall` if image
    has files in home or host Python/user config could leak (docs show pip `--user`
    packages leaking into container). Snakemake uses default env propagation unless
    `--apptainer-args '--cleanenv'`; Nextflow uses automatic binds +
    `apptainer.envWhitelist`.
  - Need writable `/tmp`/cache inside container: bind node-local scratch to
    `/tmp`/`TMPDIR` or use `--writable-tmpfs` (64 MiB default size; can be too small).
  - Slurm: submit `apptainer exec ...` inside `sbatch`/`srun` job script on shared FS;
    use absolute SIF path; no pull in job. Validate on prepare: `apptainer --version` >=
    supported, `apptainer inspect`/`apptainer exec image python -c ...` sanity
    import/version check; store SIF checksum/digest; if SIF missing on compute node,
    actionable error mentioning shared path and prepare command.
  - MPI/GPU: only pass `--nv`/`--rocm` or MPI-related options when requested; MPI
    containers require host-MPI compatibility (hybrid/bind model, PMI/PMIx); Slurm sites
    with Pyxis/Enroot might provide `srun --container-image=` but availability/admin
    version constraints make it an optional backend only.
  - Wave freeze / `apptainer pull docker://...` on builder can produce SIF; for
    registry-based SIF prefer `oras://` immutable digest or store content hash; remember
    `apptainer pull docker://` output is not byte-reproducible so hash the resulting SIF
    rather than expecting deterministic build; or use digest-pinned OCI image and pull
    once.
- Separate `prepare` of container from `activate`: `prepare` validates/pulls SIF on
  builder; `activate` only builds exec argv. Optional prebuilt container path can bypass
  Python env creation entirely (Coiled/Nextflow/Snakemake `containerized` pattern) or
  compose with conda/pixi env inside container (Snakemake `conda + apptainer`, Nextflow
  container+conda not typically combined but possible; Wave bakes env into image).

### 3.5 SSH and Slurm executor integration patterns

- **SSHCluster wrapper**:
  - API: expose `environment` config; resolve `remote_python` to prepared env's Python
    or wrapper script on shared FS; if env path is not shared, cannot simply upload a
    full conda env to remote and expect it to work (RPATHs/absolute paths); either
    prepare env remotely from lock (requires SSH + network on remote/login) or use
    container/conda-pack with matching OS/arch/prefix. Prefer: provision env via SSH on
    remote (or shared path) during lazy prepare, then start cluster with
    `remote_python=<env>/bin/python` and `worker_options={"env": activation_env}`.
  - Preflight over SSH: check `remote_python --version`, `import distributed, dask`,
    versions match local; check task imports; check cache path writable; check OS/arch;
    capture stderr and raise actionable error. Don't let `SSHCluster` generic error be
    the first signal.
  - Passing env: use `worker_options={"env": {...}}` for worker subprocess; scheduler
    needs its own `scheduler_options` (Scheduler doesn't take `env`? Dask scheduler
    started via `dask_spec` uses remote shell env; `scheduler_options` are Scheduler
    kwargs, not env. To set scheduler env, use wrapper `remote_python` or SSH remote
    profile). `DASK_INTERNAL_INHERIT_CONFIG` carries dask config, but not arbitrary env.
    `Environ` Nanny plugin can add worker env at runtime but requires worker restart and
    doesn't affect scheduler. `[Observed source]`
  - Code snapshot: upload to shared path (if shared) before cluster start or via Nanny
    plugin/worker plugin before task submission; prefer shared/remote cache +
    `PYTHONPATH` in worker env; no reliance on UploadDirectory defaults.
  - Auth: `connect_options` per host for username/port/private key/known_hosts; support
    `~/.ssh/config` aliases via asyncssh defaults; do not set `known_hosts=None` by
    default; surface ssh stderr; avoid passwords in logs; recommend key/agent.
- **Slurm executor**:
  - Mirror dask-jobqueue/Snakemake patterns: generated job script with scheduler
    directives, activation/prologue, worker/task command, epilogue; print script on
    debug; capture stdout/stderr to job log; periodically poll `squeue`/`sacct`;
    cancellation `scancel`; job arrays optional.
  - Prefer `srun` for single-node/multi-task task launch (or `sbatch` + `srun` inside)
    depending on allocation semantics; Slurm env variables (`SLURM_JOB_ID`,
    `SLURM_CPUS_PER_TASK`, etc.) available inside; `--export` / env handling;
    non-interactive shell means don't rely on `.bashrc`/`module` being preloaded —
    explicitly emit `module load`/activation lines from user config or precommand
    (Snakemake SLURM plugin documents this; dask-jobqueue `job_script_prologue`).
  - Shared FS assumption: probe in prepare that env/cache/snapshot/SIF paths resolve
    identically on compute nodes? Hard to probe without job; allow explicit `shared_fs`
    config and clear error if path missing in job (e.g., job script checks `test -e` and
    prints actionable message before Python import). Can run tiny `srun`/`sbatch`
    validation job during prepare if desired.
  - Slurm + Apptainer: if container activation selected, job script uses
    `apptainer exec`; if env activation selected, job script sources env or invokes
    `<env>/bin/python`; avoid `conda activate`/`conda info` at runtime by writing
    activation script at prepare time (env vars + PATH).
  - Or use dask-jobqueue for Dask-based execution if implemented; but if pytask-parallel
    has its own remote execution, embed generated script pattern.

### 3.6 Actionable error / UX patterns

Borrowed from observed good examples:

- **Include command, exit status, captured stdout/stderr, cache path, key, and
  remediation hint** (Nextflow conda/container pull errors, Snakemake containerize hash
  mismatch hint, dask-jobqueue `RuntimeError` with command/stdout/stderr, Apptainer
  troubleshooting docs).
- **Fail before submit** where possible: lockfile missing/out-of-date
  (`--frozen`/`--locked` errors from uv/pixi), lock lacks target platform, remote Python
  missing/wrong version, `distributed` version mismatch, `asyncssh`/`apptainer`
  missing/version too old, cache dir not writable, shared path not visible, container
  SIF missing. These are far better than Dask SSHCluster's `"Worker failed to start"`.
- **Print resolved plan**: env source (uv.lock/pixi.lock/container), cache key/hit,
  prepare host, activation argv/env summary (redact secrets), snapshot hash/files count,
  destination paths, and a dry-run/preview command (Snakemake dry-run prints env
  creation plan; Nextflow `inspect` previews containers; dask-jobqueue
  `print(cluster.job_script())`; Slurm `sbatch --test-only` could be optional).
- **Known state on disk**: marker + metadata JSON (`status`, `created_at`, `spec_hash`,
  `platform`, `tool_versions`, `prefix`, `error` last failure) makes debugging/GC
  possible; distinguish "not prepared", "partial/corrupt", "prepared for different
  platform", "prepared but not visible on compute node".
- **Actionable offline errors**: "Environment <key> is not prepared in shared cache
  <path> and network is unavailable on this node. Run `pytask-parallel env prepare ...`
  on a login/build node, or pass `--container /shared/image.sif`." (Inference from
  Nextflow/Snakemake offline requirements.)
- **Do not leak solver chatter** by default; capture logs in file and print tail on
  failure with path to full log; support `--verbose`.
- **Version mismatch diagnostics**: show local vs remote `python`, `distributed`,
  `pytask`, `pytask-parallel`, lockfile tool versions table (Dask `get_versions` warning
  is useful; make it blocking/actionable at prepare).

______________________________________________________________________

## 4. Anti-patterns (observed or strongly inferred)

1. **Provisioning inside the worker/task process** (Dask `PipInstall`/`CondaInstall`,
   Snakemake/Nextflow creating env on compute nodes when shared FS disabled): worker
   already imported `distributed`; package installs mutate running env; network often
   blocked on compute; concurrent jobs race; slow startup. Prefer prepare on
   builder/login/shared cache.
1. **Building/installing conda env on HPC login nodes without limits**: CCL blog notes
   login nodes get processes killed; Snakemake SLURM docs measure login-node impact;
   Nextflow/Coiled build on launch/big machine with timeouts. Use builder node /
   interactive allocation / explicit `prepare` command, allow overriding builder.
1. **Cache key too narrow or path-dependent**:
   - Nextflow old path-hash broke cache across Seqera workdirs (#6140); current remote
     YAML URL hash doesn't notice content changes `[Inference]`.
   - Container caches keyed by URL string not digest (Nextflow `simpleName`, Snakemake
     `md5(url)`) mean mutable `latest` tags are never refreshed; conversely using
     `latest` makes results non-reproducible. Pin digest/freeze and key by
     digest/content hash.
   - Not including target platform/arch/tool version in env key (Nextflow/Snakemake
     hashes omit platform except pin filename) can alias x86_64/arm64/CUDA/glibc
     environments `[Inference]`.
1. **Uploading whole project directory including environments/caches** (Dask
   `UploadDirectory` with no gitignore; e.g. `.venv`, `node_modules`, data): huge
   transfers, stale snapshots, no cleanup, secrets accidentally included. Use
   deterministic source manifest honoring `.gitignore` and excluding env/cache/data
   paths.
1. **Assuming code uploaded to a directory is importable**: `UploadDirectory` default
   extracts under nanny scratch and does not modify worker `sys.path`; Dask
   `upload_file` adds `local_directory` to sys.path but only single files. Always set
   `PYTHONPATH`/cwd explicitly and test import in worker/task.
1. **Relocating/copying solved conda environments across paths/OS/arch**: conda envs
   embed absolute prefixes and binary RPATHs; Snakemake intentionally invalidates envs
   when workdir moves; conda-pack needed if relocating (same OS/arch only), container
   better. Build on target platform from lock; store at stable shared prefix.
1. **Relying on login shell environment/profile on compute nodes**: Snakemake SLURM
   plugin explicitly says non-interactive `sh` ignores `.bashrc`/`$ENV`; Dask SSHCluster
   remote shell may not load modules/conda. Use absolute paths/wrapper scripts/explicit
   activation lines/precommand and preflight checks.
1. **Relying on mutable `$HOME`/cache/`/tmp` on compute nodes**: read-only home common;
   Apptainer default cache under `$HOME` can fail; `APPTAINER_CACHEDIR` per-user not
   shareable; `$HOME`/cwd host mounts pollute container Python (`pip --user`); use
   explicit writable scratch (`APPTAINER_TMPDIR`, node-local temp) and
   `--cleanenv`/`--no-home`/`--containall` as appropriate.
1. **Pulling Docker/Apptainer images inside each job or using `docker://` on compute
   nodes**: network blocked, Docker Hub rate limits, repeated conversion; pre-pull
   `.sif`/`.sqsh` on builder/shared FS; check out Apptainer docs warning about parallel
   pulls on non-atomic-rename FS and BoltDB corruption.
1. **Treating Snakemake `containerized:` without versioned rebuild**: env hash mismatch
   gives clear error, but changing env spec requires rebuilding image; image tag alone
   isn't enough; tie image label/hash to env spec (Snakemake does via label/hash; Wave
   build ID does content hash).
1. **Assuming `NXF_OFFLINE` or `--conda-create-envs-only` fully solves offline**:
   `NXF_OFFLINE` only repo/plugins; conda/containers still need caches; Snakemake
   activation still needs `conda` on compute path (and writes nothing? no solve, but
   `conda info` executes). Verify activation with network disabled and no package
   manager installed.
1. **Using Dask SSHCluster defaults**: default `remote_python=sys.executable` from
   client is typically wrong; `known_hosts=None` disables host verification in docs
   examples; no timeout on startup; generic failure hides remote stderr. Always
   preflight/probe and validate.
1. **Using a single env prefix shared by different platforms or concurrent writers**:
   Nextflow's lock+recheck and Snakemake's `.env_setup_done` show minimum concurrency
   handling; Snakemake lacks cross-process env lock; if implementing shared cache, use
   per-key lock/timeout/recheck/atomic rename and never write into existing valid env.
1. **Trusting `UploadDirectory`/`UploadFile` plugin cleanup**: no removal of old
   uploaded files/source versions on workers; stale modules can shadow new ones if
   multiple plugin registrations/paths; plan versioned source dirs + explicit
   `PYTHONPATH` ordering.

______________________________________________________________________

## 5. Open questions / things not verified locally

- Exact behavior of `Client.register_plugin` for plugins registered **before** a future
  worker joins if plugin setup fails on that future worker (client already returned;
  worker likely disconnects/logs; not tested). `[Open]`
- Whether Nextflow creates conda env exactly when task is submitted vs when task wrapper
  is generated (both are launch-process side; we observed lazy cache map and docs
  "automatically creates and activates"; no Nextflow binary to run).
  `[Open: timing detail only]`
- Whether Nextflow `CacheHelper.hasher` includes any additional platform/contents not
  obvious in CondaCache (we only read CondaCache; `CacheHelper` implementation not
  inspected). `[Open]`
- Snakemake's CLI `--job-deploy-sources` default discrepancy: `cli.py` uses
  `action="store_true"` (default False) while
  `RemoteExecutionSettings.job_deploy_sources` dataclass default is `True`; behavior
  likely depends on parser passing False explicitly; verify with a real non-shared-FS
  run before relying on default. `[Open]`
- Apptainer 1.5+/SingularityCE `oras://` multi-architecture SIF resolution caveats (Wave
  docs) may matter if pytask supports arm64 HPC later; not tested.
- Whether HPC sites in scope have Apptainer `--fakeroot`/user namespaces enabled for
  builds, or whether all image builds must happen outside (CI/Wave/registry); design
  should not assume build on compute/login node.
- Exact conda/uv/pixi environment relocation behavior for chosen cache root on Slurm if
  path differs between login and compute nodes: must be identical path; not verified on
  a real cluster (no cluster jobs launched). `[Open; must enforce/document]`
- `pixi`/`uv` can install from local cache offline if packages cached? Not tested;
  likely depend on package cache configuration (`UV_CACHE_DIR`, conda pkgs dirs). Need
  explicit offline bundle/prefetch if compute nodes truly lack network and shared env
  isn't prebuilt.
- Dask SSHCluster `remote_python` with wrapper command string (spaces) works only if
  remote shell/AsyncSSH executes command via shell syntax; not tested; treat as
  unsupported workaround.

______________________________________________________________________

## 6. References (accessed 2026-12-28 unless noted)

### Dask / Dask ecosystem

- Dask docs — SSH: https://docs.dask.org/en/latest/deploying-ssh.html
- Dask docs — CLI: https://docs.dask.org/en/latest/deploying-cli.html
- Dask docs — Python API/LocalCluster:
  https://docs.dask.org/en/latest/deploying-python.html
- Dask distributed docs — Plugins: https://distributed.dask.org/en/stable/plugins.html ;
  API: https://distributed.dask.org/en/stable/api.html
- Local source: `.venv/Lib/site-packages/distributed/deploy/ssh.py`, `deploy/spec.py`,
  `nanny.py`, `diagnostics/plugin.py`, `client.py`, `cli/dask_spec.py`,
  `cli/dask_worker.py`, `versions.py`; `dask/config.py` (installed
  `distributed 2026.1.0`, `dask 2025.12.0`).
- dask-jobqueue docs:
  https://jobqueue.dask.org/en/stable/generated/dask_jobqueue.SLURMCluster.html ;
  https://jobqueue.dask.org/en/stable/clusters-advanced-tips-and-tricks.html ; source
  `https://raw.githubusercontent.com/dask/dask-jobqueue/main/dask_jobqueue/core.py`
  (docs version 0.9.0).
- dask-cloudprovider docs: https://cloudprovider.dask.org/en/latest/aws.html ;
  https://cloudprovider.dask.org/en/latest/azure.html ; index
  https://cloudprovider.dask.org/en/latest/ (docs 2025.9.0+5).
- dask-mpi docs: https://mpi.dask.org/en/latest/ (docs 2026.3.1.dev2).
- Coiled docs: https://docs.coiled.io/user_guide/software/index.html ;
  `/software/sync.html` ; `/software/manual.html` ; `/software/docker.html` ;
  `/software/package_sync_limitations.html` ; blog "Just in time Python environments"
  (2023-02-23): https://docs.coiled.io/blog/just-in-time-python-environments.html

### Nextflow / Wave / Fusion

- Conda: https://www.nextflow.io/docs/latest/conda.html ; config:
  https://www.nextflow.io/docs/latest/reference/config/conda.html
- Containers: https://www.nextflow.io/docs/latest/container.html ; Apptainer:
  `/container/apptainer.html`; Singularity: `/container/singularity.html`; Charliecloud:
  `/container/charliecloud.html`
- Config apptainer: https://www.nextflow.io/docs/latest/reference/config/apptainer.html
- Spack: https://www.nextflow.io/docs/latest/spack.html
- Wave: https://www.nextflow.io/docs/latest/wave.html ; Wave docs:
  https://docs.seqera.io/wave , `/how-wave-works`, `/features/container-builds`,
  `/features/container-freezes`, `/install/`
- Fusion: https://www.nextflow.io/docs/latest/fusion.html
- Slurm executor: https://www.nextflow.io/docs/latest/reference/executor/slurm.html
- Env vars/offline/cache: https://www.nextflow.io/docs/latest/reference/env-vars.html ;
  https://www.nextflow.io/docs/latest/cache-and-resume.html
- Source (master, accessed 2026-12-28):
  - `https://raw.githubusercontent.com/nextflow-io/nextflow/master/modules/nextflow/src/main/groovy/nextflow/conda/CondaCache.groovy`
  - `.../container/SingularityCache.groovy`
  - `.../container/ApptainerCache.groovy`
  - `.../executor/SlurmExecutor.groovy`
- Issue #6140 (conda env recreated with Seqera / race):
  https://github.com/nextflow-io/nextflow/issues/6140

### Snakemake

- Distribution/reproducibility, conda, containers, containerize, offline:
  https://snakemake.readthedocs.io/en/stable/snakefiles/deployment.html
- CLI options: https://snakemake.readthedocs.io/en/stable/executing/cli.html
- Executor plugins: https://snakemake.readthedocs.io/en/stable/executing/executors.html
- Storage: https://snakemake.readthedocs.io/en/stable/snakefiles/storage.html
- Caching: https://snakemake.readthedocs.io/en/stable/executing/caching.html
- FAQ: https://snakemake.readthedocs.io/en/stable/project_info/faq.html
- SLURM plugin docs:
  https://snakemake.github.io/snakemake-plugin-catalog/plugins/executor/slurm.html
  (plugin `snakemake-executor-plugin-slurm`)
- Installed source inspected: `snakemake 9.27.2` sdist files `deployment/conda.py`,
  `deployment/singularity.py`, `deployment/containerize.py`, `workflow.py`, `dag.py`,
  `spawn_jobs.py`, `shell.py`, `settings/types.py`, `cli.py` (scratch venv
  `systems/smk-venv`).

### HPC runtimes / package tools

- Apptainer user guide: build env/cache:
  https://apptainer.org/docs/user/latest/build_env.html ; bind/mounts:
  `/bind_paths_and_mounts.html` ; Docker/OCI: `/docker_and_oci.html` ; fakeroot:
  `/fakeroot.html` ; MPI: `/mpi.html`
- Enroot: https://github.com/NVIDIA/enroot (README, `doc/usage.md`,
  `doc/configuration.md`)
- Pyxis: https://github.com/NVIDIA/pyxis
- Charliecloud 0.45.2: https://charliecloud.io/latest/index.html ;
  https://charliecloud.io/latest/best_practices.html
- Spack containers: https://spack.readthedocs.io/en/latest/containers.html
- conda-pack: https://conda.github.io/conda-pack/
- HPC blog: Cooperative Computing Lab, "Conda, Modules, and Containers: How to Manage
  Your Software Without Breaking the Cluster" (2026-07-07):
  https://ccl.cse.nd.edu/blog/2026/containers-on-clusters/
- `uv 0.14.0` local `uv sync --help`, `uv export --help`; `pixi 0.87.0` local
  `pixi install --help`, `pixi shell-hook --help`.
