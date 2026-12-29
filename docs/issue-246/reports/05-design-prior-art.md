# Issue #246 — Outside-the-lockfile design: source sync, caching, two-phase lifecycle, security, offline compute, and prior art

**Subagent 5 of 5** · Scope note: Coiled / Nextflow / Snakemake are covered in depth by
another agent; this document treats them at summary level and goes deep on the rest of
the prior art (Modal, Ray, Globus Compute, Parsl, Flyte, Prefect, jobflow, AiiDA, DVC,
Bazel, Nix/Spack, uv/pixi/conda-pack, Apptainer/Charliecloud) plus the dimensions that
are *not* about parsing a lockfile: how code gets to workers, how environments are
stored/cached/verified, how prepare is separated from activate, what happens on offline
HPC compute nodes, how failures are surfaced, and what the security model is.

Labels used below: **[Observed]** = verified from docs/source, **[Recommendation]** =
proposal for #246, **[Speculative]** = idea to explore, not settled.

______________________________________________________________________

## 0. Context: what pytask / pytask-parallel already assume

Relevant facts from the repo and pytask-parallel docs:

- Core pytask's experimental executor protocol (`src/_pytask/executors.py`) has
  `capacity()`, `submit()`, `shutdown()`. Instances are created at build startup;
  **worker provisioning must be deferred until first submission**, and shutdown must
  work without a submission. `capacity()` must be cheap and must not provision. Dynamic
  capacity can be announced via `notify_capacity_changed` passed to the executor
  factory. This is a good fit for lazy environment provisioning, but the scheduler
  interaction needs care (see §4.5).
- pytask already writes `.pytask/` per project (lock, runtimes, capture) and ignores
  `.git`, `.venv`, `.pixi` when collecting. Typical tasks are Python modules named
  `task_*.py`; dataflow is expressed with path nodes.
- pytask-parallel's current remote model: executors are
  `concurrent.futures.Executor`-like; registering with `remote=True` makes pytask
  "automatically sync local files to the workers" (task inputs and products are copied
  both ways, remote paths are temporary). Dask backend currently requires workflow code
  to live in an importable package because task functions are serialized by reference;
  cross-OS remote execution is blocked by pickling `pathlib.WindowsPath` vs `PosixPath`
  (issue #102). Coiled is the current cloud path.
- Consequence for #246: **do not conflate code sync with data transport**.
  pytask-parallel already has per-task input/product synchronization; environment
  provisioning adds a third, build-level artifact: the *project source snapshot* (task
  modules + importable packages + config needed to run them). Inputs/products stay on
  the transport. Also, provisioning an environment does not by itself fix cross-OS path
  pickling (#102) unless portable path serialization is addressed separately.

**Terminology used in this document**

| Term                        | Meaning                                                                                                                          |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| Coordinator                 | The machine running `pytask` (could be laptop, login node, or WSL).                                                              |
| Target                      | The machine/class of machines that execute workers (SSH host, Slurm compute node class).                                         |
| Environment provider        | Logic that turns project metadata (lockfile etc.) into a prepared environment (e.g. `uv`, `pixi`, `conda`, `image`, `existing`). |
| Workspace / source snapshot | Immutable, content-hashed copy of the project code sent to workers.                                                              |
| Artifact store              | Content-addressed / key-addressed cache for environment directories/bundles, source archives, logs.                              |
| Transport                   | SSH/Slurm/Dask RPC used to run commands and move bytes; also per-task file sync.                                                 |
| Prepare                     | Network-allowed, potentially slow build phase (login node, coordinator, or batch job).                                           |
| Activate                    | Offline, read-only, fast phase on compute nodes that turns a prepared env into a command/env.                                    |

______________________________________________________________________

## 1. Prior art matrix (non-Coiled/Nextflow/Snakemake focus)

| Tool                                                                      | Code/source sync                                                                                                                                                                                                                                        | Environment provisioning                                                                                                                                                                                                                                                                                                                      | Cache / store                                                                                                                                                                                                                                                                                                                           | Prepare vs activate                                                                                               | Lesson for pytask                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Modal**                                                                 | `Image.add_local_dir` / `add_local_python_source`: default `copy=False` **mounts at container startup**, `copy=True` bakes an image layer; ignores `.venv`, pyc, dotfiles for python source                                                             | Image recipes (`uv_project`, `pip_install`, Dockerfile); image build cache; sandboxes can snapshot filesystem/directory                                                                                                                                                                                                                       | Images + snapshots (TTL, default 30d; memory 7d); volumes have no locking, commit/reload explicit                                                                                                                                                                                                                                       | Image build (network) vs container startup mount; source mounts avoid image rebuild                               | Separate "environment image" (changes rarely, expensive) from "source mount" (changes constantly, cheap). Baking code into env couples invalidations.                                                                                                                   |
| **Ray `runtime_env`**                                                     | `working_dir` tar/zip uploaded, **content-hashed to a URI**; `.gitignore`/`.rayignore`; default excludes `.git`, `.venv`, `venv`, `__pycache__`; follows symlinks; 500 MiB local limit; `local://` points at a mutable path and *cannot detect changes* | Per-job/task `pip`, `conda`, `uv run`; `eager_install` default true; `setup_timeout_seconds`                                                                                                                                                                                                                                                  | Per-node cache under `/tmp/ray/session_latest/runtime_resources`; **separate cache per field** (working_dir, py_modules, conda, pip), 10 GB default each; ref-counted eviction; uploads pinned in GCS against premature eviction; `filelock` used against concurrent downloads                                                          | RuntimeEnvAgent on each node installs on task demand if `eager_install=False`                                     | Strong precedent for content-hashed code cache independent of env cache, and per-node agent + GC. `local://` is a documented footgun: mutable path, same URI can mean different code on different nodes.                                                                |
| **Globus Compute (funcX)**                                                | Functions are registered/serialized (SDK) and shipped to endpoint; no project working-tree sync                                                                                                                                                         | Default endpoint template uses `uv`: creates/reuses venv per submitting **Python + SDK version** under `~/.globus_compute/venvs/`, appends hash of `requirements` to env name; `venvs_dir` override for quota; container mode via `apptainer`/`docker`/`podman`; `endpoint_setup` runs before endpoint process; `worker_init` runs per worker | Venvs under home/scratch; no sophisticated shared cache; containers referenced by URI                                                                                                                                                                                                                                                   | Explicit two hooks: `endpoint_setup` (prepare, network-capable) vs `worker_init` (per-worker activation/env vars) | Closest prior art to what #246 needs on HPC: two-phase hooks + lock-like hash in env name + per-user/per-quota cache location. But default has no garbage collection and opaque serialization errors when Python/SDK differ — #246 should give much better diagnostics. |
| **Parsl**                                                                 | File staging via `File` + `Staging` providers (`NoOpFileStaging` for shared FS, HTTP/FTP/rsync/Globus); in-task vs separate-task staging; staging is negotiable (`can_stage_in/out`)                                                                    | No first-class env manager; providers accept `worker_init`, container images, modules; user is responsible for env consistency                                                                                                                                                                                                                | Delegated to Work Queue / provider; file names used as cache key when `use_cache=True`                                                                                                                                                                                                                                                  | `worker_init` on worker start; no declared prepare phase                                                          | Data staging is orthogonal and replaces/separates from executor logic; in-task staging is a pattern for compute-side materialization. Env provisioning is the gap Parsl leaves to users.                                                                                |
| **Flyte**                                                                 | Two layers: **image build** (declared deps, cached) vs **fast registration** code bundle (tarball uploaded to blob store, unpacked at task startup)                                                                                                     | Container image build from declared dependencies with change detection/cache; BYO image                                                                                                                                                                                                                                                       | Container registry + blob store for code; image build cache                                                                                                                                                                                                                                                                             | Image build happens in CI/registration; task startup downloads code                                               | Validates the "env layer vs code bundle" split and that code bundles should be downloaded separately, never baked into the env. Pull-based startup is practical but assumes blob store reachable from workers (not offline HPC).                                        |
| **Prefect**                                                               | Storage block decides where flow code lives; workers pull from it (git, S3, etc.)                                                                                                                                                                       | Infrastructure block decides where it runs (Docker, Kubernetes, process); no general lockfile-to-env provisioning                                                                                                                                                                                                                             | Not an env cache                                                                                                                                                                                                                                                                                                                        | Deployment storage vs worker infrastructure                                                                       | Clean conceptual split: *artifact location* (storage) vs *execution runtime* (infrastructure). Map to pytask: artifact store vs executor vs environment provider.                                                                                                       |
| **jobflow / jobflow-remote (FireWorks)**                                  | jobflow-remote runs a **remote runner daemon** on the HPC side that receives jobs, stages files, submits to scheduler, retrieves outputs; state in a JobStore DB                                                                                        | Uses whatever environment the remote runner lives in; no per-project env provisioning                                                                                                                                                                                                                                                         | No env cache; file transfer managed by runner                                                                                                                                                                                                                                                                                           | Runner daemon can be prepared/started once; jobs submitted later                                                  | Daemon-on-remote-side is a heavier alternative to direct SSH; also illustrates that host-side job submission is a distinct responsibility from env preparation. Overkill for MVP.                                                                                       |
| **AiiDA**                                                                 | Computer (transport + scheduler + scratch) and Code are separate configured entities; CalcJobs stage inputs into a remote working directory via transport and retrieve outputs; `prepend_text`/`append_text` wrap code execution                        | Assumes environments are set up beforehand (modules/conda); `prepend_text` is the activation hook; provenance stored per node                                                                                                                                                                                                                 | AiiDA repository (content-addressed-ish file store) for local provenance; not an env cache                                                                                                                                                                                                                                              | Code/environment setup is external; every calc job creates a clean remote working dir                             | Separation of transport/scheduler/code/remote workdir and the habit of recording *what ran where*. But `prepend_text` shell snippets are exactly the fragile activation approach #246 should replace with a typed activation object.                                    |
| **DVC**                                                                   | Not for code (delegates to git); `.dvc` files are pointers with MD5; directory trees have JSON manifests with per-file hashes                                                                                                                           | N/A                                                                                                                                                                                                                                                                                                                                           | `.dvc/cache/files/md5/ab/cdef...` content-addressed store; push/pull to remote (S3/SSH); local cache can be shared/hardlinked                                                                                                                                                                                                           | `dvc add/commit` vs `dvc checkout/push`                                                                           | Good model for manifest hashing of directory trees (sharded digest paths, pointer separate from bytes). No locking/atomic publish story; not enough on its own.                                                                                                         |
| **Bazel remote execution**                                                | Inputs addressed by digest; action digest = hash(command, inputs, env); tree/directory protos                                                                                                                                                           | Toolchains/container images are action inputs, not managed                                                                                                                                                                                                                                                                                    | **CAS** (bytes by SHA-256) distinct from **Action Cache** (action digest → result metadata/exit code); remote cache is an HTTP key/value API                                                                                                                                                                                            | Execution sandbox vs cache lookup                                                                                 | Separate *content storage* from *derivation result lookup*; a cache hit is the pair (spec key → metadata, bytes). Also: env selection is part of the action key, not implicitly ambient.                                                                                |
| **Nix**                                                                   | Source hashes/tarballs; store paths include input hash; content-addressed derivations are experimental and struggle with self-references                                                                                                                | Declarative derivations, binary substituters                                                                                                                                                                                                                                                                                                  | `/nix/store/<hash>-name` immutable; binary caches; GC roots                                                                                                                                                                                                                                                                             | Build vs substitute vs run; closure is relocatable only via rewriting (hard)                                      | Immutability and GC roots are great; **absolute store paths make artifacts non-relocatable** — a direct warning for Python venvs built at one path.                                                                                                                     |
| **Spack**                                                                 | Source hashing part of spec hash                                                                                                                                                                                                                        | Input-addressed spec hash → install prefix; relocatable via padded prefixes, RPATH patching, `sbang`; v1.0 content-addressed buildcache (atomic ops, signing)                                                                                                                                                                                 | Shared install trees + buildcache (filesystem or OCI/S3); binary distribution with signatures                                                                                                                                                                                                                                           | Build/install on login/build nodes, run on compute                                                                | Real HPC precedent: install trees on shared FS, relocation is hard, buildcache enables reuse and atomicity; signatures trusted.                                                                                                                                         |
| **uv**                                                                    | N/A (installs env)                                                                                                                                                                                                                                      | `uv sync --frozen/--locked`, `--no-install-project`, `--no-install-workspace`, `uv venv --relocatable` (not yet for `sync`, issue #21945)                                                                                                                                                                                                     | Multi-bucket cache (`wheels`, `archive-v0`, `files-v0`, ...): content-addressed unzipped wheels stored once and **symlinked** into entries so directories can be atomically replaced; hardlinks into envs require same filesystem; local dir deps keyed on **mtime heuristic** unless `tool.uv.cache-keys`; HTTP caching for registries | `uv sync` on builder; env activated later by path                                                                 | Cache design is a blueprint (shards, content-addressed files, atomic directories via symlink). Pitfalls: mtime-based invalidation for local dirs; same-FS requirement for hardlinks; venv absolute paths.                                                               |
| **pixi**                                                                  | N/A                                                                                                                                                                                                                                                     | Cross-platform lockfile (`pixi.lock` contains all environments/platforms, exact builds/hashes); environment hash includes lock data **plus activation scripts/env**                                                                                                                                                                           | Uses conda-style package caches/prefixes                                                                                                                                                                                                                                                                                                | `pixi install --locked` can prepare prefix; activation by path                                                    | Lock already encodes platform + env; key must include selected environment/features and activation config.                                                                                                                                                              |
| **conda-pack**                                                            | N/A                                                                                                                                                                                                                                                     | Packs an existing conda env into tar; unpack on target then run `conda-unpack` to rewrite hard-coded prefixes                                                                                                                                                                                                                                 | Archive itself; requires package cache at pack time                                                                                                                                                                                                                                                                                     | Pack on login, unpack+fix on target                                                                               | **One-shot relocation**: after `conda-unpack` it cannot be moved again; unmanaged/pip files are less robust; OS must match. Shows relocation is doable but fragile; also a good "bundle" materialization option.                                                        |
| **Apptainer**                                                             | N/A (container image is env)                                                                                                                                                                                                                            | Pull/build SIF; fakeroot builds unprivileged (constraints on NFS/Lustre); run read-only                                                                                                                                                                                                                                                       | `$HOME/.apptainer/cache`, `APPTAINER_CACHEDIR` must be **unique per user (cannot be shared)**, content-hash named; cache concurrency only safe where atomic rename works; on uncertain FS pre-pull one SIF and run that instead of remote URL from parallel nodes                                                                       | Build/pull on login or build job; execute SIF on compute (offline, read-only)                                     | Single-file SIF on shared FS avoids NFS metadata storms; never share Apptainer's cache dir; pull once during prepare; fakeroot/build temp dirs should be local FS, not NFS/Lustre.                                                                                      |
| **Charliecloud**                                                          | N/A                                                                                                                                                                                                                                                     | Fully unprivileged build/run, no setuid helpers; SquashFS single-file images                                                                                                                                                                                                                                                                  | SquashFS image files                                                                                                                                                                                                                                                                                                                    | Build vs run                                                                                                      | SquashFS reduces metadata traffic on parallel FS and avoids setuid requirements; good target for a later "bundle" mode.                                                                                                                                                 |
| **Coiled / Nextflow / Snakemake** (high-level; other agent covers detail) | Coiled package sync; Nextflow/Snakemake stage scripts and work dirs via shared FS/storage                                                                                                                                                               | Coiled conda/pip/uv sync + container images; Nextflow conda/containers/Wave (on-demand container build); Snakemake conda/containers, `--sdm`, env deployment via `--conda-create-envs-only`                                                                                                                                                   | Coiled cloud cache; Nextflow work/cache dirs and Wave registries; Snakemake conda envs/containers cached on disk                                                                                                                                                                                                                        | Nextflow/Snakemake separate env creation/deployment from job execution; Coiled lazily provisions cluster          | Validates demand-driven provisioning, packaging env as container/SIF, and explicit "deploy/create envs first, then run offline" modes.                                                                                                                                  |

______________________________________________________________________

## 2. Source / code synchronization (outside the lockfile)

### 2.1 What "code" means here

The build needs on every worker:

1. **Task modules and importable project packages** (anything `import`ed by task code).
1. **Static resources needed at import/run time** that live in the repo (templates,
   JSON/YAML configs, fixtures). Not large data inputs — those stay on pytask's existing
   per-file transport.
1. **Project metadata** needed to validate the environment (lockfile,
   `pyproject.toml`/`pixi.toml`) and possibly to activate it.

It does **not** need `.git` history, `.venv`/`.pixi`, `__pycache__`, build outputs, or
task products. Those must be excluded by default.

### 2.2 Why not `git archive` / `git stash` / `git bundle`?

- **`git archive`** [Observed] only includes a committed tree: no staged, unstaged, or
  untracked files; ignores submodules (contents are a separate repo); applies
  `export-ignore` and `export-subst` from `.gitattributes`; applies checkout/eol
  conversions that may differ from the local working tree; and LFS files may become
  pointer files. It is the wrong primitive for "run the exact code I have locally,
  including dirty changes".
- **`git stash create`** captures tracked changes (and with `-u` untracked) but mutates
  refs/state, excludes ignored files by design, and creates coupling to git
  availability/config. Also not atomic with respect to concurrent writes.
- **`git bundle`** ships history and still needs a checkout; no untracked files.
- **`rsync` directly into a live workdir** has time-of-check/time-of-use races: workers
  can observe a half-updated tree, and code changing mid-build means task A and task B
  run different code. rsync's quick check (size+mtime) also misses same-size same-second
  edits unless `--checksum` is used.

**Recommendation:** build an immutable **workspace snapshot** by walking the local
working tree (respecting ignore rules), hashing contents, and packing an archive (or
per-file CAS blobs later). This handles dirty working trees, untracked files, and
non-git projects uniformly. Git can be used as an *accelerator/advisor* (ignore
classification, detecting LFS/submodules), never as the sole contents source.

### 2.3 Snapshot algorithm (MVP)

1. Determine roots: project root (pytask `config["root"]`) plus explicitly configured
   `code.include` globs. Default: everything under project root not excluded.
1. Exclusion rules, in order (gitignore semantics):
   - Built-in defaults: `.git/**`, `.hg/**`, `.svn/**`, `.venv/**`, `venv/**`,
     `.pixi/**`, `__pycache__/**`, `*.pyc`, `.pytest_cache/**`, `.mypy_cache/**`,
     `.ruff_cache/**`, `.pytask/**` (local lock/state/logs), `.tox/**`, `.nox/**`,
     `*.egg-info/**`, `build/**`, `dist/**`. (Mirrors Ray's default excludes and
     pytask's own ignore lists; configurable.)
   - `.pytaskignore` (project-specific, checked into the repo, same syntax as
     `.gitignore`; analogous to Ray's `.rayignore`).
   - `.gitignore` files in the tree (including nested), opt-out via
     `code.respect_gitignore = false`. Do **not** read global git excludes by default
     (not reproducible across machines).
   - Explicit `code.exclude` then `code.include` overrides (document precedence;
     recommend explicit include wins over ignore defaults? Safer: allow `!pattern`
     re-inclusion per gitignore rules, plus `include` globs as roots).
1. Walk with `os.scandir`, `follow_symlinks=False`, sorted by POSIX relative path bytes
   (UTF-8 with `surrogateescape` where possible; reject NUL/newline in names with a
   clear warning; detect case-fold collisions for case-insensitive local FS vs
   case-sensitive remote).
1. For each entry produce a canonical manifest entry:
   - `path` (POSIX separators, relative, no leading `./`),
   - `type`: `file` | `symlink` (directories are implicit; empty dirs are not
     materialized — or record them if needed; typically irrelevant for Python code),
   - `size`, `sha256`,
   - `executable: bool` (only the owner-execute semantic, normalized; no full mode bits,
     no setuid),
   - `symlink_target` for symlinks (must be relative and resolve inside the snapshot
     root; otherwise reject or skip with warning — an escaping symlink could read
     arbitrary host files on extraction).
1. Canonicalize the manifest as newline-delimited JSON (or canonical JSON) in sorted
   path order, prefixed by `schema_version`, and hash it:
   `snapshot_digest = sha256(manifest_bytes)`. The optional archive adds a second
   digest; the snapshot identity is the manifest digest (with archive bytes verified).
1. Create the archive from **the same read pass** to avoid mixing versions: stream each
   file into `tar` (or `tar.zst`) while hashing; for large files this avoids reading
   twice. If any file's stat changes during the pass (size/mtime/ctime), re-stat; if
   changed, abort and retry once, then error
   `PYTASK-CODE-003 source changed during snapshot` (actionable: stop editors/running
   generators). Alternatively pre-copy into a staging dir with hardlinks, then
   hash/archive the staging copy (hardlinks still share inode if modified in place —
   copy-on-write reflink or real copy is safer; hashing-while-archiving + re-stat is the
   lightweight approach).
1. Archives: deterministic tar headers (sorted entries, fixed mtime/uid/gid=0,
   normalized uname/gname, no PAX noise) so identical content gives identical archive
   digest (nice-to-have; not required if keyed by manifest). Compress with zstd if
   available, else gzip. Set file modes from manifest (0644/0755 only).
1. **Local stat index** to avoid rehashing everything every build: cache
   `(abs path, size, mtime_ns, ctime_ns, inode/volume id) -> sha256` in coordinator
   state (outside the project tree, e.g. user cache keyed by project path). This is only
   an optimization: final identity is always the content manifest digest.
   Invalidate/refresh when stat differs or on `--refresh`; beware mtime granularity and
   tools that preserve mtime — ctime changes on POSIX on any metadata/content change,
   but not on Windows; for local-directory sources uv documents its mtime heuristic and
   `cache-keys` escape hatch — we should use size+mtime_ns+ctime_ns but be ready to
   rehash.

**Pitfalls and explicit handling**

| Pitfall                                               | Why it breaks naive approaches                                                                                                                    | Handling                                                                                                                                                                                                                                 |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **mtime granularity / preserved mtime**               | FAT 2s, some FS 1s; copying/unpacking can preserve mtime; uv itself warns local dirs are keyed by mtime. Same-size edit in same second is missed. | Never key on mtime; use size+mtime_ns+ctime_ns only as an optimization hint, verify content when hint is ambiguous or on retry; always store content digest.                                                                             |
| **Ignored-but-needed files**                          | Users sometimes rely on a gitignored config or generated file.                                                                                    | Respect `.pytaskignore`/`.gitignore`; allow explicit includes; **warn** (once) about excluded files that look like code? Don't print secrets. Provide `pytask code plan` listing included/excluded and total size.                       |
| **Untracked / staged / unstaged**                     | `git archive` misses all of them.                                                                                                                 | Snapshot from filesystem, not git index. Default include untracked non-ignored files (new task modules are common).                                                                                                                      |
| **Submodules**                                        | Contents are a separate repo; `.git` is a file; nested repo may be uninitialized.                                                                 | Treat submodule working trees like normal directories (skip `.git`), respecting their own ignore rules; if nested `.git` found and not initialized (empty), warn; make policy configurable (`code.submodules = "include" \| "exclude"`). |
| **Git LFS**                                           | If LFS smudge is skipped, working tree contains a small text pointer; snapshot silently ships pointer, tasks fail or produce wrong results.       | Detect LFS pointer signature (`version https://git-lfs.github.com/spec/v1`) and/or `filter=lfs` attribute; error by default with remediation `git lfs pull`; allow override.                                                             |
| **Line endings / filters**                            | Windows checkouts may have CRLF; `git archive` may apply eol conversion; `.gitattributes` filters (`ident`, `smudge`) can rewrite bytes.          | Snapshot bytes exactly as on disk so remote runs the same bytes as local. Option `code.eol = "preserve" \| "lf"` (default preserve). Mention in docs that switching CRLF/LF changes snapshot key.                                        |
| **Symlinks**                                          | Windows checkout may materialize copies or need privileges; symlinks pointing outside root leak host files; absolute symlinks break remotely.     | Record symlink target; reject/escape-warn targets outside root; option to dereference (`follow_symlinks`) with cycle detection; on Windows if symlink can't be created (unprivileged), fall back to copying content with warning.        |
| **Executable bit**                                    | NTFS has no exec bit; tarballs made on Windows lose `+x` for shell scripts.                                                                       | Record executable bit from source mode where available; on Windows, infer exec for files with shebang or known extensions (`.sh`) when configured; run scripts via `bash`/`python` explicitly on remote.                                 |
| **Case-insensitive local FS → case-sensitive remote** | Two files differing only in case can't exist locally, but a snapshot from a case-sensitive FS sent to Windows/macOS can collide.                  | Detect collisions in manifest; warn/error before extraction when target semantics unknown.                                                                                                                                               |
| **Non-UTF-8 / odd filenames**                         | Newlines, non-UTF8 bytes break naive line-based manifests and shell quoting.                                                                      | Record path bytes in manifest; never pass paths through shell strings; validate/reject NUL, newline, and `..`.                                                                                                                           |
| **Large data in snapshot**                            | Packaging datasets makes every source upload huge and slow; also bloats snapshots.                                                                | Default size budget (e.g. 100 MiB warn, 500 MiB error configurable); exclude common data extensions or require explicit include; keep data on pytask's transport. Log snapshot size per build.                                           |
| **Files changing during build**                       | Workers can see mixed source versions; hash and archive can disagree.                                                                             | Immutable snapshot at build start; hash+archive single pass with re-stat; tasks use snapshot path (read-only) not live working tree. Rebuild after edits in same process? Not supported; each build has one snapshot.                    |
| **Source secret files**                               | `.env` with credentials may be untracked & not ignored.                                                                                           | Respect ignore; do not sync secrets by default; warn if files match common secret names and aren't ignored; scanner optional; never log contents.                                                                                        |
| **Line endings / archive extraction**                 | Archive may contain path traversal, absolute paths, symlink escapes.                                                                              | Secure extraction (see §5.5): Python `tarfile` `filter="data"` on a patched Python plus strict custom checks; verify archive digest; extract to fresh dir.                                                                               |

### 2.4 Cache, transfer and incremental sync

- **Content-addressed source cache** (local coordinator + shared target store): key =
  manifest digest (and schema version). Store archive
  `code/<digest[:2]>/<digest>.tar.zst` plus manifest. Workers may also keep a node-local
  cache of extracted snapshots (read-only dirs), or the shared store can hold extracted
  snapshot dirs `<store>/code/<digest>/` (cheap on shared FS, single rename publish).
- **MVP transfer:** upload the archive once per target/store if absent (check marker on
  remote), extract to a per-store or per-node directory, and run workers with `cwd` =
  snapshot root and `PYTHONPATH` containing snapshot root (or configured package roots).
  For Dask, `working_dir` is not appropriate because Dask won't manage pytask's
  environment; instead the launcher passes the snapshot path and workers chdir there.
  Harmless to add snapshot root to `PYTHONPATH`; avoid adding `src/` twice.
- **Incremental sync (later):** manifest diff between previous snapshot on target and
  new snapshot; upload only missing blobs; either per-file CAS (object store friendly)
  or build a delta tarball of changed files plus a delete list (apply via atomic
  directory swap / new snapshot dir). For large single files edited often, rsync-style
  rolling checksum is an optimization; but *code* files are usually small, so file-level
  content addressing is sufficient and simpler. Don't rsync into live dirs; always
  materialize a new snapshot directory then switch pointer.
- **Shared-FS fast path:** if project root is visible identically on workers, copying is
  wasteful but using the live tree is dangerous (Ray's `local://` warning: two nodes can
  run different code under the same reference). Recommendation: still create an
  immutable snapshot directory (hardlink or copy on shared FS) and use that; offer
  `code.sync = "shared-live"` only as an explicit expert escape hatch with a warning
  that edits during a build invalidate reproducibility.
- **What source changes invalidate:** only the workspace snapshot key. The environment
  key is independent (see §3.1) because the project itself is *not* installed into the
  environment (`--no-install-project`, and for uv workspaces also
  `--no-install-workspace`); it is supplied via snapshot + `PYTHONPATH`/cwd. Task
  results rerun according to pytask's normal task-file/input hashing. Changing source
  must never rebuild dependencies. Conversely, snapshot reuse across builds: same dirty
  tree hash → same snapshot; reverting a change returns to the previous snapshot (cache
  hit).

### 2.5 Source snapshot vs data transport vs environment — boundaries

| Artifact                          | Owned by                                                  | Lifetime                  | Keyed by                           | Cacheable?                                  |
| --------------------------------- | --------------------------------------------------------- | ------------------------- | ---------------------------------- | ------------------------------------------- |
| Project source snapshot           | New workspace-sync component (shared by remote executors) | One per build (immutable) | Manifest digest of code            | Yes, content-addressed                      |
| Task inputs/products              | Existing pytask-parallel file transport                   | Per task/file             | Path + pytask hash/lock semantics  | Existing behavior; may reuse transfer cache |
| Prepared environment              | Environment provider                                      | Persistent across builds  | Env spec key + target + recipe     | Yes, artifact store                         |
| Environment bundle/image artifact | Provider materialization                                  | Persistent                | Env key + materialization + target | Yes, blob store                             |
| Activation/config                 | Provider pure function                                    | Per job                   | env key + job paths                | No                                          |
| Build metadata/provenance         | Executor/pytask lock                                      | Per build                 | Build id                           | No                                          |

______________________________________________________________________

## 3. Environment caching, artifact stores, and keys

### 3.1 Environment key: what must be in it

An **input-addressed** key (like Spack/Bazel action digest; not a content hash of the
final tree) is the right primary key because we cannot hash a venv before building it.
Compute:

```
env_key = sha256(canonical_json({
  "key_schema": 1,
  "provider": "uv" | "pixi" | "conda" | "image" | ...,
  "provider_recipe": <version of our build recipe/provider plugin>,
  "lock": {"path": "uv.lock", "sha256": "<bytes hash>", "lock_schema": "..."},
  "selection": {"groups": [...], "extras": [...], "environments": [...],
                "features": [...], "dev": bool, "all_packages": bool},
  "manifest_env_digest": <hash of env-affecting manifest sections only, where tool defines them>,
  "install_policy": {"no_install_project": true, "no_install_workspace": true},
  "target": {"os": "linux", "arch": "x86_64", "libc": "glibc-2.28",
             "python_impl": "cpython", "python_version": "3.12.7", "abi": "cp312"},
  "base": {"image_digest": "sha256:...", "system_modules": [...], "existing_python": "..."},
  "index": {"url_canonical": "https://pypi.org/simple"}  // strip credentials!
}))
```

Notes / decision points:

- **Target must be probed on the compute side**, not the coordinator (a Windows/macOS
  laptop sends Linux workers; login node may differ from compute node glibc or
  container). Cache probe results keyed by target identity string + probe recipe
  version; allow explicit `target.platform` override for restricted/offline clusters.
- **Interpreter** matters for extension wheels and ABI: include implementation
  (CPython/PyPy), `major.minor.micro`, ABI tag if PyPy/free-threaded. Prefer an
  interpreter that is *inside or pinned next to* the environment (uv-managed standalone
  Python or container) rather than whatever `python3` happens to be on compute; key
  includes its provenance. If env symlinks to `~/.local/share/uv/python/...`, that path
  must exist on compute too (shared FS or copied).
- **Selection**: uv groups/extras, pixi environment/features; pixi's own environment
  hash already covers lock subset + activation scripts/env — mirror what the tool itself
  considers environment identity where possible; for uv include chosen flags and
  relevant `[tool.uv]` config (sources, build constraints) because they change resolved
  installs.
- **Provisioning config**: index URL (canonical, credential-stripped; credentials are
  not part of key), `--no-build`/only-binary policy, extra env vars that affect
  resolution (e.g. `UV_EXCLUDE_NEWER`, `UV_INDEX_*` via explicit allowlist), installer
  flags. Do **not** include cache directory, target hostname, paths to project, or
  timeout values.
- **Non-relocatable path issue**: if materialized venv hardcodes its install path, the
  key must effectively pin the path (via canonical store root) — either build directly
  at the final canonical path or use a relocatable bundle whose content is
  path-independent. Do not let two different store mount points silently share a
  non-relocatable key.
- **Materialization key**:
  `artifact_key = hash(env_key, materialization, target_staging_path?)`. For
  directories: path is fixed by store root; for bundles: env_key + bundle
  format/compression; for images: image digest (content-addressed).
- **Recipe versioning**: changing how pytask invokes uv/pixi (flags, python bootstrap,
  compile settings) must invalidate old caches; bump a recipe version constant
  consciously (or hash the relevant code).
- **Lock drift validation**: before trusting a key, validate lock against manifest using
  the tool (`uv lock --check`; `pixi` locked install check or equivalent; exact commands
  to verify per version). If stale → fail `PYTASK-ENV-104` with remediation; never
  silently re-lock (different key, non-reproducible). In prepare, use locked mode
  (`uv sync --locked --no-install-project --no-install-workspace --frozen` is
  conflicting/unsafe: `--frozen` will use a stale lock without checking; prefer
  `--locked` so drift errors, or pre-validate then `--frozen`). Label exact flags per
  tool version as an implementation detail to test.
- **Do not include the source snapshot digest in env_key.** Code and environment have
  independent keys (Modal/Ray/Flyte lesson).
- **Should env_key enter pytask's task skip decision?** If package versions change, task
  products may be stale even though inputs didn't change. [Recommendation] record
  env_key in per-task execution provenance and include it in the skip fingerprint for
  tasks executed under a remote executor (configurable
  `invalidate_on_environment_change = true`). Otherwise changing a pin silently reuses
  old outputs. This is a separate integration change in pytask core/plugin, flag it as
  an open decision.

### 3.2 Store layout and locations

[Recommendation] two logical stores; same interface:

1. **Coordinator local cache** (always): `$XDG_CACHE_HOME/pytask` or `~/.cache/pytask`
   (Windows `%LOCALAPPDATA%\pytask\cache`), overridable by `PYTASK_CACHE_DIR` / config.
   Holds source archives, manifests, prepared bundle blobs, logs, stat indexes.
   Disposable.
1. **Target artifact store** (for remote): a directory on a filesystem visible to
   prepare and compute, e.g. `$SCRATCH/.pytask/store` or a project-adjacent shared path
   configured explicitly. Resolve `$SCRATCH`/`$HOME` on the target side, not
   coordinator. Optional read-only shared store list for admin/CI-published envs.
1. **Object store** (later): S3/MinIO/GCS or OCI registry. Only immutable
   blobs/archives/images; object stores are poor for live venv directories (many small
   objects, no rename, request costs). Needs credentials and egress; not appropriate for
   air-gapped compute.

```
<store>/
  schema.json                       # store format version + capabilities
  envs/
    <env_key>/                      # immutable prepared environment (venv prefix as built)
      .pytask-env.json              # completion marker + metadata (written last)
      ...venv tree...
  blobs/
    sha256/<aa>/<digest>            # archives, SIFs, bundle tarballs; immutable
  code/
    <snapshot_digest>/              # optional extracted source snapshot (read-only)
      .pytask-complete
      <project files...>
  artifacts/
    code/<aa>/<snapshot_digest>.tar.zst
  locks/
    <key>.lock/                     # mkdir-based lock dir with owner/lease info
  tmp/
    <build_uuid>/                   # staging; never read by consumers
  logs/
    <key>/<timestamp>-<host>.log
  trash/
```

Location conventions and pitfalls:

- **Per-user vs shared:** default store must be per-user (`$SCRATCH` of the user or
  `~/.cache/pytask`). A shared store used across users should be read-only to consumers
  (published by CI/admin or a designated builder); see §5. `$HOME` is often
  quota-limited (Globus Compute docs explicitly add `venvs_dir` for this); default to an
  explicit configured path rather than guessing `$SCRATCH`; provide
  `pytask env path --executor slurm` to print resolved paths.
- **Mount path identity:** venvs embed absolute prefixes. Verify with a sentinel file at
  activation that the store root seen on compute equals the prepare-time root; if not,
  fail `PYTASK-ENV-207` with details, or switch to bundle materialization. Do not
  attempt sed-rewriting venv prefixes at runtime.
- **Read-only FS:** activation never writes into env root. Set
  `PYTHONDONTWRITEBYTECODE=1` (or precompile during prepare) and redirect `TMPDIR`,
  `XDG_CACHE_HOME`, `MPLCONFIGDIR` to per-job scratch. Some packages try to write into
  site-packages at import (rare); document/surface clearly.
- **No hardlinks across filesystems:** uv's cache should be on the same filesystem as
  env prefix when possible; if using a build cache in `$SCRATCH`, configure
  `UV_CACHE_DIR` next to env store. Otherwise copies (slower, more space) still work.
- **GC:** cheap policy for MVP: leave entries; provide
  `pytask env gc --max-age 30d --max-size 20GiB` that removes only unlocked entries,
  renaming to `trash/` first; never run automatic GC on shared store; record last-used
  in a per-user sidecar (not rely on atime, often `noatime`/`relatime`); protect envs
  referenced by a running build via their lock file. Cache reuse across builds is the
  default; TTL default off for local user cache, explicit for shared/CI.
- **Cross-build/cross-project reuse:** key does not include project path or project
  name, so two projects with identical lock+selection+target share an env (desirable).
  If project A and B both install same lock but different workspace members, with
  `--no-install-workspace` the env contains only third-party deps and is safely shared;
  workspace code always comes from snapshot. Verify this property in tests (two
  different projects same lock → one env).

### 3.3 Concurrency, atomic publish, and corruption

Observed from Apptainer/uv/Spack:

- Apptainer's cache is concurrency-safe only on FS with atomic rename; on Lustre rename
  atomic only within one MDT, on NFS only per client. **So don't assume directory rename
  is atomic on HPC shared FS.**
- uv stores unzipped wheel directories in a canonical `archive-v0` bucket and symlinks
  into consumers so directories can be atomically replaced; on Windows uses link files;
  hardlinks only same FS.
- Spack v1.0 moved to content-addressed buildcache to make operations atomic.

[Recommendation] protocol:

1. **Single-flight in-process:** `EnvironmentManager` keeps
   `dict[env_key, Future[PreparedEnvironment]]`; concurrent tasks/build threads await
   the same future.
1. **Cross-process lock:** create `locks/<key>.lock/` with `os.mkdir` (atomic on POSIX
   local FS; usually on NFS/Lustre, with caveats) and write `owner.json` (`hostname`,
   `pid`/job id, `started_at`, `heartbeat_at`, `user`). Poll with backoff up to timeout;
   if lock exists:
   - read owner; if fresh (within stale TTL, e.g. 2× build timeout or heartbeat
     refreshed every 30 s) → wait; periodically re-check for published env.
   - if stale (mtime older than stale TTL) → attempt takeover: rename lock dir to
     `locks/<key>.stale.<uuid>` (atomic rename if FS allows; if not, remove only after
     double-checking age+marker) then recreate; log warning.
   - Never steal a lock whose owner is alive on this host (check pid) or marked with
     current Slurm job id.
1. **Staging:** build under `tmp/<uuid>/` on the same filesystem as the store. For
   non-relocatable venvs that must be created at their final absolute path (uv without
   relocatable sync), the pragmatic exception: hold the lock, create at `envs/<env_key>`
   directly while **no completion marker exists**. Consumers treat an entry without a
   valid marker as absent. On failure/cancel, remove/rename the incomplete directory
   while still holding the lock. On crash, next builder under lock sees no marker and
   removes it before rebuilding. If the tool supports relocatable creation at a neutral
   path, prefer staging+rename.
1. **Publish:**
   - If materializing a directory and relocatable: build in staging, write
     `.pytask-env.json` last inside staging, `fsync` files + directory (best effort),
     then `os.rename(staging, envs/<env_key>)` if destination does not exist
     (`FileExistsError` = someone else won; verify theirs and use it). If rename is not
     atomic across clients (NFS), consumers still gate on marker; if marker appears
     before data is visible due to client caching, add a short grace/revalidation or use
     complete-marker-last + marker names final directory (`envs/<env_key>` symlink?
     symlinks also racily cached). Simplest robust rule on shaky FS: after rename,
     `verify()` on a second connection (or require prepare and compute mount visibility
     test). Document limitation.
   - If staging at final path: write all data, flush, then atomically create marker
     `.pytask-env.json.tmp` and rename to `.pytask-env.json` (single-file rename is
     atomic on most FS; if not, consumers must validate JSON and retry). The presence of
     a parseable marker with matching `env_key` is the commit point.
   - Blobs/archives: upload to temp name, fsync, rename to `blobs/sha256/...`; verify
     existing blob digest cheaply if size differs; never overwrite an existing blob with
     different bytes (treat as corruption).
1. **Validation of marker (`verify`):** schema version, `env_key` matches expected,
   `target` platform compatible (os/arch/libc/python), `recipe_version`, `provider`,
   `complete: true`, file count/total size, manifest digest if stored. Cheap verify =
   marker + root exists + python executable exists/executable (+ platform probe cached).
   Deep verify = walk tree and compare against stored manifest/per-file sha256 (explicit
   `pytask env verify --deep`, or when store is shared/untrusted). Corrupt/incomplete →
   quarantine (`envs/<key>.corrupt-<ts>` or delete if owned) and rebuild once; if
   failure repeats, error.
1. **No in-place mutation of published envs.** Updating a package = new lock = new key.
   Force rebuild after changing recipe = bump recipe version or explicit
   `pytask env remove <key>` (refuse if locked/in use; otherwise rename to trash).
1. **Logs:** write prepare stdout/stderr to `logs/<key>/<timestamp>-<host>.log` (0600,
   redacted) and stream/progress to coordinator. On repeat hits, reuse.

### 3.4 Materialization modes

| Mode                                                                                      | How prepared                                                                                                          | Activation                                                                                                                                        | Pros                                                                                                                     | Cons                                                                                                                                                                                                                                                                                                       | Use                                                           |
| ----------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| **In-place shared dir** (`venv`/`conda` prefix)                                           | Tool creates env at canonical `<store>/envs/<env_key>` on shared FS (or staging+rename if relocatable)                | Point launcher to `<root>/bin/python`, set PATH/VIRTUAL_ENV                                                                                       | Fast (no copy); works with uv/pixi directly; one build per key                                                           | Prefix path must match on compute; many small files on NFS/Lustre → slow imports; requires writable shared FS at prepare; absolute paths                                                                                                                                                                   | MVP for SSH/Slurm with shared FS                              |
| **Relocatable bundle** (`tar.zst` venv with `uv venv --relocatable` caveats / conda-pack) | Build at neutral path (relocatable), pack; prepare stores blob and optionally extracts into shared store              | On compute, per-node (or per-job) atomic unpack to local scratch (or shared if no local) + run `conda-unpack` once; marker prevents double-unpack | Handles non-shared / read-only / differing mount paths; local disk fast imports; single file on shared FS if kept packed | Unpack cost per node (~seconds–minutes, storage); uv `sync` may not support relocatable yet (#21945; verify at implementation time); conda-pack one-shot and fragile for pip files; startup latency                                                                                                        | Later / when shared-FS invariants fail                        |
| **Container/SIF (Apptainer)**                                                             | Build or pull SIF during prepare (login/batch), store digest-named `.sif` blob; optional `apptainer verify` signature | `apptainer exec --contain --cleanenv --bind <snapshot> ... <sif> python ...`                                                                      | Offline, read-only, truly immutable, single file on shared FS, isolates system deps; matches HPC practice                | Requires Apptainer/admin config (setuid/userns/fakeroot limitations on NFS/Lustre); build harder; must include Python + deps; image must be rebuilt when lock changes (prepare can build via definition + local wheels) or user supplies prebuilt OCI digest; `APPTAINER_CACHEDIR` per-user, non-shareable | Optional provider ("prebuilt image") + later auto-built image |
| **Existing/module**                                                                       | No build; structured command wrapping `module load` or existing Python path                                           | Activate via configured prelude + python path                                                                                                     | Zero build; fits site-managed stacks                                                                                     | Unpinned, may not match lock, site-specific; shell prelude is trusted config                                                                                                                                                                                                                               | Escape hatch                                                  |

Recommendation: one `EnvironmentProvider` API producing a `PreparedEnvironment` with a
**materialization**; implement dir mode first, add bundle and SIF modes as
materializations/providers without changing executor code.

______________________________________________________________________

## 4. Two-phase provisioning: prepare vs activate

### 4.1 Separation of concerns and interface boundaries

```
┌──────────────┐   resolves spec    ┌────────────────────┐  key/plan  ┌──────────────────┐
│ Executor     │──────────────────▶│ EnvironmentManager │──────────▶│ ArtifactStore    │
│ (SSH/Slurm/  │◀──────────────────│  (single-flight,   │◀──────────│ (dir/blob/locks) │
│  Dask)       │ prepared env +     │   locks, cache)    │           └──────────────────┘
│ owns jobs,   │ activation         └─────────┬──────────┘
│ transport,   │                              │ prepare/verify/activate
│ capacity     │                    ┌─────────▼──────────┐
└──────┬───────┘                    │ EnvironmentProvider │
       │ submit/stage tasks         │ uv/pixi/conda/image │
       ▼                            └────────────────────┘
┌──────────────┐   snapshot digest  ┌────────────────────┐
│ Task/File    │◀───────────────────│ WorkspaceSnapshot  │
│ transport    │                    │ (manifest + archive)│
└──────────────┘                    └────────────────────┘
```

- **Executor** owns: target discovery/SSH/Slurm allocation, scheduling/launch, job
  cancellation, capacity, mapping a task to activation + workspace root, collecting
  worker results/logs, recording provenance. It does *not* know uv/pixi details.
- **EnvironmentProvider** owns: detecting/applying lockfile semantics, computing
  spec/key contributions, running toolchains during prepare, materialization,
  verification, and producing an `Activation` object. It does *not* know SSH/Slurm; it
  receives a `PrepareHost` capability (local or remote command runner on login/batch) or
  uses local subprocess for coordinator prepare.
- **ArtifactStore** owns: byte storage, locks, atomic publish, verification metadata,
  GC; not formatting or platform semantics.
- **WorkspaceSnapshot** owns: code manifest/archive and sync; shared by all executors;
  independent key.
- **Transport** (existing pytask-parallel file sync + executor command runner) keeps
  task inputs/products; it may reuse the artifact store for large uploads later but not
  in MVP.

### 4.2 Proposed data model / protocol (concrete sketch)

```python
@dataclass(frozen=True)
class TargetInfo:  # result of probing the execution target, cached per target identity
    identity: str  # e.g. "ssh:cluster-login", "slurm:cluster/partition" (from config)
    os: str  # "linux"
    arch: str  # "x86_64" | "aarch64"
    libc: str | None  # "glibc-2.28" | "musl-1.2.x" | None (container/unknown)
    python_available: tuple[str, ...]  # discovered interpreters, informational
    shared_fs_probe: dict[str, bool]  # paths known visible/writable on compute
    probed_at: float
    probe_version: int


@dataclass(frozen=True)
class EnvironmentSpec:
    provider: str  # "uv" | "pixi" | "conda" | "image" | "existing"
    project_files: dict[
        str, str
    ]  # lockfile + manifest contents digests (paths relative)
    selection: dict[str, Any]  # groups/extras/envs/features/dev/...
    python: str | None  # requested implementation/version (optional)
    install_policy: dict[str, bool]  # no_install_project, no_install_workspace
    provisioning: dict[
        str, Any
    ]  # provider options (index canonical URL, only_binary...)
    image: str | None  # pinned digest for image provider
    recipe_version: int


@dataclass(frozen=True)
class PreparedEnvironment:
    env_key: str
    spec_digest: str
    target: TargetInfo
    materialization: str  # "dir" | "bundle" | "sif" | "existing"
    root: str  # absolute path on compute, or opaque store ref for bundle
    python: str  # path relative to root or launcher expression
    activation: "Activation"
    metadata: dict[str, Any]  # created_at, provider versions, manifest digest, size


@dataclass(frozen=True)
class Activation:
    argv_prefix: tuple[str, ...]  # e.g. () or ("apptainer","exec","--contain",...)
    python: str  # interpreter path or launcher-relative
    env: dict[
        str, str
    ]  # PATH, VIRTUAL_ENV, PYTHONNOUSERSITE, PYTHONDONTWRITEBYTECODE...
    path_prepend: tuple[str, ...]
    cwd: str | None  # set by executor to workspace root
    extra_binds: tuple[tuple[str, str], ...]  # Apptainer binds if needed
    # no shell snippets from untrusted data; prelude (modules) is trusted config only


class EnvironmentProvider(Protocol):
    name: str

    def detect(
        self, project: ProjectContext, config: Config
    ) -> EnvironmentSpec | None: ...
    def check(self, spec: EnvironmentSpec) -> None: ...  # local lock-drift/tool checks
    def key(self, spec: EnvironmentSpec, target: TargetInfo) -> str: ...
    def probe(self, target: RemoteTarget) -> TargetInfo: ...  # cheap remote read-only
    def plan(
        self, spec: EnvironmentSpec, target: TargetInfo, store: ArtifactStore
    ) -> ProvisionPlan: ...  # no side effects
    def prepare(
        self,
        plan: ProvisionPlan,
        *,
        host: PrepareHost,
        reporter: Reporter,
        cancel: CancelToken,
    ) -> PreparedEnvironment: ...
    def verify(
        self,
        env: PreparedEnvironment,
        *,
        target: RemoteTarget | None = None,
        deep: bool = False,
    ) -> VerifyResult: ...
    def activate(self, env: PreparedEnvironment) -> Activation: ...


class PrepareHost(Protocol):
    """Where network-enabled build commands may run (coordinator, SSH login node, batch job)."""

    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: str | None,
        env: Mapping[str, str],
        timeout: float,
        cancel: CancelToken,
    ) -> CommandResult: ...
    def put(self, local: Path, remote: str) -> None: ...
    def path_exists(self, path: str) -> bool: ...
    def canonicalize(self, path: str) -> str: ...


class RemoteTarget(Protocol):
    """Read-only/probing + activation execution on the compute target (may be a batch wrapper)."""

    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: str | None,
        env: Mapping[str, str],
        timeout: float,
    ) -> CommandResult: ...
    def exists(self, path: str) -> bool: ...
    def batch(self, script: str, *, options: BatchOptions) -> JobHandle: ...  # Slurm
```

Design pattern notes:

- **Declarative spec vs imperative builder:** spec is a frozen value derived from
  project files + config; providers translate it into an imperative recipe. Plan is
  side-effect free; prepare is the only mutating phase; activate is pure (no I/O, no
  writes) and cannot touch network. This makes dry-run/explain trivial and offline
  compute auditable.
- **Idempotency:** `prepare(key)` returns cached/verified env if present; repeated calls
  safe; partial failures leave no marker/published entry; retry after transient failure
  works.
- **Concurrent builds:** in-process dedupe + artifact store lock (§3.3); two independent
  machines preparing same key: both may build, but publish is first-wins; second
  validates and discards; never corrupt.
- **Cancellation:** `CancelToken` flows into `PrepareHost.run`; on cancel terminate
  child process group (not just shell), remove staging, release lock; for Slurm batch
  prepare call `scancel <jobid>` and wait, remove staging. Second Ctrl-C should abandon
  waiting. Cancellation must not delete a published env (even if this build created it —
  harmless to keep).
- **Partial failure:** if prepare fails mid-way, quarantine/remove staging; surface one
  structured error; do not fall back to another provider/environment automatically.
- **Host/platform detection:** probe on actual target. For Slurm, either (a) trust login
  node platform if configured `assume_same_platform = true`, or (b) submit a tiny probe
  job and cache result; default (b) for correctness unless user opts into (a) for speed.
  Cache probe result in coordinator state keyed by target identity + probe version; TTL
  or explicit refresh; override via `target = {os, arch, libc, python}` for
  offline/restricted clusters. Use `uname -srm`, libc check (`getconf GNU_LIBC_VERSION`
  / `/lib/ld-musl-*` / `ldd --version`), `platform.machine()`. Never infer target from
  coordinator OS silently except local backend.

### 4.3 HPC realities to design for

[Observed from HPC/Apptainer/Globus docs]

- **Login nodes vs compute nodes:** often only login nodes have internet; compute nodes
  are offline or only reach internal mirrors. Some sites disallow heavy builds on login
  nodes → submit a small "prepare" Slurm job (short time limit, network-enabled
  partition or proxy), then run the real build job on compute. Prepare policy:
  `coordinator | login | batch | existing` with per-executor config; `auto` only if
  truly safe (default explicit `login` for SSH, `login` or `batch` for Slurm; never
  auto-run on compute).
- **No root:** envs are user-owned prefixes or user-namespace/SIF containers. Apptainer
  fakeroot/build has restrictions on NFS/Lustre; use local `TMPDIR`/`APPTAINER_TMPDIR`,
  or build elsewhere and copy SIF. Setuid mode may be disabled by admins; provider must
  detect `apptainer` availability/failure and report actionable error. On systems
  forbidding user namespaces, unprivileged builds may fail → use prebuilt
  image/substituter (like Nix binary cache / Spack buildcache idea).
- **Home quota:** never default remote cache to `$HOME`; require/encourage
  `$SCRATCH`/project allocation path, and surface quota errors. Globus Compute added
  `venvs_dir` for exactly this.
- **Read-only software stacks / read-only home on compute:** activation must not write
  to env/home; per-job `TMPDIR`; bytecode disabled/precompiled; Apptainer bind writable
  job scratch only.
- **Shared vs node-local storage:** shared FS (NFS/Lustre/GPFS) works across
  login+compute but has metadata latency and rename atomicity caveats; node-local `/tmp`
  is fast but must be populated per node with per-node locking and cache key including
  node class/local cache. Multi-node Slurm job: workers on N nodes should materialize
  once per node (bundle mode) or use shared env root; never unpack concurrently without
  lock. NFS metadata: prefer single SIF/tar bundle plus local unpack for heavy envs;
  keep activation checks to a handful of `stat`s (marker, python binary).
- **Slurm specifics:** generated job script should be a self-contained wrapper: resolve
  env root, validate marker, `exec` python with args; avoid relying on shell functions
  (`module` is a shell function — login-shell init may be needed; Snakemake issue #3274
  notes modules via shell function are unavailable in remote executors; either call
  `module` after sourcing init or use absolute paths). Propagate env via
  `--export`/`--get-user-env` carefully; real environment comes from activation object.
  Job steps (`srun`) on multi-node: ensure wrapper runs on each node; cleanup on job
  cancel; avoid `srun` for prepare unless single step. Avoid `uv run` on hot path: it
  takes project locks; many ranks starting `uv run` serialize/race on locks (Purdue
  uv-manager lesson) — prepare once, then invoke `<env>/bin/python` directly.
- **Cgroups/resource limits:** builds should be bounded (CPU/memory/time/network) and
  ideally a batch job; don't let `pip`/builds exhaust login nodes. Set `TMPDIR` in build
  job to job scratch.
- **Interpreter discovery:** login node may have system Python 3.8 but compute image has
  3.11; env key uses target platform/interpreter; if using system interpreter for venv,
  ensure same interpreter path exists on compute (or bundle standalone Python).
  Interpreter choice: prefer user-specified absolute path / module; otherwise let
  provider install standalone Python (uv) into shared toolchain dir included in store
  (keyed by version+platform) and verify on compute; never silently use whatever is
  `python3` on worker.

### 4.4 Solidifying lazy provisioning in the executor lifecycle

[Recommendation] Given the current `Executor` protocol:

- On construction: validate config shape only. Do not probe target, do not touch stores,
  do not call provider.
- `capacity()`: return the executor's *planned* capacity (configured `n_workers`)
  cheaply, **without** provisioning — the scheduler can then submit work, and the
  executor queues submissions behind a lazy `ensure_environment()` future triggered by
  the first `submit()`. Rationale: if `capacity()` returned 0 before provisioning, the
  scheduler might never call `submit()`, deadlocking lazy start; the registry's
  `notify_capacity_changed` exists for dynamic scale-up but the initial "0 capacity + no
  submission" path must be validated against the scheduler. Test both; simplest correct
  is optimistic capacity + queued futures. (Alternative: `capacity() == 0` until first
  external trigger, not acceptable for lazy-on-first-use.)
- First `submit()`: create single `provisioning_future` (env prepare + workspace
  snapshot can run concurrently in threads). All submissions await it. If it fails,
  settle all pending futures as failed with the *same* structured environment error
  (don't repeat N stacks); set executor into failed state so later submissions fail
  immediately without retry.
- While preparing: optional progress lines; tasks could be assigned/claimed by scheduler
  but not started; if all tasks are skipped (no `submit()`), nothing is provisioned
  (test this).
- When ready: launch workers with activation and workspace root; start executing queued
  tasks.
- If preparing is slow, avoid blocking the coordinator loop: use thread(s) and existing
  callback/console mechanisms. Cancellation via `shutdown()`/KeyboardInterrupt cancels
  token, terminates build subprocess/scancels batch prepare job, cleans staging, and
  returns promptly.
- Workers that discover a missing/invalid env at activation (e.g. node doesn't mount
  store, bundle vanished) report a distinguished error category
  (`environment-unavailable`) so the coordinator fails with targeted remediation rather
  than a generic `FileNotFoundError`.

### 4.5 Lifecycle sequence (first build, cache miss)

1. Build starts; executor instantiated (cheap). No output files? no provisioning.
1. Scheduler submits first task (capacity optimistic). Executor starts
   `EnvironmentManager.ensure`.
1. `provider.detect()` sees lockfile (e.g. `uv.lock` + pyproject). `provider.check()`
   validates drift locally (cheap `uv lock --check` or parsing lock/manifest). Errors
   here → `PYTASK-ENV-104` before any network.
1. Probe target (cached or remote) → `TargetInfo`. Compute `env_key`.
1. Plan: look up env in store(s) (marker verify cheap). If hit → done (no prepare). If
   miss:
   - acquire lock; recheck; run provider prepare on selected host (`PrepareHost`): tool
     invocations with absolute paths, explicit cache dir, timeout, cancel; stream
     progress; capture log.
   - write manifest+marker, publish, release lock.
1. Concurrently (or before) snapshot workspace: walk+hash+archive → snapshot digest;
   upload/extract to target store/cache if not present (marker check).
1. Launch worker commands: activation + workspace root cwd/PYTHONPATH + task payload;
   run tasks; collect results; pytask transport handles input/product files.
1. Record provenance (env_key, snapshot digest, target identity) in run metadata/lock;
   shutdown workers; env and snapshot persist in caches for next build.

Second build with source-only change: steps 1–3 same; env key hit (no prepare); new
snapshot digest → upload only new archive; tasks rerun per pytask hashes; worker imports
changed code.

______________________________________________________________________

## 5. Error UX, diagnostics, and security

### 5.1 Error taxonomy (structured codes)

Every provisioning error should carry: stable code, phase
(`detect|check|probe|plan|prepare|verify|activate`), short cause, context (env key
prefix, provider, target identity, host/partition, store path), evidence (exit code,
last ~20 lines of redacted log, log file path), and **actionable remediation
command(s)**.

| Code (proposal)     | Situation                                                                                  | Example remediation shown                                                                                                                                        |
| ------------------- | ------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PYTASK-ENV-101`    | No lockfile / ambiguous manager                                                            | "Found pyproject.toml without uv.lock; run `uv lock`, or set `[environment] provider = 'pixi'` / `existing`."                                                    |
| `PYTASK-ENV-102`    | Required tool missing on prepare host                                                      | "`uv` not found on login node (PATH=...). Install uv or set `environment.prepare.tool_path`."                                                                    |
| `PYTASK-ENV-103`    | Required interpreter/platform unsupported                                                  | "Lock requires Python 3.12 (cp312); target linux/x86_64 has only 3.9. Run prepare with managed Python or choose a container image."                              |
| `PYTASK-ENV-104`    | Lock drift                                                                                 | "uv.lock is out of date with pyproject.toml (`uv lock --check` failed). Run `uv lock` and commit, or set ... (not auto-relock)."                                 |
| `PYTASK-ENV-105`    | No compatible distribution for target                                                      | Surface resolver error with target platform + package; "No wheel for package X on linux/aarch64; allow sdist builds or provide a prebuilt image."                |
| `PYTASK-ENV-201`    | Network/auth failure during prepare                                                        | "GET https://index/... returned 401 (credentials not printed). Check token env `UV_INDEX_*` on prepare host; compute nodes have no network by design."           |
| `PYTASK-ENV-202`    | Prepare timeout/cancelled                                                                  | "Preparation exceeded 30m; see log <path>. Increase `prepare.timeout` or use a build job partition."                                                             |
| `PYTASK-ENV-203`    | Disk quota/ENOSPC                                                                          | "No space left on /scratch (needed ~2.1 GiB). Set `environment.cache_dir` to a larger path or run `pytask env gc`."                                              |
| `PYTASK-ENV-204`    | Lock contention/stale lock                                                                 | "Another build (host, pid) is preparing <key> since ...; waiting 30m timed out. If stale, remove <lockdir>."                                                     |
| `PYTASK-ENV-205`    | Cache entry corrupt/incomplete                                                             | "Marker mismatch / digest mismatch in <root>; quarantined to ...; rebuilding once."                                                                              |
| `PYTASK-ENV-206`    | Build command failed (package build/setup.py error)                                        | Tail of log + path + "Re-run with `--show-env-log` / `pytask env prepare --verbose`."                                                                            |
| `PYTASK-ENV-207`    | Store not visible/identical on compute, read-only failure                                  | "Store root on compute is `<x>` but was prepared at `<y>`; mount it at the same path or use `materialization = 'bundle'`."                                       |
| `PYTASK-ENV-208`    | Activation attempted offline with missing env                                              | "Environment <key> is not prepared on this node and compute nodes have no network. Run `pytask env prepare --executor <name>` from the login/coordinator first." |
| `PYTASK-ENV-209`    | Container runtime unavailable/fails                                                        | "`apptainer` not found / user namespaces disabled on compute; ask admins or use `materialization = 'dir'`."                                                      |
| `PYTASK-CODE-001..` | Source snapshot errors (escaping symlink, LFS pointer, too large, changed during snapshot) | Specific file list + fix command (`git lfs pull`, exclude path, stop generator).                                                                                 |

Design rules:

- **Fail before slow work.** Validate lock drift, tool presence, and platform
  compatibility during `check`/`plan` before starting a 20-minute install.
- **No misleading fallbacks.** Never fall back from locked install to solving, from
  target env to coordinator env, or from prepare to activation-network. Error if asked
  to prepare on a host where network is disabled.
- **Single diagnostic for shared failure.** One prepare failure reported once, with
  tasks referencing it.
- **Don't dump raw pip/uv resolver walls by default;** show short error + last lines +
  full log path/flag. Detect common substrings where robust (e.g. egress/DNS/401/ENOSPC)
  only as hints, always retain raw log.
- **Preserve logs** in store, redacted (credentials, tokens, URL userinfo). Show phase
  durations (probe/prepare/upload/activate) in verbose output.

### 5.2 CLI and explain/dry-run UX

[Recommendation] add subcommands (plugin-provided, under existing pytask CLI style):

- `pytask env plan [--executor NAME] [--offline]` — detect provider/lock/spec, validated
  drift, target probe (unless `--offline`, then use cached/explicit target), env key,
  stores searched and hit/miss, materialization, prepare host and exact commands that
  would run, activation command, snapshot summary (file count/size, notable exclusions).
  No mutations; read-only probe only.
- `pytask env prepare [--executor NAME] [--force? no—re-prepare only via remove] [--verbose]`
  — run prepare/workspace snapshot explicitly (useful pre-warming login->compute, CI,
  debugging). Prints resulting root and key.
- `pytask env list` / `pytask env verify [--deep]` / `pytask env remove KEY` /
  `pytask env gc` / `pytask env path`.
- `pytask code plan` (or part of env plan) — list snapshot roots, ignore decisions, file
  count/size, warnings; `pytask code snapshot --output x.tar.zst` for debugging.
- During a build: one concise line per new env ("Preparing environment for linux/x86_64
  (uv, key 1a2b3c4d) on login node... done in 42s"), progress while building, warm hits
  reported at verbose level. Existing live display should not be broken; prepare logs go
  to files, not interleaved into progress bars (except on failure/tail). Integrate with
  `--verbose`/capture if available.
- `pytask env shell --executor` optional convenience later [Speculative].

### 5.3 Security and multi-tenancy

- **Trust boundary.** Remote task execution already means arbitrary code runs on
  workers; a lockfile and project repo are effectively executable input (build backends
  run for sdists, index URLs direct downloads, `.pth` files execute at import). Document
  that provisioning must only use projects/lockfiles the user trusts; don't market
  sandboxing. Lockfile URLs/indexes: optionally restrict with an allowlist
  (`environment.allowed_hosts`/index) and `only_binary`/no-build flags, and disallow
  plain-HTTP by policy; but do not silently rewrite lockfile URLs (would break
  reproducibility).
- **Cache poisoning / shared caches.** A writable shared env cache is a code-injection
  vector on multi-user HPC: one user could replace `bin/python` or add `.pth`.
  Therefore: default per-user store (0700/0755 owned by user; reject/warn on entries
  writable by group/others); shared stores are read-only consumers + trusted publisher
  (CI/admin), with digest verification in marker/deep verify and optional signatures.
  Never run builds into a directory other users can write. Verify `envs/<key>`
  ownership/permissions at activation (cheap `stat`) when configured `trusted_store`.
- **Secrets.** Never put tokens in: env key, cache names, marker, logs, generated
  activation scripts on shared FS, or command-line args visible in `ps`. Pass via
  environment/stdin on the prepare host, redact URL userinfo and common headers in logs,
  and scrub logs before writing (uv/pip may echo index URLs). SSH: rely on user's ssh
  config/agent, keep host-key checking on, don't generate `StrictHostKeyChecking=no`;
  don't forward agent by default. Secrets needed at task runtime are forwarded by
  executor config explicitly (per-job env), not baked into env. Remember other tenants
  on the same node may read world-readable files or `/proc` env of same user; use
  0600/0700 for state, logs, tmp; create staging via `mkdtemp`.
- **Command/shell injection.** Repo paths, package names, env names, lockfile contents
  must never be interpolated into shell strings. Use argv arrays; for SSH use stdin
  script with single-quoted literals; validate env var names
  (`^[A-Za-z_][A-Za-z0-9_]*$`) and values (no NUL/newlines unless explicitly supported);
  reject NUL/newline/control chars in snapshot paths. Do not `eval` activation snippets.
  Activation is a structured object; optional `prelude` (module load) is trusted user
  config only, logged in verbose/plan.
- **Archive safety.** Use secure extraction: reject absolute paths, `..`, symlink
  targets escaping root, hardlinks, devices/FIFOs/sockets, setuid/setgid bits; normalize
  permissions to 0644/0755 under umask; enforce max file count/total uncompressed
  size/ratio (zip-bomb); verify archive SHA-256 equals manifest before/after transfer;
  extract into fresh temp dir and rename into place. Relying on
  `tarfile.extractall(filter="data")` alone is risky: recent CVEs show filter bypasses
  via hardlink-to-symlink and long paths; use a patched Python plus our own path checks
  (and prefer extracting only our own canonical archives verified by digest; still
  validate symlink entries).
- **Container runtime safety.** Run Apptainer unprivileged without fakeroot at execution
  time; `--contain`/`--cleanenv` and explicit binds; pin images by digest, optionally
  require `apptainer verify` signature (`require_signature` config); creds for private
  registries via docker/config or env file with 0600, not argv; `APPTAINER_CACHEDIR`
  per-user 0700 (never shared; docs explicit), pre-pull SIF in prepare to avoid
  concurrent remote pulls on network FS.
- **Resource limits.** Bound build time/CPU/memory; prefer batch build over login; cap
  snapshot size; prevent workspace walk from following symlinks outside root; don't
  package secret-looking files by default.

______________________________________________________________________

## 6. Candidate architectures for #246

### Candidate A — "Protocol-first, shared-FS provider" (recommended MVP)

- New environment layer (in pytask-parallel or sibling package; see boundaries) with
  `EnvironmentSpec` / `env_key` / `EnvironmentProvider` / `ArtifactStore` /
  `WorkspaceSnapshot` protocols above.
- Providers `uv`, `pixi` (+ `existing` escape hatch) materialize a directory at
  canonical shared store path; prepare runs on coordinator or via SSH login shell (Slurm
  login node); batch prepare option soon after.
- Workspace snapshot = working-tree manifest + tar.zst, content-addressed, synchronized
  to shared store or target cache; task files/inputs stay on existing transport.
- Compute nodes do zero network: activation = pure command/env construction; verify
  marker + interpreter; launch via Slurm wrapper/Dask worker.
- Cache: per-user store dir with mkdir locks, marker-last publish, cheap verification,
  manual GC.
- Best fit: HPC where login/compute share `$SCRATCH`/project FS (most Slurm sites) and
  Dask SSH clusters where coordinator can write a shared FS visible to workers. Fast,
  simple, uses tools natively.
- Weaknesses: absolute-path/mount mismatch, NFS metadata cost, requires writable shared
  FS from prepare host, not robust to read-only home/no shared FS; mitigated by explicit
  verification and clear errors, and by Candidate B later.

### Candidate B — "Immutable bundle / SIF materialization" (next; same protocols)

- Keep spec/key model; add materialization `bundle` (relocatable env archive, e.g. uv
  relocatable venv if/when `sync` supports it, otherwise build at fixed neutral path +
  repack carefully or conda-pack for pixi/conda) and/or `sif` (Apptainer image
  built/pulled during prepare).
- Artifact stored as single content-addressed blob; compute-side launcher materializes
  per node (or per job) into node-local scratch with per-node lock + marker, offline;
  activation verifies digest. For SIF, run directly from shared read-only store.
- Handles no-shared-FS, read-only, differing mount paths, metadata latency,
  multi-node/offline; costs unpack time/space; conda-pack caveats; image build
  complexity.
- Recommended for "optional prebuilt container images (Apptainer on Slurm)" requirement;
  image provider can accept user-supplied OCI digest (prebuilt) in MVP-2 and optionally
  build from lock later.

### Candidate C — "Container-first all the time"

- Every environment becomes an Apptainer/SIF or OCI image, built in prepare (from
  lockfile via definition + wheelhouse or tool integration), run in container.
- Pros: strongest isolation/reproducibility; no path/venv issues; compute offline
  trivially; single-file images.
- Cons: heavier build/startup, requires Apptainer + user namespaces/fakeroot or build
  service, larger storage, rootless build limitations on NFS/Lustre, harder for
  pure-Python projects; packaging site modules/system libs into images needed.
- Verdict: not MVP; expose as a provider/materialization sharing the same protocol, not
  the foundation.

### Recommended decision

Implement **A now, with interfaces designed for B/C**. Specifically: `EnvironmentSpec`
independent of materialization; `PreparedEnvironment` carries a materialization +
`Activation`; `ArtifactStore` handles directory and blob artifacts; executors only see
`PreparedEnvironment` + workspace root. Ship `uv` and `pixi` directory providers +
snapshot sync + structured errors + plan/verify commands; then add bundle/Apptainer
behind the same contracts.

### 6.1 Concrete TOML configuration shapes (illustrative, not final schema)

Global environment defaults:

```toml
[experimental]
execution-engine = true

[environment]
# provider auto-detects: uv.lock -> uv, pixi.lock -> pixi, explicit override:
provider = "auto"             # auto | uv | pixi | conda | image | existing
python = "3.12"               # optional requested interpreter; default from lock/tool
no_install_project = true     # never install local project into env
no_install_workspace = true   # keep workspace members on the source snapshot path
lock_drift = "error"          # error (recommended) | warn
on_missing = "error"          # no lockfile
invalidate_tasks_on_env_change = true   # [Speculative integration w/ pytask.lock]

[environment.prepare]
where = "login"               # coordinator | login | batch | existing
timeout = "30m"
retries = 1                   # transient network only; not for build errors
# batch prepare (for offline/restricted login nodes)
# partition = "build"
# account = "proj"
# cpus = 2
# mem = "4G"
# time = "00:30:00"
# extra = ["--qos=build"]

[environment.target]
# optional explicit probe override for locked-down clusters
# os = "linux"
# arch = "x86_64"
# libc = "glibc-2.28"
# python = "/usr/bin/python3.12"
probe_cache_ttl = "7d"

[environment.cache]
# resolved on target side; leave unset to use executor-specific default
# dir = "$SCRATCH/.pytask/store"
read_only_fallbacks = []      # e.g. ["/shared/pytask/envs"]  [Speculative]
materialization = "auto"      # auto | dir | bundle | sif
# shared = false              # refuse caches writable by others  [Speculative]
verify = "cheap"              # cheap | deep
gc_after = "30d"              # only via explicit `pytask env gc` unless set
max_size = "20GiB"

[environment.image]           # only when provider = "image" (later)
runtime = "apptainer"
uri = "docker://ghcr.io/org/base@sha256:..."   # pinned digest preferred
require_signature = false
cachedir = "$SCRATCH/.apptainer-cache"         # per-user, never shared

[environment.activation]
# trusted shell prelude only (e.g. module load); prefer absolute paths / envs
prelude = []
env = {}                      # extra static env vars (no secrets!)
# per-job cache redirection defaults (recommended):
isolate_user_site = true
set_job_tmpdirs = true
```

Source snapshot:

```toml
[code]
snapshot = "working-tree"     # working-tree (default); git-archive intentionally unsupported
respect_gitignore = true
use_pytaskignore = true
include = ["src/**", "tasks/**", "pyproject.toml", "uv.lock", "pixi.toml", "pixi.lock"]
exclude = ["data/**", "docs/**"]   # explicit; defaults always exclude .git/.venv/.pixi/caches
submodules = "include"        # include | exclude
lfs = "error"                 # error | pointer | allow-fetched
eol = "preserve"              # preserve | lf
follow_symlinks = false
max_size = "200MiB"           # warn/error threshold (configurable)
```

Executor wiring:

```toml
[executors.slurm]
type = "slurm"                # illustrative
environment = "project"       # reference a named [environments.*] or "auto"
workspace = "project"
# ... scheduler options, target (cluster/login host), prepare host ...

[executors.dask_ssh]
type = "dask-ssh"
environment = "auto"
workspace = "auto"
# hosts=[...], remote_python is derived from prepared env, not user-set
```

Named environments (allow different envs per executor, e.g. GPU/CPU):

```toml
[environments.gpu]
provider = "pixi"
pixi_environment = "gpu"      # selects environment from pixi.lock
selection = { features = ["cuda"] }
```

(Exact table names/nesting to be aligned with pytask's config style and pytask-parallel
plugins; above is a shape proposal.)

### 6.2 Proposed tests (see also §7)

- Unit tests for manifest/key/store/security/extraction/activation pure functions.
- Fake `RemoteTarget`/`PrepareHost`/`ArtifactStore` (filesystem temp dirs, subprocess
  without network, simulated failures: timeout, ENOSPC, exit != 0, missing interpreter,
  offline flag that raises on any network-tool invocation) so all lifecycle tests run in
  CI without Slurm/SSH.
- Optional integration smoke tests against a local Slurm-like runner and Apptainer if
  installed; never required for default CI.

### 6.3 MVP vs later roadmap

**MVP (issue #246 first implementation)**

1. `EnvironmentSpec`/key computation, target probe (SSH + configurable override; Slurm
   login/assumed platform), drift check, structured errors.
1. `uv` and `pixi` providers: prepare directory env on coordinator/login via
   `PrepareHost`; canonical shared-FS store layout; lock + marker + cheap verify; manual
   `env gc`/`remove`.
1. Workspace snapshot: manifest + deterministic tar.zst, ignore rules, working-tree
   dirty/untracked, content-addressed cache, transfer to shared store or remote cache;
   executor cwd/PYTHONPATH wiring.
1. Lazy ensure on first submit, single-flight, shared failure propagation, cancellation,
   logs, progress line.
1. Activation: pure object → Slurm job wrapper/Dask worker env; offline/read-only-safe
   env vars; no network on compute.
1. CLI: `pytask env plan/prepare/list/verify`, `pytask code plan`; verbose help; docs +
   HPC guide.
1. Tests: unit + fake-remote integration covering reuse, source-only change,
   untracked/dirty, platform mismatch, lock drift, offline activation, concurrent
   prepare, corrupt marker, cancellation, security corpus.

**Later**

- Bundle materialization (relocatable venv/conda-pack) + node-local cache; Apptainer
  image provider (prebuilt digest first, optionally build); batch prepare jobs;
  multi-node Slurm wrappers.
- Object store backend (S3/OCI blobs); incremental per-file CAS source sync; rsync/delta
  for large files.
- Shared read-only cache, signatures, deep verification, admin publishing tooling.
- Pre-warming (`pytask env prepare` in CI/pipeline), provenance stored in lock,
  env-change task invalidation, `env shell`, explicit env update/diff UX.
- Cross-OS portable path serialization (#102) prerequisite for Windows/macOS coordinator
  → Linux target without WSL.

______________________________________________________________________

## 7. Detailed test plan (behavioral, beyond unit tests)

1. **Lazy provisioning:** build where all tasks are skipped/up-to-date → provider
   prepare never called, target never probed, no remote directory created; first
   `submit()` triggers exactly one prepare; N concurrent tasks share one prepare future;
   `shutdown()` without submission clean; `capacity()` never provisions. Test both
   optimistic capacity and notify callback behavior against scheduler.
1. **Reuse across builds:** second build same project/lock/target → env cache hit
   (assert prepare not invoked, only cheap verify); source-only edit (including
   untracked new module and staged-but-uncommitted change) → env reused, new code
   visible on worker, old snapshot still cached, reverting source hits previous
   snapshot; two different projects with same lock share env; two executors in one build
   share env and lock contention is single-flight.
1. **Source snapshot correctness:** included/excluded file lists for `.gitignore`,
   nested ignores, negation, `.pytaskignore`, defaults (`.git`, `.venv`, `.pixi`,
   pycache, `.pytask`), explicit include override; staged/unstaged/untracked; submodule
   working tree; LFS pointer triggers error; CRLF preserved; symlink inside/outside;
   executable bits from Windows; file changing mid-snapshot triggers retry/error; huge
   snapshot over budget blocked/warned; safe extraction corpus of malicious tars
   rejected; archive digest verified.
1. **Environment key / invalidation matrix:** changing lock, selection/group, target
   os/arch/libc, Python version/impl, provider config (index canonical), recipe version,
   image digest, env-affecting manifest section changes key; changing source, cache
   path, timeout, target hostname, credentials does not; drift between lock and manifest
   fails before network with actionable message; secret in index URL never appears in
   key/log/marker.
1. **Compatibility/platform:** coordinator platform ≠ target platform (mock
   Windows/macOS coordinator, target Linux) builds only target env and rejects local env
   fallback; target probe explicit override; no wheel for target produces actionable
   error including platform; missing interpreter; Apptainer absence error; glibc
   mismatch; target probe cached and invalidated on version/override.
1. **Offline compute / read-only:** prepare host has network; compute runner configured
   offline (network tool wrapper fails test if called during activate); env root and
   HOME made read-only (`chmod -R a-w` or fake FS) → activation succeeds; no
   `.pyc`/cache writes into env; `TMPDIR`/`XDG_CACHE_HOME` point to job scratch;
   activation cache miss on compute yields `PYTASK-ENV-208`, never attempts install;
   fallback to network never happens.
1. **Store/path semantics:** shared store mounted at different path on prepare vs
   compute → detected, clear error; bundle mode tested separately with node-local unpack
   (if implemented); read-only fallback store; two processes/threads concurrently
   publishing same key (one builds, other waits/reuses; no partial visible);
   crash/interrupt leaves incomplete dir without marker → next build
   quarantines/rebuilds; corrupt marker/digest → detected; stale lock takeover only
   after TTL and not for live pid; lock held by live process waits; permissions
   0700/umask; shared writable store rejected/warned.
1. **Failure modes/error UX:** missing uv/pixi, invalid lock syntax, unsupported lock
   schema, uv/pixi build command fails (sdk package), network DNS/TLS/401/403, timeout,
   ENOSPC/quota (simulated), cancellation (local subprocess killed, batch job cancelled
   mocked, staging cleaned, published entry not left), partial prepare retry succeeds;
   each asserts error code/stage/context/remediation/log path and that credentials are
   redacted; one prepare failure settles all queued task futures once.
1. **Environment provenance:** env_key recorded for executed tasks; changing env with
   default settings invalidates/reruns tasks (if adopted), disabling restores reuse;
   source-only change does not invalidate env but reruns tasks whose task files changed
   via normal pytask logic.
1. **Security:** repo with filenames/package names containing shell
   metacharacters/newlines cannot inject commands in prepare/activate (argv quoting
   tests); malicious archive rejected without writing outside destination; LFS/symlink
   escaping blocked; secrets (tokens in index URL, env vars) not in logs/cache
   names/marker/process argv; `ps`-style argv capture asserted; shared cache tampering
   detected by verify; Apptainer wrapper uses `--contain --cleanenv`, pinned digest,
   minimal binds.

______________________________________________________________________

## 8. Open decision points for issue #246

1. **Package boundary:** environment layer in pytask-parallel vs a separate
   `pytask-env`/shared package vs hooks in core. Executor protocol in core already
   supports lazy setup; provisioning likely belongs in pytask-parallel (or a small
   dependency-light module usable by both Dask SSH and Slurm executors, and later other
   plugins). Keep providers pluggable via registry, like executors.
1. **Env fingerprint in task invalidation:** should changing `env_key` invalidate task
   results by default (`invalidate_tasks_on_env_change`)? Strong argument yes for remote
   envs (dependency versions affect outputs); needs pytask.lock/schema coordination.
1. **Lock drift policy:** hard error (recommended) vs auto-lock (reject:
   non-reproducible, network mutation in coordinator) vs warn. Also which tool commands
   validate drift per version.
1. **Where prepare runs by default:** Slurm login vs batch; SSH login vs coordinator;
   auto-detection of shared FS/network vs explicit config. Recommend explicit `where`
   with helpful errors if login has no network.
1. **Shared store defaults/names:** `$SCRATCH` vs `~/.cache` vs project dir; search
   order and read-only fallback; path-mismatch handling (error vs bundle auto-fallback).
1. **Source sync ownership:** make workspace snapshot the single source sync for remote
   executors and ensure it composes with existing pytask-parallel per-file input/product
   sync (avoid shipping data files twice; decide default ignores/budget; how
   `remote=True` executors migrate).
1. **Materialization default:** directory on shared FS (MVP) vs bundle; support matrix
   for SSHCluster (workers may have local disks/no shared FS) — auto mode may need to
   choose bundle when path not visible; document.
1. **Cross-OS prerequisite:** #102 (WindowsPath pickling) blocks Windows/macOS
   coordinator -> Linux workers regardless of env provisioning; does #246 assume
   WSL/Linux coordinator for MVP? Recommend yes for MVP, coordinate with #102.
1. **How much lockfile trust/security:** allowed hosts/index allowlist, container
   signature enforcement, shared cache trust model; keep MVP simple (per-user store,
   redacted logs, secure extraction) but document threat model.
1. **Interpreter provisioning:** rely on system/Python path on prepare host (must exist
   on compute) vs bundle/managed standalone Python in env store. Recommend managed
   interpreter in store keyed by target, or container later; at minimum verify
   interpreter at compute and fail clearly.

______________________________________________________________________

## 9. References

- pytask-parallel docs: Remote backends (cross-platform limit #102; local file sync),
  Custom Executors (`remote=True`), Dask, Coiled.
- Modal: Image API (`add_local_dir`, `add_local_python_source`, copy=True vs startup
  mount), Images guide, Snapshots/Volumes docs (TTL, no distributed locking).
- Ray: Handling dependencies / runtime environments docs (`working_dir`, `py_modules`,
  caching/GC, `local://` warning, ignore files, 500 MiB limit); Ray PRs #14270, #20273
  (filelock, package cache); Anyscale runtime env blog.
- Globus Compute: Endpoint user guide, dynamic Python environments tutorial, task-time
  Python environments (version-keyed venvs, requirements hash, `venvs_dir`,
  `endpoint_setup`/`worker_init`, container mode, `UV_EXCLUDE_NEWER`); funcX paper
  (containers, Globus staging).
- Parsl: staging docs and `Staging` API, rsync/Globus providers.
- Flyte: fast registration/code bundle docs; Prefect: storage vs infrastructure blocks;
  jobflow-remote introduction; AiiDA code/computer docs; DVC internal files/cache.
- Bazel remote caching docs; Nix content-addressed derivations/relocatable store issues;
  Spack v1.0 content-addressed buildcache / PR #48713 / relocation docs.
- uv: caching concepts and storage docs, cache crate source, `uv sync` locking docs,
  relocatable venv issue #21945; pixi lock file/environment/config docs; conda-pack
  docs.
- Apptainer: installation/filesystem caveats (cache atomic rename, NFS/Lustre/fakeroot),
  build env/cache folders, security/signing/verify, registry; Charliecloud overview/best
  practices; Purdue RCAC uv-manager (Globus Compute MEP/worker_init lessons, avoid
  `uv run` hot path, pins).
- Security: cloudpickle security notice, Dask distributed limitations/serialization
  trust boundary, tarfile extraction filter CVEs (GHSA-73h3-mf4w-8647,
  CVE-2026-11940/CVE-2026-82049/CVE-2025-4517).
