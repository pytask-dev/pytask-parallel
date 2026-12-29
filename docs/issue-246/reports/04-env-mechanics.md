# Issue #246 — Packaging/environment reproduction mechanics (Subagent 4)

Scope: how `uv` and `pixi` projects encode locked environments, how to recreate them on
another machine, what cache/fingerprint keys are derivable, platform/offline
constraints, materialization/container options, and a practical prepare/activate design.

Legend:

- **[Observed]** — directly run in this session; commands/output summarized below.
- **[Doc]** — documented behavior from `--help` or official uv docs.
- **[Inferred]** — design recommendation or untested consequence.

Environment used (2026-12-28):

- Windows host, working directory for all experiments:
  `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\env`
- Windows tools: `uv 0.14.0 (x86_64-pc-windows-msvc)`, `pixi 0.87.0`, `docker 29.9.3`
  (CLI only; Docker daemon **not running**), `git`.
- WSL2 Ubuntu (kernel `6.18.58.1-microsoft-standard-WSL2`, x86_64, glibc 2.35, system
  Python 3.10.12): downloaded Linux `uv 0.14.0` to `/tmp/uv014/uv` and Linux
  `pixi 0.87.0` (musl binary) to `/tmp/pixi087/pixi`; WSL caches/work dirs in
  `/tmp/issue246/...`.
- Isolation: `UV_CACHE_DIR`, `PIXI_CACHE_DIR`, `PIXI_HOME` all pointed at temp dirs
  under the experiment directory (or `/tmp/issue246` in WSL). User caches and user
  repositories were not modified.
- `apptainer` and `conda-pack` are not installed on this host; Docker daemon
  unavailable, so container/SIF/conda-pack commands below are **[Inferred]/[Doc]**, not
  executed.

______________________________________________________________________

## 0. Short version / recommendations

- **Detect and validate first**: `uv.lock` + uv manifest (`pyproject.toml`/workspace) or
  `pixi.lock` + pixi manifest (`pixi.toml` or `pyproject.toml` with `[tool.pixi]`). If
  both exist, ask/require explicit config. If neither exists, fall back to the existing
  environment without provisioning.
- **Never silently update lockfiles on compute**: use `uv sync --frozen` (after optional
  `uv lock --check`) and `pixi install --frozen` (or `--locked` for strict drift
  failure). Note the asymmetry observed: both tools' `--frozen` *ignore* manifest
  changes silently; `--locked` fails; `uv lock --check` and `pixi lock --check`
  validate.
- **Keep project source out of the environment fingerprint**. Both uv and pixi install
  the project/local path packages editable; source-only changes need no environment
  rebuild. Exclude project/workspace/local editable packages from env preparation
  (`uv sync --no-install-workspace --no-install-local` or `--no-install-project`; pixi
  `--skip <local-package>`), cache the dependency environment by
  lock+selection+platform, and expose synced source at activation via
  `PYTHONPATH`/editable overlay.
- **Do not copy/relocate environment directories**: uv venv scripts have hard-coded
  shebangs (Linux) or trampolines (Windows), and editable `.pth` files point to the
  original source; pixi explicitly rejects moved environment directories. Build/install
  at the final path (native or container image).
- **Cache transfer works for uv if prewarmed for the target platform**:
  `uv sync ... --python 3.10 --python-platform x86_64-unknown-linux-gnu` on the control
  machine populated a 17 MB cache that installed offline on Linux (WSL, Python 3.10, 15
  packages, 31 ms) from 12 MB copied cache. A native Windows cache did **not** work
  offline on Linux (missing manylinux wheel). Pixi caches are platform-specific and
  cannot be transferred cross-platform; native install there is required.
- **Platform mismatch preflight**: uv lock is universal across OS/Python, but the target
  platform must have compatible wheels.
  `uv sync --frozen --dry-run --python <ver> --python-platform <triple>` on the control
  machine reproduced the target error without creating an environment. pixi declares
  platforms in the manifest/lock; missing target platform gives `unsupported-platform`;
  lock also records virtual packages (e.g. `__glibc=2.28`).
- **Offline compute works after prepare**: uv warm cache offline install took 110 ms on
  Linux (31 ms from prefetched cache) and failed clearly on cold cache; pixi offline
  install from warm cache took 948 ms (Windows, extra env) and failed clearly on cold
  cache.
- **Fingerprint**:
  `sha256(canonical JSON(provider, provider version, normalized lockfile hash, resolved selection, platform triple/conda subdir + libc, Python implementation + full version, optional external source hashes))`.
  Keep source hash separate.
- **Prepare must materialize at final path**; activate must be offline, verify existence
  and fingerprint, build env vars without network, and never create an empty env.
  Dangerous observed behavior: `uv run --no-sync --offline` with a nonexistent project
  env **created an empty venv** and ran successfully; the layer must check env existence
  first.
- **Provider specifics**:
  - uv: `VIRTUAL_ENV` + `PATH` only; no activation scripts/env vars; editable default is
    great for source changes; **avoid `--no-editable` with a persistent build cache** on
    uv 0.14.0 (stale project wheel reused after source edits unless
    `--reinstall-package <name>`).
  - pixi: conda-style prefix with `CONDA_PREFIX`, `PATH`, SSL cert vars, `PIXI_*`,
    manifest `activation.env` and `activation.scripts`;
    `pixi shell-hook --json --frozen --offline` produces a machine-readable activation
    snapshot (~0.25 s) including script effects, but embeds the caller's `PATH`; pixi
    env is 135–164 MB for a trivial Python 3.12 env vs ~9 MB uv venv.

______________________________________________________________________

## 1. uv mechanics

### 1.1 Project types and lock structure [Observed]

Projects created under `env/`:

| Project     | Shape                                                                                                              | `uv.lock` source entries / notes                                                                                                                                                                                                         |
| ----------- | ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `uvproj`    | hatchling package, base deps `requests`,`six`; extras `extra1`,`extra2`; groups `dev`,`test`,`docs`                | root `demo-proj` source `{ editable = "." }`; lock 84,689 bytes, 17 packages; `charset-normalizer` has 155 wheel entries; all wheels/sdists for OS/arch/Python matrix are listed with sha256 + size + upload-time                        |
| `uvfork`    | `[tool.uv] package = false`; dependency fork on `python_version`                                                   | root source `{ virtual = "." }`; top-level `resolution-markers = ["python_full_version >= '3.12'", "python_full_version < '3.12'"]`; two `attrs` entries (25.3.0 / 26.1.0) each with package-level `resolution-markers`                  |
| `uvws`      | uv workspace (`packages/pkg-a`, `packages/pkg-b`), local path `../localpkg` editable, git dep `file:///.../gitpkg` | top-level `manifest = { members = ["pkg-a","pkg-b","ws-root"] }`; `ws-root`/members `{ editable = "..." }`; `localpkg { editable = "../localpkg" }`; `gitpkg { git = "file:///...#<full commit sha>" }`; only one lock at workspace root |
| `uvwinonly` | virtual project depending on `pywin32`                                                                             | lock lists only `win32`, `win_amd64`, `win_arm64` wheels; no sdist                                                                                                                                                                       |
| `uvnolock`  | copy of `uvproj` without `uv.lock`                                                                                 | used for missing-lock behavior                                                                                                                                                                                                           |

Key lock observations:

- `uv.lock` header: `version = 1`, `revision = 5`, `requires-python = ">=3.10"`,
  optional `resolution-markers`, optional `manifest.members`, `[[package]]` entries.
- Registry packages carry `source = { registry = "https://pypi.org/simple" }`, `sdist`
  and `wheels[]` with `url`, `hash = "sha256:..."`, `size`, `upload-time`.
- Environment markers (e.g. `colorama ; sys_platform == 'win32'`,
  `tomli ; python_full_version < '3.11'`) are stored on dependency/metadata edges, not
  as a marker on the top-level package entry; universal lock therefore contains
  packages/markers for all platforms/Python versions even when the local environment is
  only one.
- Project metadata is embedded in the lock entry for the project:
  `metadata.requires-dist`, `provides-extras`, `requires-dev` group names and
  requirements. This is why uv 0.14 can sync/export from `uv.lock` alone (experimental,
  see 1.4).
- Resolution forks: multiple entries of the same package with `resolution-markers`;
  selected by target Python/platform at sync time.
- Workspace/local/git sources are pinned in the lock (`editable` relative path, `git`
  URL with commit SHA); local path packages are **not** hashed (source changes do not
  change lockfile; lock unchanged after editing local source).

### 1.2 Group / extra selection semantics [Observed + Doc]

Commands checked in `uvproj`:

```text
uv sync --frozen --no-install-project --no-default-groups --only-group test --python 3.12
  -> installed only attrs, colorama, iniconfig, packaging, pluggy, pygments, pytest
     (test group closure); base deps requests/six were NOT installed.
uv sync --frozen --no-install-project --no-default-groups --group test --extra extra2 --python 3.12
  -> base deps + test group + extra2: 13 packages incl requests, six, certifi, pytest, attrs.
uv export --frozen --no-emit-project ...
  default export -> base deps + dev group (pytest...) ; no extras.
  --all-groups --all-extras -> all 16 package entries (incl exceptiongroup/tomli markers).
```

Flag semantics confirmed by `uv sync --help` and docs
(`docs.astral.sh/uv/concepts/projects/sync/`):

- Default: project deps + `dev` group (or `[tool.uv] default-groups`); extras are
  opt-in; project and workspace members are installed editable by default.
- `--group g` adds a group to defaults; `--no-default-groups --group g` = project deps +
  g only; `--only-group g` = **only** group g, excludes project and default groups (same
  as `--only-dev`); `--all-groups`, `--no-group g`, `--no-dev`, `--only-dev`.
- `--extra e`, `--all-extras`, `--no-extra e`.
- `--only-group` cannot be combined with `--group`:
  `error: the argument '--only-group <ONLY_GROUP>' cannot be used with '--group <GROUP>'`
  (exit 2).
- Source exclusions:
  - `--no-install-project`: excludes only the root project. In `uvws-remote`, it still
    installed workspace members `pkg-a/pkg-b` and local `localpkg` (plus gitpkg + six).
  - `--no-install-workspace --no-install-local`: installs only non-local dependencies
    (`gitpkg`, `six` in the test); excludes root and workspace members and local path
    deps.
  - `--no-install-package <name>` also available.
- Workspace package selection flags from help: `--package <name>`, `--all-packages`.

### 1.3 Recreating from the lock on another machine [Observed]

- Preferred: **`uv sync --frozen` from a project tree/copy** (manifest + lock +
  workspace): deterministic, respects lockfile selection flags, handles
  workspace/path/git sources and markers. `--locked` asserts manifest matches lock;
  `--frozen` skips that check.
- Partial/deps-first prep:
  - single project: `uv sync --frozen --no-install-project ...`
  - workspace: `uv sync --frozen --no-install-workspace --no-install-local ...`
- `uv sync --frozen --python-platform <triple>` **is not a cross-platform environment
  builder**: on Windows with `--python-platform x86_64-unknown-linux-gnu` it selected
  Linux markers (dropped `colorama`) and installed a `manylinux` `charset-normalizer`
  wheel into a Windows venv (WHEEL `Tag: cp310-cp310-manylinux_2_5_x86_64`). It is
  useful for prewarming a target-platform uv cache (see 1.8) and for `--dry-run`
  preflight (see 1.7), not for building a runnable env on the wrong OS.
- `uv export --frozen --format requirements.txt`:
  - simple project export to `reqs-test.txt` was 22,067 bytes with hashes for all
    wheels; markers preserved (`colorama==0.4.6 ; sys_platform == 'win32'`).
  - `uv pip install --require-hashes --no-deps -r reqs-test.txt` into a fresh venv
    installed 13 packages in 3.34 s (Windows, warm cache).
  - workspace export emitted raw editable/local lines and git direct reference:
    `-e ../localpkg`, `-e ./packages/pkg-a`, `gitpkg @ git+file:///...#commit`; these
    have no hashes, and `uv pip install --require-hashes` failed:
    `error: In --require-hashes mode, all requirements must have a hash, but none were provided for: gitpkg @ git+file:///...`.
  - `--no-emit-local` strips local path entries; `--no-emit-workspace`, `--prune`,
    `--no-emit-project`, `--no-emit-package` exist; `--format pylock.toml` (PEP 751) and
    `cyclonedx1.5` also available.
  - Conclusion: requirements export is a viable *alternative* only for registry-only
    simple projects; `uv sync --frozen` is the robust primary path for
    workspaces/local/git.
- Lock-only sync (no `pyproject.toml`) \[Observed\]: `uv 0.14.0` allowed
  `uv sync --frozen --no-install-project --no-default-groups --group test --python 3.12`
  and `uv export` using only `uv.lock`; it printed
  `warning: Using uv.lock without a pyproject.toml is experimental and may change without warning. Pass --preview-features frozen-lockfile to disable this warning.`
  Group selection worked from lock metadata. Caveat: manifest-only settings such as
  `[tool.uv] default-groups` (customizing defaults) and selection semantics are not
  available without the manifest; ship `pyproject.toml` too.
- Missing lock \[Observed\]:
  - `uv sync --frozen` -> exit 1:
    `error: Unable to find lockfile at uv.lock, but --frozen was provided. To create a lockfile, run uv lock or uv sync without the flag.`
  - `uv sync --locked` -> same message with `--locked`, exit 1.
  - Without flags uv would create `uv.lock` and mutate the project; avoid on remote
    unless explicitly allowed.
- Missing local path dependency \[Observed\]: copying `uvws` to a place where
  `../localpkg` does not exist gave exit 2:
  `error: Failed to determine installation plan` /
  `cause: Distribution not found at: file:///.../remotecopy/localpkg`. Therefore detect
  local path sources outside the synced source tree and either copy them or fail early;
  git sources need repo/network or cache at prepare time.
- Lock drift \[Observed\]: added `tabulate>=0.9` to a copy's `pyproject.toml` without
  relocking:
  - `uv sync --frozen --no-install-project`: exit 0, installed old locked deps (silently
    ignored new requirement; no warning).
  - `uv sync --locked`: exit 1 with
    `error: The lockfile at uv.lock needs to be updated, but --locked was provided.`
    `cause: Requirements for demo-proj==0.1.0 differ; added: tabulate>=0.9`
    `hint: To update the lockfile, run uv lock.`
  - `uv lock --check`: exit 1, same cause; with `--offline` and empty cache on an
    up-to-date project it exited 0 after ~25 ms (`Resolved 17 packages`).
    `uv export --locked` behaves like sync `--locked`; `uv export --frozen` ignores
    drift.
  - Practical policy: run `uv lock --check --offline` (or `uv sync --locked`) first;
    strict fail on drift, or explicit `frozen` mode to reproduce the lock as-is.

### 1.4 Source-only changes, editable vs non-editable [Observed]

- Default editable install:
  - source edit (`VALUE=10` -> `20`) reflected immediately in next Python import;
  - `uv sync --frozen` after edit: `Checked 13 packages in 3ms`, no changes;
    `--dry-run`: `Would make no changes`; no rebuild; this is ideal for reusing env
    across builds.
- Non-editable (`--no-editable`) on uv 0.14.0 is **cache-stale-prone**:
  - fresh cache, set source `VALUE=50`, fresh env `--no-editable` -> imports 50;
  - edit source to 60, create a **new** env with same cache `--no-editable` -> imports
    50 (cached wheel reused); plain `uv sync --frozen --no-editable` did not change
    installed value either;
  - only `uv sync --frozen --no-editable --reinstall-package demo-proj` (1.36 s) updated
    to the new source.
  - This was reproducible in `uvproj` and should be treated as an observed uv 0.14.0
    behavior; do not rely on `--no-editable` for per-build source changes with a shared
    cache unless explicitly reinstalling the project.
- Source overlay test: env prepared with `--no-install-project` (or workspace
  `--no-install-workspace --no-install-local`) + `PYTHONPATH=<synced>/src` imported
  project and workspace packages (`ws_root`, `pkg_a`, `pkg_b`) successfully.
- `uv run --no-sync --offline` uses an existing prepared env without sync; with
  `UV_PROJECT_ENVIRONMENT` pointing at a **nonexistent** directory it printed
  `Creating virtual environment at: .venv-doesnotexist` and ran (empty env!), exit 0.
  Activation must verify the env exists/fingerprint before invoking uv run, or use the
  env's Python binary directly.
- Lockfile does not track source content for editable/workspace/local path packages;
  source version must be tracked separately (see section 4).

### 1.5 Python selection / offline flags [Observed + Doc]

- `UV_PROJECT_ENVIRONMENT=<path>` overrides `.venv` location.
- `--python <version/path>` selects interpreter; `--managed-python` requires a
  uv-managed interpreter; `--no-python-downloads` (or `UV_PYTHON_DOWNLOADS=never`)
  forbids downloading.
- Observed errors:
  - `--python 3.9` on project `requires-python = ">=3.10"`:
    `error: The requested interpreter resolved to Python 3.9.25, which is incompatible with the project's Python requirement: >=3.10 (from project.requires-python)`
    (exit 2).
  - `--python 3.8 --no-python-downloads`:
    `error: No interpreter found for Python 3.8 in managed installations, search path, or registry`
    /
    `hint: A managed Python download is available for Python 3.8, but Python downloads are set to 'never'`
    (exit 2).
  - `--python 3.8 --managed-python --no-python-downloads`:
    `error: No interpreter found for Python 3.8 in managed installations` + same hint.
- `.venv/pyvenv.cfg` records `home = <base Python path>`, `uv = 0.14.0`, `version_info`;
  environment is tied to an interpreter of matching ABI and (for managed Python) path.

### 1.6 Offline / cache behavior [Observed]

- Warm cache, fresh venv on Windows:
  `UV_OFFLINE=1 uv sync --frozen --no-install-project --no-default-groups --group test --python 3.12`
  -> exit 0, 13 packages.
- Cold/empty cache offline: `error: Failed to download pygments==2.21.1`
  `cause: Network connectivity is disabled, but the requested data wasn't found in the cache: https://files.pythonhosted.org/.../pygments-2.21.1-py3-none-any.whl`
  `hint: pygments (v2.21.1) was included because demo-proj:test (v0.1.0) depends on pytest (v9.2.0) which depends on pygments`
  (exit 1).
- `uv lock --check --offline` with empty cache succeeded on up-to-date project (exit 0,
  ~25 ms), i.e. drift validation can be done offline without package cache.
- Cache sizes measured: `cache-uv-src` (Windows-only sync) 17.9 MB; `cache-uv` 28.5 MB
  after extra experiments; target-platform prefetched cache 17.4 MB. Env size for
  `.venv-editable` 9.0 MB, `.venv-only-test` 7.3 MB.
- Timings: first Windows sync from empty cache 3.04 s (download 13 pkgs; Prepared 2.25
  s, Installed 522 ms); editable warm sync 320 ms; non-editable build 2.81 s; Linux cold
  sync from Windows lock 1.04 s; Linux offline warm fresh venv 110 ms.

### 1.7 Cross-platform behavior and platform mismatch [Observed]

- **Universal lock**: Windows-generated `uv.lock` (sha256 `CB2627FC...AEBE3346`, 84,689
  bytes) was used unchanged on WSL Linux (`uv 0.14.0`):
  `uv sync --frozen --no-install-project --no-default-groups --group test --extra extra2 --python /usr/bin/python3`
  installed 15 packages including `exceptiongroup`, `tomli`, `typing-extensions` (for
  Python 3.10) and omitted `colorama` (win32 marker); lock sha256 stayed identical;
  `uv lock --check --offline` on Linux exited 0.
- Forked resolutions select by Python: `uvfork` installed `attrs 25.3.0` with
  `--python 3.10` and `attrs 26.1.0` with `--python 3.12`.
- Platform mismatch example (`uvwinonly` depending on `pywin32` locked on Windows,
  synced on Linux): exit 2:
  `error: Distribution pywin32==312 @ registry+https://pypi.org/simple can't be installed because it doesn't have a source distribution or wheel for the current platform`
  `hint: You're on Linux (manylinux_2_35_x86_64), but pywin32 (v312) only has wheels for the following platforms: win32, win_amd64, win_arm64; consider adding "sys_platform == 'linux' and platform_machine == 'x86_64'" to tool.uv.required-environments ...`
- **Preflight on control machine**: same failure reproduced on Windows without creating
  an env:
  `uv sync --frozen --dry-run --python 3.10 --python-platform x86_64-unknown-linux-gnu`
  -> exact same error (reported Linux `manylinux_2_28_x86_64`), exit 2.
- `[tool.uv] required-environments = ["sys_platform == 'linux' and platform_machine == 'x86_64'"]`
  in a test copy made `uv lock` itself fail at lock time:
  `error: No solution found when resolving dependencies for split (markers: sys_platform != 'win32')`
  /
  `cause: Because pywin32>=306 has no platform_machine == 'x86_64' and sys_platform == 'linux'-compatible wheels ... unsatisfiable`.
  We cannot edit user manifests, but can report this hint and recommend it to users.
- Python version mismatch across lock `requires-python` is detected when selecting the
  interpreter (see 1.5); uv can download managed Python unless `--no-python-downloads`.

### 1.8 Cross-platform cache prefetch experiment [Observed]

Goal: prepare offline Linux install from a Windows control machine.

1. On Windows with fresh cache `cache-prefetch-linux`:
   ```text
   uv sync --frozen --no-install-project --no-default-groups --group test --extra extra2
     --python 3.10 --python-platform x86_64-unknown-linux-gnu
   ```
   (This installed cp310 manylinux wheels into the throwaway Windows env; the env is not
   runnable for compiled packages on Windows, but the cache now contains target wheels.
   Cache size 17.4 MB.)
1. Copied cache to WSL (`/tmp/issue246/uvcache-prefetch`, 12 MB after copy) and ran:
   ```text
   UV_OFFLINE=1 UV_CACHE_DIR=/tmp/issue246/uvcache-prefetch \
   UV_PROJECT_ENVIRONMENT=/tmp/issue246/venv-linux-prefetch \
   uv sync --frozen --no-install-project --no-default-groups --group test --extra extra2 \
     --python /usr/bin/python3
   ```
   -> exit 0, 15 packages, `Installed 15 packages in 31ms`.
1. Control: copying the native Windows cache (`cache-uv-src`, 13 MB) and running the
   same offline Linux sync failed: `error: Failed to download charset-normalizer==3.5.3`
   /
   `cause: Network connectivity is disabled, but the requested data wasn't found in the cache: https://.../charset_normalizer-3.5.3-cp310-cp310-manylinux1_x86_64...whl`
   `hint: charset-normalizer ... was included because demo-proj depends on requests...`.
   Pure-Python wheels were cached, but target-platform binary wheels were not.

Caveats \[Observed/Inferred\]: prefetch requires matching target CPython minor/ABI
(`--python 3.10` -> cp310 wheels; Linux system was 3.10.12), target platform triple, and
sufficient disk; cache directory was portable across Windows -> Linux -> uv 0.14.0 in
this test, but treat cache layout as opaque/version-specific and never mutate it
concurrently with other uv versions.

______________________________________________________________________

## 2. pixi mechanics

### 2.1 Manifest and lock structure [Observed]

Test workspace `env/pixiproj/pixi.toml` contained:

- `[workspace]` name, `channels = ["conda-forge"]`,
  `platforms = ["win-64", "linux-64"]`.
- `[dependencies]` conda `python = "3.12.*"`, `six >=1.16`.
- `[pypi-dependencies]` `requests >=2.31` and local editable
  `pixilocal = { path = "libs/pixilocal", editable = true }`.
- features: `[feature.test.dependencies] pytest`, `[feature.extra.dependencies] attrs`,
  `[feature.pyextra.pypi-dependencies] certifi`; tasks in default and feature sections.
- `[environments] default = { features = [], solve-group = "default" }`,
  `test = { features = ["test"], solve-group = "default" }`,
  `extra = { features = ["extra", "pyextra"], solve-group = "extra" }`.
- `[activation] scripts = ["activate.sh"]`,
  `[target.win-64.activation] scripts = ["activate.bat"]`,
  `[activation.env] PIXI_DEMO_VAR = "from-pixi"`.

`pixi.lock` (version 7, 42,552 bytes) observed shape:

```yaml
version: 7
platforms:
- name: linux-64
  virtual-packages: [__unix=0=0, __linux=4.18, __glibc=2.28, __archspec=0=x86_64]
- name: win-64
  virtual-packages: [__win=10.0, __archspec=0=x86_64]
environments:
  default:
    channels: [{url: https://conda.anaconda.org/conda-forge/}]
    indexes: [https://pypi.org/simple]
    packages:
      linux-64:
      - conda: https://conda.anaconda.org/conda-forge/linux-64/_openmp_mutex-4.5-20_gnu.conda
      ...
      - pypi: ./libs/pixilocal
      - pypi: https://files.pythonhosted.org/.../charset_normalizer-3.5.3-cp312-cp312-manylinux1_x86_64...whl
      win-64: ...
  extra: ...
  test: ...
packages:
- conda: https://.../linux-64/_openmp_mutex-4.5-20_gnu.conda
  build_number: 20
  sha256: 1dd3...
  md5: a9f5...
  depends: [...]
  constrains: [...]
  license: BSD-3-Clause
  size: 28948
  timestamp: ...
- pypi: https://.../urllib3-2.8.1-py3-none-any.whl
  name: urllib3
  version: 2.8.1
  sha256: 12e17...
  requires_dist: [...]
  requires_python: '>=3.10'
- pypi: ./libs/pixilocal
  name: pixilocal
  requires_python: '>=3.10'    # no version/hash for local source path
```

Observations:

- Lock pins **both conda and PyPI** exact URLs; conda package entries include sha256/md5
  and dependency metadata; PyPI entries include sha256; local path PyPI entries have
  **no hash** and remain relative paths (`./libs/pixilocal`), so source changes do not
  change the lock.
- Lock records virtual packages per platform (Linux baseline `__glibc=2.28` even though
  host WSL glibc is 2.35; win virtuals). Host `pixi info` displays actual virtual
  packages (`__win=10.0.26300`, `__glibc=2.35` on Linux).
- Environments/features/solve groups: `pixi workspace environment list` resolves
  compositions
  (`default: features default; test: test, default; extra: extra, pyextra, default`).
  Features compose dependencies/tasks/activation; `default` feature is implicit and
  included unless `no-default-feature = true`; solve groups couple solving across
  environments.
- Tasks and activation config are **not in the lock**; adding a task left
  `pixi lock --check` `Lock-file was already up-to-date` [Observed]. Manifest is still
  required by pixi (see 2.2).
- Lock stores channels/indexes per environment; auth credentials are not stored in lock.
  `pixi info` reports auth storage `~/.rattler/credentials.json` (user-level, unaffected
  by `PIXI_HOME`); CLI has `pixi auth login/logout/token/status`, `--auth-file` option.
- `pixi workspace export conda-environment --from-lock-file -e test out.yml` works;
  output pins conda package builds + pip entries (`- -e ./libs/pixilocal`, requests
  etc.) and activation `variables: PIXI_DEMO_VAR: from-pixi` (platform current unless
  `-p`).
- `pixi workspace export conda-explicit-spec -e default -p win-64 outdir/` refuses PyPI
  packages unless `--ignore-pypi-errors`; with that flag emits conda URL list only
  (`default_win-64_conda_spec.txt`, 1,989 bytes) and warns/ignores PyPI packages.
- `pixi lock` first run with cold cache took 1.71 s; lock output large text summary per
  environment/platform.

### 2.2 Install/run/activation commands and selection [Observed + Doc]

From `pixi install --help`, `pixi run --help`, `pixi shell-hook --help`:

- `pixi install` installs **one environment at a time** (default env if unspecified;
  `-e/--environment`, `--all`); without `--platform`, environment must have compatible
  declared/locked platform even for dependency-free tasks; `--frozen` uses lock as-is;
  `--locked` aborts on drift; `--offline[=true|false]` / `PIXI_OFFLINE` uses cache only;
  `--skip <pkg>` soft-excludes a package; `--skip-with-deps` excludes subtree;
  `--only <pkg>` installs only selected roots and deps; `--platform` cross-install
  target; `--no-hard-links`, `--no-symbolic-links`, `--no-ref-links`;
  `--use-environment-activation-cache` experimental.
- `pixi run` automatically updates lock and installs missing env unless flags:
  `--frozen`, `--locked`, `--no-install` (only lock file modification), `--as-is`
  (`--no-install` + `--frozen`), `--offline`, `--clean-env` (ignore caller env), `-e`.
  `pixi install` docs explicitly say run/shell auto-install if needed.
- `pixi shell-hook [-s bash|powershell|...] [-e env] [--json] [--frozen] [--locked] [--offline] [--force-activate] ...`
  - `--json` emits `{"environment_variables": {...}, "activation_scripts": [...]}` and
    cannot be combined with `--shell`
    (`error: the argument '--shell <SHELL>' cannot be used with '--json'`, exit 1).
  - Observed Windows default output includes `CONDA_PREFIX`, `CONDA_SHLVL=1`,
    `PIXI_ENVIRONMENT_NAME`, `PIXI_WORKSPACE_*`, `PIXI_EXE`, `SSL_CERT_DIR/FILE`, merged
    host `Path`, activation script var `ACTIVATION_SCRIPT_VAR=from-bat-script` (effects
    of `activate.bat` were evaluated into JSON), and `activation_scripts` list.
  - Observed Linux bash output: `export PATH="<env>/bin:$PATH"`, `CONDA_PREFIX=<env>`,
    `PIXI_*`, then `. /.../activate.sh`, then `export PIXI_DEMO_VAR=from-pixi`.
  - Warning: `activation_scripts` target selection is by platform, not shell; on Windows
    `shell-hook -s bash` still referenced `activate.bat`, and pixi warned when the
    win-64 script had `.ps1` extension:
    `The activation script ... does not have the correct extension for the platform 'win-64'. The extension should be '.bat'.`
    Use `.sh` for Linux, `.bat` (or `.cmd`?) for Windows.
  - `pixi shell-hook --json --frozen --offline -e extra` took 248 ms with installed env
    and did not change lock hash.

Selection/ambiguity \[Observed\]:

- `pixi run --frozen pytest-info` where task `pytest-info` was defined only in
  `[feature.test.tasks]` automatically selected environment `test` (exit 0); Pixi
  resolves task→environment when unique.
- When task `shared` was defined in default feature and overridden in test feature,
  running without `-e` failed:
  ```text
  Error: × the task 'shared' is ambiguous
  help: These environments provide the task 'shared': default, test, extra
        Specify the '--environment' flag to run the task in a specific environment, e.g:.
        pixi run --environment default shared
  ```
  exit 1. (Because `extra` includes default feature, it also provides default tasks.)
- `pixi run -e test pytest-info` worked; `pixi run -e test python -c ...` auto-installed
  missing `test` env in 7.417 s (cache warm) and ran pytest 9.2.0.
- `pixi workspace activation list` shows global feature scripts and target-specific
  scripts: `Feature: default scripts: activate.sh env: PIXI_DEMO_VAR=...`,
  `Feature: default Target: win-64 scripts: activate.bat`.

### 2.3 Recreating on another machine, lock-only, local paths [Observed]

- **Manifest is required**: `pixi install --frozen` in a directory with only `pixi.lock`
  failed exit 1:
  `Error: × could not find pixi.toml or pyproject.toml with tool.pixi at directory ...`.
  (Pixi can also read `pyproject.toml` with `[tool.pixi]`; a `pyproject.toml` without
  `tool.pixi` gives:
  `found pyproject.toml without tool.pixi section at directory ...; Suggestion: Run 'pixi init' to initialize pixi support in the existing pyproject.toml`.)
- **Cross-platform lock works natively**: Windows-generated `pixix.lock` (with both
  `win-64` and `linux-64` in manifest platforms) installed on WSL Linux via
  `pixi install --frozen` (cold cache 52.3 s, env 164 MB). Linux environment used Linux
  conda packages + Linux cp312 PyPI wheel from lock; users can run tasks on Linux with
  `pixi run --frozen --offline hello` -> `hello from-pixi 2.34.2`.
- Missing platform manifest (`pixiwinonly`, platforms only `win-64`) on Linux:
  ```text
  Error: unsupported-platform
    × The workspace does not support 'linux-64' on this machine.
    │ platform declarations that do not match this machine:
    │   - win-64: requires subdir 'win-64', which this machine can't run
    │ Add it with 'pixi workspace platform add linux-64'.
    help: supported platforms are win-64
          Or install for a target this machine cannot run with `pixi install --platform <platform>`.
  ```
  exit 1. `pixi install --frozen --platform win-64` on Linux downloads/extracts win-64
  packages with warning
  `installing for platform 'win-64' ... which this machine ('linux-64') can not run -- packages will be downloaded and extracted but won't be executable here`,
  exit 0; `pixi run --frozen --offline --platform win-64 python ...` failed
  `python: command not found` (exit 127) as expected.
- Missing local source path (`pixi-missinglocal` without `libs/`): exit 1:
  `Error: × failed to update PyPI packages for environment 'default'` with nested
  `Failed to create required distributions` /
  `error extracting extension from <path>/./libs/pixilocal` and list of accepted
  wheel/sdist extensions (confusing but non-zero). Detect local paths up front.
- **`--skip` enables source-free dependency preparation** \[Observed\]: In `pixisrc` (no
  `libs/`), `pixi install --frozen -e extra --skip pixilocal` succeeded in 3.295 s
  (`The extra environment has been installed excluding 'pixilocal'.`); env Python
  imported `attrs`/`requests` but `import pixilocal` failed `ModuleNotFoundError`. Then
  adding source and installing editable offline:
  `uv pip install --python .pixi/envs/extra/python.exe --no-deps --offline -e libs/pixilocal`
  built/installed in ~5.28 s (build time; uses build backend; avoid on offline compute
  if no build deps), and source edits were then reflected immediately (`LOCAL=77`).
  Alternative: `PYTHONPATH` overlay to avoid building.
- `pixi install --frozen -e extra` with local path present and cache warm took 4.295 s;
  default env cold install 100.49 s (includes repodata/download/extract), 134.9 MB; test
  env 143.9 MB; Linux default env 164 MB.
- `pixi install --frozen --skip ...` does not verify skipped path exists; build a list
  of local/path packages from lock (`pypi: ./...` or manifest `[pypi-dependencies]` path
  entries) to skip at prepare, then overlay source.
- Lock drift \[Observed\]: added `attrs>=23` to default deps in `pixistale`:
  - `pixi install --frozen`: exit 0, installed old lock, ignored new manifest req (only
    warning was missing copied activation script).
  - `pixi install --locked`: exit 1,
    `Error: × lock file not up-to-date with the workspace`.
  - `pixi lock --check`: exit 1, printed hypothetical additions (`attrs 26.1.0` in
    default and test) and `lock file not up-to-date with the workspace`.
  - `pixi lock --check --offline` with empty cache on up-to-date project: exit 0
    (`Lock-file was already up-to-date`), so up-to-date check can run offline; stale
    check may need repodata/cache to solve new constraints.
- Missing lock \[Observed\]: in `pixi-nolock` (manifest only):
  - `pixi install --frozen`: exit 1,
    `Error: × the lock file has no entry for platform 'win-64' in environment 'default'`
    `help: run pixi lock to resolve this environment for the selected platform`.
  - `pixi install --locked`: exit 1,
    `Error: × lock file not up-to-date with the workspace`.
  - No `pixi.lock` was created.
- `pixi --platform` cross-install does not run foreign binaries on host; cannot replace
  native prepare unless building for matching target architecture/OS in a container or
  target node.

### 2.4 Offline behavior [Observed]

- Cold empty cache Windows: `Error: × failed to fetch tk-8.6.13-h967ab96_4.conda` /
  `failed to interact with the package cache layer.` /
  `network access is disabled by offline mode` / help text
  (`pixi is running in offline mode and only uses locally cached data...`) exit 1.
- Cold empty cache Linux: similar, failed on `ca-certificates-...conda` (after removing
  env).
- Windows Pixi cache (157.4 MB after installs) used offline on Linux via
  `PIXI_OFFLINE=1`: failed `failed to fetch python-3.12.16-h5f976f7_0_cpython.conda` ->
  platform-specific packages, no cross-platform cache reuse.
- Warm cache offline: after installing `extra`, removed `.pixi/envs/extra` and ran
  `pixi install --frozen -e extra --offline` -> exit 0 in 948 ms;
  `pixi run -e extra --frozen --offline ...` worked. Linux warm offline reinstall from
  ext4 cache to drvfs env took 44.5 s (likely copying across filesystems instead of
  hardlinks; use local/shared FS appropriately; not representative of same-FS ext4).
- `pixi shell-hook --json --frozen --offline -e extra` and
  `pixi run -e extra --frozen --offline --no-install ...` both succeeded offline without
  changing lock.

### 2.5 Activation model comparison (pixi vs uv) [Observed]

| Aspect                      | uv                                                                                           | pixi                                                                                                                       |
| --------------------------- | -------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Environment format          | Python venv (`pyvenv.cfg`, `.venv`/custom dir), ~9 MB small env                              | conda-style prefix `.pixi/envs/<env>`, 135–164 MB trivial env                                                              |
| Lock scope                  | Python packages only (PyPI/registry, git, local/workspace)                                   | conda packages + PyPI + virtual system packages                                                                            |
| Activation env vars/scripts | none from tool; just `VIRTUAL_ENV` + `PATH` (can add `PYTHONPATH`)                           | `CONDA_PREFIX`, `CONDA_SHLVL`, `PATH` (bin), SSL cert vars, `PIXI_*` vars, manifest `activation.env`, `activation.scripts` |
| Machine-readable activation | build env dict ourselves                                                                     | `pixi shell-hook --json --frozen --offline -e <env>` (includes activation script env effects)                              |
| Relocatability              | not relocatable for scripts/editable paths; python binary itself works if base Python exists | explicitly non-relocatable; moved env rejected by pixi                                                                     |
| Source-only project changes | editable install reflects immediately; env key should exclude source                         | editable pypi path reflects immediately; pixi env reused; source edit does not touch lock                                  |

Caveat on `pixi shell-hook --json`: output includes the **caller's current PATH
appended** on both Windows and Linux, plus `PIXI_EXE` and manifest paths. For remote
compute, run shell-hook on the compute node (offline) with a clean environment or
sanitize PATH; do not transport a control-node PATH to compute nodes.
`pixi run --clean-env` is available for commands.

______________________________________________________________________

## 3. Materialization / artifact strategies

### 3.1 What was tested on relocation/copying [Observed]

- **uv Windows venv copy** (`uvproj/.venv-editable` -> `uv-moved-venv`):
  - moved `python.exe` imported requests fine; `pyvenv.cfg`/prefix adjusted to new path.
  - moved `Scripts/pytest.exe` worked while original existed, but embedded original path
    `...uvproj\.venv-editable\Scripts\python.exe`; after renaming original instead,
    failed: `error: uv trampoline failed to canonicalize script path` (exit 1).
  - editable `.pth` still pointed to `...uvproj\src`.
- **uv Linux venv copy** (`/tmp/issue246/venv-linux` -> `venv-linux-moved`):
  - moved `bin/python` imported requests;
  - `bin/pytest` shebang is `#!/tmp/issue246/venv-linux/bin/python`; after renaming
    original, `bad interpreter: No such file or directory` (exit 126).
  - editable project pth points original source path.
- **pixi env copy** (`pixisrc/.pixi/envs/extra` copied 10.38 s to moved workspace):
  - moved `python.exe` directly imported attrs/requests/pixilocal;
  - but `pixi run -e extra --frozen --offline --no-install ...` in moved workspace
    failed:
    ```text
    Error: × the environment directory has moved from 'C:\...\pixisrc\.pixi\envs\extra'
    to 'C:\...\pixi-moved-ws\.pixi\envs\extra'
    help: Environments are non-relocatable, moving them can cause issues. Remove the
          environment directory, pixi will recreate it on the next run.
    ```
    exit 1 (even with original hidden).
- **Conclusion**: don't ship env directories; materialize at final absolute path via
  native install or container image. (Docker multi-stage
  `COPY --from=builder /app/.venv /app/.venv` is documented by uv and can work because
  source/target path and base Python are identical; still avoid editable project paths
  and non-editable cache-stale trap.) This is [Doc]/[Inferred] for Docker; daemon not
  running here.

### 3.2 Options table

| Strategy                                                                              | Platform fit                                      | Offline compute                                                                  | Pros                                                                          | Cons / observed caveats                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------- | ------------------------------------------------- | -------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Native `uv sync --frozen` on target/prepare node into final path, warm `UV_CACHE_DIR` | any uv-supported OS/arch/Python                   | yes after prepare; warm cache can reinstall offline                              | small envs (~9 MB), fast (1–3 s cold, 0.1–0.3 s warm), editable source reuse  | cache platform-specific unless prefetched for target platform; avoid `--no-editable` stale cache; Python interpreter must exist (or be installed/cached)                                                                    |
| Native `pixi install --frozen -e env` at final path, warm `PIXI_CACHE_DIR`            | win-64/linux-64/osx per manifest+lock             | yes after prepare; warm cache reinstall ~1 s local FS                            | conda+PyPI, activation scripts/vars, system libs bundled, multi-platform lock | env large (135–164 MB), cold first install ~50–100 s, env non-relocatable, cache platform-specific                                                                                                                          |
| Transfer uv cache (prefetched with `--python-platform` + matching `--python`)         | target OS/arch/Python ABI must match cache wheels | yes, tested Windows->Linux offline 31 ms                                         | avoids network on compute, doesn't require Python packages preinstalled       | cache must be prewarmed for target CPython minor/ABI; opaque uv cache layout version; `--python-platform` env itself not useful                                                                                             |
| `uv export` + `uv pip install --require-hashes --no-deps`                             | registry-only simple projects                     | yes if cache/offline                                                             | simple portable requirements file                                             | loses workspace/local/git hash/portability; fails `--require-hashes` on git/local; markers still platform-dependent; less rich than sync                                                                                    |
| Pixi `--skip` + source overlay / editable install                                     | same target platform                              | overlay offline; editable build needs build deps/cache                           | env cache independent of source; source-only changes cheap                    | `--skip` must know local package names; editable build ~5 s and needs build deps; entry points not handled by pure PYTHONPATH                                                                                               |
| Container image built from lock (Docker multi-stage -> Apptainer SIF)                 | target arch/OS fixed by image                     | best: all deps+system libs+Python in image; source bind-mounted/synced per build | immutable, offline, reproducible, solves system deps/conda channels           | Docker daemon not running here; needs image build/registry/SIF transfer; source path/env path in image must be stable; pixi env path inside workspace complicates bind mounts (open question); image digest part of env key |
| `conda-pack` (pixi/conda env archive)                                                 | same OS/arch                                      | yes after unpack (`conda-unpack` rewrites prefixes)                              | no package index needed at compute; conda env self-contained                  | not installed/tested; needs pack/unpack step; typically ~env size, not relocatable without unpack; editable/PyPI path issues; still platform-specific                                                                       |
| Copy/archive uv venv                                                                  | same OS/arch only                                 | yes in principle                                                                 | tiny                                                                          | **not relocatable** (scripts shebang/trampoline, editable pth); only safe in Docker same-path copy with non-editable deps                                                                                                   |

### 3.3 Container image patterns (untested on this host; [Doc]/[Inferred])

**uv Dockerfile pattern** (from uv Docker guide; recommended deps-first caching):

```dockerfile
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uvx /bin/
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=0
WORKDIR /opt/app
# 1) deps only, lock-only mount for layer caching:
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --no-install-workspace --no-install-local
# 2) source + project editable or non-editable:
COPY . /opt/app
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --inexact
ENV PATH="/opt/app/.venv/bin:$PATH"
```

- For source-only updates, keep image deps-only and bind-mount synced project source at
  runtime; set `PYTHONPATH` to `src` dirs (or run `uv sync --no-sync`? no—just env
  python with PYTHONPATH). If using editable install inside image, path `/opt/app` must
  be where runtime project is mounted.
- `uv sync --frozen --no-install-project` (simple project) or
  `--no-install-workspace --no-install-local` (workspace) is the layer boundary. Note uv
  docs say `--no-install-workspace` avoids needing member manifests in first layer; use
  `--frozen` first, `--locked` after source copied. Avoid `--no-editable` on uv 0.14.0
  with cache mount due to observed stale wheel reuse; if using it, force
  `--reinstall-package <project>` or use editable+overlay.
- Multi-stage copy `/app/.venv` to identical `/app/.venv` in runtime image is supported
  by uv docs with `--no-editable`; re-verify with actual cache behavior before relying
  on it.

**pixi container pattern** \[Inferred; CLI verified\]:

```dockerfile
FROM mambaorg/micromamba:...   # or any Linux with pixi binary installed
COPY --from=ghcr.io/prefix-dev/pixi:0.87.0 ... /usr/local/bin/pixi  # tag verified? use official image/install
WORKDIR /opt/workspace
COPY pixi.toml pixi.lock ./
# env must be created at its final workspace path; skip local path packages:
RUN pixi install --frozen -e test --skip pixilocal
# runtime: bind-mount synced project source into /opt/workspace (not over .pixi!)
# run via `pixi run --frozen --offline --no-install -e test ...` or env python + PYTHONPATH
```

Open issue to verify: pixi stores environments under `<workspace>/.pixi/envs/<env>` and
rejects moved envs; mounting project at `/workspace` overwrites `.pixi` unless sources
are mounted per-directory or pixi supports a separate env dir config. Alternative: copy
manifest+lock into `/opt/workspace`, install env there, bind-mount source subdirectories
(`src`, `libs` etc.) individually, and use `pixi shell-hook`/env python with
`PYTHONPATH`. Need test on Linux with pixi container.

**Apptainer/Slurm** \[Inferred, not installed\]:

```bash
apptainer build env.sif docker-daemon://pytask-env:tag   # or docker://registry/... (needs build network)
# or apptainer build --fakeroot env.sif docker://...
apptainer exec --cleanenv --bind /path/to/synced/project:/opt/workspace/env-src env.sif \
  /bin/bash -lc '...activate...'
```

- SIF is read-only and immutable; compute nodes only need the `.sif` file accessible on
  shared FS; no container pull/network. Put SIF digest in env fingerprint.
- `--cleanenv` + explicit env avoids leaking host env; bind only synced source.
- Build for cluster architecture (x86_64 vs aarch64); `--fakeroot`/unprivileged build
  needs testing; Apptainer conversion from Docker can use `docker-daemon://` or
  `docker://`.

______________________________________________________________________

## 4. Environment and source fingerprints

### 4.1 Suggested environment key

```text
env_fingerprint = sha256(canonical_json({
  schema: "pytask-env-v1",
  provider: "uv" | "pixi",
  provider_version: "uv 0.14.0" | "pixi 0.87.0",   # or pinned build/digest used by layer
  lock: {
    file: "uv.lock" | "pixi.lock",
    sha256: sha256(normalize_eol(lockfile_bytes)),  # normalize CRLF/LF to avoid git checkout misses
    format_version: "uv-lock-v1-r5" | "pixi-lock-v7"
  },
  selection: {
    # uv: canonical sorted resolved selection, not raw CLI flags
    # e.g. groups=["dev","test"], extras=["extra2"], only_groups=[], no_default_groups=false,
    # package=<name|all>, no_install_project=true, no_install_workspace=false, no_install_local=true
    # pixi:
    environment: "test", features: ["default","test"], solve_group: "default"
  },
  platform: {
    # uv target triple: "x86_64-unknown-linux-gnu" / "win-64" -> use canonical
    # pixi conda subdir: "linux-64"/"win-64"/"osx-arm64"
    os: "linux" | "windows" | "darwin", arch: "x86_64" | "aarch64" | ...,
    libc: { kind: "glibc"|"musl", version: "2.28" } | null,
    conda_virtual_packages: [...]  # pixi lock platform virtual packages normalized
  },
  python: {
    implementation: "cpython",
    version: "3.12.7",       # full version, markers can use python_full_version
    abi: "cp312"
  },
  external_sources: { ... }  # ONLY non-editable/non-project path or git-source content hashes if built into env
}))
```

Rationale / observations:

- Lock hash alone is not enough because the same lock can produce different envs for
  different group/extra selection (`uv sync --only-group test` vs default/base+test) and
  different environment names in pixi (extra vs test), and different Python versions
  select different fork entries (`attrs 25.3.0` vs `26.1.0` observed). Include resolved
  selection, platform, Python.
- Including lock bytes plus selection and platform is safe (may cause extra misses when
  an unrelated group changes lock bytes but selected subgraph is identical; optional
  optimization: hash selected package pins/subgraph from parsed lock for better reuse).
- Normalize line endings for lock hash: same content checked out with CRLF vs LF should
  not create distinct caches; observed uv.lock hash stayed identical across Windows/WSL
  copy (LF preserved), but git autocrlf can alter it. Parsing and canonicalizing parsed
  content is even safer for pixi.lock/uv.lock if implementation effort allows.
- Provider version in key: lock schema is versioned (`uv.lock` schema version/revision;
  pixi lock version 7); installer behavior/cache/Hash semantics can change across tool
  versions. Conservative choice: include exact tool version or container tool digest;
  allow operator to pin tool version per deployment.
- Keep **source fingerprint out of env key** for editable/project/workspace/local
  editable sources. Source fingerprint: `sha256` over sorted (relative path, file
  mode/executable bit, symlink target or content hash) of files to sync, using
  `git ls-files -co --exclude-standard` (tracked + untracked non-ignored) plus explicit
  include/exclude rules, not `mtime`/size. Demonstrated in `env/srcfp`: touch-only left
  hash `51121b6bd99e` unchanged; content change with restored old mtime changed hash to
  `e22ee15ce906`; adding untracked `c.py` changed to `727cee5b91bd`. `git diff` alone
  misses untracked files and depends on index state.
- Pixi lock local pypi path entries have no hash; source edits didn't change lock hash.
  uv local/workspace editable entries likewise no source hash.
- Activation config (pixi manifest `activation.env`/`scripts`, tasks, target scripts) is
  not in `pixi.lock`; store a separate `activation_fingerprint = sha256(manifest)` or
  hash of activation section, and refresh activation snapshot on manifest change without
  env rebuild.
- Manifest drift: lock hash can remain valid for a stale manifest under `--frozen`.
  Separate `manifest_sha256` and `lock_status` in prepared metadata; optional strict
  policy rejects drift or uses `--locked`.

### 4.2 Cache namespacing recommendations

- Namespace environment cache by `(provider, platform, python_abi, env_fingerprint)` and
  activation snapshot separately; never share pixi/uv caches across platforms; uv target
  prefetch cache may be explicitly tagged with target triple/Python minor
  (`uv-0.14.0/ linux-x86_64/cp310`).
- Ensure cache and env directories are on same filesystem for hardlink/clone efficiency;
  our cross-FS offline pixi reinstall took 44.5 s vs 0.95 s local Windows.
- Lock cache writes across nodes (uv/pixi use lock files/cache locking); for NFS shared
  cache validate concurrent read/write or give each node local cache and share read-only
  artifact snapshots instead.

______________________________________________________________________

## 5. Test matrix results (issue §4) [Observed]

| Scenario                                  | Expected / tested behavior                                                                                                                                                                                                                                                                                                                                                                                   |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Reuse across builds                       | Env created once; warm offline/frozen sync creates fresh venv or reuses env in 0.1–0.3 s (uv Linux 110 ms; Windows warm sync 320 ms; pixi extra offline reinstall 948 ms). Avoid running sync on compute if env already exists; activate only.                                                                                                                                                               |
| Source-only change without env rebuild    | uv editable: edit immediately visible; sync `Checked 13 packages`, `--dry-run` `Would make no changes`, exit 0. pixi editable local pypi path: edit immediately visible, lock unchanged. Source hash changes while env fingerprint stays same.                                                                                                                                                               |
| Adding dependency changes env fingerprint | uv: pyproject change requires lock update (`uv lock`); `--locked` fails; after relock lock hash changes and selection/deps change -> env key changes. pixi: manifest add dep requires `pixi lock`; `--locked` fails; `pixi lock --check` shows additions; lock hash changes -> env key changes.                                                                                                              |
| Incompatible platform                     | uv universal lock works cross-platform (Windows lock -> Linux successful, same hash); target lacking wheels fails with actionable `no wheel/sdist` message; preflight `--dry-run --python-platform` reproduces failure on control; pixi missing platform gives `unsupported-platform` with `pixi workspace platform add` hint; pixi lock virtual glibc baseline 2.28 vs host 2.35.                           |
| Missing lockfile fallback                 | uv missing lock with `--frozen/--locked` fails with `Unable to find lockfile at uv.lock`; pixi missing lock with `--frozen` says `lock file has no entry for platform 'win-64' in environment 'default'` / `--locked` `lock file not up-to-date`; layer should detect absence before provisioning and fall back to existing environment (or run new env creation explicitly).                                |
| Ambiguous multi-env selection             | pixi `pixi run shared` with task in multiple environments -> `the task 'shared' is ambiguous` listing `default, test, extra`, suggests `--environment`, exit 1. Unique feature task auto-selected without `-e`. uv `--only-group` + `--group` conflict exit 2; uv selection otherwise defaults (base+default groups/extras opt-in); multiple lockfiles/workspace packages need explicit layer policy.        |
| Lock drift vs manifest                    | uv `--frozen` silently ignored new pyproject dep and installed old lock; `--locked` and `uv lock --check` failed with `Requirements differ; added: tabulate>=0.9`. pixi `--frozen` silently installed old lock; `--locked`/`pixi lock --check` failed `lock file not up-to-date with the workspace`.                                                                                                         |
| Activation env vars                       | uv has no project-defined env vars/scripts; activation is `VIRTUAL_ENV` + PATH (+ our PYTHONPATH overlay). pixi activation produces `PIXI_DEMO_VAR=from-pixi`, script var `ACTIVATION_SCRIPT_VAR=from-bat-script`/`from-sh-script` (depending platform/shell), `CONDA_PREFIX`, `PIXI_ENVIRONMENT_NAME`, SSL vars, PATH; `shell-hook --json` includes them; Linux `pixi run --frozen --offline` saw all vars. |
| Source-only / non-editable                | uv `--no-editable` reused stale wheel after source edit (VALUE 50 vs 60; needed `--reinstall-package`); editable path is required for cheap source updates. pixi editable path works; copying env rejected (`environment directory has moved`).                                                                                                                                                              |
| Local/path deps                           | uv outside-workspace path dep missing -> `Distribution not found at: file:///.../localpkg`; pixi missing local path -> `failed to update PyPI packages ... error extracting extension ...`; pre-skip with `--skip pixilocal` works.                                                                                                                                                                          |

______________________________________________________________________

## 6. Practical design memo

### 6.1 Lockfile detection and selection rules

1. **Discovery** at project/workspace root (after syncing source; also inspect for
   `pyproject.toml` `[tool.uv]`/`[tool.pixi]` and `pixi.toml`):
   - uv candidates: `uv.lock` (preferred with `pyproject.toml` or workspace root
     manifest).
   - pixi candidates: `pixi.lock` + (`pixi.toml` or `pyproject.toml` containing
     `[tool.pixi]`).
   - If both providers' lockfiles exist, or a single `pyproject.toml` has both
     `[tool.uv]` and `[tool.pixi]`/relevant config: **ambiguous provider** -> ask user /
     require explicit config (`env.provider = "uv" | "pixi"`), do not guess.
   - If only one lockfile exists without its manifest: uv 0.14 supports lock-only sync
     experimentally but loses manifest settings; pixi cannot install without manifest.
     Default: warn and require manifest (or only allow uv lock-only with explicit
     selection and no custom defaults), otherwise fall back to existing environment.
   - No lockfile: **fall back to existing environment**; do not create/update lock or
     install packages. Record `source = existing` and log/return a one-time notice.
     Support explicit override config to force provider or disable provisioning.
1. **Selection**:
   - Resolve once on control/prepare node from manifest + user config, then pass
     explicit flags to sync; never rely on tool defaults changing between versions.
   - **uv**:
     - Default selection: base project deps + groups listed in
       `[tool.uv] default-groups` if present, otherwise uv default `dev`; extras opt-in.
     - User config may specify `groups`, `extras`, `only_groups` (document that
       `--only-group` excludes project deps/defaults; prefer
       `--no-default-groups --group g` to mean base+group), `all_groups`, `all_extras`,
       workspace `package`/`all_packages`.
     - Ask when: multiple workspace members with no configured
       `--package`/`--all-packages` selection and root isn't sufficient (or root is
       virtual/missing), conflicting groups/extras declared via `[tool.uv] conflicts`
       that cannot be installed together, or user task metadata hints at specific
       optional group/extra without explicit config. Otherwise uv default selection is
       well-defined and need not prompt; expose it in metadata so UI can show what was
       chosen.
   - **pixi**:
     - If no `[environments]` or only `default`: choose `default`.
     - If config selects environment name: use it.
     - Else if a command/task is supplied and resolves to **exactly one** environment
       (replicate pixi task/feature resolution; observed pixi auto-selects unique task):
       use that environment.
     - If multiple environments are candidates (or task provided by more than one, as
       observed `shared` in `default,test,extra` due to shared default feature): **ask**
       user to choose, listing environment names + features + solve groups; do not
       silently rely on pixi's default env unless config says so.
   - Store resolved selection canonically in prepared metadata/fingerprint.

### 6.2 Prepare contract

```text
prepare(
  project_dir,            # synced project source (manifest+lock, workspace members)
  provider,               # "uv" | "pixi"
  selection,              # resolved groups/extras/env/package
  target_platform,        # triple/conda subdir, libc, arch, OS
  python_req,             # implementation/version or interpreter path
  cache_dir,              # provider cache (shared/prewarmed/local)
  mode="native"|"container"|"sif",
  offline_allowed=False,  # prepare may normally use network; can also run from warm cache
  strict_lock=True         # validate drift before preparing
) -> PreparedEnv
```

Steps:

1. Validate manifest/lock presence and target platform/interpreter; if manifest+lock
   present run drift validation (`uv lock --check --offline` or
   `pixi lock --check --offline` where offline works if up-to-date; otherwise online
   check or `--locked`). On drift: strict fail with actionable message (show cause and
   command to relock); non-strict warn and prepare from lock (`--frozen`) as explicitly
   requested.
1. Compute `env_fingerprint` (section 4). Check environment cache at stable final path
   (e.g. `$PYTASK_ENVS/<provider>/<fingerprint>/env` or shared path; **same absolute
   path on all nodes sharing/preparing it**, or per-node path in container).
1. On cache miss:
   - **uv** (deps only, exclude source):
     - simple project: `uv sync --frozen --no-install-project` + selection flags
     - workspace: `uv sync --frozen --no-install-workspace --no-install-local` +
       selection
     - env vars: `UV_PROJECT_ENVIRONMENT=<env_path>`, `UV_CACHE_DIR=<cache>`, optional
       `UV_PYTHON_DOWNLOADS=never`, `UV_MANAGED_PYTHON=1` if policy;
       `--python <interpreter req>`; if `offline` add `--offline`.
     - Use `--frozen` after separate validation, or `--locked` for strict single command
       (note `--locked` still resolves/needs metadata; test in deployment with cold
       cache; `--frozen` is deterministic once validated).
     - If workspace/local non-editable packages are needed at runtime, either
       build/install them at prepare with a source hash (included in env key) or require
       editable overlay.
     - Ensure Python interpreter exists on target; optionally install/cache uv-managed
       Python during prepare (but target path/ABI must match runtime; offline compute
       can't download).
   - **pixi**:
     - `pixi install --frozen -e <env>` with `PIXI_CACHE_DIR=<cache>`,
       `PIXI_HOME=<home>`; add `--skip <local-package>` for every local path pypi
       package from lock/manifest (e.g. `--skip pixilocal`); add `--offline` if desired.
     - Do not use `pixi run` for prepare (can update lock/install silently); install one
       environment at a time (`--all` only if requested).
     - Optional container/SIF build from same commands; include pixi binary/version and
       channel credentials only at build/prepare time.
   - Prebuilt container path: resolve image/SIF by image digest/sif hash; ensure source
     mount path and env path match activation.
1. Write `PreparedEnv` metadata atomically:
   ```text
   {
     fingerprint, provider, provider_version, lock_sha256, manifest_sha256,
     selection, platform, python {path/version/implementation/abi},
     env_path, bin_dir, python_executable,
     activation: { env_vars?, scripts?, source_pythonpath: [...], source_fingerprint },
     container: { image?, sif?, workspace_path?, mounts? } | null,
     warnings: [...], created_at, offline_ok: true
   }
   ```
   Activation env snapshot for pixi can be captured at prepare via
   `pixi shell-hook --json --frozen --offline -e <env>` **if env path is final and
   identical on compute**; otherwise generate at activation. For uv generate minimal env
   vars.
1. Source sync (separate from env prepare, per build):
   - capture source fingerprint/current file set; copy to remote/shared workspace
     preserving paths/modes, including uncommitted diffs and untracked non-ignored
     files; exclude `.venv`, `.pixi`, caches, build outputs per config.
   - If source-only changed, reuse PreparedEnv (same fingerprint).
   - Include local path packages outside repo if any; fail early if missing.

### 6.3 Activate contract

```text
activate(prepared, command) -> exit code
```

- Must be **offline**, no lock updates, no installs, no cache requirement. Validate
  `prepared.env_path` exists and marker/fingerprint matches; fail loudly with actionable
  error if missing (do not let `uv run --no-sync` create an empty venv, do not run
  `pixi` without `--frozen --offline`/installed env).
- **uv**:
  - environment: prepend `<env_path>/Scripts` (Windows) or `<env_path>/bin` (POSIX) to
    PATH; set `VIRTUAL_ENV=<env_path>`; remove/override `PYTHONHOME`; prepend synced
    source dirs (`src`, workspace member `src`s, local packages) to `PYTHONPATH`;
    optionally `UV_PROJECT_ENVIRONMENT=<env_path>`; unset proxy/network assumptions not
    needed.
  - run command directly from PATH or `<env>/python`; optionally
    `uv run --no-sync --offline` only after existence check (it does not sync but still
    may discover project).
- **pixi**:
  - preferred if pixi binary available: run
    `pixi shell-hook --json --frozen --offline -e <env>` at activation time (or use
    prepared snapshot if same path), merge `environment_variables` into clean env (PATH
    prepend, `CONDA_PREFIX`, `CONDA_SHLVL`, `SSL_CERT_*`, `PIXI_*`, manifest activation
    vars, script-evaluated vars), and run `activation_scripts` if side effects beyond
    env are needed (or use
    `pixi run --frozen --offline --no-install -e <env> -- <cmd>`). Sanitize `PATH` from
    control-node values; ideally generate hook on compute node with sanitized env.
  - if pixi binary absent on compute: prepared snapshot of `shell-hook --json` + source
    paths can be applied with no pixi binary; requires stable env path and capture of
    script effects; document limits for scripts with non-env side effects.
  - add synced source dirs to `PYTHONPATH` (for local path packages skipped at prepare).
  - Never allow plain `pixi run` without `--frozen` (would update lock/install).
- Keep environment variables minimal and deterministic; allow user-provided extra env
  from task config; do not leak control-node machine paths.

### 6.4 Platform mismatch detection/handling

1. Determine target facts from job/scheduler: OS, arch, libc/glibc, Python interpreter
   (implementation, full version, ABI), conda subdir (`linux-64`, `linux-aarch64`,
   `osx-64`, `osx-arm64`, `win-64`, ...), optional CUDA/system virtual packages.
1. **uv**:
   - Lock is universal, so no manifest platform rejection usually; validate target
     Python vs `requires-python`/lock metadata and wheel availability for target triple
     before scheduling.
   - Preflight on control:
     `uv sync --frozen --dry-run --python <resolved version> --python-platform <target triple>`
     (requires interpreter of that version available or downloadable on control; offline
     preflight can use uv-managed Python if cached). Observed error text matches
     install-time error and suggests `[tool.uv] required-environments`; no env created
     on error.
   - If mismatch: fail with actionable message: target triple vs available wheel
     platforms, package name/version, suggestion options (run on compatible platform,
     add target to `tool.uv.required-environments` and relock in repo, provide prebuilt
     container for target, or fall back to existing target environment). Do not
     auto-edit repo pyproject.
   - Prewarming target cache (`--python-platform` + matching `--python`) can prepare
     offline install if policy permits cross-platform cache transfer.
1. **pixi**:
   - Compare target conda subdir against manifest/lock `platforms` and `pixi.lock`
     `platforms[].virtual-packages`; compare target glibc against `__glibc` baseline and
     host virtual packages; check required system virtual packages (CUDA etc. if
     represented in lock/manifest config).
   - If target not declared: `unsupported-platform`-style error listing supported
     platforms and resolution options (add platform + `pixi lock` in repo,
     install/prepare on matching node, or build multi-platform container for target
     arch; cannot run wrong-platform native env; `pixi install --platform` only
     downloads/extracts, doesn't make runnable on host).
   - For cross-architecture Slurm: build image for target arch natively or via
     emulation; provision env natively on target/prepare node; do not ship pixi env dir.
1. Cache key includes target platform; if wrong cached env exists, reject fingerprint
   mismatch with actionable message including expected vs actual platform/Python.

### 6.5 Offline compute strategy

- **Prepare on login/control node or build host** with network (or warm cache) writing
  env to shared filesystem at final path and/or building container image/SIF. Verify env
  with a tiny import check if possible; write readiness marker.
- **Compute nodes only activate**: set env vars/PATH/PYTHONPATH; run task; no package
  index access, no lock updates, no cache writes required.
- If prepare must happen on compute/offline:
  - uv: warm/copied cache (prefer prefetched target-platform cache) enables
    `uv sync --frozen --offline`; observed 110 ms / 31 ms on Linux; cold fails with
    exact missing URL/dependency hint. Python must exist or be bundled/cached.
  - pixi: warm cache local to compute node enables `pixi install --frozen --offline`;
    cold fails with package name + offline help. Env path non-relocatable; avoid
    cross-FS cache hardlink fallback slowness.
  - Container/SIF is best for fully offline Slurm compute nodes (all Python/conda/system
    libs baked in); sync only source.
- Never let `pixi run`/`uv sync` run unconstrained on compute; use direct env
  Python/activation or frozen+offline flags.

### 6.6 Error cases and messages (observed) + layer behavior

| Case                                        | Exact observed output (exit)                                                                                                                                                                                                | Layer action/message                                                                                                             |
| ------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| uv lock missing (`--frozen`)                | `error: Unable to find lockfile at uv.lock, but --frozen was provided. To create a lockfile, run uv lock or uv sync without the flag.` (1)                                                                                  | fallback to existing env or ask to create lock; don't run sync offline                                                           |
| uv lock drift (`--locked`/`--check`)        | `error: The lockfile at uv.lock needs to be updated, but --locked was provided.` + `cause: Requirements for demo-proj==0.1.0 differ; added: tabulate>=0.9` + `hint: To update the lockfile, run uv lock.` (1)               | strict: fail and surface cause; suggest `uv lock` in repo or rerun with explicit frozen-lock mode if desired                     |
| uv platform wheel missing                   | `error: Distribution pywin32==312 @ registry+... can't be installed because it doesn't have a source distribution or wheel for the current platform` + hint listing wheels/platform and `tool.uv.required-environments` (2) | platform mismatch; show target vs available wheels, offer fallback/container/relock guidance; mention required-environments hint |
| uv Python incompatible/missing              | `requested interpreter resolved to Python 3.9.25, which is incompatible with ... >=3.10` (2); `No interpreter found for Python 3.8 in managed installations...` + downloads disabled hint (2)                               | install/select compatible Python or allow download; include Python version in error/fingerprint                                  |
| uv `--only-group` + `--group`               | `error: the argument '--only-group <ONLY_GROUP>' cannot be used with '--group <GROUP>'` (2)                                                                                                                                 | internal config validation; normalize selection before invoking                                                                  |
| uv local path missing                       | `error: Failed to determine installation plan` / `cause: Distribution not found at: file:///.../localpkg` (2)                                                                                                               | source sync/config error: local path dep outside synced tree; copy it or ask user                                                |
| uv cold offline cache miss                  | `error: Failed to download pygments==2.21.1` / `cause: Network connectivity is disabled, but the requested data wasn't found in the cache: <URL>` / `hint: ... included because ...` (1)                                    | missing cache/offline; list package/URL and dependency chain; prepare with network/warm cache/prefetch                           |
| uv missing env with `--no-sync`             | silently `Creating virtual environment at: ...` and exits 0 (observed)                                                                                                                                                      | verify PreparedEnv exists before calling uv; fail with "prepared environment missing"                                            |
| uv stale non-editable wheel                 | imports old source value after edit; only `--reinstall-package` rebuilds (observed 0.14.0)                                                                                                                                  | avoid non-editable; if used, force reinstall/rebuild per source hash                                                             |
| pixi lock missing entry                     | `Error: × the lock file has no entry for platform 'win-64' in environment 'default'` + `help: run pixi lock ...` (1)                                                                                                        | missing/stale lock; fallback existing env or ask to lock                                                                         |
| pixi lock drift (`--locked`/`lock --check`) | `Error: × lock file not up-to-date with the workspace` (1); `lock --check` prints environment additions                                                                                                                     | strict fail with drift details (`run pixi lock` in repo); don't auto-modify manifest/lock                                        |
| pixi missing manifest                       | `could not find pixi.toml or pyproject.toml with tool.pixi at directory ...` (1)                                                                                                                                            | can't prepare from lock alone; fallback existing env                                                                             |
| pixi unsupported platform                   | `Error: unsupported-platform` / `The workspace does not support 'linux-64' on this machine.` + platform declaration/help `pixi workspace platform add ...` / `--platform` (1)                                               | platform mismatch; list supported platforms; require repo platform/lock update or target-native prep/container                   |
| pixi moved env                              | `Error: × the environment directory has moved from 'old' to 'new'` + `Environments are non-relocatable... Remove the environment directory...` (1)                                                                          | never reuse copied env; prepare fresh at final path                                                                              |
| pixi ambiguous task/env                     | `Error: × the task 'shared' is ambiguous` + `help: These environments provide the task 'shared': default, test, extra` + `--environment` example (1)                                                                        | present env choices and ask/select configured environment                                                                        |
| pixi local path missing                     | `Error: × failed to update PyPI packages for environment 'default'` → `Failed to create required distributions` → `error extracting extension from ..././libs/pixilocal` (1)                                                | detect local path source missing; sync it or use `--skip` + overlay; explain confusing error                                     |
| pixi cold offline cache                     | `Error: × failed to fetch tk-8.6.13-...conda` / `failed to interact with the package cache layer` / `network access is disabled by offline mode` + help (1)                                                                 | prepare env/cache or build container; list missing package                                                                       |
| pixi warning wrong activation extension     | `The activation script ... does not have the correct extension for the platform 'win-64'. The extension should be '.bat'.`                                                                                                  | validate activation script extensions per target platform before scheduling                                                      |
| Docker daemon unavailable (host)            | `failed to connect to the docker API at npipe:////./pipe/DockerDesktopLinuxEngine`                                                                                                                                          | container build requires daemon; fallback native prepare or document                                                             |

### 6.7 Open questions

1. **uv selection UX**: when a project has multiple groups/extras, should default be
   uv's normal default (base + default groups, no extras), or should we ask whenever
   more than one group/extra exists? Which task/config metadata can identify the
   intended group (e.g. pytest → `test`)? Need product decision and config schema
   (`env.groups`, `env.extras`, `env.only_groups`, `env.environment`).
1. **Workspace/package selection**: uv workspace root may be virtual or multiple
   packages; default root vs `--all-packages` vs task package subdir; how to infer from
   pytask project layout/task command; same for multiple pixi environments.
1. **Pixi in containers / bind mounts**: pixi env lives under
   `<workspace>/.pixi/envs/<env>` and is non-relocatable; can we configure env directory
   outside source tree or mount source subdirectories without hiding `.pixi`? Needs a
   Linux/Docker test. Otherwise image must bake source at build time or bind-mount
   per-directory.
1. **Entry points/resources for PYTHONPATH overlay**: overlay works for simple `src`
   packages (tested) and editable installs; console scripts/entry points and package
   data generated at build time require actual install. For non-editable local deps,
   decide whether to build per source hash at prepare (env key includes source) or
   restrict overlay.
1. **Pixi activation scripts with non-env side effects**: `shell-hook --json` captures
   env var effects (observed), but arbitrary shell commands in activation scripts may
   need sourcing in a shell; ensure scripts are available in synced source and
   compatible shell. Also sanitize `PATH` leaked from control node.
1. **Cache sharing/concurrency on Slurm**: shared NFS cache for uv/pixi, lock
   contention, hardlink behavior across filesystems/read-only cache, disk
   quota/eviction, cache poisoning/trust (cache content untrusted? verify hashes lock
   already pins sha256; uv/pixi verify). Decide per-node cache vs shared.
1. **Cross-architecture preparation**: can x86_64 control build aarch64 container/SIF
   (buildx/qemu) or prefetch uv cache for aarch64? Pixi manifest must declare target
   platform and lock has packages for it if declared; `pixi install --platform`
   cross-installs but env not relocatable/runnable on host; native prepare or multi-arch
   image build needed.
1. **Lock drift policy default**: strict `--locked` failure vs warn + `--frozen`; frozen
   silently ignores manifest changes (observed both tools); need configuration and clear
   error so users know lock is stale.
1. **Tool version/compat**: uv lock schema version/revision and pixi lock v7; pin
   uv/pixi versions in layer/container or support ranges; include tool version in cache
   key; test future lock format upgrades.
1. **Private index/channel auth**: how credentials are provided on prepare nodes
   (`UV_INDEX*`, netrc/keyring, `pixi auth login`/`--auth-file`/`PIXI_AUTH_FILE`?) and
   kept out of synced source/compute/containers; offline compute doesn't need creds
   after prepare.
1. **System dependencies**: pixi conda env bundles most libs but not arbitrary OS libs
   (CUDA drivers, MPI, glibc); lock virtual packages baseline needs validation vs
   compute nodes; Slurm clusters may need container/Apptainer for system deps.
   Docker/Apptainer and conda-pack tests still needed (not possible on this host: daemon
   not running, apptainer/conda-pack absent).
1. **Source-only change edge cases**: deletion/rename, symlinks, executable bits, file
   permissions, large binary data, untracked files ignored by `.gitignore`; decide sync
   rules and whether `git ls-files -co --exclude-standard` + explicit extras is source
   of truth; test cross-platform mode preservation.

______________________________________________________________________

## 7. Experiment artifact index

Under `C:\Users\tobia\AppData\Local\Temp\opencode\issue-246\env`:

- uv projects: `uvproj` (package with extras/groups), `uvfork` (virtual/forks), `uvws` +
  `localpkg` + `gitpkg` (workspace/path/git), `uvwinonly`, `uvwinonly-req`, `uvnolock`,
  `only-lock`, `uvstale`, `remotecopy/uvws` (missing path dep)
- uv venv/cache tests: `uvproj/.venv-*` variants, `uv-moved-venv`, `venv-req`,
  `venv-ws-exp`, `cache-uv`, `cache-uv-src`, `cache-prefetch-linux`, `reqs-test.txt`,
  `uvws-export.txt`, `srcfp` (source fingerprint demo)
- Pixi projects: `pixiproj` (multi-env, pypi/conda, local editable, activation),
  `pixisrc` (no local path, `--skip` experiment), `pixi-moved-ws` (relocation
  rejection), `pixistale`, `pixi-nolock`, `pixi-missinglocal`, `pixiwinonly`,
  `pixi-only-lock`, `pixi-cold-cache`, `pixi-export-test.yml`, `pixi-explicit-out`,
  `pixi-home`, `pixi-cache`, `pixi-empty-check`
- WSL copies: `wsl/uvproj`, `wsl/uvwinonly`, `wsl/pixiproj`, `wsl/pixiwinonly` (Linux
  binaries /tmp/uv014/uv, /tmp/pixi087/pixi; caches `/tmp/issue246/*`).

Selected measured hashes:

- `uvproj/uv.lock`: `CB2627FC7463BADB76F67277EC0DDA537B779E99B618EDB84015BAB5AEBE3346`,
  84,689 bytes.
- `uvfork/uv.lock`: `13B384F947807C6487A6E8B7944B98A29B369F6B3F722809851618802409B06E`,
  2,230 bytes.
- `uvws/uv.lock`: `D0FBF23D291A15840B7B9AE9A078CA3B8777BCA0A206EE3DFC54D49FD55955B8`,
  1,871 bytes.
- `pixiproj/pixi.lock`:
  `CD8986181DA7AF766F0478F65287F1166709057E143AF5856252DE76F9DE1BC2`, 42,552 bytes.
