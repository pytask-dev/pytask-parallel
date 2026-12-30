(local-infrastructure-fixtures)=

# Local Infrastructure Fixtures

`pytask-parallel` ships reusable local fixtures for live integration tests. They are
opt-in, isolated, and never required by the default test suite. Without the
corresponding `PYTASK_LIVE_*` environment variables, live tests are collected and
skipped with an explicit reason so `just test` stays unchanged.

The fixtures are intentionally deterministic and disposable:

- No secrets, private keys, or fixture state live in the repository.
- Listeners bind to `127.0.0.1` on high, overridable ports only.
- Docker resources use an isolated Compose project name, volumes, and network.
- Cleanup removes fixture containers, networks, volumes, credentials, and workspaces.
- Every readiness wait and subprocess is bounded by a timeout; there are no infinite
  sleeps.

| Fixture                | Entry point                        | Default endpoint         | Primary use                                                |
| ---------------------- | ---------------------------------- | ------------------------ | ---------------------------------------------------------- |
| Docker Slurm cluster   | `infrastructure/slurm/manage.py`   | `pytask@127.0.0.1:22222` | `sbatch`, `squeue`, `sacct`, arrays, `scancel`, accounting |
| WSL2 nonprivileged SSH | `infrastructure/wsl_ssh/manage.py` | `<user>@127.0.0.1:22223` | Windows coordinator to Linux remote Python/uv/pixi tests   |

## Prerequisites

The Slurm fixture requires:

- Docker Desktop/Engine with Linux containers and Docker Compose v2+.
- An OpenSSH client (`ssh`, `ssh-keygen`) on the host.
- Usually 2-4 GiB of free RAM and about 1 GiB of disk for the Ubuntu-based image and
  fixture volumes. The fixture uses `ubuntu:24.04` plus apt packages (Slurm 23.11,
  MariaDB, OpenSSH) rather than large vendor images.
- Network access to Docker Hub, Ubuntu apt repositories, and GitHub releases for the
  first image build. The image installs a pinned `uv` release tarball and verifies its
  embedded SHA-256 digest. Subsequent `up` calls reuse the cached image.

The WSL2 SSH fixture additionally requires:

- Windows with WSL2 and an Ubuntu-22.04+ distro (default name `Ubuntu`, override with
  `PYTASK_WSL_DISTRO`).
- User-local `uv` inside WSL. Existing `~/.local/bin/uv` is reused without network
  access, and a trusted user-owned `uv` from `PYTASK_UV_BIN` or `PATH` can be copied
  offline. Otherwise the fixture downloads the pinned `uv` 0.14.0 GitHub release
  tarball, verifies its embedded SHA-256 digest, and installs `uv`/`uvx` into
  `~/.local/bin`. No unpinned installer scripts or shell pipes are used. The verified
  archive is cached under `~/.cache/pytask-infrastructure/artifacts` for offline reuse.
  The fixture then installs Python 3.12 via `uv python install` and `asyncssh` into a
  fixture-local venv.
- Network access to PyPI/uv Python builds on first setup. User-local `pixi` is reused if
  present; otherwise pinned `pixi` 0.87.0 is installed best effort into
  `~/.local/bin/pixi` from its checksum-verified GitHub release tarball using the same
  cache. `infrastructure/tool_pins.py` is the source of the pinned versions and digests,
  and `infrastructure/slurm/Dockerfile` embeds the matching `uv` version and digests. No
  `sudo` is used.

The WSL fixture works without passwordless `sudo`, does not start the system `sshd`,
does not install system packages, and binds its asyncssh server to `127.0.0.1` inside
WSL. Windows reaches it through WSL localhost forwarding.

## Slurm Fixture

### What It Provisions

`infrastructure/slurm/compose.yml` starts six containers from one locally built image:

- `login`: OpenSSH server (dedicated key auth, pinned host key) and Slurm clients
  (`sbatch`, `squeue`, `sacct`, `scancel`, `scontrol`, `sinfo`).
- `slurmctld`: Slurm controller with saved state on an isolated volume.
- `compute1`, `compute2`: two real `slurmd` compute nodes, each with 2 CPUs and 1024 MiB
  configured `RealMemory`.
- `slurmdbd`: Slurm accounting daemon connected to MariaDB over the private Compose
  network.
- `db`: MariaDB initialized with an isolated data volume and the Slurm schema database.

All of `login`, `slurmctld`, `compute1`, and `compute2` mount the same named volume at
the identical absolute path `/shared` (mode `1777`). The cluster name is `pytask-test`,
the partition is `debug`, and accounting users/accounts `pytask` and `root` are created
idempotently. The fixture Linux user `pytask` (UID 1001) can SSH with the generated key
only. Password authentication and root SSH login are disabled, root and `pytask`
passwords are locked, and SSH agent/TCP/X11 forwarding and user environment files are
disabled in `sshd_config`. Daemons run under their required service accounts (`munge`,
`slurm`, `mysql`), while feature-test `docker exec` sessions run as the nonprivileged
`pytask` user with `HOME=/home/pytask` and a `pytask`-owned workspace under `/shared`.

The fixture disables cgroup enforcement (`cgroup.conf` points `cgroup/v1` at a fake
`/tmp/cgroup` mountpoint and `JobAcctGatherType=jobacct_gather/none`) so it runs without
privileged containers or writable host cgroups. Slurm still schedules CPUs and memory
from `slurm.conf`, and accounting states, users, accounts, arrays, and job IDs are
recorded in MariaDB. The login/compute image also includes Python 3.12 with user-usable
virtual environments and a checksum-verified pinned `uv` binary on `PATH` so SSH remote
preparation can target the login host as well as the WSL fixture.

### Lifecycle Commands

Run from the repository root (replace `python` with `uv run --no-project python` if your
environment only exposes `uv`):

```console
$ python infrastructure/slurm/manage.py up
$ python infrastructure/slurm/manage.py status --json
$ python infrastructure/slurm/manage.py endpoint --json
$ python infrastructure/slurm/manage.py logs --tail 100
$ python infrastructure/slurm/manage.py restart-controller --timeout 120
$ python infrastructure/slurm/manage.py down
$ python infrastructure/slurm/manage.py cleanup
```

- `up` generates runtime-only Ed25519 host/client keys under the state root, builds the
  image, starts Compose, and waits (default `--timeout 300`, build timeout
  `--build-timeout 900`) for SSH, `scontrol ping`, both compute nodes healthy, and
  `sacctmgr` accounting reachability. It writes endpoint metadata and prints remediation
  commands on failure.
- `status` / `health` checks all six containers and runs a bounded SSH/`sinfo`/
  `sacctmgr` probe (`--timeout 20`); it exits non-zero when unhealthy.
- `endpoint` prints the endpoint JSON, POSIX `export` lines with `--env`, or `KEY=VALUE`
  lines for `$GITHUB_ENV` with `--github-env`.
- `logs` prints bounded container logs.
- `restart-controller` restarts `slurmctld` and waits for the cluster to recover; used
  by extended accounting tests.
- `down` stops and removes containers and the network, retaining named volumes and local
  keys so the next `up` starts quickly. It removes the endpoint file.
- `cleanup` runs `docker compose down -v --remove-orphans`, verifies no containers,
  volumes, or networks remain for the Compose project, then verifies removal of the
  fixture key/state directory and endpoint metadata. Removal failures exit non-zero and
  preserve metadata for retry. It never runs a global Docker prune and never touches
  other Compose projects.

All commands are bounded by timeouts. `down` and `cleanup` only address the project name
selected by `PYTASK_SLURM_PROJECT` (default `pytask-infra-slurm`).

### Slurm Live Environment

The endpoint file defaults to `<state_root>/endpoints/slurm.json`, where `<state_root>`
is `%TEMP%\pytask-infrastructure` on Windows or `/tmp/pytask-infrastructure` on POSIX,
overridable with `PYTASK_INFRA_STATE_DIR`.

`endpoint --env` exports these variables:

| Variable                                                    | Meaning                                 |
| ----------------------------------------------------------- | --------------------------------------- |
| `PYTASK_LIVE_SLURM`                                         | Set to `1` to opt into live Slurm tests |
| `PYTASK_LIVE_SLURM_HOST`                                    | Always `127.0.0.1`                      |
| `PYTASK_LIVE_SLURM_PORT`                                    | Published SSH port (default `22222`)    |
| `PYTASK_LIVE_SLURM_USER`                                    | SSH/Slurm user (`pytask`)               |
| `PYTASK_LIVE_SLURM_KEY` / `PYTASK_LIVE_SLURM_IDENTITY_FILE` | Path to generated client key            |
| `PYTASK_LIVE_SLURM_KNOWN_HOSTS`                             | Path to pinned host-key file            |
| `PYTASK_LIVE_SLURM_HOST_KEY_FINGERPRINT`                    | Generated host key SHA256 fingerprint   |
| `PYTASK_LIVE_SLURM_SHARED_PATH`                             | Shared volume path (`/shared`)          |
| `PYTASK_LIVE_SLURM_CLUSTER_NAME`                            | `pytask-test`                           |
| `PYTASK_LIVE_SLURM_PARTITION`                               | `debug`                                 |
| `PYTASK_LIVE_SLURM_COMPUTE_NODES`                           | `compute1,compute2`                     |
| `PYTASK_LIVE_SLURM_PROJECT`                                 | Compose project name                    |
| `PYTASK_LIVE_SLURM_ENDPOINT`                                | Path to this JSON endpoint file         |

Example POSIX shell setup:

```console
$ eval "$(python infrastructure/slurm/manage.py endpoint --env)"
$ uv run --group test pytest -q tests -m live
```

On PowerShell, load the JSON `env` object into process environment variables:

```powershell
$doc = Get-Content "$env:TEMP/pytask-infrastructure/endpoints/slurm.json" -Raw | ConvertFrom-Json
$doc.env.PSObject.Properties | ForEach-Object { Set-Item "Env:$($_.Name)" $_.Value }
```

The fixture's fixture-only MariaDB password in `slurmdbd.conf` is not a secret and is
never reachable from the host because no database port is published. SSH host and client
keys are generated per state root at runtime and are never committed. The login
container receives read-only bind mounts for only the host key pair and
`authorized_keys`; the client private key and `known_hosts` remain on the host and are
never mounted into the container. The state directory is created with restrictive
permissions where the platform supports it; private key files are `0600` on POSIX and
restricted to the current user via `icacls` on Windows, with permission failures treated
as fatal. On Windows, ACL hardening clears prior explicit grants, sets an owner-only
grant, and verifies the resulting ACL before continuing.

### Slurm Overrides and Parallel Fixtures

| Variable                 | Default                          | Purpose                         |
| ------------------------ | -------------------------------- | ------------------------------- |
| `PYTASK_INFRA_STATE_DIR` | OS temp `/pytask-infrastructure` | Keys and endpoint metadata root |
| `PYTASK_SLURM_PROJECT`   | `pytask-infra-slurm`             | Isolated Compose project        |
| `PYTASK_SLURM_SSH_PORT`  | `22222`                          | Host loopback SSH port          |

To run a second fixture without disturbing an active one, set all three (including a
free port) for both `up` and `cleanup`. The image tag is shared and only reused;
containers, volumes, networks, keys, and endpoints are project-scoped.

## WSL2 SSH Fixture

### What It Provisions

`infrastructure/wsl_ssh/manage.py` runs on Windows and calls the Linux-side controller
`wsl_control.py` inside WSL. Inside WSL it:

- prepares user-local `uv`, managed Python 3.12, fixture venv with `asyncssh`, and
  best-effort `pixi` in `~/.local/bin`;
- generates a dedicated Ed25519 host key and accepts one dedicated client public key
  (also generated at runtime on Windows);
- starts `wsl_server.py` with the WSL system Python interpreter, bound to
  `127.0.0.1:<port>` (default `22223`) with public-key auth only;
- executes commands via `/bin/bash` in a Linux-native workspace
  (`~/pytask-infra-workspaces/default`) with PATH preferring the fixture's Python 3.12
  and `uv`/`pixi` symlinks;
- supports OpenSSH `exec`, basic interactive shell, SFTP subsystem, and direct TCP
  forwarding restricted to loopback destinations;
- pins the server host key in a Windows `known_hosts` file and verifies it with
  `StrictHostKeyChecking=yes` on every lifecycle health check.

No `sudo`, system `sshd`, host-key weakening, or `0.0.0.0` listener is used. The server
log records only server lifecycle events and errors, never private key material.

### Lifecycle Commands (Windows)

```powershell
python infrastructure\wsl_ssh\manage.py up --timeout 300
python infrastructure\wsl_ssh\manage.py health --json
python infrastructure\wsl_ssh\manage.py endpoint --json
python infrastructure\wsl_ssh\manage.py logs --tail 100
python infrastructure\wsl_ssh\manage.py down
python infrastructure\wsl_ssh\manage.py cleanup
```

- `up` checks WSL availability, queries the actual WSL Linux user (`id -un`), generates
  the Windows client keypair if absent, restarts the WSL server with the current
  code/keys, writes `known_hosts` and the endpoint JSON, then verifies an actual Windows
  OpenSSH connection (remote user, workspace cwd, Linux kernel, Python >= 3.11, and
  `uv`). Its `--timeout` is one absolute deadline shared by toolchain preparation, host
  key generation, and server readiness; timed-out child process groups are terminated.
- `health` checks the WSL pid/listener plus a real host-key-verified OpenSSH probe.
- `down` stops the WSL server via its recorded PID, falling back to the validated
  `server.pid` when `server.json` is missing or corrupt (with SIGTERM, bounded wait,
  then SIGKILL), verifies that the server exited, and keeps host/client keys and
  workspace. It fails without deleting metadata if the server remains alive.
- `cleanup` stops the server, verifies removal of WSL fixture state
  (`/tmp/pytask-infrastructure/wsl_ssh` by default) and the workspace only if it
  contains the fixture ownership marker, then verifies removal of the Windows `wsl_ssh`
  key directory and endpoint file. Removal failures exit non-zero and preserve metadata
  so cleanup can be retried. User-local `uv`, managed Python, `pixi`, and caches
  (including the checksum-verified artifact cache) under the WSL home are intentionally
  retained as reusable offline tooling.

Paths overridable for parallel or disposable runs: `PYTASK_INFRA_STATE_DIR` (Windows
keys/endpoints), `PYTASK_WSL_STATE_DIR` (WSL state), `PYTASK_WSL_SSH_PORT`,
`PYTASK_WSL_WORKSPACE`, `PYTASK_WSL_DISTRO`, `PYTASK_WSL_USER`. If `PYTASK_WSL_USER` is
unset, the SSH username defaults to the actual WSL Linux user reported by `id -un`
(which may differ from the Windows username). If it is set explicitly, that value is
used as the SSH login alias accepted by the fixture and commands still run as the actual
WSL Linux user; the readiness probe checks `id -un` against the actual Linux user rather
than the alias.

### WSL SSH Live Environment

The endpoint file defaults to `<state_root>/endpoints/ssh.json`. `endpoint --env`
exports:

| Variable                                                         | Meaning                                     |
| ---------------------------------------------------------------- | ------------------------------------------- |
| `PYTASK_LIVE_SSH`                                                | Set to `1` to opt into live SSH tests       |
| `PYTASK_LIVE_SSH_HOST`                                           | Always `127.0.0.1`                          |
| `PYTASK_LIVE_SSH_PORT`                                           | Windows loopback port (default `22223`)     |
| `PYTASK_LIVE_SSH_USER`                                           | SSH login user (WSL Linux user or override) |
| `PYTASK_LIVE_SSH_LINUX_USER`                                     | Actual WSL Linux user from `id -un`         |
| `PYTASK_LIVE_SSH_KEY` / `PYTASK_LIVE_SSH_IDENTITY_FILE`          | Generated Windows client key                |
| `PYTASK_LIVE_SSH_KNOWN_HOSTS`                                    | Pinned host-key `known_hosts` file          |
| `PYTASK_LIVE_SSH_HOST_KEY_FINGERPRINT`                           | Host key SHA256 fingerprint                 |
| `PYTASK_LIVE_SSH_WORKSPACE`                                      | Linux-native remote workspace               |
| `PYTASK_LIVE_SSH_REMOTE_HOME`                                    | WSL home directory                          |
| `PYTASK_LIVE_SSH_PYTHON_VERSION` / `PYTASK_LIVE_SSH_PYTHON_PATH` | Managed Python probe                        |
| `PYTASK_LIVE_SSH_UV_PATH` / `PYTASK_LIVE_SSH_PIXI_PATH`          | User-local tooling paths                    |
| `PYTASK_LIVE_SSH_PROVIDER` / `PYTASK_LIVE_SSH_DISTRO`            | `wsl2` / distro name                        |
| `PYTASK_LIVE_SSH_ENDPOINT`                                       | Path to this JSON endpoint file             |

The WSL fixture is Windows/WSL-specific; Linux CI runs the Slurm fixture and live tests
that only need `PYTASK_LIVE_SLURM_*`, while WSL SSH tests skip clearly when
`PYTASK_LIVE_SSH` is absent.

## Tests and CI

### Infrastructure Tests

`tests/test_infrastructure/` contains:

- fixture-free unit tests for endpoint env loading/formatting, known-hosts entries, SSH
  option hardening, `sinfo` health parsing, bounded polling/timeouts, Compose
  loopback-only safety invariants, pinned tool versions/digests and checksum/extraction
  helpers, SSH hardening, nonprivileged feature-test workflow commands, and WSL
  controller validation/removal guards;
- live Slurm smoke tests (marked `live`) covering SSH identity, node health,
  `sbatch`/`squeue`/`sacct`, shared `/shared` visibility, job user/account/env, arrays,
  `scancel`, and accounting queries;
- an extended Slurm test (marked `extended`) that restarts `slurmctld`, confirms the job
  leaves the controller queue and its accounting record remains queryable through
  `sacct` with the original user, partition, and compute node;
- live WSL SSH tests (marked `live`) covering identity, Linux-native workspace, pinned
  host-key enforcement (a wrong `known_hosts` entry is rejected), Python >= 3.11, `uv`,
  optional `pixi`, and workspace read/write cleanup.

Default run (fixtures not required; live tests skip):

```console
$ uv run --group test pytest -q tests/test_infrastructure
```

Live run against already-started fixtures:

```console
$ eval "$(python infrastructure/slurm/manage.py endpoint --env)"
$ eval "$(python infrastructure/wsl_ssh/manage.py endpoint --env)"  # Windows/WSL
$ uv run --group test pytest -q tests -m live
$ PYTASK_LIVE_SLURM_EXTENDED=1 uv run --group test pytest -q tests -m "live and extended"
```

Feature-specific live tests in owning PRs should:

1. gate execution on a `PYTASK_LIVE_*` environment variable (the helper
   `tests.test_infrastructure._support.load_live_env` can load the endpoint JSON
   fallback);
1. mark tests with `@pytest.mark.live` (and `@pytest.mark.extended` if slow) so local
   `pytest -m live` runs and the CI live step discovers them when they live under
   `tests/test_infrastructure/`. For the CI login-container step, the feature test file
   must use one of the exact currently supported paths: `tests/test_slurm_live.py` or
   `tests/test_slurm_basic_live.py`;
1. skip clearly when their live environment is absent and clean up any jobs or temporary
   remote files they create;
1. never stop or clean the shared fixture itself.

### GitHub Actions Workflows

`.github/workflows/infrastructure.yml` adds a Linux job on `ubuntu-latest`:

- On pull requests touching `infrastructure/**`, `tests/**`, `src/**`, `pyproject.toml`,
  or the workflow itself, and on pushes to `main`, it runs the fixture unit tests,
  builds and starts the Slurm fixture with bounded timeouts, exports
  `PYTASK_LIVE_SLURM_*` via `$GITHUB_ENV`, and runs
  `pytest -q tests/test_infrastructure -m live`. This step intentionally runs only the
  tests under `tests/test_infrastructure/`; it does not discover live tests elsewhere in
  `tests/` and does not run environment/isolation live tests.
- On weekly schedule and `workflow_dispatch`, the same job sets
  `PYTASK_LIVE_SLURM_EXTENDED=1`, enabling the controller-restart/accounting test.
- If the checked-out branch contains feature Slurm live tests at exactly
  `tests/test_slurm_live.py` or `tests/test_slurm_basic_live.py`, a follow-up step
  copies the checkout into the fixture's `login` container, installs the branch and
  pinned pytask there, and runs `pytest -q -m live` on only those listed files inside
  the submission host with `PYTASK_LIVE_SLURM=1` and `/shared` configured. Other
  filenames are not discovered by this step. All `docker exec` commands in this step run
  as the nonprivileged `pytask` user with `HOME=/home/pytask` and a `pytask`-owned
  workspace under `/shared`. On the infrastructure branch itself that step skips because
  no feature tests are present; once this workflow is on `main`, relevant feature PRs
  using those filenames automatically exercise their live Slurm tests.
- Cleanup runs in an `if: always()` step with a bounded timeout. On failure, bounded
  fixture logs are collected and uploaded as an artifact. The job has a 30-minute
  overall timeout; no global Docker prune is performed. Slurm `cleanup` refuses to
  delete local credentials while Docker is unavailable, verifies project containers,
  volumes, and networks are gone, and verifies local credential and endpoint removal
  before reporting success; WSL `cleanup` verifies state, workspace, key, and endpoint
  removal and fails non-zero while preserving metadata if any removal fails.

The workflow runs the default unit suite separately; existing feature test suites remain
unchanged when live environment variables are absent.
