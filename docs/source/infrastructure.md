(local-infrastructure-fixtures)=

# Local Infrastructure Fixtures

`pytask-parallel` ships a reusable local Slurm fixture for live integration tests. It is
opt-in, isolated, and never required by the default test suite. Without the
`PYTASK_LIVE_SLURM*` environment variables, live tests are collected and skipped with an
explicit reason so `just test` stays unchanged.

The fixture is intentionally deterministic and disposable:

- No secrets, private keys, or fixture state live in the repository.
- The SSH listener binds to `127.0.0.1` on a high, overridable port only.
- Docker resources use an isolated Compose project name, volumes, and network.
- Cleanup removes fixture containers, networks, volumes, credentials, and endpoint
  metadata.
- Every readiness wait and subprocess is bounded by a timeout; there are no infinite
  sleeps.

| Fixture              | Entry point                      | Default endpoint         | Primary use                                                |
| -------------------- | -------------------------------- | ------------------------ | ---------------------------------------------------------- |
| Docker Slurm cluster | `infrastructure/slurm/manage.py` | `pytask@127.0.0.1:22222` | `sbatch`, `squeue`, `sacct`, arrays, `scancel`, accounting |

## Prerequisites

The Slurm fixture requires:

- Docker Desktop/Engine with Linux containers and Docker Compose v2+.
- An OpenSSH client (`ssh`, `ssh-keygen`) on the host.
- Python 3.11+ (standard library only) to run `manage.py`.
- Usually 2-4 GiB of free RAM and about 1 GiB of disk for the Ubuntu-based image and
  fixture volumes. The fixture uses `ubuntu:24.04` plus apt packages (Slurm 23.11,
  MariaDB, OpenSSH) rather than large vendor images.
- Network access to Docker Hub, Ubuntu apt repositories, and GitHub releases for the
  first image build. The image installs a pinned `uv` release tarball and verifies its
  embedded SHA-256 digest; no unpinned installer script is used. Subsequent `up` calls
  reuse the cached image.

Windows-native runs are supported through Docker Desktop Linux containers, Python 3.11+,
and the Windows OpenSSH client; generated keys are restricted with `icacls`.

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
`slurm`, `mysql`). Helper commands that enter the login container (`manage.py exec` and
the feature-test workflow step) run as the nonprivileged `pytask` user with
`HOME=/home/pytask` and a `pytask`-owned workspace under `/shared`.

Compose healthchecks gate startup: MariaDB answers `mariadb-admin`, `slurmdbd` listens
on its port, `slurmctld` answers `scontrol ping`, `login` has `sshd` running and reaches
the controller, and each compute node reports a usable state through `scontrol`.

The fixture disables cgroup enforcement (`cgroup.conf` points `cgroup/v1` at a fake
`/tmp/cgroup` mountpoint and `JobAcctGatherType=jobacct_gather/none`) so it runs without
privileged containers or writable host cgroups. Slurm still schedules CPUs and memory
from `slurm.conf`, and accounting states, users, accounts, arrays, and job IDs are
recorded in MariaDB. The image also includes Python 3.12 with user-usable virtual
environments and a checksum-verified pinned `uv` binary on `PATH`.

### Lifecycle Commands

Run from the repository root (replace `python` with `uv run --no-project python` if your
environment only exposes `uv`):

```console
$ python infrastructure/slurm/manage.py up
$ python infrastructure/slurm/manage.py status --json
$ python infrastructure/slurm/manage.py endpoint --json
$ python infrastructure/slurm/manage.py logs --tail 100
$ python infrastructure/slurm/manage.py restart-controller --timeout 120
$ python infrastructure/slurm/manage.py exec --timeout 120 -- id -un
$ python infrastructure/slurm/manage.py down
$ python infrastructure/slurm/manage.py cleanup
```

- `up` generates runtime-only Ed25519 host/client keys under the state root, builds the
  image (bounded by `--build-timeout`, default 900s), starts Compose with
  `up -d --wait --wait-timeout <timeout> --remove-orphans`, and then runs a bounded
  semantic SSH probe (--timeout default 300s) verifying key authentication,
  `scontrol ping`, healthy compute nodes, and `sacctmgr` accounting reachability. It
  writes endpoint metadata and includes recent container logs on failure.
- `status` / `health` checks that all six Compose services are running and runs the
  bounded SSH/Slurm probe (`--timeout 20`); it exits non-zero when unhealthy.
- `endpoint` prints the endpoint JSON, POSIX `export` lines with `--env`, or `KEY=VALUE`
  lines for `$GITHUB_ENV` with `--github-env`.
- `logs` prints bounded container logs.
- `restart-controller` restarts `slurmctld` and waits for the cluster to recover; used
  by extended accounting tests.
- `exec` runs a command in `login` with
  `docker compose exec --user pytask --env HOME=/home/pytask`, inheriting stdio for
  pipelines and bounded by `--timeout`.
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

The fixture-only MariaDB password in `slurmdbd.conf` is not a secret and is never
reachable from the host because no database port is published. SSH host and client keys
are generated per state root at runtime and are never committed. The login container
receives read-only bind mounts for only the host key pair and `authorized_keys`; the
client private key and `known_hosts` remain on the host and are never mounted into the
container. The state directory is created with restrictive permissions where the
platform supports it; private key files are `0600` on POSIX and restricted to the
current user via `icacls` on Windows, with permission failures treated as fatal. On
Windows, ACL hardening clears prior explicit grants, sets an owner-only grant, and
verifies the resulting ACL before continuing.

### Slurm Overrides and Parallel Fixtures

| Variable                 | Default                          | Purpose                         |
| ------------------------ | -------------------------------- | ------------------------------- |
| `PYTASK_INFRA_STATE_DIR` | OS temp `/pytask-infrastructure` | Keys and endpoint metadata root |
| `PYTASK_SLURM_PROJECT`   | `pytask-infra-slurm`             | Isolated Compose project        |
| `PYTASK_SLURM_SSH_PORT`  | `22222`                          | Host loopback SSH port          |

To run a second fixture without disturbing an active one, set all three (including a
free port) for both `up` and `cleanup`. The image tag is shared and only reused;
containers, volumes, networks, keys, and endpoints are project-scoped.

## Optional Windows/WSL2 Developer Recipe

Windows developers who prefer a Linux shell can run the same Docker Compose fixture from
WSL2 instead of relying on Windows-native tools. This is a documentation-only recipe; no
WSL-specific server, controller, or setup code is included or maintained.

1. Use WSL2 with an Ubuntu 22.04+ distro and enable Docker Desktop WSL integration for
   that distro.
1. Clone the repository inside the Linux home directory (for example
   `~/pytask-parallel`), not under `/mnt/c`.
1. Install the OpenSSH client and Python 3.11+ inside the distro
   (`sudo apt-get install openssh-client python3`), then optionally install `uv`.
1. Run the normal lifecycle commands from the Linux checkout:
   `python3 infrastructure/slurm/manage.py up`, export the endpoint, and run pytest.
   `docker` and `docker compose` come from Docker Desktop's WSL integration.

Security notes for this recipe:

- Keep the checkout and fixture state on the Linux filesystem. `/mnt/c` does not honor
  POSIX `0600`/`0700` permissions reliably, so generated keys under the state root could
  be overly exposed. The WSL state root is distro-local and is not shared with Windows.
- Keep the published SSH port on loopback (`127.0.0.1`); never change Compose to publish
  on `0.0.0.0` or expose the fixture to the LAN.
- Do not disable host-key checking or weaken `sshd_config`. The fixture does not start
  the system `sshd`, install system packages, or require `sudo` inside WSL.
- Do not mount the Docker socket into containers, add privileged containers, or move
  keys into the repository.
- Always run `python3 infrastructure/slurm/manage.py cleanup` when finished so project
  containers, volumes, networks, keys, and endpoint metadata are verified removed.

## Tests and CI

### Infrastructure Tests

`tests/test_infrastructure/` contains:

- fixture-free unit tests for endpoint env loading/formatting, known-hosts entries, SSH
  option hardening, `sinfo` health parsing, bounded polling/timeouts, Compose
  loopback-only safety invariants, Dockerfile inline uv pinning, SSH hardening,
  nonprivileged `exec` command construction, and fail-closed cleanup/permission
  behavior;
- live Slurm smoke tests (marked `live`) covering SSH identity, node health,
  `sbatch`/`squeue`/`sacct`, shared `/shared` visibility, job user/account/env, arrays,
  `scancel`, and accounting queries;
- an extended Slurm test (marked `extended`) that restarts `slurmctld`, confirms the job
  leaves the controller queue and its accounting record remains queryable through
  `sacct` with the original user, partition, and compute node.

Default run (fixtures not required; live tests skip):

```console
$ uv run --group test pytest -q tests/test_infrastructure
```

Live run against an already-started fixture:

```console
$ eval "$(python infrastructure/slurm/manage.py endpoint --env)"
$ uv run --group test pytest -q tests/test_infrastructure -m live
$ PYTASK_LIVE_SLURM_EXTENDED=1 uv run --group test pytest -q tests -m "live and extended"
```

Feature-specific live tests in owning PRs should:

1. gate execution on a `PYTASK_LIVE_SLURM` environment variable (the helper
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

`.github/workflows/infrastructure.yml` defines a Linux-only job on `ubuntu-latest`:

- Pull requests and pushes to `main` trigger it for fixture-related paths:
  `infrastructure/**`, `tests/test_infrastructure/**`, the supported feature Slurm live
  test files, the Apptainer fixture/live test paths
  (`tests/test_environment/test_image_live.py`, `tests/fixtures/apptainer/**`),
  `src/pytask_parallel/environments/**`, `src/pytask_parallel/workers/**`,
  `src/pytask_parallel/executors/slurm/**`, the workflow itself, and `pyproject.toml`.
  These are workflow-level path filters shared by both jobs, so an environment, image
  live-test or Apptainer-fixture change also starts the Slurm fixture job (which then
  runs its feature live tests when present). General unrelated `src/**` or `tests/**`
  changes do not start a Docker cluster.
- Weekly schedule and `workflow_dispatch` remain comprehensive and set
  `PYTASK_LIVE_SLURM_EXTENDED=1`, enabling the controller-restart/accounting test.
  `workflow_dispatch` accepts an optional whitespace-separated `integration_refs` input;
  each job fetches and merges those refs before testing and fails if a requested
  integration checkout lacks the Slurm or Apptainer feature tests. This lets a combined
  checkout exercise both feature live suites in CI before feature branches merge.
- The job runs the fixture-free unit tests, builds and starts the Slurm fixture with
  bounded timeouts (`manage.py up`), exports `PYTASK_LIVE_SLURM_*` via `$GITHUB_ENV`,
  and runs `pytest -q tests/test_infrastructure -m live` and the extended test when
  scheduled.
- If the checked-out branch contains feature Slurm live tests at exactly
  `tests/test_slurm_live.py` or `tests/test_slurm_basic_live.py`, a follow-up step
  copies the checkout into the fixture's `login` container, installs the branch and
  pinned pytask there, and runs `pytest -q -m live` on only those listed files inside
  the submission host with `PYTASK_LIVE_SLURM=1` and `/shared` configured. Other
  filenames are not discovered by this step. Commands enter the container only through
  `manage.py exec`, which runs as the nonprivileged `pytask` user with
  `HOME=/home/pytask`. On the infrastructure branch itself a normal push/PR run skips
  because no feature tests are present; once this workflow is on `main`, relevant
  feature PRs using those filenames automatically exercise their live Slurm tests. For a
  pre-merge combined run, dispatch the workflow with `integration_refs` containing the
  feature branch refs.
- Cleanup runs in an `if: always()` step with a bounded timeout and verifies project
  containers, volumes, and networks are gone before deleting local credentials and
  endpoint metadata. On failure, bounded fixture logs are collected and uploaded as an
  artifact. The job has a 30-minute overall timeout; no global Docker prune is
  performed.

The workflow also defines a separate `apptainer-live` job on `ubuntu-24.04`. It installs
a pinned Apptainer release with `eWaterCycle/setup-apptainer` (pinned by commit), builds
a small Python test image containing `pytask` and `pytask-parallel` from a wheel built
with `uv build`, converts it to a local SIF archive, and runs
`tests/test_environment/test_image_live.py` with `PYTASK_LIVE_APPTAINER=1`. The job
skips cleanly on branches without the Apptainer live test file (unless explicit
`integration_refs` were requested); its trigger paths are the environment/image-live/
fixture paths listed above (shared with the workflow-level filter). It stays separate
from the Slurm Compose fixture because Apptainer requires user namespaces in the runner
rather than a container-in-container setup.

The workflow runs the default unit suite separately; existing feature test suites remain
unchanged when live environment variables are absent.
