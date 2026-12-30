# Local Infrastructure Fixtures

Reusable, disposable fixtures for `pytask-parallel` live tests. Full documentation is in
[docs/source/infrastructure.md](../docs/source/infrastructure.md).

## Slurm (Docker Compose, Linux CI or local Docker)

```console
$ python infrastructure/slurm/manage.py up
$ eval "$(python infrastructure/slurm/manage.py endpoint --env)"
$ uv run --group test pytest -q tests -m live
$ python infrastructure/slurm/manage.py status --json
$ python infrastructure/slurm/manage.py logs --tail 100
$ python infrastructure/slurm/manage.py down      # stop, keep volumes/keys
$ python infrastructure/slurm/manage.py cleanup   # remove containers/volumes/keys
```

Default endpoint: `pytask@127.0.0.1:22222`, shared path `/shared`, cluster
`pytask-test`, nodes `compute1`/`compute2` (2 CPUs each), accounting via
`slurmdbd`+MariaDB. Metadata is written to
`%TEMP%/pytask-infrastructure/endpoints/slurm.json` (Windows) or
`/tmp/pytask-infrastructure/endpoints/slurm.json` (POSIX). Override
`PYTASK_INFRA_STATE_DIR`, `PYTASK_SLURM_PROJECT`, and `PYTASK_SLURM_SSH_PORT` for
isolated parallel fixtures.

## WSL2 SSH (Windows + WSL2 Ubuntu)

```powershell
python infrastructure\wsl_ssh\manage.py up
python infrastructure\wsl_ssh\manage.py health --json
python infrastructure\wsl_ssh\manage.py endpoint --json
python infrastructure\wsl_ssh\manage.py down
python infrastructure\wsl_ssh\manage.py cleanup
```

Default endpoint: `<user>@127.0.0.1:22223`, where `<user>` is the WSL Linux user queried
with `id -un` (overridable via `PYTASK_WSL_USER`; distro overridable via
`PYTASK_WSL_DISTRO`), Linux workspace `/home/<user>/pytask-infra-workspaces/default`,
user-local Python 3.12/`uv`/`pixi`, dedicated keys with pinned host key, no `sudo` or
system `sshd`. `PYTASK_WSL_USER` sets the SSH login alias; commands still run as the
actual WSL Linux user. `uv` and `pixi` are pinned and SHA-256-verified GitHub release
artifacts when installed; existing user-local tools and the verified artifact cache are
reused offline. Metadata is written to `<state_root>/endpoints/ssh.json`. Use
`endpoint --env` (POSIX) or load the JSON `env` map into PowerShell environment
variables.

## Tests

```console
$ uv run --group test pytest -q tests/test_infrastructure -m "not live"
$ uv run --group test pytest -q tests/test_infrastructure       # live tests skip if not enabled
```

Live tests require `PYTASK_LIVE_SLURM=1` / `PYTASK_LIVE_SSH=1` and their `*_HOST`,
`*_PORT`, `*_USER`, `*_KEY`, `*_KNOWN_HOSTS`, etc. variables from the endpoint JSON.
Neither fixture commits secrets or uses public listeners; cleanup is project-scoped and
never runs global Docker prune. See [the full guide](../docs/source/infrastructure.md)
for commands, env vars, CI workflows, timeouts, and limitations.
