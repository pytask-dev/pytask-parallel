# Local Infrastructure Fixtures

Reusable, disposable Slurm fixture for `pytask-parallel` live tests. Full documentation
is in [docs/source/infrastructure.md](../docs/source/infrastructure.md).

## Slurm (Docker Compose, Linux CI or local Docker)

```console
$ python infrastructure/slurm/manage.py up
$ eval "$(python infrastructure/slurm/manage.py endpoint --env)"
$ uv run --group test pytest -q tests/test_infrastructure -m live
$ python infrastructure/slurm/manage.py status --json
$ python infrastructure/slurm/manage.py logs --tail 100
$ python infrastructure/slurm/manage.py exec --timeout 120 -- id -un
$ python infrastructure/slurm/manage.py down      # stop, keep volumes/keys
$ python infrastructure/slurm/manage.py cleanup   # remove containers/volumes/keys
```

Default endpoint: `pytask@127.0.0.1:22222`, shared path `/shared`, cluster
`pytask-test`, nodes `compute1`/`compute2` (2 CPUs each), accounting via
`slurmdbd`+MariaDB. Compose healthchecks plus `docker compose up --wait` gate startup,
followed by a bounded real-SSH readiness probe. Metadata is written to
`%TEMP%/pytask-infrastructure/endpoints/slurm.json` (Windows) or
`/tmp/pytask-infrastructure/endpoints/slurm.json` (POSIX). Override
`PYTASK_INFRA_STATE_DIR`, `PYTASK_SLURM_PROJECT`, and `PYTASK_SLURM_SSH_PORT` for
isolated parallel fixtures.

`exec` runs commands in the login container as the nonprivileged `pytask` user with
`HOME=/home/pytask`. Cleanup uses `docker compose down -v --remove-orphans`, verifies
that project containers, volumes, and networks are gone, and never runs a global Docker
prune.

## Optional Windows/WSL2 recipe

No custom WSL fixture code is included. Windows developers can run the same Linux
fixture from a WSL2 Ubuntu checkout with Docker Desktop WSL integration; keep the
checkout and state on the Linux filesystem (not `/mnt/c`), use loopback-only ports, and
run `cleanup` when finished. See
[the full guide](../docs/source/infrastructure.md#optional-windowswsl2-developer-recipe)
for the short recipe and security warnings.

## Tests

```console
$ uv run --group test pytest -q tests/test_infrastructure -m "not live"
$ uv run --group test pytest -q tests/test_infrastructure       # live tests skip if not enabled
```

Live tests require `PYTASK_LIVE_SLURM=1` and its `PYTASK_LIVE_SLURM_*` variables from
the endpoint JSON. The fixture commits no secrets and uses no public listeners; cleanup
is project-scoped. See [the full guide](../docs/source/infrastructure.md) for commands,
env vars, CI workflows, timeouts, and limitations.
