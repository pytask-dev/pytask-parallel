# pytask-parallel

[![PyPI](https://img.shields.io/pypi/v/pytask-parallel?color=blue)](https://pypi.org/project/pytask-parallel)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/pytask-parallel)](https://pypi.org/project/pytask-parallel)
[![image](https://img.shields.io/conda/vn/conda-forge/pytask-parallel.svg)](https://anaconda.org/conda-forge/pytask-parallel)
[![image](https://img.shields.io/conda/pn/conda-forge/pytask-parallel.svg)](https://anaconda.org/conda-forge/pytask-parallel)
[![PyPI - License](https://img.shields.io/pypi/l/pytask-parallel)](https://pypi.org/project/pytask-parallel)
[![image](https://img.shields.io/github/actions/workflow/status/pytask-dev/pytask-parallel/main.yml?branch=main)](https://github.com/pytask-dev/pytask-parallel/actions?query=branch%3Amain)
[![image](https://codecov.io/gh/pytask-dev/pytask-parallel/branch/main/graph/badge.svg)](https://codecov.io/gh/pytask-dev/pytask-parallel)
[![pre-commit.ci status](https://results.pre-commit.ci/badge/github/pytask-dev/pytask-parallel/main.svg)](https://results.pre-commit.ci/latest/github/pytask-dev/pytask-parallel/main)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

______________________________________________________________________

Parallelize the execution of tasks with `pytask-parallel`, a plugin for
[pytask](https://github.com/pytask-dev/pytask).

## Configuration

Configure the parallel plugin in `[tool.pytask.plugins.parallel]`:

```toml
[tool.pytask.plugins.parallel]
n_workers = "auto"
backend = "threads"
```

The legacy flat `n_workers` and `parallel_backend` keys remain available as deprecated
aliases and can be migrated with `pytask config migrate`. The dedicated CLI options
`-n`/`--n-workers` and `--parallel-backend` remain available without deprecation
warnings.

## Documentation

You find the documentation at <https://pytask-parallel.readthedocs.io> with a
[quickstart guide](https://pytask-parallel.readthedocs.io/en/latest/quickstart.html).

## Changes

Consult the
[release notes](https://pytask-parallel.readthedocs.io/en/latest/changelog.html) to find
out about what is new.
