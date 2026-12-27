"""Extend the build command."""

from __future__ import annotations

from typing import Any

import click
from pytask import EnumChoice
from pytask import hookimpl
from pytask import is_experimental_execution

from pytask_parallel.backends import ParallelBackend


class _BackendChoice(EnumChoice):
    """Keep legacy choices but allow plugin names on the experimental path."""

    def convert(
        self, value: object, param: click.Parameter | None, ctx: click.Context | None
    ) -> Any:  # noqa: ANN401
        if ctx is not None and is_experimental_execution(ctx.params):
            return value.value if isinstance(value, ParallelBackend) else value
        return super().convert(value, param, ctx)


@hookimpl
def pytask_extend_command_line_interface(cli: click.Group) -> None:
    """Extend the command line interface."""
    additional_parameters = [
        click.Option(
            ["-n", "--n-workers"],
            help=(
                "Max. number of pytask_parallel tasks. Integer >= 1 or 'auto' which is "
                "os.cpu_count() - 1."
            ),
            metavar="[INTEGER|auto]",
            type=click.STRING,
            default=None,
        ),
        click.Option(
            ["--parallel-backend"],
            type=_BackendChoice(ParallelBackend),
            help="Backend for the parallelization.",
            default=None,
        ),
    ]
    cli.commands["build"].params.extend(additional_parameters)
