"""Expose Slurm record inspection, cancellation and reconciliation commands."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import click
from pytask import hookimpl

_DEFAULT_WORK_DIR = ".pytask/slurm"


def _admin():  # noqa: ANN202
    from pytask_parallel import slurm_admin  # noqa: PLC0415

    return slurm_admin


def _emit(payload: dict[str, Any], *, as_json: bool, lines: list[str]) -> None:
    if as_json:
        click.echo(json.dumps(payload, indent=2, sort_keys=True, default=str))
    else:
        for line in lines:
            click.echo(line)


def _job_line(item: dict[str, Any]) -> str:
    identity = item.get("job_id")
    if item.get("array_task_id") is not None:
        identity = f"{identity}_{item['array_task_id']}"
    if identity is None:
        identity = item.get("name")
    age = item.get("age")
    age_text = f"{age:.1f}s" if isinstance(age, (int, float)) else "unknown"
    state = item.get("controller_state") or item.get("state")
    return (
        f"{item.get('classification')}: {item.get('kind')} "
        f"{identity} ({item.get('task')}) state={state} age={age_text} "
        f"dir={item.get('directory')}"
    )


def _matches(item: dict[str, Any], selector: str) -> bool:
    values = {
        str(item.get("name")),
        str(item.get("task")),
        str(item.get("directory")),
        str(item.get("job_id")) if item.get("job_id") is not None else "",
    }
    if item.get("array_task_id") is not None and item.get("job_id") is not None:
        values.add(f"{item['job_id']}_{item['array_task_id']}")
    normalized = selector.casefold().replace(" ", "_")
    return selector in values or normalized == str(
        item.get("name") or ""
    ).casefold().replace(" ", "_")


@click.group("slurm")
def slurm_group() -> None:
    """Inspect, reconcile and cancel recorded Slurm jobs."""


@slurm_group.command("jobs")
@click.option(
    "--work-dir",
    default=_DEFAULT_WORK_DIR,
    show_default=True,
    type=click.Path(path_type=Path),
    help="Slurm work directory containing job records.",
)
@click.option(
    "--accounting", is_flag=True, help="Use Slurm accounting for missing rows."
)
@click.option("--json", "as_json", is_flag=True, help="Emit structured JSON.")
def jobs_command(*, work_dir: Path, accounting: bool, as_json: bool) -> None:
    """List recorded Slurm jobs and their classifications."""
    report = _admin().inspect_jobs(work_dir, accounting=accounting)
    lines = [_job_line(item) for item in report["jobs"]]
    if not lines:
        lines = [f"No Slurm job records in {work_dir}"]
    _emit(report, as_json=as_json, lines=lines)


@slurm_group.command("inspect")
@click.argument("selector", required=False)
@click.option(
    "--work-dir",
    default=_DEFAULT_WORK_DIR,
    show_default=True,
    type=click.Path(path_type=Path),
    help="Slurm work directory containing job records.",
)
@click.option(
    "--accounting", is_flag=True, help="Use Slurm accounting for missing rows."
)
@click.option("--json", "as_json", is_flag=True, help="Emit structured JSON.")
def inspect_command(
    selector: str | None,
    *,
    work_dir: Path,
    accounting: bool,
    as_json: bool,
) -> None:
    """Show details for recorded jobs, optionally filtered by a selector."""
    report = _admin().inspect_jobs(work_dir, accounting=accounting)
    selected = report
    if selector is not None:
        matched = [item for item in report["jobs"] if _matches(item, selector)]
        if not matched:
            click.echo(f"No Slurm record matches {selector!r}.", err=True)
            raise SystemExit(1)
        selected = {**report, "jobs": matched}
    lines = []
    for item in selected["jobs"]:
        lines.append(_job_line(item))
        lines.extend(
            f"  diagnostic: {diagnostic}" for diagnostic in item.get("diagnostics", [])
        )
    if not lines:
        lines = [f"No Slurm job records in {work_dir}"]
    _emit(selected, as_json=as_json, lines=lines)


@slurm_group.command("cancel")
@click.argument("selectors", nargs=-1)
@click.option(
    "--work-dir",
    default=_DEFAULT_WORK_DIR,
    show_default=True,
    type=click.Path(path_type=Path),
    help="Slurm work directory containing job records.",
)
@click.option("--all", "all_jobs", is_flag=True, help="Cancel all matching records.")
@click.option(
    "--dry-run", is_flag=True, help="Verify and print actions without cancelling."
)
@click.option(
    "-y", "--yes", is_flag=True, help="Cancel without prompting for confirmation."
)
@click.option(
    "--accounting", is_flag=True, help="Use Slurm accounting for missing rows."
)
@click.option("--json", "as_json", is_flag=True, help="Emit structured JSON.")
def cancel_command(  # noqa: PLR0913
    selectors: tuple[str, ...],
    *,
    work_dir: Path,
    all_jobs: bool,
    dry_run: bool,
    yes: bool,
    accounting: bool,
    as_json: bool,
) -> None:
    """Cancel recorded Slurm jobs after verifying their names and IDs."""
    if not selectors and not all_jobs:
        msg = "Provide at least one selector or --all."
        raise click.UsageError(msg)
    confirmed = yes
    if not dry_run and not yes:
        click.confirm("Cancel matching Slurm jobs?", abort=True)
        confirmed = True
    payload = _admin().cancel_jobs(
        work_dir,
        list(selectors),
        all_jobs=all_jobs,
        dry_run=dry_run,
        yes=confirmed,
        accounting=accounting,
    )
    lines = []
    for item in payload["results"]:
        target = item.get("token") or item.get("selector") or item.get("name")
        lines.append(
            f"{item.get('status')}: {item.get('action', 'select')} {target} "
            f"{item.get('message', '')}".rstrip()
        )
    if not lines:
        lines = ["No matching Slurm records."]
    _emit(payload, as_json=as_json, lines=lines)


@slurm_group.command("reconcile")
@click.option(
    "--work-dir",
    default=_DEFAULT_WORK_DIR,
    show_default=True,
    type=click.Path(path_type=Path),
    help="Slurm work directory containing job records.",
)
@click.option(
    "--action",
    type=click.Choice(["report", "clean", "archive"], case_sensitive=False),
    default="report",
    show_default=True,
    help="Report classifications or apply safe cleanup/archival.",
)
@click.option(
    "--accounting", is_flag=True, help="Use Slurm accounting for missing rows."
)
@click.option("--json", "as_json", is_flag=True, help="Emit structured JSON.")
def reconcile_command(
    *,
    work_dir: Path,
    action: str,
    accounting: bool,
    as_json: bool,
) -> None:
    """Classify previous records and optionally clean or archive safe ones."""
    payload = _admin().reconcile_jobs(
        work_dir, accounting=accounting, action=action.lower()
    )
    lines = []
    for item in payload["jobs"]:
        applied = item.get("applied", "none")
        lines.append(f"{_job_line(item)} applied={applied}")
        lines.extend(
            f"  diagnostic: {diagnostic}" for diagnostic in item.get("diagnostics", [])
        )
    if not lines:
        lines = [f"No Slurm job records in {work_dir}"]
    _emit(payload, as_json=as_json, lines=lines)


@hookimpl
def pytask_extend_command_line_interface(cli: click.Group) -> None:
    """Register the Slurm command group without changing build options."""
    if "slurm" not in cli.commands:
        cli.add_command(slurm_group)
