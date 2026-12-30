"""Command line interface for environment management and diagnostics."""

# ruff: noqa: FBT001

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

import click

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.management import DEFAULT_RECENT_GRACE
from pytask_parallel.environments.management import _sanitize_value
from pytask_parallel.environments.management import clean_store
from pytask_parallel.environments.management import inspect_environment
from pytask_parallel.environments.management import list_inventory
from pytask_parallel.environments.management import load_environment_config
from pytask_parallel.environments.management import parse_duration
from pytask_parallel.environments.management import prepare_environments
from pytask_parallel.environments.management import run_doctor
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.validation import resolve_store_path

if TYPE_CHECKING:
    from pytask_parallel.environments.management import CleanReport
    from pytask_parallel.environments.management import ProjectConfig
    from pytask_parallel.environments.management import StoreInventory

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 2


def _echo(message: object = "", *, err: bool = False) -> None:
    click.echo(redact_text(str(message)), err=err)


def _redact_json_value(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return {key: _redact_json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_json_value(item) for item in value]
    return value


def _echo_json(payload: Any, *, indent: int | None = 2) -> None:  # noqa: ANN401
    text = json.dumps(
        _redact_json_value(payload),
        indent=indent,
        sort_keys=True,
    )
    click.echo(text)


def _format_bytes(value: int) -> str:
    amount = float(value)
    step = 1024
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if amount < step or unit == "TiB":
            return f"{amount:.1f} {unit}" if unit != "B" else f"{int(amount)} B"
        amount /= step
    return f"{value} B"


def _resolve_project_root(
    root: Path | None,
    path: Path | None,
) -> Path | None:
    if root is not None and path is not None:
        msg = "Use either --root/--path or a positional project path, not both."
        raise ValueError(msg)
    if path is not None:
        return path
    return root


def _emit_error(error: BaseException, *, json_output: bool) -> None:
    code = EXIT_FAILURE
    error_code = getattr(error, "code", None)
    if isinstance(error, (ValueError, TypeError)) or (
        isinstance(error, ProvisioningError)
        and error.phase in {"config", "detect", "activate"}
    ):
        code = EXIT_CONFIG
    message = redact_text(str(error))
    if json_output:
        payload = {
            "ok": False,
            "error": message,
            "code": error_code,
            "exit_code": code,
        }
        _echo_json(payload, indent=None)
    else:
        _echo(f"Error: {message}", err=True)
    raise click.exceptions.Exit(code)


def _project_options(function: Any) -> Any:  # noqa: ANN401
    function = click.option(
        "--config",
        "config_path",
        type=click.Path(path_type=Path, dir_okay=False),
        default=None,
        help="Path to pyproject.toml or another pytask TOML configuration.",
    )(function)
    function = click.option(
        "--root",
        "--path",
        "root",
        type=click.Path(path_type=Path, file_okay=False),
        default=None,
        help="Project directory to use instead of the current directory.",
    )(function)
    return click.option(
        "--store",
        "store_root",
        type=click.Path(path_type=Path, file_okay=False),
        default=None,
        help="Override or select the environment store directory.",
    )(function)


def _json_option(function: Any) -> Any:  # noqa: ANN401
    return click.option(
        "--json",
        "json_output",
        is_flag=True,
        default=False,
        help="Emit machine-readable JSON output.",
    )(function)


@click.group(
    name="env",
    help="Inspect, prepare, diagnose and clean provisioned environments.",
)
def env_group() -> None:
    """Manage provisioned environments and source snapshots."""


def _store_roots(
    project: ProjectConfig,
    *,
    store_root: Path | None,
    existing_only: bool = False,
) -> list[Path]:
    if store_root is not None:
        candidate = resolve_store_path(str(store_root), project.root)
        return [candidate]
    roots = {resolve_store_path(None, project.root)}
    for spec in project.environments.values():
        roots.add(resolve_store_path(str(spec.store), spec.root))
    ordered = sorted(roots, key=lambda path: path.as_posix())
    if existing_only:
        existing = [path for path in ordered if path.is_dir()]
        if existing:
            return existing
    return ordered


def _combined_inventory(
    inventories: list[StoreInventory],
) -> dict[str, Any]:
    if len(inventories) == 1:
        return inventories[0].to_dict()
    return {
        "root": str(inventories[0].root) if inventories else None,
        "roots": [str(inventory.root) for inventory in inventories],
        "total_bytes": sum(inventory.total_bytes for inventory in inventories),
        "total_size": sum(inventory.total_bytes for inventory in inventories),
        "environments": [
            entry.to_dict()
            for inventory in inventories
            for entry in inventory.environments
        ],
        "sources": [
            entry.to_dict() for inventory in inventories for entry in inventory.sources
        ],
        "snapshots": [
            entry.to_dict() for inventory in inventories for entry in inventory.sources
        ],
        "logs": [
            entry.to_dict() for inventory in inventories for entry in inventory.logs
        ],
        "cache": [
            entry.to_dict() for inventory in inventories for entry in inventory.cache
        ],
        "locks": [
            entry.to_dict() for inventory in inventories for entry in inventory.locks
        ],
        "leases": [
            entry.to_dict() for inventory in inventories for entry in inventory.leases
        ],
        "tmp": [
            entry.to_dict() for inventory in inventories for entry in inventory.tmp
        ],
        "lease_tombstones": [
            str(path)
            for inventory in inventories
            for path in inventory.lease_tombstones
        ],
        "lock_tombstones": [
            str(path) for inventory in inventories for path in inventory.lock_tombstones
        ],
        "stores": [inventory.to_dict() for inventory in inventories],
    }


@env_group.command("list")
@_project_options
@_json_option
@click.argument(
    "path",
    required=False,
    type=click.Path(path_type=Path, file_okay=False),
)
def list_command(
    path: Path | None,
    root: Path | None,
    config_path: Path | None,
    store_root: Path | None,
    json_output: bool,
) -> None:
    """List cached environments, source snapshots, logs and cache usage."""
    try:
        project_path = _resolve_project_root(root, path)
        project = load_environment_config(project_path, config_path=config_path)
        roots = _store_roots(
            project,
            store_root=store_root,
            existing_only=store_root is None,
        )
        inventories = [
            list_inventory(LocalDirectoryStore(store), verify_hashes=True)
            for store in roots
        ]
    except (ProvisioningError, ValueError, TypeError, OSError) as error:
        _emit_error(error, json_output=json_output)
        return
    if json_output:
        _echo_json(_combined_inventory(inventories))
        return
    for inventory in inventories:
        _echo(f"Store: {inventory.root}")
        _echo(f"Total: {_format_bytes(inventory.total_bytes)}")
        _echo(
            "Environments: "
            + (
                ", ".join(
                    f"{entry.key} [{entry.status}"
                    + (f", {entry.provider}" if entry.provider else "")
                    + (
                        f", {_format_bytes(entry.size_bytes)}"
                        if entry.size_bytes
                        else ""
                    )
                    + "]"
                    for entry in inventory.environments
                )
                or "(none)"
            )
        )
        _echo(
            "Snapshots: "
            + (
                ", ".join(
                    f"{entry.digest[:12]} [{entry.status}, "
                    f"{entry.manifest_entries or 0} files, "
                    f"{_format_bytes(entry.size_bytes)}]"
                    for entry in inventory.sources
                )
                or "(none)"
            )
        )
        _echo(
            "Logs: "
            + (
                ", ".join(
                    f"{entry.key} ({_format_bytes(entry.size_bytes)})"
                    for entry in inventory.logs
                )
                or "(none)"
            )
        )
        _echo(
            "Cache: "
            + (
                ", ".join(
                    f"{entry.name} ({_format_bytes(entry.size_bytes)})"
                    for entry in inventory.cache
                )
                or "(none)"
            )
        )
        _echo(
            f"Locks: {len(inventory.locks)}, Leases: {len(inventory.leases)}, "
            f"Temporary entries: {len(inventory.tmp)}"
        )


@env_group.command("prepare")
@_project_options
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Show the planned keys, providers, targets, stores and paths only.",
)
@_json_option
@click.argument("names", nargs=-1)
def prepare_command(  # noqa: C901, PLR0912, PLR0913, PLR0917
    names: tuple[str, ...],
    root: Path | None,
    config_path: Path | None,
    store_root: Path | None,
    dry_run: bool,
    json_output: bool,
) -> None:
    """Plan or eagerly prepare named configured environments."""
    try:
        project_path = root
        if project_path is None:
            project_path = Path.cwd()
        project = load_environment_config(project_path, config_path=config_path)
        report = prepare_environments(
            project,
            list(names) if names else None,
            store_root=store_root,
            dry_run=dry_run,
            manager=None,
        )
    except (ProvisioningError, ValueError, TypeError, OSError) as error:
        _emit_error(error, json_output=json_output)
        return
    if json_output:
        _echo_json(report.to_dict())
    else:
        if report.dry_run:
            _echo("Dry run: no commands, downloads or installations will run.")
        for entry in report.entries:
            target = (
                f"{entry.target.os}/{entry.target.arch}"
                if entry.target is not None
                else "n/a"
            )
            _echo(
                f"{entry.name}: action={entry.action} status={entry.status} "
                f"provider={entry.provider} key={entry.key} target={target}"
            )
            _echo(f"  store: {entry.store}")
            if entry.env_dir is not None:
                _echo(f"  environment: {entry.env_dir}")
            if entry.log_path is not None:
                _echo(f"  log: {entry.log_path}")
            if not entry.compatible:
                _echo("  platform: incompatible with this prepare host")
            for issue in entry.issues:
                _echo(f"  issue: {issue}")
            if entry.error:
                _echo(f"  error: {entry.error}")
            if entry.log_tail:
                _echo(f"  log tail:\n{entry.log_tail}")
    if not report.ok:
        raise click.exceptions.Exit(EXIT_FAILURE)


@env_group.command("inspect")
@_project_options
@_json_option
@click.argument("target")
def inspect_command(  # noqa: C901, PLR0912, PLR0915
    target: str,
    root: Path | None,
    config_path: Path | None,
    store_root: Path | None,
    json_output: bool,
) -> None:
    """Inspect a configured environment name, environment key, or snapshot digest."""
    try:
        project_path = root
        project = load_environment_config(project_path, config_path=config_path)
        result = inspect_environment(
            target,
            project,
            store_root=store_root,
            verify_hashes=True,
        )
    except (ProvisioningError, ValueError, TypeError, OSError) as error:
        _emit_error(error, json_output=json_output)
        return
    if json_output:
        _echo_json(result.to_dict())
        return
    _echo(f"Query: {result.query}")
    _echo(f"Kind: {result.kind}")
    if result.name:
        _echo(f"Name: {result.name}")
    if result.key:
        _echo(f"Key: {result.key}")
    if result.digest:
        _echo(f"Digest: {result.digest}")
    _echo(f"Provider: {result.provider or 'n/a'}")
    _echo(f"Status: {result.status}")
    _echo(f"Cache hit: {result.cache_hit}")
    _echo(f"Store: {result.store_root}")
    if result.selection:
        _echo(
            "Selection: "
            + json.dumps(_sanitize_value(result.selection), sort_keys=True)
        )
    if result.target:
        _echo("Target: " + json.dumps(_sanitize_value(result.target), sort_keys=True))
    if result.key_inputs:
        _echo("Key inputs:")
        _echo(
            json.dumps(
                _sanitize_value(dict(result.key_inputs)), indent=2, sort_keys=True
            )
        )
    _echo("Paths:")
    for name, value in sorted(result.paths.items()):
        _echo(f"  {name}: {value}")
    _echo("Source map:")
    if result.source_map:
        for original, mapped in sorted(result.source_map.items()):
            _echo(f"  {original} -> {mapped}")
    else:
        _echo("  (none)")
    if result.activation:
        _echo("Activation:")
        command = " ".join(result.activation.get("argv_prefix", []))
        _echo(f"  command: {command}")
        _echo(f"  working directory: {result.activation.get('working_directory')}")
        _echo(
            "  extra sys path: "
            + (", ".join(result.activation.get("extra_sys_path", [])) or "(none)")
        )
        _echo("  environment:")
        for key, value in sorted(result.activation.get("environment", {}).items()):
            _echo(f"    {key}={value}")
    if result.issues:
        _echo("Issues:")
        for issue in result.issues:
            _echo(f"  - {issue}")
    if result.log is not None:
        _echo(f"Log: {result.log.path} ({_format_bytes(result.log.size_bytes)})")
    if result.log_tail:
        _echo("Log tail:")
        for line in result.log_tail.splitlines():
            _echo(f"  {line}")


@env_group.command("doctor")
@_project_options
@click.option(
    "--no-probes",
    is_flag=True,
    default=False,
    help="Skip subprocess import probes for prepared environments.",
)
@_json_option
@click.argument(
    "path",
    required=False,
    type=click.Path(path_type=Path, file_okay=False),
)
def doctor_command(  # noqa: PLR0913, PLR0917
    path: Path | None,
    root: Path | None,
    config_path: Path | None,
    store_root: Path | None,
    json_output: bool,
    no_probes: bool,
) -> None:
    """Run configuration, store, snapshot and worker diagnostics."""
    try:
        project_path = _resolve_project_root(root, path)
        report = run_doctor(
            project_path if project_path is not None else Path.cwd(),
            config_path=config_path,
            store_root=store_root,
            probes=not no_probes,
        )
    except (ProvisioningError, ValueError, TypeError, OSError) as error:
        _emit_error(error, json_output=json_output)
        return
    if json_output:
        _echo_json(report.to_dict())
    else:
        _echo(f"Project root: {report.root}")
        for check in report.checks:
            label = {
                "ok": "OK",
                "warning": "WARN",
                "error": "ERROR",
                "skipped": "SKIP",
                "info": "INFO",
            }.get(check.status, check.status.upper())
            _echo(f"[{label}] {check.name}: {check.message}")
            for detail in check.details:
                _echo(f"       {detail}")
            if check.remediation:
                _echo(f"       hint: {check.remediation}")
        _echo(
            "Result: "
            + (
                "healthy"
                if report.healthy
                else f"{len(report.errors)} error(s), {len(report.warnings)} warning(s)"
            )
        )
    if report.config_error:
        raise click.exceptions.Exit(EXIT_CONFIG)
    if not report.healthy:
        raise click.exceptions.Exit(EXIT_FAILURE)


def _combine_clean_reports(
    reports: list[CleanReport],
    *,
    roots: list[Path],
    extra_errors: list[str],
) -> dict[str, Any]:
    errors = [
        *(error for report in reports for error in report.errors),
        *extra_errors,
    ]
    if len(reports) == 1 and not extra_errors:
        return reports[0].to_dict()
    if not reports:
        return {
            "root": None,
            "roots": [str(root) for root in roots],
            "dry_run": False,
            "ok": False,
            "freed_bytes": 0,
            "remaining_bytes": 0,
            "errors": errors,
            "removed": [],
            "skipped": [],
            "stores": [],
        }
    return {
        "root": str(reports[0].root) if reports else None,
        "roots": [str(root) for root in roots],
        "dry_run": any(report.dry_run for report in reports),
        "ok": all(report.ok for report in reports) and not extra_errors,
        "freed_bytes": sum(report.freed_bytes for report in reports),
        "remaining_bytes": sum(report.remaining_bytes for report in reports),
        "errors": errors,
        "removed": [entry.to_dict() for report in reports for entry in report.removed],
        "skipped": [entry.to_dict() for report in reports for entry in report.skipped],
        "stores": [report.to_dict() for report in reports],
    }


@env_group.command("clean")
@_project_options
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Show what would be removed without deleting anything.",
)
@click.option(
    "--older-than",
    "older_than",
    type=str,
    default=None,
    help="Only remove complete entries older than a duration (e.g. 7d, 12h).",
)
@click.option(
    "--max-size",
    "max_size",
    type=str,
    default=None,
    help="Target maximum total store size (e.g. 5G, 500M).",
)
@click.option(
    "--target-size",
    "target_size",
    type=str,
    default=None,
    help="Alias for --max-size.",
)
@click.option(
    "--all",
    "all_entries",
    is_flag=True,
    default=False,
    help="Remove all unreferenced entries outside the recent activity grace window.",
)
@click.option(
    "--envs/--no-envs",
    default=None,
    help="Enable or disable environment removal (default: enabled).",
)
@click.option(
    "--sources/--no-sources",
    default=None,
    help="Enable or disable source snapshot removal (default: enabled).",
)
@click.option(
    "--logs/--no-logs",
    default=None,
    help="Enable or disable log removal (default: enabled).",
)
@click.option(
    "--cache/--no-cache",
    default=None,
    help="Enable or disable tool cache removal (default: disabled).",
)
@click.option(
    "--tmp/--no-tmp",
    default=None,
    help="Enable or disable temporary scratch entry removal (default: enabled).",
)
@click.option(
    "--recent-grace",
    "recent_grace",
    type=str,
    default=None,
    help="Age duration below which entries are protected as recently active.",
)
@_json_option
@click.argument(
    "path",
    required=False,
    type=click.Path(path_type=Path, file_okay=False),
)
def clean_command(  # noqa: C901, PLR0912, PLR0913, PLR0917
    path: Path | None,
    root: Path | None,
    config_path: Path | None,
    store_root: Path | None,
    dry_run: bool,
    older_than: str | None,
    max_size: str | None,
    target_size: str | None,
    all_entries: bool,
    envs: bool | None,
    sources: bool | None,
    logs: bool | None,
    cache: bool | None,
    tmp: bool | None,
    recent_grace: str | None,
    json_output: bool,
) -> None:
    """Safely clean unreferenced environments, snapshots, logs and scratch files."""
    try:
        project_path = _resolve_project_root(root, path)
        include_envs = True if envs is None else bool(envs)
        include_sources = True if sources is None else bool(sources)
        include_logs = True if logs is None else bool(logs)
        include_cache = False if cache is None else bool(cache)
        include_tmp = True if tmp is None else bool(tmp)
        if store_root is not None:
            project_root = project_path
            if project_root is None:
                project_root = (
                    Path(config_path).resolve().parent
                    if config_path is not None
                    else Path.cwd()
                )
            roots = [resolve_store_path(str(store_root), project_root)]
        else:
            project = load_environment_config(project_path, config_path=config_path)
            roots = _store_roots(
                project,
                store_root=None,
                existing_only=True,
            )
        grace = (
            parse_duration(recent_grace)
            if recent_grace is not None
            else DEFAULT_RECENT_GRACE
        )
        if grace is None:
            grace = DEFAULT_RECENT_GRACE
    except (ProvisioningError, ValueError, TypeError, OSError) as error:
        _emit_error(error, json_output=json_output)
        return
    reports: list[CleanReport] = []
    store_errors: list[str] = []
    for store_path in roots:
        try:
            reports.append(
                clean_store(
                    LocalDirectoryStore(store_path),
                    older_than=older_than,
                    max_size=max_size,
                    target_size=target_size,
                    all=all_entries,
                    include_envs=include_envs,
                    include_sources=include_sources,
                    include_logs=include_logs,
                    include_cache=include_cache,
                    include_tmp=include_tmp,
                    dry_run=dry_run,
                    recent_grace=grace,
                )
            )
        except (ValueError, TypeError) as error:
            _emit_error(error, json_output=json_output)
            return
        except (ProvisioningError, OSError) as error:
            store_errors.append(f"{store_path}: {error}")
    if json_output:
        _echo_json(
            _combine_clean_reports(reports, roots=roots, extra_errors=store_errors)
        )
    else:
        for report in reports:
            if report.dry_run:
                _echo(
                    f"Dry run for store {report.root}: "
                    f"{len(report.removed)} entry(ies) would be removed, "
                    f"{_format_bytes(report.freed_bytes)} would be freed."
                )
            else:
                _echo(
                    f"Cleaned store {report.root}: removed {len(report.removed)} "
                    f"entry(ies), freed {_format_bytes(report.freed_bytes)}; "
                    f"remaining {_format_bytes(report.remaining_bytes)}."
                )
            for entry in report.removed:
                verb = "would remove" if report.dry_run else "removed"
                _echo(
                    f"  {verb} [{entry.kind}] {entry.name} "
                    f"({entry.reason}, {_format_bytes(entry.size_bytes)})"
                )
            protected = [
                entry
                for entry in report.skipped
                if entry.reason
                in {
                    "locked",
                    "leased",
                    "recently active",
                    "environment exists",
                    "active lease or preparation",
                    "active lease",
                }
            ]
            for entry in protected:
                _echo(f"  kept [{entry.kind}] {entry.name} ({entry.reason})")
            for error in report.errors:
                _echo(f"  error: {error}")
        for error in store_errors:
            _echo(f"  error: {error}")
    if any(not report.ok for report in reports) or store_errors:
        raise click.exceptions.Exit(EXIT_FAILURE)
