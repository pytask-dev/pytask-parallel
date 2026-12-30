#!/usr/bin/env python3
"""Lifecycle manager for the isolated Docker Slurm fixture."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import sys
import time
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from infrastructure.fixture_common import FatalFixtureError
from infrastructure.fixture_common import FixtureError
from infrastructure.fixture_common import atomic_write_text
from infrastructure.fixture_common import ensure_private_dir
from infrastructure.fixture_common import format_env_exports
from infrastructure.fixture_common import known_hosts_entry
from infrastructure.fixture_common import node_health_problems
from infrastructure.fixture_common import parse_positive_float
from infrastructure.fixture_common import parse_sinfo_node_states
from infrastructure.fixture_common import poll_until
from infrastructure.fixture_common import read_endpoint
from infrastructure.fixture_common import remove_path_verified
from infrastructure.fixture_common import restrict_private_path
from infrastructure.fixture_common import run_command
from infrastructure.fixture_common import run_ssh
from infrastructure.fixture_common import state_root

if TYPE_CHECKING:
    from collections.abc import Mapping

HERE = Path(__file__).resolve().parent
COMPOSE_FILE = HERE / "compose.yml"
DEFAULT_PORT = 22222
DEFAULT_PROJECT = "pytask-infra-slurm"
CLUSTER_NAME = "pytask-test"
PARTITION = "debug"
SHARED_PATH = "/shared"
EXPECTED_NODES = ("compute1", "compute2")
EXPECTED_SERVICES = ("db", "slurmdbd", "slurmctld", "login", "compute1", "compute2")
LOGIN_USER = "pytask"


def _project() -> str:
    return os.environ.get("PYTASK_SLURM_PROJECT", DEFAULT_PROJECT)


def _port() -> int:
    raw = os.environ.get("PYTASK_SLURM_SSH_PORT", str(DEFAULT_PORT))
    try:
        port = int(raw)
    except ValueError as exc:
        msg = f"Invalid PYTASK_SLURM_SSH_PORT={raw!r}: expected an integer."
        raise FixtureError(msg) from exc
    if not 1024 <= port <= 65535:
        msg = f"Invalid PYTASK_SLURM_SSH_PORT={port}: expected 1024..65535."
        raise FixtureError(msg)
    return port


def _slurm_state_dir() -> Path:
    return ensure_private_dir(state_root() / "slurm")


def _ssh_state_dir() -> Path:
    return ensure_private_dir(_slurm_state_dir() / "ssh")


def _endpoint_file() -> Path:
    return ensure_private_dir(state_root() / "endpoints") / "slurm.json"


def _docker() -> str:
    docker = shutil.which("docker")
    if docker is None:
        msg = "docker executable not found on PATH; install Docker Desktop/Engine."
        raise FixtureError(msg)
    return docker


def _check_docker() -> None:
    result = run_command(
        [_docker(), "info", "--format", "{{.ServerVersion}} {{.OSType}}"],
        timeout=20,
    )
    if result.returncode != 0:
        msg = (
            "Docker daemon is not reachable. Start Docker Desktop/Engine and retry.\n"
            f"stderr: {result.stderr.strip()}"
        )
        raise FixtureError(msg)


def _compose_env(port: int) -> dict[str, str]:
    ssh_dir = _ssh_state_dir()
    return {
        "PYTASK_SLURM_HOST_KEY": (ssh_dir / "ssh_host_ed25519_key")
        .resolve()
        .as_posix(),
        "PYTASK_SLURM_HOST_PUB": (ssh_dir / "ssh_host_ed25519_key.pub")
        .resolve()
        .as_posix(),
        "PYTASK_SLURM_AUTHORIZED_KEYS": (ssh_dir / "authorized_keys")
        .resolve()
        .as_posix(),
        "PYTASK_SLURM_SSH_PORT": str(port),
    }


def _compose(
    args: list[str],
    *,
    port: int,
    timeout: float,
) -> Any:
    command = [
        _docker(),
        "compose",
        "-p",
        _project(),
        "-f",
        str(COMPOSE_FILE),
        *args,
    ]
    return run_command(command, timeout=timeout, env=_compose_env(port))


def _format_failure(prefix: str, result: Any) -> str:
    stdout = result.stdout[-4000:] if result.stdout else ""
    stderr = result.stderr[-4000:] if result.stderr else ""
    return f"{prefix}\nstdout:\n{stdout}\nstderr:\n{stderr}"


def _tail(text: str, limit: int = 4000) -> str:
    return text[-limit:] if len(text) > limit else text


def _check_port_available(port: int) -> None:
    for family, host in ((socket.AF_INET, "127.0.0.1"),):
        with socket.socket(family, socket.SOCK_STREAM) as sock:
            try:
                sock.bind((host, port))
            except OSError as exc:
                msg = (
                    f"127.0.0.1:{port} is already in use ({exc}). Set "
                    "PYTASK_SLURM_SSH_PORT to a free high port and retry."
                )
                raise FixtureError(msg) from exc


def _ensure_ssh_credentials(port: int) -> dict[str, str]:
    ssh_dir = _ssh_state_dir()
    host_key = ssh_dir / "ssh_host_ed25519_key"
    host_pub = ssh_dir / "ssh_host_ed25519_key.pub"
    client_key = ssh_dir / "id_ed25519"
    client_pub = ssh_dir / "id_ed25519.pub"
    ssh_keygen = shutil.which("ssh-keygen")
    if ssh_keygen is None:
        msg = "ssh-keygen not found on PATH; install OpenSSH client tools."
        raise FixtureError(msg)

    for private_key, public_key, comment in (
        (host_key, host_pub, "pytask-slurm-fixture-host"),
        (client_key, client_pub, "pytask-slurm-fixture-client"),
    ):
        if private_key.is_file() and public_key.is_file():
            continue
        private_key.unlink(missing_ok=True)
        public_key.unlink(missing_ok=True)
        result = run_command(
            [
                ssh_keygen,
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                comment,
                "-f",
                str(private_key),
            ],
            timeout=20,
        )
        if result.returncode != 0:
            msg = _format_failure(
                f"Failed to generate SSH key pair {private_key}", result
            )
            raise FixtureError(msg)
        try:
            private_key.chmod(0o600)
            public_key.chmod(0o644)
        except OSError:
            pass
    restrict_private_path(ssh_dir, directory=True)
    restrict_private_path(host_key)
    restrict_private_path(client_key)

    host_pub_text = host_pub.read_text(encoding="utf-8").strip()
    client_pub_text = client_pub.read_text(encoding="utf-8").strip()
    atomic_write_text(
        ssh_dir / "authorized_keys",
        f"{client_pub_text}\n",
        mode=0o600,
    )
    atomic_write_text(
        ssh_dir / "known_hosts",
        known_hosts_entry("127.0.0.1", port, host_pub_text),
        mode=0o644,
    )
    fingerprint_result = run_command([ssh_keygen, "-lf", str(host_pub)], timeout=15)
    if fingerprint_result.returncode != 0 or not fingerprint_result.stdout.strip():
        msg = _format_failure(
            "Failed to compute host key fingerprint", fingerprint_result
        )
        raise FixtureError(msg)
    parts = fingerprint_result.stdout.strip().split()
    fingerprint = parts[1] if len(parts) > 1 else fingerprint_result.stdout.strip()
    return {
        "host_key": str(host_key),
        "host_pub": str(host_pub),
        "client_key": str(client_key),
        "client_pub": str(client_pub),
        "known_hosts": str(ssh_dir / "known_hosts"),
        "authorized_keys": str(ssh_dir / "authorized_keys"),
        "fingerprint": fingerprint,
    }


def _parse_compose_ps(output: str) -> list[dict[str, Any]]:
    text = output.strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text)
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []
    entries = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            item = json.loads(line)
            if isinstance(item, dict):
                entries.append(item)
    return entries


def _compose_ps() -> list[dict[str, Any]]:
    result = _compose(["ps", "--all", "--format", "json"], port=_port(), timeout=30)
    if result.returncode != 0:
        msg = _format_failure("docker compose ps failed", result)
        raise FixtureError(msg)
    return _parse_compose_ps(result.stdout)


def _container_problems(
    entries: list[dict[str, Any]], *, allow_starting: bool = False
) -> list[str]:
    problems: list[str] = []
    by_service = {
        str(entry.get("Service", entry.get("Name", ""))): entry for entry in entries
    }
    for service in EXPECTED_SERVICES:
        entry = by_service.get(service)
        if entry is None:
            problems.append(f"service {service} is missing")
            continue
        state = str(entry.get("State", "")).lower()
        if state != "running":
            exit_code = entry.get("ExitCode", "?")
            problems.append(
                f"service {service} is {state or 'unknown'} (exit {exit_code})"
            )
            continue
        health = str(entry.get("Health", "")).lower()
        if health and health not in {"healthy", "starting"}:
            problems.append(f"service {service} health is {health}")
        elif health == "starting" and not allow_starting:
            problems.append(f"service {service} is still starting")
    return problems


def _ssh_probe(port: int, *, timeout: float = 15.0) -> tuple[bool, str, dict[str, str]]:
    ssh_dir = _ssh_state_dir()
    client_key = ssh_dir / "id_ed25519"
    known_hosts = ssh_dir / "known_hosts"
    remote = (
        "set -e; "
        "scontrol ping; "
        "sinfo -h -N -o '%n %t'; "
        f"sacctmgr -n -P show cluster format=Cluster | grep -qx '{CLUSTER_NAME}'"
    )
    result = run_ssh(
        host="127.0.0.1",
        port=port,
        user=LOGIN_USER,
        identity_file=client_key,
        known_hosts_file=known_hosts,
        remote_command=remote,
        timeout=timeout,
        check=False,
    )
    combined = (result.stdout or "") + (result.stderr or "")
    if result.returncode != 0:
        return False, combined.strip(), {}
    if "is UP" not in result.stdout:
        return False, f"slurmctld ping did not report UP: {combined.strip()}", {}
    lines = [
        line
        for line in result.stdout.splitlines()
        if not line.lower().startswith("slurmctld") and "is up" not in line.lower()
    ]
    states = parse_sinfo_node_states("\n".join(lines))
    problems = node_health_problems(states, EXPECTED_NODES)
    if problems:
        return False, "; ".join(problems) + f" (sinfo={states})", states
    return True, combined.strip(), states


def _endpoint_document(credentials: Mapping[str, str], port: int) -> dict[str, Any]:
    ssh_dir = _ssh_state_dir()
    endpoint_path = _endpoint_file()
    env = {
        "PYTASK_LIVE_SLURM": "1",
        "PYTASK_LIVE_SLURM_HOST": "127.0.0.1",
        "PYTASK_LIVE_SLURM_PORT": str(port),
        "PYTASK_LIVE_SLURM_USER": LOGIN_USER,
        "PYTASK_LIVE_SLURM_KEY": Path(credentials["client_key"]).as_posix(),
        "PYTASK_LIVE_SLURM_IDENTITY_FILE": Path(credentials["client_key"]).as_posix(),
        "PYTASK_LIVE_SLURM_KNOWN_HOSTS": Path(credentials["known_hosts"]).as_posix(),
        "PYTASK_LIVE_SLURM_HOST_KEY_FINGERPRINT": credentials["fingerprint"],
        "PYTASK_LIVE_SLURM_SHARED_PATH": SHARED_PATH,
        "PYTASK_LIVE_SLURM_CLUSTER_NAME": CLUSTER_NAME,
        "PYTASK_LIVE_SLURM_PARTITION": PARTITION,
        "PYTASK_LIVE_SLURM_COMPUTE_NODES": ",".join(EXPECTED_NODES),
        "PYTASK_LIVE_SLURM_PROJECT": _project(),
        "PYTASK_LIVE_SLURM_ENDPOINT": endpoint_path.as_posix(),
    }
    return {
        "kind": "slurm",
        "provider": "docker-compose",
        "project": _project(),
        "cluster_name": CLUSTER_NAME,
        "partition": PARTITION,
        "host": "127.0.0.1",
        "port": port,
        "user": LOGIN_USER,
        "identity_file": Path(credentials["client_key"]).as_posix(),
        "known_hosts_file": Path(credentials["known_hosts"]).as_posix(),
        "host_key_fingerprint": credentials["fingerprint"],
        "shared_path": SHARED_PATH,
        "compute_nodes": list(EXPECTED_NODES),
        "compose_file": COMPOSE_FILE.as_posix(),
        "state_dir": str(ssh_dir),
        "services": list(EXPECTED_SERVICES),
        "features": {
            "ssh": True,
            "slurm": True,
            "accounting": True,
            "shared_path": SHARED_PATH,
            "arrays": True,
            "python": "3.12",
            "uv": True,
        },
        "env": env,
        "generated_at": datetime.now(UTC).isoformat(),
    }


def _write_endpoint(credentials: Mapping[str, str], port: int) -> dict[str, Any]:
    document = _endpoint_document(credentials, port)
    atomic_write_text(
        _endpoint_file(),
        json.dumps(document, indent=2, sort_keys=True) + "\n",
        mode=0o644,
    )
    return document


def _wait_ready(port: int, timeout: float) -> dict[str, Any]:
    last_check = 0.0
    last_probe = ""

    def _probe() -> dict[str, Any] | None:
        nonlocal last_check, last_probe
        now = time.monotonic()
        if now - last_check >= 8.0:
            last_check = now
            entries = _compose_ps()
            problems = _container_problems(entries, allow_starting=True)
            fatal = [
                problem
                for problem in problems
                if "missing" not in problem and "starting" not in problem
            ]
            if fatal:
                logs = _compose_logs_text(tail=80)
                msg = (
                    "Slurm fixture containers are unhealthy: "
                    + "; ".join(fatal)
                    + f"\nRecent logs:\n{logs}"
                )
                raise FatalFixtureError(msg)
        healthy, output, states = _ssh_probe(port, timeout=10.0)
        last_probe = output
        if healthy:
            return {"states": states, "probe": output}
        return None

    try:
        return poll_until(
            _probe,
            timeout=timeout,
            interval=2.0,
            description=(
                f"Slurm fixture readiness over SSH 127.0.0.1:{port} "
                f"(nodes {EXPECTED_NODES} idle and accounting reachable)"
            ),
        )
    except FixtureError as exc:
        logs = _compose_logs_text(tail=80)
        msg = f"{exc}\nLast SSH probe output:\n{last_probe}\nRecent logs:\n{logs}"
        raise FixtureError(msg) from exc


def _compose_logs_text(*, tail: int = 80, services: list[str] | None = None) -> str:
    args = ["logs", "--no-color", "--tail", str(tail)]
    if services:
        args.extend(services)
    result = _compose(args, port=_port(), timeout=30)
    return _tail((result.stdout or "") + (result.stderr or ""))


def _project_is_running() -> bool:
    result = run_command(
        [
            _docker(),
            "ps",
            "-q",
            "--filter",
            f"label=com.docker.compose.project={_project()}",
            "--filter",
            "status=running",
        ],
        timeout=20,
    )
    return result.returncode == 0 and bool(result.stdout.strip())


def cmd_up(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    build_timeout = parse_positive_float(args.build_timeout)
    port = _port()
    _check_docker()
    if not _project_is_running():
        _check_port_available(port)
    credentials = _ensure_ssh_credentials(port)
    result = _compose(
        ["up", "-d", "--build", "--remove-orphans"],
        port=port,
        timeout=build_timeout,
    )
    if result.returncode != 0:
        msg = _format_failure(
            "docker compose up failed; fixture image build or container startup "
            "failed.",
            result,
        )
        raise FixtureError(msg)
    readiness = _wait_ready(port, timeout)
    document = _write_endpoint(credentials, port)
    if args.json:
        print(json.dumps(document, indent=2, sort_keys=True))
    else:
        print(
            f"Slurm fixture is ready: project={_project()} "
            f"ssh={LOGIN_USER}@127.0.0.1:{port} shared={SHARED_PATH} "
            f"nodes={'/'.join(readiness['states'])}"
        )
        print(f"Endpoint file: {_endpoint_file().as_posix()}")
        print("Export the live-test environment with:")
        print('  eval "$(python infrastructure/slurm/manage.py endpoint --env)"')
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    port = _port()
    problems: list[str] = []
    checks: dict[str, Any] = {}
    entries: list[dict[str, Any]] = []
    try:
        _check_docker()
        entries = _compose_ps()
        checks["containers"] = {
            str(entry.get("Service", entry.get("Name", ""))): {
                "state": entry.get("State"),
                "health": entry.get("Health"),
                "exit_code": entry.get("ExitCode"),
            }
            for entry in entries
        }
        problems.extend(_container_problems(entries, allow_starting=True))
    except FixtureError as exc:
        problems.append(str(exc))

    endpoint_exists = _endpoint_file().is_file()
    checks["endpoint_file"] = {
        "path": _endpoint_file().as_posix(),
        "exists": endpoint_exists,
    }
    if not problems:
        deadline = time.monotonic() + min(timeout, 15.0)
        ssh_output = ""
        states: dict[str, str] = {}
        while True:
            healthy, ssh_output, states = _ssh_probe(port, timeout=min(10.0, timeout))
            checks["ssh_probe"] = {
                "healthy": healthy,
                "nodes": states,
            }
            if healthy:
                break
            problems.append(f"SSH/Slurm probe failed: {ssh_output}")
            break
        if not states and not problems:
            problems.append("Slurm SSH probe returned no node states")
        if time.monotonic() > deadline:  # pragma: no cover - defensive branch
            problems.append("Slurm status probe exceeded its timeout")
    healthy = not problems
    payload = {
        "healthy": healthy,
        "project": _project(),
        "port": port,
        "endpoint_file": _endpoint_file().as_posix(),
        "problems": problems,
        "checks": checks,
    }
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        state = "HEALTHY" if healthy else "UNHEALTHY"
        print(f"Slurm fixture: {state} (project={_project()}, port={port})")
        for problem in problems:
            print(f"  problem: {problem}", file=sys.stderr)
    return 0 if healthy else 1


def cmd_endpoint(args: argparse.Namespace) -> int:
    document = read_endpoint(_endpoint_file())
    env = document.get("env", {})
    if not isinstance(env, dict):
        msg = "Endpoint file has an invalid env mapping."
        raise FixtureError(msg)
    if args.env:
        sys.stdout.write(format_env_exports(env, style="sh"))
    elif args.github_env:
        sys.stdout.write(format_env_exports(env, style="github"))
    else:
        print(json.dumps(document, indent=2, sort_keys=True))
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    if args.tail <= 0:
        msg = "--tail must be positive."
        raise FixtureError(msg)
    result = _compose(
        ["logs", "--no-color", "--tail", str(args.tail), *args.services],
        port=_port(),
        timeout=30,
    )
    if result.stdout:
        sys.stdout.write(result.stdout)
    if result.stderr:
        sys.stderr.write(result.stderr)
    return result.returncode


def cmd_restart_controller(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    port = _port()
    _check_docker()
    result = _compose(["restart", "slurmctld"], port=port, timeout=60)
    if result.returncode != 0:
        msg = _format_failure("Failed to restart slurmctld", result)
        raise FixtureError(msg)
    readiness = _wait_ready(port, timeout)
    print(f"slurmctld restarted; nodes={'/'.join(sorted(readiness['states']))} healthy")
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    port = _port()
    _check_docker()
    result = _compose(
        ["down", "--remove-orphans", "--timeout", "20"],
        port=port,
        timeout=timeout,
    )
    if result.returncode != 0:
        msg = _format_failure("docker compose down failed", result)
        raise FixtureError(msg)
    remove_path_verified(_endpoint_file())
    print(f"Slurm fixture stopped (project={_project()}); volumes retained.")
    return 0


def cmd_cleanup(args: argparse.Namespace) -> int:
    timeout = parse_positive_float(args.timeout)
    port = _port()
    try:
        _check_docker()
    except FixtureError as exc:
        msg = (
            f"Cannot clean up Slurm fixture Docker resources: {exc}. "
            "Local credentials were kept so a later cleanup can remove the "
            "fixture consistently."
        )
        raise FixtureError(msg) from exc
    result = _compose(
        ["down", "-v", "--remove-orphans", "--timeout", "20"],
        port=port,
        timeout=timeout,
    )
    if result.returncode != 0:
        msg = _format_failure("docker compose cleanup failed", result)
        raise FixtureError(msg)
    containers = run_command(
        [
            _docker(),
            "ps",
            "-aq",
            "--filter",
            f"label=com.docker.compose.project={_project()}",
        ],
        timeout=20,
    )
    volumes = run_command(
        [
            _docker(),
            "volume",
            "ls",
            "-q",
            "--filter",
            f"label=com.docker.compose.project={_project()}",
        ],
        timeout=20,
    )
    networks = run_command(
        [
            _docker(),
            "network",
            "ls",
            "-q",
            "--filter",
            f"label=com.docker.compose.project={_project()}",
        ],
        timeout=20,
    )
    cleanup_queries = (
        ("containers", containers),
        ("volumes", volumes),
        ("networks", networks),
    )
    failed_queries = [
        f"{name}: {result.stderr.strip() or result.stdout.strip()}"
        for name, result in cleanup_queries
        if result.returncode != 0
    ]
    if failed_queries:
        msg = (
            f"Cannot verify Slurm fixture cleanup leftovers for project "
            f"{_project()}: {'; '.join(failed_queries)}. Local credentials were kept "
            "so cleanup can be retried."
        )
        raise FixtureError(msg)
    leftover = [
        line.strip()
        for text in (containers.stdout, volumes.stdout, networks.stdout)
        for line in text.splitlines()
        if line.strip()
    ]
    if leftover:
        msg = (
            f"Fixture cleanup left Docker resources behind for project "
            f"{_project()}: {leftover}"
        )
        raise FixtureError(msg)
    remove_path_verified(_slurm_state_dir())
    remove_path_verified(_endpoint_file())
    print(
        f"Slurm fixture cleaned up (project={_project()}, "
        "containers, networks, volumes and local credentials removed)."
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Manage the Docker Slurm fixture.")
    sub = parser.add_subparsers(dest="command", required=True)

    up = sub.add_parser("up", help="Start fixture and wait until ready.")
    up.add_argument("--timeout", default="300", help="Readiness timeout seconds.")
    up.add_argument("--build-timeout", default="900", help="Build timeout seconds.")
    up.add_argument("--json", action="store_true", help="Print endpoint JSON.")
    up.set_defaults(func=cmd_up)

    status = sub.add_parser(
        "status", aliases=["health"], help="Check container and Slurm health."
    )
    status.add_argument("--timeout", default="20", help="Probe timeout seconds.")
    status.add_argument("--json", action="store_true", help="Print JSON.")
    status.set_defaults(func=cmd_status)

    endpoint = sub.add_parser("endpoint", help="Print endpoint metadata or env vars.")
    group = endpoint.add_mutually_exclusive_group()
    group.add_argument("--env", action="store_true", help="Print POSIX exports.")
    group.add_argument(
        "--github-env", action="store_true", help="Print $GITHUB_ENV lines."
    )
    endpoint.set_defaults(func=cmd_endpoint)

    logs = sub.add_parser("logs", help="Show container logs.")
    logs.add_argument("--tail", type=int, default=100, help="Log lines.")
    logs.add_argument("services", nargs="*", help="Compose services.")
    logs.set_defaults(func=cmd_logs)

    restart = sub.add_parser("restart-controller", help="Restart slurmctld.")
    restart.add_argument("--timeout", default="120", help="Readiness timeout seconds.")
    restart.set_defaults(func=cmd_restart_controller)

    down = sub.add_parser("down", help="Stop containers; keep volumes and state.")
    down.add_argument("--timeout", default="120", help="Timeout seconds.")
    down.set_defaults(func=cmd_down)

    cleanup = sub.add_parser(
        "cleanup", help="Remove fixture resources and credentials."
    )
    cleanup.add_argument("--timeout", default="180", help="Timeout seconds.")
    cleanup.set_defaults(func=cmd_cleanup)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except FixtureError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
