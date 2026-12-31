#!/usr/bin/env python3
"""Lifecycle manager for the isolated Docker Compose Slurm fixture."""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from typing import NoReturn

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from infrastructure import fixture_common as fc
from infrastructure.fixture_common import FixtureError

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
LOGIN_HOME = "/home/pytask"


def _fail(message: str) -> NoReturn:
    raise FixtureError(message)


def _project() -> str:
    return os.environ.get("PYTASK_SLURM_PROJECT", DEFAULT_PROJECT)


def _port() -> int:
    raw = os.environ.get("PYTASK_SLURM_SSH_PORT", str(DEFAULT_PORT))
    try:
        port = int(raw)
    except ValueError:
        _fail(f"Invalid PYTASK_SLURM_SSH_PORT={raw!r}: expected an integer.")
    if not 1024 <= port <= 65535:
        _fail(f"Invalid PYTASK_SLURM_SSH_PORT={port}: expected 1024..65535.")
    return port


def _state_root() -> Path:
    override = os.environ.get("PYTASK_INFRA_STATE_DIR")
    root = (
        Path(override).expanduser()
        if override
        else Path(tempfile.gettempdir()) / "pytask-infrastructure"
    )
    return fc.ensure_private_dir(root)


def _slurm_state_dir() -> Path:
    return fc.ensure_private_dir(_state_root() / "slurm")


def _ssh_state_dir() -> Path:
    return fc.ensure_private_dir(_slurm_state_dir() / "ssh")


def _endpoint_file() -> Path:
    return fc.ensure_private_dir(_state_root() / "endpoints") / "slurm.json"


def _read_endpoint(path: Path) -> dict[str, object]:
    if not path.is_file():
        _fail(f"Endpoint file {path} does not exist; start the fixture first.")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        _fail(f"Could not read endpoint file {path}: {exc}")
    if not isinstance(data, dict):
        _fail(f"Endpoint file {path} does not contain a JSON object.")
    return data


def _docker() -> str:
    docker = shutil.which("docker")
    if docker is None:
        _fail("docker executable not found on PATH; install Docker Desktop/Engine.")
    return docker


def _check_docker() -> None:
    result = fc.run_command(
        [_docker(), "info", "--format", "{{.ServerVersion}} {{.OSType}}"],
        timeout=20,
    )
    if result.returncode != 0:
        detail = result.stderr.strip()
        _fail(f"Docker daemon is not reachable; start Docker Desktop/Engine: {detail}")


def _compose_command(*args: str) -> list[str]:
    return [_docker(), "compose", "-p", _project(), "-f", str(COMPOSE_FILE), *args]


def _compose_env(port: int) -> dict[str, str]:
    ssh_dir = _ssh_state_dir()

    def path(name: str) -> str:
        return (ssh_dir / name).resolve().as_posix()

    return {
        "PYTASK_SLURM_HOST_KEY": path("ssh_host_ed25519_key"),
        "PYTASK_SLURM_HOST_PUB": path("ssh_host_ed25519_key.pub"),
        "PYTASK_SLURM_AUTHORIZED_KEYS": path("authorized_keys"),
        "PYTASK_SLURM_SSH_PORT": str(port),
    }


def _compose(args: list[str], *, port: int, timeout: float) -> Any:
    return fc.run_command(
        _compose_command(*args), timeout=timeout, env=_compose_env(port)
    )


def _failure(prefix: str, result: Any) -> str:
    stdout = (result.stdout or "")[-4000:]
    stderr = (result.stderr or "")[-4000:]
    return f"{prefix}\nstdout:\n{stdout}\nstderr:\n{stderr}"


def _ensure_key_pair(ssh_keygen: str, private_key: Path, comment: str) -> Path:
    public_key = private_key.with_suffix(".pub")
    if private_key.is_file() and public_key.is_file():
        return public_key
    private_key.unlink(missing_ok=True)
    public_key.unlink(missing_ok=True)
    result = fc.run_command(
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
        _fail(_failure(f"Failed to generate SSH key pair {private_key}", result))
    return public_key


def _ensure_ssh_credentials(port: int) -> dict[str, str]:
    ssh_dir = _ssh_state_dir()
    ssh_keygen = shutil.which("ssh-keygen")
    if ssh_keygen is None:
        _fail("ssh-keygen not found on PATH; install OpenSSH client tools.")
    host_key = ssh_dir / "ssh_host_ed25519_key"
    client_key = ssh_dir / "id_ed25519"
    host_pub = _ensure_key_pair(ssh_keygen, host_key, "pytask-slurm-fixture-host")
    client_pub = _ensure_key_pair(ssh_keygen, client_key, "pytask-slurm-fixture-client")
    fc.restrict_private_path(ssh_dir, directory=True)
    fc.restrict_private_path(host_key)
    fc.restrict_private_path(client_key)
    fc.atomic_write_text(
        ssh_dir / "authorized_keys",
        client_pub.read_text(encoding="utf-8").strip() + "\n",
        mode=0o600,
    )
    fc.atomic_write_text(
        ssh_dir / "known_hosts",
        fc.known_hosts_entry(
            "127.0.0.1", port, host_pub.read_text(encoding="utf-8").strip()
        ),
        mode=0o644,
    )
    fingerprint_result = fc.run_command([ssh_keygen, "-lf", str(host_pub)], timeout=15)
    if fingerprint_result.returncode != 0 or not fingerprint_result.stdout.strip():
        _fail(_failure("Failed to compute host key fingerprint", fingerprint_result))
    parts = fingerprint_result.stdout.strip().split()
    return {
        "client_key": str(client_key),
        "known_hosts": str(ssh_dir / "known_hosts"),
        "fingerprint": parts[1]
        if len(parts) > 1
        else fingerprint_result.stdout.strip(),
    }


def _ssh_probe(port: int, *, timeout: float = 15.0) -> tuple[bool, str, dict[str, str]]:
    ssh_dir = _ssh_state_dir()
    remote = (
        "set -e; scontrol ping; sinfo -h -N -o '%n %t'; "
        f"sacctmgr -n -P show cluster format=Cluster | grep -qx '{CLUSTER_NAME}'"
    )
    result = fc.run_ssh(
        host="127.0.0.1",
        port=port,
        user=LOGIN_USER,
        identity_file=ssh_dir / "id_ed25519",
        known_hosts_file=ssh_dir / "known_hosts",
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
    states = fc.parse_sinfo_node_states("\n".join(lines))
    problems = fc.node_health_problems(states, EXPECTED_NODES)
    return (
        not problems,
        "; ".join(problems) + f" (sinfo={states})" if problems else combined.strip(),
        states,
    )


def _endpoint_document(credentials: dict[str, str], port: int) -> dict[str, Any]:
    key = Path(credentials["client_key"]).as_posix()
    known = Path(credentials["known_hosts"]).as_posix()
    endpoint = _endpoint_file().as_posix()
    env = {
        "PYTASK_LIVE_SLURM": "1",
        "PYTASK_LIVE_SLURM_HOST": "127.0.0.1",
        "PYTASK_LIVE_SLURM_PORT": str(port),
        "PYTASK_LIVE_SLURM_USER": LOGIN_USER,
        "PYTASK_LIVE_SLURM_KEY": key,
        "PYTASK_LIVE_SLURM_IDENTITY_FILE": key,
        "PYTASK_LIVE_SLURM_KNOWN_HOSTS": known,
        "PYTASK_LIVE_SLURM_HOST_KEY_FINGERPRINT": credentials["fingerprint"],
        "PYTASK_LIVE_SLURM_SHARED_PATH": SHARED_PATH,
        "PYTASK_LIVE_SLURM_CLUSTER_NAME": CLUSTER_NAME,
        "PYTASK_LIVE_SLURM_PARTITION": PARTITION,
        "PYTASK_LIVE_SLURM_COMPUTE_NODES": ",".join(EXPECTED_NODES),
        "PYTASK_LIVE_SLURM_PROJECT": _project(),
        "PYTASK_LIVE_SLURM_ENDPOINT": endpoint,
    }
    return {"project": _project(), "state_dir": str(_ssh_state_dir()), "env": env}


def _compose_logs_text(*, tail: int = 80) -> str:
    result = _compose(
        ["logs", "--no-color", "--tail", str(tail)], port=_port(), timeout=30
    )
    return ((result.stdout or "") + (result.stderr or ""))[-4000:]


def _wait_ready(port: int, timeout: float) -> dict[str, Any]:
    last_probe = ""

    def probe() -> dict[str, Any] | None:
        nonlocal last_probe
        healthy, output, states = _ssh_probe(port, timeout=min(10.0, max(1.0, timeout)))
        last_probe = output
        return {"states": states, "probe": output} if healthy else None

    description = (
        f"Slurm readiness over SSH 127.0.0.1:{port} "
        f"(nodes {EXPECTED_NODES} and accounting)"
    )
    try:
        return fc.poll_until(
            probe, timeout=timeout, interval=2.0, description=description
        )
    except FixtureError as exc:
        logs = _compose_logs_text()
        _fail(f"{exc}\nLast SSH probe:\n{last_probe}\nRecent logs:\n{logs}")


def _compose_exec_args(command: list[str]) -> list[str]:
    return _compose_command(
        "exec",
        "-T",
        "--user",
        LOGIN_USER,
        "--env",
        f"HOME={LOGIN_HOME}",
        "login",
        *command,
    )


def cmd_up(args: argparse.Namespace) -> int:
    timeout = fc.parse_positive_float(args.timeout)
    port = _port()
    _check_docker()
    credentials = _ensure_ssh_credentials(port)
    build = _compose(
        ["build"], port=port, timeout=fc.parse_positive_float(args.build_timeout)
    )
    if build.returncode != 0:
        _fail(_failure("docker compose build failed.", build))
    started = time.monotonic()
    result = _compose(
        [
            "up",
            "-d",
            "--no-build",
            "--wait",
            "--wait-timeout",
            str(math.ceil(timeout)),
            "--remove-orphans",
        ],
        port=port,
        timeout=timeout + 30,
    )
    if result.returncode != 0:
        logs = _compose_logs_text()
        _fail(f"{_failure('docker compose up failed.', result)}\nRecent logs:\n{logs}")
    readiness = _wait_ready(port, max(1.0, timeout - (time.monotonic() - started)))
    document = _endpoint_document(credentials, port)
    fc.atomic_write_text(
        _endpoint_file(), json.dumps(document, indent=2, sort_keys=True) + "\n"
    )
    print(
        f"Slurm fixture ready: project={_project()} "
        f"ssh={LOGIN_USER}@127.0.0.1:{port} shared={SHARED_PATH} "
        f"nodes={'/'.join(readiness['states'])}"
    )
    print(f"Endpoint file: {_endpoint_file().as_posix()}")
    command = "python infrastructure/slurm/manage.py endpoint --env"
    print(f'Export live tests with: eval "$({command})"')
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    timeout = fc.parse_positive_float(args.timeout)
    port = _port()
    problems: list[str] = []
    try:
        _check_docker()
        result = _compose(
            ["ps", "--status", "running", "--services"],
            port=port,
            timeout=min(20.0, timeout + 5),
        )
        if result.returncode != 0:
            _fail(_failure("docker compose ps failed", result))
        missing = sorted(set(EXPECTED_SERVICES) - set(result.stdout.split()))
        if missing:
            problems.append(f"services not running: {', '.join(missing)}")
    except FixtureError as exc:
        problems.append(str(exc))
    if not problems:
        healthy, output, _states = _ssh_probe(port, timeout=min(10.0, timeout))
        if not healthy:
            problems.append(f"SSH/Slurm probe failed: {output}")
    healthy = not problems
    payload = {
        "healthy": healthy,
        "project": _project(),
        "port": port,
        "problems": problems,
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
    document = _read_endpoint(_endpoint_file())
    env = document.get("env", {})
    if not isinstance(env, dict):
        _fail("Endpoint file has an invalid env mapping.")
    if args.env:
        sys.stdout.write(fc.format_env_exports(env, style="sh"))
    elif args.github_env:
        sys.stdout.write(fc.format_env_exports(env, style="github"))
    else:
        print(json.dumps(document, indent=2, sort_keys=True))
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    if args.tail <= 0:
        _fail("--tail must be positive.")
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
    timeout = fc.parse_positive_float(args.timeout)
    port = _port()
    _check_docker()
    result = _compose(["restart", "slurmctld"], port=port, timeout=60)
    if result.returncode != 0:
        _fail(_failure("Failed to restart slurmctld", result))
    readiness = _wait_ready(port, timeout)
    print(f"slurmctld restarted; nodes={'/'.join(sorted(readiness['states']))} healthy")
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    port = _port()
    _check_docker()
    result = _compose(
        ["down", "--remove-orphans", "--timeout", "20"],
        port=port,
        timeout=fc.parse_positive_float(args.timeout),
    )
    if result.returncode != 0:
        _fail(_failure("docker compose down failed", result))
    fc.remove_path_verified(_endpoint_file())
    print(f"Slurm fixture stopped (project={_project()}); volumes retained.")
    return 0


def cmd_cleanup(args: argparse.Namespace) -> int:
    port = _port()
    try:
        _check_docker()
    except FixtureError as exc:
        _fail(f"Cannot clean up Docker resources: {exc}. Credentials kept.")
    result = _compose(
        ["down", "-v", "--remove-orphans", "--timeout", "20"],
        port=port,
        timeout=fc.parse_positive_float(args.timeout),
    )
    if result.returncode != 0:
        _fail(_failure("docker compose cleanup failed", result))
    leftovers: list[str] = []
    for kind, subcommand in (
        ("containers", ["ps", "-aq"]),
        ("volumes", ["volume", "ls", "-q"]),
        ("networks", ["network", "ls", "-q"]),
    ):
        query = fc.run_command(
            [
                _docker(),
                *subcommand,
                "--filter",
                f"label=com.docker.compose.project={_project()}",
            ],
            timeout=20,
        )
        if query.returncode != 0:
            detail = query.stderr.strip() or query.stdout.strip()
            _fail(f"Cannot verify {kind} for {_project()}: {detail}. Credentials kept.")
        leftovers.extend(line for line in query.stdout.splitlines() if line.strip())
    if leftovers:
        _fail(f"Cleanup left Docker resources behind for {_project()}: {leftovers}")
    fc.remove_path_verified(_slurm_state_dir())
    fc.remove_path_verified(_endpoint_file())
    print(
        f"Slurm fixture cleaned up (project={_project()}; "
        "containers, networks, volumes and credentials removed)."
    )
    return 0


def cmd_exec(args: argparse.Namespace) -> int:
    timeout = fc.parse_positive_float(args.timeout)
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        _fail("exec requires a command to run in the login container.")
    port = _port()
    _check_docker()
    env = {**os.environ, **_compose_env(port)}
    try:
        return subprocess.run(
            _compose_exec_args(command), check=False, env=env, timeout=timeout
        ).returncode
    except subprocess.TimeoutExpired:
        _fail(f"Command timed out after {timeout:.1f}s in login container.")
    except OSError as exc:
        _fail(f"Could not execute command in login container: {exc}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Manage the Docker Slurm fixture.")
    sub = parser.add_subparsers(dest="command", required=True)
    up = sub.add_parser("up", help="Start fixture and wait until ready.")
    up.add_argument("--timeout", default="300")
    up.add_argument("--build-timeout", default="900")
    up.set_defaults(func=cmd_up)
    status = sub.add_parser("status", aliases=["health"], help="Check fixture health.")
    status.add_argument("--timeout", default="20")
    status.add_argument("--json", action="store_true")
    status.set_defaults(func=cmd_status)
    endpoint = sub.add_parser("endpoint", help="Print endpoint metadata or env vars.")
    group = endpoint.add_mutually_exclusive_group()
    group.add_argument("--env", action="store_true")
    group.add_argument("--github-env", action="store_true")
    endpoint.set_defaults(func=cmd_endpoint)
    logs = sub.add_parser("logs", help="Show container logs.")
    logs.add_argument("--tail", type=int, default=100)
    logs.add_argument("services", nargs="*")
    logs.set_defaults(func=cmd_logs)
    restart = sub.add_parser("restart-controller", help="Restart slurmctld.")
    restart.add_argument("--timeout", default="120")
    restart.set_defaults(func=cmd_restart_controller)
    down = sub.add_parser("down", help="Stop containers; keep volumes and state.")
    down.add_argument("--timeout", default="120")
    down.set_defaults(func=cmd_down)
    cleanup = sub.add_parser(
        "cleanup", help="Remove fixture resources and credentials."
    )
    cleanup.add_argument("--timeout", default="180")
    cleanup.set_defaults(func=cmd_cleanup)
    execute = sub.add_parser("exec", help="Run as nonprivileged pytask in login.")
    execute.add_argument("--timeout", default="300")
    execute.add_argument("command", nargs=argparse.REMAINDER)
    execute.set_defaults(func=cmd_exec)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except FixtureError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
