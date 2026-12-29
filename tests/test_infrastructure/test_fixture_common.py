"""Fast, fixture-free unit tests for the infrastructure helpers."""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from infrastructure import fixture_common
from infrastructure.fixture_common import FatalFixtureError
from infrastructure.fixture_common import FixtureError
from infrastructure.fixture_common import format_env_exports
from infrastructure.fixture_common import known_hosts_entry
from infrastructure.fixture_common import node_health_problems
from infrastructure.fixture_common import parse_positive_float
from infrastructure.fixture_common import parse_sinfo_node_states
from infrastructure.fixture_common import poll_until
from infrastructure.fixture_common import ssh_command
from tests.test_infrastructure._support import load_live_env

if TYPE_CHECKING:
    from collections.abc import Mapping

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA = REPO_ROOT / "infrastructure"


def test_known_hosts_entry_formats_default_and_custom_port() -> None:
    pub = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture"
    assert known_hosts_entry("127.0.0.1", 22, pub) == (
        "127.0.0.1 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture\n"
    )
    assert known_hosts_entry("127.0.0.1", 22222, pub) == (
        "[127.0.0.1]:22222 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture\n"
    )
    with pytest.raises(FixtureError):
        known_hosts_entry("127.0.0.1", 22, "   ")


def test_format_env_exports_quotes_and_validates() -> None:
    env = {"B": "simple", "A": "with space and 'quote' $HOME"}
    sh_output = format_env_exports(env, style="sh")
    assert sh_output.splitlines()[0].startswith("export A=")
    assert "export B=simple" in sh_output
    github_output = format_env_exports(env, style="github")
    assert github_output.splitlines() == [
        "A=with space and 'quote' $HOME",
        "B=simple",
    ]
    with pytest.raises(FixtureError):
        format_env_exports({"BAD": "line1\nline2"}, style="sh")
    with pytest.raises(FixtureError):
        format_env_exports(env, style="unknown")


def test_ssh_command_enforces_host_key_and_batch_mode() -> None:
    command = ssh_command(
        host="127.0.0.1",
        port=22222,
        user="pytask",
        identity_file=Path("C:/state/id_ed25519"),
        known_hosts_file=Path("C:/state/known_hosts"),
        remote_command="true",
    )
    joined = " ".join(command)
    assert "StrictHostKeyChecking=yes" in joined
    assert "UserKnownHostsFile=C:/state/known_hosts" in joined
    assert "BatchMode=yes" in joined
    assert "IdentitiesOnly=yes" in joined
    assert "-p 22222" in joined
    assert command[-1] == "true"


def test_parse_sinfo_node_states_and_health_problems() -> None:
    states = parse_sinfo_node_states(
        "compute1 idle\ncompute2 alloc*\ncompute3 drain~\nmalformed\n"
    )
    assert states == {
        "compute1": "idle",
        "compute2": "alloc",
        "compute3": "drain",
    }
    assert node_health_problems(states, ["compute1", "compute2"]) == []
    problems = node_health_problems(states, ["compute1", "compute3", "compute4"])
    assert any("compute3" in item and "drain" in item for item in problems)
    assert any("compute4" in item and "missing" in item for item in problems)


def test_parse_positive_float_rejects_bad_values() -> None:
    assert parse_positive_float("12.5") == 12.5
    for value in ("0", "-1", "nan", "abc"):
        with pytest.raises(FixtureError):
            parse_positive_float(value)


def test_poll_until_success_and_bounded_timeout() -> None:
    calls = {"count": 0}

    def eventually() -> str | None:
        calls["count"] += 1
        return "ok" if calls["count"] >= 2 else None

    assert poll_until(eventually, timeout=1.0, interval=0.01) == "ok"
    assert calls["count"] == 2

    def never() -> None:
        return None

    with pytest.raises(FixtureError, match="Timed out"):
        poll_until(never, timeout=0.05, interval=0.01, description="nothing")

    calls = {"count": 0}

    def fatal() -> None:
        calls["count"] += 1
        msg = "container failed"
        raise FatalFixtureError(msg)

    with pytest.raises(FatalFixtureError, match="container failed"):
        poll_until(fatal, timeout=5.0, interval=0.01)
    assert calls["count"] == 1


def test_restrict_private_path_windows_uses_whoami_and_icacls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )
    monkeypatch.setattr(
        fixture_common.shutil,
        "which",
        lambda name: f"C:/Windows/System32/{name}.exe",
    )
    calls: list[list[str]] = []

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        calls.append([str(arg) for arg in args])
        if "whoami.exe" in args[0]:
            return fixture_common.CommandResult(
                args=tuple(args),
                returncode=0,
                stdout="alice\n",
                stderr="",
            )
        return fixture_common.CommandResult(
            args=tuple(args),
            returncode=0,
            stdout="",
            stderr="",
        )

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert len(calls) == 4
    assert calls[1][-1] == "alice:F"
    assert calls[3][-1] == "alice:(OI)(CI)F"


@pytest.mark.parametrize(
    ("failure", "expected_match"),
    [
        ("whoami-nonzero", "whoami failed"),
        ("icacls-nonzero", "icacls failed"),
        ("whoami-missing", "whoami not found"),
        ("icacls-missing", "icacls not found"),
    ],
)
def test_restrict_private_path_windows_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    expected_match: str,
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )
    missing = failure.removesuffix("-missing")

    def fake_which(name: str) -> str | None:
        if failure.endswith("-missing") and name == missing:
            return None
        return f"C:/Windows/System32/{name}.exe"

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        name = Path(str(args[0])).stem
        returncode = 5 if failure == f"{name}-nonzero" else 0
        return fixture_common.CommandResult(
            args=tuple(args),
            returncode=returncode,
            stdout="alice\n" if name == "whoami" and returncode == 0 else "",
            stderr="TOP-SECRET-CREDENTIAL" if returncode else "",
        )

    monkeypatch.setattr(fixture_common.shutil, "which", fake_which)
    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    with pytest.raises(FixtureError, match=expected_match) as exc_info:
        fixture_common.restrict_private_path(tmp_path / "secret")
    assert "TOP-SECRET-CREDENTIAL" not in str(exc_info.value)


def test_restrict_private_path_posix_does_not_use_windows_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "posix", "environ": {}})(),
    )
    modes: list[int] = []
    monkeypatch.setattr(
        fixture_common,
        "_restrict_mode",
        lambda _path, mode: modes.append(mode),
    )

    def fail(*_args: object, **_kwargs: object) -> object:
        msg = "Windows permission tooling must not run on POSIX"
        raise AssertionError(msg)

    monkeypatch.setattr(fixture_common.shutil, "which", fail)
    monkeypatch.setattr(fixture_common, "run_command", fail)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert modes == [0o600, 0o700]


def test_load_live_env_disabled_returns_none() -> None:
    assert load_live_env("PYTASK_LIVE_SLURM", "PYTASK_LIVE_SLURM_ENDPOINT", {}) is None
    for value in ("0", "false", "no", "off", " "):
        env: Mapping[str, str] = {"PYTASK_LIVE_SLURM": value}
        assert (
            load_live_env("PYTASK_LIVE_SLURM", "PYTASK_LIVE_SLURM_ENDPOINT", env)
            is None
        )


def test_load_live_env_reads_endpoint_and_overrides(tmp_path: Path) -> None:
    endpoint = tmp_path / "slurm.json"
    endpoint.write_text(
        json.dumps(
            {
                "env": {
                    "PYTASK_LIVE_SLURM": "1",
                    "PYTASK_LIVE_SLURM_HOST": "from-file",
                    "PYTASK_LIVE_SLURM_PORT": "22222",
                }
            }
        ),
        encoding="utf-8",
    )
    env = load_live_env(
        "PYTASK_LIVE_SLURM",
        "PYTASK_LIVE_SLURM_ENDPOINT",
        {
            "PYTASK_LIVE_SLURM": "1",
            "PYTASK_LIVE_SLURM_ENDPOINT": str(endpoint),
            "PYTASK_LIVE_SLURM_HOST": "from-env",
        },
    )
    assert env is not None
    assert env["PYTASK_LIVE_SLURM"] == "1"
    assert env["PYTASK_LIVE_SLURM_HOST"] == "from-env"
    assert env["PYTASK_LIVE_SLURM_PORT"] == "22222"


def test_active_fixture_scripts_are_well_formed() -> None:
    python_files = [
        INFRA / "fixture_common.py",
        INFRA / "slurm" / "manage.py",
        INFRA / "wsl_ssh" / "manage.py",
        INFRA / "wsl_ssh" / "wsl_control.py",
        INFRA / "wsl_ssh" / "wsl_server.py",
    ]
    for path in python_files:
        source = path.read_text(encoding="utf-8")
        ast.parse(source, filename=str(path))
    bash = shutil.which("bash")
    if bash and sys.platform != "win32":
        result = subprocess.run(
            [bash, "-n", str(INFRA / "slurm" / "entrypoint.sh")],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert result.returncode == 0, result.stderr


def test_compose_and_docs_safety_invariants() -> None:
    compose = (INFRA / "slurm" / "compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:${PYTASK_SLURM_SSH_PORT:-22222}:22" in compose
    assert "0.0.0.0:" not in compose
    assert "privileged:" not in compose
    assert "network_mode:" not in compose
    assert "/var/run/docker.sock" not in compose
    dockerfile = (INFRA / "slurm" / "Dockerfile").read_text(encoding="utf-8")
    assert "slurmdbd" in dockerfile
    assert "openssh-server" in dockerfile
    assert "mariadb-server" in dockerfile
    assert "munge" in dockerfile
    assert "chpasswd" not in dockerfile
    assert "usermod -p '*'" in dockerfile
    assert "chmod 1777 /shared" in dockerfile

    sshd = (INFRA / "slurm" / "config" / "sshd_config").read_text(encoding="utf-8")
    for required in (
        "PermitRootLogin no",
        "PubkeyAuthentication yes",
        "PasswordAuthentication no",
        "PermitEmptyPasswords no",
        "AllowUsers pytask",
        "PermitUserEnvironment no",
        "AllowAgentForwarding no",
        "AllowTcpForwarding no",
        "X11Forwarding no",
        "PermitTunnel no",
    ):
        assert required in sshd

    workflow = (REPO_ROOT / ".github" / "workflows" / "infrastructure.yml").read_text(
        encoding="utf-8"
    )
    docker_exec_lines = re.findall(r"docker exec[^\n]*", workflow)
    assert docker_exec_lines
    for line in docker_exec_lines:
        assert "--user pytask" in line, line
    assert "--env HOME=/home/pytask" in workflow
    assert "uv sync --group test" in workflow
    assert "tests/test_slurm_live.py" in workflow
    assert "tests/test_slurm_basic_live.py" in workflow

    # No fixture credentials or private keys are committed.
    suspicious = [
        path
        for path in INFRA.rglob("*")
        if path.is_file()
        and (
            path.name.startswith("id_ed25519")
            or path.name.startswith("ssh_host_")
            or path.suffix == ".pem"
        )
    ]
    assert suspicious == []


def test_wsl_control_validation_and_safe_remove(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    control_path = INFRA / "wsl_ssh" / "wsl_control.py"
    spec = importlib.util.spec_from_file_location("wsl_control", control_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    valid = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest fixture"
    assert module._validate_public_key(valid) == valid
    with pytest.raises(module.ControlError):
        module._validate_public_key("not-a-key")
    with pytest.raises(module.ControlError):
        module._validate_public_key(f"{valid}\nssh-ed25519 AAAA second")

    target = tmp_path / "nested" / "target"
    target.mkdir(parents=True)
    (target / "file.txt").write_text("x", encoding="utf-8")
    assert module._safe_remove_dir(target, min_parts=1000, forbidden=[]) is False
    assert module._safe_remove_dir(target, min_parts=2, forbidden=[target]) is False
    assert target.exists()
    assert module._safe_remove_dir(target, min_parts=2, forbidden=[Path("/")]) is True
    assert not target.exists()

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    marker = workspace / module.WORKSPACE_MARKER
    marker.write_text("foreign content", encoding="utf-8")
    assert module._valid_workspace_marker(workspace) is False
    marker.write_text(module.WORKSPACE_MARKER_TEXT, encoding="utf-8")
    assert module._valid_workspace_marker(workspace) is True
    marker.unlink()
    try:
        marker.symlink_to(tmp_path / "other")
    except OSError:
        pass
    else:
        assert module._valid_workspace_marker(workspace) is False

    monkeypatch.setattr(module.getpass, "getuser", lambda: "fixture-user")
    default_args = module.build_parser().parse_args(
        ["up", "--client-public-key", valid]
    )
    assert default_args.user == "fixture-user"
    explicit_args = module.build_parser().parse_args(
        ["up", "--client-public-key", valid, "--user", "explicit-user"]
    )
    assert explicit_args.user == "explicit-user"


def test_parse_versions_from_live_probe_fixture() -> None:
    assert ast.literal_eval("(3, 12)") >= (3, 11)
