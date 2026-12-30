"""Fast, fixture-free unit tests for the infrastructure helpers."""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import cast

import pytest

from infrastructure import fixture_common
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


def _load_manage(module_name: str = "slurm_manage") -> Any:
    manage_path = INFRA / "slurm" / "manage.py"
    spec = importlib.util.spec_from_file_location(module_name, manage_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
    assert states == {"compute1": "idle", "compute2": "alloc", "compute3": "drain"}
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


def _fake_windows_os(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        fixture_common,
        "os",
        type("OS", (), {"name": "nt", "environ": {}})(),
    )


def test_restrict_private_path_windows_uses_whoami_and_icacls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_windows_os(monkeypatch)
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
            stdout = "alice\n"
        elif len(args) == 2:
            stdout = f"{args[1]} alice:(F)\n"
        else:
            stdout = ""
        return fixture_common.CommandResult(tuple(args), 0, stdout, "")

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert len(calls) == 8
    assert calls[1][-1] == "/reset"
    assert calls[2][-1] == "alice:F"
    assert calls[3][1] == str(tmp_path / "secret")
    assert calls[5][-1] == "/reset"
    assert calls[6][-1] == "alice:(OI)(CI)F"
    assert calls[7][1] == str(tmp_path / "private")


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
    _fake_windows_os(monkeypatch)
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
            tuple(args),
            returncode,
            "alice\n" if name == "whoami" and returncode == 0 else "",
            "TOP-SECRET-CREDENTIAL" if returncode else "",
        )

    monkeypatch.setattr(fixture_common.shutil, "which", fake_which)
    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    with pytest.raises(FixtureError, match=expected_match) as exc_info:
        fixture_common.restrict_private_path(tmp_path / "secret")
    assert "TOP-SECRET-CREDENTIAL" not in str(exc_info.value)


def test_restrict_private_path_windows_rejects_extra_or_missing_aces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_windows_os(monkeypatch)
    monkeypatch.setattr(
        fixture_common.shutil,
        "which",
        lambda name: f"C:/Windows/System32/{name}.exe",
    )
    output = {"text": f"{tmp_path / 'secret'} alice:(F)\n  bob:(F)\n"}

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        if "whoami.exe" in args[0]:
            stdout = "alice\n"
        elif len(args) == 2:
            stdout = output["text"]
        else:
            stdout = ""
        return fixture_common.CommandResult(tuple(args), 0, stdout, "")

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    with pytest.raises(FixtureError, match="ACL verification failed"):
        fixture_common.restrict_private_path(tmp_path / "secret")
    output["text"] = ""
    with pytest.raises(FixtureError, match="ACL verification failed"):
        fixture_common.restrict_private_path(tmp_path / "secret")


def test_restrict_private_path_posix_fails_closed_and_skips_windows_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class ChmodFail:
        def chmod(self, _mode: int) -> None:
            msg = "Permission denied"
            raise OSError(msg)

        def stat(self) -> object:
            return type("Stat", (), {"st_mode": stat.S_IFREG | 0o600})()

    with pytest.raises(FixtureError, match="Could not set private permissions"):
        fixture_common._restrict_mode(cast("Path", ChmodFail()), 0o600)

    class WrongMode:
        def chmod(self, _mode: int) -> None:
            return None

        def stat(self) -> object:
            return type("Stat", (), {"st_mode": stat.S_IFREG | 0o644})()

    with pytest.raises(FixtureError, match="expected 0o600"):
        fixture_common._restrict_mode(cast("Path", WrongMode()), 0o600)

    monkeypatch.setattr(
        fixture_common, "os", type("OS", (), {"name": "posix", "environ": {}})()
    )
    modes: list[int] = []
    monkeypatch.setattr(
        fixture_common, "_restrict_mode", lambda _path, mode: modes.append(mode)
    )

    def fail(*_args: object, **_kwargs: object) -> object:
        msg = "Windows permission tooling must not run on POSIX"
        raise AssertionError(msg)

    monkeypatch.setattr(fixture_common.shutil, "which", fail)
    monkeypatch.setattr(fixture_common, "run_command", fail)
    fixture_common.restrict_private_path(tmp_path / "secret")
    fixture_common.restrict_private_path(tmp_path / "private", directory=True)
    assert modes == [0o600, 0o700]


def test_atomic_write_text_private_fails_closed_and_cleans_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "secret.txt"

    def fail_restrict(_path: Path, **_kwargs: object) -> None:
        msg = "permission denied"
        raise FixtureError(msg)

    monkeypatch.setattr(fixture_common, "restrict_private_path", fail_restrict)
    with pytest.raises(FixtureError, match="permission denied"):
        fixture_common.atomic_write_text(target, "TOP-SECRET", mode=0o600)
    assert not target.exists()
    assert not list(tmp_path.glob(".secret.txt.*.tmp"))


def test_remove_path_verified_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "state"
    target.mkdir()
    (target / "file").write_text("x", encoding="utf-8")

    def fail_rmtree(_path: Path) -> None:
        msg = "busy"
        raise OSError(msg)

    monkeypatch.setattr(fixture_common.shutil, "rmtree", fail_rmtree)
    with pytest.raises(FixtureError, match="Could not remove fixture path"):
        fixture_common.remove_path_verified(target)
    assert target.exists()

    monkeypatch.setattr(fixture_common.shutil, "rmtree", lambda _path: None)
    with pytest.raises(FixtureError, match="still exists after removal"):
        fixture_common.remove_path_verified(target)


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
    for path in (
        INFRA / "fixture_common.py",
        INFRA / "slurm" / "manage.py",
    ):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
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


def test_compose_dockerfile_sshd_and_workflow_safety_invariants() -> None:
    compose = (INFRA / "slurm" / "compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:${PYTASK_SLURM_SSH_PORT:-22222}:22" in compose
    assert "0.0.0.0:" not in compose
    assert "privileged:" not in compose
    assert "network_mode:" not in compose
    assert "/var/run/docker.sock" not in compose
    assert "id_ed25519" not in compose
    assert "PYTASK_SLURM_SSH_DIR" not in compose
    assert compose.count("scontrol show node") >= 2
    assert "mariadb-admin" in compose
    assert "pgrep -x sshd" in compose
    for required_mount in (
        "PYTASK_SLURM_HOST_KEY",
        "PYTASK_SLURM_HOST_PUB",
        "PYTASK_SLURM_AUTHORIZED_KEYS",
        "target: /opt/fixture-ssh/ssh_host_ed25519_key",
        "target: /opt/fixture-ssh/ssh_host_ed25519_key.pub",
        "target: /opt/fixture-ssh/authorized_keys",
    ):
        assert required_mount in compose

    dockerfile = (INFRA / "slurm" / "Dockerfile").read_text(encoding="utf-8")
    assert "slurmdbd" in dockerfile
    assert "openssh-server" in dockerfile
    assert "mariadb-server" in dockerfile
    assert "munge" in dockerfile
    assert "chpasswd" not in dockerfile
    assert "usermod -p '*'" in dockerfile
    assert "chmod 1777 /shared" in dockerfile
    # The inline uv pin is checksum-verified; no unpinned installer script.
    assert "releases/download/0.14.0/" in dockerfile
    assert "sha256sum -c" in dockerfile
    assert (
        "5ef099434875a9c9178db4c6d058b829f9b0619aaf9258ee38dec848acc216b9" in dockerfile
    )
    assert (
        "8c02faed8eca1fba99194a9ee56c4795ff78d894bb28559cc2898257d7a88fef" in dockerfile
    )
    assert "astral.sh" not in dockerfile
    assert "install.sh" not in dockerfile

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
    assert "runs-on: ubuntu-latest" in workflow
    assert "manage exec --timeout" in workflow
    docker_exec_lines = re.findall(r"docker exec[^\n]*", workflow)
    for line in docker_exec_lines:
        assert "--user pytask" in line, line
    assert "uv sync --group test" in workflow
    assert "tests/test_slurm_live.py" in workflow
    assert "tests/test_slurm_basic_live.py" in workflow
    docs = (REPO_ROOT / "docs" / "source" / "infrastructure.md").read_text(
        encoding="utf-8"
    )
    assert "pytest -q tests/test_infrastructure -m live" in docs
    assert "tests/test_slurm_live.py" in docs
    assert "tests/test_slurm_basic_live.py" in docs
    assert "wsl_ssh" not in docs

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


def test_slurm_manage_exec_runs_as_nonprivileged_user() -> None:
    module = _load_manage("slurm_manage_exec")
    module._docker = lambda: "docker"
    module._project = lambda: "test-project"
    command = module._compose_exec_args(["bash", "-lc", "id -un"])
    assert "--user" in command
    assert command[command.index("--user") + 1] == "pytask"
    assert command[command.index("--env") + 1] == "HOME=/home/pytask"
    assert "login" in command
    assert command[-3:] == ["bash", "-lc", "id -un"]


def test_slurm_manage_cleanup_preserves_endpoint_on_removal_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_manage("slurm_manage_cleanup")
    state_dir = tmp_path / "slurm"
    state_dir.mkdir()
    endpoint = tmp_path / "endpoints" / "slurm.json"
    endpoint.parent.mkdir()
    endpoint.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(module, "_check_docker", lambda: None)
    monkeypatch.setattr(module, "_docker", lambda: "docker")
    monkeypatch.setattr(
        module,
        "_compose",
        lambda args, **_kwargs: fixture_common.CommandResult(
            tuple(str(arg) for arg in args), 0, "", ""
        ),
    )
    monkeypatch.setattr(
        fixture_common,
        "run_command",
        lambda args, **_kwargs: fixture_common.CommandResult(
            tuple(str(arg) for arg in args), 0, "", ""
        ),
    )
    monkeypatch.setattr(module, "_slurm_state_dir", lambda: state_dir)
    monkeypatch.setattr(module, "_endpoint_file", lambda: endpoint)

    def fail_remove(_path: Path) -> None:
        msg = "cannot remove"
        raise FixtureError(msg)

    monkeypatch.setattr(fixture_common, "remove_path_verified", fail_remove)
    args = module.build_parser().parse_args(["cleanup"])
    with pytest.raises(FixtureError, match="cannot remove"):
        module.cmd_cleanup(args)
    assert endpoint.exists()


def test_slurm_manage_cleanup_rejects_leftover_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_manage("slurm_manage_leftovers")
    state_dir = tmp_path / "slurm"
    state_dir.mkdir()
    endpoint = tmp_path / "endpoints" / "slurm.json"
    endpoint.parent.mkdir()
    endpoint.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(module, "_check_docker", lambda: None)
    monkeypatch.setattr(module, "_docker", lambda: "docker")
    monkeypatch.setattr(
        module,
        "_compose",
        lambda args, **_kwargs: fixture_common.CommandResult(
            tuple(str(arg) for arg in args), 0, "", ""
        ),
    )

    def fake_run_command(
        args: list[str], **_kwargs: object
    ) -> fixture_common.CommandResult:
        leftover = "vol123\n" if "volume" in args else ""
        return fixture_common.CommandResult(tuple(args), 0, leftover, "")

    monkeypatch.setattr(fixture_common, "run_command", fake_run_command)
    monkeypatch.setattr(module, "_slurm_state_dir", lambda: state_dir)
    monkeypatch.setattr(module, "_endpoint_file", lambda: endpoint)
    args = module.build_parser().parse_args(["cleanup"])
    with pytest.raises(FixtureError, match="left Docker resources behind"):
        module.cmd_cleanup(args)
    assert state_dir.exists()
    assert endpoint.exists()
