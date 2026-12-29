# ruff: noqa: ARG002, ARG005, PLC0415, PLR0913, S105
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest
from pytask import cli

from pytask_parallel.environments import cli as cli_module
from pytask_parallel.environments import management as management_module
from pytask_parallel.environments import manager as manager_module
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.management import load_environment_config
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.environments.workspace import snapshot_workspace


def write_project(root: Path, *, environment: str = "demo") -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "pyproject.toml").write_text(
        f"""\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.{environment}]
type = "uv"
""",
        encoding="utf-8",
    )
    (root / "uv.lock").write_text("version = 1\n", encoding="utf-8")


def make_env(store: LocalDirectoryStore, key: str) -> Path:
    env_root = store.env_dir(key) / "env"
    bin_dir = env_root / ("Scripts" if os.name == "nt" else "bin")
    bin_dir.mkdir(parents=True, exist_ok=True)
    python = bin_dir / ("python.exe" if os.name == "nt" else "python")
    python.write_text("", encoding="utf-8")
    if os.name == "posix":
        python.chmod(0o755)
    prepared = PreparedEnvironment(
        key=key,
        provider="uv",
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        environment={"VIRTUAL_ENV": str(env_root), "API_TOKEN": "secret"},
        source_roots=(".",),
    )
    store.write_env_metadata(key, prepared.to_metadata())
    store.mark_env_ready(key)
    return store.env_dir(key)


class CliFakeProvider:
    def __init__(
        self,
        *,
        fail: bool = False,
        environment: dict[str, str] | None = None,
    ) -> None:
        self.fail = fail
        self.environment = environment
        self.prepare_calls = 0

    def key_inputs(self, spec, target):
        return {
            "provider": spec.provider,
            "lock_digest": spec.lock_digest,
            "manifest_digest": spec.manifest_digest,
            "selection": spec.selection.to_dict(),
            "target": target.to_dict(),
        }

    def validate(self, spec, target, *, project_root, runner, log):
        del spec, target, project_root, runner, log

    def prepare(
        self,
        spec,
        target,
        *,
        key,
        store,
        project_root,
        source_root=None,
        runner,
        cancel,
        log,
    ):
        del spec, target, source_root, runner, cancel
        self.prepare_calls += 1
        if self.fail:
            from pytask_parallel.environments.errors import ProvisioningError

            msg = "boom"
            msg_0 = "PYTASK-ENV-130"
            raise ProvisioningError(msg_0, msg, phase="prepare", log_path=log)
        env_root = Path(store.env_dir(key)) / "env"
        bin_dir = env_root / ("Scripts" if os.name == "nt" else "bin")
        bin_dir.mkdir(parents=True, exist_ok=True)
        python = bin_dir / ("python.exe" if os.name == "nt" else "python")
        python.write_text("", encoding="utf-8")
        if os.name == "posix":
            python.chmod(0o755)
        log.write_text("prepared", encoding="utf-8")
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(bin_dir,),
            environment=self.environment or {"VIRTUAL_ENV": str(env_root)},
            source_roots=(".",),
        )


def test_env_group_help_and_existing_cli_help(runner):
    result = runner.invoke(cli, ["env", "--help"])
    assert result.exit_code == 0
    for command in ("list", "prepare", "inspect", "doctor", "clean"):
        assert command in result.output
    root_help = runner.invoke(cli, ["--help"])
    assert root_help.exit_code == 0
    assert "env" in root_help.output
    build_help = runner.invoke(cli, ["build", "--help"])
    assert build_help.exit_code == 0


def test_env_list_does_not_collect_or_execute_tasks(tmp_path, runner):
    write_project(tmp_path)
    marker = tmp_path / "task_imported.txt"
    (tmp_path / "task_side_effect.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('bad')\n",
        encoding="utf-8",
    )
    config = load_environment_config(tmp_path)
    store = LocalDirectoryStore(config.environments["demo"].store)
    make_env(store, "env-one")
    store.env_log("env-one").write_text("log", encoding="utf-8")

    result = runner.invoke(cli, ["env", "list", "--root", str(tmp_path), "--json"])
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["total_bytes"] > 0
    assert [entry["key"] for entry in payload["environments"]] == ["env-one"]
    assert [entry["key"] for entry in payload["logs"]] == ["env-one"]
    assert not marker.exists()

    human = runner.invoke(cli, ["env", "list", str(tmp_path)])
    assert human.exit_code == 0
    assert "env-one" in human.output
    assert "Store:" in human.output


def test_env_prepare_dry_run_and_real_cli(tmp_path, runner, monkeypatch):
    project = tmp_path / "project"
    write_project(project)
    monkeypatch.setattr(
        "pytask_parallel.environments.runner.LocalRunner.run",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("dry run must not run commands")
        ),
    )
    dry = runner.invoke(
        cli,
        ["env", "prepare", "demo", "--root", str(project), "--dry-run", "--json"],
    )
    assert dry.exit_code == 0
    payload = json.loads(dry.output)
    assert payload["dry_run"] is True
    assert payload["entries"][0]["name"] == "demo"
    assert payload["entries"][0]["provider"] == "uv"
    assert payload["entries"][0]["action"] == "prepare"
    assert not (project / ".pytask" / "store").exists()

    human = runner.invoke(
        cli, ["env", "prepare", "demo", "--root", str(project), "--dry-run"]
    )
    assert human.exit_code == 0
    assert "Dry run" in human.output
    assert "store:" in human.output
    assert "environment:" in human.output

    provider = CliFakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    prepared = runner.invoke(
        cli, ["env", "prepare", "demo", "--root", str(project), "--json"]
    )
    assert prepared.exit_code == 0
    prepared_payload = json.loads(prepared.output)
    assert prepared_payload["entries"][0]["status"] == "ready"
    assert provider.prepare_calls == 1
    again = runner.invoke(
        cli, ["env", "prepare", "demo", "--root", str(project), "--json"]
    )
    assert again.exit_code == 0
    again_payload = json.loads(again.output)
    assert again_payload["entries"][0]["action"] == "reuse"
    assert provider.prepare_calls == 1

    env_dir = Path(again_payload["entries"][0]["env_dir"])
    (env_dir / "metadata.json").write_text("{}", encoding="utf-8")
    failing = CliFakeProvider(fail=True)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: failing)
    monkeypatch.setattr(management_module, "provider_for", lambda name: failing)
    failed = runner.invoke(cli, ["env", "prepare", "demo", "--root", str(project)])
    assert failed.exit_code == 1
    assert "failed" in failed.output

    unknown = runner.invoke(cli, ["env", "prepare", "missing", "--root", str(project)])
    assert unknown.exit_code == 2
    assert "Unknown environment" in unknown.output


def test_env_inspect_json_and_errors(tmp_path, runner):
    write_project(tmp_path)
    config = load_environment_config(tmp_path)
    spec = config.environments["demo"]
    target = local_target_platform(spec.python)
    named_key = RuntimeManager().environment_key(spec.with_target(target), target)
    store = LocalDirectoryStore(spec.store)
    make_env(store, "key-one")
    make_env(store, named_key)
    result = runner.invoke(
        cli, ["env", "inspect", "demo", "--root", str(tmp_path), "--json"]
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["name"] == "demo"
    assert payload["provider"] == "uv"
    assert payload["key"]
    assert payload["activation"]["environment"]["API_TOKEN"] == "***"

    by_key = runner.invoke(
        cli, ["env", "inspect", "key-one", "--root", str(tmp_path), "--json"]
    )
    assert by_key.exit_code == 0
    assert json.loads(by_key.output)["key"] == "key-one"

    human = runner.invoke(cli, ["env", "inspect", "key-one", "--root", str(tmp_path)])
    assert human.exit_code == 0
    assert "Source map:" in human.output
    assert "API_TOKEN=***" in human.output

    from pytask_parallel.environments.types import WorkspaceSpec
    from pytask_parallel.environments.workspace import snapshot_workspace

    snapshot = snapshot_workspace(
        WorkspaceSpec(root=tmp_path), LocalDirectoryStore(spec.store)
    )
    snapshot_result = runner.invoke(
        cli,
        ["env", "inspect", snapshot.digest, "--root", str(tmp_path), "--json"],
    )
    assert snapshot_result.exit_code == 0
    snapshot_payload = json.loads(snapshot_result.output)
    assert snapshot_payload["kind"] == "snapshot"
    assert snapshot_payload["source_map"] == {
        str(tmp_path.resolve()): str(snapshot.root)
    }

    missing = runner.invoke(cli, ["env", "inspect", "unknown", "--root", str(tmp_path)])
    assert missing.exit_code == 2
    assert "Unknown environment or key" in missing.output


def test_env_doctor_json_and_exit_codes(tmp_path, runner, monkeypatch):
    project = tmp_path / "project"
    write_project(project)
    config = load_environment_config(project)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool in {"uv", "pixi"} else None,
    )
    result = runner.invoke(
        cli,
        [
            "env",
            "doctor",
            "--root",
            str(project),
            "--no-probes",
            "--json",
        ],
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["healthy"] is True
    assert payload["config_error"] is False
    assert any(check["name"] == "config.lockfiles" for check in payload["checks"])

    store = LocalDirectoryStore(config.environments["demo"].store)
    make_env(store, "partial").joinpath("complete").unlink()
    unhealthy = runner.invoke(
        cli,
        [
            "env",
            "doctor",
            "--root",
            str(project),
            "--no-probes",
            "--json",
        ],
    )
    assert unhealthy.exit_code == 1
    unhealthy_payload = json.loads(unhealthy.output)
    assert unhealthy_payload["healthy"] is False

    bad_project = tmp_path / "bad"
    bad_project.mkdir()
    (bad_project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options\n", encoding="utf-8"
    )
    broken = runner.invoke(
        cli,
        ["env", "doctor", "--root", str(bad_project), "--json", "--no-probes"],
    )
    assert broken.exit_code == 2
    broken_payload = json.loads(broken.output)
    assert broken_payload["config_error"] is True

    bad_list = runner.invoke(cli, ["env", "list", "--root", str(bad_project)])
    assert bad_list.exit_code == 2


def test_env_clean_cli_dry_run_filters_and_protection(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    config = load_environment_config(project)
    store = LocalDirectoryStore(config.environments["demo"].store)
    old = time.time() - 7200
    make_env(store, "old-env")
    make_env(store, "recent-env")
    store.env_dir("partial-env").mkdir(parents=True)
    (store.tmp_dir / "scratch.tmp").write_text("temp", encoding="utf-8")
    for path in (
        store.env_dir("old-env"),
        store.env_dir("old-env") / "complete",
        store.env_dir("old-env") / "metadata.json",
    ):
        os.utime(path, (old, old))
    lease = store.acquire_lease(kind="job", envs=("old-env",), heartbeat=False)

    dry = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--dry-run",
            "--json",
            "--recent-grace",
            "0",
        ],
    )
    assert dry.exit_code == 0
    dry_payload = json.loads(dry.output)
    assert dry_payload["dry_run"] is True
    assert any(entry["name"] == "partial-env" for entry in dry_payload["removed"])
    assert store.env_dir("old-env").exists()
    assert (store.tmp_dir / "scratch.tmp").exists()
    assert any(entry["name"] == "old-env" for entry in dry_payload["skipped"])
    assert any(
        entry["name"] == "scratch.tmp" and entry["reason"] == "active lease"
        for entry in dry_payload["skipped"]
    )

    dry_human = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--dry-run",
            "--recent-grace",
            "0",
        ],
    )
    assert dry_human.exit_code == 0
    assert "would remove" in dry_human.output
    assert "kept [environment] old-env" in dry_human.output

    lease.release()
    actual = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--all",
            "--json",
            "--recent-grace",
            "60s",
        ],
    )
    assert actual.exit_code == 0
    actual_payload = json.loads(actual.output)
    removed = {(entry["kind"], entry["name"]) for entry in actual_payload["removed"]}
    assert ("environment", "old-env") in removed
    assert ("temporary", "scratch.tmp") in removed
    assert ("environment", "recent-env") not in removed
    assert not store.env_dir("old-env").exists()
    assert store.env_dir("recent-env").exists()

    envs_only = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--dry-run",
            "--json",
            "--all",
            "--envs",
            "--no-sources",
            "--no-logs",
            "--no-tmp",
            "--recent-grace",
            "0",
        ],
    )
    assert envs_only.exit_code == 0
    envs_payload = json.loads(envs_only.output)
    assert all(entry["kind"] == "environment" for entry in envs_payload["removed"])

    bad = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--max-size",
            "1M",
            "--target-size",
            "1M",
        ],
    )
    assert bad.exit_code == 2


def test_env_clean_cli_with_standalone_store_and_unknown_option_errors(
    tmp_path, runner
):
    store_root = tmp_path / "store"
    store = LocalDirectoryStore(store_root)
    store.ensure()
    make_env(store, "old-env")
    (store.tmp_dir / "junk").write_text("junk", encoding="utf-8")
    result = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--store",
            str(store_root),
            "--dry-run",
            "--json",
        ],
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert payload["root"] == str(store_root)
    assert any(entry["name"] == "junk" for entry in payload["removed"])
    assert (store.tmp_dir / "junk").exists()

    result2 = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--store",
            str(store_root),
            "--json",
        ],
    )
    assert result2.exit_code == 0
    assert not (store.tmp_dir / "junk").exists()
    assert store.env_dir("old-env").exists()


def test_env_cli_rejects_project_root_store_override(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    result = runner.invoke(
        cli,
        [
            "env",
            "list",
            "--root",
            str(project),
            "--store",
            str(project),
            "--json",
        ],
    )
    assert result.exit_code == 2
    assert "dedicated subdirectory" in result.output


def test_env_cli_config_path_option(tmp_path, runner):
    root = tmp_path / "elsewhere"
    root.mkdir()
    config_file = root / "custom.toml"
    write_project(root)
    config_file.write_text(
        (root / "pyproject.toml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    result = runner.invoke(
        cli,
        ["env", "list", "--config", str(config_file), "--json"],
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert Path(payload["root"]).resolve() == (root / ".pytask" / "store").resolve()


@pytest.mark.parametrize("command", ["list", "doctor"])
def test_env_cli_rejects_both_root_and_path(tmp_path, runner, command):
    root = tmp_path / "project"
    write_project(root)
    result = runner.invoke(
        cli,
        ["env", command, "--root", str(root), str(root)],
    )
    assert result.exit_code == 2


def test_env_prepare_json_redacts_provider_environment(tmp_path, runner, monkeypatch):
    project = tmp_path / "project"
    write_project(project)
    provider = CliFakeProvider(
        environment={
            "VIRTUAL_ENV": "env",
            "API_TOKEN": "super-secret",
            "SERVICE_URL": "https://u:p@example.test/x?api_key=query-secret",
        }
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    result = runner.invoke(
        cli, ["env", "prepare", "demo", "--root", str(project), "--json"]
    )
    assert result.exit_code == 0
    for secret in ("super-secret", "query-secret", "u:p"):
        assert secret not in result.output
    payload = json.loads(result.output)
    environment = payload["entries"][0]["metadata"]["environment"]
    assert environment["API_TOKEN"] == "***"


def test_env_nested_cwd_finds_git_repository_root(tmp_path, runner, monkeypatch):
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    store = LocalDirectoryStore(repo / ".pytask" / "store")
    store.ensure()
    make_env(store, "repo-env")
    nested = repo / "src" / "package"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    result = runner.invoke(cli, ["env", "list", "--json"])
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert Path(payload["root"]).resolve() == (repo / ".pytask" / "store").resolve()
    assert [entry["key"] for entry in payload["environments"]] == ["repo-env"]


def test_env_prepare_store_and_doctor_store_override(tmp_path, runner, monkeypatch):
    project = tmp_path / "project"
    write_project(project)
    override = tmp_path / "override"
    provider = CliFakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool == "uv" else None,
    )
    prepared = runner.invoke(
        cli,
        [
            "env",
            "prepare",
            "demo",
            "--root",
            str(project),
            "--store",
            str(override),
            "--json",
        ],
    )
    assert prepared.exit_code == 0
    prepared_payload = json.loads(prepared.output)
    assert Path(prepared_payload["entries"][0]["store"]) == override.resolve()
    assert not (project / ".pytask" / "store").exists()
    doctor = runner.invoke(
        cli,
        [
            "env",
            "doctor",
            "--root",
            str(project),
            "--store",
            str(override),
            "--no-probes",
            "--json",
        ],
    )
    assert doctor.exit_code == 0
    doctor_payload = json.loads(doctor.output)
    assert doctor_payload["healthy"] is True
    worker = next(
        check
        for check in doctor_payload["checks"]
        if check["name"] == "worker.environment.demo"
    )
    assert worker["status"] == "ok"


def test_env_clean_no_envs_only_disables_env_category(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    config = load_environment_config(project)
    store = LocalDirectoryStore(config.environments["demo"].store)
    old = time.time() - 7200
    make_env(store, "keep-env")
    for path in (
        store.env_dir("keep-env"),
        store.env_dir("keep-env") / "complete",
        store.env_dir("keep-env") / "metadata.json",
    ):
        os.utime(path, (old, old))
    snapshot = snapshot_workspace(WorkspaceSpec(root=project), store)
    for path in (
        store.sources_dir / snapshot.digest,
        store.sources_dir / snapshot.digest / "complete",
        store.sources_dir / snapshot.digest / "manifest.json",
    ):
        os.utime(path, (old, old))
    log = store.env_log("orphan")
    log.write_text("log", encoding="utf-8")
    os.utime(log, (old, old))
    tmp_file = store.tmp_dir / "scratch.tmp"
    tmp_file.write_text("tmp", encoding="utf-8")
    result = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--no-envs",
            "--all",
            "--recent-grace",
            "0",
            "--json",
        ],
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert store.env_dir("keep-env").exists()
    assert not (store.sources_dir / snapshot.digest).exists()
    assert not log.exists()
    assert not tmp_file.exists()
    removed = {(entry["kind"], entry["name"]) for entry in payload["removed"]}
    assert ("environment", "keep-env") not in removed
    assert ("snapshot", snapshot.digest) in removed
    assert ("log", "orphan") in removed
    assert ("temporary", "scratch.tmp") in removed


def test_env_doctor_probe_failure_exits_one_not_config_error(
    tmp_path, runner, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options]\n", encoding="utf-8"
    )

    class TimeoutRunner:
        def run(self, argv, **kwargs):
            del argv, kwargs
            msg = "Command timed out after 1 seconds."
            code = "PYTASK-ENV-131"
            raise ProvisioningError(code, msg, phase="prepare")

    monkeypatch.setattr(management_module, "LocalRunner", TimeoutRunner)
    result = runner.invoke(
        cli,
        ["env", "doctor", "--root", str(project), "--json"],
    )
    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert payload["config_error"] is False
    assert payload["healthy"] is False
    probe = next(
        check for check in payload["checks"] if check["name"] == "worker.probe.existing"
    )
    assert probe["status"] == "error"
    assert "timed out" in " ".join(probe["details"]).lower()


def test_env_clean_multi_store_error_reporting(tmp_path, runner, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        """\
[tool.pytask.ini_options]

[tool.pytask.ini_options.environments.one]
type = "uv"
store = "store-one"

[tool.pytask.ini_options.environments.two]
type = "uv"
store = "store-two"
""",
        encoding="utf-8",
    )
    (project / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    store_one = LocalDirectoryStore(project / "store-one")
    store_two = LocalDirectoryStore(project / "store-two")
    store_one.ensure()
    store_two.ensure()
    (store_one.tmp_dir / "one.tmp").write_text("1", encoding="utf-8")
    (store_two.tmp_dir / "two.tmp").write_text("2", encoding="utf-8")
    original = cli_module.clean_store

    def flaky(store, **kwargs):
        if Path(store.root) == store_one.root.resolve():
            msg = "simulated store failure"
            code = "PYTASK-STORE-305"
            raise ProvisioningError(code, msg, phase="store")
        return original(store, **kwargs)

    monkeypatch.setattr(cli_module, "clean_store", flaky)
    result = runner.invoke(
        cli,
        ["env", "clean", "--root", str(project), "--all", "--json"],
    )
    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert any("simulated store failure" in error for error in payload["errors"])
    assert not (store_two.tmp_dir / "two.tmp").exists()
    assert (store_one.tmp_dir / "one.tmp").exists()


def test_env_list_json_accepts_secret_like_lease_label(tmp_path, runner):
    write_project(tmp_path)
    store = LocalDirectoryStore(
        load_environment_config(tmp_path).environments["demo"].store
    )
    store.ensure()
    lease = store.acquire_lease(
        kind="job",
        label="--password hidden https://u:p@example.test/x?api_key=q#access_token=frag",
        heartbeat=False,
    )
    try:
        result = runner.invoke(cli, ["env", "list", "--root", str(tmp_path), "--json"])
        assert result.exit_code == 0
        payload = json.loads(result.output)
        labels = [entry["label"] for entry in payload["leases"]]
        assert len(labels) == 1
        for secret in ("hidden", "q", "frag", "u:p"):
            assert secret not in labels[0]
        assert "***" in labels[0]
    finally:
        lease.release()


def test_env_clean_cli_rejects_project_root_store_override(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    result = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--store",
            str(project),
            "--json",
        ],
    )
    assert result.exit_code == 2
    assert "dedicated subdirectory" in result.output
    for name in ("envs", "sources", "logs", "tmp", "locks", "leases"):
        assert not (project / name).exists()


def test_env_clean_cli_resolves_relative_store_against_project(
    tmp_path, runner, monkeypatch
):
    project = tmp_path / "project"
    write_project(project)
    store = LocalDirectoryStore(project / "scratch-store")
    store.ensure()
    (store.tmp_dir / "junk").write_text("junk", encoding="utf-8")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    result = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--store",
            "scratch-store",
            "--dry-run",
            "--json",
        ],
    )
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert Path(payload["root"]).resolve() == (project / "scratch-store").resolve()
    assert any(entry["name"] == "junk" for entry in payload["removed"])


def test_env_clean_cli_rejects_symlinked_store_override(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    outside = tmp_path / "outside"
    outside.mkdir()
    link = project / "linked-store"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are not available")
    result = runner.invoke(
        cli,
        [
            "env",
            "clean",
            "--root",
            str(project),
            "--store",
            "linked-store",
            "--json",
        ],
    )
    assert result.exit_code == 2
    assert "symlinks" in result.output


def test_env_list_accepts_project_with_slurm_environment_policy(tmp_path, runner):
    project = tmp_path / "project"
    write_project(project)
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "uv"

[tool.pytask.ini_options.executors.batch]
type = "slurm"
environment = "project"
work_dir = ".pytask/slurm"
""",
        encoding="utf-8",
    )
    config = load_environment_config(project)
    assert config.config["_named_executors"]["batch"]["environment"] == "project"
    assert ".pytask/slurm" in config.workspace.exclude
    result = runner.invoke(cli, ["env", "list", "--root", str(project), "--json"])
    assert result.exit_code == 0, result.output
    assert "environments" in json.loads(result.output)
