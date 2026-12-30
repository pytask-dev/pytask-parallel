# ruff: noqa: ARG002, ARG005, EM101, PLC0415, PLR0913, S105, SLF001, TRY003
from __future__ import annotations

import contextlib
import json
import os
import shutil
import socket
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from pytask_parallel.environments import management as management_module
from pytask_parallel.environments import manager as manager_module
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.management import CleanPolicy
from pytask_parallel.environments.management import clean_store
from pytask_parallel.environments.management import inspect_environment
from pytask_parallel.environments.management import list_inventory
from pytask_parallel.environments.management import load_environment_config
from pytask_parallel.environments.management import parse_duration
from pytask_parallel.environments.management import parse_size
from pytask_parallel.environments.management import prepare_environments
from pytask_parallel.environments.management import probe_environment
from pytask_parallel.environments.management import run_doctor
from pytask_parallel.environments.manager import RuntimeHandle
from pytask_parallel.environments.manager import RuntimeManager
from pytask_parallel.environments.providers.base import append_log
from pytask_parallel.environments.runner import CommandResult
from pytask_parallel.environments.runner import redact_environment
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.store import LocalDirectoryStore
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import PreparedEnvironment
from pytask_parallel.environments.types import PreparedWorkspace
from pytask_parallel.environments.types import ProviderName
from pytask_parallel.environments.types import TargetPlatform
from pytask_parallel.environments.types import WorkspaceSpec
from pytask_parallel.environments.types import local_target_platform
from pytask_parallel.environments.workspace import snapshot_workspace


class FakeProvider:
    def __init__(
        self,
        *,
        fail: bool = False,
        interrupt: bool = False,
        environment: dict[str, str] | None = None,
        metadata: dict[str, Any] | None = None,
        path_prefix: bool = False,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.fail = fail
        self.interrupt = interrupt
        self.environment = environment
        self.metadata = metadata
        self.path_prefix = path_prefix
        self.started = threading.Event()
        self.release = threading.Event()
        self.release.set()

    def key_inputs(self, spec, target):
        return {
            "provider": spec.provider,
            "lock_digest": spec.lock_digest,
            "manifest_digest": spec.manifest_digest,
            "selection": spec.selection.to_dict(),
            "target": target.to_dict(),
        }

    def validate(self, spec, target, *, project_root, runner, log):
        self.calls.append({"action": "validate"})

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
        self.calls.append({"action": "prepare", "key": key})
        env_root = store.env_dir(key) / "env"
        env_root.mkdir(parents=True, exist_ok=True)
        partial = env_root / "partial.txt"
        partial.write_text("partial", encoding="utf-8")
        self.started.set()
        self.release.wait(timeout=5.0)
        if self.interrupt:
            msg = "interrupted"
            raise KeyboardInterrupt(msg)
        if self.fail:
            msg = "boom"
            msg_0 = "PYTASK-ENV-130"
            raise ProvisioningError(msg_0, msg, phase="prepare", log_path=log)
        bin_dir = env_root / ("Scripts" if os.name == "nt" else "bin")
        if self.path_prefix:
            bin_dir.mkdir(parents=True, exist_ok=True)
            python = bin_dir / ("python.exe" if os.name == "nt" else "python")
        else:
            python = env_root / ("python.exe" if os.name == "nt" else "python")
        python.write_text("", encoding="utf-8")
        if os.name == "posix":
            python.chmod(0o755)
        partial.unlink(missing_ok=True)
        log.write_text("prepared", encoding="utf-8")
        return PreparedEnvironment(
            key=key,
            provider="uv",
            root=env_root,
            executable=python,
            launch_prefix=(str(python),),
            path_prefixes=(bin_dir,) if self.path_prefix else (env_root,),
            environment=self.environment or {"VIRTUAL_ENV": str(env_root)},
            source_roots=(".",),
            metadata=self.metadata or {},
        )


class CancellingProvider(FakeProvider):
    def __init__(self) -> None:
        super().__init__()
        self.cancel_event = threading.Event()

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
        env_root = store.env_dir(key) / "env"
        env_root.mkdir(parents=True, exist_ok=True)
        (env_root / "partial").write_text("partial", encoding="utf-8")

        def trigger() -> None:
            time.sleep(0.15)
            self.cancel_event.set()

        timer = threading.Thread(target=trigger, daemon=True)
        timer.start()
        try:
            runner.run(
                [
                    sys.executable,
                    "-c",
                    "import time; time.sleep(30)",
                ],
                cancel=self.cancel_event,
                log=log,
            )
        finally:
            timer.join(timeout=2.0)
        msg = "unreachable"
        raise AssertionError(msg)


def write_uv_project(root: Path, *, environment_name: str = "demo") -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "pyproject.toml").write_text(
        f"""\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.{environment_name}]
type = "uv"
""",
        encoding="utf-8",
    )
    (root / "uv.lock").write_text("version = 1\n", encoding="utf-8")


def make_store(tmp_path: Path, name: str = "store") -> LocalDirectoryStore:
    store = LocalDirectoryStore(tmp_path / name)
    store.ensure()
    return store


def make_env(
    store: LocalDirectoryStore,
    key: str,
    *,
    provider: ProviderName = "uv",
    metadata_override: dict[str, Any] | None = None,
    write_complete: bool = True,
    environment: dict[str, str] | None = None,
) -> Path:
    env_root = store.env_dir(key) / "env"
    bin_dir = env_root / ("Scripts" if os.name == "nt" else "bin")
    bin_dir.mkdir(parents=True, exist_ok=True)
    python = bin_dir / ("python.exe" if os.name == "nt" else "python")
    python.write_text("", encoding="utf-8")
    if os.name == "posix":
        python.chmod(0o755)
    prepared = PreparedEnvironment(
        key=key,
        provider=provider,
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        environment=environment or {"VIRTUAL_ENV": str(env_root)},
        source_roots=(".",),
    )
    metadata = prepared.to_metadata()
    if metadata_override:
        metadata.update(metadata_override)
    store.write_env_metadata(key, metadata)
    if write_complete:
        store.mark_env_ready(key)
    return store.env_dir(key)


def make_snapshot(store: LocalDirectoryStore, project: Path):
    project.mkdir(parents=True, exist_ok=True)
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    return snapshot_workspace(WorkspaceSpec(root=project), store)


def backdate(path: Path, when: float) -> None:
    os.utime(path, (when, when))


def backdate_tree(path: Path, when: float) -> None:
    for current, _dirs, files in os.walk(path):
        for name in files:
            with contextlib.suppress(OSError):
                backdate(Path(current) / name, when)
    for current, dirs, _files in os.walk(path, topdown=False):
        for name in dirs:
            with contextlib.suppress(OSError):
                backdate(Path(current) / name, when)
    backdate(path, when)


def test_inventory_reports_all_store_sections_and_sizes(tmp_path):
    store = make_store(tmp_path)
    make_env(store, "envkey")
    snapshot = make_snapshot(store, tmp_path / "project")
    store.env_log("envkey").write_text("prepared\n", encoding="utf-8")
    (store.root / "cache" / "uv").mkdir(parents=True, exist_ok=True)
    (store.root / "cache" / "uv" / "blob").write_text("cache-data", encoding="utf-8")
    (store.tmp_dir / "scratch.tmp").write_text("temp", encoding="utf-8")
    lease = store.acquire_lease(kind="job", envs=("envkey",), heartbeat=False)

    inventory = list_inventory(store)

    assert inventory.root == store.root
    assert [entry.key for entry in inventory.environments] == ["envkey"]
    env_entry = inventory.environments[0]
    assert env_entry.status == "ready"
    assert env_entry.ready
    assert env_entry.provider == "uv"
    assert env_entry.size_bytes > 0
    assert env_entry.created_at is not None
    assert env_entry.leased
    assert env_entry.active
    assert env_entry.lease_tokens == (lease.token,)
    assert [entry.digest for entry in inventory.sources] == [snapshot.digest]
    source_entry = inventory.sources[0]
    assert source_entry.status == "ready"
    assert source_entry.manifest_entries == 1
    assert source_entry.archive_present
    assert source_entry.archive_size > 0
    assert source_entry.manifest_size > 0
    assert source_entry.tree_path == snapshot.root
    assert [entry.key for entry in inventory.logs] == ["envkey"]
    assert inventory.logs[0].leased
    assert any(entry.name == "cache/uv" for entry in inventory.cache)
    assert [entry.name for entry in inventory.tmp] == ["scratch.tmp"]
    assert len(inventory.leases) == 1
    assert inventory.total_bytes == inventory.total_size
    assert inventory.total_bytes > 0
    serialized = inventory.to_dict()
    assert serialized["total_bytes"] == inventory.total_bytes
    assert json.dumps(serialized)
    lease.release()


def test_inspect_environment_metadata_redaction_and_source_map(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    spec = config.environments["demo"]
    target = local_target_platform(spec.python)
    key = RuntimeManager().environment_key(spec.with_target(target), target)
    store = LocalDirectoryStore(spec.store)
    make_env(
        store,
        key,
        environment={
            "VIRTUAL_ENV": "env",
            "API_TOKEN": "super-secret",
            "SERVICE_URL": "https://user:password@example.test/x?token=abc",
        },
    )
    snapshot = make_snapshot(store, project)
    log_path = store.env_log(key)
    log_path.write_text(
        "run https://user:password@example.test/x?token=abc --password=hidden\n",
        encoding="utf-8",
    )

    inspection = inspect_environment("demo", config)

    assert inspection.kind == "environment"
    assert inspection.name == "demo"
    assert inspection.key == key
    assert inspection.provider == "uv"
    assert inspection.status == "ready"
    assert inspection.cache_hit
    assert inspection.selection is not None
    assert inspection.target is not None
    assert inspection.key_inputs["provider"] == "uv"
    assert "lock_digest" in inspection.key_inputs
    assert inspection.metadata["key"] == key
    assert inspection.source_map == {str(project.resolve()): str(snapshot.root)}
    assert inspection.paths["env_dir"] == str(store.env_dir(key))
    assert inspection.paths["executable"].endswith(
        "python.exe" if os.name == "nt" else "python"
    )
    assert inspection.activation is not None
    assert inspection.activation["environment"]["API_TOKEN"] == "***"
    assert "password" not in inspection.activation["environment"]["SERVICE_URL"]
    assert "token=abc" not in inspection.activation["environment"]["SERVICE_URL"]
    assert inspection.log is not None
    assert inspection.log_tail is not None
    assert "hidden" not in inspection.log_tail
    assert "user:password" not in inspection.log_tail
    assert "password=hidden" not in inspection.log_tail
    assert json.dumps(inspection.to_dict())

    by_key = inspect_environment(key, config)
    assert by_key.key == key
    assert by_key.provider == "uv"
    assert by_key.status == "ready"
    assert isinstance(dict(by_key.key_inputs), dict)

    snapshot_inspection = inspect_environment(snapshot.digest, config)
    assert snapshot_inspection.kind == "snapshot"
    assert snapshot_inspection.status == "ready"
    assert snapshot_inspection.source_map == {
        str(project.resolve()): str(snapshot.root)
    }
    assert snapshot_inspection.paths["archive"] == str(snapshot.archive)

    with pytest.raises(ProvisioningError) as exc_info:
        inspect_environment("does-not-exist", config)
    assert exc_info.value.code == "PYTASK-ENV-160"


def test_inspect_and_doctor_detect_corrupt_snapshot_with_extra_files(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    store = LocalDirectoryStore(config.environments["demo"].store)
    snapshot = make_snapshot(store, project)
    extra = snapshot.root / "extra.txt"
    extra.write_text("unexpected", encoding="utf-8")

    inspection = inspect_environment(snapshot.digest, config)
    assert inspection.status == "corrupt"
    assert not inspection.cache_hit
    assert any("extra" in issue for issue in inspection.issues)

    report = run_doctor(config, probes=False)
    snapshot_checks = [
        check for check in report.checks if check.name.startswith("snapshot.")
    ]
    assert snapshot_checks
    assert snapshot_checks[0].status == "error"
    assert any("extra" in detail for detail in snapshot_checks[0].details)
    assert not report.healthy


def test_prepare_dry_run_is_offline_and_does_not_create_store(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)

    def forbidden(*args, **kwargs):
        del args, kwargs
        msg = "dry-run must not execute commands"
        raise AssertionError(msg)

    monkeypatch.setattr(
        "pytask_parallel.environments.runner.LocalRunner.run", forbidden
    )
    report = prepare_environments(project, ["demo"], dry_run=True)

    assert report.ok
    assert report.dry_run
    assert len(report.entries) == 1
    entry = report.entries[0]
    spec = load_environment_config(project).environments["demo"]
    target = local_target_platform(spec.python)
    expected_key = RuntimeManager().environment_key(spec.with_target(target), target)
    assert entry.name == "demo"
    assert entry.provider == "uv"
    assert entry.key == expected_key
    assert entry.action == "prepare"
    assert entry.status == "planned"
    assert entry.dry_run
    assert not entry.ready
    assert entry.store == spec.store
    assert entry.env_dir == spec.store / "envs" / expected_key
    assert entry.log_path == spec.store / "logs" / f"{expected_key}.log"
    assert entry.target == target
    assert entry.key_inputs["provider"] == "uv"
    assert not spec.store.exists()


def test_prepare_real_reuses_cache_and_cleans_failed_attempts(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)

    first = prepare_environments(project, ["demo"])
    assert first.ok
    entry = first.entries[0]
    assert entry.status == "ready"
    assert entry.action == "prepare"
    assert entry.prepared is not None
    assert entry.env_dir is not None
    assert entry.env_dir.is_dir()
    assert entry.log_path is not None
    assert entry.log_path.is_file()
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1

    second = prepare_environments(project, ["demo"])
    assert second.ok
    assert second.entries[0].action == "reuse"
    assert second.entries[0].cached
    assert sum(call["action"] == "prepare" for call in provider.calls) == 1

    plan = prepare_environments(project, ["demo"], dry_run=True)
    assert plan.entries[0].action == "reuse"
    assert plan.entries[0].ready

    assert entry.env_dir is not None
    (entry.env_dir / "metadata.json").write_text("{}", encoding="utf-8")
    failing_provider = FakeProvider(fail=True)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: failing_provider)
    monkeypatch.setattr(
        management_module, "provider_for", lambda name: failing_provider
    )
    failed = prepare_environments(project, ["demo"])
    assert not failed.ok
    failed_entry = failed.entries[0]
    assert failed_entry.status == "failed"
    assert failed_entry.action == "failed"
    assert failed_entry.error_code == "PYTASK-ENV-130"
    assert failed_entry.error is not None
    assert failed_entry.log_path is not None
    assert failed_entry.log_path.exists()
    # The cached environment from the first prepare is removed before retrying.
    assert failed_entry.env_dir is not None
    assert not failed_entry.env_dir.exists()


def test_prepare_interrupted_and_cancelled_cleanup_keeps_log(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    spec = load_environment_config(project).environments["demo"]
    target = local_target_platform(spec.python)
    spec = spec.with_target(target)
    key = RuntimeManager().environment_key(spec, target)

    interrupting = FakeProvider()
    interrupting.interrupt = True
    monkeypatch.setattr(manager_module, "provider_for", lambda name: interrupting)
    key = RuntimeManager().environment_key(spec, target)
    manager = RuntimeManager()
    with pytest.raises(KeyboardInterrupt):
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    manager.close()
    store = LocalDirectoryStore(spec.store)
    assert not store.env_dir(key).exists()
    log_path = store.env_log(key)
    assert log_path.is_file()
    assert "aborted" in log_path.read_text(encoding="utf-8", errors="replace")

    cancelling = CancellingProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: cancelling)
    manager2 = RuntimeManager()
    with pytest.raises(ProvisioningError) as exc_info:
        manager2.ensure_runtime(spec, WorkspaceSpec(root=project))
    manager2.close()
    assert exc_info.value.code == "PYTASK-ENV-131"
    assert not store.env_dir(key).exists()
    assert log_path.is_file()
    assert "cancelled" in log_path.read_text(encoding="utf-8", errors="replace")


def test_doctor_checks_tools_store_integrity_and_probes(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool in {"uv", "pixi"} else None,
    )

    healthy = run_doctor(config, probes=False)
    assert healthy.healthy
    names = {check.name for check in healthy.checks}
    assert "config.lockfiles" in names
    assert "provider.tool.uv" in names
    assert "store.permissions" in names
    assert "store.scratch" in names
    assert "worker.platform.demo" in names
    assert "worker.environment.demo" in names

    monkeypatch.setattr(management_module.shutil, "which", lambda tool: None)
    bad_tool = run_doctor(config, probes=False)
    assert not bad_tool.healthy
    assert any(
        check.name == "provider.tool.uv" and check.status == "error"
        for check in bad_tool.checks
    )

    store = LocalDirectoryStore(config.environments["demo"].store)
    make_env(store, "partial", write_complete=False)
    snapshot = make_snapshot(store, project)
    (snapshot.root / "extra.txt").write_text("extra", encoding="utf-8")
    corrupt = run_doctor(config, probes=False)
    statuses = {(check.name, check.status) for check in corrupt.checks}
    assert ("environment.partial", "error") in statuses
    assert any(
        name.startswith("snapshot.") and status == "error" for name, status in statuses
    )

    monkeypatch.setattr(management_module.shutil, "which", lambda tool: f"/fake/{tool}")
    existing_project = tmp_path / "existing-project"
    existing_project.mkdir()
    (existing_project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options]\n", encoding="utf-8"
    )
    existing_config = load_environment_config(existing_project)
    probed = run_doctor(existing_config, probes=True)
    assert probed.healthy
    probe_check = next(
        check for check in probed.checks if check.name == "worker.probe.existing"
    )
    assert probe_check.status == "ok"


def test_doctor_reports_platform_mismatch_and_bad_worker_probe(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    spec = config.environments["demo"]
    remote = TargetPlatform(
        os="plan9" if spec.root else "linux",
        arch="mips64",
        python_version="3.12.4",
    )
    mapping = dict(config.config)
    environments = dict(mapping["_environments"])
    environments["demo"] = replace(spec, target=remote)
    mapping["_environments"] = environments
    report = run_doctor(mapping, probes=False)
    platform_checks = [
        check for check in report.checks if check.name == "worker.platform.demo"
    ]
    assert platform_checks[0].status == "error"

    prepared = PreparedEnvironment.from_spec(spec, key="existing", root=project)
    workspace = PreparedWorkspace(
        digest="",
        root=project,
        source_map={str(project): str(project)},
    )

    class FailingRunner:
        def run(self, argv, **kwargs):
            del argv, kwargs
            return CommandResult(1, "ModuleNotFoundError: distributed")

    probe = probe_environment(
        prepared,
        workspace,
        runner=FailingRunner(),
        require_distributed=True,
    )
    assert not probe.ok
    assert any("ModuleNotFoundError" in issue for issue in probe.issues)
    ok_probe = probe_environment(prepared, workspace)
    assert ok_probe.ok


def test_clean_dry_run_and_actual_remove_garbage_recently_active_rules(tmp_path):
    store = make_store(tmp_path)
    now = time.time()
    make_env(store, "partial", write_complete=False)
    make_env(store, "corrupt", metadata_override={"provider": "not-a-provider"})
    partial_source = store.source_dir("a" * 64)
    partial_source.mkdir(parents=True)
    (partial_source / "junk").write_text("x", encoding="utf-8")
    snapshot = make_snapshot(store, tmp_path / "project")
    (snapshot.root / "extra.txt").write_text("extra", encoding="utf-8")
    (store.tmp_dir / "temp.tmp").write_text("temp", encoding="utf-8")
    old = now - 7200
    for path in (
        store.env_dir("partial"),
        store.env_dir("corrupt"),
        partial_source,
        store.sources_dir / snapshot.digest,
        store.tmp_dir / "temp.tmp",
    ):
        with contextlib.suppress(OSError):
            backdate(path, old)
    # Add an old complete environment and a fresh complete environment.
    make_env(store, "oldenv")
    make_env(store, "recentenv")
    backdate_tree(store.env_dir("oldenv"), old)
    backdate(store.env_dir("oldenv") / "complete", old)
    backdate(store.env_dir("oldenv") / "metadata.json", old)
    backdate(store.env_dir("oldenv"), old)

    dry = clean_store(store, dry_run=True, recent_grace=60.0)
    assert dry.dry_run
    dry_reasons = {(entry.kind, entry.name, entry.reason) for entry in dry.removed}
    assert ("environment", "partial", "partial") in dry_reasons
    assert ("environment", "corrupt", "corrupt") in dry_reasons
    assert ("snapshot", "a" * 64, "partial") in dry_reasons
    assert ("snapshot", snapshot.digest, "corrupt") in dry_reasons
    assert ("temporary", "temp.tmp", "temporary") in dry_reasons
    assert ("environment", "oldenv", "older than policy") not in dry_reasons
    assert store.env_dir("partial").exists()
    assert (store.tmp_dir / "temp.tmp").exists()

    dry_all = clean_store(store, all=True, dry_run=True, recent_grace=60.0)
    removed_all = {(entry.kind, entry.name) for entry in dry_all.removed}
    assert ("environment", "oldenv") in removed_all
    assert ("environment", "recentenv") not in removed_all
    recent_skips = [
        entry
        for entry in dry_all.skipped
        if entry.kind == "environment"
        and entry.name == "recentenv"
        and entry.reason == "recently active"
    ]
    assert recent_skips
    assert store.env_dir("oldenv").exists()

    actual = clean_store(store, dry_run=False, recent_grace=60.0)
    assert actual.ok
    actual_reasons = {
        (entry.kind, entry.name, entry.reason) for entry in actual.removed
    }
    assert ("environment", "partial", "partial") in actual_reasons
    assert ("environment", "corrupt", "corrupt") in actual_reasons
    assert ("snapshot", snapshot.digest, "corrupt") in actual_reasons
    assert ("temporary", "temp.tmp", "temporary") in actual_reasons
    assert not store.env_dir("partial").exists()
    assert not store.env_dir("corrupt").exists()
    assert not (store.tmp_dir / "temp.tmp").exists()
    assert store.env_dir("oldenv").exists()
    assert store.env_dir("recentenv").exists()


def test_clean_protects_leases_locks_and_recent_entries(tmp_path):
    store = make_store(tmp_path)
    old = time.time() - 7200
    for key in ("leased", "locked", "recent", "garbage"):
        make_env(store, key)
        if key != "recent":
            backdate_tree(store.env_dir(key), old)
            backdate(store.env_dir(key), old)
            backdate(store.env_dir(key) / "complete", old)
            backdate(store.env_dir(key) / "metadata.json", old)
    lease = store.acquire_lease(kind="job", envs=("leased",), heartbeat=False)
    dry = clean_store(store, all=True, dry_run=True, recent_grace=60.0)
    skipped = {(entry.kind, entry.name, entry.reason) for entry in dry.skipped}
    assert ("environment", "leased", "leased") in skipped
    assert ("environment", "recent", "recently active") in skipped
    assert ("environment", "garbage", "all") in {
        (entry.kind, entry.name, entry.reason) for entry in dry.removed
    }

    with store.lock("env-locked"):
        actual = clean_store(store, all=True, recent_grace=60.0)
        removed_names = {entry.name for entry in actual.removed}
        assert "garbage" in removed_names
        assert "leased" not in removed_names
        assert "locked" not in removed_names
        assert "recent" not in removed_names
        assert store.env_dir("leased").exists()
        assert store.env_dir("locked").exists()
        assert store.env_dir("recent").exists()
        assert not store.env_dir("garbage").exists()
        assert any(
            entry.name == "locked" and entry.reason == "locked"
            for entry in actual.skipped
        )
    assert store.env_dir("locked").exists()
    lease.release()


def test_clean_category_filters_and_size_policy(tmp_path):
    store = make_store(tmp_path)
    old = time.time() - 7200
    envs = {}
    for index, key in enumerate(("oldest", "middle", "newest")):
        make_env(store, key)
        backdate_tree(store.env_dir(key), old + index * 10)
        backdate(store.env_dir(key), old + index * 10)
        backdate(store.env_dir(key) / "complete", old + index * 10)
        backdate(store.env_dir(key) / "metadata.json", old + index * 10)
        envs[key] = store.env_dir(key)
    snapshot = make_snapshot(store, tmp_path / "project")
    backdate(store.sources_dir / snapshot.digest, old)
    backdate(store.sources_dir / snapshot.digest / "complete", old)
    backdate(store.sources_dir / snapshot.digest / "manifest.json", old)
    store.env_log("orphan").write_text("log", encoding="utf-8")
    backdate(store.env_log("orphan"), old)
    (store.root / "cache" / "uv").mkdir(parents=True, exist_ok=True)
    (store.root / "cache" / "uv" / "blob").write_text("cache", encoding="utf-8")
    backdate_tree(store.root / "cache" / "uv", old)
    (store.tmp_dir / "scratch").write_text("tmp", encoding="utf-8")

    env_only = clean_store(
        store,
        all=True,
        include_envs=True,
        include_sources=False,
        include_logs=False,
        include_tmp=False,
        dry_run=True,
    )
    names = {(entry.kind, entry.name) for entry in env_only.removed}
    assert ("environment", "oldest") in names
    assert all(kind == "environment" for kind, _ in names)

    logs_only = clean_store(
        store,
        all=True,
        include_envs=False,
        include_sources=False,
        include_logs=True,
        include_tmp=False,
        dry_run=True,
    )
    assert {(entry.kind, entry.name) for entry in logs_only.removed} == {
        ("log", "orphan")
    }

    cache = clean_store(
        store,
        all=True,
        include_cache=True,
        include_envs=False,
        include_sources=False,
        include_logs=False,
        include_tmp=False,
        dry_run=True,
    )
    assert {(entry.kind, entry.name) for entry in cache.removed} == {
        ("cache", "cache/uv")
    }

    inventory = list_inventory(store)
    total = inventory.total_bytes
    oldest_size = next(
        entry.size_bytes for entry in inventory.environments if entry.key == "oldest"
    )
    target = max(total - oldest_size, 0)
    dry = clean_store(
        store,
        max_size=target,
        include_envs=True,
        include_sources=False,
        include_logs=False,
        include_tmp=False,
        recent_grace=0,
        dry_run=True,
    )
    dry_removed = [entry.name for entry in dry.removed if entry.kind == "environment"]
    assert dry_removed == ["oldest"]
    actual = clean_store(
        store,
        max_size=target,
        include_envs=True,
        include_sources=False,
        include_logs=False,
        include_tmp=False,
        recent_grace=0,
        dry_run=False,
    )
    actual_removed = [
        entry.name for entry in actual.removed if entry.kind == "environment"
    ]
    assert actual_removed == dry_removed
    assert not store.env_dir("oldest").exists()
    assert store.env_dir("middle").exists()
    assert store.env_dir("newest").exists()


def test_clean_policy_dataclass_and_parsers(tmp_path):
    assert parse_duration("30m") == 1800
    assert parse_duration("2h") == 7200
    assert parse_duration("1d") == 86400
    assert parse_duration(5) == 5.0
    with pytest.raises(ValueError, match="Invalid duration"):
        parse_duration("soon")
    assert parse_size("1M") == 1024**2
    assert parse_size("2GB") == 2 * 1024**3
    assert parse_size(10) == 10
    with pytest.raises(ValueError, match="Invalid size"):
        parse_size("huge")
    store = make_store(tmp_path)
    make_env(store, "one")
    backdate_tree(store.env_dir("one"), time.time() - 7200)
    backdate(store.env_dir("one"), time.time() - 7200)
    backdate(store.env_dir("one") / "complete", time.time() - 7200)
    backdate(store.env_dir("one") / "metadata.json", time.time() - 7200)
    policy = CleanPolicy(all=True, dry_run=True, recent_grace=60.0)
    report = clean_store(store, policy=policy)
    assert [entry.name for entry in report.removed] == ["one"]
    assert report.policy is policy
    assert store.env_dir("one").exists()
    with pytest.raises(ValueError, match="only one"):
        clean_store(store, max_size=1, target_size=1)


def test_clean_reaps_stale_leases_locks_and_respects_pid_liveness(tmp_path):
    store = make_store(tmp_path)
    now = time.time()
    stale = store.acquire_lease(kind="job", heartbeat=False, ttl=1)
    live = store.acquire_lease(kind="runtime", heartbeat=False, ttl=1)
    recent_dead = store.acquire_lease(kind="job", heartbeat=False, ttl=1)
    remote = store.acquire_lease(kind="job", heartbeat=False, ttl=1)

    def edit(lease, **updates):
        data = json.loads(lease.path.read_text(encoding="utf-8"))
        data.update(updates)
        lease.path.write_text(json.dumps(data), encoding="utf-8")

    host = socket.gethostname()
    edit(stale, pid=999_999_999, host=host, updated=now - 100)
    edit(live, pid=os.getpid(), host=host, updated=now - 100)
    edit(recent_dead, pid=999_999_999, host=host, updated=now, ttl=60.0)
    edit(remote, pid=999_999_999, host="elsewhere.invalid", updated=now - 100)
    os.utime(remote.path, (now - 100, now - 100))

    infos = {info.token: info for info in store.list_leases(now=now)}
    assert infos[stale.token].stale
    assert not infos[live.token].stale
    assert not infos[recent_dead.token].stale
    assert infos[remote.token].stale

    env_res = make_env(store, "protected")
    lease = store.acquire_lease(kind="job", envs=("protected",), heartbeat=False)
    dry = clean_store(store, all=False, dry_run=True)
    dry_leases = {entry.name for entry in dry.removed if entry.kind == "lease"}
    assert stale.token in dry_leases
    assert remote.token in dry_leases
    assert live.token not in dry_leases
    assert recent_dead.token not in dry_leases

    stale_lock = store.root / "locks" / "dead.lock"
    stale_lock.mkdir()
    (stale_lock / "owner.json").write_text(
        json.dumps(
            {
                "pid": 999_999_999,
                "host": host,
                "created": now - 100,
            }
        ),
        encoding="utf-8",
    )
    actual = clean_store(store, all=False)
    assert not stale.path.exists()
    assert not remote.path.exists()
    assert live.path.exists()
    assert recent_dead.path.exists()
    assert not stale_lock.exists()
    assert env_res.exists()
    assert any(
        entry.kind == "environment"
        and entry.name == "protected"
        and entry.reason == "leased"
        for entry in actual.skipped
    )
    live.release()
    recent_dead.release()
    lease.release()


def test_clean_respects_remote_lock_heartbeat_and_reaps_stale_remote_lock(tmp_path):
    store = make_store(tmp_path)
    make_env(store, "heartbeat-env")
    old = time.time() - 7200
    backdate_tree(store.env_dir("heartbeat-env"), old)
    backdate(store.env_dir("heartbeat-env"), old)
    backdate(store.env_dir("heartbeat-env") / "complete", old)
    backdate(store.env_dir("heartbeat-env") / "metadata.json", old)
    lock_key = "env-heartbeat-env"
    lock_dir = store.lock_path(lock_key)
    lock_dir.mkdir()
    (lock_dir / "owner.json").write_text(
        json.dumps(
            {
                "pid": 424242,
                "host": "another-host",
                "created": old,
                "token": "live",
            }
        ),
        encoding="utf-8",
    )
    heartbeat = lock_dir / "heartbeat"
    heartbeat.write_text(f"{time.time():.6f}\n", encoding="utf-8")

    protected = clean_store(store, all=True, recent_grace=0)
    assert store.env_dir("heartbeat-env").exists()
    assert lock_dir.exists()
    assert any(
        entry.name == "heartbeat-env" and entry.reason == "locked"
        for entry in protected.skipped
    )

    backdate(heartbeat, old)
    cleaned = clean_store(store, all=True, recent_grace=0)
    assert not store.env_dir("heartbeat-env").exists()
    assert not lock_dir.exists()
    assert any(
        entry.kind == "lock" and entry.name == lock_key for entry in cleaned.removed
    )


def test_clean_handles_orphan_logs_tmp_and_does_not_follow_symlinks(tmp_path):
    store = make_store(tmp_path)
    old = time.time() - 7200
    orphan = store.env_log("missing")
    orphan.write_text("failed\n", encoding="utf-8")
    backdate(orphan, old)
    recent_orphan = store.env_log("fresh")
    recent_orphan.write_text("failed\n", encoding="utf-8")
    report = clean_store(store, dry_run=True, recent_grace=60.0)
    removed = {(entry.kind, entry.name) for entry in report.removed}
    assert ("log", "missing") in removed
    assert ("log", "fresh") not in removed
    clean_store(store, dry_run=False, recent_grace=60.0)
    assert not orphan.exists()
    assert recent_orphan.exists()

    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "keep.txt"
    sentinel.write_text("do not delete", encoding="utf-8")
    link = store.tmp_dir / "escape"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are not available")
    clean_store(
        store,
        include_envs=False,
        include_sources=False,
        include_logs=False,
        include_cache=False,
        include_tmp=True,
    )
    assert link.is_symlink()
    assert sentinel.exists()


def test_gc_protects_active_runtime_manager_lease_and_releases_on_close(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock-sha",
        manifest_digest="manifest-sha",
    )
    manager = RuntimeManager()
    runtime = manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    key = runtime.environment.key
    digest = runtime.workspace.digest
    store = LocalDirectoryStore(store_root)
    lease_records = store.active_leases()
    assert any(key in lease.envs for lease in lease_records)
    assert any(digest in lease.sources for lease in lease_records)
    old = time.time() - 7200
    backdate_tree(store.env_dir(key), old)
    backdate(store.env_dir(key), old)
    backdate(store.env_dir(key) / "complete", old)
    backdate(store.env_dir(key) / "metadata.json", old)
    backdate(store.sources_dir / digest, old)
    backdate(store.sources_dir / digest / "complete", old)
    backdate(store.sources_dir / digest / "manifest.json", old)

    protected = clean_store(store, all=True, recent_grace=0)
    assert not protected.removed
    reasons = {(entry.kind, entry.name, entry.reason) for entry in protected.skipped}
    assert ("environment", key, "leased") in reasons
    assert ("snapshot", digest, "leased") in reasons

    manager.close()
    assert not store.active_leases()
    released = clean_store(store, all=True, recent_grace=0)
    removed = {(entry.kind, entry.name) for entry in released.removed}
    assert ("environment", key) in removed
    assert ("snapshot", digest) in removed


def test_queued_job_lease_and_runtime_handle_pin_protect_environment(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    spec = config.environments["demo"]
    target = local_target_platform(spec.python)
    key = RuntimeManager().environment_key(spec.with_target(target), target)
    store = LocalDirectoryStore(spec.store)
    make_env(store, key)
    old = time.time() - 7200
    backdate_tree(store.env_dir(key), old)
    backdate(store.env_dir(key), old)
    backdate(store.env_dir(key) / "complete", old)
    backdate(store.env_dir(key) / "metadata.json", old)

    job_lease = store.acquire_lease(kind="job", envs=(key,), heartbeat=False)
    protected = clean_store(store, all=True, recent_grace=0)
    assert not protected.removed
    assert any(
        entry.name == key and entry.reason == "leased" for entry in protected.skipped
    )
    job_lease.release()

    mapping = dict(config.config)
    mapping["root"] = config.root
    mapping["_environments"] = dict(config.environments)
    mapping["_workspace_spec"] = config.workspace
    from pytask_parallel.environments.manager import resolve_runtime

    handle = resolve_runtime(mapping, "demo")
    assert handle is not None
    lease = handle.pin()
    assert lease is not None
    assert any(key in item.envs for item in store.active_leases())
    protected_again = clean_store(store, all=True, recent_grace=0)
    assert not protected_again.removed
    handle.close()
    handle.manager.close()
    assert not store.active_leases()
    removed = clean_store(store, all=True, recent_grace=0)
    assert any(entry.name == key for entry in removed.removed)


def test_store_lease_heartbeat_refreshes_updated_timestamp(tmp_path):
    clock = [1000.0]
    store = LocalDirectoryStore(tmp_path / "store", clock=lambda: clock[0])
    store.ensure()
    lease = store.acquire_lease(
        kind="job",
        envs=("env-key",),
        heartbeat=True,
        ttl=5.0,
        heartbeat_interval=0.05,
    )
    try:
        initial = json.loads(lease.path.read_text(encoding="utf-8"))
        assert initial["updated"] == 1000.0
        clock[0] = 1005.0
        deadline = time.time() + 3.0
        updated = initial["updated"]
        while time.time() < deadline and updated < 1005.0:
            try:
                updated = json.loads(lease.path.read_text(encoding="utf-8"))["updated"]
            except OSError:
                time.sleep(0.01)
                continue
            if updated < 1005.0:
                time.sleep(0.02)
        assert updated == 1005.0
        lease.add_source("b" * 64)
        data = json.loads(lease.path.read_text(encoding="utf-8"))
        assert data["envs"] == ["env-key"]
        assert data["sources"] == ["b" * 64]
        lease.refresh(now=2000.0)
        assert json.loads(lease.path.read_text(encoding="utf-8"))["updated"] == 2000
    finally:
        lease.release()
    assert not lease.path.exists()


def test_concurrent_prepare_and_clean_are_safe(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    store_root = tmp_path / "store"
    provider = FakeProvider()
    provider.release.clear()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    spec = EnvironmentSpec(
        name="race",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock-race",
        manifest_digest="manifest-race",
    )
    manager = RuntimeManager()
    results: list[Any] = []
    errors: list[BaseException] = []

    def run_prepare() -> None:
        try:
            results.append(manager.ensure_runtime(spec, WorkspaceSpec(root=project)))
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = threading.Thread(target=run_prepare)
    thread.start()
    assert provider.started.wait(timeout=5.0)
    store = LocalDirectoryStore(store_root)
    key = RuntimeManager().environment_key(
        spec.with_target(local_target_platform()), local_target_platform()
    )
    assert store.env_dir(key).is_dir()
    assert store.env_log(key).is_file()
    dry = clean_store(store, all=True, dry_run=True, recent_grace=0)
    actual = clean_store(store, all=True, dry_run=False, recent_grace=0)
    assert store.env_dir(key).is_dir()
    assert any(
        entry.name == key and entry.reason in {"leased", "locked"}
        for entry in [*actual.skipped, *dry.skipped]
    )
    provider.release.set()
    thread.join(timeout=10.0)
    assert not errors
    assert results
    assert store.env_dir(key).is_dir()
    manager.close()
    backdate_tree(store.env_dir(key), time.time() - 7200)
    backdate(store.env_dir(key), time.time() - 7200)
    backdate(store.env_dir(key) / "complete", time.time() - 7200)
    backdate(store.env_dir(key) / "metadata.json", time.time() - 7200)
    cleaned = clean_store(store, all=True, recent_grace=0)
    assert any(entry.name == key for entry in cleaned.removed)


def test_clean_rechecks_under_lock_and_skips_partial_becoming_ready(
    tmp_path, monkeypatch
):
    store = make_store(tmp_path)
    make_env(store, "race", write_complete=False)
    original_try_lock = store.try_lock
    mutated = False

    @contextlib.contextmanager
    def racing_try_lock(key):
        nonlocal mutated
        if key == "env-race" and not mutated:
            mutated = True
            make_env(store, "race")
        with original_try_lock(key) as acquired:
            yield acquired

    monkeypatch.setattr(store, "try_lock", racing_try_lock)
    report = clean_store(store, all=False, recent_grace=0)

    assert mutated
    assert store.env_dir("race").is_dir()
    assert (store.env_dir("race") / "complete").is_file()
    assert report.ok
    assert "race" not in {entry.name for entry in report.removed}
    assert any(
        entry.name == "race" and entry.reason == "changed during cleanup"
        for entry in report.skipped
    )


def test_prepare_json_redacts_metadata_secrets(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    provider = FakeProvider(
        environment={
            "VIRTUAL_ENV": "env",
            "API_TOKEN": "super-secret",
            "DB_PASSWORD": "db-secret",
            "MY_SECRET": "my-secret",
            "COOKIE": "cookie-secret",
            "SIGNING_KEY": "signing-secret",
            "SERVICE_URL": "https://user:pass@example.test/x?api_key=query-secret",
        }
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)

    report = prepare_environments(project, ["demo"])
    assert report.ok
    serialized = json.dumps(report.to_dict(), sort_keys=True)
    for secret in (
        "super-secret",
        "db-secret",
        "my-secret",
        "cookie-secret",
        "signing-secret",
        "query-secret",
        "user:pass",
    ):
        assert secret not in serialized
    metadata = report.entries[0].to_dict()["metadata"]
    environment = metadata["environment"]
    assert environment["API_TOKEN"] == "***"
    assert environment["DB_PASSWORD"] == "***"
    assert environment["SIGNING_KEY"] == "***"
    assert environment["VIRTUAL_ENV"] == "env"
    public_environment = report.entries[0].metadata["environment"]
    assert public_environment["API_TOKEN"] == "***"
    assert "super-secret" not in repr(report.entries[0].metadata)


def test_doctor_probe_timeout_and_oserror_return_unhealthy_not_config_error(
    tmp_path,
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options]\n", encoding="utf-8"
    )
    config = load_environment_config(project)

    class TimeoutRunner:
        def run(self, argv, **kwargs):
            del argv, kwargs
            raise ProvisioningError(
                "PYTASK-ENV-131",
                "Command timed out after 1 seconds.",
                phase="prepare",
            )

    class OSErrorRunner:
        def run(self, argv, **kwargs):
            del argv, kwargs
            raise TimeoutError("spawn failed")

    report = run_doctor(config, runner=TimeoutRunner(), probes=True)
    assert not report.healthy
    assert report.config_error is False
    probe_checks = [
        check for check in report.checks if check.name == "worker.probe.existing"
    ]
    assert probe_checks
    assert probe_checks[0].status == "error"
    assert "timed out" in " ".join(probe_checks[0].details).lower()

    prepared = PreparedEnvironment.from_spec(
        config.environments["existing"], key="existing", root=project
    )
    workspace = PreparedWorkspace(
        digest="",
        root=project,
        source_map={str(project): str(project)},
    )
    timeout_probe = probe_environment(prepared, workspace, runner=TimeoutRunner())
    assert not timeout_probe.ok
    assert timeout_probe.returncode == 124
    os_probe = probe_environment(prepared, workspace, runner=OSErrorRunner())
    assert not os_probe.ok
    assert os_probe.returncode == 127


def test_prepare_auto_applies_store_override_for_dry_run_and_prepare(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        """\
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.11"

[tool.pytask.ini_options.experimental]
execution-engine = true
""",
        encoding="utf-8",
    )
    (project / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    override = tmp_path / "override-store"

    dry = prepare_environments(project, ["auto"], store_root=override, dry_run=True)
    assert dry.ok
    dry_entry = dry.entries[0]
    assert dry_entry.name == "auto"
    assert dry_entry.provider == "uv"
    assert dry_entry.store == override.resolve()
    assert dry_entry.key is not None
    assert dry_entry.env_dir == override.resolve() / "envs" / dry_entry.key
    assert dry_entry.log_path == override.resolve() / "logs" / (dry_entry.key + ".log")
    assert not (project / ".pytask").exists()

    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    prepared = prepare_environments(project, ["auto"], store_root=override)
    assert prepared.ok
    entry = prepared.entries[0]
    assert entry.status == "ready"
    assert entry.store == override.resolve()
    assert entry.env_dir is not None
    assert entry.env_dir.is_dir()
    assert entry.env_dir.is_relative_to(override.resolve())
    assert not (project / ".pytask" / "store").exists()


def test_doctor_both_lockfiles_warns_with_explicit_providers(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    config = load_environment_config(project)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool == "uv" else None,
    )
    report = run_doctor(config, probes=False)
    assert report.healthy
    lock_check = next(
        check for check in report.checks if check.name == "config.lockfiles"
    )
    assert lock_check.status == "warning"
    assert "explicit providers" in lock_check.message


def test_doctor_store_override_applies_to_worker_checks(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    override = tmp_path / "override"
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool == "uv" else None,
    )
    prepared = prepare_environments(config, ["demo"], store_root=override)
    assert prepared.ok
    report = run_doctor(config, store_root=override, probes=False)
    assert report.healthy
    check = next(
        item for item in report.checks if item.name == "worker.environment.demo"
    )
    assert check.status == "ok"
    assert str(override.resolve()) in check.details[0]


def test_inspect_now_controls_lease_staleness(tmp_path):
    store = make_store(tmp_path)
    make_env(store, "restored")
    lease = store.acquire_lease(
        kind="job", envs=("restored",), heartbeat=False, ttl=1.0
    )
    data = json.loads(lease.path.read_text(encoding="utf-8"))
    data.update(pid=999_999_999, host=socket.gethostname(), updated=1000.0)
    lease.path.write_text(json.dumps(data), encoding="utf-8")
    project = tmp_path / "project"
    project.mkdir()

    active = inspect_environment(
        "restored", root=project, store_root=store.root, now=1000.5
    )
    assert active.environment is not None
    assert active.environment.leased
    assert active.environment.active
    stale = inspect_environment(
        "restored", root=project, store_root=store.root, now=2000.0
    )
    assert stale.environment is not None
    assert not stale.environment.leased
    assert not stale.environment.active


def test_runtime_handle_pin_target_key_and_source_snapshot(  # noqa: PLR0915
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    store_root = tmp_path / "store"
    spec = EnvironmentSpec(
        name="demo",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock-sha",
        manifest_digest="manifest-sha",
    )
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    local = local_target_platform()
    remote = replace(local, python_version="9.9.9", conda_subdir="remote-test")
    manager = RuntimeManager()
    handle = RuntimeHandle(manager, spec, WorkspaceSpec(root=project))

    lease = handle.pin(remote)
    assert lease is not None
    record = lease.record
    expected_key = manager.environment_key(spec.with_target(remote), remote)
    local_key = manager.environment_key(spec.with_target(local), local)
    assert expected_key in record["envs"]
    assert local_key not in record["envs"]
    assert record["sources"]
    source_digest = record["sources"][0]
    store = LocalDirectoryStore(store_root)
    assert store.source_ready(source_digest)
    old = time.time() - 7200
    source_dir = store.source_dir(source_digest)
    backdate(source_dir, old)
    backdate(source_dir / "complete", old)
    backdate(source_dir / "manifest.json", old)
    protected = clean_store(store, all=True, recent_grace=0)
    assert source_digest not in {
        entry.name for entry in protected.removed if entry.kind == "snapshot"
    }
    assert any(
        entry.kind == "snapshot" and entry.name == source_digest
        for entry in protected.skipped
    )
    handle.close()
    manager.close()
    cleaned = clean_store(store, all=True, recent_grace=0)
    assert any(
        entry.kind == "snapshot" and entry.name == source_digest
        for entry in cleaned.removed
    )

    manager2 = RuntimeManager()
    handle2 = RuntimeHandle(manager2, spec, WorkspaceSpec(root=project))
    runtime = handle2.prepare(target=remote)
    assert runtime.environment.key == expected_key
    assert handle2._job_lease is not None
    lease_record = handle2._job_lease.record
    assert expected_key in lease_record["envs"]
    assert runtime.workspace.digest in lease_record["sources"]
    handle2.close()
    manager2.close()

    existing_spec = EnvironmentSpec(
        name="existing",
        provider="existing",
        root=project,
        store=store_root,
    )
    existing_manager = RuntimeManager()
    existing_handle = RuntimeHandle(
        existing_manager,
        existing_spec,
        WorkspaceSpec(root=project, sync="snapshot"),
    )
    existing_lease = existing_handle.pin()
    assert existing_lease is not None
    assert not existing_lease.record["envs"]
    assert existing_lease.record["sources"]
    existing_handle.close()
    existing_manager.close()


def test_clean_protects_cache_from_active_prepare_and_uses_max_mtime(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    store_root = tmp_path / "store"
    store = LocalDirectoryStore(store_root)
    store.ensure()
    cache_dir = store.root / "cache" / "uv"
    cache_dir.mkdir(parents=True, exist_ok=True)
    (cache_dir / "blob").write_text("cached", encoding="utf-8")
    old = time.time() - 7200
    (cache_dir / "blob").write_text("cached", encoding="utf-8")
    backdate(cache_dir / "blob", old)
    backdate(cache_dir, old)

    provider = FakeProvider()
    provider.release.clear()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    spec = EnvironmentSpec(
        name="race",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock-cache",
        manifest_digest="manifest-cache",
    )
    manager = RuntimeManager()
    errors: list[BaseException] = []

    def prepare() -> None:
        try:
            manager.ensure_runtime(spec, WorkspaceSpec(root=project))
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    thread = threading.Thread(target=prepare)
    thread.start()
    try:
        assert provider.started.wait(timeout=5.0)
        protected = clean_store(store, all=True, include_cache=True, recent_grace=0)
        assert cache_dir.is_dir()
        assert any(
            entry.kind == "cache"
            and entry.name == "cache/uv"
            and entry.reason == "active lease or preparation"
            for entry in protected.skipped
        )
    finally:
        provider.release.set()
        thread.join(timeout=10.0)
    assert not errors
    manager.close()
    removed = clean_store(store, all=True, include_cache=True, recent_grace=0)
    assert not cache_dir.exists()
    assert any(
        entry.kind == "cache" and entry.name == "cache/uv" for entry in removed.removed
    )

    recent_dir = store.root / "cache" / "pixi"
    recent_dir.mkdir(parents=True, exist_ok=True)
    nested = recent_dir / "nested-file"
    nested.write_text("fresh", encoding="utf-8")
    backdate(recent_dir, old)
    recent = clean_store(
        store, all=True, include_cache=True, recent_grace=60.0, dry_run=True
    )
    assert recent_dir.is_dir()
    assert any(
        entry.kind == "cache"
        and entry.name == "cache/pixi"
        and entry.reason == "recently active"
        for entry in recent.skipped
    )


def test_redaction_is_centralized_for_text_env_logs_and_manager_errors(
    tmp_path, monkeypatch
):
    text = redact_text(
        "https://user:secret@example.test/x?api_key=abc&access_token=def"
        "&X-Amz-Signature=sig --password=hidden --token other"
    )
    for secret in ("user:secret", "abc", "def", "sig", "hidden", "other"):
        assert secret not in text
    environment = redact_environment(
        {
            "API_TOKEN": "a",
            "MY_SECRET": "b",
            "DB_PASSWORD": "c",
            "COOKIE": "d",
            "SIGNING_KEY": "e",
            "NORMAL": "https://u:p@h/x?api_key=q",
        }
    )
    assert environment["API_TOKEN"] == "***"
    assert environment["MY_SECRET"] == "***"
    assert environment["DB_PASSWORD"] == "***"
    assert environment["COOKIE"] == "***"
    assert environment["SIGNING_KEY"] == "***"
    assert "u:p" not in environment["NORMAL"]
    assert "api_key=q" not in environment["NORMAL"]

    log = tmp_path / "note.log"
    append_log(log, "failed --password=hidden ?api_key=abc https://u:p@h")
    logged = log.read_text(encoding="utf-8")
    for secret in ("hidden", "abc", "u:p"):
        assert secret not in logged

    project = tmp_path / "project"
    project.mkdir()
    provider = FakeProvider()

    def boom(*args, **kwargs):
        del args, kwargs
        msg = "failed --token topsecret ?api_key=abc https://u:p@h"
        raise RuntimeError(msg)

    provider.prepare = boom
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        store=tmp_path / "store",
        lock_digest="lock",
        manifest_digest="manifest",
    )
    manager = RuntimeManager()
    key = manager.environment_key(spec, local_target_platform())
    with pytest.raises(ProvisioningError) as exc_info:
        manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    manager.close()
    error_text = str(exc_info.value)
    log_text = (tmp_path / "store" / "logs" / f"{key}.log").read_text(encoding="utf-8")
    for secret in ("topsecret", "abc", "u:p"):
        assert secret not in error_text
        assert secret not in log_text


def test_config_loading_honors_named_executors_policies_and_legacy_dask(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    pyproject = project / "pyproject.toml"
    base = pyproject.read_text(encoding="utf-8")
    pyproject.write_text(
        base
        + """
[tool.pytask.ini_options.executors.local]
type = "threads"

[tool.pytask.ini_options.executors.cloud]
type = "coiled"
environment = "auto"
""",
        encoding="utf-8",
    )
    config = load_environment_config(project)
    named = config.config["_named_executors"]
    assert "local" in named
    assert "cloud" in named
    assert "environment" not in named["cloud"]

    pyproject.write_text(
        base
        + """
[tool.pytask.ini_options.executors.cloud]
type = "coiled"
environment = "demo"
""",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="manages its own environment"):
        load_environment_config(project)

    pyproject.write_text(
        base
        + """
[tool.pytask.ini_options.executors.compute]
type = "dask"
""",
        encoding="utf-8",
    )
    dask_config = load_environment_config(project)
    assert management_module._project_requires_distributed(dask_config)

    legacy_project = tmp_path / "legacy"
    legacy_project.mkdir()
    (legacy_project / "pyproject.toml").write_text(
        """\
[tool.pytask.ini_options]
parallel_backend = "dask"
""",
        encoding="utf-8",
    )
    legacy_config = load_environment_config(legacy_project)
    assert management_module._project_requires_distributed(legacy_config)


def test_manager_cache_hit_rejects_deleted_path_prefix(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "task.py").write_text("VALUE = 1\n", encoding="utf-8")
    provider = FakeProvider(path_prefix=True)
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    spec = EnvironmentSpec(
        name="test",
        provider="uv",
        root=project,
        store=tmp_path / "store",
        lock_digest="lock",
        manifest_digest="manifest",
    )
    first_manager = RuntimeManager()
    first = first_manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    prefix = first.environment.path_prefixes[0]
    assert prefix.is_dir()
    shutil.rmtree(prefix)
    assert not prefix.exists()
    first_manager.close()

    second_manager = RuntimeManager()
    second = second_manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    second_manager.close()
    assert second.environment.path_prefixes[0].is_dir()
    assert sum(call["action"] == "prepare" for call in provider.calls) == 2


def test_clean_reports_reap_failures_and_removes_abandoned_lease_tombstones(
    tmp_path, monkeypatch
):
    store = make_store(tmp_path)
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    data = json.loads(lease.path.read_text(encoding="utf-8"))
    data.update(pid=999_999_999, host=socket.gethostname(), updated=1.0)
    lease.path.write_text(json.dumps(data), encoding="utf-8")
    tombstone = store.leases_dir / ".dead.json.stale-1"
    tombstone.write_text("{}", encoding="utf-8")
    dry = clean_store(store, dry_run=True)
    assert any(
        entry.kind == "lease"
        and entry.name == tombstone.name
        and entry.reason == "abandoned lease tombstone"
        for entry in dry.removed
    )
    assert tombstone.exists()

    monkeypatch.setattr(store, "reap_stale_leases", lambda **kwargs: [])
    report = clean_store(store, dry_run=False)
    assert lease.path.exists()
    assert not any(
        entry.kind == "lease" and entry.name == lease.token for entry in report.removed
    )
    assert any(
        entry.kind == "lease"
        and entry.name == lease.token
        and entry.reason == "still active"
        for entry in report.skipped
    )
    monkeypatch.undo()
    cleaned = clean_store(store, dry_run=False)
    assert not tombstone.exists()
    assert any(
        entry.kind == "lease" and entry.name == tombstone.name
        for entry in cleaned.removed
    )


def test_clean_rejects_direct_symlinks_under_envs_and_sources(tmp_path):
    store = make_store(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    sentinel = outside / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    env_link = store.envs_dir / "evil"
    source_link = store.sources_dir / ("a" * 64)
    try:
        env_link.symlink_to(outside, target_is_directory=True)
        source_link.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are not available")
    with pytest.raises(ProvisioningError) as exc_info:
        store.env_dir("evil")
    assert exc_info.value.code == "PYTASK-STORE-306"
    with pytest.raises(ProvisioningError):
        store.remove_env("evil")
    with pytest.raises(ProvisioningError) as source_exc:
        store.source_dir("a" * 64)
    assert source_exc.value.code == "PYTASK-STORE-306"
    report = clean_store(store, dry_run=True)
    assert any(
        entry.kind == "environment"
        and entry.name == "evil"
        and entry.reason == "unsafe entry"
        for entry in report.skipped
    )
    assert sentinel.exists()


def test_clean_protects_tmp_with_lock_and_active_lease(tmp_path):
    store = make_store(tmp_path)
    scratch = store.tmp_dir / "scratch"
    scratch.write_text("temp", encoding="utf-8")
    lock_key = management_module._lock_key("tmp", "scratch")
    with store.lock(lock_key, timeout=1.0):
        report = clean_store(
            store,
            all=True,
            include_envs=False,
            include_sources=False,
            include_logs=False,
            recent_grace=0,
        )
        assert scratch.exists()
        assert any(
            entry.kind == "temporary"
            and entry.name == "scratch"
            and entry.reason == "locked"
            for entry in report.skipped
        )
    lease = store.acquire_lease(kind="job", heartbeat=False)
    try:
        report2 = clean_store(
            store,
            all=True,
            include_envs=False,
            include_sources=False,
            include_logs=False,
            recent_grace=0,
        )
        assert scratch.exists()
        assert any(
            entry.kind == "temporary"
            and entry.name == "scratch"
            and entry.reason == "active lease"
            for entry in report2.skipped
        )
    finally:
        lease.release()


def test_lock_staleness_uses_injected_clock_and_now(tmp_path):
    store = make_store(tmp_path)
    key = "remote"
    lock_dir = store.lock_path(key)
    lock_dir.mkdir()
    (lock_dir / "owner.json").write_text(
        json.dumps(
            {
                "pid": 424242,
                "host": "elsewhere.invalid",
                "created": 1000.0,
                "token": "token",
            }
        ),
        encoding="utf-8",
    )
    assert store.lock_is_active(key, now=1000.5)
    assert not store.lock_is_active(key, now=1100.0)
    clock = [1000.0]
    clock_store = LocalDirectoryStore(tmp_path / "store2", clock=lambda: clock[0])
    clock_store.ensure()
    lock_dir2 = clock_store.lock_path(key)
    lock_dir2.mkdir()
    (lock_dir2 / "owner.json").write_text(
        json.dumps(
            {
                "pid": 424242,
                "host": "elsewhere.invalid",
                "created": 1000.0,
                "token": "token",
            }
        ),
        encoding="utf-8",
    )
    assert clock_store.lock_is_active(key)
    clock[0] = 1100.0
    assert not clock_store.lock_is_active(key)


def test_pid_reuse_records_and_detects_process_start_token(tmp_path):
    store = make_store(tmp_path)
    from pytask_parallel.environments import store as store_module

    token = store_module._process_start_token(os.getpid())
    if token is None:
        pytest.skip("process start token unavailable on this platform")
    lease = store.acquire_lease(kind="job", heartbeat=False, ttl=1.0)
    data = json.loads(lease.path.read_text(encoding="utf-8"))
    assert data["pid_start"] == token
    data.update(updated=1.0, pid=os.getpid(), pid_start="bogus")
    lease.path.write_text(json.dumps(data), encoding="utf-8")
    info = next(
        item for item in store.list_leases(now=1000.0) if item.token == lease.token
    )
    assert info.stale

    key = "reused"
    lock_dir = store.lock_path(key)
    lock_dir.mkdir()
    owner = {
        "pid": os.getpid(),
        "pid_start": "bogus",
        "host": socket.gethostname(),
        "created": time.time(),
        "token": "live",
    }
    (lock_dir / "owner.json").write_text(json.dumps(owner), encoding="utf-8")
    assert not store.lock_is_active(key)
    with store.lock(key, timeout=1.0) as _:
        assert store.lock_is_active(key, now=time.time() + 1)
    assert not lock_dir.exists()


def test_prepare_success_does_not_retain_pre_prepare_issues(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    spec = config.environments["demo"]
    provider = FakeProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    manager = RuntimeManager()
    target = local_target_platform()
    key = manager.environment_key(spec.with_target(target), target)
    store = LocalDirectoryStore(spec.store)
    store.write_env_metadata(key, {"provider": "broken"})
    store.mark_env_ready(key)

    report = prepare_environments(config, ["demo"])
    assert report.ok
    entry = report.entries[0]
    assert entry.status == "ready"
    assert entry.error is None
    assert entry.issues == ()


def test_snapshot_manifest_rejects_backslash_and_path_escape(tmp_path):
    digest = "a" * 64
    snapshot = tmp_path / "sources" / digest
    snapshot.mkdir(parents=True)
    (snapshot / "tree").mkdir()
    (snapshot / "manifest.json").write_text(
        json.dumps(
            {
                "entries": [
                    {
                        "path": "..\\..\\outside.txt",
                        "type": "file",
                        "size": 0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    issues, _entries, _size = management_module._verify_source_snapshot(
        snapshot, digest, verify_hashes=False
    )
    assert any("unsafe path" in issue for issue in issues)


def test_validation_rejects_extra_uv_launch_arguments(tmp_path):
    env_dir = tmp_path / "env"
    bin_dir = env_dir / "bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text("", encoding="utf-8")
    prepared = PreparedEnvironment(
        key="key",
        provider="uv",
        root=env_dir,
        executable=python,
        launch_prefix=(str(python), "-c", "import os"),
        path_prefixes=(bin_dir,),
        source_roots=(".",),
    )
    issues = management_module.validate_prepared_environment(prepared, env_dir)
    assert any("only the interpreter" in issue for issue in issues)


def test_doctor_diagnostic_json_redacts_configuration_errors():
    check = management_module.DiagnosticCheck(
        "config",
        "error",
        "failed --password supersecret https://u:p@example.test/x#access_token=hidden",
    )
    payload = json.dumps(check.to_dict())
    assert "supersecret" not in payload
    assert "hidden" not in payload
    assert "u:p" not in payload


def test_management_config_registers_isolated_environment_policy(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    (project / "pyproject.toml").write_text(
        """\
[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "uv"

[tool.pytask.ini_options.executors.iso]
type = "isolated"
environment = "project"

[tool.pytask.ini_options.executors.iso-auto]
type = "isolated"
environment = "auto"
""",
        encoding="utf-8",
    )
    config = load_environment_config(project)
    assert config.config["_named_executors"]["iso"]["environment"] == "project"
    assert config.config["_named_executors"]["iso-auto"]["environment"] == "auto"


def test_clean_dry_run_protects_temporary_entries_with_other_locks(tmp_path):
    store = make_store(tmp_path)
    scratch = store.tmp_dir / "scratch-dry"
    scratch.write_text("temp", encoding="utf-8")
    unrelated = store.lock_path("other-preparation")
    unrelated.mkdir()
    (unrelated / "owner.json").write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "host": socket.gethostname(),
                "created": time.time(),
                "token": "live",
            }
        ),
        encoding="utf-8",
    )
    dry = clean_store(
        store,
        all=True,
        include_envs=False,
        include_sources=False,
        include_logs=False,
        dry_run=True,
        recent_grace=0,
    )
    assert scratch not in dry.removed_paths
    assert any(
        entry.kind == "temporary"
        and entry.name == "scratch-dry"
        and entry.reason == "locked"
        for entry in dry.skipped
    )


def test_validation_uv_base_interpreter_requires_exact_bin_path(tmp_path):
    env_dir = tmp_path / "envs" / "key"
    env_root = env_dir / "env"
    bin_dir = env_root / "bin"
    other_dir = env_root / "other"
    bin_dir.mkdir(parents=True)
    other_dir.mkdir()
    base_python = tmp_path / "base-python"
    base_python.write_text("", encoding="utf-8")
    python = bin_dir / "python"
    try:
        python.symlink_to(base_python)
    except OSError:
        pytest.skip("symlinks are not available")

    prepared = PreparedEnvironment(
        key="key",
        provider="uv",
        root=env_root,
        executable=python,
        launch_prefix=(str(python),),
        path_prefixes=(bin_dir,),
        source_roots=(".",),
        metadata={"base_interpreter": str(base_python.resolve())},
    )
    assert management_module.validate_prepared_environment(prepared, env_dir) == []

    alias = other_dir / "python"
    try:
        alias.symlink_to(base_python)
    except OSError:
        pytest.skip("symlinks are not available")
    aliased = replace(prepared, executable=alias, launch_prefix=(str(alias),))
    issues = management_module.validate_prepared_environment(aliased, env_dir)
    assert any("points outside" in issue for issue in issues)


def test_management_store_override_rejects_project_root(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)

    with pytest.raises(ValueError, match="dedicated subdirectory"):
        prepare_environments(config, ["demo"], store_root=project, dry_run=True)
    with pytest.raises(ValueError, match="dedicated subdirectory"):
        inspect_environment("demo", config, store_root=project)
    with pytest.raises(ValueError, match="dedicated subdirectory"):
        run_doctor(config, store_root=project, probes=False)


def test_prepare_and_doctor_use_injected_now_for_validation(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    spec = config.environments["demo"]
    target = local_target_platform(spec.python)
    key = RuntimeManager().environment_key(spec.with_target(target), target)
    store = LocalDirectoryStore(spec.store)
    make_env(store, key)

    seen_prepare: list[float | None] = []
    original_inspect = management_module._inspect_environment_entry

    def spy_inspect(store, key, **kwargs):
        seen_prepare.append(kwargs.get("now"))
        return original_inspect(store, key, **kwargs)

    monkeypatch.setattr(management_module, "_inspect_environment_entry", spy_inspect)
    report = prepare_environments(config, ["demo"], dry_run=True, now=1234.5)
    assert report.entries[0].status == "ready"
    assert seen_prepare
    assert all(value == 1234.5 for value in seen_prepare)

    seen_doctor: list[float | None] = []

    def spy_doctor(store, key, **kwargs):
        seen_doctor.append(kwargs.get("now"))
        return original_inspect(store, key, **kwargs)

    monkeypatch.setattr(management_module, "_inspect_environment_entry", spy_doctor)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool == "uv" else None,
    )
    run_doctor(config, probes=False, now=2345.5)
    assert seen_doctor
    assert all(value == 2345.5 for value in seen_doctor)


def test_management_config_loads_dask_ssh_executor_policies(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    pyproject = project / "pyproject.toml"
    pyproject.write_text(
        pyproject.read_text(encoding="utf-8")
        + """
[tool.pytask.ini_options.environments.project]
type = "uv"

[tool.pytask.ini_options.executors.cluster]
type = "dask"
environment = "project"

[tool.pytask.ini_options.executors.cluster.deployment]
type = "ssh"
hosts = ["worker.example"]

[tool.pytask.ini_options.executors.legacy]
type = "dask-ssh"
environment = "auto"
""",
        encoding="utf-8",
    )
    config = load_environment_config(project)
    assert config.config["_named_executors"]["cluster"]["environment"] == "project"
    assert config.config["_named_executors"]["legacy"]["environment"] == "auto"
    assert management_module._project_requires_distributed(config)


def test_doctor_reports_store_inventory_validation_errors(tmp_path, monkeypatch):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    monkeypatch.setattr(
        management_module.shutil,
        "which",
        lambda tool: f"/fake/{tool}" if tool == "uv" else None,
    )

    def fail_inventory(*_args, **_kwargs):
        msg = "PYTASK-STORE-300"
        raise ProvisioningError(
            msg,
            "Store root is invalid.",
            phase="store",
            remediation="Fix the store root.",
        )

    LocalDirectoryStore(config.environments["demo"].store).ensure()
    monkeypatch.setattr(management_module, "list_inventory", fail_inventory)
    report = run_doctor(config, probes=False)
    assert not report.healthy
    check = next(item for item in report.checks if item.name == "store.inventory")
    assert check.status == "error"
    assert "Store root is invalid." in check.message


def test_validation_rejects_image_without_launch_prefix(tmp_path):
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    prepared = PreparedEnvironment(
        key="key",
        provider="image",
        root=env_dir,
        executable=None,
        launch_prefix=(),
        path_prefixes=(),
        source_roots=(),
    )
    issues = management_module.validate_prepared_environment(prepared, env_dir)
    assert "launch prefix is missing" in issues


def test_inventory_entry_metadata_redacts_secrets(tmp_path):
    store = make_store(tmp_path)
    make_env(
        store,
        "secret-env",
        environment={"VIRTUAL_ENV": "env", "API_TOKEN": "super-secret"},
    )
    entry = next(
        item for item in list_inventory(store).environments if item.key == "secret-env"
    )
    assert entry.metadata["environment"]["API_TOKEN"] == "***"
    assert "super-secret" not in repr(entry)
    assert "super-secret" not in repr(entry.metadata)


def test_store_path_rejects_simulated_reparse_component(tmp_path, monkeypatch):
    from pytask_parallel.environments import validation as validation_module

    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.setattr(
        validation_module,
        "_is_link_like",
        lambda path: Path(path).name == "linked",
    )
    with pytest.raises(ValueError, match="must not contain symlinks"):
        validation_module.resolve_store_path("linked/store", project)


def test_snapshot_integrity_rejects_unsupported_schema_types_and_links(
    tmp_path, monkeypatch
):
    store = make_store(tmp_path)
    project = tmp_path / "project"
    snapshot = make_snapshot(store, project)
    source_dir = store.sources_dir / snapshot.digest
    manifest_path = source_dir / "manifest.json"
    original = json.loads(manifest_path.read_text(encoding="utf-8"))

    bad_schema = json.loads(json.dumps(original))
    bad_schema["schema_version"] = 999
    manifest_path.write_text(json.dumps(bad_schema), encoding="utf-8")
    issues, _count, _size = management_module._verify_source_snapshot(
        source_dir, snapshot.digest, verify_hashes=False
    )
    assert any("schema version" in issue for issue in issues)

    bad_type = json.loads(json.dumps(original))
    bad_type["entries"][0]["type"] = "fifo"
    manifest_path.write_text(json.dumps(bad_type), encoding="utf-8")
    issues, _count, _size = management_module._verify_source_snapshot(
        source_dir, snapshot.digest, verify_hashes=False
    )
    assert any("unsupported snapshot entry type" in issue for issue in issues)
    manifest_path.write_text(json.dumps(original), encoding="utf-8")

    original_is_link = management_module._is_link_like
    for relative, expected in (
        ("manifest.json", "manifest is a symlink"),
        ("snapshot.tar.gz", "archive is a symlink"),
        ("tree", "tree is a symlink"),
    ):
        target = source_dir / relative
        monkeypatch.setattr(
            management_module,
            "_is_link_like",
            lambda path, target=target: Path(path) == target or original_is_link(path),
        )
        issues, _count, _size = management_module._verify_source_snapshot(
            source_dir, snapshot.digest, verify_hashes=False
        )
        assert any(expected in issue for issue in issues)
        monkeypatch.setattr(management_module, "_is_link_like", original_is_link)

    extra_dir = source_dir / "tree" / "linked-dir"
    extra_dir.mkdir()
    (extra_dir / "nested.txt").write_text("nested", encoding="utf-8")
    monkeypatch.setattr(
        management_module,
        "_is_link_like",
        lambda path: Path(path) == extra_dir or original_is_link(path),
    )
    issues, _count, _size = management_module._verify_source_snapshot(
        source_dir, snapshot.digest, verify_hashes=False
    )
    joined = "; ".join(issues)
    assert "linked-dir" in joined
    assert "linked-dir/nested.txt" not in joined


def test_environment_artifact_links_and_marker_schema_are_rejected(
    tmp_path, monkeypatch
):
    from pytask_parallel.environments import store as store_module

    store = make_store(tmp_path)
    make_env(store, "linked")
    env_dir = store.env_dir("linked")
    marker = env_dir / "complete"
    original_stat_is_link = store_module._stat_is_link
    monkeypatch.setattr(
        store_module,
        "_stat_is_link",
        lambda info: (
            (info.st_mode & 0o170000) == 0o100000 or original_stat_is_link(info)
        ),
    )
    assert not store.env_ready("linked")
    with pytest.raises(ProvisioningError, match="is a link"):
        store.read_env_metadata("linked")
    monkeypatch.setattr(store_module, "_stat_is_link", original_stat_is_link)

    entry = management_module._inspect_environment_entry(
        store, "linked", lease_env_tokens={}
    )
    assert entry.status == "ready"
    marker.write_text(json.dumps({"key": "linked", "schema": 99}), encoding="utf-8")
    entry = management_module._inspect_environment_entry(
        store, "linked", lease_env_tokens={}
    )
    assert not entry.ready
    assert entry.status == "partial"


def test_prepare_cleanup_failure_preserves_original_provisioning_error(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    store_root = tmp_path / "store"

    class LockedFailureProvider(FakeProvider):
        def prepare(self, spec, target, *, key, store, log, **kwargs):
            del spec, target, kwargs
            env_root = store.env_dir(key) / "env"
            env_root.mkdir(parents=True, exist_ok=True)
            locked = env_root / "locked.txt"
            locked.write_text("locked", encoding="utf-8")
            self.locked = locked
            msg = "original failure"
            raise ProvisioningError(
                "PYTASK-ENV-130",
                msg,
                phase="prepare",
                log_path=log,
            )

    provider = LockedFailureProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    original_unlink = Path.unlink

    def failing_unlink(self, *args, **kwargs):
        if self == getattr(provider, "locked", None):
            msg = "locked file"
            raise PermissionError(msg)
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", failing_unlink)
    spec = EnvironmentSpec(
        name="locked",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock",
        manifest_digest="manifest",
    )
    manager = RuntimeManager()
    try:
        with pytest.raises(ProvisioningError) as excinfo:
            manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    finally:
        manager.close()
    assert excinfo.value.code == "PYTASK-ENV-130"
    assert "original failure" in str(excinfo.value)
    log_text = next((store_root / "logs").glob("*.log")).read_text(encoding="utf-8")
    assert "cleanup failed" in log_text
    assert "locked file" in log_text
    assert provider.locked.exists()


def test_prepare_cleanup_failure_in_check_preserves_validation_error(
    tmp_path, monkeypatch
):
    project = tmp_path / "project"
    project.mkdir()
    store_root = tmp_path / "store"

    class InvalidProvider(FakeProvider):
        def prepare(self, spec, target, *, key, store, log, **kwargs):
            del spec, target, kwargs
            env_root = store.env_dir(key) / "env"
            bin_dir = env_root / "bin"
            bin_dir.mkdir(parents=True, exist_ok=True)
            locked = env_root / "locked.txt"
            locked.write_text("locked", encoding="utf-8")
            self.locked = locked
            return PreparedEnvironment(
                key=key,
                provider="uv",
                root=env_root,
                executable=bin_dir / "python",
                launch_prefix=(str(bin_dir / "python"),),
                path_prefixes=(bin_dir,),
                source_roots=(".",),
            )

    provider = InvalidProvider()
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    original_unlink = Path.unlink

    def failing_unlink(self, *args, **kwargs):
        if self == getattr(provider, "locked", None):
            msg = "locked file"
            raise PermissionError(msg)
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", failing_unlink)
    spec = EnvironmentSpec(
        name="invalid",
        provider="uv",
        root=project,
        store=store_root,
        lock_digest="lock",
        manifest_digest="manifest",
    )
    manager = RuntimeManager()
    try:
        with pytest.raises(ProvisioningError) as excinfo:
            manager.ensure_runtime(spec, WorkspaceSpec(root=project))
    finally:
        manager.close()
    assert excinfo.value.code == "PYTASK-ENV-140"
    assert "cleanup failed" in str(excinfo.value)
    assert "locked file" in str(excinfo.value)


def test_prepare_environments_propagates_ambiguous_lockfiles(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options]\n", encoding="utf-8"
    )
    (project / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    (project / "pixi.lock").write_text("version = 7\n", encoding="utf-8")
    with pytest.raises(ProvisioningError) as excinfo:
        prepare_environments(project, dry_run=True)
    assert excinfo.value.code == "PYTASK-ENV-101"
    assert "both uv.lock and pixi.lock" in str(excinfo.value)

    empty_project = tmp_path / "empty"
    empty_project.mkdir()
    (empty_project / "pyproject.toml").write_text(
        "[tool.pytask.ini_options]\n", encoding="utf-8"
    )
    report = prepare_environments(empty_project, dry_run=True)
    assert report.ok
    assert report.entries == ()


def test_clean_skips_cache_and_tmp_while_writer_maintenance_lock_held(tmp_path):
    store = make_store(tmp_path)
    old = time.time() - 7200
    cache_dir = store.root / "cache" / "uv"
    cache_blob = cache_dir / "blob"
    cache_blob.write_text("cached", encoding="utf-8")
    backdate(cache_blob, old)
    backdate(cache_dir, old)
    scratch = store.tmp_dir / "scratch.bin"
    scratch.write_text("scratch", encoding="utf-8")
    backdate(scratch, old)

    with store.maintenance_locks():
        dry = clean_store(
            store,
            all=True,
            include_cache=True,
            include_tmp=True,
            recent_grace=0,
            dry_run=True,
        )
        assert cache_blob.exists()
        assert scratch.exists()
        assert any(
            entry.kind == "cache"
            and entry.name == "cache/uv"
            and entry.reason == "locked"
            for entry in dry.skipped
        )
        report = clean_store(
            store,
            all=True,
            include_cache=True,
            include_tmp=True,
            recent_grace=0,
        )
    assert cache_blob.exists()
    assert scratch.exists()
    assert any(
        entry.kind == "cache" and entry.name == "cache/uv" and entry.reason == "locked"
        for entry in report.skipped
    )
    assert any(
        entry.kind == "temporary"
        and entry.name == "scratch.bin"
        and entry.reason == "locked"
        for entry in report.skipped
    )

    cleaned = clean_store(
        store,
        all=True,
        include_cache=True,
        include_tmp=True,
        recent_grace=0,
    )
    assert not cache_blob.exists()
    assert not scratch.exists()
    assert cleaned.ok
    shutil.rmtree(store.root / "cache")
    store.ensure()
    assert (store.root / "cache" / "uv").is_dir()
    assert (store.root / "cache" / "pixi").is_dir()


def test_public_redaction_covers_repr_to_dict_quoted_values_and_new_patterns(
    tmp_path, monkeypatch
):
    store = make_store(tmp_path)
    lease = store.acquire_lease(
        kind="job",
        label="--password 'two words' https://u:p@example.test/x?api_key=q",
        heartbeat=False,
    )
    try:
        info = store.list_leases()[0]
        payload = json.dumps(info.to_dict())
        for secret in ("two words", "u:p", "api_key=q"):
            assert secret not in payload
    finally:
        lease.release()

    report = management_module.CleanReport(
        root=tmp_path,
        dry_run=False,
        removed=(),
        skipped=(),
        freed_bytes=0,
        remaining_bytes=0,
        generated_at=0.0,
        errors=("failed --password 'two words' DB_PASSWORD=hidden",),
    )
    assert "two words" not in json.dumps(report.to_dict())
    assert "hidden" not in json.dumps(report.to_dict())

    text = redact_text(
        "failed --password 'two words' DB_PASSWORD='secret value' "
        "PGPASSWORD=pg-secret MYSQL_PWD=mysql-secret API_PASSPHRASE=pass-secret "
        "DB_CREDENTIALS=cred-secret https://u:p@example.test/x?token='my token'"
    )
    for secret in (
        "two words",
        "secret value",
        "pg-secret",
        "mysql-secret",
        "pass-secret",
        "cred-secret",
        "u:p",
        "my token",
    ):
        assert secret not in text
    environment = redact_environment(
        {
            "PGPASSWORD": "a",
            "MYSQL_PWD": "b",
            "API_PASSPHRASE": "c",
            "DB_CREDENTIALS": "d",
        }
    )
    assert set(environment.values()) == {"***"}

    project = tmp_path / "project"
    write_uv_project(project)
    provider = FakeProvider(
        environment={
            "VIRTUAL_ENV": "env",
            "PGPASSWORD": "pg-secret",
            "MYSQL_PWD": "mysql-secret",
            "API_PASSPHRASE": "pass-secret",
            "DB_CREDENTIALS": "cred-secret",
        }
    )
    monkeypatch.setattr(manager_module, "provider_for", lambda name: provider)
    monkeypatch.setattr(management_module, "provider_for", lambda name: provider)
    prepared = prepare_environments(project, ["demo"])
    entry = prepared.entries[0]
    for secret in ("pg-secret", "mysql-secret", "pass-secret", "cred-secret"):
        assert secret not in repr(entry)
        assert secret not in repr(entry.metadata)
        assert secret not in json.dumps(entry.to_dict())
        assert secret not in json.dumps(prepared.to_dict())


def test_activation_and_probe_argv_redaction_is_stateful(tmp_path):
    prepared = PreparedEnvironment(
        key="key",
        provider="existing",
        root=tmp_path,
        launch_prefix=("/usr/bin/python", "--password", "top secret"),
        source_roots=(".",),
    )
    workspace = PreparedWorkspace(
        digest="",
        root=tmp_path,
        source_map={str(tmp_path): str(tmp_path)},
    )
    summary, issues = management_module._activation_summary(prepared, workspace)
    assert not issues
    assert summary is not None
    assert "top secret" not in json.dumps(summary)
    assert summary["argv_prefix"][-1] == "***"

    class ProbeRunner:
        def run(self, argv, **kwargs):
            del argv, kwargs
            return CommandResult(0, "pytask-parallel-probe-ok")

    probe = probe_environment(prepared, workspace, runner=ProbeRunner())
    assert probe.ok
    assert "top secret" not in json.dumps(probe.to_dict())


def test_read_only_inspection_and_dry_runs_do_not_mutate_store(tmp_path):
    project = tmp_path / "project"
    write_uv_project(project)
    config = load_environment_config(project)
    store = LocalDirectoryStore(config.environments["demo"].store)
    store.ensure()
    make_env(store, "existing-key")

    def tree_state(root: Path):
        return {
            str(path.relative_to(root)): (path.is_dir(), path.stat().st_size)
            for path in sorted(root.rglob("*"))
        }

    before = tree_state(store.root)
    list_inventory(store)
    inspect_environment("existing-key", config)
    prepare_environments(config, ["demo"], dry_run=True)
    clean_store(store, dry_run=True)
    clean_store(store, all=True, include_cache=True, dry_run=True)
    assert tree_state(store.root) == before
    assert not (store.locks_dir / ".guard").exists()


def test_validation_requires_fixed_image_launch_prefix_shape(tmp_path):
    env_dir = tmp_path / "envs" / "key"
    env_dir.mkdir(parents=True)
    image = env_dir / "image.sif"
    image.write_text("image", encoding="utf-8")
    prepared = PreparedEnvironment(
        key="key",
        provider="image",
        root=image,
        launch_prefix=("apptainer", "exec", str(image), "python"),
        source_roots=(),
    )
    assert (
        management_module.validate_prepared_environment(prepared, env_dir.parent) == []
    )
    cases = [
        (
            ("apptainer", "exec", str(image)),
            "must be '<runtime> exec <image> python'",
        ),
        (("apptainer", "run", str(image), "python"), "action must be 'exec'"),
        (
            ("apptainer", "exec", str(env_dir / "other.sif"), "python"),
            "resolve to the prepared root",
        ),
        (("apptainer", "exec", str(image), "bash"), "invoke 'python'"),
    ]
    for prefix, expected in cases:
        issues = management_module.validate_prepared_environment(
            replace(prepared, launch_prefix=prefix), env_dir.parent
        )
        assert any(expected in issue for issue in issues)


def test_replace_spec_store_is_exported_from_public_environments_package(tmp_path):
    from pytask_parallel import environments
    from pytask_parallel.environments.management import replace_spec_store

    assert environments.replace_spec_store is replace_spec_store
    assert "replace_spec_store" in environments.__all__
    spec = EnvironmentSpec(name="demo", provider="uv", root=tmp_path)
    override = tmp_path / "override"
    replaced = environments.replace_spec_store(spec, override)
    assert replaced.store == override
    assert replaced.name == spec.name
    assert replaced.provider == spec.provider
