"""Opt-in live tests for ``pytask env`` against a real uv project/store.

Skipped unless ``PYTASK_LIVE_UV=1`` and the ``uv`` executable is available.
The test project has no third-party dependencies, so after ``uv lock`` all
preparation and cleanup steps run offline through the real uv provider.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any
from typing import cast

import pytest

LIVE_ENABLED = (
    os.environ.get("PYTASK_LIVE_UV", "").strip().lower() in {"1", "true", "yes"}
    and shutil.which("uv") is not None
)

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(
        not LIVE_ENABLED,
        reason="set PYTASK_LIVE_UV=1 with uv on PATH to run live environment tests",
    ),
]


def _run(
    root: Path, *args: str, timeout: float = 120.0
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "pytask", *args],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
        env={**os.environ, "PYTHONUTF8": "1"},
    )


def _json(completed: subprocess.CompletedProcess[str]) -> dict[str, Any]:
    assert completed.stdout.strip(), (
        f"expected JSON output, got:\nstdout:\n{completed.stdout}\n"
        f"stderr:\n{completed.stderr}"
    )
    return cast("dict[str, Any]", json.loads(completed.stdout))


def test_live_environment_cli_prepare_inspect_doctor_and_clean(  # noqa: PLR0915
    tmp_path: Path,
) -> None:
    (tmp_path / "pyproject.toml").write_text(
        """\
[project]
name = "live-env-cli"
version = "0.1.0"
requires-python = ">=3.11"

[tool.pytask.ini_options.experimental]
execution-engine = true

[tool.pytask.ini_options.environments.project]
type = "uv"
""",
        encoding="utf-8",
    )
    lock = subprocess.run(  # noqa: S603
        [shutil.which("uv") or "uv", "lock"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
        env={**os.environ, "UV_CACHE_DIR": str(tmp_path / "uv-cache")},
    )
    assert lock.returncode == 0, f"uv lock failed:\n{lock.stdout}\n{lock.stderr}"

    dry_run = _run(tmp_path, "env", "prepare", "project", "--dry-run", "--json")
    assert dry_run.returncode == 0, dry_run.stderr
    assert _json(dry_run)["ok"] is True
    store = tmp_path / ".pytask" / "store"
    assert not (store / "envs").exists()

    prepared = _run(tmp_path, "env", "prepare", "project", "--json")
    assert prepared.returncode == 0, prepared.stderr
    payload = _json(prepared)
    assert payload["ok"] is True
    entry = payload["entries"][0]
    assert entry["status"] == "ready"
    assert Path(entry["env_dir"]).is_dir()
    envs = [path for path in (store / "envs").iterdir() if path.is_dir()]
    assert len(envs) == 1

    cached = _run(tmp_path, "env", "prepare", "project", "--json")
    assert cached.returncode == 0, cached.stderr
    assert _json(cached)["ok"] is True
    envs_after = [path for path in (store / "envs").iterdir() if path.is_dir()]
    assert envs_after == envs

    listed = _run(tmp_path, "env", "list", "--json")
    assert listed.returncode == 0, listed.stderr
    listing = _json(listed)
    assert listing["environments"][0]["status"] == "ready"
    assert listing["total_bytes"] > 0

    inspected = _run(tmp_path, "env", "inspect", "project", "--json")
    assert inspected.returncode == 0, inspected.stderr
    detail = _json(inspected)
    assert detail["kind"] == "environment"
    assert detail["status"] == "ready"

    doctor = _run(tmp_path, "env", "doctor", "--no-probes", "--json")
    assert doctor.returncode == 0, doctor.stdout + doctor.stderr
    assert _json(doctor)["healthy"] is True

    corrupt = store / "envs" / "corrupt-entry"
    corrupt.mkdir(parents=True)
    (corrupt / "junk").write_text("junk", encoding="utf-8")
    scratch = store / "tmp" / "stale-entry"
    scratch.mkdir(parents=True)
    (scratch / "junk").write_text("junk", encoding="utf-8")

    dry_clean = _run(tmp_path, "env", "clean", "--dry-run", "--json")
    assert dry_clean.returncode == 0, dry_clean.stderr
    assert corrupt.exists()
    assert scratch.exists()

    cleaned = _run(tmp_path, "env", "clean", "--json")
    assert cleaned.returncode == 0, cleaned.stderr
    result = _json(cleaned)
    assert result["ok"] is True
    assert not corrupt.exists()
    assert not scratch.exists()
    assert envs[0].exists()
