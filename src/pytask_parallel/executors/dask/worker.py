"""Dask worker preload for initializing a pytask runtime before task decoding."""

from __future__ import annotations

import base64
import importlib
import json
import logging
import os
import socket
import sys
import tempfile
import traceback
from contextlib import suppress
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from uuid import uuid4

from pytask_parallel.workers.bootstrap import WorkerBootstrap
from pytask_parallel.workers.bootstrap import initialize_worker
from pytask_parallel.workers.bootstrap import require_runtime

if TYPE_CHECKING:
    from collections.abc import Mapping

BOOTSTRAP_ENV = "PYTASK_DASK_BOOTSTRAP"
PATH_PREFIXES_ENV = "PYTASK_DASK_PATH_PREFIXES"
STATUS_ENV = "PYTASK_DASK_STATUS"
ENV_FILE_ENV = "PYTASK_DASK_ENV_FILE"
PRELOAD_MODULE = "pytask_parallel.executors.dask.worker"
REQUIRED_PACKAGES = ("cloudpickle", "distributed", "pytask", "pytask_parallel")

_BOOTSTRAP_VERSION = 1


def validate_worker_env_entry(key: object, value: object) -> bool:
    """Return whether an environment name/value pair is safe for os.environ."""
    return (
        isinstance(key, str)
        and bool(key)
        and "=" not in key
        and "\x00" not in key
        and isinstance(value, str)
        and "\x00" not in value
    )


def encode_bootstrap(bootstrap: WorkerBootstrap) -> str:
    """Encode a worker bootstrap descriptor for an environment variable."""
    data = {"version": _BOOTSTRAP_VERSION, **asdict(bootstrap)}
    raw = json.dumps(data, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_bootstrap(value: str) -> WorkerBootstrap:
    """Decode and validate a bootstrap descriptor from the worker environment."""
    if not isinstance(value, str) or not value:
        msg = "Missing or empty pytask Dask worker bootstrap descriptor."
        raise ValueError(msg)
    try:
        raw = base64.urlsafe_b64decode(value.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError) as error:
        msg = "Invalid pytask Dask worker bootstrap descriptor."
        raise ValueError(msg) from error
    if not isinstance(data, dict):
        msg = "Invalid pytask Dask worker bootstrap descriptor."
        raise ValueError(msg)  # noqa: TRY004
    version = data.pop("version", None)
    if version != _BOOTSTRAP_VERSION:
        msg = f"Unsupported worker bootstrap version {version!r}."
        raise ValueError(msg)
    try:
        bootstrap = WorkerBootstrap(
            runtime_key=str(data["runtime_key"]),
            import_paths=tuple(str(path) for path in data["import_paths"]),
            source_map={str(key): str(val) for key, val in data["source_map"].items()},
            working_directory=str(data["working_directory"]),
            replace_paths=bool(data.get("replace_paths", False)),
        )
    except (KeyError, TypeError, ValueError, AttributeError) as error:
        msg = "Invalid pytask Dask worker bootstrap descriptor."
        raise ValueError(msg) from error
    return bootstrap


def _worker_address(worker: object) -> str:
    address = getattr(worker, "address", None)
    return str(address) if address is not None else "unknown"


def _write_status(directory: Path | None, payload: Mapping[str, Any]) -> None:
    """Publish one diagnostic file without failing the worker setup."""
    if directory is None or not directory.is_dir():
        return
    safe_host = "".join(
        character if character.isalnum() or character in "-_." else "_"
        for character in socket.gethostname()
    )
    name = f"{safe_host}-{os.getpid()}-{uuid4().hex[:8]}.json"
    temp_path: str | None = None
    try:
        fd, temp_path = tempfile.mkstemp(
            dir=directory, prefix=".status.", suffix=".tmp"
        )
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(dict(payload), stream, sort_keys=True)
        Path(temp_path).replace(directory / name)
    except OSError:
        if temp_path is not None:
            with suppress(OSError):
                Path(temp_path).unlink(missing_ok=True)


def _check_shared_paths(bootstrap: WorkerBootstrap) -> None:
    working = Path(bootstrap.working_directory)
    if not working.is_dir():
        msg = (
            f"Shared working directory {working} is not available on worker "
            f"{socket.gethostname()}."
        )
        raise FileNotFoundError(msg)
    missing = [str(path) for path in bootstrap.import_paths if not Path(path).is_dir()]
    if missing:
        msg = (
            f"Shared import path(s) missing on worker {socket.gethostname()}: "
            f"{', '.join(missing)}."
        )
        raise FileNotFoundError(msg)


def _verify_packages() -> None:
    for package in REQUIRED_PACKAGES:
        importlib.import_module(package)


def _read_bootstrap() -> WorkerBootstrap:
    raw = os.environ.get(BOOTSTRAP_ENV)
    if not raw:
        msg = (
            f"Missing {BOOTSTRAP_ENV}; start workers through the pytask "
            "Dask SSH deployment."
        )
        raise RuntimeError(msg)
    return decode_bootstrap(raw)


def _apply_env_file() -> None:
    """Load activation and user environment variables from a private file."""
    path_value = os.environ.get(ENV_FILE_ENV)
    if not path_value:
        return
    path = Path(path_value)
    try:
        raw = path.read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, UnicodeDecodeError, ValueError) as error:
        msg = f"Cannot load pytask worker environment file {path}."
        raise RuntimeError(msg) from error
    if not isinstance(data, dict) or not all(
        validate_worker_env_entry(key, value) for key, value in data.items()
    ):
        msg = f"Invalid pytask worker environment file {path}."
        raise RuntimeError(msg)
    reserved = {BOOTSTRAP_ENV, STATUS_ENV, ENV_FILE_ENV}
    for key, value in data.items():
        if key in reserved:
            continue
        try:
            os.environ[key] = value
        except (OSError, ValueError) as error:
            msg = f"Cannot apply pytask worker environment file {path}."
            raise RuntimeError(msg) from error


def _apply_path_prefixes() -> None:
    """Prepend activation path prefixes to the inherited worker PATH."""
    raw = os.environ.get(PATH_PREFIXES_ENV)
    if not raw:
        return
    prefixes = [part for part in raw.split(os.pathsep) if part]
    if not prefixes:
        return
    current = os.environ.get("PATH", "")
    existing = [part for part in current.split(os.pathsep) if part] if current else []
    parts: list[str] = []
    seen: set[str] = set()
    for part in (*prefixes, *existing):
        if part not in seen:
            parts.append(part)
            seen.add(part)
    os.environ["PATH"] = os.pathsep.join(parts)


def dask_setup(worker: object) -> None:
    """Initialize pytask's runtime in the worker process before task decoding."""
    status_dir_value = os.environ.get(STATUS_ENV)
    status_dir = Path(status_dir_value) if status_dir_value else None
    host = socket.gethostname()
    address = _worker_address(worker)
    runtime_id: str | None = None
    try:
        _apply_env_file()
        _apply_path_prefixes()
        bootstrap = _read_bootstrap()
        runtime_id = bootstrap.runtime_id
        _check_shared_paths(bootstrap)
        initialize_worker(bootstrap)
        _verify_packages()
    except Exception as error:
        _write_status(
            status_dir,
            {
                "ok": False,
                "host": host,
                "address": address,
                "pid": os.getpid(),
                "runtime_id": runtime_id,
                "message": str(error),
                "error": traceback.format_exc(),
            },
        )
        raise
    _write_status(
        status_dir,
        {
            "ok": True,
            "host": host,
            "address": address,
            "pid": os.getpid(),
            "runtime_id": runtime_id,
            "python": sys.executable,
        },
    )


def verify_worker(runtime_id: str) -> dict[str, Any]:
    """Check that a worker initialized the expected runtime and packages."""
    host = socket.gethostname()
    try:
        bootstrap = require_runtime(runtime_id)
        _verify_packages()
    except Exception:  # noqa: BLE001
        return {
            "ok": False,
            "host": host,
            "pid": os.getpid(),
            "runtime_id": runtime_id,
            "error": traceback.format_exc(),
        }
    return {
        "ok": True,
        "host": host,
        "pid": os.getpid(),
        "runtime_id": bootstrap.runtime_id,
    }


def _prepare_preload_environment() -> None:
    """Make project imports and activation tools available to user preloads."""
    _apply_env_file()
    _apply_path_prefixes()
    raw_pythonpath = os.environ.get("PYTHONPATH")
    if raw_pythonpath:
        for path in reversed(
            [part for part in raw_pythonpath.split(os.pathsep) if part]
        ):
            if path not in sys.path:
                sys.path.insert(0, path)
    raw = os.environ.get(BOOTSTRAP_ENV)
    if not raw:
        return
    with suppress(Exception):
        bootstrap = decode_bootstrap(raw)
        for path in reversed(bootstrap.import_paths):
            if path and path not in sys.path:
                sys.path.insert(0, path)


def _initialize_preload_environment() -> None:
    """Apply import-time preload setup without masking dask_setup diagnostics."""
    try:
        _prepare_preload_environment()
    except Exception as error:  # noqa: BLE001
        logging.getLogger(__name__).debug(
            "Deferred Dask worker preload environment initialization: %s", error
        )


_initialize_preload_environment()
