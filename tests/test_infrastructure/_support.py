"""Shared helpers for infrastructure fixture tests."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any

if TYPE_CHECKING:
    from collections.abc import Mapping


def load_live_env(
    flag_var: str,
    endpoint_var: str,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str] | None:
    """Return live test environment variables or ``None`` when disabled.

    Live tests are opt-in. Setting ``flag_var`` to a truthy value (for example
    ``PYTASK_LIVE_SLURM=1``) enables them. Missing variables can be filled
    from the JSON endpoint file referenced by ``endpoint_var``.
    """
    env = dict(os.environ if environ is None else environ)
    raw_flag = env.get(flag_var, "").strip()
    if raw_flag.lower() in {"", "0", "false", "no", "off"}:
        return None

    merged: dict[str, str] = {}
    endpoint = env.get(endpoint_var) or env.get(f"{flag_var}_ENDPOINT")
    if endpoint:
        path = Path(endpoint)
        if path.is_file():
            try:
                document = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                document = {}
            if isinstance(document, dict):
                doc_env = document.get("env", {})
                if isinstance(doc_env, dict):
                    merged.update(
                        {
                            str(key): str(value)
                            for key, value in doc_env.items()
                            if value is not None
                        }
                    )
    merged.update(
        {
            key: value
            for key, value in env.items()
            if key.startswith(flag_var) or key == endpoint_var
        }
    )
    merged[flag_var] = "1"
    return merged


def bool_env(env: Mapping[str, str], name: str) -> bool:
    """Parse a boolean environment variable."""
    return env.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def require_env(env: Mapping[str, str], *names: str) -> None:
    """Fail with an actionable message when required live variables are missing."""
    import pytest

    missing = [name for name in names if not env.get(name)]
    if missing:
        pytest.fail(
            "Live fixture is enabled but missing required environment variables: "
            + ", ".join(missing)
            + ". Export the endpoint with the fixture manage.py endpoint --env."
        )


def env_kwargs(env: Mapping[str, str], prefix: str) -> dict[str, Any]:
    """Build the common OpenSSH connection keyword arguments for live tests."""
    host = env[f"{prefix}_HOST"]
    port = int(env[f"{prefix}_PORT"])
    user = env[f"{prefix}_USER"]
    key = env.get(f"{prefix}_KEY") or env[f"{prefix}_IDENTITY_FILE"]
    known_hosts = env[f"{prefix}_KNOWN_HOSTS"]
    return {
        "host": host,
        "port": port,
        "user": user,
        "identity_file": Path(key),
        "known_hosts_file": Path(known_hosts),
    }
