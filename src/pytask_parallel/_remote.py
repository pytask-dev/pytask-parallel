"""Internal CLI entry point for remote preparation helpers.

Usage on the remote host::

    python -m pytask_parallel._remote <action> -

The action receives a JSON payload on stdin (or from a file) and writes one JSON
response object to stdout. Subprocess output from package managers is captured in
the remote preparation log instead of stdout.
"""

from __future__ import annotations

import json
import sys
import traceback
from pathlib import Path
from typing import Any

from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.remote.helper import cleanup_remote
from pytask_parallel.environments.remote.helper import describe
from pytask_parallel.environments.remote.helper import prepare_remote
from pytask_parallel.environments.remote.helper import probe_shared_remote
from pytask_parallel.environments.remote.helper import status_remote
from pytask_parallel.environments.remote.helper import sync_remote
from pytask_parallel.environments.remote.service import REMOTE_PROTOCOL_VERSION
from pytask_parallel.environments.remote.service import _error_to_dict
from pytask_parallel.environments.runner import redact_text

_EXPECTED_CLI_ARGS = 2
_ACTIONS = {
    "cleanup": cleanup_remote,
    "prepare": prepare_remote,
    "probe_shared": probe_shared_remote,
    "status": status_remote,
}


def _read_payload(source: str) -> dict[str, Any]:
    if source == "-":
        raw = sys.stdin.read()
    else:
        raw = Path(source).read_text(encoding="utf-8")
    data = json.loads(raw)
    if not isinstance(data, dict):
        msg = "Remote helper request must be a JSON object."
        raise TypeError(msg)
    return data


def _read_sync_header() -> dict[str, Any]:
    line = sys.stdin.buffer.readline()
    if not line:
        msg = "Remote workspace synchronization request is missing its header."
        raise TypeError(msg)
    data = json.loads(line.decode("utf-8"))
    if not isinstance(data, dict):
        msg = "Remote workspace synchronization header must be a JSON object."
        raise TypeError(msg)
    return data


def _error_payload(error: BaseException) -> dict[str, Any]:
    if isinstance(error, ProvisioningError):
        data = _error_to_dict(error)
        data["code"] = redact_text(str(data.get("code", "")))
        if error.log_path is not None:
            data["log_path"] = str(error.log_path)
        return data
    detail = "".join(traceback.format_exception_only(type(error), error)).strip()
    return {
        "code": "PYTASK-REMOTE-202",
        "message": "Remote preparation helper failed.",
        "phase": "prepare",
        "details": redact_text(detail),
        "remediation": "Inspect the remote preparation log and retry.",
        "command": None,
        "exit_code": None,
        "output_tail": None,
        "log_path": None,
    }


def _write_response(response: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(response, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    """Run one helper action and emit a versioned JSON response."""
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != _EXPECTED_CLI_ARGS:
        response = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "ok": False,
            "error": {
                "code": "PYTASK-REMOTE-201",
                "message": "Usage: python -m pytask_parallel._remote ACTION -",
                "phase": "config",
                "details": None,
                "remediation": "Invoke the helper through SSHPreparationHost.",
                "command": None,
                "exit_code": None,
                "output_tail": None,
                "log_path": None,
            },
        }
        _write_response(response)
        return 2
    action, source = args
    if action not in {"describe", "sync"} and action not in _ACTIONS:
        response = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "ok": False,
            "error": {
                "code": "PYTASK-REMOTE-201",
                "message": f"Unknown remote helper action {action!r}.",
                "phase": "config",
                "details": None,
                "remediation": "Use a supported helper action.",
                "command": None,
                "exit_code": None,
                "output_tail": None,
                "log_path": None,
            },
        }
        _write_response(response)
        return 1
    try:
        if action == "describe":
            result = describe()
        elif action == "sync":
            result = sync_remote(_read_sync_header(), sys.stdin.buffer)
        else:
            result = _ACTIONS[action](_read_payload(source))
    except Exception as error:  # noqa: BLE001 - errors are serialized for the coordinator
        response = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "ok": False,
            "error": _error_payload(error),
        }
        _write_response(response)
        return 1
    response = {
        "protocol_version": REMOTE_PROTOCOL_VERSION,
        "ok": True,
        "result": result,
    }
    _write_response(response)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
