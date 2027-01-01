"""High-level remote preparation protocol types and serialization."""

from __future__ import annotations

import posixpath
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import Protocol
from typing import cast

from pytask_parallel.environments.errors import ErrorPhase
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import TargetPlatform

if TYPE_CHECKING:
    from collections.abc import Sequence
    from threading import Event

REMOTE_PROTOCOL_VERSION = 1
HELPER_MODULE = "pytask_parallel._remote"

_CODE_REMOTE = "PYTASK-REMOTE-200"
_CODE_HELPER = "PYTASK-REMOTE-201"
_CODE_UPLOAD = "PYTASK-REMOTE-203"
_CODE_PATH = "PYTASK-REMOTE-206"
_CONTROL_CHARS = frozenset(chr(code) for code in range(32)) | {"\x7f"}
_ERROR_PHASE_VALUES = frozenset(
    {
        "config",
        "detect",
        "host",
        "store",
        "prepare",
        "verify",
        "sync",
        "activate",
    }
)


def _has_control_chars(value: str) -> bool:
    return any(character in _CONTROL_CHARS for character in value)


@dataclass(frozen=True)
class HostDescription:
    """Capabilities reported by a remote helper before preparation."""

    target: TargetPlatform
    home: str
    python_executable: str
    default_path: str


@dataclass(frozen=True)
class PreparationRequest:
    """A project and environment request for one remote host."""

    environment: Mapping[str, Any]
    project_root: Path
    namespace: str
    run_id: str
    owner_id: str
    user_env: Mapping[str, str] = field(default_factory=dict)
    remote_store: str | None = None
    create_wrapper: bool = True
    local_image: Path | None = None
    timeout: float = 1800.0
    cancel: Event | None = None
    remote_workspace: str | None = None


@dataclass(frozen=True)
class RemotePreparedRuntime:
    """Prepared runtime data returned by a remote helper."""

    host_id: str
    environment_key: str
    environment_provider: str
    environment_root: str
    workspace_root: str
    target: TargetPlatform
    activation_environment: Mapping[str, str]
    path_prefixes: tuple[str, ...]
    import_paths: tuple[str, ...]
    source_map: Mapping[str, str]
    working_directory: str
    argv_prefix: tuple[str, ...]
    remote_python: str
    status_dir: str
    worker_env_file: str
    wrapper_path: str | None
    remote_store_root: str
    cleanup_handle: Mapping[str, str]

    def summary(self) -> dict[str, Any]:
        """Return redacted diagnostic summary fields."""
        return {
            "host_id": self.host_id,
            "environment_key": self.environment_key,
            "environment_provider": self.environment_provider,
            "environment_root": self.environment_root,
            "workspace_root": self.workspace_root,
            "target": self.target.to_dict(),
            "remote_store_root": self.remote_store_root,
        }


class PreparationHost(Protocol):
    """High-level remote preparation host."""

    host_id: str

    def describe(self) -> HostDescription:
        """Report the helper protocol and target host capabilities."""

    def prepare(self, request: PreparationRequest) -> RemotePreparedRuntime:
        """Prepare the environment and workspace for one build."""

    def cleanup(self, handle: Mapping[str, str]) -> None:
        """Remove helper-owned artifacts for one build."""

    def status_records(self, handle: Mapping[str, str]) -> list[dict[str, Any]]:
        """Read worker status records for one build."""

    def probe_shared(self, paths: Sequence[str], token: str) -> bool:
        """Check whether shared paths contain the expected token."""


def serialize_environment_spec(spec: EnvironmentSpec) -> dict[str, Any]:
    """Serialize an environment spec for the helper protocol."""
    return {
        "name": spec.name,
        "provider": spec.provider,
        "root": str(spec.root),
        "selection": spec.selection.to_dict(),
        "python": spec.python,
        "store": str(spec.store),
        "target": spec.target.to_dict() if spec.target is not None else None,
        "source_roots": list(spec.source_roots),
        "image_uri": spec.image_uri,
        "image_runtime": spec.image_runtime,
        "remote_store": spec.remote_store,
    }


def deserialize_environment_spec(data: Mapping[str, Any]) -> EnvironmentSpec:
    """Parse an environment spec returned over the helper protocol."""
    selection = data.get("selection") or {}
    target_data = data.get("target")
    target = (
        TargetPlatform.from_dict(target_data)
        if isinstance(target_data, Mapping)
        else None
    )
    source_roots = data.get("source_roots") or [
        ".",
    ]
    return EnvironmentSpec(
        name=str(data["name"]),
        provider=data["provider"],
        root=Path(str(data["root"])),
        selection=Selection(
            groups=tuple(selection.get("groups", ())),
            extras=tuple(selection.get("extras", ())),
            pixi_environment=selection.get("pixi_environment"),
        ),
        python=data.get("python"),
        store=Path(str(data.get("store", ".pytask/store"))),
        target=target,
        source_roots=tuple(str(item) for item in source_roots),
        image_uri=data.get("image_uri"),
        image_runtime=data.get("image_runtime", "apptainer"),
        remote_store=data.get("remote_store"),
    )


def _error_to_dict(error: ProvisioningError) -> dict[str, Any]:
    return {
        "code": error.code,
        "message": error.message,
        "phase": error.phase,
        "details": error.details,
        "remediation": error.remediation,
        "command": error.command,
        "exit_code": error.exit_code,
        "output_tail": error.output_tail,
        "log_path": str(error.log_path) if error.log_path is not None else None,
    }


def _parse_phase(value: object) -> ErrorPhase:
    if isinstance(value, str) and value in _ERROR_PHASE_VALUES:
        return cast("ErrorPhase", value)
    return "prepare"


def _error_from_dict(data: Mapping[str, Any], host_id: str) -> ProvisioningError:
    details = data.get("details")
    log_path = data.get("log_path")
    if log_path:
        details = (
            f"{details}\nRemote log: {log_path}"
            if details
            else f"Remote log: {log_path}"
        )
    return ProvisioningError(
        str(data.get("code") or _CODE_HELPER),
        redact_text(str(data.get("message") or "Remote preparation failed.")),
        phase=_parse_phase(data.get("phase")),
        remediation=(
            redact_text(str(data["remediation"]))
            if data.get("remediation") is not None
            else None
        ),
        details=redact_text(str(details)) if details is not None else None,
        host=host_id,
        command=redact_text(str(data["command"])) if data.get("command") else None,
        exit_code=data.get("exit_code"),
        output_tail=(
            redact_text(str(data["output_tail"]))
            if data.get("output_tail") is not None
            else None
        ),
    )


def _validate_component(value: object, label: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or "/" in value
        or "\\" in value
        or value in {".", ".."}
        or any(
            character.isspace() or _has_control_chars(character) for character in value
        )
    ):
        msg = f"Invalid remote {label} {value!r}."
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Use a simple name without path separators or whitespace.",
        )
    return value


def _normalize_remote_store(value: str | None, home: str) -> str:
    if value is None or not value:
        text = posixpath.join(home, ".pytask", "store")
    else:
        text = value.replace("\\", "/")
        if text == "~":
            text = home
        elif text.startswith("~/"):
            text = posixpath.join(home, text[2:])
        if not text.startswith("/"):
            text = posixpath.join(home, text)
    normalized = posixpath.normpath(text)
    if (
        not normalized.startswith("/")
        or normalized.startswith("//")
        or normalized == "/"
        or "\x00" in normalized
        or any(character in "\r\n" for character in normalized)
    ):
        msg = f"Invalid remote store path {value!r}."
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Use an absolute POSIX path for remote_store.",
        )
    return normalized


def _default_project_name(project_root: str | Path) -> str:
    """Derive a safe deterministic project directory name from the project root."""
    raw = Path(project_root).name
    safe = "".join(
        character if character.isalnum() or character in "._-" else "_"
        for character in raw
    )
    return safe if safe not in {"", ".", ".."} else "project"


def _normalize_remote_workspace(value: str, home: str) -> str:
    text = value.replace("\\", "/")
    if text == "~":
        text = home
    elif text.startswith("~/"):
        text = posixpath.join(home, text[2:])
    elif not text.startswith("/"):
        text = posixpath.join(home, text)
    if any(part == ".." for part in text.split("/")):
        msg = f"Invalid remote workspace path {value!r}."
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Use an absolute POSIX path without '..' components.",
        )
    normalized = posixpath.normpath(text)
    if (
        not normalized.startswith("/")
        or normalized.startswith("//")
        or normalized == "/"
        or "\x00" in normalized
        or any(character in "\r\n" for character in normalized)
    ):
        msg = f"Invalid remote workspace path {value!r}."
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Use an absolute POSIX path for remote_workspace.",
        )
    return normalized


def resolve_remote_workspace(
    store_root: str,
    project_root: str | Path,
    remote_workspace: str | None,
    home: str,
) -> str:
    """Return the persistent remote project workspace path for one build."""
    if remote_workspace:
        if not isinstance(remote_workspace, str):
            msg = "Remote workspace path must be a string or null."
            raise ProvisioningError(_CODE_PATH, msg, phase="config")
        workspace = _normalize_remote_workspace(remote_workspace, home)
    else:
        workspace = posixpath.join(
            store_root, "projects", _default_project_name(project_root)
        )
    if workspace == store_root or store_root.startswith(workspace.rstrip("/") + "/"):
        msg = (
            f"Remote workspace {workspace} must be a dedicated directory that does "
            "not contain the remote store root."
        )
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Choose a workspace path outside the remote store root.",
        )
    runs_root = posixpath.join(store_root, "runs")
    if workspace == runs_root or workspace.startswith(runs_root + "/"):
        msg = (
            f"Remote workspace {workspace} must not be inside the remote runs "
            "directory."
        )
        raise ProvisioningError(
            _CODE_PATH,
            msg,
            phase="config",
            remediation="Choose a workspace directory outside <remote_store>/runs.",
        )
    return workspace
