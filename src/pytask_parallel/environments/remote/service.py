"""High-level remote preparation protocol, SSH transport and compatibility exports."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import posixpath
import shlex
import tempfile
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING
from typing import Any
from typing import BinaryIO
from typing import cast

from pytask_parallel.environments.errors import ErrorPhase
from pytask_parallel.environments.errors import ProvisioningError
from pytask_parallel.environments.remote.config import SSHConfig
from pytask_parallel.environments.remote.config import validate_ssh_config
from pytask_parallel.environments.remote.process import _RawResult
from pytask_parallel.environments.remote.process import _run_raw_process
from pytask_parallel.environments.remote.protocol import _CODE_HELPER
from pytask_parallel.environments.remote.protocol import _CODE_PATH
from pytask_parallel.environments.remote.protocol import _CODE_REMOTE
from pytask_parallel.environments.remote.protocol import _CODE_UPLOAD
from pytask_parallel.environments.remote.protocol import HELPER_MODULE
from pytask_parallel.environments.remote.protocol import REMOTE_PROTOCOL_VERSION
from pytask_parallel.environments.remote.protocol import HostDescription
from pytask_parallel.environments.remote.protocol import PreparationHost
from pytask_parallel.environments.remote.protocol import PreparationRequest
from pytask_parallel.environments.remote.protocol import RemotePreparedRuntime
from pytask_parallel.environments.remote.protocol import _error_from_dict
from pytask_parallel.environments.remote.protocol import _error_to_dict  # noqa: F401
from pytask_parallel.environments.remote.protocol import _normalize_remote_store
from pytask_parallel.environments.remote.protocol import _validate_component
from pytask_parallel.environments.remote.protocol import deserialize_environment_spec
from pytask_parallel.environments.remote.protocol import serialize_environment_spec
from pytask_parallel.environments.remote.workspace import write_workspace_stream
from pytask_parallel.environments.runner import redact_text
from pytask_parallel.environments.types import EnvironmentSpec
from pytask_parallel.environments.types import Selection
from pytask_parallel.environments.types import TargetPlatform

_SSH_TRANSPORT_FAILURE = 255

if TYPE_CHECKING:
    from collections.abc import Sequence
    from threading import Event


class SSHPreparationHost:
    """Run the versioned preparation helper on one SSH host."""

    def __init__(self, config: SSHConfig) -> None:
        validate_ssh_config(config)
        self.config = config
        destination = f"{config.user}@{config.host}" if config.user else config.host
        if config.port is not None:
            destination = f"{destination}:{config.port}"
        self.host_id = f"ssh://{destination}"
        self._base = self._build_ssh_base(config)
        self._destination = (
            f"{config.user}@{config.host}" if config.user else config.host
        )
        self._description: HostDescription | None = None
        self._lock = threading.Lock()

    @staticmethod
    def _build_ssh_base(config: SSHConfig) -> list[str]:
        argv = [
            config.ssh_executable,
            "-o",
            "BatchMode=yes",
            "-o",
            "NumberOfPasswordPrompts=0",
            "-o",
            f"ConnectTimeout={max(1, int(config.connect_timeout))}",
            "-o",
            f"StrictHostKeyChecking={config.strict_host_key_checking}",
        ]
        if config.port is not None:
            argv.extend(["-p", str(config.port)])
        if config.identity_file is not None:
            argv.extend(["-i", str(config.identity_file)])
        for identity in config.additional_identity_files:
            argv.extend(["-i", str(identity)])
        if config.known_hosts_file is not None:
            argv.extend(["-o", f"UserKnownHostsFile={config.known_hosts_file}"])
        if config.server_alive_interval is not None:
            argv.extend(
                [
                    "-o",
                    f"ServerAliveInterval={max(1, int(config.server_alive_interval))}",
                    "-o",
                    "ServerAliveCountMax=3",
                ]
            )
        if config.control_master:
            control_path = config.control_path or str(
                Path(tempfile.gettempdir()) / f"pytask-ssh-%C-{os.getpid()}"
            )
            argv.extend(
                [
                    "-o",
                    "ControlMaster=auto",
                    "-o",
                    f"ControlPath={control_path}",
                    "-o",
                    f"ControlPersist={max(0, int(config.control_persist))}",
                ]
            )
        for key, value in config.options.items():
            argv.extend(["-o", f"{key}={value}"])
        return argv

    def _ssh(  # noqa: PLR0913
        self,
        remote_command: str,
        *,
        input_bytes: bytes | None = None,
        input_file: BinaryIO | None = None,
        timeout: float | None = 60.0,
        cancel: Event | None = None,
        phase: ErrorPhase = "host",
    ) -> _RawResult:
        argv = [*self._base, self._destination, remote_command]
        try:
            result = _run_raw_process(
                argv,
                input_bytes=input_bytes,
                input_file=input_file,
                timeout=timeout,
                cancel=cancel,
            )
        except OSError as error:
            msg = f"Could not start SSH command for {self.host_id}."
            raise ProvisioningError(
                _CODE_REMOTE,
                msg,
                phase=phase,
                host=self.host_id,
                command=redact_text(remote_command),
                details=redact_text(str(error)),
                remediation=(
                    "Ensure the configured ssh executable is installed and "
                    "executable, then retry."
                ),
            ) from error
        combined = result.stdout.decode(
            "utf-8", errors="replace"
        ) + result.stderr.decode("utf-8", errors="replace")
        if result.cancelled:
            msg = "Remote preparation command was cancelled."
            raise ProvisioningError(
                _CODE_REMOTE,
                msg,
                phase=phase,
                host=self.host_id,
                command=redact_text(remote_command),
                remediation="Retry the remote operation.",
            )
        if result.timed_out:
            msg = f"Remote preparation command timed out after {timeout} seconds."
            raise ProvisioningError(
                _CODE_REMOTE,
                msg,
                phase=phase,
                host=self.host_id,
                command=redact_text(remote_command),
                output_tail=redact_text(combined[-4000:]) or None,
                remediation=(
                    "Check SSH connectivity and remote helper availability, increase "
                    "the timeout, or run the helper manually over SSH."
                ),
            )
        if result.returncode == _SSH_TRANSPORT_FAILURE:
            msg = f"SSH command failed on {self.host_id} (exit code 255)."
            raise ProvisioningError(
                _CODE_REMOTE,
                msg,
                phase=phase,
                host=self.host_id,
                command=redact_text(remote_command),
                exit_code=result.returncode,
                output_tail=redact_text(combined[-4000:]) or None,
                remediation=(
                    "Check SSH connectivity, authentication, host keys and that the "
                    "remote command can start, then retry."
                ),
            )
        return result

    def _helper_command(self, action: str) -> str:
        python = shlex.quote(self.config.helper_python)
        return f"{python} -m {HELPER_MODULE} {shlex.quote(action)} -"

    def _parse_helper_response(
        self,
        result: _RawResult,
        command: str,
        *,
        phase: ErrorPhase,
    ) -> dict[str, Any]:
        stdout = result.stdout.decode("utf-8", errors="replace").strip()
        stderr = result.stderr.decode("utf-8", errors="replace").strip()
        try:
            response = json.loads(stdout)
        except ValueError as error:
            msg = (
                f"Remote preparation helper on {self.host_id} returned an invalid "
                "response."
            )
            raise ProvisioningError(
                _CODE_HELPER,
                msg,
                phase=phase,
                host=self.host_id,
                command=f"{command}",
                exit_code=result.returncode,
                output_tail=redact_text((stdout + "\n" + stderr)[-4000:]) or None,
                remediation=(
                    "Ensure the remote helper is a compatible pytask-parallel "
                    "installation and has no stray stdout output."
                ),
            ) from error
        if not isinstance(response, dict):
            msg = "Remote preparation helper returned a non-object response."
            raise ProvisioningError(
                _CODE_HELPER,
                msg,
                phase=phase,
                host=self.host_id,
                remediation="Install a compatible pytask-parallel remote helper.",
            )
        version = response.get("protocol_version")
        if version != REMOTE_PROTOCOL_VERSION:
            msg = (
                f"Remote helper protocol version {version!r} does not match "
                f"coordinator version {REMOTE_PROTOCOL_VERSION}."
            )
            raise ProvisioningError(
                _CODE_HELPER,
                msg,
                phase=phase,
                host=self.host_id,
                remediation=(
                    "Install the same pytask-parallel version on the remote "
                    "preparation host."
                ),
            )
        if not response.get("ok", False):
            error_data = response.get("error")
            if isinstance(error_data, Mapping):
                raise _error_from_dict(error_data, self.host_id)
            msg = "Remote preparation helper failed without an error payload."
            raise ProvisioningError(
                _CODE_HELPER,
                msg,
                phase=phase,
                host=self.host_id,
                output_tail=redact_text((stderr or stdout)[-4000:]) or None,
            )
        result_data = response.get("result")
        if not isinstance(result_data, dict):
            msg = "Remote preparation helper returned an invalid result payload."
            raise ProvisioningError(
                _CODE_HELPER,
                msg,
                phase=phase,
                host=self.host_id,
                remediation="Install a compatible pytask-parallel remote helper.",
            )
        return result_data

    def _run_helper(
        self,
        action: str,
        payload: Mapping[str, Any] | None = None,
        *,
        timeout: float = 60.0,
        cancel: Event | None = None,
        phase: ErrorPhase = "host",
    ) -> dict[str, Any]:
        request_bytes = (
            json.dumps(dict(payload), sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
            if payload is not None
            else b""
        )
        command = self._helper_command(action)
        result = self._ssh(
            command,
            input_bytes=request_bytes,
            timeout=timeout,
            cancel=cancel,
            phase=phase,
        )
        return self._parse_helper_response(result, command, phase=phase)

    def _sync_workspace(
        self,
        request: PreparationRequest,
        store_root: str,
    ) -> dict[str, Any]:
        metadata = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "store_root": store_root,
            "namespace": request.namespace,
            "run_id": request.run_id,
            "owner_id": request.owner_id,
        }
        command = self._helper_command("sync")
        try:
            with tempfile.TemporaryFile() as raw_stream:
                stream = cast("BinaryIO", raw_stream)
                write_workspace_stream(request.project_root, metadata, stream)
                stream.seek(0)
                result = self._ssh(
                    command,
                    input_file=stream,
                    timeout=request.timeout,
                    cancel=None,
                    phase="sync",
                )
        except ProvisioningError:
            raise
        except OSError as error:
            msg = f"Could not stream project files to {self.host_id}."
            raise ProvisioningError(
                _CODE_UPLOAD,
                msg,
                phase="sync",
                host=self.host_id,
                details=redact_text(str(error)),
            ) from error
        return self._parse_helper_response(result, command, phase="sync")

    def describe(self) -> HostDescription:
        """Query and cache the remote helper version and platform."""
        if self._description is not None:
            return self._description
        with self._lock:
            if self._description is None:
                try:
                    result = self._run_helper("describe", timeout=30.0, phase="detect")
                except ProvisioningError as error:
                    if error.code != _CODE_HELPER:
                        raise
                    raise ProvisioningError(
                        _CODE_HELPER,
                        f"Remote preparation helper is unavailable on {self.host_id}.",
                        phase="detect",
                        host=self.host_id,
                        details=error.details or error.output_tail,
                        remediation=(
                            "Install a compatible pytask-parallel version for the "
                            f"remote interpreter {self.config.helper_python!r}, "
                            "or configure a Python interpreter that can run "
                            f"`python -m {HELPER_MODULE}`."
                        ),
                    ) from error
                target_data = result.get("target")
                if not isinstance(target_data, Mapping):
                    msg = f"Remote helper on {self.host_id} did not report a platform."
                    raise ProvisioningError(
                        _CODE_HELPER,
                        msg,
                        phase="detect",
                        host=self.host_id,
                    )
                self._description = HostDescription(
                    target=TargetPlatform.from_dict(target_data),
                    home=str(result.get("home") or "/"),
                    python_executable=str(result.get("python_executable") or ""),
                    default_path=str(
                        result.get("default_path") or "/usr/local/bin:/usr/bin:/bin"
                    ),
                )
            return self._description

    def _create_temp_dir(self, cancel: Event | None) -> str:
        command = 'umask 077 && mktemp -d "${TMPDIR:-/tmp}/pytask-remote-XXXXXX"'
        result = self._ssh(command, timeout=30.0, cancel=cancel, phase="sync")
        if result.returncode != 0:
            msg = f"Could not create a remote temporary directory on {self.host_id}."
            raise ProvisioningError(
                _CODE_UPLOAD,
                msg,
                phase="sync",
                host=self.host_id,
                command=redact_text(command),
                exit_code=result.returncode,
                output_tail=redact_text(result.stderr.decode("utf-8", errors="replace"))
                or None,
            )
        path = result.stdout.decode("utf-8", errors="replace").strip()
        if not path.startswith("/") or "\n" in path or "\r" in path or "\x00" in path:
            msg = f"Remote temporary path {path!r} on {self.host_id} is invalid."
            raise ProvisioningError(_CODE_PATH, msg, phase="sync", host=self.host_id)
        return path

    def _upload(
        self,
        local_path: Path,
        remote_path: str,
        *,
        cancel: Event | None,
    ) -> None:
        if not local_path.is_file():
            msg = f"Local preparation file does not exist: {local_path}."
            raise ProvisioningError(_CODE_UPLOAD, msg, phase="sync", host=self.host_id)
        command = f"umask 077 && cat > {shlex.quote(remote_path)}"
        try:
            stream = local_path.open("rb")
        except OSError as error:
            msg = f"Could not read local preparation file {local_path}."
            raise ProvisioningError(
                _CODE_UPLOAD,
                msg,
                phase="sync",
                host=self.host_id,
                details=str(error),
            ) from error
        with stream:
            result = self._ssh(
                command,
                input_file=stream,
                timeout=1800.0,
                cancel=cancel,
                phase="sync",
            )
        if result.returncode != 0:
            msg = f"Could not upload {local_path.name} to {self.host_id}."
            raise ProvisioningError(
                _CODE_UPLOAD,
                msg,
                phase="sync",
                host=self.host_id,
                command=redact_text(command),
                exit_code=result.returncode,
                output_tail=redact_text(result.stderr.decode("utf-8", errors="replace"))
                or None,
            )

    def _remove_temp_dir(self, path: str | None) -> None:
        if not path:
            return
        with contextlib.suppress(Exception):
            self._ssh(
                f"rm -rf -- {shlex.quote(path)}",
                timeout=30.0,
                phase="sync",
            )

    def prepare(self, request: PreparationRequest) -> RemotePreparedRuntime:
        """Synchronize the project and run remote preparation."""
        description = self.describe()
        store_root = _normalize_remote_store(request.remote_store, description.home)
        cleanup_payload = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "store_root": store_root,
            "namespace": request.namespace,
            "run_id": request.run_id,
            "owner_id": request.owner_id,
        }
        temp_dir = self._create_temp_dir(None)
        synced = False
        result: Mapping[str, Any] | None = None
        try:
            self._sync_workspace(request, store_root)
            synced = True
            try:
                environment = dict(request.environment)
                if request.local_image is not None:
                    remote_image = posixpath.join(temp_dir, "image.sif")
                    self._upload(request.local_image, remote_image, cancel=None)
                    environment["image_uri"] = remote_image
                payload = {
                    "protocol_version": REMOTE_PROTOCOL_VERSION,
                    "host_id": self.host_id,
                    "project_root": str(request.project_root),
                    "store_root": store_root,
                    "environment": environment,
                    "namespace": request.namespace,
                    "run_id": request.run_id,
                    "owner_id": request.owner_id,
                    "user_env": {
                        str(key): str(value) for key, value in request.user_env.items()
                    },
                    "create_wrapper": request.create_wrapper,
                }
                result = self._run_helper(
                    "prepare",
                    payload,
                    timeout=request.timeout,
                    phase="prepare",
                )
            except BaseException:
                if synced:
                    with contextlib.suppress(Exception):
                        self._run_helper(
                            "cleanup", cleanup_payload, timeout=60.0, phase="activate"
                        )
                raise
        finally:
            self._remove_temp_dir(temp_dir)
        if result is None:
            msg = "Remote preparation helper returned no result."
            raise ProvisioningError(_CODE_HELPER, msg, phase="prepare")
        try:
            return _runtime_from_result(result, self.host_id)
        except BaseException:
            self._cleanup_rejected_result(result)
            raise

    def _cleanup_rejected_result(self, result: Mapping[str, Any]) -> None:
        """Best-effort cleanup when a helper result cannot be accepted."""
        raw_handle = result.get("cleanup_handle")
        if not isinstance(raw_handle, Mapping):
            return
        handle: dict[str, Any] = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
        }
        store_root = raw_handle.get("store_root")
        if (
            not isinstance(store_root, str)
            or not store_root
            or any(character in "\x00\r\n" for character in store_root)
        ):
            return
        handle["store_root"] = store_root
        for key in ("namespace", "run_id", "owner_id"):
            try:
                handle[key] = _validate_component(raw_handle.get(key), key)
            except ProvisioningError:
                return
        if "build_id" in raw_handle:
            with contextlib.suppress(ProvisioningError):
                handle["build_id"] = _validate_component(
                    raw_handle.get("build_id"), "build id"
                )
        try:
            self._run_helper("cleanup", handle, timeout=60.0, phase="activate")
        except Exception:
            logging.getLogger(__name__).warning(
                "Could not clean rejected remote preparation result on %s.",
                self.host_id,
                exc_info=True,
            )

    def cleanup(self, handle: Mapping[str, str]) -> None:
        """Remove helper-owned status directories and wrappers for one build."""
        payload = {"protocol_version": REMOTE_PROTOCOL_VERSION, **dict(handle)}
        self._run_helper("cleanup", payload, timeout=60.0, phase="activate")

    def status_records(self, handle: Mapping[str, str]) -> list[dict[str, Any]]:
        """Read worker status records from the remote status directory."""
        payload = {"protocol_version": REMOTE_PROTOCOL_VERSION, **dict(handle)}
        try:
            result = self._run_helper("status", payload, timeout=60.0, phase="activate")
        except Exception:  # noqa: BLE001
            return []
        records = result.get("records")
        if not isinstance(records, list):
            return []
        return [record for record in records if isinstance(record, dict)]

    def probe_shared(self, paths: Sequence[str], token: str) -> bool:
        """Check whether coordinator-visible files are visible at the same paths."""
        payload = {
            "protocol_version": REMOTE_PROTOCOL_VERSION,
            "paths": [str(path) for path in paths],
            "token": token,
        }
        try:
            result = self._run_helper(
                "probe_shared", payload, timeout=30.0, phase="config"
            )
        except ProvisioningError as error:
            if error.code in {_CODE_PATH, _CODE_HELPER}:
                return False
            raise
        return bool(result.get("shared"))


def _validated_cleanup_store_root(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value
        or any(character in "\x00\r\n" for character in value)
    ):
        msg = "Remote cleanup handle has an invalid store_root."
        raise ValueError(msg)
    if os.name == "nt" and Path(value).is_absolute():
        path = Path(value)
        if path == path.parent or ".." in path.parts:
            msg = "Remote cleanup handle has an invalid store_root."
            raise ValueError(msg)
        return value
    normalized = posixpath.normpath(value)
    if (
        not normalized.startswith("/")
        or normalized.startswith("//")
        or normalized == "/"
        or ".." in Path(value).parts
    ):
        msg = "Remote cleanup handle has an invalid store_root."
        raise ValueError(msg)
    return value


def _target_from_result(data: Mapping[str, Any]) -> TargetPlatform:
    target_data = data.get("target")
    if not isinstance(target_data, Mapping):
        msg = "Remote runtime field 'target' must be an object."
        raise TypeError(msg)
    for key in ("os", "arch", "python_implementation", "python_version"):
        if not isinstance(target_data.get(key), str):
            msg = f"Remote runtime target field {key!r} must be a string."
            raise TypeError(msg)
    for key in ("libc", "conda_subdir"):
        value = target_data.get(key)
        if value is not None and not isinstance(value, str):
            msg = f"Remote runtime target field {key!r} must be a string or null."
            raise TypeError(msg)
    return TargetPlatform.from_dict(dict(target_data))


def _required_string_field(data: Mapping[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str):
        msg = f"Remote runtime field {key!r} must be a string."
        raise TypeError(msg)
    return value


def _string_mapping_field(data: Mapping[str, Any], key: str) -> dict[str, str]:
    value = data.get(key, {})
    if not isinstance(value, Mapping) or not all(
        isinstance(item_key, str) and isinstance(item, str)
        for item_key, item in value.items()
    ):
        msg = f"Remote runtime field {key!r} must map strings to strings."
        raise ValueError(msg)
    return {str(item_key): str(item) for item_key, item in value.items()}


def _string_sequence_field(data: Mapping[str, Any], key: str) -> tuple[str, ...]:
    value = data.get(key, [])
    if not isinstance(value, (list, tuple)) or not all(
        isinstance(item, str) for item in value
    ):
        msg = f"Remote runtime field {key!r} must be a list of strings."
        raise ValueError(msg)
    return tuple(value)


def _runtime_from_result(
    data: Mapping[str, Any], host_id: str
) -> RemotePreparedRuntime:
    try:
        target = _target_from_result(data)
        environment = _string_mapping_field(data, "activation_environment")
        source_map = _string_mapping_field(data, "source_map")
        path_prefixes = _string_sequence_field(data, "path_prefixes")
        import_paths = _string_sequence_field(data, "import_paths")
        argv_prefix = _string_sequence_field(data, "argv_prefix")
        raw_handle = data.get("cleanup_handle")
        if not isinstance(raw_handle, Mapping):
            msg = "Remote cleanup handle must be an object."
            raise TypeError(msg)  # noqa: TRY301
        missing_fields = {
            "store_root",
            "namespace",
            "run_id",
            "owner_id",
        } - set(raw_handle)
        if missing_fields:
            msg = (
                "Remote cleanup handle is missing fields: "
                + ", ".join(sorted(missing_fields))
                + "."
            )
            raise ValueError(msg)  # noqa: TRY301
        store_root_value = _validated_cleanup_store_root(raw_handle["store_root"])
        cleanup_handle = {
            "store_root": store_root_value,
            **{
                key: _validate_component(value, f"cleanup {key}")
                for key, value in raw_handle.items()
                if key != "store_root"
            },
        }
        raw_wrapper = data.get("wrapper_path")
        if raw_wrapper is not None and not isinstance(raw_wrapper, str):
            msg = "Remote runtime field 'wrapper_path' must be a string or null."
            raise ValueError(msg)  # noqa: TRY301
        wrapper_path = raw_wrapper or None
        return RemotePreparedRuntime(
            host_id=host_id,
            environment_key=_required_string_field(data, "environment_key"),
            environment_provider=_required_string_field(data, "environment_provider"),
            environment_root=_required_string_field(data, "environment_root"),
            workspace_root=_required_string_field(data, "workspace_root"),
            target=target,
            activation_environment=environment,
            path_prefixes=path_prefixes,
            import_paths=import_paths,
            source_map=source_map,
            working_directory=_required_string_field(data, "working_directory"),
            argv_prefix=argv_prefix,
            remote_python=_required_string_field(data, "remote_python"),
            status_dir=_required_string_field(data, "status_dir"),
            worker_env_file=_required_string_field(data, "worker_env_file"),
            wrapper_path=wrapper_path,
            remote_store_root=_required_string_field(data, "remote_store_root"),
            cleanup_handle=cleanup_handle,
        )
    except (KeyError, TypeError, ValueError) as error:
        msg = "Remote preparation helper returned malformed runtime fields."
        raise ProvisioningError(
            _CODE_HELPER,
            msg,
            phase="prepare",
            host=host_id,
            details=str(error),
            remediation="Install a matching pytask-parallel remote helper.",
        ) from error


__all__ = [
    "REMOTE_PROTOCOL_VERSION",
    "EnvironmentSpec",
    "ErrorPhase",
    "HostDescription",
    "PreparationHost",
    "PreparationRequest",
    "ProvisioningError",
    "RemotePreparedRuntime",
    "SSHConfig",
    "SSHPreparationHost",
    "Selection",
    "TargetPlatform",
    "deserialize_environment_spec",
    "serialize_environment_spec",
    "validate_ssh_config",
]
