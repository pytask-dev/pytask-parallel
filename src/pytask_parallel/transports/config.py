"""Build the experimental transport graph once per build."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from pathlib import PurePath
from pathlib import PurePosixPath
from pathlib import PureWindowsPath
from typing import TYPE_CHECKING
from typing import Any

from pytask_parallel.transports.core import InlineTransport
from pytask_parallel.transports.core import SharedPath

if TYPE_CHECKING:
    from pytask_parallel.transports.core import Transfer
    from pytask_parallel.transports.core import Transport


@dataclass(frozen=True)
class SharedTransport:
    """Map the most specific coordinator mount to its worker path."""

    mounts: tuple[tuple[Path, PurePath], ...]
    fallback: Transport | None

    def resolve(self, path: Path) -> SharedPath | Transfer:
        """Leave shared files in place and delegate unmatched paths."""
        for local, remote in self.mounts:
            if path.is_relative_to(local):
                parts = path.relative_to(local).parts
                if any(
                    type(remote)(part).name != part or part == ".." for part in parts
                ):
                    msg = f"Cannot represent {path} under worker mount {remote}."
                    raise ValueError(msg)
                return SharedPath(remote.joinpath(*parts), remote)
        if self.fallback is not None:
            return self.fallback.resolve(path)
        msg = f"No shared mount or fallback for {path}."
        raise ValueError(msg)


def _mounts(root: Path, specs: object) -> tuple[tuple[Path, PurePath], ...]:
    if not isinstance(specs, list) or not specs:
        msg = "Shared transports require a nonempty mounts list."
        raise ValueError(msg)
    result: dict[Path, PurePath] = {}
    for spec in specs:
        if (
            not isinstance(spec, dict)
            or spec.keys() != {"local", "remote"}
            or not all(isinstance(v, str) and v for v in spec.values())
        ):
            msg = "Each mount requires local and remote path strings."
            raise ValueError(msg)
        local = (root / spec["local"]).absolute()
        value = spec["remote"]
        remote = (
            PureWindowsPath(value)
            if PureWindowsPath(value).is_absolute()
            else PurePosixPath(value)
        )
        if (
            local in result
            or not remote.is_absolute()
            or ".." in remote.parts
            or ".." in local.parts
        ):
            msg = f"Invalid or duplicate shared mount {spec!r}. Use absolute paths."
            raise ValueError(msg)
        result[local] = remote
    return tuple(sorted(result.items(), key=lambda pair: -len(pair[0].parts)))


def _resolve_transports(  # noqa: C901
    config: dict[str, Any],
) -> dict[str, Transport]:
    """Resolve named fallback references before provisioning any executors."""
    specs = config.get("transports", {})
    if not isinstance(specs, dict):
        msg = "Expected a table of named transports."
        raise TypeError(msg)
    resolved: dict[str, Transport] = {}

    def resolve(name: str, seen: tuple[str, ...] = ()) -> Transport:
        if not isinstance(name, str) or not name or name not in specs:
            msg = f"Unknown transport {name!r}."
            raise ValueError(msg)
        if name in seen:
            msg = f"Transport cycle: {' -> '.join((*seen, name))}."
            raise ValueError(msg)
        if name in resolved:
            return resolved[name]
        spec = specs[name]
        if spec == {"type": "inline"}:
            resolved[name] = InlineTransport()
        elif (
            isinstance(spec, dict)
            and spec.get("type") == "shared"
            and spec.keys() <= {"type", "mounts", "fallback"}
        ):
            if "fallback" not in spec:
                fallback = None
            elif spec["fallback"] == "inline":
                fallback = InlineTransport()
            else:
                fallback = resolve(spec["fallback"], (*seen, name))
            resolved[name] = SharedTransport(
                _mounts(config["root"], spec.get("mounts")), fallback
            )
        else:
            msg = f"Invalid transport configuration for {name!r}."
            raise ValueError(msg)
        return resolved[name]

    reserved = next((name for name in ("direct", "inline") if name in specs), None)
    if reserved is not None:
        msg = f"The transport name {reserved!r} is reserved."
        raise ValueError(msg)
    for name in specs:
        resolve(name)
    return resolved


def configure_transports(config: dict[str, Any]) -> None:
    """Check all executor references before workers start."""
    resolved = _resolve_transports(config)
    for spec in config["_named_executors"].values():
        if isinstance(spec, dict) and "transport" in spec:
            if spec.get("type") not in {"coiled", "dask"}:
                msg = "Only Coiled and Dask executors support named transports."
                raise ValueError(msg)
            name = spec["transport"]
            if name in {"direct", "inline"}:
                continue
            if not isinstance(name, str) or name not in resolved:
                msg = f"Unknown transport {name!r}."
                raise ValueError(msg)
    config["_transports"] = resolved
