"""One Dask submission backend with explicit deployment ownership contexts."""

from __future__ import annotations

import re
from contextlib import ExitStack
from dataclasses import dataclass
from functools import partial
from importlib import import_module
from typing import TYPE_CHECKING
from typing import Any
from typing import Generic
from typing import Protocol
from typing import TypeVar
from uuid import NAMESPACE_URL
from uuid import uuid4
from uuid import uuid5

from pytask_parallel.executors.common import as_future
from pytask_parallel.workers.invocation import invoke_distributed
from pytask_parallel.workers.serialization import serialize_argument

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    from pytask import PTask

    from pytask_parallel.transports import Payload

_T = TypeVar("_T")
_Arg = TypeVar("_Arg", bound="PTask | Payload")


def task_key(task: PTask) -> str:
    """Group duration estimates by definition, keeping submissions unique."""
    func = task.function
    name = getattr(func, "__qualname__", type(func).__qualname__)
    source = getattr(task, "path", None) or getattr(func, "__module__", "")
    token = uuid5(NAMESPACE_URL, f"{source}::{name}").hex[:12]
    label = re.sub(r"\W", "_", name)
    return f"pytask_{label}_{token}-0{uuid4().hex}"


@dataclass(frozen=True)
class DaskSubmission:
    """A live client plus the worker-side callable that consumes its payloads."""

    client: Any
    invocation: Callable[[Any], Any]
    validate_argument: Callable[[Any], None] | None = None


class DaskDeployment(Protocol):
    """An ownership context that supplies a Dask client and invocation."""

    def __enter__(self) -> DaskSubmission:
        """Acquire the client and invocation, owned or borrowed as appropriate."""

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Release only resources owned by this deployment context."""


class BorrowedClientDeployment:
    """Use a caller-owned client and never close it."""

    def __init__(self, client: Any, invocation: Callable[[Any], Any]) -> None:  # noqa: ANN401
        self.client = client
        self.invocation = invocation
        self._claimed = False

    def __enter__(self) -> DaskSubmission:
        """Borrow the client once without taking ownership."""
        if self._claimed:
            msg = "Borrowed Dask client deployment cannot be entered twice."
            raise RuntimeError(msg)
        self._claimed = True
        return DaskSubmission(self.client, self.invocation)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Leave the borrowed client open for its owner."""
        del exc_type, exc_value, traceback


class ExternalAddressDeployment:
    """Connect one owned synchronous client to an external scheduler address."""

    def __init__(self, address: str, invocation: Callable[[Any], Any]) -> None:
        self.address = address
        self.invocation = invocation
        self.client: Any = None

    def __enter__(self) -> DaskSubmission:
        """Connect an owned client to the configured external scheduler."""
        distributed = import_module("distributed")
        client = distributed.Client(self.address, set_as_default=False)
        self.client = client
        return DaskSubmission(client, self.invocation)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the client this deployment connected."""
        del exc_type, exc_value, traceback
        if self.client is not None:
            self.client.close()


class LocalDaskDeployment:
    """Create an owned local cluster and client lazily on first submission."""

    def __init__(self, n_workers: int | None, invocation: Callable[[Any], Any]) -> None:
        self.n_workers = n_workers
        self.invocation = invocation
        self._stack = ExitStack()

    def __enter__(self) -> DaskSubmission:
        """Start the owned local cluster and its client."""
        distributed = import_module("distributed")
        with ExitStack() as stack:
            cluster = distributed.LocalCluster(
                n_workers=self.n_workers,
                threads_per_worker=1,
                dashboard_address=None,
            )
            stack.callback(cluster.close)
            client = distributed.Client(cluster, set_as_default=False)
            stack.callback(client.close)
            self._stack = stack.pop_all()
        return DaskSubmission(client, self.invocation)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the owned client before closing its local cluster."""
        del exc_type, exc_value, traceback
        self._stack.close()


def distributed_invocation(
    func: Callable[..., Any], *, direct: bool
) -> Callable[[Any], Any]:
    """Wrap a local/external worker function to decode serialized arguments."""
    del direct
    return partial(invoke_distributed, func)


class DaskBackend(Generic[_Arg, _T]):
    """Submit, serialize, track and cancel all Dask-backed work through one backend."""

    def __init__(
        self,
        deployment: DaskDeployment | Callable[..., Any],
        *,
        client: object | None = None,
        address: str | None = None,
        n_workers: int | None = None,
    ) -> None:
        if callable(deployment) and not hasattr(deployment, "__enter__"):
            invocation = distributed_invocation(deployment, direct=True)
            if client is not None:
                deployment = BorrowedClientDeployment(client, invocation)
            elif address is not None:
                deployment = ExternalAddressDeployment(address, invocation)
            else:
                deployment = LocalDaskDeployment(n_workers, invocation)
        if not hasattr(deployment, "__enter__") or not hasattr(deployment, "__exit__"):
            msg = "DaskBackend requires a Dask deployment ownership context."
            raise TypeError(msg)
        self.deployment: Any = deployment
        self.client: Any = None
        self._submission: DaskSubmission | None = None
        self._stack = ExitStack()
        self._closed = False

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        """Expose deployment diagnostics while keeping submission paths unified."""
        deployment = object.__getattribute__(self, "deployment")
        return getattr(deployment, name)

    @property
    def initialized(self) -> bool:
        """Whether the deployment context has been entered."""
        return self._submission is not None

    def initialize(self) -> None:
        """Enter the deployment ownership context once."""
        if self._closed:
            msg = "Cannot initialize a closed Dask backend."
            raise RuntimeError(msg)
        if self._submission is not None:
            return
        submission = self._stack.enter_context(self.deployment)
        self._submission = submission
        self.client = submission.client

    def submit(self, task: PTask, argument: _Arg) -> Any:  # noqa: ANN401
        """Serialize and submit one payload, preserving remote cancellation."""
        if self._closed:
            msg = "Cannot submit to a closed Dask backend."
            raise RuntimeError(msg)
        if self._submission is None:
            msg = f"Dask backend is not initialized for {task.name!r}."
            raise RuntimeError(msg)
        if self._submission.validate_argument is not None:
            self._submission.validate_argument(argument)
        data = serialize_argument(argument)
        job = self._submission.client.submit(
            self._submission.invocation, data, key=task_key(task)
        )
        return as_future(job)

    def shutdown(self) -> None:
        """Exit the deployment context and close every owned resource once."""
        if self._closed:
            return
        self._closed = True
        try:
            self._stack.close()
        finally:
            self._submission = None
