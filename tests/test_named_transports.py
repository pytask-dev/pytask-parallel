from __future__ import annotations

from pathlib import PurePosixPath

import pytest
from pytask import EXECUTOR_REGISTRY
from pytask import Config
from pytask import ExecutorRegistry
from pytask import PathNode
from pytask import Session
from pytask import TaskWithoutPath
from pytask import TaskWorker

from pytask_parallel.adapters import create_coiled_executor
from pytask_parallel.adapters import pytask_unconfigure
from pytask_parallel.remote import OrchestratedBackend
from pytask_parallel.transport import run_remote_task
from pytask_parallel.transport import stage_task
from pytask_parallel.transports import TRANSPORTS
from pytask_parallel.transports import configure_transports


def config_for(root):
    registry = ExecutorRegistry()
    registry.instances = {
        name: {"type": "coiled", "transport": "cluster"} for name in ("cpu", "gpu")
    }
    config = Config(
        {
            "root": root,
            "transports": {
                "cluster": {
                    "type": "shared",
                    "mounts": [{"local": "data", "remote": str(root / "worker")}],
                    "fallback": "files",
                },
                "files": {"type": "inline"},
            },
        }
    )
    config.stash[EXECUTOR_REGISTRY] = registry
    return config


def test_mixed(tmp_path):
    config = config_for(tmp_path)
    configure_transports(config)
    worker = tmp_path / "worker"
    worker.mkdir()
    (worker / "input").write_text("shared")
    (tmp_path / "input").write_text("inline")

    def compute(inputs, produces):
        assert inputs[0].read_text() == "shared"
        assert inputs[1].read_text() == "inline"
        produces[0].write_text("direct")
        produces[1].write_text("returned")

    task = TaskWithoutPath(
        name="compute",
        function=compute,
        depends_on={
            "inputs": [
                PathNode(path=tmp_path / "data/input"),
                PathNode(path=tmp_path / "input"),
            ]
        },
        produces={
            "produces": [
                PathNode(path=tmp_path / "data/nested/output"),
                PathNode(path=tmp_path / "output"),
            ]
        },
    )
    payload, restoration = stage_task(
        task, tmp_path, config.stash[TRANSPORTS]["cluster"]
    )
    assert payload.mounts == {worker}
    assert len(payload.inputs) == 1
    assert len(payload.products) == 2
    assert payload.products[payload.paths.index(worker / "nested/output")] is None
    assert len(restoration.products) == 1
    response = run_remote_task(payload, TaskWorker())
    assert (worker / "nested/output").read_text() == "direct"
    assert list(response.products.values()) == [b"returned"]
    assert restoration.restore(response).exc_info is None
    assert (tmp_path / "output").read_text() == "returned"


def test_reuse(tmp_path):
    pytest.importorskip("coiled")
    config = config_for(tmp_path)
    configure_transports(config)
    session = Session(config=config)
    executors = [
        create_coiled_executor(
            session, worker=TaskWorker(), transport=spec["transport"]
        )
        for spec in config.stash[EXECUTOR_REGISTRY].instances.values()
    ]
    assert isinstance(executors[0].backend, OrchestratedBackend)
    assert isinstance(executors[1].backend, OrchestratedBackend)
    assert executors[0].backend.transport is executors[1].backend.transport
    for executor in executors:
        executor.shutdown(())
    pytask_unconfigure(session)


@pytest.mark.parametrize(
    ("fallback", "match"), [("unknown", "Unknown transport"), ("cluster", "cycle")]
)
def test_bad_fallback(tmp_path, fallback, match):
    config = config_for(tmp_path)
    config["transports"]["files"] = {
        **config["transports"]["cluster"],
        "fallback": fallback,
    }
    with pytest.raises(ValueError, match=match):
        configure_transports(config)


def test_mount_selection(tmp_path):
    config = config_for(tmp_path)
    spec = config["transports"]["cluster"]
    del spec["fallback"]
    spec["mounts"].append({"local": "data/sub", "remote": "/specific"})
    configure_transports(config)
    shared = config.stash[TRANSPORTS]["cluster"]
    assert shared.resolve(tmp_path / "data/sub/file").path == PurePosixPath(
        "/specific/file"
    )
    with pytest.raises(ValueError, match="unmapped"):
        shared.resolve(tmp_path / "unmapped")


@pytest.mark.parametrize("kind", ["coiled", "threads"])
def test_invalid_reference(tmp_path, kind):
    config = config_for(tmp_path)
    config.stash[EXECUTOR_REGISTRY].instances["cpu"] = {
        "type": kind,
        "transport": "missing",
    }
    with pytest.raises(ValueError, match=r"Unknown transport|Only Coiled"):
        configure_transports(config)


def test_colliding_worker_paths(tmp_path):
    (tmp_path / "worker").mkdir()
    config = config_for(tmp_path)
    mounts = config["transports"]["cluster"]["mounts"]
    mounts.append({"local": "other", "remote": str(tmp_path / "worker")})
    configure_transports(config)
    task = TaskWithoutPath(
        name="compute",
        function=lambda: None,
        depends_on={
            "inputs": [
                PathNode(path=tmp_path / "data/input"),
                PathNode(path=tmp_path / "other/input"),
            ]
        },
    )
    payload, _ = stage_task(task, tmp_path, config.stash[TRANSPORTS]["cluster"])
    with pytest.raises(ValueError, match="collide"):
        run_remote_task(payload, TaskWorker())


@pytest.mark.parametrize("file_instead", [True, False])
def test_check_all_mounts_before_writing(tmp_path, file_instead):
    config = config_for(tmp_path)
    root = tmp_path / "worker"
    root.mkdir()
    missing = tmp_path / "missing"
    if file_instead:
        missing.touch()
    config["transports"]["cluster"]["mounts"].append(
        {"local": "other", "remote": str(missing)}
    )
    configure_transports(config)
    task = TaskWithoutPath(
        name="compute",
        function=lambda: None,
        produces={
            "produces": [
                PathNode(path=tmp_path / "data/sub/output"),
                PathNode(path=tmp_path / "other/sub/output"),
            ]
        },
    )
    payload, _ = stage_task(task, tmp_path, config.stash[TRANSPORTS]["cluster"])
    with pytest.raises(NotADirectoryError, match="missing"):
        run_remote_task(payload, TaskWorker())
    assert not (root / "sub").exists()
    assert not missing.is_dir()


def test_unused_mount(tmp_path):
    config = config_for(tmp_path)
    configure_transports(config)
    task = TaskWithoutPath(
        name="compute",
        function=lambda produces: produces.touch(),
        produces={"produces": PathNode(path=tmp_path / "inline")},
    )
    payload, restoration = stage_task(
        task, tmp_path, config.stash[TRANSPORTS]["cluster"]
    )
    assert not payload.mounts
    assert restoration.restore(run_remote_task(payload, TaskWorker())).exc_info is None
    assert (tmp_path / "inline").is_file()


def test_direct_is_reserved(tmp_path):
    config = config_for(tmp_path)
    config.stash[EXECUTOR_REGISTRY].instances["cpu"]["transport"] = "direct"
    configure_transports(config)
    config["transports"]["direct"] = {"type": "inline"}
    with pytest.raises(ValueError, match="reserved"):
        configure_transports(config)
