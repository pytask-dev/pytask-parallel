"""Register markers used by infrastructure tests standalone."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pytest

_MARKERS = {
    "extended": "slower live fixture checks enabled in scheduled/manual CI",
    "live": "requires a live infrastructure fixture or container runtime",
}


def pytest_configure(config: pytest.Config) -> None:
    configured = "\n".join(config.getini("markers"))
    for name, description in _MARKERS.items():
        if f"{name}:" not in configured:
            config.addinivalue_line("markers", f"{name}: {description}")
