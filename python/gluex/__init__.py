"""Analysis utilities for the GlueX experiment."""

from importlib import import_module as _import_module

from . import gluex as _native
from .gluex import *  # noqa: F403 - Re-export the native gluex API.

__all__ = [name for name in _native.__all__ if name != "_plotting"]
__all__ += ["pawian", "plotting", "rucio", "selection"]  # noqa: F405 - Loaded on first access.


def __getattr__(name: str):
    if name in {"pawian", "plotting", "rucio", "selection"}:
        return _import_module(f".{name}", __name__)
    message = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(message)


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
