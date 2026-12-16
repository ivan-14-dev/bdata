"""Connector discovery.

Two sources of connectors are merged:

1. **Built-ins** shipped with the open core, registered with the
   ``@register`` decorator.
2. **Plugins** (including every proprietary connector) advertised by
   installed packages under the ``bdata.connectors`` entry-point group.

The core never imports plugin packages by name. Installing
``bdata-ee`` is enough for its connectors to appear here; a
broken or absent plugin is skipped, never fatal.

Nothing is imported at module load time beyond the standard library, to
keep the registry free of import cycles: built-in connector modules are
imported lazily the first time :func:`available` runs.
"""
from __future__ import annotations

from importlib.metadata import entry_points
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # annotations only; never imported at runtime here
    from .connectors.base import Connector

_BUILTIN: dict[str, type["Connector"]] = {}

ENTRY_POINT_GROUP = "bdata.connectors"

# Built-in connector modules whose import triggers their @register call.
_BUILTIN_MODULES = ("sqlite", "postgres")


def register(cls: type["Connector"]) -> type["Connector"]:
    """Class decorator registering a built-in connector."""
    if not getattr(cls, "name", ""):
        raise ValueError(f"{cls.__name__} must define a non-empty 'name'")
    _BUILTIN[cls.name] = cls
    return cls


def _load_builtins() -> None:
    import importlib

    for mod in _BUILTIN_MODULES:
        importlib.import_module(f".connectors.{mod}", package=__package__)


def available() -> dict[str, type["Connector"]]:
    """Return every connector the process can see: built-ins + plugins."""
    _load_builtins()

    found: dict[str, type["Connector"]] = dict(_BUILTIN)
    for ep in entry_points(group=ENTRY_POINT_GROUP):
        try:
            cls = ep.load()
            found[cls.name] = cls
        except Exception:
            # A faulty or uninstalled proprietary plugin must never
            # take the core down. Silently skip it.
            continue
    return found


def get(name: str) -> type["Connector"]:
    """Look up one connector class by name, or raise KeyError."""
    conns = available()
    if name not in conns:
        raise KeyError(
            f"Unknown connector {name!r}. Available: {sorted(conns)}"
        )
    return conns[name]
