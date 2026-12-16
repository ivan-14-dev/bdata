"""Built-in connectors.

Connector modules are imported lazily by ``bdata.registry`` (via
:func:`bdata.registry.available`) so that importing this package —
for example to reach ``connectors.base`` — has no side effects and
causes no import cycles. Do not import the submodules here.
"""
