"""Per-op handlers — one module per top-level op family.

Each handler returns a :class:`ToolExecutionResult`. Shared helpers live in
the parent ``executor`` package's ``_internal`` / ``refusals`` / ``coercions``
modules; ``update`` also uses ``add``, and ``connections`` uses ``update``.
"""
