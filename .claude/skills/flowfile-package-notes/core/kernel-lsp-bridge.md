# Kernel code-intelligence bridge

From `flowfile_core/CLAUDE.md`.

**Kernel code-intelligence bridge:** `kernel/routes.py::_lsp_forward` takes any pydantic `BaseModel` (it only `model_dump()`s) and every not-ready condition degrades to an empty 200.
`POST /{kernel_id}/lsp/dataframe_schemas` is the column-completion route: it returns `KernelDataframeSchemas` (`kernel/routes.py`, as `kernel/models.py` imports nothing else of core; it is the mirrored `DataframeSchemasResponse` plus core's own `answered`; a field only core sets never goes on `lsp/models.py`, which mirrors the kernel field for field), whose `state` defaults to `"unavailable"`, so a `{}` from the bridge (flag off, no Docker, kernel missing/not-owned, a pre-0.6.0 image 404) is already the right shape.
`manager._lsp_unsupported_warned` is keyed `(kernel_id, op)` with op-aware text — an image that serves `complete` but 404s a newer op must not log "has no code-intelligence endpoint" and then suppress the warning for the ops it genuinely lacks.
The mirrored `DataframeSchemasRequest` carries an opt-in `resolve_lazy_frames` (default off), forwarded verbatim like every other field: with it set the kernel resolves each `LazyFrame`'s schema — planner-only, but a scan can still do I/O — instead of reporting it `unresolved`.
The frontend does not send it yet.
`ExecuteResult.namespace_generation`/`revision` are optional passthroughs of the kernel's namespace identity (absent from an older runtime ⇒ defaults), which is how the editor rejects schema metadata minted by a different namespace instance.
