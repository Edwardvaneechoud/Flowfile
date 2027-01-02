"""Subflows from Python: declare a flow's ports, register it in the catalog, and run it from another flow.

``FlowInput`` and ``FlowFrame.to_flow_output`` place the ``flow_input``/``flow_output`` nodes that
make up a flow's callable surface; the run_flow node orders its slots by node id, so the order
the ports are created in is the order of ``RunFlow``'s inputs and outputs. ``register_flow``
saves the graph as a YAML file and files it in the catalog, ``flow_ref`` (and
``SchemaReference.get_flow``) finds a registered flow, and ``RunFlow`` places a run_flow node
whose outputs only exist once the parent flow runs.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
from pydantic import ValidationError

from flowfile_core.catalog import (
    AmbiguousFlowError,
    CatalogError,
    CatalogService,
    FlowExistsError,
    FlowNotFoundError,
    NamespaceNotFoundError,
    NotAuthorizedError,
    SQLAlchemyCatalogRepository,
)
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile import subflow
from flowfile_core.flowfile.catalog_helpers import _safe_filename_stem, register_python_editor_flow
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.flow_node.input_handles import input_handle
from flowfile_core.flowfile.flow_node.multi_output import output_handle
from flowfile_core.flowfile.param_types import coerce_param_value
from flowfile_core.flowfile.parameter_resolver import find_unresolved_in_model
from flowfile_core.notebook.lookup import metadata_lookup
from flowfile_core.schemas import input_schema
from flowfile_frame import _metadata
from flowfile_frame._identity import current_user_id
from flowfile_frame._metadata import Registration
from flowfile_frame.catalog_reference import CatalogReference, SchemaReference
from flowfile_frame.config import logger
from flowfile_frame.custom_node import _warn_session_only_custom_nodes
from flowfile_frame.expr import Expr
from flowfile_frame.native import NativeNode, NativeNodeError, Node
from flowfile_frame.notebook import refuse
from flowfile_frame.parameters import (
    Parameter,
    _as_parameter_string,
    _description_text,
    _graph_of,
    _param_name,
    refuse_parameter_as_column,
)
from shared.dtype_utils import dtype_text
from shared.storage_config import storage

if TYPE_CHECKING:
    from polars._typing import PolarsDataType

    from flowfile_core.flowfile.flow_node.flow_node import FlowNode
    from flowfile_core.flowfile.param_types import FlowParameter
    from flowfile_frame.flow_frame import FlowFrame


class FlowRef:
    """Handle to a catalog-registered flow: what ``RunFlow`` runs.

    Get one from :func:`flow_ref`, ``SchemaReference.get_flow`` or :func:`register_flow`, which
    check the registration, access and the flow file; the constructor only holds the values.
    ``flow_uuid`` survives the registration being deleted and recreated (the run_flow node uses
    it to repair a dangling id). ``schema`` is the schema the flow is filed under (``None``
    outside a schema), so ``ref.schema.read_table(...)`` works from the same handle.
    """

    __slots__ = ("registration_id", "flow_uuid", "flow_path", "name", "schema")

    registration_id: int
    flow_uuid: str
    flow_path: str
    name: str
    schema: SchemaReference | None

    def __init__(
        self,
        registration_id: int,
        flow_uuid: str,
        flow_path: str,
        name: str,
        schema: SchemaReference | None = None,
    ) -> None:
        object.__setattr__(self, "registration_id", registration_id)
        object.__setattr__(self, "flow_uuid", flow_uuid)
        object.__setattr__(self, "flow_path", flow_path)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "schema", schema)

    def __setattr__(self, key: str, value: object) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, key: str) -> None:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __repr__(self) -> str:
        return (
            f"FlowRef(name={self.name!r}, namespace={self.namespace_full_name!r}, "
            f"registration_id={self.registration_id}, flow_uuid={self.flow_uuid!r})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FlowRef):
            return NotImplemented
        return self.registration_id == other.registration_id and self.flow_uuid == other.flow_uuid

    def __hash__(self) -> int:
        return hash(("FlowRef", self.flow_uuid))

    def __getstate__(self) -> tuple[int, str, str, str, SchemaReference | None]:
        return (self.registration_id, self.flow_uuid, self.flow_path, self.name, self.schema)

    def __setstate__(self, state: tuple[int, str, str, str, SchemaReference | None]) -> None:
        for key, value in zip(self.__slots__, state, strict=True):
            object.__setattr__(self, key, value)

    @property
    def namespace_full_name(self) -> str | None:
        """``"catalog.schema"`` of the schema the flow is filed under, or ``None``."""
        if self.schema is None:
            return None
        return f"{self.schema.catalog.name}.{self.schema.name}"

    def to_subflow_reference(self) -> input_schema.SubflowReference:
        """The reference a run_flow node stores."""
        return input_schema.SubflowReference(
            registration_id=self.registration_id,
            flow_uuid=self.flow_uuid,
            flow_path=self.flow_path,
            namespace=self.namespace_full_name,
            name=self.name,
        )


def _schema_reference(namespace_id: int | None) -> SchemaReference | None:
    """The ``SchemaReference`` of a level-1 namespace; ``None`` for no namespace or a catalog."""
    namespace = _metadata.namespace(namespace_id) if namespace_id is not None else None
    if namespace is None or namespace.parent_id is None:
        return None
    parent = _metadata.namespace(namespace.parent_id)
    if parent is None:
        return None
    return SchemaReference._from_namespace(CatalogReference._from_namespace(parent), namespace)


def _flow_ref_from_registration(registration: Registration) -> FlowRef:
    return FlowRef(
        registration.id,
        registration.flow_uuid,
        registration.flow_path,
        registration.name,
        _schema_reference(registration.namespace_id),
    )


def _resolve_namespace(namespace: str | SchemaReference | CatalogReference | None) -> tuple[int | None, str | None]:
    """``(namespace id, "catalog.schema")`` of ``namespace``; ``(None, None)`` means every namespace.

    A string is a dotted ``"catalog.schema"`` name (a bare catalog name is the catalog itself);
    a reference's id is re-verified, since the namespace can have been deleted since.
    """
    if namespace is None:
        return None, None
    if isinstance(namespace, str):
        namespace_id = _metadata.namespace_id_by_full_name(namespace)
        if namespace_id is None:
            raise NativeNodeError(
                f"There is no catalog or schema {namespace!r}; pass an existing 'catalog.schema' name"
            ) from NamespaceNotFoundError(name=namespace)
        return namespace_id, namespace
    if isinstance(namespace, SchemaReference | CatalogReference):
        stored = _metadata.namespace(namespace.id)
        if stored is None or stored.name != namespace.name:
            raise NativeNodeError(
                f"{type(namespace).__name__} {namespace.name!r} (id={namespace.id}) no longer exists; "
                "look it up again with ff.get_catalog(...)"
            ) from NamespaceNotFoundError(namespace_id=namespace.id)
        return stored.id, _metadata.namespace_full_name(stored.id)
    raise NativeNodeError(
        f"namespace must be a 'catalog.schema' string, a SchemaReference or a CatalogReference, "
        f"got {type(namespace).__name__}"
    )


def _ambiguous(name: str, matches: Sequence[Any]) -> AmbiguousFlowError:
    """``matches`` are registrations (rows or :class:`Registration`): ``id``, ``name`` and ``namespace_id``."""
    candidates = [
        {
            "id": r.id,
            "name": r.name,
            "namespace_id": r.namespace_id,
            "namespace_name": _metadata.namespace_full_name(r.namespace_id),
        }
        for r in matches
    ]
    return AmbiguousFlowError(name, candidates)


def _not_found_message(name: str, namespace_name: str | None) -> str:
    if namespace_name is None:
        return f"No flow named {name!r} in any schema you can use"
    if "." not in namespace_name:
        return (
            f"No flow named {name!r} directly in catalog {namespace_name!r}; "
            f"a catalog name does not search its schemas, so pass '{namespace_name}.<schema>'"
        )
    return f"No flow named {name!r} in {namespace_name!r} that you can use; the schema's list_flows() shows the names"


def _find_registration(
    namespace: tuple[int | None, str | None],
    name: str | None,
    uuid: str | None,
    registration_id: int | None,
) -> Registration:
    """The one registration the arguments select; a uuid or id is cross-checked against name and namespace."""
    namespace_id, namespace_name = namespace
    if uuid is None and registration_id is None:
        matches = [r for r in _metadata.flow_registrations(namespace_id=namespace_id, name=name) if r.usable]
        if not matches:
            raise NativeNodeError(_not_found_message(name, namespace_name)) from FlowNotFoundError(
                name=f"{namespace_name}.{name}" if namespace_name else name
            )
        if len(matches) > 1:
            error = _ambiguous(name, matches)
            if namespace_id is not None:
                fix = "pick one with registration_id= or uuid="
            else:
                example = error.candidates[0]["namespace_name"] or "catalog.schema"
                fix = f"pass its schema first, e.g. ff.flow_ref({example!r}, {name!r}), or registration_id="
            raise NativeNodeError(f"{error}; {fix}") from error
        return matches[0]
    if uuid is not None:
        found = _metadata.flow_registrations(flow_uuid=uuid)
        if not found:
            raise NativeNodeError(
                f"No flow is registered with uuid {uuid!r}; look it up by name instead"
            ) from FlowNotFoundError(name=f"uuid={uuid}")
        registration = found[0]
        if registration_id is not None and registration.id != registration_id:
            raise NativeNodeError(f"uuid {uuid} belongs to registration {registration.id}, not {registration_id}")
    else:
        found = _metadata.flow_registrations(registration_id=registration_id)
        if not found:
            raise NativeNodeError(
                f"No flow registration has id {registration_id}; look it up by name instead"
            ) from FlowNotFoundError(registration_id=registration_id)
        registration = found[0]
    if name is not None and registration.name != name:
        raise NativeNodeError(f"Flow registration {registration.id} is named {registration.name!r}, not {name!r}")
    if namespace_id is not None and registration.namespace_id != namespace_id:
        raise NativeNodeError(f"Flow {registration.name!r} ({registration.id}) is not in {namespace_name!r}")
    if not registration.usable:
        raise NativeNodeError(
            f"Flow {registration.name!r} (registration {registration.id}) is not shared with you; "
            "ask its owner to share it with a group you are in"
        ) from NotAuthorizedError(current_user_id(), f"use flow '{registration.name}'")
    return registration


def flow_ref(
    namespace: str | SchemaReference | CatalogReference | None = None,
    name: str | None = None,
    *,
    uuid: str | None = None,
    registration_id: int | None = None,
) -> FlowRef:
    """Find a registered flow by ``uuid``, by ``registration_id``, or by ``name`` within ``namespace``.

    ``namespace`` is a ``"catalog.schema"`` string (a bare catalog name selects the catalog
    itself), a ``SchemaReference``/``CatalogReference``, or ``None`` for every namespace. A uuid
    or id is exact and is cross-checked against ``name`` and ``namespace`` when those are given
    too. A flow name is unique neither across namespaces nor within one, so more than one
    match raises rather than picking one; flows the current user may not use are left out. The
    registration must store an absolute path to an existing file: the run_flow node opens it
    without a base directory. The result always carries the uuid. Every failed lookup raises
    ``NativeNodeError``, chained from the ``flowfile_core.catalog`` error it stands for.
    """
    if uuid is None and registration_id is None and not name:
        raise NativeNodeError("flow_ref needs a flow name, uuid= or registration_id=")
    resolved_namespace = _resolve_namespace(namespace)
    registration = _find_registration(resolved_namespace, name, uuid, registration_id)
    ref = _flow_ref_from_registration(registration)
    _check_flow_file(ref)
    return ref


def _list_flow_refs(schema: SchemaReference) -> list[FlowRef]:
    """Every flow filed under ``schema`` that the current user (``_identity.current_user_id``) may use, by name."""
    namespace_id, _ = _resolve_namespace(schema)
    return [
        FlowRef(r.id, r.flow_uuid, r.flow_path, r.name, schema)
        for r in _metadata.flow_registrations(namespace_id=namespace_id)
        if r.usable
    ]


def _registration_path(
    service: CatalogService, namespace_id: int, namespace_name: str | None, name: str, overwrite: bool
) -> Path:
    """Where the flow file goes: the file of the flow already registered under ``name``, else a new one.

    Re-registering keeps the file (and so the registration id and uuid) when it lives in the
    Python-editor flows directory, which only holds flows written from code; any other file
    is only replaced with ``overwrite``. A new file is named after the schema and the flow,
    suffixed when a registration already uses that path.
    """
    matches = service.repo.list_flows_by_name(name, namespace_id)
    if len(matches) > 1:
        error = _ambiguous(name, matches)
        raise NativeNodeError(f"{error}; register under another name or in another schema=") from error
    editor_dir = storage.python_editor_flows_directory.resolve()
    if matches:
        existing = Path(matches[0].flow_path)
        if overwrite or existing.resolve().is_relative_to(editor_dir):
            return existing
        raise NativeNodeError(
            f"Flow {name!r} is already registered in {namespace_name!r} with a file outside the Python-editor "
            f"flows directory ({existing}); pass overwrite=True to replace that file, or pick another name"
        ) from FlowExistsError(name, namespace_id)
    stem = _safe_filename_stem(f"{namespace_name}__{name}")
    path, suffix = editor_dir / f"{stem}.yaml", 1
    while service.repo.get_flow_by_path(str(path)) is not None:
        suffix += 1
        path = editor_dir / f"{stem}_{suffix}.yaml"
    return path


def register_flow(
    flow_or_frame: FlowGraph | FlowFrame,
    *,
    name: str,
    schema: SchemaReference | None = None,
    overwrite: bool = False,
    description: str | None = None,
) -> FlowRef:
    """Save a flow as a YAML file and register it in the catalog under ``name``; return its ``FlowRef``.

    ``schema`` defaults to ``General.Python Editor``. Registering the same name in the same
    schema again rewrites the same file, so a re-run script keeps the registration id and uuid;
    a same-name flow whose file lives elsewhere (one saved from the designer) raises
    ``NativeNodeError`` unless ``overwrite=True``, which replaces that file. This writes the
    file and the catalog row when it is called. The graph is laid out first so it opens cleanly
    on the canvas, and afterwards lives at the registered file (``flow_settings.path``). Warns
    about custom node classes that are not installed.

    ``description`` is set on the flow first, as ``ff.set_flow_description`` does; ``None`` leaves
    the flow's own description alone, and a flow that never had one keeps what the catalog holds.
    """
    refuse("ff.register_flow")
    graph = _graph_of(flow_or_frame)
    if not name or not name.strip():
        raise NativeNodeError("register_flow needs a non-empty name")
    text = None if description is None else _description_text(description)
    _warn_session_only_custom_nodes(graph, f"register_flow({name!r})")
    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        if schema is None:
            default = service.ensure_python_editor_flows_namespace()
            if default is None:
                raise NativeNodeError("There is no 'General' catalog to hold the default schema; pass schema=")
            namespace_id = default.id
        else:
            namespace_id, _ = _resolve_namespace(schema)
        namespace_name = service.resolve_namespace_full_name(namespace_id)
        path = _registration_path(service, namespace_id, namespace_name, name, overwrite)
    if text is not None:
        graph.flow_settings.description = text
    graph.apply_layout()
    try:
        registration_id = register_python_editor_flow(
            graph, name=name, namespace_id=namespace_id, flow_path=str(path), user_id=current_user_id()
        )
    except CatalogError as exc:
        raise NativeNodeError(
            f"Could not register flow {name!r} in {namespace_name!r} ({exc}); pass an existing schema="
        ) from exc
    return flow_ref(registration_id=registration_id)


def _raw_data_from_schema(
    schema: Mapping[str, PolarsDataType] | Sequence[tuple[str, PolarsDataType]],
) -> input_schema.RawData:
    """Zero-row ``RawData`` typed by ``schema``; dtypes are written in full, nested ones included."""
    items = list(schema.items()) if isinstance(schema, Mapping) else list(schema)
    try:
        columns = [input_schema.MinimalFieldInfo(name=column, data_type=dtype_text(dtype)) for column, dtype in items]
    except (TypeError, ValueError) as exc:
        raise NativeNodeError(f"schema must map column names to dtypes: {exc}") from exc
    return input_schema.RawData(columns=columns, data=[[] for _ in columns])


def _raw_data_from_sample(sample: Mapping[str, Sequence[Any]] | pl.DataFrame) -> input_schema.RawData:
    try:
        frame = sample if isinstance(sample, pl.DataFrame) else pl.DataFrame(sample)
    except Exception as exc:
        raise NativeNodeError(f"sample must be a DataFrame or a dict of columns: {exc}") from exc
    return FlowDataEngine(frame).to_raw_data()


_RUN_FLOW_KEYWORDS = frozenset(
    {
        "self",
        "flow",
        "name",
        "schema",
        "overwrite",
        "inputs",
        "params",
        "param_frame",
        "iterate",
        "append_metadata",
        "description",
        "flow_graph",
    }
)


def FlowInput(
    name: str,
    *,
    schema: Mapping[str, PolarsDataType] | Sequence[tuple[str, PolarsDataType]] | None = None,
    sample: Mapping[str, Sequence[Any]] | pl.DataFrame | None = None,
    flow_graph: FlowGraph | None = None,
    description: str | None = None,
) -> FlowFrame:
    """Place a named ``flow_input`` node, an input a parent flow's ``RunFlow`` feeds, and return its frame.

    The frame is typed by ``schema`` (column name to dtype, as a dict, ``pl.Schema`` or list of
    pairs) with zero rows, or holds ``sample`` (a dict of columns or a DataFrame), which is what
    the flow reads when it runs on its own; with neither it is empty. The name must be unique
    among the graph's inputs and must not be one of ``RunFlow``'s own keywords (``params``,
    ``name``, ...), which ``RunFlow(ref, <input>=frame)`` could not feed. ``RunFlow`` orders its
    inputs by the order they were created in.
    """
    if isinstance(name, str) and name in _RUN_FLOW_KEYWORDS:
        raise NativeNodeError(
            f"Flow input name {name!r} is a RunFlow keyword, so RunFlow(..., {name}=frame) could not feed it; "
            f"name the input differently, e.g. {name + '_input'!r}"
        )
    if schema is not None and sample is not None:
        raise NativeNodeError("FlowInput takes schema= or sample=, not both")
    refuse_parameter_as_column(schema, "FlowInput(schema=)")
    refuse_parameter_as_column(list(sample) if isinstance(sample, Mapping) else None, "FlowInput(sample=)")
    if schema is not None:
        raw_data = _raw_data_from_schema(schema)
    elif sample is not None:
        raw_data = _raw_data_from_sample(sample)
    else:
        raw_data = input_schema.RawData(columns=[], data=[])
    settings = {"input_name": name, "raw_data_format": raw_data}
    return Node("flow_input", settings=settings, description=description, flow_graph=flow_graph).output


class FlowOutput:
    """A flow output name, declared once and used by ``to_flow_output`` and ``RunFlow``.

    ``frame.to_flow_output(output)`` places the ``flow_output`` node named ``output.name``, with
    ``description`` when the call gives none; ``run[output]`` and ``run.get_output(output)`` read
    that output of a ``RunFlow``. A plain string works in both places. Equal and hashable by name.
    """

    name: str
    description: str | None

    def __init__(self, name: str, *, description: str | None = None) -> None:
        if not isinstance(name, str) or not name.strip():
            raise NativeNodeError("FlowOutput needs a non-empty name")
        self.name = name
        self.description = description

    def __repr__(self) -> str:
        return f"FlowOutput({self.name!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, FlowOutput):
            return NotImplemented
        return self.name == other.name

    def __hash__(self) -> int:
        return hash(self.name)


def _to_flow_output(frame: FlowFrame, name: str | FlowOutput, description: str | None = None) -> FlowFrame:
    """Place a ``flow_output`` node named ``name`` below ``frame``; ``frame`` itself is returned.

    The sink has no output handle on the canvas, so nothing may chain from it.
    """
    if isinstance(name, FlowOutput):
        description = name.description if description is None else description
        name = name.name
    refuse_parameter_as_column(name, "to_flow_output")
    Node("flow_output", frame, settings={"output_name": name}, description=description)
    return frame


def _as_flow_ref(
    flow: FlowRef | int | FlowGraph | FlowFrame,
    name: str | None,
    schema: SchemaReference | None,
    overwrite: bool,
) -> FlowRef:
    """The registered flow ``RunFlow`` runs; a graph or frame is registered under ``name`` first."""
    from flowfile_frame.flow_frame import FlowFrame

    if isinstance(flow, FlowGraph | FlowFrame):
        refuse("RunFlow(<graph>, name=...)", "registers the graph as a flow file and catalog row")
        if not name:
            raise NativeNodeError(
                "RunFlow(<graph>) needs name=: the flow is registered under that name, and a re-run reuses it"
            )
        return register_flow(flow, name=name, schema=schema, overwrite=overwrite)
    given = [key for key, value in (("name=", name), ("schema=", schema)) if value is not None]
    if overwrite:
        given.append("overwrite=")
    if given:
        raise NativeNodeError(
            f"name=, schema= and overwrite= only apply when flow is a FlowGraph or a FlowFrame to register; "
            f"drop {', '.join(given)} for a {type(flow).__name__}"
        )
    if isinstance(flow, FlowRef):
        return flow
    if isinstance(flow, int) and not isinstance(flow, bool):
        return flow_ref(registration_id=flow)
    raise NativeNodeError(
        f"flow must be a FlowRef, a registration id, a FlowGraph or a FlowFrame, got {type(flow).__name__}"
    )


def _interface(ref: FlowRef) -> subflow.SubflowInterface:
    """The inputs, outputs and parameters of ``ref``'s flow, read from its file: here in a script, by core in a
    notebook kernel session (``_metadata.flow_interface``; the kernel mounts no host folder)."""
    try:
        return _metadata.flow_interface(ref.registration_id, ref.flow_uuid, ref.name, None)
    except Exception as exc:
        raise NativeNodeError(f"Could not read the inputs and outputs of flow {ref.name!r}: {exc}") from exc


def _check_flow_file(ref: FlowRef) -> None:
    """``NativeNodeError`` unless ``ref``'s flow file is an absolute path to an existing file; in a notebook kernel
    session core checks it when it reads the interface (:func:`_interface`)."""
    if metadata_lookup.get() is not None:
        _interface(ref)
        return
    path = Path(ref.flow_path)
    if not path.is_absolute() or not path.is_file():
        raise NativeNodeError(
            f"Flow {ref.name!r} (registration {ref.registration_id}) has no flow file at {ref.flow_path!r}; "
            "a run_flow node needs an absolute path to an existing file"
        )


def _bound_column(value: Any) -> str | None:
    """The column a parameter is bound to (a plain ``ff.col(...)``), or ``None`` for a constant."""
    if isinstance(value, Expr):
        value = value.expr
    if not isinstance(value, pl.Expr):
        return None
    if not value.meta.is_column():
        raise NativeNodeError(f"A parameter is bound to a plain column such as ff.col('region'), not {value}")
    return value.meta.output_name()


def _slot_frames(inputs: Mapping[str, FlowFrame] | None, keywords: dict[str, FlowFrame]) -> dict[str, FlowFrame]:
    """The frames fed to the child's inputs, from ``inputs=`` and the keyword frames; each input once."""
    if inputs is None:
        return keywords
    if not isinstance(inputs, Mapping):
        raise NativeNodeError(f"inputs= maps child input names to FlowFrames, got {type(inputs).__name__}")
    refuse_parameter_as_column(list(inputs), "RunFlow(inputs=)")
    if not all(isinstance(key, str) for key in inputs):
        raise NativeNodeError("inputs= maps child input names (strings) to FlowFrames, e.g. inputs={'orders': frame}")
    twice = sorted(set(inputs) & set(keywords))
    if twice:
        raise NativeNodeError(f"Input(s) {twice} are given both in inputs= and as keywords; pass each input once")
    return {**inputs, **keywords}


def _parameter_bindings(
    flow_name: str,
    specs: list[FlowParameter],
    params: Mapping[str, Any],
    param_frame: FlowFrame | None,
) -> list[input_schema.RunFlowParameterBinding]:
    """One binding per child parameter, in the child's order, as the designer writes them.

    An expression binds the parameter to a column of ``param_frame``; any other value is a
    constant, checked against the parameter's type now rather than when the flow runs. A
    ``Parameter`` or ``"${name}"`` value forwards a parameter of this flow, substituted by the
    run. An unset parameter keeps the child's default.
    """
    by_name = {spec.name: spec for spec in specs}
    unknown = sorted(set(params) - set(by_name))
    if unknown:
        raise NativeNodeError(f"Flow {flow_name!r} has no parameter(s) {unknown}; its parameters are {list(by_name)}")
    columns = param_frame.data.collect_schema().names() if param_frame is not None else []
    bindings = []
    for spec in specs:
        if spec.name not in params:
            bindings.append(input_schema.RunFlowParameterBinding(parameter_name=spec.name))
            continue
        column = _bound_column(params[spec.name])
        if column is not None:
            if param_frame is None:
                raise NativeNodeError(
                    f"Parameter {spec.name!r} is bound to column {column!r}; pass the frame holding it as param_frame="
                )
            if column not in columns:
                raise NativeNodeError(f"param_frame has no column {column!r} (parameter {spec.name!r}): {columns}")
            bindings.append(
                input_schema.RunFlowParameterBinding(parameter_name=spec.name, source="column", column_name=column)
            )
            continue
        constant = _as_parameter_string(params[spec.name])
        try:
            # A ${name} reference forwards a parent parameter; the run substitutes and checks it.
            if not find_unresolved_in_model(constant):
                coerce_param_value(spec.type, constant, spec.enum_values)
        except ValueError as exc:
            raise NativeNodeError(f"Parameter {spec.name!r} of flow {flow_name!r}: {exc}") from exc
        bindings.append(
            input_schema.RunFlowParameterBinding(parameter_name=spec.name, source="constant", constant_value=constant)
        )
    if param_frame is not None and not any(b.source == "column" for b in bindings):
        raise NativeNodeError(
            "param_frame is only read by column bindings; bind a parameter to one of its columns, "
            "e.g. params={'region': ff.col('region')}"
        )
    return bindings


class RunFlow(NativeNode):
    """A run_flow node: runs a registered flow inside this one, feeding its inputs and parameters.

    ``flow`` is a ``FlowRef``, a registration id, or a ``FlowGraph``/``FlowFrame`` that is
    registered first, with ``name=``, ``schema=`` and ``overwrite=`` as ``register_flow`` takes
    them (a re-run reuses that registration). Each child input is fed by keyword
    (``orders=frame``) or through ``inputs={"orders": frame}``, which also reaches an input
    named like one of these keywords. ``params`` sets child parameters: a constant, or
    ``ff.col(name)`` to read the value from ``param_frame`` (the first row, or one child run
    per row with ``iterate=True``, which needs such a column binding and appends ``param_*``
    and ``run_index`` columns unless ``append_metadata=False``). Outputs are named after the
    child's outputs, in creation order, and read with ``run[name]`` or ``run.get_output(name)``
    (a name or a ``FlowOutput``); a child without outputs has one, a summary row per run.
    Outputs are deferred: the child only runs when the parent flow does, or on ``collect()``,
    which runs it.
    """

    flow: FlowRef

    def __init__(
        self,
        flow: FlowRef | int | FlowGraph | FlowFrame,
        *,
        name: str | None = None,
        schema: SchemaReference | None = None,
        overwrite: bool = False,
        inputs: Mapping[str, FlowFrame] | None = None,
        params: Mapping[str | Parameter, Any] | None = None,
        param_frame: FlowFrame | None = None,
        iterate: bool = False,
        append_metadata: bool = True,
        description: str | None = None,
        flow_graph: FlowGraph | None = None,
        **input_frames: FlowFrame,
    ) -> None:
        from flowfile_frame.flow_frame import FlowFrame

        input_frames = _slot_frames(inputs, input_frames)
        refuse_parameter_as_column(list(input_frames), "RunFlow input slots")
        params = {_param_name(key): value for key, value in (params or {}).items()}
        self.flow = _as_flow_ref(flow, name, schema, overwrite)
        interface = _interface(self.flow)
        input_slots = [port.name for port in interface.inputs]
        output_slots = [port.name for port in interface.outputs]
        unknown = sorted(set(input_frames) - set(input_slots))
        if unknown:
            raise NativeNodeError(f"Flow {self.flow.name!r} has no input(s) {unknown}; its inputs are {input_slots}")
        not_frames = [key for key, value in input_frames.items() if not isinstance(value, FlowFrame)]
        if param_frame is not None and not isinstance(param_frame, FlowFrame):
            not_frames.append("param_frame")
        if not_frames:
            raise NativeNodeError(f"{not_frames} must be FlowFrames; wrap a Polars frame with ff.FlowFrame(...)")
        bindings = _parameter_bindings(self.flow.name, interface.parameters, params, param_frame)
        if iterate and not any(binding.source == "column" for binding in bindings):
            raise NativeNodeError(
                "iterate=True runs the flow once per row of param_frame, so it needs a parameter bound to one of "
                "its columns, e.g. params={'region': ff.col('region')}, param_frame=regions"
            )
        frames: list[FlowFrame] = [param_frame] if param_frame is not None else []
        handles = [input_handle(0)] if param_frame is not None else []
        for index, slot in enumerate(input_slots):
            if slot in input_frames:
                frames.append(input_frames[slot])
                handles.append(input_handle(index + 1))

        def make_settings(base: dict[str, Any]) -> input_schema.NodeRunFlow:
            try:
                return input_schema.NodeRunFlow(
                    **base,
                    flow_reference=self.flow.to_subflow_reference(),
                    input_slots=input_slots,
                    output_slots=output_slots,
                    parameter_specs=[spec.model_copy(deep=True) for spec in interface.parameters],
                    parameter_bindings=bindings,
                    iteration_mode="iterate" if iterate else "first_value",
                    append_run_metadata=append_metadata,
                )
            except ValidationError as exc:
                raise NativeNodeError(f"Invalid run_flow settings for flow {self.flow.name!r}: {exc}") from exc

        self._build(
            "run_flow",
            input_schema.NodeRunFlow,
            frames,
            make_settings,
            deferred=None,
            description=description,
            flow_graph=flow_graph,
            handles=handles,
        )

    def _seed_schemas(
        self, node: FlowNode, frames: Sequence[FlowFrame], handles: list[str]
    ) -> dict[str, list[FlowfileColumn]]:
        """Predicted schema per output handle, read from the child's file without running it.

        A child without outputs returns one summary row per run, so its single handle carries
        the run-summary columns.
        """
        settings: input_schema.NodeRunFlow = node.setting_input
        if not settings.output_slots:
            return {output_handle(0): subflow.predict_run_summary_schema(settings)}
        predicted = subflow.predict_run_flow_named_schemas(settings)
        if not predicted:
            logger.warning(
                "Could not predict the outputs of flow registration %s; they start without columns until the flow runs",
                settings.flow_reference.registration_id,
            )
        return {handle: list(predicted.get(handle, [])) for handle in handles}
