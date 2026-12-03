#  flowfile/__main__.py

import codecs
import json
import logging
import os
import sys
from pathlib import Path


def run_flow(
    flow_path: str,
    param_overrides: list[str] | None = None,
    run_id: int | None = None,
    backend: str | None = None,
) -> int:
    """
    Load and execute a flow from a YAML/JSON file.

    Args:
        flow_path: Path to the flow file (.yaml, .yml, or .json)
        param_overrides: List of "key=value" strings overriding flow parameters.
        run_id: Optional pre-created run ID to report results back to
        backend: The compute backend (``local``, ``worker`` or ``worker:<name>``). Without it, a backend id saved
            as the flow's ``execution_location`` is used, else ``FLOWFILE_COMPUTE_BACKEND`` when it is set, else
            the worker embedded in this process, which runs each job in a child (``registry.headless_run``). The
            flow is closed when the run ends, so no result it minted stays held on the backend.

    Returns:
        Exit code (0 for success, 1 for failure)
    """
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    from flowfile_core.flowfile.execution import registry

    with registry.headless_run():
        return _run_flow(flow_path, param_overrides, run_id, backend)


def _run_flow(flow_path: str, param_overrides: list[str] | None, run_id: int | None, backend: str | None) -> int:
    """``run_flow``'s run, inside ``registry.headless_run``."""
    from flowfile_core.flowfile.execution import registry

    backend_id = backend or registry.environment_backend_id() or registry.LOCAL_BACKEND_ID
    registry.set_default_override(backend_id)

    from flowfile_core.flowfile.manage.io_flowfile import open_flow

    path = Path(flow_path)
    if not path.exists():
        print(f"Error: File not found: {flow_path}", file=sys.stderr)
        _complete_run_if_needed(run_id, success=False, nodes_completed=0)
        return 1

    if path.suffix.lower() not in (".yaml", ".yml", ".json"):
        print(f"Error: Unsupported file format: {path.suffix}", file=sys.stderr)
        print("Supported formats: .yaml, .yml, .json", file=sys.stderr)
        _complete_run_if_needed(run_id, success=False, nodes_completed=0)
        return 1

    print(f"Loading flow from: {flow_path}")

    try:
        from flowfile_core.auth.utils import get_local_user_id
        from shared.run_completion import get_run_user_id

        user_id = get_run_user_id(run_id) if run_id is not None else None
        if user_id is None:
            user_id = get_local_user_id()
        flow = open_flow(path, user_id=user_id)
    except Exception as e:
        print(f"Error loading flow: {e}", file=sys.stderr)
        _complete_run_if_needed(run_id, success=False, nodes_completed=0)
        return 1

    if param_overrides:
        override_dict: dict[str, str] = {}
        for raw in param_overrides:
            if "=" not in raw:
                print(f"Error: Invalid --param format '{raw}'. Expected key=value", file=sys.stderr)
                return 1
            key, _, value = raw.partition("=")
            override_dict[key.strip()] = value.strip()
        existing = {p.name: p for p in flow.flow_settings.parameters}
        from flowfile_core.schemas.schemas import FlowParameter

        for key, value in override_dict.items():
            if key in existing:
                existing[key].default_value = value
            else:
                flow.flow_settings.parameters.append(FlowParameter(name=key, default_value=value))
        if override_dict:
            print(f"Parameter overrides: {override_dict}")

    # Run on the embedded worker unless --backend, the flow's saved backend id or FLOWFILE_COMPUTE_BACKEND names one
    if backend is None and flow.execution_location not in ("local", "remote", "auto"):
        backend_id = flow.execution_location
        registry.set_default_override(backend_id)
    flow.execution_location = "local" if backend_id == registry.LOCAL_BACKEND_ID else "remote"

    # Remove explore_data nodes - they're UI-only and require a worker service
    explore_data_nodes = [n.node_id for n in flow.nodes if n.node_type == "explore_data"]
    for node_id in explore_data_nodes:
        flow.delete_node(node_id)
    if explore_data_nodes:
        print(f"Skipping {len(explore_data_nodes)} explore_data node(s) (UI-only)")

    flow_name = flow.flow_settings.name or f"Flow {flow.flow_id}"
    print(f"Running flow: {flow_name} (id={flow.flow_id})")
    print(f"Nodes: {len(flow.nodes)}")
    flow.print_tree()
    print("-" * 40)

    # Stamp registration id before running so writes record producer lineage (mirrors canvas).
    from flowfile_core.flowfile.catalog_helpers import resolve_source_registration_id

    resolve_source_registration_id(flow)

    try:
        from flowfile_core import telemetry

        telemetry.install_headless()
    except Exception:
        pass

    try:
        with registry.for_run_record(run_id):
            result = flow.run_graph()
    except Exception as e:
        print(f"Error running flow: {e}", file=sys.stderr)
        _complete_run_if_needed(run_id, success=False, nodes_completed=0)
        return 1
    finally:
        flow.close_flow()

    if result is None:
        print("Error: Flow execution returned no result", file=sys.stderr)
        _complete_run_if_needed(run_id, success=False, nodes_completed=0)
        return 1

    node_results = None
    try:
        node_results = json.dumps([nr.model_dump(mode="json") for nr in (result.node_step_result or [])])
    except Exception as e:
        print(f"Warning: node results serialization failed: {e}", file=sys.stderr)

    _complete_run_if_needed(
        run_id,
        success=result.success,
        nodes_completed=result.nodes_completed,
        number_of_nodes=result.number_of_nodes,
        node_results_json=node_results,
    )

    print("-" * 40)
    exit_code = 0
    if result.success:
        duration = ""
        if result.start_time and result.end_time:
            duration = f" in {(result.end_time - result.start_time).total_seconds():.2f}s"
        print(f"Flow completed successfully{duration}")
        print(f"Nodes completed: {result.nodes_completed}/{result.number_of_nodes}")
    else:
        print("Flow execution failed", file=sys.stderr)
        for node_result in result.node_step_result:
            if not node_result.success and node_result.error:
                node_name = node_result.node_name or f"Node {node_result.node_id}"
                print(f"  - {node_name}: {node_result.error}", file=sys.stderr)
        exit_code = 1

    # This process exits right after; a short budget, and whatever misses it is spooled for a later run.
    try:
        from flowfile_core import telemetry

        telemetry.flush(0.3)
    except Exception:
        pass

    return exit_code


def _complete_run_if_needed(
    run_id: int | None,
    success: bool,
    nodes_completed: int,
    number_of_nodes: int = 0,
    node_results_json: str | None = None,
) -> None:
    """Report results back to a pre-created run record if run_id is provided."""
    if run_id is None:
        return
    try:
        from shared.run_completion import complete_run

        complete_run(
            run_id=run_id,
            success=success,
            nodes_completed=nodes_completed,
            number_of_nodes=number_of_nodes,
            node_results_json=node_results_json,
        )
    except Exception as e:
        print(f"Warning: Failed to update run record {run_id}: {e}", file=sys.stderr)

    # Deliver from the finishing subprocess instead of waiting for the next scheduler tick.
    try:
        from shared.notifications.processor import process_pending_notifications

        process_pending_notifications()
    except Exception as e:
        print(f"Warning: Notification processing failed: {e}", file=sys.stderr)


CONVERT_USAGE = "Usage: flowfile convert yxdb <file-or-dir> [--out DIR] [--csv] [--overwrite]"


def _run_convert_command(component: str | None, target: str | None, out: str | None, csv: bool, overwrite: bool) -> int:
    """Convert Alteryx `.yxdb` data files the importer cannot read from an uploaded workflow."""
    if component != "yxdb":
        print(CONVERT_USAGE, file=sys.stderr)
        return 1
    if not target:
        print(CONVERT_USAGE, file=sys.stderr)
        return 1

    source = Path(target)
    if not source.exists():
        print(f"Error: File not found: {target}", file=sys.stderr)
        return 1

    from flowfile_core.flowfile.converters.alteryx.yxdb import ConversionStats, convert_tree, convert_yxdb

    out_dir = Path(out) if out else None
    suffix = ".csv" if csv else ".parquet"
    if source.is_dir():
        results = convert_tree(source, out_dir, csv=csv, overwrite=overwrite)
    else:
        destination = out_dir / source.with_suffix(suffix).name if out_dir else None
        try:
            results = [convert_yxdb(source, destination, csv=csv, overwrite=overwrite)]
        except Exception as exc:
            results = [ConversionStats(source=source, error=str(exc))]

    if not results:
        print(f"No .yxdb files found under {source}")
        return 0

    failed = 0
    skipped = 0
    for stats in results:
        if not stats.ok:
            failed += 1
            print(f"FAILED  {stats.source}: {stats.error}", file=sys.stderr)
        elif stats.skipped:
            skipped += 1
            print(f"skipped {stats.source} -> {stats.destination} already exists (use --overwrite)")
        else:
            print(
                f"{stats.source} -> {stats.destination}  {stats.rows} rows x {stats.columns} cols  {stats.seconds:.2f}s"
            )
        for warning in stats.warnings:
            print(f"        warning: {warning}")

    converted = len(results) - failed - skipped
    print(f"{converted} converted, {skipped} skipped, {failed} failed")
    return 1 if failed else 0


IMPORT_USAGE = "Usage: flowfile import alteryx <file-or-dir> [--inspect] [--format md|json] [--out DIR] [--overwrite]"


def _import_reports(source: Path) -> tuple[list, list[str]]:
    """Convert every workflow under *source*, returning the results and the files that would not parse."""
    from flowfile_core.flowfile.converters.alteryx import YxmdParseError, convert_yxmd

    files = sorted(source.rglob("*.yxmd")) if source.is_dir() else [source]
    results, failures = [], []
    for path in files:
        try:
            results.append((path, convert_yxmd(path.read_bytes(), source_name=path.name)))
        except YxmdParseError as exc:
            failures.append(f"{path}: {exc}")
        except Exception as exc:
            failures.append(f"{path}: {type(exc).__name__}: {exc}")
    return results, failures


def _import_destination(path: Path, source: Path, out_dir: Path | None) -> Path:
    """Where a converted workflow is written: beside the source, or mirrored under ``--out``."""
    if out_dir is None:
        return path.with_suffix(".yaml")
    if source.is_dir():
        return out_dir / path.relative_to(source).with_suffix(".yaml")
    return out_dir / path.with_suffix(".yaml").name


def _run_import_command(
    component: str | None,
    target: str | None,
    inspect: bool,
    fmt: str,
    out: str | None,
    overwrite: bool = False,
) -> int:
    """Convert Alteryx workflows to Flowfile flows, or just report what the conversion would do."""
    if component != "alteryx" or not target:
        print(IMPORT_USAGE, file=sys.stderr)
        return 1

    source = Path(target)
    if not source.exists():
        print(f"Error: File not found: {target}", file=sys.stderr)
        return 1

    from flowfile_core.flowfile.converters.alteryx import build_report, dump_flow_yaml

    results, failures = _import_reports(source)
    for failure in failures:
        print(f"FAILED  {failure}", file=sys.stderr)
    if not results:
        if not failures:
            print(f"No .yxmd workflows found under {source}", file=sys.stderr)
        return 1

    if inspect:
        # One pooled report over a directory, so the table describes the whole corpus.
        if source.is_dir():
            rows = [row for _, result in results for row in result.report.rows]
            report = build_report(source.resolve().name, rows)
        else:
            report = results[0][1].report
        rendered = (
            report.to_markdown()
            if fmt == "md"
            else json.dumps(report.model_dump(mode="json"), indent=2, ensure_ascii=False) + "\n"
        )
        if out:
            Path(out).write_text(rendered, encoding="utf-8")
            print(f"{len(results)} workflow(s) inspected -> {out}")
        else:
            print(rendered, end="")
        return 1 if failures else 0

    out_dir = Path(out) if out else None
    skipped = 0
    for path, result in results:
        destination = _import_destination(path, source, out_dir)
        if destination.exists() and not overwrite:
            skipped += 1
            print(f"skipped {path} -> {destination} already exists (use --overwrite)")
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("w", encoding="utf-8") as handle:
            dump_flow_yaml(result.flow_data, handle)
        coverage = result.report.coverage
        print(f"{path} -> {destination}  {coverage.mapped}/{coverage.tools} tools mapped")
    return 1 if failures or skipped else 0


def _run_project_command(action: str | None, arg: str | None) -> None:
    """Headless project init/open/save/plan/apply — the proof that build-from-scratch works without the UI."""
    from fastapi import HTTPException

    from flowfile_core.auth.utils import get_local_user_id
    from flowfile_core.fileExplorer.funcs import validate_path_under_cwd
    from flowfile_core.project import project_sync
    from flowfile_core.project.models import NoActiveProjectError

    def _or_exit(call, *args):
        """Run ``call``; on an expected project error print one line to stderr and exit 1."""
        try:
            return call(*args)
        except HTTPException as e:
            print(e.detail["message"] if isinstance(e.detail, dict) else e.detail, file=sys.stderr)
        except (ValueError, NoActiveProjectError) as e:
            print(str(e), file=sys.stderr)
        sys.exit(1)

    def _exit_if_incomplete(result) -> None:
        if result.incomplete:
            print("The database was updated, but these steps did not finish:", file=sys.stderr)
            for line in result.incomplete:
                print(f"  {line}", file=sys.stderr)
            print("Run `flowfile project apply` to finish them.", file=sys.stderr)
            sys.exit(1)

    def _validated_folder(usage: str) -> str:
        if not arg:
            print(usage, file=sys.stderr)
            sys.exit(1)
        try:
            return validate_path_under_cwd(arg)
        except HTTPException as e:
            print(f"Invalid project path: {e.detail}", file=sys.stderr)
            sys.exit(1)

    owner_id = get_local_user_id()
    if action == "init":
        folder = _validated_folder("Usage: flowfile project init <folder>")
        project = project_sync.init_project(folder, Path(folder).name, owner_id)
        print(f"Initialized project '{project.name}' at {project.root}")
        from flowfile_core.project.manifest import GIT_CONFIG_COMMANDS

        print("To merge and diff its flows step by step, run these once in each clone:")
        for command in GIT_CONFIG_COMMANDS:
            print(f"  {command}")
    elif action == "open":
        folder = _validated_folder("Usage: flowfile project open <folder>")
        project, result = _or_exit(project_sync.open_project, folder, owner_id)
        print(f"Opened project '{project.name}' at {project.root}")
        print(
            f"Imported: flows={result.imported_flows}, "
            f"connections={result.imported_connections}, schedules={result.imported_schedules}"
        )
        missing = len(result.placeholder_secrets)
        if missing:
            print(f"{missing} value(s) need to be set (FLOWFILE_SECRET_<NAME> or update them in the app).")
        _exit_if_incomplete(result)
    elif action == "save":
        if not arg:
            print('Usage: flowfile project save "<message>"', file=sys.stderr)
            sys.exit(1)
        sha = _or_exit(project_sync.save_version, owner_id, arg)
        print(f"Saved version {sha[:8] if sha else '(no changes)'}")
    elif action == "plan":
        if not arg:
            print("Usage: flowfile project plan <sha|.>", file=sys.stderr)
            sys.exit(1)
        for c in _or_exit(project_sync.plan, owner_id, None if arg == "." else arg):
            line = f'{c["change"]} {c["kind"]} "{c["label"]}"'
            print(f"{line}: {c['consequence']}" if c["consequence"] else line)
    elif action == "apply":
        result = _or_exit(project_sync.reload_from_disk, owner_id)
        print(f"Imported: {', '.join(f'{k}={n}' for k, n in result.by_kind.items()) or 'nothing'}")
        _exit_if_incomplete(result)
    elif action == "branch":
        if arg:
            _or_exit(project_sync.create_branch, owner_id, arg, True)
            print(f"On new branch {arg}")
        else:
            for row in _or_exit(project_sync.branch_state, owner_id)["branches"]:
                print(f"{'*' if row['current'] else ' '} {row['name']} {row['sha'][:8]}")
    elif action == "switch":
        if not arg:
            print("Usage: flowfile project switch <branch>", file=sys.stderr)
            sys.exit(1)
        result = _or_exit(project_sync.switch_branch, owner_id, arg)
        print(f"On branch {arg}; imported: {', '.join(f'{k}={n}' for k, n in result.by_kind.items()) or 'nothing'}")
        _exit_if_incomplete(result)
    elif action == "remote":
        if not arg:
            print("Usage: flowfile project remote <url>  (token from FLOWFILE_PROJECT_TOKEN)", file=sys.stderr)
            sys.exit(1)
        token = os.environ.get("FLOWFILE_PROJECT_TOKEN")
        state = _or_exit(project_sync.set_remote, owner_id, arg, token)
        print(f"Remote {state['remote']}{' with a token' if state['has_token'] else ''}")
    elif action == "push":
        answer = _or_exit(project_sync.push, owner_id)
        print(f"Pushed {answer['branch']} at {(answer['sha'] or '')[:8]}")
        if answer["unsaved"]:
            print("Changes not saved as a version were not pushed.", file=sys.stderr)
    elif action == "pull":
        answer = _or_exit(project_sync.pull, owner_id)
        print(f"Pull: {answer.state.replace('_', ' ')}")
        for row in answer.conflicts:
            print(f"  {row['path']}: {row['label']}: {row['message']}", file=sys.stderr)
        if answer.conflicts:
            print("Settle them in the app's project view, then the merge is applied.", file=sys.stderr)
            sys.exit(1)
    else:
        print(
            "Usage: flowfile project {init|open|save|plan|apply|branch|switch|remote|push|pull} <argument>",
            file=sys.stderr,
        )
        sys.exit(1)


def _use_utf8_stdio() -> None:
    """Switch stdout and stderr to UTF-8 when they are not already.

    Windows encodes a redirected stream (a pipe, a file, ``DEVNULL``, a scheduled run's log) in the ANSI code page,
    which cannot encode the glyphs ``FlowGraph.print_tree`` draws or a non-Latin flow or node name, so printing
    them would end ``flowfile run flow`` with a ``UnicodeEncodeError``.
    """
    for stream in (sys.stdout, sys.stderr):
        encoding = getattr(stream, "encoding", None)
        if hasattr(stream, "reconfigure") and encoding and codecs.lookup(encoding).name != "utf-8":
            stream.reconfigure(encoding="utf-8", errors=stream.errors)


def _run_samples_command(action: str, dataset: str | None, scale: float | None, backend: str | None) -> int:
    """``flowfile samples list|load|remove``: the catalog's sample datasets, generated on the embedded worker.

    Like ``flowfile run flow`` it runs headless on the worker embedded in this process (``--backend`` or
    ``FLOWFILE_COMPUTE_BACKEND`` name another), so no running Flowfile is needed.
    """
    from flowfile_core.catalog.samples import DATASETS, TPCH, TPCH_SCALES, installer, tpch
    from flowfile_core.flowfile.execution import registry

    if action == "list":
        found = installer.installed()
        for key, dataset_info in DATASETS.items():
            print(f"{key:8s} {dataset_info.title} - {dataset_info.tagline}")
            for item in (i for i in found if i.dataset == key):
                where = f"{item.catalog}.{item.schema}"
                print(f"         loaded: {where} ({item.tables} tables, {item.rows:,} rows)")
        print(f"\nTPC-H scale factors offered in the app: {', '.join(tpch.scale_label(s) for s in TPCH_SCALES)}")
        return 0
    if action not in ("load", "remove") or dataset not in DATASETS:
        print("Usage: flowfile samples load|remove retail|tpch [--scale <factor>]", file=sys.stderr)
        return 1
    if dataset == TPCH and scale is None:
        print("Choose a scale factor for TPC-H, for example --scale 1", file=sys.stderr)
        return 1

    from flowfile_core.auth.utils import get_local_user_id

    with registry.headless_run():
        registry.set_default_override(backend or registry.environment_backend_id() or registry.LOCAL_BACKEND_ID)
        user_id = get_local_user_id()
        try:
            if action == "remove":
                removed = installer.remove(dataset, scale, user_id)
                print(f"Removed {removed['tables']} tables, {removed['flows']} flows, {removed['schedules']} schedules")
                return 0

            shown: dict[str, str | None] = {"table": None}

            def report(job: installer.Job) -> None:
                if job.table and job.table != shown["table"]:
                    shown["table"] = job.table
                    print(f"  writing {job.table} ({job.tables_done + 1}/{job.tables_total})", flush=True)

            job = installer.install(dataset, scale, user_id, on_progress=report)
        except installer.SampleError as exc:
            print(f"Error: {exc}", file=sys.stderr)
            return 1
    if job.status != "done":
        print(f"Error: loading stopped ({job.status}): {job.error}", file=sys.stderr)
        return 1
    seconds = (job.finished_at or job.started_at) - job.started_at
    print(f"Loaded {job.tables_done} tables, {job.rows_written:,} rows into Samples.{job.schema} in {seconds:.1f}s")
    return 0


def main():
    """
    Display information about FlowFile when run directly as a module.
    """
    import argparse

    _use_utf8_stdio()
    parser = argparse.ArgumentParser(description="FlowFile: A visual ETL tool with a Polars-like API")
    parser.add_argument(
        "command",
        nargs="?",
        choices=["run", "samples", "seed-demo", "remove-demo", "project", "convert", "import"],
        help="Command to execute",
    )
    parser.add_argument(
        "component",
        nargs="?",
        choices=[
            *("ui", "core", "worker", "flow", "init", "open", "save", "plan", "apply"),
            *("branch", "switch", "remote", "push", "pull", "yxdb", "alteryx"),
            *("list", "load", "remove"),
        ],
        help="Component to run, project sub-command (init/open/save/plan/apply/branch/switch/remote/push/pull), "
        "convert format (yxdb), import format (alteryx) or samples sub-command (list/load/remove)",
    )
    parser.add_argument(
        "file_path", nargs="?", help="Flow file path, project folder, version message, or file/dir to convert"
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host to bind the server to; for run ui, a host other machines reach needs FLOWFILE_MODE=docker, "
        "where everyone signs in",
    )
    parser.add_argument("--port", type=int, default=63578, help="Port to bind the server to")
    parser.add_argument("--no-browser", action="store_true", help="Don't open a browser window")
    parser.add_argument(
        "--param",
        action="append",
        metavar="KEY=VALUE",
        dest="params",
        help="Override a flow parameter (can be used multiple times): --param input_dir=/data --param threshold=100",
    )
    parser.add_argument("--run-id", type=int, default=None, help="Pre-created run ID for scheduled runs")
    parser.add_argument(
        "--backend",
        metavar="ID",
        default=None,
        help=(
            "Compute backend a flow run uses: local, worker or worker:<name>. Without it, the backend id saved in "
            "the flow, else FLOWFILE_COMPUTE_BACKEND, else local"
        ),
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Output directory for convert and import, or the file an --inspect report goes to "
        "(default: beside the source)",
    )
    parser.add_argument("--inspect", action="store_true", help="Report what an import would do without writing a flow")
    parser.add_argument("--format", default="md", choices=["md", "json"], help="Format of the --inspect report")
    parser.add_argument("--csv", action="store_true", help="Convert to CSV instead of Parquet")
    parser.add_argument("--overwrite", action="store_true", help="Replace existing converted files or flows")
    parser.add_argument(
        "--scale",
        type=float,
        default=None,
        help="TPC-H scale factor for samples load/remove (0.001 to 1000; 1 is about 6 million line items)",
    )
    # A server's extension reads its own flags from this command line; listed here so run ui and run core take them.
    from shared import server_extension

    server_extension.call("add_arguments", parser)

    args = parser.parse_args()

    if args.command == "run" and args.component:
        if args.component == "ui":
            try:
                from flowfile.web import start_server as start_web_ui

                start_web_ui(host=args.host, port=args.port, open_browser=not args.no_browser)
            except KeyboardInterrupt:
                print("\nFlowFile service stopped.")
        elif args.component == "core":
            # Only for direct core service usage
            from flowfile_core.main import run as run_core

            run_core(host=args.host, port=args.port)
        elif args.component == "worker":
            # Only for direct worker service usage
            from flowfile_worker.main import run as run_worker

            run_worker(host=args.host, port=args.port)
        elif args.component == "flow":
            if not args.file_path:
                print("Error: 'flow' component requires a file path", file=sys.stderr)
                print("Usage: flowfile run flow <path-to-flow-file>", file=sys.stderr)
                sys.exit(1)
            sys.exit(run_flow(args.file_path, param_overrides=args.params, run_id=args.run_id, backend=args.backend))
    elif args.command == "convert":
        sys.exit(
            _run_convert_command(args.component, args.file_path, out=args.out, csv=args.csv, overwrite=args.overwrite)
        )
    elif args.command == "import":
        sys.exit(
            _run_import_command(
                args.component, args.file_path, args.inspect, args.format, args.out, overwrite=args.overwrite
            )
        )
    elif args.command == "project":
        _run_project_command(args.component, args.file_path)
    elif args.command == "samples":
        sys.exit(_run_samples_command(args.component or "list", args.file_path, args.scale, args.backend))
    elif args.command in ("seed-demo", "remove-demo"):
        sys.exit(
            _run_samples_command("load" if args.command == "seed-demo" else "remove", "retail", None, args.backend)
        )
    else:
        from shared._version import get_version

        print(f"FlowFile v{get_version()}")
        print("A framework combining visual ETL with a Polars-like API")
        print("\nUsage:")
        print("  # Start the FlowFile web UI with integrated services")
        print("  flowfile run ui")
        print("")
        print("  # Run a flow from a file")
        print("  flowfile run flow my_pipeline.yaml")
        print("")
        print("  # Convert Alteryx .yxdb data files to Parquet (needs: pip install 'flowfile[yxdb]')")
        print("  flowfile convert yxdb my_data.yxdb")
        print("  flowfile convert yxdb ./alteryx_data --out ./parquet_data")
        print("")
        print("  # Import Alteryx workflows, or report what the conversion would do")
        print("  flowfile import alteryx my_workflow.yxmd")
        print("  flowfile import alteryx ./workflows --inspect --format md --out coverage.md")
        print("  # Alteryx is a trademark of Alteryx, Inc.; Flowfile is not affiliated with or endorsed by Alteryx.")
        print("")
        print("  # Load sample data into the catalog: a retail starter set, or TPC-H at any scale factor")
        print("  flowfile samples list")
        print("  flowfile samples load retail")
        print("  flowfile samples load tpch --scale 1")
        print("  flowfile samples remove tpch --scale 1")
        print("")
        print("  # Advanced: Run individual components")
        print("  flowfile run core  # Start only the core service")
        print("  flowfile run worker  # Start only the worker service")
        print("")
        print("  # Options")
        print("  flowfile run ui --port 8080  # Custom port")
        print("  FLOWFILE_MODE=docker flowfile run ui --host 0.0.0.0  # Serve other machines; everyone signs in")
        print("  flowfile run ui --no-browser  # Don't open browser")
        print("")
        print("  # Python API usage examples")
        print("  import flowfile as ff")
        print("  df = ff.read_csv('data.csv')")
        print("  result = df.filter(ff.col('value') > 10)")
        print("  ff.open_graph_in_editor(result)")


if __name__ == "__main__":
    main()
