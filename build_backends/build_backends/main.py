import fnmatch
import os
import platform
import shutil
import subprocess
from pathlib import Path

# Locale subdirectories we keep inside _internal/. Everything else under any
# `locale/` directory is pruned to save ~10–30 MB across polars / pyarrow / numpy.
KEEP_LOCALES = {"C", "en", "en_US", "en_US.UTF-8", "en_US.utf8"}


def merge_directories(directories: list[str], target_dir: str, cleanup_after_merge: bool = True):
    """
    Merge all files from two folders into a new target directory.
    After successful merge, removes the original folders.
    """
    Path(target_dir).mkdir(parents=True, exist_ok=True)
    for directory in directories:
        if os.path.exists(directory):
            shutil.copytree(directory, target_dir, dirs_exist_ok=True)
    print("Merged directories:", directories, "into", target_dir)
    if cleanup_after_merge:
        print("Cleaning up directories:", directories)
        for directory in directories:
            if os.path.exists(directory):
                shutil.rmtree(directory)


# The in-core notebook runner imports frame modules lazily, so collect them all.
NOTEBOOK_COLLECTED_PACKAGES = ["flowfile_frame"]

# shared.compute_protocol.PLUGIN_PACKAGES: the handshake reports each by its installed version, so its metadata ships.
HANDSHAKE_METADATA_PACKAGES = (
    "polars_grouper",
    "polars_simed",
    "polars_ds",
    "deltalake",
    "pl_fuzzy_frame_match",
    "polars_expr_transformer",
    "geopolars",
)

# Drivers from pip extras, as (module, distribution, extra): bundled with their extensions and data when installed.
OPTIONAL_DRIVERS = (("snowflake.connector", "snowflake-connector-python", "snowflake"),)

# polars._plr names the 32-bit runtime as its last fallback; the desktop runs the 64-bit one.
UNUSED_MODULES = ("_polars_runtime_32",)

# Only core calls a model, so the worker leaves these out.
LLM_PACKAGES = ("litellm", "tokenizers", "tiktoken", "tiktoken_ext")


def installed_optional_drivers() -> list[tuple[str, str]]:
    """Return ``(module, distribution)`` for each ``OPTIONAL_DRIVERS`` entry importable here.

    A driver that is absent is skipped with one printed line, so a build without the extra still succeeds; the
    sidecars then report that dialect as not installed.
    """
    found = []
    for module, distribution, extra in OPTIONAL_DRIVERS:
        try:
            __import__(module)
        except ImportError:
            print(f"Skipping optional driver {module}: not installed (poetry install --extras {extra})")
            continue
        print(f"Bundling optional driver {module}")
        found.append((module, distribution))
    return found


def create_spec_file(
    directory, script_name, output_name, hidden_imports, collected_packages=(), optional_drivers=(), with_llm=True
):
    """Create an optimized spec file for faster startup.

    ``collected_packages`` are expanded with ``collect_submodules`` at spec time and added to the hiddenimports.
    ``optional_drivers`` are ``(module, distribution)`` pairs collected whole: submodules, data files, compiled
    libraries and distribution metadata. ``with_llm=False`` leaves ``LLM_PACKAGES`` out.
    """
    excluded_modules = [*UNUSED_MODULES, *(() if with_llm else LLM_PACKAGES)]
    spec_content = f'''
import sys
import os
from PyInstaller.utils.hooks import collect_data_files, collect_dynamic_libs, collect_submodules, copy_metadata

# Add hook to fix connectorx metadata
def get_connectorx_metadata():
    print("Collecting connectorx metadata...")
    try:
        import site
        import connectorx

        # Find the site-packages directory
        site_packages = site.getsitepackages()[0]
        print(f"Site-packages directory: {{site_packages}}")

        # Try both common metadata formats with glob to catch any version
        import glob
        metadata_locations = []

        # Look for dist-info directories
        dist_info_pattern = os.path.join(site_packages, 'connectorx*.dist-info')
        for dist_info in glob.glob(dist_info_pattern):
            metadata_locations.append(dist_info)

        # Look for egg-info directories
        egg_info_pattern = os.path.join(site_packages, 'connectorx*.egg-info')
        for egg_info in glob.glob(egg_info_pattern):
            metadata_locations.append(egg_info)

        # Also try looking in the parent directory of the connectorx package
        connectorx_dir = os.path.dirname(connectorx.__file__)
        parent_dir = os.path.dirname(connectorx_dir)

        dist_info_pattern = os.path.join(parent_dir, 'connectorx*.dist-info')
        for dist_info in glob.glob(dist_info_pattern):
            metadata_locations.append(dist_info)

        egg_info_pattern = os.path.join(parent_dir, 'connectorx*.egg-info')
        for egg_info in glob.glob(egg_info_pattern):
            metadata_locations.append(egg_info)

        found_metadata = []
        for loc in metadata_locations:
            if os.path.exists(loc):
                dest_name = os.path.basename(loc)
                found_metadata.append((loc, dest_name))
                print(f"Found metadata at {{loc}}")

        if found_metadata:
            return found_metadata

        # If we can't find the metadata, create a fake one
        print("No connectorx metadata found, creating manual metadata...")
        import tempfile
        temp_dir = tempfile.mkdtemp()
        fake_meta_dir = os.path.join(temp_dir, 'connectorx-0.4.3.dist-info')
        os.makedirs(fake_meta_dir, exist_ok=True)

        # Create minimal METADATA file
        with open(os.path.join(fake_meta_dir, 'METADATA'), 'w') as f:
            f.write("""Metadata-Version: 2.1
Name: connectorx
Version: 0.4.3
Summary: ConnectorX: Fast and Reliable Data Loading
""")

        # Return the fake metadata directory
        print(f"Created fake metadata at {{fake_meta_dir}}")
        return [(fake_meta_dir, 'connectorx-0.4.3.dist-info')]
    except Exception as e:
        print(f"Error collecting connectorx metadata: {{e}}")
        return []

# Add runtime hook to handle connectorx metadata issues
def create_runtime_hook():
    return """
# Runtime hook to handle connectorx metadata issues
import sys
import importlib.metadata

# Store original version function
original_version = importlib.metadata.version

# Create patched version function
def patched_version(distribution_name):
    try:
        return original_version(distribution_name)
    except (importlib.metadata.PackageNotFoundError, StopIteration):
        # Handle specific packages
        if distribution_name == 'connectorx':
            return '0.4.3'  # Hardcode the version
        # Let other package errors propagate normally
        raise

# Apply the patch
importlib.metadata.version = patched_version
print("Applied connectorx metadata patch")
"""

# Collect Alembic migration files for runtime access
def get_alembic_datas():
    \"\"\"Collect Alembic migration files for PyInstaller bundling.\"\"\"
    import os as _os
    alembic_dir = _os.path.join("flowfile_core", "flowfile_core", "alembic")
    alembic_ini = _os.path.join("flowfile_core", "flowfile_core", "alembic.ini")
    datas = []
    if _os.path.isdir(alembic_dir):
        datas.append((alembic_dir, _os.path.join("flowfile_core", "alembic")))
    if _os.path.isfile(alembic_ini):
        datas.append((alembic_ini, "flowfile_core"))
    return datas

# Ship project_shim.py as a data file. The project-export feature reads this
# module's *source* at runtime to bundle it into exported projects; PyInstaller
# stores .py only as bytecode, so without this the source is absent and notebook
# project export fails. Dest mirrors the import path (flowfile_core/flowfile/...).
def get_code_generator_datas():
    \"\"\"Collect project_shim.py source for PyInstaller bundling.\"\"\"
    import os as _os
    shim = _os.path.join(
        "flowfile_core", "flowfile_core", "flowfile", "code_generator", "project_shim.py"
    )
    if _os.path.isfile(shim):
        return [(shim, _os.path.join("flowfile_core", "flowfile", "code_generator"))]
    return []

# Ship the bundled demo-catalog flow YAMLs. demo_seed.py reads them at runtime via
# Path(__file__).parent / "demo_flows"; PyInstaller stores .py as bytecode only, so
# without this the YAMLs are absent and seeding the demo catalog fails.
def get_demo_flows_datas():
    \"\"\"Collect demo-catalog flow YAMLs for PyInstaller bundling.\"\"\"
    import os as _os
    demo_dir = _os.path.join("flowfile_core", "flowfile_core", "catalog", "demo_flows")
    if _os.path.isdir(demo_dir):
        return [(demo_dir, _os.path.join("flowfile_core", "catalog", "demo_flows"))]
    return []

# Ship the bundled standard node-icon PNGs. publish.py resolves them at
# Path(__file__).parent / "standard_icons"; PyInstaller stores .py as bytecode
# only, so without this the community publish path ships no icon for standard picks.
def get_standard_icons_datas():
    \"\"\"Collect standard node-icon PNGs for PyInstaller bundling.\"\"\"
    import os as _os
    icons_dir = _os.path.join(
        "flowfile_core", "flowfile_core", "flowfile", "community_nodes", "standard_icons"
    )
    if _os.path.isdir(icons_dir):
        return [(icons_dir, _os.path.join("flowfile_core", "flowfile", "community_nodes", "standard_icons"))]
    return []

# Ship the kernel image manifest. kernel/flavours.py resolves it at
# Path(__file__).parent / "kernel_image_manifest.json"; PyInstaller stores .py as
# bytecode only, so without this the baseline is absent and every kernel
# dependency reports as unknown instead of missing.
def get_kernel_manifest_datas():
    \"\"\"Collect the kernel image dependency manifest for PyInstaller bundling.\"\"\"
    import os as _os
    manifest = _os.path.join(
        "flowfile_core", "flowfile_core", "kernel", "kernel_image_manifest.json"
    )
    if _os.path.isfile(manifest):
        return [(manifest, _os.path.join("flowfile_core", "kernel"))]
    return []

# Ship the WASM node-support manifest. flowfile/share/support.py resolves it at
# Path(__file__).parent / "wasm_node_support.json"; without it the share-link
# builder is fail-closed and every node travels as an unsupported placeholder.
def get_share_manifest_datas():
    \"\"\"Collect the WASM node support manifest for PyInstaller bundling.\"\"\"
    import os as _os
    manifest = _os.path.join(
        "flowfile_core", "flowfile_core", "flowfile", "share", "wasm_node_support.json"
    )
    if _os.path.isfile(manifest):
        return [(manifest, _os.path.join("flowfile_core", "flowfile", "share"))]
    return []

# Ship the AI system prompts. The AI modules read them at Path(__file__) / "prompts";
# without them the semantic features fail and the chat surfaces run with an empty prompt.
def get_ai_prompts_datas():
    \"\"\"Collect the AI prompt Markdown files for PyInstaller bundling.\"\"\"
    import os as _os
    prompts_dir = _os.path.join("flowfile_core", "flowfile_core", "ai", "prompts")
    if _os.path.isdir(prompts_dir):
        return [(prompts_dir, _os.path.join("flowfile_core", "ai", "prompts"))]
    return []

# Collect numpy and pyarrow data files
numpy_datas = collect_data_files('numpy')
pyarrow_datas = collect_data_files('pyarrow')
connectorx_datas = get_connectorx_metadata()
alembic_datas = get_alembic_datas()
code_generator_datas = get_code_generator_datas()
demo_flows_datas = get_demo_flows_datas()
standard_icons_datas = get_standard_icons_datas()
kernel_manifest_datas = get_kernel_manifest_datas()
share_manifest_datas = get_share_manifest_datas()
ai_prompts_datas = get_ai_prompts_datas()

# Polars plugins that have subpackages or compiled extensions. The plain
# `hiddenimports=['polars_ds']` directive only adds the top-level — it does
# NOT recurse into subpackages (polars_ds.exprs, polars_ds.eda, ...) and it
# does not necessarily bundle the .abi3.so binary. Use collect_submodules +
# collect_data_files + collect_dynamic_libs to grab everything.
_polars_plugins = [
    'polars_ds',
    'polars_expr_transformer',
    'polars_grouper',
    'polars_simed',
    'polars_distance',
    'flowfile_yxdb',
    'geopolars',
]
plugin_hiddenimports = []
plugin_datas = []
plugin_binaries = []
for _pkg in _polars_plugins:
    try:
        plugin_hiddenimports += collect_submodules(_pkg)
        plugin_datas += collect_data_files(_pkg)
        plugin_binaries += collect_dynamic_libs(_pkg)
    except Exception as _e:
        print(f"WARN: could not collect plugin {{_pkg}}: {{_e}}")

# No try: a bundle without one of these refuses every node that needs it.
handshake_metadata_datas = []
for _pkg in {list(HANDSHAKE_METADATA_PACKAGES)!r}:
    handshake_metadata_datas += copy_metadata(_pkg)

# polars' Rust side imports polars._utils.threading (and .cloud) at runtime —
# invisible to static analysis, so collect every polars submodule explicitly.
polars_hiddenimports = [m for m in collect_submodules("polars") if not m.startswith("polars.testing")]

# litellm ships JSON data files (model_prices_and_context_window_backup.json,
# policy_templates_backup.json, ...) read during `import litellm` via
# importlib.resources.files("litellm"). collect_data_files grabs them;
# collect_submodules covers litellm's dynamic provider imports; copy_metadata
# satisfies importlib.metadata.version("litellm") lookups.
with_llm = {with_llm!r}
litellm_hiddenimports = []
litellm_datas = []
if with_llm:
    try:
        litellm_hiddenimports += collect_submodules('litellm')
        # Only the web UI and API docs of litellm's own server. Its modules stay: failed calls import some of them.
        litellm_datas += collect_data_files('litellm', excludes=['proxy/**'])
        litellm_datas += copy_metadata('litellm')
    except Exception as _e:
        print(f"WARN: could not collect litellm: {{_e}}")

# tokenizers (Rust extension litellm imports at load) + tiktoken and its
# tiktoken_ext PEP 420 namespace plugins. Same pattern as the polars plugins
# above; the tiktoken_ext namespace plugins are also listed explicitly because
# static analysis misses PEP 420 packages.
ai_hiddenimports = []
ai_datas = []
ai_binaries = []
for _pkg in ('tokenizers', 'tiktoken', 'tiktoken_ext') if with_llm else ():
    try:
        ai_hiddenimports += collect_submodules(_pkg)
        ai_datas += collect_data_files(_pkg)
        ai_binaries += collect_dynamic_libs(_pkg)
    except Exception as _e:
        print(f"WARN: could not collect {{_pkg}}: {{_e}}")
for _pkg in ('tokenizers', 'tiktoken') if with_llm else ():
    try:
        ai_datas += copy_metadata(_pkg)
    except Exception as _e:
        print(f"WARN: could not copy metadata {{_pkg}}: {{_e}}")
if with_llm:
    ai_hiddenimports += ['tiktoken_ext', 'tiktoken_ext.openai_public']

# glosslayer ships the Ossie JSON schema as package data and is imported lazily by the catalog.
gloss_hiddenimports = []
gloss_datas = []
for _pkg in ('glosslayer', 'glosslayer_flowfile'):
    try:
        gloss_hiddenimports += collect_submodules(_pkg)
        gloss_datas += collect_data_files(_pkg)
    except Exception as _e:
        print(f"WARN: could not collect {{_pkg}}: {{_e}}")

collected_hiddenimports = []
for _pkg in {list(collected_packages)!r}:
    collected_hiddenimports += collect_submodules(_pkg)

# Optional drivers found installed by build_backends; each is imported lazily, so static analysis misses it.
driver_hiddenimports = []
driver_datas = []
driver_binaries = []
for _pkg, _dist in {list(optional_drivers)!r}:
    driver_hiddenimports += collect_submodules(_pkg)
    driver_datas += collect_data_files(_pkg)
    driver_binaries += collect_dynamic_libs(_pkg)
    driver_datas += copy_metadata(_dist)

# Create runtime hook file
with open('connectorx_hook.py', 'w', encoding='utf-8') as f:
    f.write(create_runtime_hook())

a = Analysis(
    [r'{os.path.join(directory, script_name)}'],
    binaries=plugin_binaries + ai_binaries + driver_binaries,
    datas=numpy_datas + pyarrow_datas + connectorx_datas + alembic_datas
    + code_generator_datas + demo_flows_datas + standard_icons_datas
    + kernel_manifest_datas + share_manifest_datas + ai_prompts_datas + plugin_datas + handshake_metadata_datas
    + litellm_datas + ai_datas + driver_datas + gloss_datas,
    hiddenimports={hidden_imports} + plugin_hiddenimports + polars_hiddenimports
    + litellm_hiddenimports + ai_hiddenimports + collected_hiddenimports + driver_hiddenimports
    + gloss_hiddenimports + [
        'numpy',
        'numpy.core._dtype_ctypes',
        'numpy.core._methods',
        'pyarrow',
        'pyarrow.lib',
        'fastexcel',
        'importlib.metadata',
    ],
    excludes={excluded_modules!r} + [
        # Standard library bloat we never use.
        'tkinter',
        'PIL',
        'pytest',
        'unittest',
        'pkg_resources',
        'pdb',
        'doctest',
        'turtle',
        'IPython',
        # ML stack — NOT a project dependency. Lives in some dev/conda envs
        # (e.g. via sentence-transformers) and gets pulled in by PyInstaller's
        # contrib hooks. ~530 MB of nothing we use. If a future feature
        # genuinely needs torch/sklearn, add it to pyproject.toml first and
        # remove the relevant line from here.
        'torch',
        'torchvision',
        'torchaudio',
        'torchao',
        'torchgen',
        'transformers',
        'sentence_transformers',
        'huggingface_hub',
        'datasets',
        'accelerate',
        # tokenizers + tiktoken are litellm runtime deps (litellm does
        # `from tokenizers import Tokenizer` at import) — collected below, not excluded.
        'sentencepiece',
        'tensorboard',
        'sklearn',
        'scikit-learn',
        'scipy',
        'tensorflow',
        # PyArrow optional subsystems we don't use (we use parquet/csv/ipc).
        'pyarrow.tests',
        'pyarrow.flight',
        'pyarrow.cuda',
        'pyarrow.gandiva',
        'pyarrow.orc',
        'pyarrow.parquet.encryption',
        # NumPy testing / build tooling.
        'numpy.testing',
        'numpy.f2py',
        'numpy.distutils',
        # Polars testing helpers — we never ship tests in production.
        'polars.testing',
        # Pandas is intentionally not a dependency — make sure it never sneaks in.
        'pandas',
        # matplotlib is installed in the dev env but no production code imports
        # it (only test files). PyInstaller's hooks pull it in as a transitive,
        # ~12 MB. If a future feature needs it, add to pyproject.toml first.
        'matplotlib',
    ],
    runtime_hooks=['connectorx_hook.py'],
    noarchive=False,
)

pyz = PYZ(a.pure, compress_level=9)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='{output_name}',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
    optimize=1,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.zipfiles,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name='{output_name}',
)
'''
    spec_path = f"{output_name}.spec"
    with open(spec_path, "w", encoding="utf-8") as f:
        f.write(spec_content)
    return spec_path


def build_backend(
    directory,
    script_name,
    output_name,
    hidden_imports=None,
    collected_packages=(),
    optional_drivers=(),
    with_llm=True,
):
    try:
        spec_path = create_spec_file(
            directory, script_name, output_name, hidden_imports, collected_packages, optional_drivers, with_llm
        )

        env = os.environ.copy()
        env["PYTHONOPTIMIZE"] = "1"

        command = [
            "pyinstaller",
            "--clean",
            "-y",
            "--dist",
            "./services_dist",
            "--workpath",
            "/tmp" if platform.system() != "Windows" else os.path.join(os.getenv("TEMP"), "pyinstaller"),
            spec_path,
        ]

        print(f"Building {output_name}...")
        subprocess.run(command, check=True, env=env)
        os.remove(spec_path)

        return True

    except subprocess.CalledProcessError as e:
        print(f"Error while building {script_name}: {e}")
        return False
    except Exception as e:
        print(f"Unexpected error: {e}")
        return False


def combine_packages():
    """Reorganize the services_dist directory to have shared dependencies.

    PyInstaller onedir emits services_dist/<name>/{<name>,_internal/}. We move
    each <name> executable up to services_dist/<name> and merge the two
    `_internal/` directories into one shared services_dist/_internal/ so that
    polars/pyarrow/numpy/etc. are only stored once.
    """
    dist_dir = "services_dist"
    shared_internal = os.path.join(dist_dir, "_internal")
    core_internal = os.path.join(dist_dir, "flowfile_core", "_internal")
    worker_internal = os.path.join(dist_dir, "flowfile_worker", "_internal")
    merge_directories([core_internal, worker_internal], shared_internal, False)

    for project in ["flowfile_worker", "flowfile_core"]:
        src_dir = os.path.join(dist_dir, project)
        if os.path.exists(src_dir) and os.path.isdir(src_dir):
            exe_name = project + ".exe" if platform.system() == "Windows" else project
            src_exe = os.path.join(src_dir, exe_name)
            temp_target_exe = os.path.join(dist_dir, "_" + exe_name)
            target_exe = os.path.join(dist_dir, exe_name)
            if os.path.exists(src_exe) and os.path.isfile(src_exe):
                shutil.move(src_exe, temp_target_exe)
            shutil.rmtree(src_dir)
            if os.path.exists(temp_target_exe):
                shutil.move(temp_target_exe, target_exe)


def require_64bit_polars_runtime() -> None:
    """Refuse to bundle a venv whose Polars does not load its 64-bit index runtime.

    The desktop app and the Docker images ship that runtime from the ``runtime64`` dependency group; a bundle on the
    32-bit one is refused by every 64-bit worker at the handshake.
    """
    import polars as pl

    if pl.get_index_type() != pl.UInt64:
        raise SystemExit(
            "Polars loads its 32-bit index runtime here; run `poetry install --with build,runtime64` before bundling"
        )


def main():
    require_64bit_polars_runtime()
    for dir_name in ["services_dist"]:
        if os.path.exists(dir_name):
            shutil.rmtree(dir_name)

    common_imports = [
        "fastexcel",
        # polars imports xlsx2csv lazily inside pl.read_excel(engine="xlsx2csv"), so the static
        # scan misses it; shared/excel_reader.py picks that engine for headerless reads starting
        # below row 1.
        "xlsx2csv",
        "polars",
        # polars._plr imports its runtime inside a function; the bundle ships the 64-bit one.
        "_polars_runtime_64",
        "numpy",
        "numpy.core._methods",
        "pyarrow",
        "multiprocessing",
        "uvicorn.protocols.http",
        "uvicorn.protocols.websockets",
        "passlib.handlers.bcrypt",
        "connectorx",
        # SQL Server driver for the mssql dialect's SQLAlchemy write/schema
        # legs; imported lazily (sqlalchemy dialect adapter / is_available
        # probe), so list it explicitly like the other DB drivers.
        "pymssql",
        # Postgres-wire driver for the denodo dialect (raw DB-API reads); lazy import.
        "psycopg2",
        "alembic",
        # certifi ships cacert.pem; ssl uses it via certifi.where(). The
        # data_downloader builds its SSL context against this so urllib calls
        # in the bundled Python can verify TLS.
        "certifi",
        # Polars plugins. Most are imported at module level elsewhere and get
        # picked up automatically — `polars_ds` is the exception, lazily
        # imported inside ML training functions in shared/ml/trainers.py, so
        # PyInstaller's static scan misses it. List all of them explicitly so
        # future moves to lazy-import don't silently break the bundle.
        # NOTE: polars_simed and polars_distance look unused from a quick grep,
        # but they're imported transitively by pl_fuzzy_frame_match (the fuzzy-
        # join engine — see flowfile_core/schemas/transform_schema.py:8).
        # Removing them breaks startup.
        "polars_ds",
        "polars_distance",
        "polars_grouper",
        "polars_simed",
        "polars_expr_transformer",
    ]

    optional_drivers = installed_optional_drivers()
    common_imports += [module for module, _distribution in optional_drivers]

    builds_successful = True

    if not build_backend(
        directory=os.path.join("flowfile_worker", "flowfile_worker"),
        script_name="main.py",
        output_name="flowfile_worker",
        hidden_imports=common_imports,
        optional_drivers=optional_drivers,
        with_llm=False,
    ):
        builds_successful = False

    if not build_backend(
        directory=os.path.join("flowfile_core", "flowfile_core"),
        script_name="main.py",
        output_name="flowfile_core",
        hidden_imports=common_imports,
        collected_packages=NOTEBOOK_COLLECTED_PACKAGES,
        optional_drivers=optional_drivers,
    ):
        builds_successful = False

    if builds_successful:
        print("Reorganizing services_dist directory...")
        combine_packages()
        prune_locales(Path("services_dist/_internal"))
        prune_unused_data(Path("services_dist/_internal"))
        print("Build complete! Final structure created in services_dist/")


def prune_locales(root: Path) -> None:
    """Remove non-English locale data inside _internal/.

    Polars, pyarrow and a few stdlib helpers ship locale dirs we never use.
    We keep C / en / en_US variants and delete the rest.
    """
    if not root.exists():
        return
    removed_files = 0
    removed_bytes = 0
    for dirpath, _dirnames, filenames in os.walk(root, topdown=False):
        dp = Path(dirpath)
        if dp.name != "locale":
            continue
        for child in dp.iterdir():
            if child.is_dir() and child.name in KEEP_LOCALES:
                continue
            if child.is_dir():
                for f in child.rglob("*"):
                    if f.is_file():
                        removed_bytes += f.stat().st_size
                        removed_files += 1
                shutil.rmtree(child, ignore_errors=True)
            elif child.is_file() and child.suffix == ".mo":
                removed_bytes += child.stat().st_size
                removed_files += 1
                child.unlink(missing_ok=True)
        # Also drop stray .mo files under non-locale dirs that match common
        # translation patterns.
        for f in filenames:
            if fnmatch.fnmatch(f, "*.mo") and not any(k in dirpath for k in KEEP_LOCALES):
                # Be conservative: only touch files literally under .../locale/<lang>/...
                full = dp / f
                if "locale" in full.parts:
                    parent_lang = full.parent.name
                    if parent_lang not in KEEP_LOCALES and parent_lang != "LC_MESSAGES":
                        removed_bytes += full.stat().st_size
                        removed_files += 1
                        full.unlink(missing_ok=True)
    print(f"  pruned {removed_files} locale files ({removed_bytes / (1024 * 1024):.1f} MB)")


def prune_unused_data(root: Path) -> None:
    """Delete data files bundled by transitive deps that we never use.

    googleapiclient ships 568 pre-cached API discovery JSONs (~91 MB) under
    discovery_cache/documents/. The library downloads fresh ones on demand
    when missing, so removing the cache keeps it functional. None of our
    code imports googleapiclient directly — it gets pulled in transitively
    by a google.* dep.
    """
    targets = [root / "googleapiclient" / "discovery_cache" / "documents"]
    removed_bytes = 0
    for target in targets:
        if not target.exists():
            continue
        for f in target.rglob("*"):
            if f.is_file():
                removed_bytes += f.stat().st_size
        shutil.rmtree(target, ignore_errors=True)
        print(f"  removed {target} ({removed_bytes / (1024 * 1024):.1f} MB)")


# if __name__ == "__main__":
#     main()
