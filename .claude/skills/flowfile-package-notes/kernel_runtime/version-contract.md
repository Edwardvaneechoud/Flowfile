# Version contract

From `kernel_runtime/CLAUDE.md`.

**Version contract:** three independent version streams — the image version (this package's `pyproject.toml`), the app version (root `pyproject.toml`), and the runtime API `__version__` (`kernel_runtime/__init__.py`, surfaced by `/health`); don't assume any of them match.
The app pins **one exact kernel tag per flavour** in `flowfile_core/flowfile_core/kernel/images.py` (base/ml/lite at the kernel version; the notebook image at the **app** version, since it bakes that release's `flowfile`) — there is **no** compatibility range and **no** runtime version check (`kernel_version` is display-only). polars/pyarrow pins are aligned with core (compare both `pyproject.toml`s when bumping); core does not read this package at runtime — `tools/generate_kernel_manifest.py` derives `flowfile_core/flowfile_core/kernel/kernel_image_manifest.json` from `pyproject.toml` + `poetry.lock` + the `Dockerfile` at build time, and `make check_kernel_manifest` fails CI if it drifts (`make bump-version-kernel` regenerates it for you).
**Any change to an image input** (`pyproject.toml`, `poetry.lock`, `Dockerfile`, `entrypoint.sh`, `kernel_runtime/`) **needs a kernel version bump**: published tags are immutable and `docker-publish.yml` skips an existing one, and `tools/check_kernel_release_needed.py` fails CI when the version is already on Docker Hub.
Full write-up: `docs/for-developers/kernel-architecture.md` → "Versioning & compatibility".
