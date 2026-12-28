"""A kernel runs on the packages its definition names, whichever way that definition changed.

A real ``KernelManager`` and the real project import on a fake Docker that keeps images, their labels and what is
installed in them, so a test asks what the container a start made can import. The fake has the two rules of Docker
the bake leans on: a ``RUN`` whose layer an image still holds is not run again, and an image another one was built
on is not removed.
"""

from __future__ import annotations

import itertools
import json
import threading
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import docker.errors
import httpx
import pytest
import yaml

import flowfile_core.kernel as kernel_pkg
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import Kernel
from flowfile_core.kernel import manager as kernel_manager
from flowfile_core.kernel import names
from flowfile_core.kernel.images import _flavour_images
from flowfile_core.kernel.manager import KernelManager, _spec_to_name
from flowfile_core.kernel.models import ExecuteRequest, ImageFlavour, KernelConfig, KernelState
from flowfile_core.project import project_sync

pytestmark = pytest.mark.asyncio

OWNER = 1
BASE = _flavour_images()[ImageFlavour.BASE]
ML = _flavour_images()[ImageFlavour.ML]


def _api_error(status: int, text: str) -> docker.errors.APIError:
    response = MagicMock(status_code=status)
    return docker.errors.APIError(text, response=response, explanation=text)


class FakeImage:
    def __init__(self, images, image_id, labels=None, installed=(), parent=None, layer=None):
        self._images = images
        self.id, self.labels, self.installed = image_id, dict(labels or {}), tuple(installed)
        self.parent, self.layer, self.tags = parent, layer, []
        self.attrs = {"Created": "2020-01-01T00:00:00Z"}

    def reload(self):
        if self.id not in self._images.by_id:
            raise docker.errors.ImageNotFound(self.id)


class FakeImages:
    def __init__(self):
        self.by_id: dict[str, FakeImage] = {}
        self.pip_runs: list[list[str]] = []
        self.pip_fails_on: str | None = None
        self.on_build = lambda: None
        self._ids = itertools.count()

    def add(self, tag: str, **kwargs) -> FakeImage:
        image = FakeImage(self, f"sha256:{next(self._ids)}", **kwargs)
        self.by_id[image.id] = image
        self._tag(image, tag)
        return image

    def _tag(self, image: FakeImage, tag: str) -> None:
        for other in self.by_id.values():
            if tag in other.tags:
                other.tags.remove(tag)
        image.tags.append(tag)

    def get(self, ref: str) -> FakeImage:
        for image in self.by_id.values():
            if ref == image.id or ref in image.tags:
                return image
        raise docker.errors.ImageNotFound(ref)

    def list(self, name=None, filters=None):
        return []

    def pull(self, repo, tag):
        return self.add(f"{repo}:{tag}")

    def build(self, path, tag, **_):
        self.on_build()
        lines = (Path(path) / "Dockerfile").read_text().splitlines()
        base = self.get(lines[0].removeprefix("FROM "))
        run = next(i for i, line in enumerate(lines) if line.startswith("RUN "))
        labels = dict(line.removeprefix("LABEL ").split("=", 1) for line in lines if line.startswith("LABEL "))
        labels = {key: value.strip('"') for key, value in labels.items()}
        packages = json.loads(lines[run].removeprefix("RUN "))[5:]
        layer = (base.id, *lines[1 : run + 1])
        holder = next((image for image in self.by_id.values() if image.layer == layer), None)
        if holder is None:
            self.pip_runs.append(packages)
            if self.pip_fails_on in packages:
                error = f"No matching distribution found for {self.pip_fails_on}"
                raise docker.errors.BuildError(error, iter([{"stream": f"ERROR: {error}\n"}]))
        installed = {_spec_to_name(package) for package in packages}
        return self.add(tag, labels=labels, installed=installed, parent=holder and holder.id, layer=layer), iter(())

    def remove(self, ref: str, force: bool = False):
        image = self.get(ref)
        if ref in image.tags:
            image.tags.remove(ref)
            if image.tags:
                return
        if any(other.parent == image.id for other in self.by_id.values()):
            raise _api_error(409, "image has dependent child images")
        del self.by_id[image.id]

    def baked(self) -> list[FakeImage]:
        """Every image a bake left on the machine, tagged or not."""
        return [image for image in self.by_id.values() if image.layer]


class FakeContainer:
    def __init__(self, containers, image, name, labels, command=None):
        self._containers, self._command = containers, command
        self.id = self.short_id = uuid4().hex
        self.name, self.status = name, "running"
        self.labels = {**image.labels, **(labels or {})}
        self.can_import = set(image.installed)
        self.attrs = {
            "Image": image.id,
            "Created": "2020-01-01T00:00:00Z",
            "Config": {"Env": []},
            "NetworkSettings": {"Ports": {"9999/tcp": [{"HostPort": "19555"}]}},
        }

    def start(self):
        self.status = "running"

    def reload(self):
        pass

    def wait(self, timeout=None):
        return {"StatusCode": 0}

    def logs(self, **_):
        return json.dumps([{"name": name, "version": "1.0"} for name in sorted(self.can_import)]).encode()

    def stop(self, timeout=None):
        self.status = "exited"

    def remove(self, force=False):
        self._containers.all.pop(self.name, None)


class FakeContainers:
    def __init__(self, images: FakeImages):
        self._images, self.all = images, {}

    def run(self, image, name, labels=None, **_):
        if name in self.all:
            raise _api_error(409, "name in use")
        return self.create(image, name, labels=labels)

    def create(self, image, name, labels=None, command=None, **_):
        self.all[name] = FakeContainer(self, self._images.get(image), name, labels, command)
        return self.all[name]

    def get(self, ref):
        for container in self.all.values():
            if ref in (container.id, container.name):
                return container
        raise docker.errors.NotFound(ref)

    def list(self, all=False, filters=None):
        prefix = (filters or {}).get("name")
        return [c for c in self.all.values() if prefix and c.name.startswith(prefix)]


class FakeDocker:
    def __init__(self):
        self.images = FakeImages()
        self.containers = FakeContainers(self.images)
        self.images.add(BASE)
        self.images.add(ML)


@pytest.fixture
def fake_docker(monkeypatch) -> FakeDocker:
    fake = FakeDocker()
    monkeypatch.setattr(kernel_manager, "_probe_docker", lambda: None)
    monkeypatch.setattr(kernel_manager.docker, "from_env", lambda: fake)
    monkeypatch.setattr(KernelManager, "_detect_docker_network", lambda self: None)
    monkeypatch.setattr(KernelManager, "_wait_for_healthy_sync", lambda self, kernel_id, timeout=0: None)
    return fake


def _delete_kernel_rows() -> None:
    with get_db_context() as db:
        db.query(Kernel).filter_by(user_id=OWNER).delete()
        db.commit()


@pytest.fixture
def boot(fake_docker, monkeypatch, tmp_path):
    """Construct the process's kernel manager, as a core that starts does."""

    def _boot() -> KernelManager:
        manager = KernelManager(shared_volume_path=str(tmp_path / "shared"))
        monkeypatch.setattr(kernel_pkg, "_manager", manager)
        return manager

    project_sync.close_project(OWNER)
    _delete_kernel_rows()
    yield _boot
    project_sync.close_project(OWNER)
    _delete_kernel_rows()


@pytest.fixture
def manager(boot) -> KernelManager:
    return boot()


async def _create(manager: KernelManager, packages: list[str], **config) -> str:
    kernel_id = f"k-{uuid4().hex[:8]}"
    await manager.create_kernel(KernelConfig(id=kernel_id, name="etl", packages=packages, **config), OWNER)
    return kernel_id


@pytest.fixture
def project(tmp_path):
    """A project folder of the owner's, whose ``kernels.yaml`` a pull changes."""
    root = tmp_path / "project"

    def _pull(kernel_id: str, **changes) -> None:
        if not root.exists():
            project_sync.init_project(str(root), "Kernels", OWNER)
        path = root / "kernels.yaml"
        data = yaml.safe_load(path.read_text())
        next(entry for entry in data["kernels"] if entry["id"] == kernel_id).update(changes)
        path.write_text(yaml.safe_dump(data))
        project_sync.reload_from_disk(OWNER, force=True)

    return _pull


def _imports(fake_docker: FakeDocker, kernel_id: str) -> set[str]:
    """What a script on the kernel can import of what was baked in."""
    return fake_docker.containers.get(names.container_name(kernel_id)).can_import


async def test_a_pull_that_changes_the_packages_of_a_kernel_changes_what_its_scripts_can_import(
    manager, fake_docker, project
):
    kernel_id = await _create(manager, ["humanize"])

    project(kernel_id, packages=["cowsay"])
    kernel = await manager.start_kernel(kernel_id)

    assert kernel.packages == ["cowsay"], "the page shows the pulled packages"
    assert _imports(fake_docker, kernel_id) == {"cowsay"}


def _bakes(fake_docker: FakeDocker) -> int:
    return len(fake_docker.images.pip_runs)


async def _restart(manager: KernelManager, kernel_id: str):
    await manager.stop_kernel(kernel_id)
    return await manager.start_kernel(kernel_id)


async def test_a_pull_shows_no_versions_of_the_packages_before_it_and_the_start_records_the_new_ones(
    manager, fake_docker, project
):
    kernel_id = await _create(manager, ["humanize"])

    project(kernel_id, packages=["cowsay"])
    assert manager.get_kernel_sync(kernel_id).resolved_packages == []

    await manager.start_kernel(kernel_id)
    assert [p.name for p in manager.get_kernel_sync(kernel_id).resolved_packages] == ["cowsay"]
    with get_db_context() as db:
        assert "cowsay" in db.query(Kernel).filter_by(id=kernel_id).one().resolved_packages


@pytest.mark.parametrize("packages", [["humanize", "cowsay"], ["Cowsay", "HUMANIZE"], ["humanize", "cowsay", "cowsay"]])
async def test_nothing_is_baked_again_for_packages_in_another_order_or_spelling(
    manager, fake_docker, project, packages
):
    kernel_id = await _create(manager, ["cowsay", "humanize"])

    project(kernel_id, packages=packages)
    kernel = await manager.start_kernel(kernel_id)
    await _restart(manager, kernel_id)

    assert _bakes(fake_docker) == 1
    assert [p.name for p in kernel.resolved_packages] == ["cowsay", "humanize"], "the versions still hold"


async def test_a_start_takes_the_definition_another_process_stored(manager, fake_docker):
    """A pull handled by another core process changes the row and tells this one nothing."""
    kernel_id = await _create(manager, ["humanize"])
    with get_db_context() as db:
        db.query(Kernel).filter_by(id=kernel_id).one().packages = '["cowsay"]'
        db.commit()

    kernel = await manager.start_kernel(kernel_id)

    assert kernel.packages == ["cowsay"]
    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_a_kernel_that_ran_out_of_memory_no_longer_says_that_it_keeps_its_packages(manager, project, monkeypatch):
    kernel_id = await _create(manager, ["humanize"])
    await manager.start_kernel(kernel_id)
    project(kernel_id, packages=["cowsay"], memory_gb=8.0)
    kernel = manager.get_kernel_sync(kernel_id)
    assert kernel.restart_needed and kernel.packages == ["humanize"]
    ran_with = kernel.memory_gb

    monkeypatch.setattr(manager, "_check_oom_killed", lambda _id: True)
    monkeypatch.setattr(httpx.Client, "post", MagicMock(side_effect=httpx.ReadError("gone")))
    said = manager.execute_sync(kernel_id, ExecuteRequest(node_id=1, code="1"))

    assert f"exceeded its {ran_with} GB" in said.error, "the limit it ran with"
    assert (kernel.state, kernel.restart_needed, kernel.packages) == (KernelState.ERROR, False, ["cowsay"])


async def test_a_package_removed_is_gone_and_with_all_of_them_removed_the_kernel_runs_on_its_base(
    manager, fake_docker, project
):
    kernel_id = await _create(manager, ["cowsay", "humanize"])

    project(kernel_id, packages=["cowsay"])
    await manager.start_kernel(kernel_id)
    assert _imports(fake_docker, kernel_id) == {"cowsay"}
    assert len(fake_docker.images.baked()) == 1, "the image of before is not kept beside the new one"

    project(kernel_id, packages=[])
    kernel = await _restart(manager, kernel_id)
    assert _imports(fake_docker, kernel_id) == set()
    assert kernel.image == BASE
    assert fake_docker.images.baked() == []


async def test_another_flavour_or_a_base_whose_tag_was_moved_bakes_again(manager, fake_docker, project):
    kernel_id = await _create(manager, ["cowsay"])

    project(kernel_id, image_flavour="ml")
    await manager.start_kernel(kernel_id)
    on_ml = fake_docker.images.get(names.derived_image_tag(kernel_id))
    assert on_ml.layer[0] == fake_docker.images.get(ML).id

    moved = fake_docker.images.add(ML)
    await _restart(manager, kernel_id)
    assert fake_docker.images.get(names.derived_image_tag(kernel_id)).layer[0] == moved.id
    assert _bakes(fake_docker) == 3


async def test_another_custom_image_bakes_again(manager, fake_docker, project):
    for tag in ("team/kernel:1", "team/kernel:2"):
        fake_docker.images.add(tag)
    kernel_id = await _create(manager, ["cowsay"], image_flavour="custom", custom_image="team/kernel:1")

    project(kernel_id, custom_image="team/kernel:2")
    await manager.start_kernel(kernel_id)

    baked = fake_docker.images.get(names.derived_image_tag(kernel_id))
    assert baked.layer[0] == fake_docker.images.get("team/kernel:2").id


async def test_a_kernel_that_left_the_project_and_came_back_does_not_find_its_old_image(manager, fake_docker, project):
    """A project closed and another opened: the row went and came, the image under the kernel's tag stayed."""
    kernel_id = await _create(manager, ["humanize"])
    with get_db_context() as db:
        db.query(Kernel).filter_by(id=kernel_id).delete()
        db.commit()
    manager.reconcile_configs_from_db(OWNER)
    with get_db_context() as db:
        db.add(Kernel(id=kernel_id, name="etl", user_id=OWNER, packages='["cowsay"]', resolved_packages="[]"))
        db.commit()
    manager.reconcile_configs_from_db(OWNER)

    await manager.start_kernel(kernel_id)

    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_a_running_kernel_keeps_and_shows_what_it_runs_on_until_it_stops(manager, fake_docker, project):
    kernel_id = await _create(manager, ["humanize"])
    kernel = await manager.start_kernel(kernel_id)

    project(kernel_id, packages=["cowsay"])
    assert kernel.packages == ["humanize"] and _imports(fake_docker, kernel_id) == {"humanize"}
    assert kernel.restart_needed

    await manager.stop_kernel(kernel_id)
    assert kernel.packages == ["cowsay"] and not kernel.restart_needed
    await manager.start_kernel(kernel_id)
    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_a_pull_that_leaves_a_running_kernel_as_it_is_asks_for_no_restart(manager, project):
    kernel_id = await _create(manager, ["humanize", "cowsay"])
    kernel = await manager.start_kernel(kernel_id)

    project(kernel_id, name="renamed")

    assert not kernel.restart_needed


async def test_a_pull_while_the_kernel_starts_is_taken_at_the_next_start(manager, fake_docker, project):
    kernel_id = await _create(manager, [])
    project(kernel_id, packages=["humanize"])
    fake_docker.images.on_build = lambda: project(kernel_id, packages=["cowsay"])

    kernel = await manager.start_kernel(kernel_id)
    assert kernel.packages == ["humanize"] and _imports(fake_docker, kernel_id) == {"humanize"}
    assert kernel.restart_needed

    fake_docker.images.on_build = lambda: None
    kernel = await _restart(manager, kernel_id)
    assert kernel.packages == ["cowsay"] and _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_packages_that_cannot_be_baked_fail_the_start_with_the_reason_and_a_pull_mends_it(
    manager, fake_docker, project
):
    kernel_id = await _create(manager, ["humanize"])
    fake_docker.images.pip_fails_on = "no-such-package"

    project(kernel_id, packages=["no-such-package"])
    with pytest.raises(RuntimeError, match="No matching distribution"):
        await manager.start_kernel(kernel_id)
    kernel = manager.get_kernel_sync(kernel_id)
    assert kernel.state == KernelState.ERROR and "no-such-package" in kernel.error_message
    assert names.container_name(kernel_id) not in fake_docker.containers.all, "it does not run on the old packages"

    project(kernel_id, packages=["humanize"])
    assert kernel.packages == ["humanize"]
    await manager.start_kernel(kernel_id)
    assert _imports(fake_docker, kernel_id) == {"humanize"}
    assert fake_docker.images.pip_runs == [["humanize"], ["no-such-package"]], "the old image was still there"


async def test_an_edit_on_the_kernels_page_that_cannot_be_baked_changes_nothing(manager, fake_docker):
    kernel_id = await _create(manager, ["humanize"])
    fake_docker.images.pip_fails_on = "no-such-package"

    with pytest.raises(ValueError, match="No matching distribution"):
        await manager.update_kernel(kernel_id, ["no-such-package"])

    kernel = await manager.start_kernel(kernel_id)
    assert kernel.packages == ["humanize"] and [p.name for p in kernel.resolved_packages] == ["humanize"]
    assert fake_docker.images.pip_runs == [["humanize"], ["no-such-package"]]


async def test_an_edit_on_the_kernels_page_bakes_once_and_leaves_one_image(manager, fake_docker):
    kernel_id = await _create(manager, ["humanize"])

    await manager.update_kernel(kernel_id, ["cowsay"])
    await manager.start_kernel(kernel_id)

    assert _imports(fake_docker, kernel_id) == {"cowsay"}
    assert fake_docker.images.pip_runs == [["humanize"], ["cowsay"]]
    assert len(fake_docker.images.baked()) == 1


async def test_a_start_that_comes_during_an_edit_runs_on_what_the_edit_leaves(manager, fake_docker):
    kernel_id = await _create(manager, ["humanize"])
    starts = []

    def _start_too():
        fake_docker.images.on_build = lambda: None
        thread = threading.Thread(target=manager.start_kernel_sync, args=(kernel_id,))
        starts.append(thread)
        thread.start()

    fake_docker.images.on_build = _start_too
    await manager.update_kernel(kernel_id, ["cowsay"])
    starts[0].join(timeout=10)

    kernel = manager.get_kernel_sync(kernel_id)
    assert kernel.state == KernelState.IDLE and kernel.packages == ["cowsay"]
    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_an_edit_that_comes_during_a_start_is_refused(manager, fake_docker, project):
    kernel_id = await _create(manager, [])
    project(kernel_id, packages=["humanize"])
    refusals = []

    def _edit_too():
        try:
            manager._update_packages(manager.get_kernel_sync(kernel_id), ["cowsay"])
        except RuntimeError as exc:
            refusals.append(str(exc))

    fake_docker.images.on_build = _edit_too
    await manager.start_kernel(kernel_id)

    assert refusals == [f"Cannot edit kernel '{kernel_id}' while it is starting. Stop the kernel first."]
    assert _imports(fake_docker, kernel_id) == {"humanize"}


def _from_an_older_flowfile(labelled) -> None:
    del labelled.labels["flowfile_kernel_recipe"]


async def test_an_image_from_an_older_flowfile_is_baked_again_from_dockers_cache(manager, fake_docker):
    """The first start after an upgrade: the packages did not change, so nothing is installed again."""
    kernel_id = await _create(manager, ["humanize"])
    tag = names.derived_image_tag(kernel_id)
    _from_an_older_flowfile(fake_docker.images.get(tag))

    await manager.start_kernel(kernel_id)

    assert _bakes(fake_docker) == 1
    assert _imports(fake_docker, kernel_id) == {"humanize"}
    assert fake_docker.images.get(tag).labels["flowfile_kernel_recipe"]


async def test_an_image_from_an_older_flowfile_that_missed_a_pull_is_baked_for_real(manager, fake_docker, project):
    kernel_id = await _create(manager, ["humanize"])
    _from_an_older_flowfile(fake_docker.images.get(names.derived_image_tag(kernel_id)))

    project(kernel_id, packages=["cowsay"])
    await manager.start_kernel(kernel_id)

    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_a_core_that_starts_takes_over_a_running_kernel_whose_definition_is_the_same(boot, fake_docker):
    kernel_id = await _create(boot(), ["humanize"])
    await kernel_pkg._manager.start_kernel(kernel_id)

    kernel = boot().get_kernel_sync(kernel_id)

    assert kernel.state == KernelState.IDLE


@pytest.mark.parametrize("owner_alive", [True, False])
async def test_a_core_that_starts_does_not_take_over_a_kernel_that_runs_on_other_packages(
    boot, fake_docker, project, monkeypatch, owner_alive
):
    """A pull while the kernel ran, then another core process: that one shows the pulled packages."""
    kernel_id = await _create(boot(), ["humanize"])
    await kernel_pkg._manager.start_kernel(kernel_id)
    project(kernel_id, packages=["cowsay"])
    monkeypatch.setattr(kernel_manager, "_pid_is_alive", lambda pid: owner_alive)

    second = boot()
    kernel = second.get_kernel_sync(kernel_id)

    assert kernel.packages == ["cowsay"] and kernel.state == KernelState.STOPPED
    assert (names.container_name(kernel_id) in fake_docker.containers.all) == owner_alive, "a live core keeps its own"
    await second.start_kernel(kernel_id)
    assert _imports(fake_docker, kernel_id) == {"cowsay"}


async def test_a_deleted_kernel_leaves_no_image_when_a_pull_had_removed_its_packages(manager, fake_docker, project):
    kernel_id = await _create(manager, ["humanize"])
    project(kernel_id, packages=[])

    await manager.delete_kernel(kernel_id)

    assert fake_docker.images.baked() == []
