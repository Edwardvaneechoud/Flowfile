"""A kernel's container name and derived image tag, with and without an install's own part
(``FLOWFILE_KERNEL_NAME_PART``), and that a container is taken as a kernel's by its name only when this install
made it. Docker is mocked, as in ``test_kernel_manager_unit``."""

from __future__ import annotations

from unittest.mock import MagicMock

import docker.errors
import pytest

from flowfile_core.kernel import names
from flowfile_core.kernel.manager import KernelManager
from flowfile_core.kernel.models import KernelState
from tests.test_kernel_manager_unit import _MOUNTS, _bare_manager, _kernel

OURS = {"flowfile_core_instance": "test-core-id"}
THEIRS = {"flowfile_core_instance": "some-other-install"}


@pytest.fixture
def part(monkeypatch):
    monkeypatch.setenv(names.NAME_PART_VARIABLE, "core-7")


@pytest.fixture(autouse=True)
def _no_part(monkeypatch):
    monkeypatch.delenv(names.NAME_PART_VARIABLE, raising=False)


def _container(name: str, labels: dict[str, str], status: str = "running") -> MagicMock:
    container = MagicMock()
    container.name = name
    container.id = f"id-of-{name}"
    container.status = status
    container.labels = {**labels, **_MOUNTS}
    container.attrs = {"Created": "2020-01-01T00:00:00Z", "NetworkSettings": {"Ports": {}}, "Image": "sha256:desired"}
    return container


def _conflict() -> docker.errors.APIError:
    response = MagicMock()
    response.status_code = 409
    return docker.errors.APIError("name taken", response=response)


class TestNames:
    def test_without_a_part_the_names_are_the_ones_every_install_had(self):
        assert names.name_part() == ""
        assert names.container_name("k1") == "flowfile-kernel-k1"
        assert names.derived_image_tag("My Kernel!") == "flowfile-kernel-derived-my-kernel-:latest"
        assert names.kernel_id_of("flowfile-kernel-k1") == "k1"

    def test_an_empty_part_is_no_part(self, monkeypatch):
        monkeypatch.setenv(names.NAME_PART_VARIABLE, "  ")

        assert names.container_name("k1") == "flowfile-kernel-k1"
        assert names.derived_image_tag("k1") == "flowfile-kernel-derived-k1:latest"

    def test_a_part_is_in_the_containers_name_and_the_images_tag(self, part):
        assert names.container_name("k1") == "flowfile-kernel-core-7-k1"
        assert names.derived_image_tag("k1") == "flowfile-kernel-derived-k1:core-7"

    @pytest.mark.parametrize(
        ("given", "kept"),
        [("Core_7", "core-7"), (" my install.2 ", "my-install-2"), ("--a--", "a"), ("___", ""), ("x" * 60, "x" * 40)],
    )
    def test_a_part_is_kept_to_what_a_host_name_takes(self, monkeypatch, given, kept):
        monkeypatch.setenv(names.NAME_PART_VARIABLE, given)

        assert names.name_part() == kept

    def test_with_a_part_only_a_name_that_holds_it_is_a_kernels(self, part):
        assert names.kernel_id_of("flowfile-kernel-core-7-k1") == "k1"
        assert names.kernel_id_of("flowfile-kernel-k1") is None
        assert names.kernel_id_of("flowfile-kernel-core-7-") is None

    def test_two_installs_with_a_kernel_of_one_id_name_two_containers_and_two_images(self, monkeypatch):
        named = set()
        for install in ("core-7", "core-8"):
            monkeypatch.setenv(names.NAME_PART_VARIABLE, install)
            named.add((names.container_name("py"), names.derived_image_tag("py")))

        assert len({container for container, _ in named}) == len({image for _, image in named}) == 2


class TestTheManagerUsesTheNames:
    def test_a_container_is_started_under_the_install_s_name(self, part, tmp_path, monkeypatch):
        monkeypatch.setenv("FLOWFILE_MODE", "electron")
        mgr = _bare_manager()
        mgr._shared_volume = str(tmp_path)
        kernel = _kernel("k1")
        kernel.port = 19001

        run_kwargs = KernelManager._build_run_kwargs(mgr, "k1", kernel, {})

        assert run_kwargs["name"] == "flowfile-kernel-core-7-k1"

    def test_on_a_docker_network_the_kernel_is_called_at_the_install_s_name(self, part):
        mgr = _bare_manager()
        mgr._docker_network = "flowfile_default"

        assert mgr._kernel_url(_kernel("k1")) == "http://flowfile-kernel-core-7-k1:9999"

    def test_a_start_only_lists_and_takes_containers_that_hold_the_part(self, part):
        mgr = _bare_manager()
        mgr._kernels["k1"] = _kernel("k1")
        plain = _container("flowfile-kernel-k1", OURS)
        own = _container("flowfile-kernel-core-7-k1", OURS)
        mgr._docker.containers.list.return_value = [plain, own]

        mgr._reclaim_running_containers()

        assert mgr._docker.containers.list.call_args.kwargs["filters"] == {"name": "flowfile-kernel-core-7-"}
        assert mgr._kernels["k1"].container_id == own.id
        plain.stop.assert_not_called()


class TestAdoptionByLabel:
    def test_another_install_s_container_under_a_kernel_s_name_is_not_adopted(self):
        mgr = _bare_manager()
        mgr._kernels["k1"] = _kernel("k1")
        theirs = _container("flowfile-kernel-k1", THEIRS)
        mgr._docker.containers.list.return_value = [theirs]
        mgr._remove_container_by_id = MagicMock()

        mgr._reclaim_running_containers()

        kernel = mgr._kernels["k1"]
        assert (kernel.state, kernel.container_id) == (KernelState.STOPPED, None)
        assert "k1" not in mgr._started_here
        mgr._remove_container_by_id.assert_not_called()
        theirs.stop.assert_not_called()

    def test_another_install_s_container_with_other_mounts_is_not_removed(self):
        mgr = _bare_manager()
        mgr._kernels["k1"] = _kernel("k1")
        theirs = _container("flowfile-kernel-k1", THEIRS)
        theirs.labels["flowfile_mounts"] = "other mounts"
        mgr._docker.containers.list.return_value = [theirs]
        mgr._remove_container_by_id = MagicMock()

        mgr._reclaim_running_containers()

        mgr._remove_container_by_id.assert_not_called()

    @pytest.mark.parametrize("labels", [OURS, {}], ids=["this install's", "from before the label"])
    def test_this_install_s_container_is_adopted_as_before(self, labels):
        mgr = _bare_manager()
        mgr._kernels["k1"] = _kernel("k1")
        ours = _container("flowfile-kernel-k1", labels)
        mgr._docker.containers.list.return_value = [ours]

        mgr._reclaim_running_containers()

        kernel = mgr._kernels["k1"]
        assert (kernel.state, kernel.container_id) == (KernelState.IDLE, ours.id)

    def test_a_start_that_finds_another_install_s_container_fails_and_says_how_to_name_it(self):
        mgr = _bare_manager()
        kernel = _kernel("k1")
        theirs = _container("flowfile-kernel-k1", THEIRS)
        mgr._docker.images.get.return_value = MagicMock(id="sha256:desired")
        mgr._docker.containers.run.side_effect = _conflict()
        mgr._docker.containers.get.return_value = theirs
        mgr._remove_container_by_id = MagicMock()

        with pytest.raises(docker.errors.DockerException) as refused:
            mgr._create_or_adopt_container("k1", kernel, "image", {"labels": dict(_MOUNTS)})

        assert str(refused.value) == (
            "Another Flowfile install on this Docker has a container named 'flowfile-kernel-k1'. Set "
            "FLOWFILE_KERNEL_NAME_PART to a short name of this install's own, so its kernels get container names "
            "of their own."
        )
        assert mgr._docker.containers.run.call_count == 1
        mgr._remove_container_by_id.assert_not_called()
        theirs.start.assert_not_called()

    def test_a_kernel_without_a_container_is_not_running_because_another_install_s_is(self):
        mgr = _bare_manager()
        mgr._kernels["k1"] = _kernel("k1", state=KernelState.IDLE)
        mgr._docker.containers.get.return_value = _container("flowfile-kernel-k1", THEIRS)

        assert mgr._is_container_running("k1") is False
        mgr._docker.containers.get.assert_called_once_with("flowfile-kernel-k1")
