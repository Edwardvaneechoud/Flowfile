"""What a kernel's container and its derived image are called: the one place that spells the names.

A kernel's container is ``flowfile-kernel-<kernel id>`` and the image its packages are baked into is
``flowfile-kernel-derived-<kernel id>:latest``. A kernel's id is unique within one install only, so two installs on
one Docker daemon that each hold a kernel of the same id (two cores opened on one project, whose ``kernels.yaml``
names the ids) would ask for one container name and write one image tag.

``FLOWFILE_KERNEL_NAME_PART`` gives an install a part of its own in both: the container is then
``flowfile-kernel-<part>-<kernel id>`` and the image ``flowfile-kernel-derived-<kernel id>:<part>``. On a Docker
network the container's name is also the kernel's address, so the part is kept to what a host name takes: lower-case
letters, digits and hyphens. Unset or empty, the names are the ones above.

Kept free of the docker SDK so anything may import it.
"""

import os
import re

NAME_PART_VARIABLE = "FLOWFILE_KERNEL_NAME_PART"
CONTAINER_PREFIX = "flowfile-kernel-"
DERIVED_IMAGE_PREFIX = "flowfile-kernel-derived-"

_PART_MAX = 40
_NOT_IN_A_PART = re.compile(r"[^a-z0-9]+")
_NOT_IN_A_TAG = re.compile(r"[^a-z0-9._-]")


def name_part() -> str:
    """This install's part of its kernels' names, read per call; empty when ``FLOWFILE_KERNEL_NAME_PART`` is unset.

    Lower-cased, every run of other characters one hyphen, none at either end, at most 40 characters.
    """
    given = (os.environ.get(NAME_PART_VARIABLE) or "").strip().lower()
    return _NOT_IN_A_PART.sub("-", given).strip("-")[:_PART_MAX].strip("-")


def safe_kernel_id(kernel_id: str) -> str:
    """A kernel's id as an image tag and a label take it. Not reversible, so compare on the result."""
    return _NOT_IN_A_TAG.sub("-", kernel_id.lower())


def container_prefix() -> str:
    """What the name of every kernel container of this install starts with."""
    part = name_part()
    return f"{CONTAINER_PREFIX}{part}-" if part else CONTAINER_PREFIX


def container_name(kernel_id: str) -> str:
    """The name of a kernel's container, which on a Docker network is its address."""
    return f"{container_prefix()}{kernel_id}"


def kernel_id_of(name: str) -> str | None:
    """The id of the kernel a container named *name* would be this install's container of; ``None`` for a name
    that is not spelled like one. Another install's container can be spelled so too: the label says whose it is."""
    prefix = container_prefix()
    return name[len(prefix) :] if name.startswith(prefix) and len(name) > len(prefix) else None


def derived_image_tag(kernel_id: str) -> str:
    """The tag of the image a kernel's packages are baked into."""
    return f"{DERIVED_IMAGE_PREFIX}{safe_kernel_id(kernel_id)}:{name_part() or 'latest'}"
