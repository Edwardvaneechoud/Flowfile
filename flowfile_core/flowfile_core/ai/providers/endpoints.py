"""Where a provider may send prompts on a shared server.

On a server (``sharing_enabled()``) only an administrator stores an ``api_base``, and that act marks it as being on
the server's network, so it may resolve to a private or loopback address. No ``api_base`` may resolve to a link-local,
multicast, reserved, unspecified or cloud metadata address. The address is checked when it is saved and again before
each call; on a desktop neither check runs.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

from flowfile_core.auth.sharing import sharing_enabled

# Metadata services outside the link-local range: AWS over IPv6, Alibaba Cloud, Azure's WireServer.
_METADATA_ADDRESSES = frozenset(ipaddress.ip_address(a) for a in ("fd00:ec2::254", "100.100.100.200", "168.63.129.16"))


def api_base_refusal(api_base: str) -> str | None:
    """Why prompts may not go to ``api_base``, or ``None`` when they may."""
    parsed = urlparse(api_base.strip())
    if parsed.scheme not in ("http", "https"):
        return "A provider address must use http or https."
    host = parsed.hostname
    if not host:
        return "A provider address needs a host."
    try:
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        infos = socket.getaddrinfo(host, port)
    except (ValueError, OSError):
        return f"Could not resolve the provider address {host!r}."
    for info in infos:
        address = str(info[4][0]).split("%", 1)[0]
        try:
            ip = ipaddress.ip_address(address)
        except ValueError:
            return f"The provider address {host!r} resolved to an unusable address."
        if ip.version == 6 and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        if ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified or ip in _METADATA_ADDRESSES:
            return f"The provider address {host!r} resolves to {ip}, where prompts are never sent."
    return None


async def check_before_call(api_base: str | None) -> None:
    """Raise ``ValueError`` when, on a shared server, ``api_base`` resolves where prompts are never sent."""
    if not api_base or not sharing_enabled():
        return
    refusal = await asyncio.to_thread(api_base_refusal, api_base)
    if refusal is not None:
        raise ValueError(refusal)


__all__ = ["api_base_refusal", "check_before_call"]
