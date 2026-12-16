"""Small networking helpers shared by core, the worker and the CLI."""

import ipaddress
import socket


def is_loopback_host(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


class UnresolvedHost(ValueError):
    """A host that did not resolve (``address`` is ``None``, the text is the resolver's), or that resolved to an
    answer that is no IP address (``address`` is that answer)."""

    def __init__(self, message: str, address: str | None = None) -> None:
        super().__init__(message)
        self.address = address


def resolved_addresses(host: str, port: int) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    """Every address ``host`` resolves to, for a guard to classify: scope ids dropped and IPv4-mapped IPv6 addresses
    unwrapped, so a guard's rule for an IPv4 range holds for its mapped form too. Raises :class:`UnresolvedHost`."""
    try:
        infos = socket.getaddrinfo(host, port)
    except (OSError, UnicodeError) as exc:
        raise UnresolvedHost(str(exc)) from exc
    addresses = []
    for info in infos:
        answer = str(info[4][0])
        try:
            ip = ipaddress.ip_address(answer.split("%", 1)[0])
        except ValueError:
            raise UnresolvedHost(f"unusable address {answer!r}", answer) from None
        if ip.version == 6 and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        addresses.append(ip)
    return addresses
