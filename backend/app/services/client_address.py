"""Which client a per-client limit counts (authentication-abuse-protection capability)."""

from __future__ import annotations

import ipaddress

from fastapi import Request

from app.core.config import settings

Address = ipaddress.IPv4Address | ipaddress.IPv6Address

# One IPv6 subscriber usually controls a whole /64, so a limit per address would never be reached.
IPV6_CLIENT_PREFIX = 64


def _parse(value: str) -> Address | None:
    try:
        address = ipaddress.ip_address(value.strip())
    except ValueError:
        return None
    mapped = address.ipv4_mapped if isinstance(address, ipaddress.IPv6Address) else None
    return mapped or address


def _is_trusted_proxy(address: Address) -> bool:
    return any(address in network for network in settings.trusted_proxy_cidrs)


def _forwarded_client(request: Request) -> Address | None:
    """The right-most forwarded address that is not one of our proxies.

    Each proxy appends the address it saw, so everything left of that address came from the client
    itself and is never read. A malformed entry before it means the chain is not ours to interpret.
    """
    chain = ",".join(request.headers.getlist("x-forwarded-for")).split(",")
    for entry in reversed(chain):
        address = _parse(entry)
        if address is None:
            return None
        if not _is_trusted_proxy(address):
            return address
    return None


def client_limit_key(request: Request) -> str:
    """The visitor's address for rate limits; IPv6 visitors share the key of their /64."""
    if not request.client:
        return "unknown"
    peer = _parse(request.client.host)
    if peer is None:
        return request.client.host
    client = (_forwarded_client(request) if _is_trusted_proxy(peer) else None) or peer
    if isinstance(client, ipaddress.IPv6Address):
        return str(ipaddress.ip_network((int(client), IPV6_CLIENT_PREFIX), strict=False))
    return str(client)
