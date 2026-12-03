"""Refuse to fetch anything that isn't a public internet address (SSRF guard).

Search results, and the redirects they lead to, are chosen by strangers. Without this check a page
could redirect the fetcher to the cloud metadata server (169.254.169.254), the Kubernetes API or
any in-cluster service. Hooked into every request the HTTP client sends, redirects included.
Known gap: DNS is resolved again by the HTTP client (rebinding), acceptable for this project.
"""
import ipaddress
import socket

import httpx


class BlockedAddress(ValueError):
    pass


def _public(ip: str) -> bool:
    addr = ipaddress.ip_address(ip.split("%")[0])  # drop an IPv6 zone id
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    return addr.is_global and not addr.is_multicast


def check(url: httpx.URL | str) -> None:
    url = httpx.URL(str(url))
    if url.scheme not in ("http", "https"):
        raise BlockedAddress(f"scheme not allowed: {url.scheme}")
    host = url.host
    if not host:
        raise BlockedAddress("no host")
    try:
        infos = socket.getaddrinfo(host, url.port or (443 if url.scheme == "https" else 80),
                                   type=socket.SOCK_STREAM)
    except socket.gaierror as e:
        raise httpx.ConnectError(f"DNS lookup failed for {host}: {e}") from e
    bad = sorted({i[4][0] for i in infos if not _public(i[4][0])})
    if bad:
        raise BlockedAddress(f"{host} resolves to a non-public address {bad[0]}")


def request_hook(request: httpx.Request) -> None:
    check(request.url)
