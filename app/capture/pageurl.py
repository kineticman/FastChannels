"""Which web pages a "page" capture session may load (custom channel type 'page').

The capture browser runs inside the FastChannels container: it reaches FastChannels
itself on loopback, and whatever it shows ends up in a stream. So only http(s) pages,
and never this host: loopback, link-local (cloud metadata), unspecified, multicast and
this machine's own addresses. LAN addresses are allowed (status boards and dashboards
are the likely use). No Flask here: the daemon imports it too.
"""
from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlsplit

DEFAULT_WAIT_SECONDS = 5
MAX_WAIT_SECONDS = 60


def _own_addresses() -> set[str]:
    out: set[str] = set()
    try:
        out.update(i[4][0] for i in socket.getaddrinfo(socket.gethostname(), None))
    except OSError:
        pass
    return out


def _blocked(ip: str, own: set[str]) -> bool:
    try:
        addr = ipaddress.ip_address(ip.split('%', 1)[0])
    except ValueError:
        return True
    if getattr(addr, 'ipv4_mapped', None):
        addr = addr.ipv4_mapped
    return (addr.is_loopback or addr.is_link_local or addr.is_unspecified
            or addr.is_multicast or addr.is_reserved or str(addr) in own)


def check_page_url(url: str) -> str | None:
    """None when the page may be loaded, else why not. Resolves the host, so call it
    again on the address the browser ends up at after redirects."""
    try:
        parts = urlsplit((url or '').strip())
        host = parts.hostname
        port = parts.port
    except ValueError:
        return 'not a valid URL'
    if parts.scheme not in ('http', 'https') or not host:
        return 'only http:// and https:// pages are allowed'
    if parts.username or parts.password:
        return 'a URL with a user name or password is not allowed'
    try:
        found = {i[4][0] for i in socket.getaddrinfo(host, port or (443 if parts.scheme == 'https' else 80),
                                                     type=socket.SOCK_STREAM)}
    except OSError:
        return f'cannot find {host}'
    own = _own_addresses()
    if not found or any(_blocked(ip, own) for ip in found):
        return f'{host} is this machine or a reserved address, which page channels cannot show'
    return None


def is_page_channel(channel) -> bool:
    """A custom channel that is a web page recorded by Built-in Capture."""
    return bool(channel.source and channel.source.name == 'custom'
                and (channel.stream_type or '').lower() == 'page')


def page_wait(channel) -> int:
    return clean_wait((channel.custom_headers or {}).get('_page_wait'))


def clean_wait(value) -> int:
    try:
        wait = int(value)
    except (TypeError, ValueError):
        return DEFAULT_WAIT_SECONDS
    return max(0, min(MAX_WAIT_SECONDS, wait))
