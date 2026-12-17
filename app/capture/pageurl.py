"""Which web pages a "page" capture session may load (custom channel type 'page', or
a channel of a source whose scraper sets capture_page).

The capture browser runs inside the FastChannels container: it reaches FastChannels
itself on loopback, and whatever it shows ends up in a stream. So only http(s) pages,
and never this host: loopback, link-local (cloud metadata), unspecified, multicast and
this machine's own addresses. LAN addresses are allowed (status boards and dashboards
are the likely use), except FastChannels' own published address and port, learned from
the requests that reach it (note_self_urls). Other services on the Docker host stay
allowed. No Flask here: the daemon imports it too.
"""
from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlsplit

DEFAULT_WAIT_SECONDS = 5
MAX_WAIT_SECONDS = 60
MAX_CLICKS = 5
MAX_CLICK_LEN = 100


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


_DEFAULT_PORTS = {'http': 80, 'https': 443}
_SELF_LIMIT = 16
_self_urls: list[str] = []      # addresses FastChannels was reached at, newest last


def note_self_urls(urls) -> None:
    """Remember addresses FastChannels is reached at (the request's own host, the
    Public Base URL). Behind Docker port mapping the host's LAN IP and published port
    are only known from these, and a page there would show FastChannels itself."""
    for url in urls or ():
        url = str(url or '').strip().rstrip('/')
        if not url or url in _self_urls:
            continue
        _self_urls.append(url)
        del _self_urls[:-_SELF_LIMIT]


def self_urls() -> list[str]:
    return list(_self_urls)


def _endpoint(url: str) -> tuple[set[str], int] | None:
    """The addresses and port a URL reaches, or None if it cannot be resolved."""
    try:
        parts = urlsplit(url)
        port = parts.port or _DEFAULT_PORTS.get(parts.scheme)
        host = parts.hostname
    except ValueError:
        return None
    if not host or not port:
        return None
    try:
        return {i[4][0] for i in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)}, port
    except OSError:
        return None


def _is_fastchannels(found: set[str], port: int) -> bool:
    for url in _self_urls:
        mine = _endpoint(url)
        if mine and mine[1] == port and found & mine[0]:
            return True
    return False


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
    if _is_fastchannels(found, port or _DEFAULT_PORTS[parts.scheme]):
        return f'{parts.netloc} is FastChannels itself, which page channels cannot show'
    return None


def is_page_channel(channel) -> bool:
    """A web page recorded by Built-in Capture: a custom channel of type 'page', or a
    channel of a source whose scraper sets capture_page (its stream_url is the page)."""
    if (channel.stream_type or '').lower() != 'page' or not channel.source:
        return False
    return channel.source.name == 'custom' or _page_scraper(channel) is not None


def _page_scraper(channel):
    """The scraper class of a capture_page source, or None (custom channels included:
    they keep their page settings in custom_headers). Imported here, not at the top:
    the daemon imports this module and has no scrapers."""
    if not channel.source or channel.source.name == 'custom':
        return None
    from ..scrapers import registry
    cls = registry.get(channel.source.name)
    return cls if cls is not None and getattr(cls, 'capture_page', False) else None


def page_wait(channel) -> int:
    cls = _page_scraper(channel)
    if cls is not None:
        return clean_wait(getattr(cls, 'capture_page_wait', DEFAULT_WAIT_SECONDS))
    return clean_wait((channel.custom_headers or {}).get('_page_wait'))


def clean_wait(value) -> int:
    try:
        wait = int(value)
    except (TypeError, ValueError):
        return DEFAULT_WAIT_SECONDS
    return max(0, min(MAX_WAIT_SECONDS, wait))


def page_webgl(channel) -> bool:
    """Run on a Chrome with WebGL turned on (see daemon.WEBGL_CHROME_FLAGS)."""
    cls = _page_scraper(channel)
    if cls is not None:
        return bool(getattr(cls, 'capture_page_webgl', False))
    return bool((channel.custom_headers or {}).get('_page_webgl'))


def page_clicks(channel) -> list[str]:
    cls = _page_scraper(channel)
    if cls is not None:
        return clean_clicks(list(getattr(cls, 'capture_page_clicks', ())))
    return clean_clicks((channel.custom_headers or {}).get('_page_clicks'))


def clean_clicks(value) -> list[str]:
    """Buttons to press once the page has settled, in order, by their visible text or
    aria-label (e.g. a "Start" splash, then "Unmute audio"). The clicks are real
    mouse input, so they also count as the user gesture a page needs to play sound."""
    if not isinstance(value, list):
        return []
    out = [str(v).strip()[:MAX_CLICK_LEN] for v in value if isinstance(v, str) and v.strip()]
    return out[:MAX_CLICKS]


_TZ_RE = __import__('re').compile(r'^[A-Za-z][A-Za-z0-9_+\-]*(?:/[A-Za-z0-9_+\-]+){0,2}$')


def clean_timezone(value) -> str:
    """An IANA zone name for the page's clock (Settings > Time zone), or '' to leave
    the browser on the container's."""
    tz = str(value or '').strip()
    return tz if len(tz) <= 64 and _TZ_RE.match(tz) else ''
