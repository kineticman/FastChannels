from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from ..base import ProgramData

logger = logging.getLogger('app.scrapers.free_networks')

UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36'
ET = ZoneInfo('America/New_York')
UTC = timezone.utc

# Anvato/Lura access key shared by the networks that play through tkx.mp.lura.live.
ANVATO_ACCESS_KEY = 'GNLYj4WPEPgKWUvG6mTVNFejokMyVq3x'


class EmptyPlaylistError(RuntimeError):
    """resolve() found the stream answering but its variant lists no segments.
    Playback just fails (503); the stream audit retries once and then treats
    it as dead."""


@dataclass
class NetChannel:
    """One channel of a network. `id` is the network's own key for it and is what
    programs() uses to match schedules back to channels; `stream` is whatever
    resolve() needs (usually just the live HLS URL)."""
    id: str
    name: str
    stream: str
    logo: str | None = None
    category: str | None = None
    language: str = 'en'
    country: str = 'US'
    gracenote_id: str | None = None
    description: str | None = None


class Network:
    """A free network's channels and guide. Networks are stateless; `s` is the
    FreeNetworksScraper running them, for HTTP (s.get / s.session / s.impersonated)
    and the source cache."""
    key = ''
    name = ''
    # Playlist proxy (app/routes/free_networks_proxy.py), for streams a client
    # can't follow from a plain 302: /play sends the network's channels to
    # /play/free_networks/<id>/proxy.m3u8, which serves the master and media
    # playlists with child URLs rewritten by child_url(); segments and keys
    # still load straight from the CDN. proxy_hosts are the only hosts the
    # proxy fetches playlists from.
    proxied = False
    proxy_hosts: tuple[str, ...] = ()
    # CDN hosts whose CORS admits only their own site, playlists and segments
    # alike. The admin player's preview relays them through
    # /play/free_networks/<id>/browser.m3u8; other clients play them directly.
    # An entry starting with '.' covers its subdomains.
    browser_relay_hosts: tuple[str, ...] = ()

    def proxy_allows(self, url: str) -> bool:
        """Whether the proxy may fetch this playlist URL: its host is one of
        proxy_hosts or a subdomain of one."""
        from urllib.parse import urlsplit
        host = (urlsplit(url).hostname or '').lower()
        return bool(host) and any(host == h or host.endswith('.' + h) for h in self.proxy_hosts)

    def proxies(self, url: str) -> bool:
        """Whether this resolved stream needs the proxy; when not, the proxy
        just redirects to it. Lets a network proxy only some of its streams."""
        return True

    def proxy_headers(self) -> dict:
        """Extra headers the proxy sends when fetching this network's playlists."""
        return {}

    def child_url(self, parent_url: str, uri: str) -> str:
        """The absolute URL for a URI inside a playlist fetched from parent_url.
        Default: resolved against the parent, carrying the parent's query when
        the URI has none (signed-URL CDNs such as CloudFront sign the query and
        list children as bare relative paths)."""
        from urllib.parse import urljoin, urlsplit
        url = urljoin(parent_url, uri)
        query = urlsplit(parent_url).query
        if query and not urlsplit(url).query and urlsplit(url).netloc == urlsplit(parent_url).netloc:
            url = f'{url}?{query}'
        return url

    def channels(self, s) -> list[NetChannel]:
        raise NotImplementedError

    def programs(self, s, channels: list[NetChannel]) -> list[ProgramData] | None:
        """Guide entries for these channels. Return None when the guide was
        deliberately not fetched this run (throttled, blocked) so stored
        programs are kept untouched."""
        return []

    def has_guide(self, channel_id: str) -> bool:
        """Whether programs() ever covers this channel. Channels it doesn't get
        tvtv data or placeholder blocks; channels it does are never given
        placeholders, so a failed fetch can't overwrite their real guide."""
        return type(self).programs is not Network.programs

    def borrows_tvtv(self, channel_id: str) -> bool:
        """Whether a channel with no guide of its own may take tvtv's guide for
        its Gracenote ID. False for channels whose Gracenote schedule is known
        not to match the stream; they keep the ID but get placeholders."""
        return True

    def resolve(self, s, ref: str) -> str:
        return ref


def parse_iso(val) -> datetime | None:
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(str(val).replace('Z', '+00:00'))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def from_epoch(val) -> datetime | None:
    try:
        n = float(val)
    except (TypeError, ValueError):
        return None
    if n > 1e11:  # milliseconds
        n /= 1000
    return datetime.fromtimestamp(n, UTC)


def clean(text) -> str | None:
    """Strip tags and collapse whitespace; None for empty."""
    if text is None:
        return None
    import html
    out = re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', str(text)))).strip()
    return out or None


def program(channel_id: str, title, start: datetime | None, end: datetime | None, **kw) -> ProgramData | None:
    """ProgramData with basic sanity checks; None if unusable."""
    title = clean(title)
    if not title or not start or not end or end <= start:
        return None
    return ProgramData(
        source_channel_id=channel_id,
        title=title[:512],
        start_time=start.astimezone(UTC),
        end_time=end.astimezone(UTC),
        **{k: (clean(v) if k in ('description', 'episode_title') else v) for k, v in kw.items()},
    )


def chain_ends(rows: list[tuple[datetime, dict]], max_gap_hours: float = 4, fallback_minutes: int = 60):
    """For schedules that only give start times: each row ends at the next row's
    start, unless that's further than max_gap_hours (an unlisted block), in which
    case it gets fallback_minutes. Yields (start, end, row)."""
    from datetime import timedelta
    rows = sorted(rows, key=lambda r: r[0])
    for i, (start, row) in enumerate(rows):
        nxt = rows[i + 1][0] if i + 1 < len(rows) else None
        if nxt and timedelta(0) < nxt - start <= timedelta(hours=max_gap_hours):
            end = nxt
        else:
            end = start + timedelta(minutes=fallback_minutes)
        yield start, end, row


def xmltv_programs(channel_id: str, content: bytes) -> list[ProgramData]:
    """ProgramData from an XMLTV document (all its programmes, as one channel).
    Handles '20261017175530 +0000', '2026-10-16T10:00:00.000+0000' and epoch
    seconds as start/stop."""
    import xml.etree.ElementTree as ET

    def when(val):
        if (val or '').isdigit() and len(val) == 10:
            return datetime.fromtimestamp(int(val), UTC)
        for fmt in ('%Y%m%d%H%M%S %z', '%Y-%m-%dT%H:%M:%S.%f%z', '%Y-%m-%dT%H:%M:%S%z'):
            try:
                return datetime.strptime(val or '', fmt)
            except ValueError:
                continue
        return None

    out = []
    for el in ET.fromstring(content).iter('programme'):
        icons = [i.get('src') for i in el.findall('icon') if i.get('src')]
        season = episode = None
        ns = next((e.text for e in el.findall('episode-num') if e.get('system') == 'xmltv_ns'), None)
        if ns and ns.count('.') == 2:
            try:
                season, episode = int(ns.split('.')[0]) + 1, int(ns.split('.')[1]) + 1
            except ValueError:
                pass
        p = program(channel_id, el.findtext('title'), when(el.get('start')), when(el.get('stop')),
                    episode_title=el.findtext('sub-title'), description=el.findtext('desc'),
                    category=el.findtext('category'), poster_url=icons[0] if icons else None,
                    season=season, episode=episode)
        if p:
            out.append(p)
    return out
