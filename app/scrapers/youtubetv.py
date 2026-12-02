"""YouTube TV: the user's own live lineup, played only by Built-in Capture.

There is no stream for FastChannels to resolve. A capture tuner signed in by the user
(its card on the Sources page) plays tv.youtube.com itself, and the channel list and guide come from
the site's guide API, called from that signed-in browser by the capture service
(app/capture/sites.py). So this scraper holds no credentials: it asks the service.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timezone

from .. import capture
from ..gracenote_map import resolve_gracenote
from .base import BaseScraper, ChannelData, ProgramData, ScrapeSkipError
from .category_utils import category_for_channel

logger = logging.getLogger(__name__)

SCHEME = 'yttv://'
_GUIDE_TIMEOUT = 200     # the service may wake a tuner, load the site and page the guide

# The guide carries names and logos only, no categories. Local stations are named
# differently in every market: "NBC 4", "10TV", a call sign, "The CW Columbus".
_BROADCAST_RE = re.compile(r'^(?:(?:ABC|CBS|NBC|FOX|PBS|CW|The CW)\b(?!.*(?:Sports|News|Business))'
                           r'|[WK][A-Z]{2,3}(?:-?TV)?$|\d{1,2} ?(?:TV|News)\b)')
_SPANISH = {'Telemundo', 'UniMas', 'UNIHD', 'Univision', 'TUDN'}
_CATEGORIES = {
    'BTN': 'Sports', 'FS1': 'Sports', 'FS2': 'Sports', 'TUDN': 'Sports',
    'TBS': 'Entertainment', 'TNT': 'Entertainment', 'USA': 'Entertainment', 'truTV': 'Entertainment',
}


def _category(name: str) -> str | None:
    if name in _CATEGORIES:
        return _CATEGORIES[name]
    if name.startswith('NBCSN Extra'):
        return 'Sports'
    if name in _SPANISH or _BROADCAST_RE.match(name):
        return 'Broadcast'
    return category_for_channel(name, None, 'youtubetv')


class YouTubeTVScraper(BaseScraper):
    source_name = 'youtubetv'
    display_name = 'YouTube TV'
    source_category = 'premium'
    is_premium = True
    is_beta = True
    scrape_interval = 360
    epg_quality = 'full'
    # Marks the channels as bridge-only DRM. No license proxy exists: nothing but the
    # site's own player ever asks for a key.
    license_url = 'https://tv.youtube.com/'
    all_channels_require_drm_bridge = True
    stream_audit_enabled = False
    play_manifest_check = False
    phase_timeouts = {'init': 30, 'bootstrap': 60, 'channels': 240, 'epg': 300}

    def __init__(self, config: dict | None = None):
        super().__init__(config)
        self._stations: list[dict] | None = None

    def _guide(self) -> list[dict]:
        if self._stations is None:
            if not capture.is_active():
                raise ScrapeSkipError('YouTube TV needs Built-in Capture: install it on the Bridge page.')
            code, body = capture.daemon_request('POST', f'/sites/{self.source_name}/guide', timeout=_GUIDE_TIMEOUT)
            if code != 200:
                why = body.get('error') or f'capture service returned HTTP {code}'
                if why == 'not signed in':
                    why = 'sign in on its card on the Sources page'
                raise ScrapeSkipError(f'YouTube TV: {why}')
            self._stations = body.get('stations') or []
        return self._stations

    def _display_names(self, stations: list[dict]) -> dict[str, str]:
        """{station id: channel name}. Several stations can share one name (the real
        ESPN and its event feeds), so the others are numbered "ESPN Extra 1"... The
        numbers are saved by station id: they must not move between scrapes."""
        saved = dict(self.config.get('station_numbers') or {})   # id -> 0 (plain name) or n
        groups: dict[str, list[dict]] = {}
        for st in stations:
            groups.setdefault(st['name'], []).append(st)
        names = {}
        for name, group in groups.items():
            if len(group) == 1 and not saved.get(group[0]['id']):
                names[group[0]['id']] = name
                continue
            ids = sorted(st['id'] for st in group)
            if not any(saved.get(i) == 0 for i in ids):
                # The channel proper is the one with a full schedule, when one stands
                # out; same-named stations that all look alike are all numbered.
                ranked = sorted(group, key=lambda st: len(st['airings']), reverse=True)
                if (len(ranked) > 1 and len(ranked[0]['airings']) >= 5
                        and len(ranked[0]['airings']) >= 3 * len(ranked[1]['airings'])
                        and ranked[0]['id'] not in saved):
                    saved[ranked[0]['id']] = 0
            # Numbers once given to this name stay taken, also while a station is away.
            used = set((self.config.get('station_number_names') or {}).get(name) or [])
            used.update(saved[i] for i in ids if i in saved)
            for i in ids:
                if i not in saved:
                    saved[i] = next(n for n in range(1, len(used) + 2) if n not in used)
                    used.add(saved[i])
                base = name if name.endswith('Extra') else f'{name} Extra'
                names[i] = f'{base} {saved[i]}' if saved[i] else name
            taken = dict(self.config.get('station_number_names') or {})
            taken[name] = sorted(used)
            self.config['station_number_names'] = taken
            self._update_config('station_number_names', taken)
        self.config['station_numbers'] = saved
        self._update_config('station_numbers', saved)
        return names

    def fetch_channels(self) -> list[ChannelData]:
        stations = self._guide()
        names = self._display_names(stations)
        return [
            ChannelData(
                source_channel_id=st['id'],
                name=names[st['id']],
                slug=f"youtubetv-{st['id'].lower()}",
                stream_url=SCHEME + st['id'],
                stream_type='dash',
                logo_url=st.get('logo'),
                category=_category(names[st['id']]),
                language='es' if st['name'] in _SPANISH else 'en',
                gracenote_id=resolve_gracenote(self.source_name, lookup_key=st['id']),
            )
            for st in stations
        ]

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        wanted = {ch.source_channel_id for ch in channels}
        programs = []
        for st in self._guide():
            if st['id'] not in wanted:
                continue
            for a in st['airings']:
                programs.append(ProgramData(
                    source_channel_id=st['id'],
                    title=a['title'],
                    start_time=datetime.fromtimestamp(a['start'] / 1000, tz=timezone.utc),
                    end_time=datetime.fromtimestamp(a['end'] / 1000, tz=timezone.utc),
                    description=a.get('description'),
                    poster_url=a.get('image'),
                ))
        logger.info('[youtubetv] %d programs across %d stations', len(programs), len(wanted))
        return programs

    def resolve(self, raw_url: str) -> str:
        raise RuntimeError('YouTube TV plays only through Built-in Capture '
                           '(use the feed\'s Built-in Capture playlist).')
