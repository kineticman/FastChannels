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


_RATING_RE = re.compile(r'TV-(?:Y7(?:-FV)?|Y|G|PG|14|MA)|G|PG|PG-13|R|NC-17|NR')
_EPISODE_RE = re.compile(r'S(\d+) E(\d+)')
_DATE_RE = re.compile(r'(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) \d{1,2}(?:, \d{4})?')


def _airing_info(info: str | None, title: str) -> dict:
    """ProgramData fields from the line under an airing's title, which is
    [rating] • [S<n> E<n> or air date] • [episode title], any part optional."""
    parts = [p.strip() for p in (info or '').split('•') if p.strip()]
    fields: dict = {}
    if parts and _RATING_RE.fullmatch(parts[0]):
        fields['rating'] = parts.pop(0)
    if parts and (m := _EPISODE_RE.fullmatch(parts[0])):
        fields['season'], fields['episode'] = int(m[1]), int(m[2])
        parts.pop(0)
    elif parts and _DATE_RE.fullmatch(parts[0]):
        parts.pop(0)                  # mostly has no year, so not an air date we can use
    name = ' • '.join(parts)
    # A show with no episode name repeats its own there, sometimes without the
    # part after the colon.
    if name and name.casefold() not in (title.casefold(), title.split(':')[0].strip().casefold()):
        fields['episode_title'] = name
    return fields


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
    is_beta = False
    added_in = '6.3.0'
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
        self._lineup_cache: list[dict] | None = None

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

    def _lineup(self) -> list[dict]:
        """The channels to list: [{id, name, group, station, key, logo}].

        Several stations can share one name (the real ESPN and its event feeds),
        and YouTube TV keeps listing new feed stations. Those feeds are not
        channels of their own: they fill a pool of slots ("ESPN Extra 1"...), so
        the lineup and its channel numbers stop growing at the most feeds ever
        listed at once. 'station' is None for a slot with nothing in the guide;
        'key' is the station the slot plays, or last played."""
        if self._lineup_cache is not None:
            return self._lineup_cache
        stations = self._guide()
        if not stations:                     # a failed guide, not a lineup of idle slots
            return []
        pools = {name: dict(slots) for name, slots in (self.config.get('extra_slots') or {}).items()}
        mains = dict(self.config.get('main_stations') or {})          # name -> station id
        numbered = self.config.get('station_numbers') or {}           # before slots: 0 = main
        groups: dict[str, list[dict]] = {}
        for st in stations:
            groups.setdefault(st['name'], []).append(st)

        lineup = []

        def add(cid, name, group, station, key, logo):
            lineup.append({'id': cid, 'name': name, 'group': group, 'station': station,
                           'key': key, 'logo': logo})

        now_ms = datetime.now(timezone.utc).timestamp() * 1000
        for name in sorted(set(groups) | set(pools)):
            group = sorted(groups.get(name, []), key=lambda st: st['id'])
            if name not in pools and len(group) == 1 and not name.endswith('Extra'):
                add(group[0]['id'], name, name, group[0], group[0]['id'], group[0].get('logo'))
                continue

            if name not in mains:
                known = next((st['id'] for st in group if numbered.get(st['id']) == 0), None)
                # The channel proper is the one with a full schedule, when one
                # stands out; same-named stations that all look alike are all feeds.
                ranked = sorted(group, key=lambda st: len(st['airings']), reverse=True)
                if (not known and len(ranked) > 1 and len(ranked[0]['airings']) >= 5
                        and len(ranked[0]['airings']) >= 3 * len(ranked[1]['airings'])):
                    known = ranked[0]['id']
                if known:
                    mains[name] = known
            for st in group:
                if st['id'] == mains.get(name):
                    add(st['id'], name, name, st, st['id'], st.get('logo'))

            feeds = {st['id']: st for st in group if st['id'] != mains.get(name)}
            slots = pools.setdefault(name, {})                        # "1" -> {station, until, logo}
            held = {slot['station'] for slot in slots.values()}
            waiting = sorted((st for sid, st in feeds.items() if sid not in held),
                             key=lambda st: (min((a['start'] for a in st['airings']), default=0), st['id']))
            for st in waiting:
                # A feed keeps its slot while listed, and until its last event is
                # over, so a recording is never moved to another feed.
                n = 1
                while str(n) in slots and (slots[str(n)]['station'] in feeds
                                           or slots[str(n)]['until'] > now_ms):
                    n += 1
                slots[str(n)] = {'station': st['id'], 'until': 0}
            base = name if name.endswith('Extra') else f'{name} Extra'
            for n, slot in sorted(slots.items(), key=lambda kv: int(kv[0])):
                st = feeds.get(slot['station'])
                if st:
                    slot = slots[n] = {
                        'station': st['id'],
                        'until': max((a['end'] for a in st['airings']), default=0),
                        'logo': st.get('logo'),
                    }
                add(f'extra:{name}:{n}', f'{base} {n}', name, st, slot['station'], slot.get('logo'))

        self._update_config('extra_slots', pools)
        self._update_config('main_stations', mains)
        self._lineup_cache = lineup
        return lineup

    def fetch_channels(self) -> list[ChannelData]:
        return [
            ChannelData(
                source_channel_id=ch['id'],
                name=ch['name'],
                slug='youtubetv-' + re.sub(r'[^a-z0-9_-]+', '-', ch['id'].lower()),
                stream_url=SCHEME + ch['key'],
                stream_type='dash',
                logo_url=ch['logo'],
                category=_category(ch['name']),
                language='es' if ch['group'] in _SPANISH else 'en',
                # A slot's content changes, so it never gets a station mapping.
                gracenote_id=None if ch['id'].startswith('extra:') else
                resolve_gracenote(self.source_name, lookup_key=ch['id']),
            )
            for ch in self._lineup()
        ]

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        wanted = {ch.source_channel_id for ch in channels}
        programs = []
        for ch in self._lineup():
            st = ch['station']
            if ch['id'] not in wanted or not st:
                continue
            for a in st['airings']:
                programs.append(ProgramData(
                    source_channel_id=ch['id'],
                    title=a['title'],
                    start_time=datetime.fromtimestamp(a['start'] / 1000, tz=timezone.utc),
                    end_time=datetime.fromtimestamp(a['end'] / 1000, tz=timezone.utc),
                    description=a.get('description'),
                    poster_url=a.get('image'),
                    **_airing_info(a.get('info'), a['title']),
                ))
        logger.info('[youtubetv] %d programs across %d channels', len(programs), len(wanted))
        return programs

    def resolve(self, raw_url: str) -> str:
        raise RuntimeError('YouTube TV plays only through Built-in Capture '
                           '(use the feed\'s Built-in Capture playlist).')
