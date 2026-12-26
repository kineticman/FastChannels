"""Bassmaster: B.A.S.S. tournament coverage streamed free on Bassmaster.com.

Schedule: the site's own schedule API (Azure API Management; the key is
the public one in bassmaster.com's watch-schedule.js):

  GET https://bassadmin-apim.azure-api.net/schedule/watch?from=YYYY-MM-DD&days=N  (N ≤ 60)
  → {items: [{id, startsAt, lengthMinutes, show, title, live, watchUrl,
              network: {title}, tournament: {id, title}}]}

It also lists TV airings (FS1, FS2, Roku); only live items on the
"Bassmaster.com" network are the free web streams. Angler and fan cams
(up to eight at once) are left out. Back-to-back segments on one stream
(Live Cast → Half-Time → Bassmaster LIVE) become one event; weigh-ins are
a separate stream and a separate event.

Streams: Brightcove (account 719324159001), no DRM, no sign-in. A
tournament's /live/ page names its player in data attributes,
data-live-experience-id and data-weigh-in-experience-id (College, Junior,
High School and Nation have only the weigh-in one, which carries their
"LIVE & Weigh Ins"); 2027 pages get them near the event, so this is read
at tune time. The experience's config.json gives the video id and the
policy key, and the Playback API gives the HLS URL, which answers 404
("Playlist is unavailable") while off-air. Checked 2026-12-19 across
Elite, Classic, Opens, EQ, College, Junior and Nation pages.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ._common import UA, Event, EventNetwork, EventNotUp
from .youtube import resolve_video, youtube_id_from_url

logger = logging.getLogger(__name__)

_API = 'https://bassadmin-apim.azure-api.net/schedule/watch'
_API_KEY = '0ce19ac96cfd4ee0b69fd456155bc3f6'
_ACCOUNT = '719324159001'
_CONFIG = 'https://players.brightcove.net/{acct}/experience_{exp}/config.json'
_PLAYBACK = 'https://edge.api.brightcove.com/playback/v1/accounts/{acct}/videos/{vid}'
LOGO = 'https://www.bassmaster.com/wp-content/uploads/2022/03/bass-favicon-removebg-preview.png?w=512'
_WEB = 'Bassmaster.com'
_ET = ZoneInfo('America/New_York')
_SKIP_SHOWS = re.compile(r'angler cam|fan ?cam', re.I)
# Segments this close together on the same stream are one event.
_MERGE_GAP = timedelta(minutes=30)
STREAMS_CACHE_KEY = 'free_events_bassmaster'   # {event id: {'url', 'kind', 'at'}}


def _kind(show: str) -> str:
    return 'weigh' if 'weigh' in (show or '').lower() else 'live'


def _start(item) -> datetime | None:
    try:
        return datetime.fromisoformat(str(item['startsAt']).replace('Z', '+00:00'))
    except (KeyError, TypeError, ValueError):
        return None


class Bassmaster(EventNetwork):
    key = 'bassmaster'
    name = 'Bassmaster'
    # Tournament schedules are set long ahead.
    refresh_minutes = 120
    description = 'B.A.S.S. fishing tournaments: Bassmaster LIVE and weigh-ins.'

    def _schedule(self, scraper) -> list[dict]:
        frm = (datetime.now(timezone.utc) - timedelta(days=1)).strftime('%Y-%m-%d')
        r = scraper.session.get(_API, params={'from': frm, 'days': 4}, timeout=20, headers={
            'User-Agent': UA, 'Accept': 'application/json', 'Ocp-Apim-Subscription-Key': _API_KEY})
        r.raise_for_status()
        return (r.json() or {}).get('items') or []

    def events(self, scraper) -> list[Event]:
        now = datetime.now(timezone.utc)
        items = []
        for it in self._schedule(scraper):
            start = _start(it)
            if (not start or not it.get('live') or not it.get('watchUrl')
                    or ((it.get('network') or {}).get('title') or '') != _WEB
                    or _SKIP_SHOWS.search(it.get('show') or '')):
                continue
            end = start + timedelta(minutes=int(it.get('lengthMinutes') or 60))
            group = (it.get('tournament') or {}).get('id') or it.get('watchUrl')
            items.append((group, _kind(it.get('show')), start, end, it))

        # Merge back-to-back segments of one tournament on one stream.
        blocks: list[list] = []
        for group, kind, start, end, it in sorted(items, key=lambda x: (str(x[0]), x[1], x[2])):
            b = blocks[-1] if blocks else None
            if b and b[0] == group and b[1] == kind and start <= b[3] + _MERGE_GAP:
                b[3] = max(b[3], end)
                b[4].append((start, it))
            else:
                blocks.append([group, kind, start, end, [(start, it)]])

        out, streams = [], {}
        for _, kind, start, end, segs in blocks:
            if end <= now:
                continue
            main = max(segs, key=lambda s: int(s[1].get('lengthMinutes') or 0))[1]
            show, title = (main.get('show') or '').strip(), (main.get('title') or '').strip()
            name = title if not show or title.lower().startswith(show.lower()) else f'{show}: {title}'
            parts = [f"{s[1].get('show')} {s[0].astimezone(_ET).strftime('%-I:%M %p')}"
                     for s in segs] if len(segs) > 1 else []
            tour = (main.get('tournament') or {}).get('title')
            desc = ' '.join(x for x in (
                f'{tour}.' if tour and tour not in name else '',
                f"Segments (ET): {', '.join(parts)}." if parts else '',
                'Live on Bassmaster.com.') if x)
            eid = str(segs[0][1]['id'])
            streams[eid] = {'url': main['watchUrl'], 'kind': kind}
            out.append(Event(
                id=eid, title=name, start=start, end=end, ref=eid,
                league='Bassmaster', sport='Fishing', category='Sports',
                logo=LOGO, poster=LOGO, description=desc, live=start <= now < end,
            ))
        if streams:
            # Keep what a tune needs for two weeks, far longer than any event is listed.
            stamp = int(time.time())
            kept = {k: v for k, v in (scraper.cache.get(STREAMS_CACHE_KEY) or {}).items()
                    if v.get('at', 0) >= stamp - 14 * 86400}
            kept.update({k: {**v, 'at': stamp} for k, v in streams.items()})
            scraper._update_cache(STREAMS_CACHE_KEY, kept)
        logger.debug('[free_events] Bassmaster: %d event(s) from %d segment(s)', len(out), len(items))
        return out

    # ── playback ──

    def _players(self, scraper, url: str) -> dict:
        """data-*-experience-id / data-*-video-url from the tournament's /live/ page."""
        m = re.match(r'(https://www\.bassmaster\.com/tournament/[^/?#]+/)', url or '')
        pages = [m.group(1) + 'live/', url] if m else [url]
        for page in pages:
            r = scraper.session.get(page, timeout=20, headers={'User-Agent': UA})
            if r.status_code != 200:
                continue
            attrs = dict(re.findall(
                r'data-((?:live|weigh-in)-(?:experience-id|video-url))="([^"]*)"', r.text))
            if any(attrs.values()):
                return attrs
        return {}

    def _brightcove(self, scraper, exp: str) -> str | None:
        cfg = scraper.session.get(_CONFIG.format(acct=_ACCOUNT, exp=exp), timeout=20,
                                  headers={'User-Agent': UA}).json()
        vids = ((((cfg.get('configurations') or {}).get('live') or {}).get('videos') or {}).get('videoIds')
                or (cfg.get('videos') or {}).get('videoIds') or [])
        pk = cfg.get('policyKey')
        if not vids or not pk:
            return None
        vid = str(vids[0]).split(':')[-1]          # "videocloud:6367501935112"
        r = scraper.session.get(_PLAYBACK.format(acct=_ACCOUNT, vid=vid), timeout=20, headers={
            'User-Agent': UA, 'Accept': f'application/json;pk={pk}',
            'Origin': 'https://www.bassmaster.com'})
        if r.status_code != 200:
            return None
        for s in r.json().get('sources') or []:
            if 'mpegurl' in str(s.get('type')).lower() and not s.get('key_systems') and s.get('src'):
                return s['src']
        return None

    def _up(self, scraper, url: str) -> bool:
        try:
            r = scraper.session.get(url, timeout=10, headers={'User-Agent': UA})
            return r.status_code == 200 and '#EXTM3U' in r.text[:200]
        except Exception:
            return False

    def resolve(self, scraper, ref: str) -> str:
        info = (scraper.cache.get(STREAMS_CACHE_KEY) or {}).get(ref)
        if not info:
            raise EventNotUp('Bassmaster: event not in the current schedule')
        attrs = self._players(scraper, info['url'])
        order = ('weigh-in', 'live') if info.get('kind') == 'weigh' else ('live', 'weigh-in')
        # The other player only when the page has none of this kind (College,
        # Junior and Nation carry everything on the weigh-in one); otherwise an
        # off-air LIVE would tune whatever the weigh-in stream is showing.
        order = [w for w in order if attrs.get(f'{w}-experience-id') or attrs.get(f'{w}-video-url')][:1]
        for which in order:
            direct = attrs.get(f'{which}-video-url') or ''
            yt = youtube_id_from_url(direct)
            if yt:
                return resolve_video(yt, 'Bassmaster')
            if '.m3u8' in direct and self._up(scraper, direct):
                return direct
            exp = attrs.get(f'{which}-experience-id')
            if exp:
                src = self._brightcove(scraper, exp)
                if src and self._up(scraper, src):
                    return src
        raise EventNotUp("Bassmaster: coverage isn't on the air")
