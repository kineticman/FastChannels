"""24/7 live streams on YouTube channels: NASA's two International Space
Station views, NASASpaceflight's pad and test-site cams, The Pet Collective
and TYT (both sites' own "watch live" pages embed the YouTube stream).

A 24/7 YouTube stream gets a new video id whenever it restarts, so a channel
is a title rule, not a video id: at tune time the channel's Streams tab
(yt-dlp flat listing, cached 5 minutes) gives the live video whose title
matches, and it plays through the same yt-dlp resolver as custom YouTube
channels (free_events.youtube.resolve_video). A channel with no matching
live stream is left out of the scrape, so a retired stream drops off after
the usual missed scrapes. NASA TV's old Akamai streams are gone (ntv1 404,
ntv2's variants empty, checked 2026-12-18).

No guide (placeholder blocks) except TYT: its YouTube stream is the same
broadcast as its FAST channel, so it takes TCL's listing for that (7 days).
The Pet Collective's is its own loop, not the FAST channel's schedule.
"""
from __future__ import annotations

import re
import threading
import time

from ..free_events._common import EventNotUp
from ..free_events.youtube import list_streams, resolve_video
from ._common import Network, NetChannel, logger, parse_iso, program

_LIST_TTL = 300
_cache: dict[str, tuple[float, list[dict], str | None]] = {}
_lock = threading.Lock()


def _streams(handle: str) -> tuple[list[dict], str | None]:
    with _lock:
        hit = _cache.get(handle)
        if hit and time.monotonic() - hit[0] < _LIST_TTL:
            return hit[1], hit[2]
    entries, avatar = list_streams(handle)
    with _lock:
        _cache[handle] = (time.monotonic(), entries, avatar)
    return entries, avatar


class YouTubeLive(Network):
    browser_relay_hosts = ('.googlevideo.com',)   # no CORS header for our page

    def __init__(self, key: str, name: str, handle: str, lineup: list[tuple[str, str, str, str]],
                 category: str = 'Science'):
        self.key, self.name, self.handle = key, name, handle
        # (channel id, channel name, title regex, description[, gracenote id])
        self.lineup = []
        for row in lineup:
            cid, cname, rx, desc = row[:4]
            gid = row[4] if len(row) > 4 else None
            self.lineup.append((cid, cname, re.compile(rx, re.I), desc, gid))
        self.category = category

    def _live_video(self, entries: list[dict], rx) -> str | None:
        for e in entries:
            if e.get('live_status') == 'is_live' and rx.search(e.get('title') or ''):
                return e['id']
        return None

    def channels(self, s):
        entries, avatar = _streams(self.handle)
        return [NetChannel(cid, cname, cid, logo=avatar, category=self.category,
                           gracenote_id=gid, description=desc)
                for cid, cname, rx, desc, gid in self.lineup if self._live_video(entries, rx)]

    def resolve(self, s, ref: str) -> str:
        rx = next((rx for cid, _n, rx, _d, _g in self.lineup if cid == ref), None)
        if rx is None:
            raise EventNotUp(f'{self.name}: unknown stream {ref!r}')
        vid = self._live_video(_streams(self.handle)[0], rx)
        if not vid:
            # Restarting: list again now rather than wait out the cache.
            with _lock:
                _cache.pop(self.handle, None)
            vid = self._live_video(_streams(self.handle)[0], rx)
        if not vid:
            raise EventNotUp(f'{self.name}: {ref} is not live on YouTube right now')
        return resolve_video(vid, self.name)


class TYT(YouTubeLive):
    _TCL_ID = 'AM583553'

    def programs(self, s, channels):
        from datetime import datetime, timedelta, timezone

        from ..tcl import TCLScraper, _parse_tcl_title
        now, iso = datetime.now(timezone.utc), '%Y-%m-%dT%H:%M:%SZ'
        rows = []
        try:
            tcl = TCLScraper({})
            base = tcl._common_params('US')
            lines = (tcl._get_json('/api/metadata/v2/livetab', params=base) or {}).get('lines') or []
            for line in lines:
                if 'news' not in (line.get('name') or '').lower():
                    continue
                data = tcl._get_json('/api/metadata/v1/epg/programlist/by/category', params={
                    **base, 'category_id': line['id'], 'start': (now - timedelta(hours=2)).strftime(iso),
                    'end': (now + timedelta(days=7)).strftime(iso)})
                rows = next((c.get('programs') or [] for c in (data or {}).get('channels') or []
                             if str(c.get('bundle_id')) == self._TCL_ID), [])
                if rows:
                    break
        except Exception as e:
            logger.warning('[free_networks] %s: TCL guide failed: %s', self.name, e)
        if not rows:
            logger.warning('[free_networks] %s: guide unavailable, keeping the stored one', self.name)
            return None
        out = []
        for x in rows:
            title, season, episode, ep_title = _parse_tcl_title(x.get('title'), None, None)
            out.append(program('live', title, parse_iso(x.get('start')), parse_iso(x.get('end')),
                               season=season, episode=episode, episode_title=ep_title))
        return [p for p in out if p]


NETWORKS = [
    YouTubeLive('nasa', 'NASA', '@NASA', [
        ('iss-live', 'NASA ISS Live', r'^Live Video from the International Space Station',
         "Live video from the International Space Station: crew activity and views of Earth, "
         "from NASA's official stream."),
        ('iss-hd', 'NASA ISS Earth Views', r'^Live High-Definition Views from the International Space Station',
         'High-definition views of Earth from cameras outside the International Space Station.'),
    ]),
    YouTubeLive('nasaspaceflight', 'NASASpaceflight', '@NASASpaceflight', [
        ('starbase', 'NSF Starbase Live', r'^Starbase Live',
         "24/7 views of Starship and Super Heavy development at SpaceX's Starbase, Texas."),
        ('spacecoast', 'NSF Space Coast Live', r'^Space Coast Live',
         '24/7 views of NASA, SpaceX Falcon 9 and Starship pad operations on the Florida Space Coast.'),
        ('mcgregor', 'NSF McGregor Live', r'^McGregor Live',
         "24/7 views of SpaceX engine testing at McGregor, Texas."),
    ]),
    YouTubeLive('petcollective', 'The Pet Collective', '@petcollective', [
        ('live', 'The Pet Collective', r'^\W*WATCH LIVE\b.*24/7', 'Funny pet videos, 24/7.', '121165'),
    ], category='Nature'),
    TYT('tyt', 'TYT', '@TheYoungTurks', [
        ('live', 'The Young Turks', r'^LIVE: TYT News', "TYT's live shows and replays: news and politics."),
    ], category='News'),
]
