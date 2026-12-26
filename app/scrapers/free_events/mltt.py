"""Major League Table Tennis: every match, free on MLTT's YouTube channel.

Schedule: mltt.com/league/schedule, a Webflow page that lists the whole season
(about 95 matches) as schedule-collection-item cards. Each card has the start
as fs-list-field="date" ("January 8, 2027 4:00 PM") with fs-list-field=
"timezone" (ET/CT/PT), the two teams (schedule-team-link), the venue and city
(text-size-small), and once the league posts it, a "watch stream" link to the
match's YouTube live video. Upcoming matches get that link only shortly
before the week (checked 2026-12-22: none of the 46 upcoming had one).

Stream: without a link, the match is found on @majorleaguetabletennis's
Streams tab (yt-dlp flat listing). Titles carry no date ("🔴 LIVE: Bay Area
Blasters vs Los Angeles Spinners | MLTT Season 4 Week 8"), and the same two
teams meet more than once a season, so only upcoming or live streams are
matched, by both team names in either order. At tune time the video goes
through the same yt-dlp resolver as PWHL's. Before the match is live, or
before its video is listed, playback answers 503 and the channel stays on.
"""
from __future__ import annotations

import html
import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ._common import UA, Event, EventNetwork, EventNotUp, norm
from .youtube import THUMB, list_streams, resolve_video, youtube_id_from_url

logger = logging.getLogger(__name__)

_SCHEDULE = 'https://www.mltt.com/league/schedule'
_YT_HANDLE = '@majorleaguetabletennis'
_LOGO = ('https://cdn.prod.website-files.com/687762138fa2e035f9b325fc/'
         '688ca09d29d1ac51b26a3428_MLTT%20WEBCLIP.png')
# Two matches a session, 3.5 h apart (4:00 and 7:30 PM).
_MATCH_LENGTH = timedelta(hours=3)
_LIVE_EXTENSION = timedelta(minutes=45)
_ZONES = {'ET': 'America/New_York', 'CT': 'America/Chicago',
          'MT': 'America/Denver', 'PT': 'America/Los_Angeles'}
_UPCOMING_OR_LIVE = ('is_upcoming', 'is_live')
VIDEOS_CACHE_KEY = 'free_events_mltt_videos'   # {match id: {"v": video id | None, "teams": [a, b], "start": epoch}}
_LIST_TTL = 300

_list_lock = threading.Lock()
_list_cache: tuple[float, list[tuple[str, str, str | None]]] | None = None


def _field(card: str, name: str) -> str:
    m = re.search(rf'fs-list-field="{name}"[^>]*>([^<]*)<', card)
    return html.unescape(m.group(1)).strip() if m else ''


def parse_schedule(page: str) -> list[dict]:
    """[{start, teams: [a, b], venue, video}] from the schedule page."""
    out = []
    for card in page.split('schedule-collection-item w-dyn-item')[1:]:
        card = card.split('No matches found')[0]
        date, zone = _field(card, 'date'), _ZONES.get(_field(card, 'timezone'))
        try:
            local = datetime.strptime(date, '%B %d, %Y %I:%M %p')
        except ValueError:
            continue
        if not zone:
            continue
        teams = [html.unescape(t).strip() for t in re.findall(
            r'schedule-team-link[^>]*>.*?schedule-card-text text-color-navy">([^<]+)<', card, re.S)][:2]
        if len(teams) != 2:
            continue
        video = next((v for v in (youtube_id_from_url(html.unescape(h))
                                  for h in re.findall(r'href="([^"]+)"', card) if 'youtu' in h) if v), None)
        venue = ', '.join(html.unescape(v).strip() for v in re.findall(r'text-size-small">([^<]+)<', card))
        out.append({'start': local.replace(tzinfo=ZoneInfo(zone)).astimezone(timezone.utc),
                    'teams': teams, 'venue': venue, 'video': video})
    return out


def _slug(text: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', norm(text)).strip('-')


def find_video(teams: list[str], videos: list[tuple[str, str, str | None]]) -> str | None:
    """An upcoming or live stream whose title names both teams."""
    a, b = (norm(t) for t in teams)
    for vid, title, status in videos:
        t = norm(title)
        if status in _UPCOMING_OR_LIVE and a in t and b in t:
            return vid
    return None


def list_videos() -> list[tuple[str, str, str | None]]:
    entries, _avatar = list_streams(_YT_HANDLE)
    return [(e['id'], e.get('title') or '', e.get('live_status')) for e in entries]


def _list_videos_cached() -> list[tuple[str, str, str | None]]:
    global _list_cache
    with _list_lock:
        if _list_cache and time.monotonic() - _list_cache[0] < _LIST_TTL:
            return _list_cache[1]
        videos = list_videos()
        _list_cache = (time.monotonic(), videos)
        return videos


class MLTT(EventNetwork):
    key = 'mltt'
    name = 'MLTT'
    # The season schedule is set months ahead; match days are fetched every scrape.
    refresh_minutes = 120
    description = 'Major League Table Tennis matches, free on YouTube.'

    def events(self, scraper) -> list[Event]:
        r = scraper.session.get(_SCHEDULE, timeout=30, headers={'User-Agent': UA})
        r.raise_for_status()
        now = datetime.now(timezone.utc)
        matches = [m for m in parse_schedule(r.text) if m['start'] + _MATCH_LENGTH > now - _LIVE_EXTENSION
                   and m['start'] < now + timedelta(days=3)]
        stored = dict(scraper.cache.get(VIDEOS_CACHE_KEY) or {})
        videos: list = []
        if matches and not all(m['video'] for m in matches):
            try:
                videos = list_videos()
            except Exception as exc:
                logger.warning('[free_events] MLTT: YouTube streams list failed: %s', exc)
        live_ids = {vid for vid, _t, status in videos if status == 'is_live'}
        out, keep = [], {}
        for m in matches:
            a, b = m['teams']
            mid = f"{int(m['start'].timestamp())}-{_slug(a)}-{_slug(b)}"
            vid = m['video'] or find_video(m['teams'], videos) or (stored.get(mid) or {}).get('v')
            start, end = m['start'], m['start'] + _MATCH_LENGTH
            live = bool(vid and vid in live_ids)
            if live and end <= now:
                end = now + _LIVE_EXTENSION
            if end <= now:
                continue
            keep[mid] = {'v': vid, 'teams': m['teams'], 'start': int(start.timestamp())}
            out.append(Event(
                id=mid, title=f'{a} vs {b}', start=start, end=end, ref=mid,
                league='MLTT', sport='Table Tennis', category='Sports', logo=_LOGO,
                poster=THUMB.format(vid) if vid else _LOGO,
                description=(f'{a} vs {b}' + (f', {m["venue"]}' if m['venue'] else '') +
                             ". Live on MLTT's YouTube channel."),
                live=live,
            ))
        scraper._update_cache(VIDEOS_CACHE_KEY, keep)
        logger.debug('[free_events] MLTT: %d match(es), %d with a YouTube video',
                     len(out), sum(1 for v in keep.values() if v['v']))
        return out

    def _video_for(self, scraper, mid: str) -> str:
        entry = (scraper.cache.get(VIDEOS_CACHE_KEY) or {}).get(mid) or {}
        if entry.get('v'):
            return entry['v']
        if not entry.get('teams'):
            raise EventNotUp('MLTT: match not in the current schedule yet')
        vid = find_video(entry['teams'], _list_videos_cached())
        if not vid:
            raise EventNotUp("MLTT: the match's YouTube stream isn't listed yet")
        scraper._update_cache(VIDEOS_CACHE_KEY, {**(scraper.cache.get(VIDEOS_CACHE_KEY) or {}),
                                                 mid: dict(entry, v=vid)})
        return vid

    def resolve(self, scraper, ref: str) -> str:
        return resolve_video(self._video_for(scraper, ref), 'MLTT')
