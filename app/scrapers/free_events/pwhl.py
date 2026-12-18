"""PWHL (Professional Women's Hockey League): every game, free on the league's
YouTube channel in the US and worldwide outside Canada (2026-27 season,
Dec 5 2026 to Apr 18 2027).

Schedule: HockeyTech's scorebar feed, the one thepwhl.com's own scoreboard
reads (lscluster.hockeytech.com, client_code pwhl, the site's public key).
Each game has an ID, ISO start time, team names and logos, venue and
GameStatus (1 scheduled, 2 in progress, 4 final). The feed carries no stream
links (HomeVideoUrl/HomeWebcastUrl are empty).

Stream: the league schedules each game as an upcoming YouTube live video on
@thepwhlofficial a day or two ahead, titled
"PWHL: <Visitor> at <Home> - <Month D, YYYY>" (checked 2026-12-18: all five
games of Dec 19-20 were listed). The channel's Streams tab, read with yt-dlp's
flat listing, gives video ids and titles; a game is matched by both team names
and the date. At tune time the video goes through the same yt-dlp resolver as
custom YouTube channels (StreamDetector), and the player gets a 302 to the
googlevideo HLS manifest. Before the game is live, or before its video is
listed, playback answers 503 and the channel stays on.
"""
from __future__ import annotations

import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone

from ._common import UA, Event, EventNetwork, EventNotUp, norm

logger = logging.getLogger(__name__)

_FEED = 'https://lscluster.hockeytech.com/feed/index.php'
_KEY = '446521baf8c38984'   # embedded in thepwhl.com's pages
_YT_STREAMS = 'https://www.youtube.com/@thepwhlofficial/streams'
_YT_WATCH = 'https://www.youtube.com/watch?v={}'
_LOGO = ('https://res.cloudinary.com/pwhl-low/image/upload/c_pad,w_400,h_400/f_png/'
         'PWHL_Logo_Logotype_Ultra_Violet_cgbt5r')
_THUMB = 'https://i.ytimg.com/vi/{}/hqdefault.jpg'

_DAYS_AHEAD = 2
_GAME_LENGTH = timedelta(hours=2, minutes=45)
_LIVE_EXTENSION = timedelta(minutes=45)
_STATUS_LIVE, _STATUS_FINAL = '2', '4'

VIDEOS_CACHE_KEY = 'free_events_pwhl_videos'   # {game id: {"v": video id | None, "match": [...]}}
# YouTube opens a game's stream a little before puck drop; before this, a tune
# answers "not started" without asking YouTube (six yt-dlp clients, ~5s).
_EARLY_TUNE = timedelta(minutes=45)
_LIST_TTL = 300          # seconds between on-demand Streams-tab reads at tune time
_RESOLVE_TTL = 600       # a googlevideo manifest URL lasts hours; re-extract every 10 min

_list_lock = threading.Lock()
_list_cache: tuple[float, list[tuple[str, str, str | None]]] | None = None
_resolved: dict[str, tuple[float, str]] = {}


def _date_words(iso_date: str) -> str:
    """"2026-12-19" → "December 19, 2026", the date as the video titles write it."""
    d = datetime.strptime(iso_date, '%Y-%m-%d')
    return f'{d:%B} {d.day}, {d.year}'


def match_keys(game: dict) -> list[str]:
    """[visitor, home, date words] normalized, for matching a video title."""
    return [norm(game.get('VisitorLongName')), norm(game.get('HomeLongName')),
            norm(_date_words(game['Date'])) if game.get('Date') else '']


def find_video(keys: list[str], videos: list[tuple[str, str, str | None]]) -> str | None:
    """The video whose title names both teams and, when the title has a date,
    the game's date: the same two teams often meet twice in a week."""
    visitor, home, date = keys
    if not visitor or not home:
        return None
    for vid, title, _status in videos:
        t = norm(title)
        if visitor not in t or home not in t:
            continue
        if re.search(r'\b[a-z]+ \d{1,2}, \d{4}\b', t) and date and date not in t:
            continue
        return vid
    return None


def list_videos() -> list[tuple[str, str, str | None]]:
    """(video id, title, live_status) from the channel's Streams tab, newest first."""
    import yt_dlp
    opts = {'extract_flat': 'in_playlist', 'quiet': True, 'no_warnings': True,
            'playlistend': 40, 'skip_download': True}
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(_YT_STREAMS, download=False) or {}
    return [(e['id'], e.get('title') or '', e.get('live_status'))
            for e in info.get('entries') or [] if e and e.get('id')]


def _list_videos_cached(max_age: int = _LIST_TTL) -> list[tuple[str, str, str | None]]:
    global _list_cache
    with _list_lock:
        if _list_cache and time.monotonic() - _list_cache[0] < max_age:
            return _list_cache[1]
        videos = list_videos()
        _list_cache = (time.monotonic(), videos)
        return videos


def parse_start(game: dict) -> datetime | None:
    try:
        return datetime.fromisoformat(game['GameDateISO8601']).astimezone(timezone.utc)
    except (KeyError, TypeError, ValueError):
        return None


class PWHL(EventNetwork):
    key = 'pwhl'
    name = 'PWHL'
    description = "Professional Women's Hockey League games, free on YouTube (not in Canada)."

    def _schedule(self, scraper) -> list[dict]:
        r = scraper.session.get(_FEED, timeout=20, headers={'User-Agent': UA}, params={
            'feed': 'modulekit', 'view': 'scorebar', 'key': _KEY, 'client_code': 'pwhl',
            'numberofdaysahead': _DAYS_AHEAD, 'numberofdaysback': 1, 'fmt': 'json', 'lang': 'en'})
        r.raise_for_status()
        return ((r.json() or {}).get('SiteKit') or {}).get('Scorebar') or []

    def events(self, scraper) -> list[Event]:
        now = datetime.now(timezone.utc)
        games = []
        for g in self._schedule(scraper):
            start = parse_start(g)
            gid = str(g.get('ID') or '')
            if not start or not gid.isdigit() or str(g.get('DateTbd') or '0') == '1':
                continue
            status = str(g.get('GameStatus') or '')
            end = start + _GAME_LENGTH
            if status == _STATUS_FINAL:
                continue
            if status == _STATUS_LIVE and end <= now:
                end = now + _LIVE_EXTENSION
            if end <= now:
                continue
            games.append((g, gid, start, end, status))

        stored = dict(scraper.cache.get(VIDEOS_CACHE_KEY) or {})
        videos: list = []
        if games:
            try:
                videos = list_videos()
            except Exception as exc:
                logger.warning('[free_events] PWHL: YouTube streams list failed: %s', exc)
        out, keep = [], {}
        for g, gid, start, end, status in games:
            keys = match_keys(g)
            vid = find_video(keys, videos) or (stored.get(gid) or {}).get('v')
            keep[gid] = {'v': vid, 'match': keys, 'start': int(start.timestamp())}
            visitor, home = g.get('VisitorLongName') or '?', g.get('HomeLongName') or '?'
            # "Little Caesars Arena | Detroit" → "Little Caesars Arena, Detroit"
            venue = ', '.join(p.strip() for p in str(g.get('venue_name') or '').split('|') if p.strip())
            desc = (f'{visitor} at {home}' + (f', {venue}' if venue else '') +
                    ". Live on the PWHL's YouTube channel (not available in Canada).")
            out.append(Event(
                id=gid, title=f'{visitor} at {home}', start=start, end=end, ref=gid,
                league='PWHL', sport='Hockey', logo=_LOGO,
                poster=_THUMB.format(vid) if vid else None,
                description=desc, live=status == _STATUS_LIVE,
            ))
        scraper._update_cache(VIDEOS_CACHE_KEY, keep)
        found = sum(1 for v in keep.values() if v['v'])
        logger.info('[free_events] PWHL: %d game(s), %d with a YouTube video', len(out), found)
        return out

    def _video_for(self, scraper, gid: str) -> str:
        entry = (scraper.cache.get(VIDEOS_CACHE_KEY) or {}).get(gid) or {}
        if entry.get('v'):
            return entry['v']
        keys = entry.get('match')
        if not keys:
            raise EventNotUp('PWHL: game not in the current schedule yet')
        vid = find_video(keys, _list_videos_cached())
        if not vid:
            raise EventNotUp("PWHL: the game's YouTube stream isn't listed yet")
        entry = dict(entry, v=vid)
        scraper._update_cache(VIDEOS_CACHE_KEY, {**(scraper.cache.get(VIDEOS_CACHE_KEY) or {}), gid: entry})
        return vid

    def resolve(self, scraper, ref: str) -> str:
        start = ((scraper.cache.get(VIDEOS_CACHE_KEY) or {}).get(ref) or {}).get('start')
        if start and datetime.now(timezone.utc) < datetime.fromtimestamp(start, timezone.utc) - _EARLY_TUNE:
            raise EventNotUp("PWHL: the game hasn't started yet")
        vid = self._video_for(scraper, ref)
        hit = _resolved.get(vid)
        if hit and time.monotonic() - hit[0] < _RESOLVE_TTL:
            return hit[1]
        from ..stream_detector import StreamDetector
        result = StreamDetector().detect(_YT_WATCH.format(vid))
        if not result.success or not result.stream_url:
            # Upcoming ("This live event will begin in …"), or YouTube refused.
            raise EventNotUp(f'PWHL: YouTube stream not playable yet ({result.error or "no stream"})')
        _resolved[vid] = (time.monotonic(), result.stream_url)
        return result.stream_url
