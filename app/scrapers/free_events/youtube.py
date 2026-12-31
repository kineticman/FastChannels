"""Live events from hand-picked YouTube channels, one Free Events network
per channel.

A channel's Streams tab (yt-dlp flat listing) lists its upcoming and live
streams; a full extraction of one upcoming video gives its scheduled start
(release_timestamp; ~1.7s each). YouTube marks a scheduled premiere of a
recording exactly like a live stream (is_upcoming, no duration: checked
2026-12-18 on UFC's "FULL EVENT" replays), and some channels list one event
once per language (WSL's "WATCH LIVE" and "AO VIVO"). So each channel here
carries title rules: include/exclude regexes picking its real live events.
Always-on streams (ISS views, pad cams) are excluded the same way; they are
24/7 channels, not events.

Playback: the same yt-dlp resolver as custom YouTube channels
(StreamDetector), with the resulting googlevideo HLS URL kept 10 minutes.
"""
from __future__ import annotations

import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone

from ._common import Event, EventNetwork, EventNotUp

logger = logging.getLogger(__name__)

_WATCH = 'https://www.youtube.com/watch?v={}'
_STREAMS = 'https://www.youtube.com/{}/streams'
THUMB = 'https://i.ytimg.com/vi/{}/hqdefault.jpg'
_RESOLVE_TTL = 600
_LIVE_EXTENSION = timedelta(minutes=45)
# Upcoming videos looked up per channel per scrape (one full extraction each).
_MAX_LOOKUPS = 8
# A start time fetched less than this long ago is reused; one inside
# _START_RECHECK of now is fetched again, since streams get rescheduled.
_START_CACHE_TTL = 6 * 3600
_START_RECHECK = timedelta(hours=3)
STARTS_CACHE_KEY = 'free_events_youtube_starts'   # {video id: [start epoch, fetched epoch]}

_resolved: dict[str, tuple[float, str]] = {}
_lock = threading.Lock()


def youtube_id_from_url(url: str | None) -> str | None:
    """Video id from a watch, live, embed or youtu.be URL."""
    m = re.search(r'(?:youtu\.be/|/live/|/embed/|[?&]v=)([\w-]{11})', url or '')
    return m.group(1) if m else None


# yt-dlp `availability` values for streams an anonymous viewer can't watch
# (e.g. NASASpaceflight's "Members Multiview").
_RESTRICTED = frozenset({'subscriber_only', 'premium_only', 'needs_auth'})


def list_streams(handle: str, limit: int = 40) -> tuple[list[dict], str | None]:
    """(flat entries, channel avatar URL) from a channel's Streams tab."""
    import yt_dlp
    opts = {'extract_flat': 'in_playlist', 'quiet': True, 'no_warnings': True,
            'playlistend': limit, 'skip_download': True}
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(_STREAMS.format(handle), download=False) or {}
    avatar = next((t.get('url') for t in info.get('thumbnails') or []
                   if t.get('id') == 'avatar_uncropped'), None)
    return [e for e in info.get('entries') or [] if e and e.get('id')], avatar


def video_start(video_id: str) -> datetime | None:
    """Scheduled (or actual) start of a live or upcoming video."""
    import yt_dlp
    opts = {'quiet': True, 'no_warnings': True, 'skip_download': True,
            'ignore_no_formats_error': True, 'js_runtimes': {'node': {'exe': 'node'}}}
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(_WATCH.format(video_id), download=False) or {}
    ts = info.get('release_timestamp') or info.get('timestamp')
    return datetime.fromtimestamp(ts, timezone.utc) if ts else None


def resolve_video(video_id: str, label: str) -> str:
    """Live HLS URL for a YouTube video; EventNotUp while it isn't live."""
    with _lock:
        hit = _resolved.get(video_id)
        if hit and time.monotonic() - hit[0] < _RESOLVE_TTL:
            return hit[1]
    from ..stream_detector import StreamDetector
    result = StreamDetector().detect(_WATCH.format(video_id))
    if not result.success or not result.stream_url:
        # Upcoming ("This live event will begin in …"), ended, or YouTube refused.
        raise EventNotUp(f'{label}: YouTube stream not playable yet ({result.error or "no stream"})')
    with _lock:
        _resolved[video_id] = (time.monotonic(), result.stream_url)
    return result.stream_url


class YouTubeChannel(EventNetwork):
    """One YouTube channel's live events."""

    def __init__(self, key: str, name: str, handle: str, *, include: str | None = None,
                 exclude: str | None = None, hours: float = 3.0, sport: str | None = None,
                 league: str | None = None, category: str | None = None,
                 description: str = '', strip: str | None = None):
        self.key, self.name, self.handle = key, name, handle
        self.include = re.compile(include, re.I) if include else None
        self.exclude = re.compile(exclude, re.I) if exclude else None
        self.strip = re.compile(strip, re.I) if strip else None
        self.length = timedelta(hours=hours)
        self.sport, self.league, self.category = sport, league, category
        self.description = description

    def wanted(self, title: str) -> bool:
        if self.exclude and self.exclude.search(title):
            return False
        return not self.include or bool(self.include.search(title))

    def clean_title(self, title: str) -> str:
        """Title without emoji and the channel's own "LIVE" boilerplate."""
        t = ''.join(c for c in title if c.isprintable() and ord(c) < 0x2600 or c.isalnum())
        if self.strip:
            t = self.strip.sub('', t)
        return ' '.join(t.split()).strip(' -|:') or title.strip()

    def events(self, scraper) -> list[Event]:
        now = datetime.now(timezone.utc)
        entries, avatar = list_streams(self.handle)
        starts = dict(scraper.cache.get(STARTS_CACHE_KEY) or {})
        out, lookups = [], 0
        for e in entries:
            status, title, vid = e.get('live_status'), e.get('title') or '', e['id']
            if status not in ('is_upcoming', 'is_live') or not self.wanted(title):
                continue
            # Channel-membership, Premium or sign-in streams don't play for us.
            if e.get('availability') in _RESTRICTED:
                continue
            start = last = None
            cached = starts.get(vid)
            if cached:   # used if a fresh lookup isn't possible
                last = datetime.fromtimestamp(cached[0], timezone.utc)
            if cached and time.time() - cached[1] < _START_CACHE_TTL:
                start = datetime.fromtimestamp(cached[0], timezone.utc)
                if status == 'is_upcoming' and start - now < _START_RECHECK:
                    start = None
            if start is None:
                if lookups < _MAX_LOOKUPS:
                    lookups += 1
                    try:
                        start = video_start(vid)
                    except Exception as exc:
                        logger.info('[free_events] %s: start time for %s failed: %s%s', self.name, vid, exc,
                                    ' (using the last one)' if last else '')
                if start:
                    starts[vid] = [int(start.timestamp()), int(time.time())]
                elif last:
                    start = last
                else:
                    continue
            end = start + self.length
            if status == 'is_live' and end <= now:
                end = now + _LIVE_EXTENSION
            if end <= now:
                continue
            out.append(Event(
                id=vid, title=self.clean_title(title), start=start, end=end, ref=vid,
                league=self.league, sport=self.sport, category=self.category,
                logo=avatar, poster=THUMB.format(vid),
                description=(f"{title.strip()}. Live on {self.name}'s YouTube channel."),
                live=status == 'is_live',
            ))
        # Keep start times for videos still listed, for a week at most.
        listed = {e['id'] for e in entries}
        week = time.time() - 7 * 86400
        scraper._update_cache(STARTS_CACHE_KEY, {
            k: v for k, v in starts.items() if v[1] >= week and (k in listed or v[0] >= week)})
        if lookups:   # the event count is logged by the source
            logger.debug('[free_events] %s: %d start lookup(s)', self.name, lookups)
        return out

    def resolve(self, scraper, ref: str) -> str:
        return resolve_video(ref, self.name)


# Title rules were written against each channel's Streams tab on 2026-12-18.
CHANNELS = [
    YouTubeChannel(
        'wsl', 'World Surf League', '@WSL',
        # One stream per language: keep the English one. Re-airs are recordings.
        include=r'\bLIVE\b', exclude=r'AO VIVO|EN VIVO|EN DIRECTO|\bRE-?AIR\b|PREVIOUSLY RECORDED|REPLAY|HIGHLIGHTS',
        strip=r'^\s*(WATCH\s+)?LIVE\s*[:\-|]?\s*', hours=8, sport='Surfing', league='WSL', category='Sports',
    ),
    YouTubeChannel(
        'worldathletics', 'World Athletics', '@WorldAthletics',
        include=r'^\s*Livestream\b', strip=r'^\s*Livestream\s*\|\s*',
        hours=4, sport='Track and Field', league='World Athletics', category='Sports',
    ),
    YouTubeChannel(
        'nasa', 'NASA', '@NASA',
        # The two ISS views are 24/7 streams, not events.
        exclude=r'International Space Station \(Official NASA Stream\)|24/7',
        hours=2, category='Science',
    ),
    YouTubeChannel(
        'nasaspaceflight', 'NASASpaceflight', '@NASASpaceflight',
        # Starbase/Space Coast/McGregor cams are 24/7.
        exclude=r'24/7', strip=r'\s*-\s*LIVE\s*$', hours=3, category='Science',
    ),
]
