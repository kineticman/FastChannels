"""NASA+ live coverage: launches, spacewalks, dockings, briefings.

NASA+ (plus.nasa.gov) is WordPress; its scheduled videos are a public REST
type, each with the event's start and end (epoch seconds; the end is NASA's
estimate until it airs, then the real one), its own HLS stream on NASA's
Akamai, and usually the same event on NASA's YouTube channel:

  /wp-json/wp/v2/scheduled_video → meta {video-url, youtube-url,
                                         first_aired_date, end_aired_date}

The HLS URL answers 404 ("Stream not found") until coverage starts, and
once it ends NASA keeps serving the recording (#EXT-X-ENDLIST on the media
playlists) at the same URL, so "up" means a live playlist. A tune first
checks that; while it is down the YouTube copy is tried, and
otherwise the tune answers "not started". An event's YouTube copy is named
in Event.same_as so the NASA YouTube network doesn't list it twice.
"""
from __future__ import annotations

import html
import logging
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urljoin

from ._common import UA, Event, EventNetwork, EventNotUp
from .youtube import resolve_video, youtube_id_from_url as youtube_id

logger = logging.getLogger(__name__)

_API = 'https://plus.nasa.gov/wp-json/wp/v2/scheduled_video'
_FIELDS = 'id,title,content,meta,_links,_embedded'
LOGO = 'https://plus.nasa.gov/wp-content/uploads/2023/03/nasa-png-placeholder.png'
# Coverage still up after NASA's end time (a spacewalk running long) keeps
# its channel going this much longer per scrape.
_LIVE_EXTENSION = timedelta(minutes=45)
_OVERRUN_WINDOW = timedelta(hours=2)


def _text(rendered: str | None) -> str:
    t = re.sub(r'<[^>]+>', ' ', rendered or '')
    return ' '.join(html.unescape(t).split())


def _epoch(v) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(v), timezone.utc) if v else None
    except (TypeError, ValueError):
        return None


class NASAPlus(EventNetwork):
    key = 'nasaplus'
    name = 'NASA+'
    # Launches slip, so hourly; within 3h of a start it is every scrape.
    refresh_minutes = 60
    description = 'NASA mission coverage: launches, spacewalks, dockings, briefings.'

    def _get(self, scraper, url: str, **params):
        r = scraper.session.get(url, params=params or None, timeout=20,
                                headers={'User-Agent': UA})
        r.raise_for_status()
        return r.json()

    def _stream_up(self, scraper, url: str) -> bool:
        """True while the HLS URL is live: a playlist with no #EXT-X-ENDLIST.

        The master never carries ENDLIST, so drill into its first variant.
        """
        try:
            r = scraper.session.get(url, timeout=10, headers={'User-Agent': UA})
            text = r.text
            if r.status_code != 200 or '#EXTM3U' not in text[:200]:
                return False
            if '#EXT-X-STREAM-INF' in text:
                variant = next((ln.strip() for ln in text.splitlines()
                                if ln.strip() and not ln.startswith('#')), None)
                if not variant:
                    return False
                rv = scraper.session.get(urljoin(r.url, variant), timeout=10,
                                         headers={'User-Agent': UA})
                if rv.status_code != 200:
                    return False
                text = rv.text
            return '#EXT-X-ENDLIST' not in text
        except Exception:
            return False

    def events(self, scraper) -> list[Event]:
        now = datetime.now(timezone.utc)
        posts = self._get(scraper, _API, per_page=20, _fields=_FIELDS,
                          _embed='wp:featuredmedia') or []
        out = []
        for p in posts:
            meta = p.get('meta') or {}
            start, end = _epoch(meta.get('first_aired_date')), _epoch(meta.get('end_aired_date'))
            hls = (meta.get('video-url') or '').strip()
            if not start or not hls or not p.get('id'):
                continue
            end = end if end and end > start else start + timedelta(hours=2)
            if end <= now and now - end < _OVERRUN_WINDOW and self._stream_up(scraper, hls):
                end = now + _LIVE_EXTENSION
            if end <= now:
                continue
            yt = youtube_id(meta.get('youtube-url'))
            media = ((p.get('_embedded') or {}).get('wp:featuredmedia') or [{}])[0] or {}
            desc = _text((p.get('content') or {}).get('rendered'))
            out.append(Event(
                id=str(p['id']), title=_text((p.get('title') or {}).get('rendered')),
                start=start, end=end, ref=str(p['id']), category='Science',
                logo=LOGO, poster=media.get('source_url'),
                description=(f'{desc} ' if desc else '') + 'Live on NASA+.',
                live=start <= now < end,
                same_as=[f'nasa.{yt}'] if yt else [],
            ))
        logger.debug('[free_events] NASA+: %d event(s)', len(out))
        return out

    def resolve(self, scraper, ref: str) -> str:
        # Re-read the post: NASA can swap the stream or add the YouTube copy late.
        meta = (self._get(scraper, f'{_API}/{ref}', _fields='meta') or {}).get('meta') or {}
        hls = (meta.get('video-url') or '').strip()
        if hls and self._stream_up(scraper, hls):
            return hls
        yt = youtube_id(meta.get('youtube-url'))
        if yt:
            return resolve_video(yt, 'NASA+')   # EventNotUp while it isn't live either
        raise EventNotUp("NASA+: coverage hasn't started")
