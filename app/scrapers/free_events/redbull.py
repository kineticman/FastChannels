"""Red Bull TV live events: contests and races Red Bull streams free on
redbull.tv (Pro Climbing League, Red Bull Batalla, Premier Padel, King of the
Air, Natural Selection, ...). Red Bull TV's linear channels are in Free
Networks (free_networks/redbull.py); this is the one-off events.

No login. tv-api.redbull.com is the open JSON API behind redbull.tv/en/events:
- products/v5.3/rbtv/en/us/calendar lists the calendar's collections
  (Featured, Upcoming live events, Past live events);
- collections/v5.3/... gives the event cards (event-profiles, with start_time);
- collections/v5.3/.../<event rrn>:live_programs is the event's schedule: one
  live-videos rrn per stream (an event can have several, e.g. a group stage at
  13:00 and finals at 18:30), each with a start_time but no end time;
- products/dynamic/v5.2/.../<live rrn> is a stream's current state (badges,
  playable).

Stream: play.redbull.com/main/v1/rbtv/en/us/personal_computer/http/<live
rrn>.m3u8 (the master the web player loads; clear fMP4 HLS up to 1080p60,
ads are client-side IMA only). Before the stream is set up it answers 404
"No rbtv destination found"; after the event it serves the replay.

Upcoming streams have show_time false: the start is Red Bull's published
time, which can move. "Time TBA" streams (waiting-period events such as
Nazaré big wave surfing, which runs only when the swell comes) are left out
until they are live. Streams with content_entitlements are not free and are
left out. Checked 2026-12-22: 7 upcoming events, the next on 2027-01-23;
about 2 to 4 events a week in season (96 past events listed).
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from ._common import UA, Event, EventNetwork, EventNotUp, PartialList, last_good_events

logger = logging.getLogger(__name__)

_API = 'https://tv-api.redbull.com'
_CALENDAR = _API + '/products/v5.3/rbtv/en/us/calendar'
_COLLECTION = _API + '/collections/v5.3/rbtv/en/us/{}'
_PRODUCT = _API + '/products/v5.3/rbtv/en/us/{}'
_DYNAMIC = _API + '/products/dynamic/v5.2/rbtv/en/us/{}'
_PLAY = 'https://play.redbull.com/main/v1/rbtv/en/us/personal_computer/http/{}.m3u8'
_LIVE_RRN = 'rrn:content:live-videos:'
_LOGO = ('https://res.cloudinary.com/hhhkasdw4/image/upload/f_png,w_400/'
         'streaming-platform/smarttv/rbtv/logos/logo.svg')
# No end times upstream: a stream runs until the event's next stream starts,
# capped here, or this long when it is the last.
_STREAM_LENGTH = timedelta(hours=3)
_MAX_STREAM_LENGTH = timedelta(hours=6)
_LIVE_EXTENSION = timedelta(minutes=45)
# Event cards are read for streams only when the event is this close.
_EVENT_HORIZON = timedelta(days=3)
_HEADERS = {'User-Agent': UA, 'Accept': 'application/json'}
_TIMEOUT = 20


def _time(value) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None


def _badges(card: dict) -> set[str]:
    return {str(b.get('type') or '') for b in card.get('badges') or []}


def is_live(card: dict) -> bool:
    """Red Bull marks a stream that is on now with a live badge; a playable
    stream with no replay or past badge is live too."""
    badges = _badges(card)
    if badges & {'replay_available', 'past_event', 'replay'}:
        return False
    return any('live' in b for b in badges) or bool(card.get('playable'))


def _art(card: dict) -> str | None:
    url = ((card.get('media_resources') or {}).get('rbtv_display_art_landscape') or {}).get('url')
    return url.replace('{im}', 'im:i:w_1280') if url else None


def stream_title(program: dict, event: dict) -> str:
    """ "Pro Climbing League 2027: Berlin – Group Stage" from the stream card
    ("Berlin – Group Stage livestream", subheading "Pro Climbing League 2027")."""
    title = str(program.get('title') or '').strip()
    if title.lower().endswith(' livestream'):
        title = title[:-len(' livestream')].strip()
    series = str(program.get('subheading') or event.get('title') or '').strip()
    if not title:
        return series or 'Red Bull TV live event'
    if series and series.split(' 20')[0].lower() not in title.lower():
        return f'{series}: {title}'
    return title


def build_events(event: dict, programs: list[dict], tags: list[str], now: datetime) -> list[Event]:
    """One Event per free stream of an event that is live or still to come."""
    timed = []
    for p in programs:
        pid = str(p.get('id') or '')
        if not pid.startswith(_LIVE_RRN) or p.get('content_entitlements'):
            continue
        live = is_live(p)
        if 'time_tba' in _badges(p) and not live:
            continue
        start = _time(p.get('start_time'))
        if start:
            timed.append((start, pid, p, live))
    timed.sort(key=lambda t: t[0])
    out = []
    for i, (start, pid, p, live) in enumerate(timed):
        nxt = next((t[0] for t in timed[i + 1:] if t[0] > start), None)
        end = min(nxt, start + _MAX_STREAM_LENGTH) if nxt else start + _STREAM_LENGTH
        if live and end <= now:
            end = now + _LIVE_EXTENSION
        if end <= now:
            continue
        where = str(event.get('subheading') or '').strip()
        desc = str(p.get('long_description') or p.get('short_description') or '').strip()
        out.append(Event(
            id=pid.removeprefix(_LIVE_RRN), title=stream_title(p, event), start=start, end=end, ref=pid,
            league=str(event.get('title') or '').strip() or None,
            sport=tags[0] if tags else None, category='Sports', logo=_LOGO,
            poster=_art(p) or _art(event) or _LOGO,
            description=' '.join(x for x in (desc, f'({where})' if where else '',
                                             'Free on Red Bull TV.') if x),
            live=live,
        ))
    return out


class RedBullEvents(EventNetwork):
    key = 'redbull_events'
    name = 'Red Bull TV Events'
    refresh_minutes = 60
    description = 'Live contests and races Red Bull streams free on Red Bull TV.'

    def _get(self, scraper, url: str) -> dict:
        r = scraper.session.get(url, timeout=_TIMEOUT, headers=_HEADERS)
        r.raise_for_status()
        return r.json()

    def _upcoming_events(self, scraper) -> list[dict]:
        """Event cards from the calendar's collections, past events left out."""
        cal = self._get(scraper, _CALENDAR)
        seen, out = set(), []
        for col in cal.get('collections') or []:
            data = self._get(scraper, _COLLECTION.format(col.get('id')))
            if 'past' in str(data.get('label') or '').lower():
                continue
            for card in data.get('cards') or []:
                eid = card.get('id')
                if eid and eid not in seen and 'past_event' not in _badges(card):
                    seen.add(eid)
                    out.append(card)
        return out

    def events(self, scraper) -> list[Event]:
        now = datetime.now(timezone.utc)
        out, kept, partial = [], [], False
        for card in self._upcoming_events(scraper):
            start, end = _time(card.get('start_time')), _time(card.get('end_time'))
            if start and start > now + _EVENT_HORIZON:
                continue
            if end and end < now:
                continue
            # Waiting-period events ("Time TBA", spanning months) are read
            # every refresh: their stream appears only when they go on.
            try:
                programs = self._get(scraper, _COLLECTION.format(f"{card['id']}:live_programs")).get('cards') or []
            except Exception as exc:
                logger.warning('[free_events] Red Bull TV: %s schedule failed: %s', card.get('title'), exc)
                # Leaving a live event out would hide its channel at once.
                partial = True
                title = str(card.get('title') or '').strip()
                kept.extend(e for e in last_good_events(scraper, self.key)
                            if title and e.league == title and e.end > now)
                continue
            tags: list[str] = []
            if programs:
                try:
                    tags = [str(t) for t in self._get(scraper, _PRODUCT.format(card['id'])).get('tags') or []]
                except Exception:
                    pass
            out.extend(build_events(card, programs, tags, now))
        logger.debug('[free_events] Red Bull TV: %d stream(s)', len(out))
        if partial:
            return PartialList({e.id: e for e in kept + out}.values())
        return out

    def resolve(self, scraper, ref: str) -> str:
        if not ref.startswith(_LIVE_RRN):
            raise EventNotUp('Red Bull TV: unknown stream')
        url = _PLAY.format(ref)
        r = scraper.session.get(url, timeout=_TIMEOUT, headers={'User-Agent': UA})
        if r.status_code == 404:
            raise EventNotUp("Red Bull TV: the stream isn't up yet")
        r.raise_for_status()
        return url
