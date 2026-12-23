"""Shared pieces for Free Events networks.

A network module subclasses EventNetwork and returns Event records from
events(); the source turns each into a temporary event channel. A network's
resolve() turns the ref it gave an event into a playable URL at tune time.
"""
from __future__ import annotations

import unicodedata
from dataclasses import dataclass, field
from datetime import datetime

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/140.0 Safari/537.36')


class EventNotUp(RuntimeError):
    """The event has no stream yet (not started, or not listed yet). Playback
    answers 503; it is not a dead stream, so the channel is never disabled."""


@dataclass
class Event:
    id: str                 # stable per network; the channel id is "<network>.<id>"
    title: str              # the matchup, e.g. "Vancouver Goldeneyes at Detroit Clutch"
    start: datetime
    end: datetime           # estimated end; the source keeps a live event going past it
    ref: str                # what resolve() gets back
    league: str | None = None
    sport: str | None = None
    category: str | None = None   # channel category; Sports when sport is set
    logo: str | None = None
    poster: str | None = None
    description: str | None = None
    live: bool = False      # upstream says it is on now
    tags: list[str] = field(default_factory=list)
    # The same event on another network ("<network>.<id>"): left out there,
    # so one event gets one channel.
    same_as: list[str] = field(default_factory=list)


# The source's cache of each network's last good fetch:
# {network key: {'at': epoch, 'events': [event dicts], 'retry': bool}}.
LAST_GOOD_CACHE_KEY = 'free_events_last_good'


class PartialList(list):
    """events() result with some of the schedule missing after a failed
    request: used as it is, but fetched again on the next scrape instead of
    after refresh_minutes."""


def event_from_dict(d: dict) -> Event:
    return Event(**{**d, 'start': datetime.fromisoformat(d['start']),
                    'end': datetime.fromisoformat(d['end'])})


def last_good_events(scraper, key: str) -> list[Event]:
    """A network's events from its last good fetch."""
    kept = (scraper.cache.get(LAST_GOOD_CACHE_KEY) or {}).get(key) or {}
    return [event_from_dict(d) for d in kept.get('events') or []]


class EventNetwork:
    key = ''
    name = ''
    description = ''
    # Minutes between schedule fetches. The source scrapes every 30 minutes;
    # a network with a slower schedule reuses its last list in between,
    # except while one of its events is live or starts soon (see the source's
    # _BUSY_WINDOW), when it is fetched every scrape.
    refresh_minutes = 30
    # False: the network starts unticked; the user opts in (the Hudl
    # conferences, of which there are dozens).
    default_on = True
    # Heading the network is listed under on the source card's checklist,
    # and its name there (defaults to name).
    group = 'Networks'
    label = ''
    title = ''   # hover text / search terms on the checklist

    def events(self, scraper) -> list[Event]:
        raise NotImplementedError

    def resolve(self, scraper, ref: str) -> str:
        raise NotImplementedError


def norm(text: str | None) -> str:
    """Casefolded, accents dropped, spaces collapsed: "Montréal" → "montreal"."""
    s = unicodedata.normalize('NFKD', str(text or ''))
    s = ''.join(c for c in s if not unicodedata.combining(c))
    return ' '.join(s.casefold().split())
