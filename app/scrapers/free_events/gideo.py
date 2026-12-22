"""Gideo (Streamotor) Web TV accounts: free live games on a conference's own
OTT site, e.g. SWAC TV (tv.swac.org).

The Web TV app reads a public legacy API, no sign-in:

  ott.gideo.video/api/legacy?cmd=getSettings&domain=<site>
    → {accountId, hasSignin, hasPPV, hasSubscriptions, ...}
  ?cmd=getCategoryChildren&AccountID=<acct>&CategoryID=        (root, XML)
    → <category id> FEATURED / LIVE & UPCOMING / RECENTLY LIVE / ...
  ?cmd=getCategoryChildren&AccountID=<acct>&CategoryID=<id>     (XML)
    → <video id><title>Men's Basketball (12/28/26) SU New Orleans vs Southern
      </title><golivetime>2026-12-28T19:55:00Z</golivetime><description>
      December 28, 2026 | 2:00 PM CT\\n\\nLIVE on SWAC TV from ...</description>
      <fhdimage> (matchup art) ...
  ?cmd=getVideoUrls&accountId=<acct>&videoId=<id>   (JSON; params case-sensitive)
    → {urls: [{url, streamFormat: "hls"}]}

golivetime is set only for the nearest games, five minutes before the start;
later ones carry 1970-01-01. The description's first line has the real start
with its time zone, so that is used first.

Streams are clear HLS on live.gideo.video / live-vod.gideo.video, CORS *.
A game's URL points at one of a shared pool of encoders (live13, live24) and
changes as the game nears (to a livedvr/... URL that starts at the game), so
it is looked up at tune time. Before the game the encoder may be carrying
something else entirely, so a tune earlier than _EARLY_MINUTES before the
start answers "not started" rather than trusting a playlist that answers.

A game may move from LIVE & UPCOMING to RECENTLY LIVE once it's on, so both
lists are read; a recently-live game is kept until its estimated end.
Checked 2026-12-22 against SWAC TV (no live game that day).
"""
from __future__ import annotations

import logging
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ..nsn import league_for, sport_and_gender
from ._common import UA, Event, EventNetwork, EventNotUp

logger = logging.getLogger(__name__)

_API = 'https://ott.gideo.video/api/legacy'
_EARLY_MINUTES = 10
_DEFAULT_HOURS = 2.5
_SPORT_HOURS = {'Basketball': 2.25, 'Football': 3.5, 'Volleyball': 2.0, 'Soccer': 2.25,
                'Baseball': 3.0, 'Softball': 2.5}
_ZONES = {'ET': 'America/New_York', 'EST': 'America/New_York', 'EDT': 'America/New_York',
          'CT': 'America/Chicago', 'CST': 'America/Chicago', 'CDT': 'America/Chicago',
          'MT': 'America/Denver', 'MST': 'America/Denver', 'MDT': 'America/Denver',
          'PT': 'America/Los_Angeles', 'PST': 'America/Los_Angeles', 'PDT': 'America/Los_Angeles'}
# "December 28, 2026 | 2:00 PM CT"
_DESC_START_RE = re.compile(
    r'([A-Z][a-z]+ \d{1,2}, \d{4})\s*\|\s*(\d{1,2}:\d{2}\s*[AP]M)\s*([A-Z]{2,3})\b')
# "Men's Basketball (12/28/26) SU New Orleans vs Southern"
_TITLE_RE = re.compile(r'^(?P<sport>[^()]+?)\s*\((?P<date>\d{1,2}/\d{1,2}/\d{2,4})\)\s*(?P<matchup>.+)$')
_CATEGORY_ATTR = '_gideo_categories'      # {account: (monotonic, {title: id})} on the scraper


def _text(el, tag: str) -> str:
    return ' '.join(str(el.findtext(tag) or '').split())


def _start(video) -> datetime | None:
    """The start from the description's first line, else golivetime + 5 min."""
    m = _DESC_START_RE.search(video.findtext('description') or '')
    if m:
        zone = _ZONES.get(m.group(3))
        if zone:
            try:
                local = datetime.strptime(f'{m.group(1)} {m.group(2).replace(" ", "")}',
                                          '%B %d, %Y %I:%M%p')
                return local.replace(tzinfo=ZoneInfo(zone)).astimezone(timezone.utc)
            except ValueError:
                pass
    raw = (video.findtext('golivetime') or '').strip()
    try:
        go = datetime.fromisoformat(raw.replace('Z', '+00:00'))
    except ValueError:
        return None
    return go + timedelta(minutes=5) if go.year > 2000 else None


def _venue(video) -> str:
    """'LIVE on SWAC TV from F.G. Clark Activity Center | Baton Rouge, Louisiana'."""
    for line in (video.findtext('description') or '').splitlines():
        line = ' '.join(line.split())
        if line and not _DESC_START_RE.search(line):
            return line
    return ''


class GideoAccount(EventNetwork):
    # Schedules are set weeks ahead; game days are fetched every scrape anyway.
    refresh_minutes = 120

    def __init__(self, key: str, name: str, account: str, logo: str | None = None,
                 description: str = ''):
        self.key, self.name, self.account, self.logo = key, name, account, logo
        self.description = description

    # ── API ──

    def _get(self, scraper, **params):
        r = scraper.session.get(_API, params=params, timeout=20,
                                headers={'User-Agent': UA, 'Accept': '*/*'})
        r.raise_for_status()
        return r

    def _categories(self, scraper) -> dict[str, str]:
        """{upper-case title: category id} of the account's top level."""
        hit = (getattr(scraper, _CATEGORY_ATTR, None) or {}).get(self.account)
        if hit and time.monotonic() - hit[0] < 600:
            return hit[1]
        root = ET.fromstring(self._get(scraper, cmd='getCategoryChildren', AccountID=self.account,
                                       CategoryID='').content)
        cats = {_text(c, 'title').upper(): c.get('id') for c in root.findall('category') if c.get('id')}
        store = getattr(scraper, _CATEGORY_ATTR, None) or {}
        store[self.account] = (time.monotonic(), cats)
        setattr(scraper, _CATEGORY_ATTR, store)
        return cats

    def _videos(self, scraper, category_id: str) -> list:
        root = ET.fromstring(self._get(scraper, cmd='getCategoryChildren', AccountID=self.account,
                                       CategoryID=category_id).content)
        return root.findall('video')

    # ── schedule ──

    def events(self, scraper) -> list[Event]:
        cats = self._categories(scraper)
        upcoming = next((cid for t, cid in cats.items() if 'LIVE' in t and 'UPCOMING' in t), None)
        recent = next((cid for t, cid in cats.items() if 'RECENTLY' in t and 'LIVE' in t), None)
        if not upcoming:
            raise RuntimeError(f'{self.name}: no "Live & Upcoming" category')
        now = datetime.now(timezone.utc)
        out: dict[str, Event] = {}
        skipped = 0
        for cid in filter(None, (upcoming, recent)):
            for v in self._videos(scraper, cid):
                vid = v.get('id') or ''
                if not vid or vid in out or _text(v, 'live') != '1':
                    continue
                start = _start(v)
                if not start:
                    skipped += 1
                    continue
                raw_title = _text(v, 'title').replace('\u2019', "'")
                m = _TITLE_RE.match(raw_title)
                section = m.group('sport') if m else ''
                matchup = m.group('matchup') if m else raw_title
                b = {'section_title': section, 'site_title': ''}
                sport, _ = sport_and_gender(b)
                end = start + timedelta(hours=_SPORT_HOURS.get(sport, _DEFAULT_HOURS))
                if end <= now:
                    continue
                venue = _venue(v)
                out[vid] = Event(
                    id=vid, title=matchup, start=start, end=end,
                    ref=f'{vid}:{int(start.timestamp())}',
                    league=league_for(b) if section else 'NCAA', sport=sport,
                    category='Sports', logo=self.logo,
                    poster=_text(v, 'fhdimage') or _text(v, 'image') or self.logo,
                    description=' '.join(x for x in (section and f'{section}.', venue) if x) or None,
                    live=start <= now < end,
                )
        if skipped:
            logger.debug('[free_events] %s: %d game(s) without a start time left out', self.name, skipped)
        return list(out.values())

    # ── playback ──

    def resolve(self, scraper, ref: str) -> str:
        vid, _, start = ref.partition(':')
        if start.isdigit() and time.time() < int(start) - _EARLY_MINUTES * 60:
            # The shared encoder may be showing another game until then.
            raise EventNotUp(f"{self.name}: the game hasn't started yet")
        data = self._get(scraper, cmd='getVideoUrls', accountId=self.account, videoId=vid).json() or {}
        urls = [u for u in data.get('urls') or [] if u.get('url') or u.get('http')]
        hls = [u for u in urls if str(u.get('streamFormat') or '').lower() == 'hls'] or urls
        if not hls:
            raise EventNotUp(f'{self.name}: no stream for this game yet')
        return hls[0].get('url') or hls[0].get('http')


ACCOUNTS = [
    GideoAccount('swac', 'SWAC TV', 'Southwestern-Athletic-Conference',
                 logo='https://tv.swac.org/webtv-assets/social-icon.png',
                 description='Southwestern Athletic Conference games on SWAC TV (tv.swac.org).'),
]
