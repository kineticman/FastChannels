"""Nexstar Plus streams and program guides.

The live players come from the stations' public WordPress pages. PIX11+ has a
Lura schedule feed; WGN+ and KTLA+ publish recurring schedules on their sites.
"""
from __future__ import annotations

import html
import json
import re
from datetime import datetime, time, timedelta
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import requests

from ._common import ANVATO_ACCESS_KEY, Network, NetChannel, from_epoch, logger, program

_LURA_API = 'https://tkx.mp.lura.live/rest/v2/mcp/video/{}'
_LURA_FEED = 'https://feed.mp.lura.live/v3/feed/{}'
_FEED_PAGE_SIZE = 100
_GUIDE_DAYS = 7
# The KTLA+ original-show cards give start times only; shows run back to back
# (2 PM, 3 PM, 4 PM on Saturdays), so assume an hour unless the next one starts first.
_KTLA_CARD_MINUTES = 60
_PLAYER_RE = re.compile(r'data-nexstar-video="([^"]+)"')
_JSONP_RE = re.compile(r'^[^(]*\((.*)\)\s*;?\s*$', re.S)
_ID_RE = re.compile(r'[A-Za-z0-9_-]+')
_FEED_ID_RE = re.compile(r'\bfeedid=([A-Za-z0-9_-]+)', re.I)
_LI_RE = re.compile(r'<li\b[^>]*>(.*?)</li>', re.I | re.S)
_TIME_RANGE_RE = re.compile(
    r'(?P<sh>\d{1,2})(?::(?P<sm>\d{2}))?\s*(?P<sa>[ap])?\s*[-–]\s*'
    r'(?P<eh>\d{1,2})(?::(?P<em>\d{2}))?\s*(?P<ea>[ap])\b', re.I)
_KTLA_RANGE_RE = re.compile(
    r'(?P<sh>\d{1,2})(?::(?P<sm>\d{2}))?\s*(?P<sa>AM|PM)\s*[–-]\s*'
    r'(?P<eh>\d{1,2})(?::(?P<em>\d{2}))?\s*(?P<ea>AM|PM)\b', re.I)
_KTLA_ROW_RE = re.compile(
    r'<div\b[^>]*class=["\'][^"\']*\bktla-flex-row\b[^"\']*["\'][^>]*>\s*'
    r'<div\b[^>]*>(?P<time>.*?)</div>\s*'
    r'<div\b[^>]*>(?P<title>.*?)</div>\s*</div>', re.I | re.S)
_KTLA_CARD_RE = re.compile(
    r'<h3\b[^>]*>(?P<title>(?:(?!<h3|</h3).)*)</h3>\s*<p\b[^>]*>(?P<when>[^<]*@[^<]*)</p>', re.I | re.S)
_IMG_SRC_RE = re.compile(r'<img\b[^>]*?\bsrc=["\']([^"\']+)["\']', re.I)
_KTLA_MIDNIGHT_RE = re.compile(
    r'\bmidnight\s+(mondays?|tuesdays?|wednesdays?|thursdays?|fridays?|saturdays?|sundays?)\b', re.I)
_KTLA_START_RE = re.compile(r'(\d{1,2})(?::(\d{2}))?\s*([ap])\.?m\b', re.I)
_DAY_RE = re.compile(r'\b(mondays?|tuesdays?|wednesdays?|thursdays?|fridays?|saturdays?|sundays?)\b', re.I)
_DAY_RANGE_RE = re.compile(
    r'\b(mondays?|tuesdays?|wednesdays?|thursdays?|fridays?|saturdays?|sundays?)\s*[-–]\s*'
    r'(mondays?|tuesdays?|wednesdays?|thursdays?|fridays?|saturdays?|sundays?)\b', re.I)
_DATE_RE = re.compile(
    r'\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
    r'(\d{1,2})(?:st|nd|rd|th)?\b', re.I)
_WEEKDAY_RE = re.compile(
    r'\b(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+', re.I)
_MONTHS = {name.lower(): number for number, name in enumerate(
    ('January', 'February', 'March', 'April', 'May', 'June', 'July', 'August',
     'September', 'October', 'November', 'December'), 1)}
_DAY_NUM = {'mon': 0, 'tue': 1, 'wed': 2, 'thu': 3, 'fri': 4, 'sat': 5, 'sun': 6}

# Station ID -> Plus branding, site pages and local time zone.
_STATIONS = {
    'wgn': {
        'name': 'WGN+', 'host': 'wgntv.com', 'live_slug': 'live-streaming',
        'guide_slug': 'wgn-news-live-stream-schedule',
        'logo': 'https://wgntv.com/wp-content/uploads/sites/5/2018/11/wgn_splash_1280x720.png?strip=1',
        'timezone': ZoneInfo('America/Chicago'),
    },
    'ktla': {
        'name': 'KTLA+', 'host': 'ktla.com', 'live_slug': 'live-streaming',
        'guide_slug': 'watch-ktla-on-roku-apple-tv-amazon-fire-tv',
        'logo': 'https://ktla.com/wp-content/uploads/sites/4/2026/01/KTLA-5-SOCIA-BAN_KTLA-5-SOCIAL-BAN_SET_2056x1440.png?strip=1',
        'timezone': ZoneInfo('America/Los_Angeles'),
    },
    'wpix': {
        'name': 'PIX11+', 'host': 'pix11.com', 'live_slug': 'live',
        'guide_slug': 'live',
        'logo': 'https://pix11.com/wp-content/uploads/sites/25/2023/08/pix11logo.png?strip=1',
        'timezone': ZoneInfo('America/New_York'),
    },
}


def _plain_text(value):
    return re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', value or ''))).strip()


def _wordpress_page(s, host, slug):
    response = s.get(f'https://{host}/wp-json/wp/v2/pages', params={'slug': slug})
    if not response:
        return None
    try:
        pages = response.json()
    except (TypeError, ValueError):
        return None
    if not isinstance(pages, list) or not pages or not isinstance(pages[0], dict):
        return None
    content = pages[0].get('content') or {}
    return content.get('rendered') if isinstance(content, dict) else None


def _find_player(rendered, station_id):
    for match in _PLAYER_RE.finditer(rendered or ''):
        try:
            player = json.loads(html.unescape(match.group(1)))
        except (TypeError, ValueError):
            continue
        if not isinstance(player, dict) or player.get('provider') != 'anvato':
            continue
        attributes = player.get('attributes') or {}
        if attributes.get('type') != 'live':
            continue
        player_station = attributes.get('station')
        if player_station and str(player_station).lower() != station_id:
            continue
        return player
    return None


def _parse_jsonp(body):
    match = _JSONP_RE.search(body.strip())
    try:
        data = json.loads(match.group(1) if match else body)
    except ValueError as exc:
        raise RuntimeError('invalid Lura response') from exc
    if not isinstance(data, dict):
        raise RuntimeError('unexpected Lura response')
    return data


def _day_numbers(text):
    text = (text or '').lower()
    if 'biweekly' in text:
        return set()
    if 'weekdays' in text or 'weeknights' in text:
        return set(range(5))
    if 'weekends' in text:
        return {5, 6}

    days = set()
    ranges = list(_DAY_RANGE_RE.finditer(text))
    for match in ranges:
        first = _DAY_NUM[match.group(1)[:3]]
        last = _DAY_NUM[match.group(2)[:3]]
        day = first
        while True:
            days.add(day)
            if day == last:
                break
            day = (day + 1) % 7
    for match in _DAY_RE.finditer(text):
        if any(start <= match.start() < end for start, end in (m.span() for m in ranges)):
            continue
        days.add(_DAY_NUM[match.group(1)[:3]])
    return days


def _clock_minutes(hour, minute, suffix):
    hour = int(hour) % 12
    if suffix[:1].lower() == 'p':
        hour += 12
    return hour * 60 + int(minute or 0)


def _range_minutes(match):
    """Return (start, end) minutes for a matched time range.

    When the start has no am/pm ("11-1p", "10-12a"), try both meridiems and
    keep the one giving the shorter duration, so the range doesn't wrap wrongly.
    """
    suffix = match.group('ea')[:1].lower()
    end = _clock_minutes(match.group('eh'), match.group('em'), suffix)
    start_suffix = match.group('sa')
    candidates = [start_suffix] if start_suffix else ['a', 'p']
    best = None
    for cand in candidates:
        start = _clock_minutes(match.group('sh'), match.group('sm'), cand)
        duration = (end - start) % (24 * 60) or 24 * 60
        if best is None or duration < best[0]:
            best = (duration, start)
    duration, start = best
    return start, start + duration


def _time_ranges(text, pattern=_TIME_RANGE_RE):
    return [_range_minutes(match) for match in pattern.finditer(text)]


def _recurring_slots(text):
    # "Biweekly" shows give no way to tell which weeks they air, and the word
    # covers the rest of the list ("Biweekly Sundays 6-6:30a & Fridays 8:30-9p"),
    # so listing them every week would be wrong. Leave them out.
    if 'biweekly' in (text or '').lower():
        return []
    slots, days, previous = [], set(), 0
    for match in _TIME_RANGE_RE.finditer(text):
        found_days = _day_numbers(text[previous:match.start()])
        if found_days:
            days = found_days
        if days:
            start, end = _range_minutes(match)
            slots.append((set(days), start, end))
        previous = match.end()
    return slots


def _schedule_date(text, today):
    match = _DATE_RE.search(text or '')
    if not match:
        return None
    # The schedule gives no year: take the one that puts the date nearest today,
    # so "Dec 30" read on Jan 2 is last month and "Jan 2" read on Dec 30 is next.
    month, day = _MONTHS[match.group(1).lower()], int(match.group(2))
    candidates = []
    for year in (today.year - 1, today.year, today.year + 1):
        try:
            candidates.append(datetime(year, month, day).date())
        except ValueError:
            continue
    if not candidates:
        return None
    result = min(candidates, key=lambda d: abs((d - today).days))
    weekday = _WEEKDAY_RE.search(text)
    if weekday and result.weekday() != _DAY_NUM[weekday.group(1)[:3].lower()]:
        return None
    return result


def _append_program(out, seen, channel_id, title, day, start_minute, end_minute, zone, description=None, poster_url=None):
    start = datetime.combine(day, time(start_minute // 60 % 24, start_minute % 60), tzinfo=zone)
    end_day = day + timedelta(days=end_minute // (24 * 60))
    end = datetime.combine(end_day, time(end_minute // 60 % 24, end_minute % 60), tzinfo=zone)
    identity = (title, start)
    if identity in seen:
        return
    item = program(channel_id, title, start, end, description=description, poster_url=poster_url)
    if item:
        seen.add(identity)
        out.append(item)


def _within_guide(day, today):
    return 0 <= (day - today).days < _GUIDE_DAYS


def _wgn_programs(s):
    station = _STATIONS['wgn']
    body = _wordpress_page(s, station['host'], station['guide_slug'])
    if not body:
        return None
    zone = station['timezone']
    today = datetime.now(zone).date()
    recurring, exclusions, overrides, dated = [], {}, set(), []

    for raw in _LI_RE.findall(body):
        line = _plain_text(raw)
        title, separator, schedule = line.partition('|')
        if not separator:
            continue
        title, schedule = title.strip(), schedule.strip()
        main = re.split(r'\s*\(', schedule, maxsplit=1)[0].strip()
        main_date = _schedule_date(main, today)
        if main_date:
            for start, end in _time_ranges(main):
                dated.append((title, main_date, start, end))
        else:
            recurring.extend((title, days, start, end)
                             for days, start, end in _recurring_slots(main))

        for note in re.findall(r'\(([^)]*)\)', schedule):
            if note.lower().startswith('encores:'):
                encore = note.split(':', 1)[1]
                recurring.extend((title, days, start, end)
                                 for days, start, end in _recurring_slots(encore))
                continue
            note_date = _schedule_date(note, today)
            if 'preempted' in note.lower():
                if 'thru' in note.lower() or 'through' in note.lower():
                    end_date = note_date
                    weekdays = _day_numbers(re.split(r'\b(?:thru|through)\b', note, flags=re.I)[0])
                    if end_date and weekdays:
                        for offset in range(max(0, (end_date - today).days + 1)):
                            day = today + timedelta(days=offset)
                            if day.weekday() in weekdays:
                                exclusions.setdefault(title, set()).add(day)
                elif note_date:
                    exclusions.setdefault(title, set()).add(note_date)
                continue
            if note_date:
                ranges = _time_ranges(note)
                for start, end in ranges:
                    overrides.add((title, note_date))
                    dated.append((title, note_date, start, end))

    out, seen = [], set()
    for offset in range(_GUIDE_DAYS):
        day = today + timedelta(days=offset)
        for title, weekdays, start, end in recurring:
            if day.weekday() in weekdays and day not in exclusions.get(title, set()) \
                    and (title, day) not in overrides:
                _append_program(out, seen, 'wgn', title, day, start, end, zone)
    for title, day, start, end in dated:
        if _within_guide(day, today):
            _append_program(out, seen, 'wgn', title, day, start, end, zone)
    return sorted(out, key=lambda item: item.start_time) or None


def _ktla_programs(s):
    station = _STATIONS['ktla']
    body = _wordpress_page(s, station['host'], station['guide_slug'])
    if not body:
        return None
    today = datetime.now(station['timezone']).date()
    out, seen = [], set()
    for row in _KTLA_ROW_RE.finditer(body):
        time_text = _plain_text(row.group('time'))
        title = _plain_text(row.group('title'))
        ranges = _time_ranges(time_text, _KTLA_RANGE_RE)
        if not title or not ranges:
            continue
        for offset in range(_GUIDE_DAYS):
            day = today + timedelta(days=offset)
            if day.weekday() < 5:
                for start, end in ranges:
                    _append_program(out, seen, 'ktla', title, day, start, end, station['timezone'])
    out.extend(_ktla_weekend_programs(body, today, station['timezone'], seen))
    return sorted(out, key=lambda item: item.start_time) or None


def _ktla_card_starts(body):
    """Yield (title, weekday, start_minute, image) from the original-show cards."""
    previous = 0
    for card in _KTLA_CARD_RE.finditer(body):
        # The card art sits just before the title, after the previous card.
        images = _IMG_SRC_RE.findall(body[previous:card.start()])
        image = html.unescape(images[-1]) if images else None
        previous = card.end()
        title = _plain_text(card.group('title'))
        when = _plain_text(card.group('when'))
        if not title or '@' not in when:
            continue
        for match in _KTLA_MIDNIGHT_RE.finditer(when):
            yield title, _DAY_NUM[match.group(1)[:3].lower()], 0, image
        when = _KTLA_MIDNIGHT_RE.sub('', when)
        days_text, _, times_text = when.partition('@')
        days = _day_numbers(days_text)
        for match in _KTLA_START_RE.finditer(times_text):
            start = _clock_minutes(match.group(1), match.group(2), match.group(3))
            for weekday in days:
                yield title, weekday, start, image


def _ktla_weekend_programs(body, today, zone, seen):
    starts = {}
    for title, weekday, start, image in _ktla_card_starts(body):
        starts.setdefault(weekday, set()).add((start, title, image))
    out = []
    for offset in range(_GUIDE_DAYS):
        day = today + timedelta(days=offset)
        ordered = sorted(starts.get(day.weekday(), ()))
        for index, (start, title, image) in enumerate(ordered):
            end = start + _KTLA_CARD_MINUTES
            if index + 1 < len(ordered):
                end = min(end, ordered[index + 1][0])
            _append_program(out, seen, 'ktla', title, day, start, end, zone, poster_url=image)
    return out


def _pix11_programs(s):
    station = _STATIONS['wpix']
    body = _wordpress_page(s, station['host'], station['guide_slug'])
    match = _FEED_ID_RE.search(html.unescape(body or ''))
    if not match:
        return None
    feed_id = match.group(1)
    docs, offset, total = [], 0, None
    while total is None or offset < total:
        response = s.get(_LURA_FEED.format(feed_id),
                         params={'count': _FEED_PAGE_SIZE, 'start': offset})
        if not response:
            return None
        try:
            payload = response.json()
        except (TypeError, ValueError):
            return None
        if not isinstance(payload, dict) or not isinstance(payload.get('docs'), list):
            return None
        page = payload['docs']
        try:
            total = int(payload.get('numFound') or offset + len(page))
        except (TypeError, ValueError):
            total = offset + len(page)
        docs.extend(page)
        if not page or len(page) < _FEED_PAGE_SIZE:
            break
        offset += len(page)
        if offset > 5000:
            return None

    out, seen = [], set()
    for row in docs:
        if not isinstance(row, dict):
            continue
        title = row.get('c_title_s')
        start, end = from_epoch(row.get('c_ts_begin_l')), from_epoch(row.get('c_ts_end_l'))
        identity = (title, start, end)
        if identity in seen:
            continue
        item = program('wpix', title, start, end, description=row.get('c_description_s'))
        if item:
            seen.add(identity)
            out.append(item)
    return sorted(out, key=lambda item: item.start_time) or None


class Nexstar(Network):
    key = 'nexstar'
    name = 'Nexstar (WGN+, KTLA+, PIX11+)'

    def channels(self, s):
        return [NetChannel(cid, station['name'], cid, logo=station['logo'], category='News')
                for cid, station in _STATIONS.items()]

    def resolve(self, s, ref):
        station = _STATIONS.get(ref)
        if not station:
            raise RuntimeError(f'Nexstar: unknown station {ref!r}')
        name, host = station['name'], station['host']
        live_url = f'https://{host}/{station["live_slug"]}/'

        try:
            response = s.session.get(
                f'https://{host}/wp-json/wp/v2/pages',
                params={'slug': station['live_slug']}, timeout=15,
            )
            response.raise_for_status()
            pages = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise RuntimeError(f'Nexstar: WordPress lookup failed for {name} ({type(exc).__name__})') from None
        if not isinstance(pages, list) or not pages or not isinstance(pages[0], dict):
            raise RuntimeError(f'Nexstar: no live-player page found for {name}')

        content = pages[0].get('content')
        rendered = (content.get('rendered') if isinstance(content, dict) else None) or ''
        player = _find_player(rendered, ref)
        if not player:
            raise RuntimeError(f'Nexstar: no live Anvato player found for {name}')
        attributes = player.get('attributes') or {}
        video_id = player.get('id') or attributes.get('id')
        if not isinstance(video_id, str) or not _ID_RE.fullmatch(video_id):
            raise RuntimeError(f'Nexstar: invalid live-player ID for {name}')

        try:
            result = s.session.get(
                _LURA_API.format(video_id), params={'anvack': ANVATO_ACCESS_KEY},
                headers={'Referer': live_url, 'Origin': f'https://{host}'},
                timeout=15,
            )
            data = _parse_jsonp(result.text)
        except (requests.RequestException, RuntimeError) as exc:
            # The request URL contains the access key; report only the type.
            raise RuntimeError(f'Nexstar: Lura lookup failed for {name} ({type(exc).__name__})') from None

        for published in data.get('published_urls') or []:
            if not isinstance(published, dict):
                continue
            url = published.get('embed_url') or ''
            parts = urlsplit(url)
            if (parts.scheme == 'https'
                    and (parts.hostname or '').endswith('.mp.lura.live')
                    and parts.path.endswith('.m3u8')):
                return url

        exception = data.get('exception')
        code = exception.get('code') if isinstance(exception, dict) else None
        raise RuntimeError(f'Nexstar: Lura returned no playable stream for {name} '
                           f'(HTTP {result.status_code}, Lura code {code})')

    def programs(self, s, channels):
        if not channels:
            return []
        guides = {'wgn': _wgn_programs, 'ktla': _ktla_programs, 'wpix': _pix11_programs}
        out, failed = [], False
        for channel in channels:
            fetch = guides.get(channel.id)
            if not fetch:
                continue
            rows = fetch(s)
            if rows is None:
                # No rows for this channel leaves its stored guide in place.
                logger.warning('[free_networks] Nexstar guide unavailable for %s; keeping stored guide',
                               _STATIONS[channel.id]['name'])
                failed = True
                continue
            out.extend(rows)
        if failed and not out:
            return None
        return sorted(out, key=lambda item: item.start_time)
