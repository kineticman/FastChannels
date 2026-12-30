"""
bein_connect.py — beIN SPORTS CONNECT (US). Scoped 2026-12-04 with a Fubo
TV-provider sign-in.

Key facts established by probing:

- The site (watch.beinsports-apps.com) is Vimeo OTT with beIN's own sign-in
  in front (profile.beinsports-apps.com, an Angular app).
- TV provider: POST /redirect-mvpd returns an ordinary Adobe v2 sign-in link
  (requestor BEINSPORT) that works from any device; POST /auth-user-mvpd with
  the same deviceId answers 401 until it is finished, then returns the
  customer and a 5-minute jwToken. The same body, minus the `code` that
  redirect-mvpd returned, keeps working afterwards, so a lapsed site session
  is renewed without the user while Adobe's sign-in lasts.
- Direct subscription: POST access-control-api /signin (from their code;
  not yet tried with a real account).
- Either way the jwToken carries a one-time `code` claim; sending it to the
  site's OAuth callback gives the `_session` cookie, the only thing playback
  needs. No browser anywhere.
- Playback: /events/<slug> carries a Vimeo OTT embed_url (with an
  auth-user-token only when signed in) → Vimeo player config → HLS. Clear
  fMP4, up to 1080p. The CDN URL carries an expiry.
- Guide: borrowed from the Gracenote station (app/guide_cache.py).
- Events: /upcoming-events (public, ?page=N) lists every live and upcoming
  match, one page per audio language; its hover card has the start (Eastern,
  no year), competition, match and language. An event's /events/<slug> page
  plays like a channel's, with no HLS URL until the stream starts. Carried as
  temporary event channels.
"""
from __future__ import annotations

import base64
import hashlib
import html
import json
import logging
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

from zoneinfo import ZoneInfo

import requests

from .base import (EVENT_CHANNEL_TAG, BaseScraper, ChannelData, ConfigField, ProgramData,
                   ScrapeRetrySoonError, StreamDeadError)
from ..gracenote_map import resolve_gracenote
from ..sports import infer_sport
from ..tve.accounts import tve_account_for
from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

SCHEME = 'bein-connect://'
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36'
SITE = 'https://watch.beinsports-apps.com'
PROFILE = 'https://profile.beinsports-apps.com'
API = 'https://bein-sports-api.beinsports-apps.com/v1'
ACCESS_API = 'https://access-control-api.beinsports-apps.com/v1'
OAUTH_CALLBACK = 'https://beinsports.vhx.tv/oauth/callback'
REQUESTOR_ID = 'BEINSPORT'
NETWORK_KEY = 'bein'
FREE_PRODUCT = 'https://api.vhx.tv/products/214395'
_HTML_ACCEPT = 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8'

_SESSION_MAX_AGE = 24 * 3600   # sign in to the site again, re-checking with beIN
_STREAM_CACHE_TTL = 10 * 60

# slug on the site → (id, name, language, Gracenote station)
_CHANNELS = {
    'bein-sports-8': ('bein-sports', 'beIN SPORTS', 'en', '76942'),
    'bein-sports-en-espanol-13': ('bein-sports-espanol', 'beIN SPORTS en Español', 'es', '76943'),
    'bein-sports-xtra-9': ('bein-xtra', 'beIN SPORTS XTRA', 'en', '120375'),
    'bein-sports-xtra-en-espanol-5': ('bein-xtra-espanol', 'beIN SPORTS XTRA en Español', 'es', '119661'),
}
# Stations whose Gracenote logo 404s (tmsimg has no asset for 120375).
_LOGO_OVERRIDES = {
    'bein-xtra': 'https://provider-static.plex.tv/epg/cms/production/df24287c-ba1c-461f-b686-b1842ba47857/beIN_SPORTS_XTRA_LOGO.png',
}
_SLUGS = {v[0]: slug for slug, v in _CHANNELS.items()}

EVENT_PREFIX = 'event:'
EVENT_SCHEME = f'{SCHEME}event/'
_EVENT_LOOKAHEAD = timedelta(hours=48)
_EVENT_GRACE = timedelta(hours=1)
# Still "Live" past its expected end. With the grace, this must outlast the
# 120-minute refresh or the channel retires before it is looked at again.
_LIVE_EXTENSION = timedelta(minutes=90)
_MAX_EVENT_PAGES = 10
# An event the plan excludes is looked at again after this, in case of an upgrade.
_EVENT_ACCESS_RECHECK = 6 * 3600
_SITE_TZ = ZoneInfo('America/New_York')   # the listing's "(ET)"
# beIN publishes no end time. Its soccer replays run 2h07 to 2h52 (3h19 for a cup
# tie), a few minutes of that before the listed start; too long beats a cut recording.
_EVENT_HOURS = {'Soccer': 2.75, 'MMA': 4, 'Padel': 5}
_DEFAULT_EVENT_HOURS = 3
# Competitions whose names don't say "soccer" ("Ligue 2", "Taca de Portugal").
_SOCCER_RE = re.compile(r'\b(lig|liga|ligue|league|coupe|copa|ta[cç]a|cup|ekstraklasa)\b', re.I)


def _event_start(text: str, now: datetime) -> datetime | None:
    """"12/13 - 1:25 PM (ET)" → UTC; the year is whichever puts it nearest now."""
    m = re.match(r'(\d{1,2})/(\d{1,2})\D+?(\d{1,2}):(\d{2})\s*([AP])M', text or '')
    if not m:
        return None
    month, day, hour, minute = (int(x) for x in m.groups()[:4])
    hour = hour % 12 + (12 if m.group(5) == 'P' else 0)
    found = []
    for year in (now.year - 1, now.year, now.year + 1):
        try:
            found.append(datetime(year, month, day, hour, minute, tzinfo=_SITE_TZ).astimezone(timezone.utc))
        except ValueError:
            pass
    return min(found, key=lambda d: abs(d - now)) if found else None


def _league(competition: str) -> str:
    """"2026-2027 Coupe de France (Round of 64)" → "Coupe de France"."""
    text = re.sub(r'\s*\([^)]*\)\s*$', '', competition)
    text = re.sub(r'^\d{4}[-/]\d{4}\s+', '', text)
    return re.sub(r'\s+(Matchday|Round)\b.*$', '', text).strip() or competition


def parse_events(page: str, now: datetime) -> list[dict]:
    """The events on one page of the listing; `start` is None if unreadable."""
    events = []
    for card in re.split(r'<li\s+class="js-collection-item', page)[1:]:
        slug = re.search(r'/upcoming-events/events/([a-z0-9-]+)', card)
        if not slug:
            continue
        tip = re.search(r'class="tooltip background-white".*?<p>(.*?)</p>', card, re.S)
        lines = [' '.join(html.unescape(x).split()) for x in re.split(r'<br\s*/?>', tip.group(1))] if tip else []
        audio = ''
        if lines and (m := re.fullmatch(r'\((.+?)\s*-\s*Audio\)', lines[-1])):
            audio = m.group(1)
            lines.pop()
        title = re.search(r'<strong title="([^"]+)"', card)
        title = html.unescape(title.group(1)).strip() if title else slug.group(1).replace('-', ' ').title()
        competition = lines[1] if len(lines) > 1 else ''
        match = lines[2] if len(lines) > 2 else title
        art = re.search(r'<img alt="[^"]*" src="([^"]+)"', card)
        sport = infer_sport([competition, match])
        if not sport and competition.startswith('FIBA'):
            sport = 'Basketball'
        elif not sport and _SOCCER_RE.search(competition):
            sport = 'Soccer'
        events.append({
            'slug': slug.group(1),
            'start': _event_start(lines[0] if lines else '', now),
            'live': "collection-item-is-live-now-tag'" in card,
            'competition': competition,
            'league': _league(competition) if competition else None,
            'match': match,
            'audio': audio,
            'sport': sport,
            'art': html.unescape(art.group(1)) if art else None,
        })
    return events


def _player_url(page: str) -> str | None:
    """The player URL on a channel or event page; it carries an
    auth-user-token only when this sign-in may watch."""
    m = re.search(r'embed_url:\s*"([^"]+)"', page)
    return html.unescape(m.group(1)) if m else None


def _event_name(event: dict) -> str:
    name = f'{event["league"]} - {event["match"]}' if event['league'] else event['match']
    audio = {'': '', 'English': '', 'Spanish': 'Español', 'Int.Sound': 'International Sound'}.get(
        event['audio'], event['audio'])
    return (f'{name} ({audio})' if audio else name)[:256]


def new_mvpd_body(mso_id: str) -> dict:
    """The device identity beIN binds a TV-provider sign-in to."""
    info = {'primaryHardwareType': 'Desktop', 'model': 'Win32', 'manufacturer': 'Mango', 'osName': 'Win32',
            'osVersion': '10.0', 'browserName': 'Chrome', 'browserVendor': 'Google Inc.', 'connectionSecure': True}
    return {'deviceId': base64.b64encode(str(uuid.uuid4()).encode()).decode(),
            'xDeviceInfo': base64.b64encode(json.dumps(info).encode()).decode(),
            'mvpdId': mso_id, 'domainName': PROFILE, 'redirectUrl': f'{PROFILE}/login/?cable_provider=true'}


def _api_headers(token: str | None = None) -> dict:
    headers = {'User-Agent': UA, 'Accept': 'application/json', 'Origin': PROFILE, 'Referer': PROFILE + '/'}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    return headers


def _json(r: requests.Response) -> dict:
    try:
        body = r.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _claims(jwt: str) -> dict:
    try:
        part = jwt.split('.')[1]
        return json.loads(base64.urlsafe_b64decode(part + '=' * (-len(part) % 4)))
    except (IndexError, ValueError):
        return {}


def provider_ids() -> dict[str, str]:
    """{Adobe id: name} for the TV providers beIN lists."""
    r = requests.get(f'{API}/getmvpd', headers=_api_headers(), timeout=20)
    r.raise_for_status()
    return {p['id']: p.get('displayName') or p['id'] for p in _json(r).get('data') or []}


def start_mvpd(body: dict) -> tuple[str, dict]:
    """→ (the sign-in link, the body to poll with)."""
    r = requests.post(f'{API}/redirect-mvpd', json={'requestorId': REQUESTOR_ID, **body},
                      headers=_api_headers(), timeout=30)
    data = _json(r)
    if not r.ok or not isinstance(data.get('data'), str):
        raise TVEAuthError(f'beIN did not return a sign-in link (HTTP {r.status_code}).')
    return data['data'], {**body, **({'code': data['code']} if data.get('code') else {})}


def auth_user_mvpd(body: dict) -> dict | None:
    """The signed-in customer, or None while Adobe has no sign-in for this device."""
    r = requests.post(f'{API}/auth-user-mvpd', json=body, headers=_api_headers(), timeout=30)
    if r.status_code in (401, 403):
        return None
    data = _json(r).get('data')
    if not r.ok or not isinstance(data, dict) or not data.get('jwToken'):
        raise RuntimeError(f'beIN sign-in check failed: HTTP {r.status_code}')
    return data


def plan_denied(customer: dict) -> bool:
    """beIN's own test for a TV package without beIN SPORTS."""
    status = ((customer.get('adobe') or {}).get('authorization') or {}).get('status')
    return status == 'DENIED' and (customer.get('entitlement') or {}).get('tier') == 'free'


def password_login(email: str, password: str) -> dict:
    r = requests.post(f'{ACCESS_API}/signin', headers=_api_headers(), timeout=30,
                      json={'username': email, 'password': password, 'login_provider': True})
    data = _json(r)
    kind = data.get('typeLogin')
    if kind == 'password' and data.get('jwtToken'):
        email = _claims(data['jwtToken']).get('username') or email
        return {'email': email, 'jwToken': data['jwtToken']}
    if kind:
        raise TVEAuthError(f'beIN asked for an extra sign-in step ({kind}), which is not supported.')
    if r.status_code >= 500:
        raise RuntimeError(f'beIN sign-in failed: HTTP {r.status_code}')
    message = data.get('message') or data.get('msg') or f'HTTP {r.status_code}'
    raise TVEAuthError(f'beIN rejected the sign-in: {str(message)[:160]}')


def open_site_session(customer: dict) -> str:
    """Trade a fresh jwToken for the watch site's `_session` cookie."""
    code = _claims(customer['jwToken']).get('code')
    if not code or not customer.get('email'):
        raise RuntimeError('beIN sign-in token had no site code')
    s = requests.Session()
    s.headers.update({'User-Agent': UA, 'Accept': _HTML_ACCEPT, 'Accept-Language': 'en-US,en;q=0.9'})
    url, state = f'{SITE}/login', None
    for _ in range(5):
        url = s.get(url, timeout=30, allow_redirects=False).headers.get('Location')
        if not url:
            break
        state = (parse_qs(urlsplit(url).query).get('state') or [None])[0]
        if urlsplit(url).netloc == urlsplit(PROFILE).netloc:
            break
    if not state:
        raise RuntimeError('beIN watch site did not start a sign-in')
    r = requests.post(f'{API}/customers', timeout=30, headers=_api_headers(customer['jwToken']),
                      json={'email': customer['email'], 'product': FREE_PRODUCT, 'plan': 'free', 'country': 'us'})
    r.raise_for_status()
    s.get(OAUTH_CALLBACK, params={'code': code, 'state': state}, timeout=30).raise_for_status()
    cookie = next((c.value for c in s.cookies if c.name == '_session'), None)
    if not cookie:
        raise RuntimeError('beIN watch site did not set a session')
    return cookie


class BeinConnectScraper(BaseScraper):
    """beIN SPORTS CONNECT with a TV-provider or direct sign-in."""

    source_name = 'bein_connect'
    display_name = 'beIN SPORTS CONNECT'
    ui_networks_hint = 'beIN SPORTS, beIN SPORTS en Español, XTRA'
    source_category = 'tve'
    is_premium = True
    is_beta = False
    added_in = '6.3.0'
    scrape_interval = 120
    # Events are temporary channels with nothing to check before they start;
    # audit_candidates leaves them out.
    stream_audit_enabled = True
    # Vimeo's CDN allows browsers only from vimeo.com, so the admin player gets
    # proxy.m3u8?browser=1 and segments come through /play/bein_connect/<id>/relay.
    browser_master_proxy = True
    browser_relay_hosts = frozenset({'live-ak.vimeocdn.com'})

    config_schema = [
        ConfigField('sign_in_method', 'How do you get beIN SPORTS?', field_type='select', default='tve',
                    options=[{'value': 'tve', 'label': 'Through a TV provider'},
                             {'value': 'subscription', 'label': 'beIN SPORTS CONNECT subscription'}]),
        ConfigField('email', 'beIN CONNECT email', placeholder='email@example.com'),
        ConfigField('password', 'beIN CONNECT password', field_type='password', secret=True),
        ConfigField('include_events', 'Include live events', field_type='toggle', default='true',
                    help_text='Matches in the next 48 hours, as temporary channels, one per match and audio language.'),
    ]

    def __init__(self, config: dict | None = None):
        super().__init__(config)
        self.session.headers.update({'User-Agent': UA})

    # ── channels + guide ─────────────────────────────────────────────────────

    def pre_run_setup(self) -> None:
        # Renews the site session on the scrape schedule, so a lapsed sign-in
        # is reported before somebody tunes.
        try:
            self._session_cookie()
        except Exception as exc:  # noqa: BLE001
            logger.warning('[bein_connect] sign-in check: %s', exc)

    def fetch_channels(self) -> list[ChannelData]:
        out = []
        for cid, name, language, station in _CHANNELS.values():
            out.append(ChannelData(
                source_channel_id=cid,
                name=name,
                slug=f'bein-connect-{cid}',
                logo_url=_LOGO_OVERRIDES.get(cid) or f'https://tmsimg.fancybits.co/assets/s{station}_ll_h15_aa.png?w=360&h=270',
                stream_url=f'{SCHEME}{cid}',
                stream_type='hls',
                category='Sports',
                language=language,
                country='US',
                gracenote_id=resolve_gracenote('bein_connect', lookup_key=cid) or station,
            ))
        self.hide_missing_event_channels = True
        self._events = self._live_events()
        for event, start, end in self._events:
            cid = f'{EVENT_PREFIX}{event["slug"]}'
            out.append(ChannelData(
                source_channel_id=cid,
                name=_event_name(event),
                slug=f'bein-connect-{event["slug"]}',
                logo_url=event['art'],
                stream_url=f'{EVENT_SCHEME}{event["slug"]}',
                stream_type='hls',
                category='Sports',
                language='es' if event['audio'] == 'Spanish' else 'en',
                country='US',
                guide_key=cid,
                tags=[EVENT_CHANNEL_TAG, 'beIN'],
                sport=event['sport'],
                league=event['league'],
                gracenote_mode='off',
                retire_at=end + _EVENT_GRACE,
                delete_at=end + _EVENT_GRACE + timedelta(hours=24),
            ))
        return out

    def _listing(self, now: datetime) -> list[dict]:
        events: dict[str, dict] = {}
        for page in range(1, _MAX_EVENT_PAGES + 1):
            try:
                r = requests.get(f'{SITE}/upcoming-events', params={'page': page}, timeout=30,
                                 headers={'User-Agent': UA, 'Accept': _HTML_ACCEPT})
                r.raise_for_status()
            except requests.RequestException as exc:
                raise ScrapeRetrySoonError(f'beIN event list failed to load ({type(exc).__name__}).') from exc
            found = parse_events(r.text, now)
            # No cards and no card container is not an empty schedule.
            if page == 1 and not found and 'js-load-more-items-container' not in r.text:
                raise ScrapeRetrySoonError('beIN event list was not recognised.')
            events.update((e['slug'], e) for e in found)
            # Its "Show More" link; asking past the last page is an HTTP 400.
            if f'page={page + 1}"' not in r.text:
                break
        return list(events.values())

    def _live_events(self) -> list[tuple[dict, datetime, datetime]]:
        """(event, start, end) for matches on now or starting within 48 hours."""
        self.kept_channel_ids = frozenset()
        if str(self.config.get('include_events', 'true')).lower() in ('false', '0', 'off', ''):
            return []
        now = datetime.now(timezone.utc)
        out, unread = [], set()
        for event in self._listing(now):
            start = event['start']
            if not start:
                unread.add(f'{EVENT_PREFIX}{event["slug"]}')
                continue
            end = start + timedelta(hours=_EVENT_HOURS.get(event['sport'], _DEFAULT_EVENT_HOURS))
            if event['live'] and end <= now:
                end = now + _LIVE_EXTENSION
            if start < now + _EVENT_LOOKAHEAD and end > now:
                out.append((event, start, end))
        if unread:
            logger.warning('[bein_connect] no start time for %d listed events', len(unread))
            self.kept_channel_ids = frozenset(unread)
        return sorted(self._watchable(out), key=lambda e: (e[1], e[0]['slug']))

    def _watchable(self, events: list[tuple[dict, datetime, datetime]]) -> list[tuple[dict, datetime, datetime]]:
        """The events this account can watch. The public listing shows every
        event, and signed in it still marks none, so each event's own page is
        asked; an event it can't answer for is kept."""
        if not events:
            return events
        try:
            cookie = self._session_cookie()
            key, _ = self._login_key()
        except Exception as exc:  # noqa: BLE001
            logger.info('[bein_connect] could not check which events this account can watch: %s', exc)
            return events
        saved = self.cache.get('bein_event_access') or {}
        known = dict(saved.get('events') or {}) if saved.get('key') == key else {}
        now = time.time()
        keep, dropped, unknown, throttled = [], 0, 0, False
        for event, start, end in events:
            slug = event['slug']
            hit = known.get(slug)
            if hit and (hit['ok'] or now - hit['at'] < _EVENT_ACCESS_RECHECK):
                ok = hit['ok']
            else:
                # Once beIN says slow down, the rest wait for the next scrape.
                ok = None if throttled else self._event_access(slug, cookie)
                if ok == 'throttled':
                    throttled, ok = True, None
                if ok is None:
                    unknown += 1
                else:
                    known[slug] = {'ok': ok, 'at': int(now), 'until': int(end.timestamp())}
            if ok is False:
                dropped += 1
                continue
            keep.append((event, start, end))
        known = {k: v for k, v in known.items() if v['until'] > now}
        self._update_cache('bein_event_access', {'key': key, 'events': known})
        if dropped:
            logger.info('[bein_connect] left out %d events this account cannot watch', dropped)
        if unknown:
            logger.warning('[bein_connect] could not check %d events; they are kept', unknown)
        return keep

    def _event_access(self, slug: str, cookie: str) -> bool | str | None:
        """Whether this sign-in gets a player for the event; None if the page
        didn't answer signed in, 'throttled' on HTTP 429."""
        try:
            r = requests.get(f'{SITE}/events/{slug}', timeout=30, cookies={'_session': cookie},
                             headers={'User-Agent': UA, 'Accept': _HTML_ACCEPT})
            if r.status_code == 429:
                return 'throttled'
            r.raise_for_status()
        except requests.RequestException:
            return None
        body = re.search(r'<body\b[^>]*\bclass="([^"]*)"', r.text)
        if not body or 'logged-in' not in body.group(1).split():
            return None
        player = _player_url(r.text)
        return None if player is None else 'auth-user-token' in player

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        from ..guide_cache import station_programs
        programs = []
        if not hasattr(self, '_events'):
            try:
                self._events = self._live_events()
            except ScrapeRetrySoonError as exc:
                logger.warning('[bein_connect] %s', exc)
                self._events = []
        wanted = {ch.source_channel_id for ch in channels}
        for event, start, end in self._events:
            cid = f'{EVENT_PREFIX}{event["slug"]}'
            if cid not in wanted:
                continue
            audio = event['audio']
            audio = 'International sound' if audio == 'Int.Sound' else f'{audio} audio' if audio else ''
            detail = [event['competition'], event['match'], audio]
            programs.append(ProgramData(
                source_channel_id=cid,
                title=_event_name(event),
                start_time=start,
                end_time=end,
                description='. '.join(x for x in detail if x) + '. Live on beIN SPORTS CONNECT.',
                poster_url=event['art'],
                category=';'.join(x for x in ('Sports Event', event['sport'], event['league']) if x),
                is_live=True,
                episode_id=event['slug'],
            ))
        for ch in channels:
            if ch.source_channel_id.startswith(EVENT_PREFIX):
                continue
            station = ch.gracenote_id or _CHANNELS.get(_SLUGS.get(ch.source_channel_id), (None,) * 4)[3]
            try:
                programs.extend(station_programs(ch.source_channel_id, station, 'bein_connect'))
            except Exception as exc:  # noqa: BLE001
                logger.warning('[bein_connect] guide for %s failed: %s', ch.source_channel_id, exc)
        return programs

    # ── sign-in ──────────────────────────────────────────────────────────────

    def _login_key(self) -> tuple[str, dict]:
        """(what identifies the saved sign-in, its details)."""
        if self.config.get('sign_in_method') == 'subscription':
            email = (self.config.get('email') or '').strip()
            password = self.config.get('password') or ''
            if not email or not password:
                raise self._sign_in_needed('beIN: enter your beIN CONNECT email and password in the source settings.')
            key = hashlib.sha256(f'{email}\0{password}'.encode()).hexdigest()
            return key, {'email': email, 'password': password}
        account = tve_account_for(self.source_name)
        auth = ((account.config or {}).get('bein_mvpd_auth') or {}) if account else {}
        if not (auth.get('body') or {}).get('deviceId'):
            raise self._sign_in_needed(
                'beIN: not signed in yet — sign in from its card on the Sources page.')
        # `code` is Adobe's short-lived registration code, only good while the
        # sign-in is pending; once it lapses beIN answers HTTP 400 with it.
        body = {k: v for k, v in auth['body'].items() if k != 'code'}
        return body['deviceId'], {'body': body}

    def store_session(self, key: str, cookie: str, denied: bool = False) -> None:
        self._update_cache('bein_session', {'key': key, 'cookie': cookie, 'denied': denied, 'at': int(time.time())})

    def _session_cookie(self, force: bool = False) -> str:
        key, login = self._login_key()
        saved = self.cache.get('bein_session') or {}
        usable = saved.get('cookie') if saved.get('key') == key else None
        if usable and not force and time.time() - saved.get('at', 0) < _SESSION_MAX_AGE:
            return usable
        try:
            if 'body' in login:
                customer = auth_user_mvpd(login['body'])
                if customer is None:
                    raise self._sign_in_needed(
                        'beIN: the TV provider sign-in has expired — sign in again under Settings → TV Everywhere.')
                denied = plan_denied(customer)
            else:
                customer, denied = password_login(login['email'], login['password']), False
            cookie = open_site_session(customer)
        except TVEAuthError:
            raise
        except (requests.RequestException, RuntimeError) as exc:
            if usable and not force:
                logger.warning('[bein_connect] could not renew the session, keeping the saved one: %s', exc)
                return usable
            raise
        self.store_session(key, cookie, denied)
        return cookie

    @staticmethod
    def _sign_in_needed(message: str) -> TVEAuthError:
        from ..tve.signin_notice import mark_signin_needed
        mark_signin_needed(NETWORK_KEY, message)
        return TVEAuthError(message)

    def audit_preflight(self) -> None:
        self._session_cookie()

    # ── playback ─────────────────────────────────────────────────────────────

    audit_skip_reason = 'Event channel: checked when it plays, not by the audit'

    def audit_candidates(self, query):
        from ..models import Channel
        return query.filter(Channel.stream_url.notlike(f'{EVENT_SCHEME}%'))

    def resolve(self, raw_url: str) -> str:
        if not raw_url.startswith(SCHEME):
            raise ValueError(f'Unsupported beIN stream URL: {raw_url}')
        event = raw_url.startswith(EVENT_SCHEME)
        if event:
            slug = raw_url[len(EVENT_SCHEME):]
            if not re.fullmatch(r'[a-z0-9-]+', slug):
                raise ValueError(f'Unsupported beIN stream URL: {raw_url}')
            cid, label = f'{EVENT_PREFIX}{slug}', 'this event'
        else:
            cid = raw_url[len(SCHEME):]
            slug = _SLUGS.get(cid)
            if not slug:
                raise ValueError(f'Unknown beIN channel: {cid}')
            label = _CHANNELS[slug][1]
        key, _ = self._login_key()
        streams = dict(self.cache.get('bein_streams') or {})
        hit = streams.get(cid) or {}
        if hit.get('key') == key and hit.get('until', 0) > time.time():
            return hit['url']

        try:
            embed_url = self._embed_url(slug, self._session_cookie())
            if not embed_url:
                embed_url = self._embed_url(slug, self._session_cookie(force=True))
        except requests.HTTPError as exc:
            if event and exc.response is not None and exc.response.status_code == 404:
                raise StreamDeadError('beIN event has ended') from exc
            raise
        if not embed_url:
            if (self.cache.get('bein_session') or {}).get('denied'):
                raise TVENotAuthorizedError('beIN: your TV provider plan does not include beIN SPORTS.')
            raise TVENotAuthorizedError(f'beIN: your account cannot watch {label}.')

        url = self._stream_from_embed(embed_url)
        until = time.time() + _STREAM_CACHE_TTL
        expiry = re.search(r'exp=(\d{10})', url)
        if expiry:
            until = min(until, int(expiry.group(1)) - 120)
        streams = {k: v for k, v in streams.items() if v.get('until', 0) > time.time()}
        streams[cid] = {'key': key, 'url': url, 'until': until}
        self._update_cache('bein_streams', streams)
        return url

    def _embed_url(self, slug: str, cookie: str) -> str | None:
        """The channel's player URL, or None when the site doesn't hand this
        session a viewer token (signed out, or not in the plan)."""
        r = requests.get(f'{SITE}/events/{slug}', timeout=30, cookies={'_session': cookie},
                         headers={'User-Agent': UA, 'Accept': _HTML_ACCEPT})
        r.raise_for_status()
        url = _player_url(r.text)
        if url is None:
            raise RuntimeError(f'beIN: no player on the {slug} page')
        return url if 'auth-user-token' in url else None

    def _stream_from_embed(self, embed_url: str) -> str:
        r = self.session.get(embed_url, timeout=30, headers={'Referer': SITE + '/'})
        r.raise_for_status()
        m = re.search(r'https:[^"\'\s]*player\.vimeo\.com[^"\'\s]*config[^"\'\s]*', r.text)
        if not m:
            raise RuntimeError('beIN: the player page had no stream config')
        config_url = html.unescape(m.group(0).replace('\\u0026', '&').replace('\\/', '/'))
        r = self.session.get(config_url, timeout=30, headers={'Referer': 'https://embed.vhx.tv/'})
        r.raise_for_status()
        hls = ((_json(r).get('request') or {}).get('files') or {}).get('hls') or {}
        cdn = (hls.get('cdns') or {}).get(hls.get('default_cdn')) or {}
        if cdn.get('json_url'):
            url = _json(self.session.get(cdn['json_url'], timeout=30)).get('url')
        else:
            url = cdn.get('avc_url') or cdn.get('url')
        if not url:
            raise RuntimeError('beIN: the stream config had no HLS URL (off air, or not started yet)')
        return url
