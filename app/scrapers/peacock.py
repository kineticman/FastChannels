# app/scrapers/peacock.py
#
# Peacock — Sky OTT ("NBCUOTT" proposition) linear channels + FAST/live-event
# playout, Widevine DASH (bridge-only, same class as ViX/Disney TVE/HBO Max).
# Scoped 2026-10-22 (dev/peacock/SCOPED.md) and re-verified live 2026-12-05 on
# a real paid account — the October license-signature blocker (OVP_00306) was
# a request-body bug (missing maxVideoFormat/supportedColourSpaces on the
# playout), not a signing problem. See dev/peacock/SCOPED.md for the full
# writeup, and dev/peacock/probe.py for the scratch probe this was built from.
#
# Account: email -> emailed one-time code (no password), the Android app's
# flow. Request signing uses the Android app's extracted static HMAC key
# (app-key signing, the same posture as nbc_tve.py/cbs_sports.py's HMAC
# calls) — not DRM reimplementation. The license itself is handed to the
# client's own real Widevine CDM through our relay; we never touch content
# keys (no pywidevine/.wvd, unlike dvrtuner's server-side decrypt approach,
# which is explicitly NOT ported here — see SCOPED.md's "Why dvrtuner plays
# and we don't" section).
#
# Sign-in chain (request_login_code / verify_login_code):
#   1. POST rango/signin/otp            userIdentifier=<email> -> otp_token
#   2. POST rango/signin/otp/verify     token+otp               -> MESSO cookies
#   3. GET  rango/oauth/authorize/...   (same session)          -> access_token
#   4. POST bff/personas/v2             X-Token: OAuth2 <token>  -> persona_id
#   5. POST ovp/auth/tokens (SIGNED)    authScheme OAUTH         -> userToken
#   6. PATCH ovp/auth/tokens (SIGNED)   personaId                -> persona-bound userToken
#
# userToken expires ~24h (tokenExpiryTime); pre_run_setup() re-mints it from
# the stored access_token + device_id + persona_id without a new emailed code,
# the same silent-refresh SCOPED.md documented from the dvrtuner HAR.

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests

from .base import (BaseScraper, ChannelData, ConfigField, EVENT_CHANNEL_TAG, ProgramData,
                   StreamUnavailableError, infer_language_from_metadata)
from ..sports import normalize_league, sport_for_league
from ..tve.adobe_pass import TVENotAuthorizedError

logger = logging.getLogger(__name__)

SCHEME = 'peacock://'

RANGO = 'https://rango.id.peacocktv.com'
BFF = 'https://bff-ext.clients.peacocktv.com'
OVP = 'https://play.ovp.peacocktv.com'

SIGN_KEY = 'JuLQgyFz9n89D9pxcN6ZWZXKWfgj2PNBUb32zybj'
CLIENT = 'NBCU-ANDROID-v3'
VERSION = '1.0'
UA = 'PeacockAndroid-US/7.6.22-124070622'

BASE_SKYOTT = {
    'X-SkyOTT-Provider': 'NBCU',
    'X-SkyOTT-Proposition': 'NBCUOTT',
    'X-SkyOTT-Platform': 'ANDROID',
    'X-SkyOTT-Device': 'TABLET',
    'X-SkyOTT-Language': 'en-US',
    'X-SkyOTT-Territory': 'US',
    'X-SkyOTT-ActiveTerritory': 'US',
    'X-SkyOTT-Client-Version': '7.6.22',
    'X-SkyOTT-Hardware': 'ANDROID;SHARP;SH-R80P;Peacock-7.6.22;Android 12;API-32',
    'X-SkyOTT-BouquetId': '5803264295773409117',
    'X-SkyOTT-SubBouquetId': '0',
    'X-SkyOTT-BroadcastRegions': 'INPATTERN_US_CENTRAL',
}

_TOKEN_REFRESH_MARGIN = 3600  # re-mint the userToken an hour before tokenExpiryTime
_DASH_TTL = 60 * 60  # licenceToken lives for the one playout session; don't reuse stale entries

EVENT_CHANNEL_PREFIX = 'event:'
EVENT_PREVIEW_CACHE_KEY = 'peacock_event_preview'
EVENT_STARTS_CACHE_KEY = 'peacock_event_starts'
EVENT_UNCATEGORIZED = 'Other'
# Catalog object ids, not session- or account-scoped — confirmed live 2026-12-05
# with a fresh account that both still resolve (structured validation errors,
# not 404s, when query params are missing). The "Home" page and its "Live &
# Upcoming" rail are a fixed CMS scaffold.
HOME_PAGE_ID = '32849634-d3d3-11e9-bbc6-d7a405d0af9d'
LIVE_UPCOMING_RAIL_ID = '6152c818-45b4-11ed-bfab-eb5db787c42d'
EVENT_END_GRACE_SECONDS = 2 * 3600  # matches ESPN's event-channel retirement grace
EVENT_START_GRACE_SECONDS = 15 * 60  # manifest-probe 5xx window after the cached start (see _check_event_manifest)
EVENT_LOOKAHEAD_HOURS = 48  # how far out "Live & Upcoming" becomes a channel (ESPN/Amazon Sports use the same)
EVENT_START_TOLERANCE_SECONDS = 10 * 60  # cached-start staleness window: inside it, fall through to the manifest probe instead of refusing on the timestamp alone

# Guide channel "sections" (Peacock's own shelf names) -> our category, first hit
# wins. Anything unlisted falls back to the channel's classification, then
# Entertainment; category_for_channel() still applies its name overrides on top.
_SECTION_CATEGORY = {
    'local news': 'Local News',
    'true crime': 'True Crime',
    'competitions': 'Game Shows',
    'comedy': 'Comedy',
    'movies': 'Movies',
    'news': 'News',
    'sports': 'Sports',
}
_CLASSIFICATION_CATEGORY = {'NEWS': 'News', 'SPORTS': 'Sports', 'MOVIES': 'Movies'}
SPANISH_SECTION = 'en español'


def _channel_category(c: dict) -> str:
    sections = [str(x.get('name') or '').casefold() for x in c.get('sections') or []]
    for key, cat in _SECTION_CATEGORY.items():
        if key in sections:
            return cat
    cls = c.get('classification')
    cls = cls[0] if isinstance(cls, list) and cls else cls
    return _CLASSIFICATION_CATEGORY.get(str(cls or '').upper(), 'Entertainment')


def _program_poster(images) -> str | None:
    if isinstance(images, dict):
        return images.get('16-9') or images.get('landscape') or images.get('scene169') or images.get('titleArt169')
    return None


def _md5hex(s) -> str:
    if isinstance(s, str):
        s = s.encode()
    return hashlib.md5(s or b'').hexdigest()


def _canonical_headers(headers: dict) -> str:
    items = sorted((k.lower(), v) for k, v in headers.items() if k.lower().startswith('x-skyott'))
    if not items:
        return '{}'
    return '\n'.join(f'{k}: {v}' for k, v in items) + '\n'


def sky_signature(method: str, path: str, query: str, headers: dict, body) -> str:
    """HMAC-SHA1 app-key signature for Peacock's Sky OTT API, recovered from
    the Peacock Android APK (dev/dvrtuner RE notes; verified byte-for-byte
    live 2026-12-05 against the real auth/playout/license endpoints)."""
    ts = int(time.time())
    h_md5 = _md5hex(_canonical_headers(headers))
    b_md5 = _md5hex(body)
    msg = f'{method}\n{path}\n{query}\n{CLIENT}\n{VERSION}\n{h_md5}\n{ts}\n{b_md5}\n'
    sig = base64.b64encode(hmac.new(SIGN_KEY.encode(), msg.encode(), hashlib.sha1).digest()).decode()
    return f'SkyOTT client="{CLIENT}",signature="{sig}",timestamp="{ts}",version="{VERSION}"'


class PeacockLoginError(ValueError):
    pass


def _channel_sport(sport: str | None, league: str | None) -> str | None:
    """Peacock files most events under a blanket "Sports" genre and puts the
    sport in the subgenre ("Speed Skating", or a league such as "Serie A")."""
    if (sport or '').strip().casefold() == 'sports':
        return sport_for_league(league) or normalize_league(league)
    return sport


def clean_event_filter(value) -> dict:
    """Validate the saved event filter. Same sport/league shape as
    espn.py/amazon_sports.py's — no access_mode here, since the Live &
    Upcoming rail doesn't say what the account is entitled to (that's only
    known at playout time, see resolve()'s OVP_00005 handling)."""
    if value is None:
        return {'sport_mode': 'all', 'sports': {}}
    if not isinstance(value, dict) or value.get('sport_mode', 'all') not in ('all', 'selected'):
        raise ValueError('Event sports must be All or Only selected')
    raw_sports = value.get('sports', {})
    if not isinstance(raw_sports, dict) or len(raw_sports) > 100:
        raise ValueError('Too many event sports')
    sports = {}
    for name, rule in raw_sports.items():
        if not isinstance(name, str) or not name.strip() or len(name) > 100 or not isinstance(rule, dict):
            raise ValueError('Invalid event sport')
        mode = rule.get('league_mode')
        if mode not in ('all', 'selected'):
            raise ValueError('Event leagues must be All or Only selected')
        leagues = rule.get('leagues', [])
        if not isinstance(leagues, list) or len(leagues) > 100 or any(
                not isinstance(league, str) or not league.strip() or len(league) > 100 for league in leagues):
            raise ValueError('Invalid event league')
        sports[name.strip()] = {'league_mode': mode,
                                'leagues': list(dict.fromkeys(league.strip() for league in leagues))}
    return {'sport_mode': value.get('sport_mode', 'all'), 'sports': sports}


def event_matches_filter(event: dict, config: dict) -> bool:
    """`event` is a preview summary entry: {'sport', 'league'}."""
    policy = clean_event_filter((config or {}).get('event_filter'))
    if policy['sport_mode'] != 'selected':
        return True
    sport = (event.get('sport') or EVENT_UNCATEGORIZED).casefold()
    rule = next((rule for name, rule in policy['sports'].items() if name.casefold() == sport), None)
    if not rule:
        return False
    if rule['league_mode'] != 'all' and (event.get('league') or EVENT_UNCATEGORIZED).casefold() not in {
            league.casefold() for league in rule['leagues']}:
        return False
    return True


class PeacockScraper(BaseScraper):
    source_name = 'peacock'
    display_name = 'Peacock'
    source_category = 'premium'
    is_premium = True
    # Linear channels/EPG/DRM license relay are confirmed live (sign-in, scrape,
    # admin Shaka preview, and real FastChannels Player hardware across two
    # devices — 2026-12-05). Live/upcoming sports events also shipped (sport/
    # league filter + playout), but never verified decrypting on an entitled
    # account (free/trial only — see project_peacock_scoped.md). Still open:
    # FAST/vodChannel channels need per-programme playout, not built yet.
    under_development = False
    added_in = '6.3.0'
    account_signup = 'otp'
    license_url = f'{OVP}/drm/widevine/acquirelicense'  # truthy marker; get_license_url() below is the real one

    config_schema = [
        ConfigField('email', 'Email', placeholder='you@example.com'),
    ]
    config_required = True
    audit_requires_config = ['user_token']
    stream_audit_enabled = True

    # ── Sign-in ──────────────────────────────────────────────────────────────

    @classmethod
    def request_login_code(cls, email: str) -> dict:
        import requests
        if not email:
            raise PeacockLoginError('Enter the Peacock account email first.')
        s = requests.Session()
        r = s.post(f'{RANGO}/signin/otp', data={'userIdentifier': email},
                   headers={**BASE_SKYOTT, 'User-Agent': UA,
                            'Content-Type': 'application/x-www-form-urlencoded'}, timeout=15)
        if not r.ok:
            logger.warning('[peacock] send code refused: HTTP %s %s', r.status_code, (r.text or '')[:300])
            raise PeacockLoginError(f'Peacock sign-in failed (HTTP {r.status_code}).')
        token = (r.json().get('properties') or {}).get('data', {}).get('token')
        if not token:
            raise PeacockLoginError('Peacock did not return a sign-in challenge.')
        return {
            'email': email,
            'otp_token': token,
            'cookies': requests.utils.dict_from_cookiejar(s.cookies),
        }

    @classmethod
    def verify_login_code(cls, ctx: dict, code: str) -> dict:
        import requests
        s = requests.Session()
        for k, v in (ctx.get('cookies') or {}).items():
            s.cookies.set(k, v)
        r = s.post(f'{RANGO}/signin/otp/verify', data={'token': ctx['otp_token'], 'otp': code},
                   headers={**BASE_SKYOTT, 'User-Agent': UA,
                            'Content-Type': 'application/x-www-form-urlencoded'}, timeout=15)
        if not r.ok:
            logger.warning('[peacock] code verify refused: HTTP %s %s', r.status_code, (r.text or '')[:1500])
            if r.status_code in (400, 401, 404, 422):
                raise PeacockLoginError(
                    'That code was not accepted. Use the code from the newest email only '
                    '(each Send/Resend cancels the earlier ones), or request a new one.')
            raise PeacockLoginError(
                f'Peacock refused the sign-in (HTTP {r.status_code}). Wait a few minutes and request a new code.')
        # Verify sets MESSO web session cookies; the authorize call below mints
        # an OAuth access_token from that same session (no password needed).
        r = s.get(f'{RANGO}/oauth/authorize/service/international',
                   params={'client_id': 'nbcu_android_tablet', 'redirect_uri': 'nbcu://auth',
                           'response_type': 'token'},
                   headers={**BASE_SKYOTT, 'User-Agent': UA}, allow_redirects=False, timeout=15)
        access_token = None
        if r.ok:
            j = r.json() or {}
            access_token = j.get('access_token') or (j.get('properties') or {}).get('access_token')
        if not access_token:
            loc = r.headers.get('Location', '')
            if 'access_token=' in loc:
                access_token = loc.split('access_token=')[1].split('&')[0]
        if not access_token:
            logger.warning('[peacock] no access token after verify: HTTP %s %s', r.status_code, (r.text or '')[:300])
            raise PeacockLoginError(
                f'Peacock sign-in did not complete (no access token, HTTP {r.status_code}).')

        device_id = str(uuid.uuid4())
        persona_id = cls._fetch_persona_id(access_token)
        user_token, expiry = cls._exchange_tokens(access_token, device_id, persona_id)
        return {
            'email': ctx['email'],
            'access_token': access_token,
            'device_id': device_id,
            'persona_id': persona_id,
            'user_token': user_token,
            'token_expiry': expiry,
            'signed_in_at': int(time.time()),
        }

    @classmethod
    def _fetch_persona_id(cls, access_token: str) -> str | None:
        import requests
        r = requests.post(f'{BFF}/bff/personas/v2', params={'in_setup': 'false'}, json={},
                           headers={**BASE_SKYOTT, 'User-Agent': UA,
                                    'X-Token': f'OAuth2 {access_token}',
                                    'Content-Type': 'application/json'}, timeout=15)
        if not r.ok:
            return None
        personas = (r.json() or {}).get('personas') or []
        for p in personas:
            if p.get('isAccountHolder'):
                return p.get('id')
        return personas[0].get('id') if personas else None

    @classmethod
    def _exchange_tokens(cls, access_token: str, device_id: str, persona_id: str | None) -> tuple[str, str | None]:
        import requests
        body = json.dumps({
            'auth': {'authScheme': 'OAUTH', 'authToken': access_token, 'provider': 'NBCU',
                      'providerTerritory': 'US', 'proposition': 'NBCUOTT'},
            'device': {'type': 'TABLET', 'platform': 'ANDROID', 'id': device_id, 'drmDeviceId': 'UNKNOWN'},
        }, separators=(',', ':'))
        headers = {**BASE_SKYOTT, 'User-Agent': UA, 'Content-Type': 'application/vnd.tokens.v1+json'}
        headers['x-sky-signature'] = sky_signature('POST', '/auth/tokens', '', headers, body)
        r = requests.post(f'{OVP}/auth/tokens', data=body, headers=headers, timeout=15)
        if not r.ok:
            raise PeacockLoginError(f'Peacock token exchange failed (HTTP {r.status_code}).')
        j = r.json()
        user_token, expiry = j.get('userToken'), j.get('tokenExpiryTime')
        if not persona_id:
            return user_token, expiry
        body2 = json.dumps({'auth': {'personaId': persona_id}, 'device': {'id': device_id}}, separators=(',', ':'))
        headers2 = {**BASE_SKYOTT, 'User-Agent': UA, 'Content-Type': 'application/vnd.tokens.v1+json',
                    'X-SkyOTT-UserToken': user_token}
        headers2['x-sky-signature'] = sky_signature('PATCH', '/auth/tokens', '', headers2, body2)
        r2 = requests.patch(f'{OVP}/auth/tokens', data=body2, headers=headers2, timeout=15)
        if r2.ok:
            j2 = r2.json()
            return j2.get('userToken', user_token), j2.get('tokenExpiryTime', expiry)
        return user_token, expiry

    def pre_run_setup(self) -> None:
        """Re-mint the userToken from the stored access_token before it expires —
        no emailed code needed (same silent refresh the dvrtuner HAR showed)."""
        expiry = self.config.get('token_expiry')
        access_token = self.config.get('access_token')
        if not access_token:
            return
        try:
            expires_at = datetime.fromisoformat(expiry.replace('Z', '+00:00')).timestamp() if expiry else 0
        except (ValueError, AttributeError):
            expires_at = 0
        if expires_at and expires_at - time.time() > _TOKEN_REFRESH_MARGIN:
            return
        try:
            device_id = self.config.get('device_id') or str(uuid.uuid4())
            user_token, new_expiry = self._exchange_tokens(access_token, device_id, self.config.get('persona_id'))
            if user_token:
                self._update_config('user_token', user_token)
                self._update_config('device_id', device_id)
                self._update_config('token_expiry', new_expiry)
        except Exception as e:
            logger.warning('[peacock] token refresh failed: %s', e)

    # ── Channels + EPG ───────────────────────────────────────────────────────

    def _fetch_guide(self) -> dict:
        now = datetime.now(timezone.utc)
        now = now.replace(minute=now.minute - now.minute % 5, second=0, microsecond=0)
        start = now.strftime('%Y-%m-%dT%H:%MZ')
        r = self.session.get(f'{BFF}/bff/channel_guide', params={
            'startTime': start,
            'playout_content_segments': 'ESSENTIALS,D2C,FREE,APPLETV',
            'discovery_content_segments': 'ESSENTIALS,D2C,FREE,APPLETV',
            'account_segments': 'UHD,PREMIUM,DOLBY,HD',
        }, headers={**BASE_SKYOTT, 'User-Agent': UA}, timeout=20)
        r.raise_for_status()
        return r.json()

    def _fetch_live_events(self) -> list[dict]:
        """Raw tiles from the Home page's "Live & Upcoming" rail — scheduled and
        currently-live sports/specials (SLE), not in channel_guide. Confirmed live
        2026-12-05: a single GET with mode=GRID returns full tileInfo per item
        (title, providerVariantId, displayStartTime, duration, genre), no separate
        tile-resolve call needed."""
        r = self.session.get(f'{BFF}/bff/browse/v2/rails/{LIVE_UPCOMING_RAIL_ID}', params={
            'page_id': HOME_PAGE_ID,
            'mode': 'GRID',
            'discovery_content_segments': 'ESSENTIALS,D2C,FREE,APPLETV',
            'playout_content_segments': 'ESSENTIALS,D2C,FREE,APPLETV',
            'account_segments': 'UHD,PREMIUM,DOLBY,HD',
        }, headers={**BASE_SKYOTT, 'User-Agent': UA}, timeout=20)
        r.raise_for_status()
        return r.json().get('data', {}).get('tiles') or []

    def fetch_channels(self) -> list[ChannelData]:
        guide = self._fetch_guide()
        channels = []
        self.excluded_channel_ids = set()
        self.hide_missing_event_channels = True
        for c in guide.get('channels') or []:
            service_key = c.get('serviceKey')
            if not service_key:
                continue
            if (c.get('tileType') or '').lower() == 'vodchannel':
                # FAST/vodChannel playback (per-programme contentId) is TODO; see
                # SCOPED.md. Excluded (not just omitted) so reconciliation drops any
                # stale row immediately instead of waiting out channel_miss_threshold.
                self.excluded_channel_ids.add(service_key)
                continue
            name = c.get('name') or c.get('channelTitle')
            if not name:
                continue
            # Peacock's key naming is inverted from what it sounds like: 'Dark'
            # is the near-white logo variant (for a dark background), 'Light'/
            # 'Default' are near-black — confirmed by pixel average 2026-12-05.
            # Our admin UI is dark, so prefer 'Dark'.
            logo_set = c.get('logo') or {}
            logo = logo_set.get('Dark') or logo_set.get('Default')
            if logo and '{width}' in logo:
                logo = logo.replace('{width}', '512').replace('{height}', '512')
            channels.append(ChannelData(
                source_channel_id=service_key,
                name=name,
                stream_url=f'{SCHEME}{service_key}',
                logo_url=logo,
                stream_type='dash',
                category=_channel_category(c),
                language='es' if SPANISH_SECTION in {str(x.get('name') or '').casefold()
                                                     for x in c.get('sections') or []}
                         else infer_language_from_metadata(name),
                gracenote_id=c.get('gracenoteId') or None,
            ))

        self._live_event_tiles = []
        now = datetime.now(timezone.utc)
        grace = timedelta(seconds=EVENT_END_GRACE_SECONDS)
        try:
            tiles = self._fetch_live_events()
        except Exception as e:
            logger.warning('[peacock] live events fetch failed: %s', e)
            tiles = []
        preview = []
        starts = {}
        for t in tiles:
            ti = t.get('tileInfo') or {}
            event_id, pvid = ti.get('id'), ti.get('providerVariantId')
            start_ms, dur = ti.get('displayStartTime'), (ti.get('duration') or {}).get('durationSeconds')
            title = ti.get('title')
            if not event_id or not pvid or not start_ms or not dur or not title:
                continue
            start_dt = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
            end_dt = start_dt + timedelta(seconds=dur)
            if end_dt + grace <= now:
                continue
            if start_dt > now + timedelta(hours=EVENT_LOOKAHEAD_HOURS):
                # The rail includes a full season's schedule (NBA games 3+
                # months out, confirmed live 2026-12-05). Keep only the next
                # 48h, like ESPN/Amazon Sports, so future games don't pile up
                # as channel rows.
                continue
            genre = (ti.get('genreList') or [{}])[0]
            sport = ((genre.get('genre') or [{}])[0]).get('title')
            league = ((genre.get('subgenre') or [{}])[0]).get('title')
            preview.append({'sport': sport or EVENT_UNCATEGORIZED, 'league': league or EVENT_UNCATEGORIZED,
                            'end': int(end_dt.timestamp())})
            if not event_matches_filter({'sport': sport, 'league': league}, self.config):
                self.excluded_channel_ids.add(f'{EVENT_CHANNEL_PREFIX}{event_id}:{pvid}')
                continue
            self._live_event_tiles.append(t)
            starts[f'{event_id}:{pvid}'] = int(start_dt.timestamp())
            logo = next((img.get('url') for img in ti.get('images') or [] if img.get('type') == 'landscape'), None)
            channels.append(ChannelData(
                source_channel_id=f'{EVENT_CHANNEL_PREFIX}{event_id}:{pvid}',
                name=title[:256],
                stream_url=f'{SCHEME}{EVENT_CHANNEL_PREFIX}{event_id}:{pvid}',
                logo_url=logo,
                stream_type='dash',
                category='Sports' if ti.get('classification') == 'SPORTS' else 'Entertainment',
                language=infer_language_from_metadata(title),
                tags=[EVENT_CHANNEL_TAG],
                sport=_channel_sport(sport, league),
                league=league,
                gracenote_mode='off',
                retire_at=end_dt + grace,
                delete_at=end_dt + grace + timedelta(hours=24),
            ))
        # The source card's sport/league picker reads this.
        self._update_cache(EVENT_PREVIEW_CACHE_KEY, {'fetched_at': int(time.time()), 'events': preview})
        if tiles:
            self._update_cache(EVENT_STARTS_CACHE_KEY, starts)
        return channels

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        guide = self.cache.get('_last_guide') or self._fetch_guide()
        by_key = {c.get('serviceKey'): c for c in guide.get('channels') or []}
        programs = []
        for ch in channels:
            items = (by_key.get(ch.source_channel_id) or {}).get('scheduleItems') or []
            for item in items:
                start = item.get('startTimeUTC')
                dur = item.get('durationSeconds')
                data = item.get('data') or {}
                if not start or not dur or not data.get('title'):
                    continue
                start_dt = datetime.fromtimestamp(start, tz=timezone.utc)
                end_dt = datetime.fromtimestamp(start + dur, tz=timezone.utc)
                rating = data.get('ageRating')
                if isinstance(rating, dict):
                    rating = rating.get('display')
                is_episode = data.get('type') == 'ASSET/EPISODE'
                programs.append(ProgramData(
                    source_channel_id=ch.source_channel_id,
                    title=data['title'],
                    start_time=start_dt,
                    end_time=end_dt,
                    description=data.get('description'),
                    poster_url=_program_poster(data.get('images')),
                    season=data.get('seasonNumber'),
                    episode=data.get('episodeNumber'),
                    rating=rating,
                    is_live=True if data.get('airingType') == 'Live' else None,
                    program_type='episode' if is_episode else None,  # ASSET/PROGRAMME is also infomercials/filler, not just movies
                    series_id=data.get('seriesUuid') or data.get('seriesId') or None,
                    episode_id=data.get('programmeUuid') or None,
                ))
        wanted = {c.source_channel_id for c in channels if c.source_channel_id.startswith(EVENT_CHANNEL_PREFIX)}
        for t in getattr(self, '_live_event_tiles', []):
            ti = t.get('tileInfo') or {}
            event_id, pvid = ti.get('id'), ti.get('providerVariantId')
            cid = f'{EVENT_CHANNEL_PREFIX}{event_id}:{pvid}'
            if cid not in wanted:
                continue
            start_ms, dur = ti.get('displayStartTime'), (ti.get('duration') or {}).get('durationSeconds')
            start_dt = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
            end_dt = start_dt + timedelta(seconds=dur)
            programs.append(ProgramData(
                source_channel_id=cid,
                title=ti.get('title') or 'Peacock Event',
                start_time=start_dt,
                end_time=end_dt,
                description=ti.get('synopsisLong') or ti.get('synopsisShort'),
                poster_url=next((img.get('url') for img in ti.get('images') or []
                                 if img.get('type') == 'landscape'), None),
                is_live=True,
            ))
        return programs

    # ── Playback / DRM ───────────────────────────────────────────────────────

    def _event_start(self, channel_id: str):
        """Cached scheduled start for an event channel, or None."""
        return (self.cache.get(EVENT_STARTS_CACHE_KEY) or {}).get(
            channel_id.removeprefix(EVENT_CHANNEL_PREFIX))

    def _raise_if_not_started(self, channel_id: str) -> None:
        """Raise StreamUnavailableError if the cached start is in the future
        by more than the tolerance window. Called at the top of resolve
        (audit_resolve delegates to resolve), so /play tunes and audits
        short-circuit BEFORE minting a playout (the audit-only pre-check
        left every pre-start tune minting one, then refusing on the
        manifest probe). Inside the tolerance
        window the cached start may be stale (event moved earlier), so
        fall through and let the manifest probe decide. Accepted tradeoff:
        an event moved earlier by MORE than the tolerance still refuses
        until the next scrape refreshes the cache — the alternative
        (always probing) reintroduces a playout mint per pre-start retry."""
        start = self._event_start(channel_id)
        if start and time.time() < start - EVENT_START_TOLERANCE_SECONDS:
            when = datetime.fromtimestamp(start, tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
            raise StreamUnavailableError(f'Peacock: event has not started yet (scheduled for {when})')

    def audit_resolve(self, raw_url: str) -> str:
        # Plain delegation: resolve() runs the same _raise_if_not_started
        # pre-check for event ids (before any playout is minted), so a
        # future event raises StreamUnavailableError here too, a due event
        # gets the entitlement check, and no-start/linear go straight
        # through. The audit records the raise as an expected verdict.
        return self.resolve(raw_url)

    def _check_event_manifest(self, channel_id: str, mpd_url: str) -> None:
        """Peacock mints a playout for an event before it airs, but the CDN has no
        manifest until the stream is up. Refuse on 404/410 (any time) and on
        5xx only inside the start window (before the cached start, or within
        EVENT_START_GRACE_SECONDS past it); anything else is left to the
        player, so a CDN refusing this probe cannot block a tune that would
        have played. 404 and 500 are the ones seen hitting this (2026-12-11).
        Answer 503 here instead of redirecting the player to a manifest that
        is not up."""
        # Single-shot probe, deliberately NOT self.session: that session's
        # retry adapter re-GETs several 5xx (incl. 500) before deciding, and
        # a 500 here already means "no manifest yet" — retrying it would
        # delay every pre-start 503 on the /play path by up to ~30s.
        try:
            r = requests.get(mpd_url, headers={'User-Agent': UA}, timeout=5, stream=True)
            status = r.status_code
            r.close()
        except requests.RequestException as e:
            logger.info('[peacock] event manifest check skipped for %s: %s', channel_id, e)
            return
        if status < 400:
            return
        if status not in (404, 410) and status < 500:
            logger.info('[peacock] event manifest check for %s returned HTTP %s; '
                        'letting the tune proceed', channel_id, status)
            return
        start = self._event_start(channel_id)
        if start and time.time() < start:
            # Kept for the message wording: resolve() short-circuits only
            # beyond the tolerance window, so a refusal landing here (inside
            # the window, or a sub-second race) still names the start time.
            when = datetime.fromtimestamp(start, tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
            raise StreamUnavailableError(f'Peacock: event has not started yet (scheduled for {when}); '
                                         f'its stream is not up (manifest HTTP {status})')
        if status >= 500 and (start is None or time.time() >= start + EVENT_START_GRACE_SECONDS):
            # Past its start by more than the grace window, a 5xx here is a
            # CDN blip, not "not up yet" — let the tune (and the player's own
            # retry) proceed instead of blocking a live event with a 503.
            logger.info('[peacock] event manifest check for %s returned HTTP %s (event already started); '
                        'letting the tune proceed', channel_id, status)
            return
        raise StreamUnavailableError(f'Peacock: event stream is not up (manifest HTTP {status})')

    def resolve(self, raw_url: str) -> str:
        channel_id = (raw_url or '').removeprefix(SCHEME)
        if channel_id.startswith(EVENT_CHANNEL_PREFIX):
            # Short-circuit a not-yet-started event before anything else:
            # no token refresh, no playout mint (each retry would otherwise
            # POST /video/playouts/event against the account just to be
            # refused on the manifest probe below).
            self._raise_if_not_started(channel_id)
        # Scrapes are hours apart but the userToken lives ~hours; refresh here
        # too or playout 400s with OVP_00007 "Expired OTT user token".
        self.pre_run_setup()
        user_token = self.config.get('user_token')
        if not user_token:
            raise RuntimeError('Peacock: not signed in — add the account email and verify the emailed code.')
        if channel_id.startswith(EVENT_CHANNEL_PREFIX):
            event_id, _, pvid = channel_id.removeprefix(EVENT_CHANNEL_PREFIX).partition(':')
            body = json.dumps({
                'contentId': f'PCKSLE:{event_id}:{pvid}',
                'providerVariantId': pvid,
                'device': self._playout_device(),
                'client': {'thirdParties': [], 'variantCapable': True},
                'parentalControlPin': '',
                'personaParentalControlRating': '9',
                'concurrencyVersion': '1',
            }, separators=(',', ':'))
            path = '/video/playouts/event'
            content_type = 'application/vnd.playevent.v1+json'
        else:
            body = json.dumps({
                'serviceKey': channel_id,
                'device': self._playout_device(),
                'client': {'thirdParties': [], 'variantCapable': True},
                'parentalControlPin': '',
                'personaParentalControlRating': '9',
                'concurrencyVersion': '1',
            }, separators=(',', ':'))
            path = '/video/playouts/live'
            content_type = 'application/vnd.playlive.v1+json'
        headers = {
            **BASE_SKYOTT, 'User-Agent': UA, 'X-SkyOTT-UserToken': user_token,
            'Content-Type': content_type, 'Accept': content_type,
        }
        headers['x-sky-signature'] = sky_signature('POST', path, '', headers, body)
        r = self.session.post(f'{OVP}{path}', data=body, headers=headers, timeout=15)
        if not r.ok:
            logger.warning('[peacock] playout %s -> HTTP %s: %s', path, r.status_code, r.text[:300])
            if 'OVP_00007' in r.text:
                # token rejected despite a not-yet-expired stamp: force a re-mint next time
                self._update_config('token_expiry', None)
        if r.status_code == 403 and 'OVP_00005' in r.text:
            raise TVENotAuthorizedError('Peacock: this account is not entitled to this channel (plan too low)')
        r.raise_for_status()
        j = r.json()
        asset = j.get('asset') or {}
        endpoints = asset.get('endpoints') or []
        if not endpoints:
            raise RuntimeError('Peacock: playout returned no endpoints')
        mpd_url = endpoints[0]['url']
        # PT4H is advertised on some channels (e.g. Dateline 24/7) but 400s at
        # every CDN on others (e.g. SNL Vault) — the rolling buffer isn't
        # actually provisioned at that duration there, confirmed live
        # 2026-12-05 across Fastly/Akamai/CloudFront. PT2H worked on every
        # channel tried; prefer it over the unreliable PT4H.
        variants = (asset.get('streamVariants') or [{}])[0].get('dvrWindowDuration') or {}
        for key in ('PT2H', 'PT4H', 'PT2M'):
            if key in variants:
                mpd_url = mpd_url.replace('$dvrWindowDuration$', variants[key]['value'])
                break
        if channel_id.startswith(EVENT_CHANNEL_PREFIX):
            self._check_event_manifest(channel_id, mpd_url)
        protection = j.get('protection') or {}
        licence_token = protection.get('licenceToken')
        if licence_token:
            dash_cache = dict(self.cache.get('dash_cache') or {})
            dash_cache[channel_id] = {
                'bt': licence_token,
                'license_url': f'{OVP}/drm/widevine/acquirelicense?bt={licence_token}',
                'cached_at': time.time(),
            }
            self._update_cache('dash_cache', dash_cache)
        logger.info('[peacock] resolved channel=%s protection=%s', channel_id, protection.get('type'))
        return mpd_url

    @staticmethod
    def _playout_device() -> dict:
        return {
            'capabilities': [
                {'protection': 'WIDEVINE', 'transport': 'DASH', 'vcodec': 'H264', 'container': 'ISOBMFF', 'acodec': 'AAC'},
                {'protection': 'NONE', 'transport': 'DASH', 'vcodec': 'H264', 'container': 'ISOBMFF', 'acodec': 'AAC'},
            ],
            'type': 'TABLET', 'platform': 'ANDROID', 'model': 'SM-T550', 'hdcpEnabled': False,
            'drmDeviceId': 'UNKNOWN', 'maxVideoFormat': 'HD', 'supportedColourSpaces': ['SDR'],
        }

    @classmethod
    def get_license_url(cls, config: dict, channel_id: str | None = None) -> str | None:
        if channel_id:
            entry = (config.get('dash_cache') or {}).get(channel_id)
            if isinstance(entry, dict) and entry.get('license_url'):
                return entry['license_url']
            return None
        return cls.license_url

    @classmethod
    def prepare_license_request(cls, challenge: bytes, config: dict, channel_id: str | None = None, **kwargs):
        entry = (config.get('dash_cache') or {}).get(channel_id or '') or {}
        bt = entry.get('bt')
        headers = {
            **BASE_SKYOTT, 'User-Agent': UA, 'X-SkyOTT-UserToken': config.get('user_token') or '',
            'Content-Type': 'application/octet-stream', 'Accept': '*/*',
        }
        query = f'bt={bt}' if bt else ''
        headers['x-sky-signature'] = sky_signature('POST', '/drm/widevine/acquirelicense', query, headers, challenge)
        return challenge, headers
