from __future__ import annotations

import base64
import gzip
import json
import logging
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlparse

import requests

from .base import BaseScraper, ChannelData, ConfigField, ProgramData
from .fox_tve import FoxTVEScraper, CHANNELS as FOX_TVE_CHANNELS, _jwt_exp, _jwt_payload
from ..config_store import load_source_cache, persist_source_cache_updates
from ..gracenote_map import resolve_gracenote
from ..tve.adobe_pass import MvpdCooldownMixin, TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

_SCHEME = 'fox-one://'
_API_BASE = 'https://api.fox.com/dtc'
_LIVE_PAGE = '/product/page/v1/landing/653897111489?page={page}&size=25'
_API_KEY = 'sVMTVogE67faKqBLOlZBVoYuay2FquzW'
_PLAYBACK_API = 'https://prod.api.digitalvideoplatform.com/foxdtc/v3.0/watchlive'
_ID_BASE = 'https://id.fox.com'
_HYDRA_TOKEN_API = f'{_ID_BASE}/identityhydra/oauth2/token'
_HYDRA_CLIENT_ID = '21af937a-0ed4-4321-b87f-51d3b93976d4'
# Platform-level API Gateway key fronting id.fox.com's mvpd/regcode endpoints; distinct
# from _API_KEY, which identifies the FOX One client app itself (sent alongside it).
_PLATFORM_API_KEY = '049f8b7844b84b9cb5f830f28f08648c'
_ENT_BASE = 'https://ent.fox.com'
_ADOBE_AUTHENTICATE_HOST = 'api.auth.adobe.com'
_TOKEN_REFRESH_SKEW = 300
_LOCATION_TTL = 6 * 60 * 60
_ENTITLEMENTS_TTL = 6 * 60 * 60
# Direct (FOX One subscription) sign-in: FOX's own TV-code flow, then its own
# token refresh. These tokens are not accepted by identityhydra above.
_REGCODE_API = f'{_ID_BASE}/accountregcode/v2/accountregcode'
_ACCOUNT_TOKEN_API = f'{_ID_BASE}/account/token/v2'
LINK_STATUS_KEY = 'fox_one:link:status'
DIRECT_CACHE_KEY = 'fox_one_direct'
_DIRECT_LOCK_KEY = 'fox_one:direct_refresh_lock'
_DIRECT_SIGNIN_LOST = 'FOX no longer accepts the saved sign-in. Get a new code.'
_LINK_TIMEOUT = 600
_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36'


@dataclass(frozen=True)
class FoxOneChannel:
    source_channel_id: str
    name: str
    container_id: str
    call_sign: str
    target_fox_tve_id: str | None
    logo_url: str | None
    category: str
    gracenote_id: str | None = None

    @property
    def stream_url(self) -> str:
        target = self.target_fox_tve_id or '-'
        return f'{_SCHEME}{self.source_channel_id}/{target}/{self.container_id}'


# Browser profile for a separate FOX One TV-provider login. Kept apart from
# the shared TVE profile (/data/browser_profiles/mvpd_tve): a provider's
# remembered-device cookies and single sign-on there belong to the shared
# account and would otherwise sign FOX One in as that account without ever
# showing a password prompt.
OWN_PROFILE_DIR = '/data/browser_profiles/fox_one'
SHARED_PROFILE_DIR = '/data/browser_profiles/mvpd_tve'


@dataclass(frozen=True)
class FoxOneMvpdLogin:
    """Which TV-provider (MVPD) account FOX One signs in with — the shared
    one from Settings > TV Everywhere, or FOX One's own separate login."""
    mso_id: str
    username: str
    password: str
    cookie_jar: dict | None
    shared: bool


_SUPPORTED_BY_CALL_SIGN: dict[str, tuple[str, str, str]] = {
    'FOX': ('fox_sports_fox', 'FOX', 'Sports'),
    'FS1': ('fox_sports_fs1', 'FS1', 'Sports'),
    'FS2': ('fox_sports_fs2', 'FS2', 'Sports'),
    'BTN': ('fox_sports_btn', 'Big Ten Network', 'Sports'),
    'FOXD': ('fox_deportes', 'FOX Deportes', 'Sports'),
    'FWX': ('fox_weather', 'Fox Weather', 'News'),
    'FBN': ('fox_business', 'Fox Business Network', 'Business'),
    'FNC': ('fox_news', 'Fox News Channel', 'News'),
}

_TITLE_TO_CALL_SIGN = {
    'B1G': 'BTN',
    'B10': 'BTN',
    'FOXD': 'FOXD',
    'FWX': 'FWX',
    'FBN': 'FBN',
    'FNC': 'FNC',
}

_CHANNEL_OVERRIDES: dict[str, tuple[str, str]] = {
    'FSD': ('FOX Sports Digital', 'Sports'),
    'LIVENOW': ('LiveNOW from FOX', 'News'),
    'SOUL': ('FOX Soul', 'Entertainment'),
    'TMZ': ('TMZ', 'Entertainment'),
    'TMZFO': ('TMZ', 'Entertainment'),
    'FXNA': ('FOX Nation', 'Entertainment'),
    'FXNB': ('FOX Nation Binge', 'Entertainment'),
    'FXN1': ('FOX Nation 1', 'Entertainment'),
    'FXN2': ('FOX Nation 2', 'Entertainment'),
    # Was a mislabeled rotating slot ("FOX Movies" airing Masked Singer) and
    # excluded until 2026-10-17, when it was confirmed as a 24/7 Masked Singer
    # channel (container art, station brand "Masked", every guide row). Its
    # Gracenote station_id is still "TBD", so it gets no gracenote_id.
    'FMSC': ('The Masked Singer', 'Entertainment'),
    'FMSCFO': ('The Masked Singer', 'Entertainment'),
}

# Channels whose networks_info logo is only the generic "FOX Digital" mark;
# their own station logo is the real one.
_STATION_LOGO_FIRST = {'FMSC', 'FMSCFO'}

_EXCLUDED_CALL_SIGNS: set[str] = set()


def _headers() -> dict[str, str]:
    return {
        'User-Agent': _UA,
        'Accept': 'application/json',
        'Content-Type': 'application/json',
        'Origin': 'https://www.fox.com',
        'Referer': 'https://www.fox.com/',
        'x-fox-apikey': _API_KEY,
        'x-fox-client': 'app_version:3.61.0;os:Windows;os_version:19.0.0;platform:web',
    }


def _slug(value: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', value.lower()).strip('-')


def _decode_location_part(value: str) -> dict:
    """One comma-separated half of the opaque x-platform-location blob is
    itself base64 JSON (see _ensure_platform_location) — decode it back out
    to pull the plain zip/DMA values location-gated content APIs want as
    separate headers (see _location_headers)."""
    try:
        padded = value + '=' * (-len(value) % 4)
        data = json.loads(base64.b64decode(padded))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None


def _parse_date(value: str | None):
    dt = _parse_time(value)
    return dt.date() if dt else None


def _image(images: dict | None, *keys: str) -> str | None:
    if not isinstance(images, dict):
        return None
    for key in keys:
        url = images.get(key)
        if isinstance(url, str) and url:
            return url
    return None


def _genre(item: dict, fallback: str) -> str:
    for genre in item.get('genre_metadata') or []:
        if isinstance(genre, dict) and genre.get('genre_type') == 'primary' and genre.get('display_name'):
            return genre['display_name']
    if item.get('is_sportingevent'):
        return 'Sports'
    return fallback


def _stream_parts(raw_url: str) -> tuple[str, str | None, str | None]:
    if not raw_url.startswith(_SCHEME):
        raise ValueError(f'Unsupported FOX One stream URL: {raw_url}')
    parsed = urlparse(raw_url)
    parts = [part for part in parsed.path.split('/') if part]
    target = parts[0] if parts and parts[0] != '-' else None
    container_id = parts[1] if len(parts) > 1 else None
    return parsed.netloc, target, container_id


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _direct_headers(extra: dict | None = None) -> dict[str, str]:
    return {'User-Agent': _UA, 'Accept': 'application/json', 'Origin': 'https://www.fox.com',
            'Referer': 'https://www.fox.com/', 'x-api-key': _API_KEY, **(extra or {})}


def _direct_session(data: dict, device_id: str, previous: dict | None = None) -> dict:
    access = (data.get('accessToken') or '').strip()
    return {'access': access,
            'access_exp': float(_jwt_exp(access) or (time.time() + 3600)),
            'refresh': data.get('refreshToken') or (previous or {}).get('refresh'),
            'device_id': device_id}


def start_link() -> dict:
    """A new TV code for the user to enter at go.fox.com."""
    device_id = str(uuid.uuid4())
    r = requests.post(_REGCODE_API, headers=_direct_headers(), timeout=20,
                      json={'deviceId': device_id, 'isRegister': False, 'isMvpd': False})
    data = (r.json() or {}) if r.ok else {}
    if not data.get('code'):
        raise TVEAuthError(f'FOX One: no sign-in code (HTTP {r.status_code})')
    host = (data.get('activationURL') or 'go.fox.com').strip()
    return {'code': data['code'], 'device_id': device_id,
            'url': host if host.startswith('http') else f'https://{host}',
            'expires_at': float(data.get('expires') or (time.time() + 300))}


def link_status(ctx: dict, state: str, message: str = '') -> dict:
    return {'state': state, 'message': message, 'code': ctx['code'], 'url': ctx['url']}


def poll_link(ctx: dict) -> dict | None:
    """None while the code hasn't been entered; the signed-in response after."""
    body = {'deviceId': ctx['device_id'], 'regCode': ctx['code']}
    r = requests.post(f'{_REGCODE_API}/poll', headers=_direct_headers(), timeout=20,
                      json={'deviceID': ctx['device_id'], 'regcode': ctx['code'], **body})
    if r.status_code == 429 or r.status_code >= 500:
        return None
    if not r.ok:
        raise TVEAuthError(f'FOX One sign-in: HTTP {r.status_code}')
    if not str((r.json() or {}).get('status') or '').startswith('DONE'):
        return None
    r = requests.post(f'{_REGCODE_API}/jwt', timeout=20,
                      headers=_direct_headers({'X-Delegated-Auth-Flow': 'true'}), json=body)
    data = (r.json() or {}) if r.ok else {}
    if not data.get('accessToken') or not data.get('refreshToken'):
        raise TVEAuthError(f'FOX One signed in but returned no lasting token (HTTP {r.status_code})')
    return data


def run_link(ctx: dict) -> None:
    """RQ job: wait for the code to be entered, then save the session on the
    fox_one source and rescrape. Quits quietly once LINK_STATUS_KEY names a
    different code or is gone (cancelled)."""
    import redis

    from app.worker import flask_app
    from ..extensions import db
    from ..models import Source

    with flask_app.app_context():
        r = redis.from_url(flask_app.config['REDIS_URL'])

        def superseded() -> bool:
            raw = r.get(LINK_STATUS_KEY)
            return not raw or json.loads(raw).get('code') != ctx['code']

        def set_status(state: str, message: str = '') -> None:
            if not superseded():
                r.setex(LINK_STATUS_KEY, 720, json.dumps(link_status(ctx, state, message)))

        deadline = min(ctx['expires_at'], time.time() + _LINK_TIMEOUT)
        data = None
        try:
            while time.time() < deadline and not superseded():
                try:
                    data = poll_link(ctx)
                except requests.RequestException as exc:
                    logger.info('[fox-one] sign-in poll failed, retrying: %s', type(exc).__name__)
                if data:
                    break
                time.sleep(5)
        except Exception as exc:  # noqa: BLE001
            logger.warning('[fox-one] direct sign-in failed: %s', exc)
            set_status('error', str(exc)[:300])
            return
        if not data:
            if not superseded():
                set_status('expired', 'The code expired before it was entered.')
            return

        src = Source.query.filter_by(name='fox_one').first()
        if not src:
            set_status('error', 'FOX One source no longer exists.')
            return
        cfg = dict(src.config or {})
        for key in ('signin_error', 'signin_error_at', 'platform_location', 'platform_location_cached_at'):
            cfg.pop(key, None)
        cfg.update({'signin_method': 'direct', 'direct_signed_in_at': int(time.time()),
                    'direct_email': data.get('email') or ''})
        persist_source_cache_updates(src.id, {
            DIRECT_CACHE_KEY: _direct_session(data, data.get('deviceId') or ctx['device_id']),
            'entitlements': None,
        })
        src.config = cfg
        db.session.commit()
        logger.info('[fox-one] signed in with a FOX One account')
        set_status('success')
        if src.is_enabled:
            from ..routes.tasks import trigger_scrape
            trigger_scrape('fox_one', force_full=True)


class FoxOneScraper(MvpdCooldownMixin, BaseScraper):
    source_name = 'fox_one'
    added_in = '5.0.0'
    display_name = 'FOX One'
    source_category = 'premium'
    is_premium = True
    scrape_interval = 720
    stream_audit_enabled = True
    config_schema = [
        ConfigField(
            'home_zip_code',
            'Home ZIP code',
            placeholder='10001',
            help_text='Optional. Picks your local FOX station and regional blackouts; left blank, FOX guesses from this server\'s location.',
        ),
        ConfigField(
            'signin_method',
            'Sign in with',
            field_type='select',
            default='shared',
            options=[
                {'value': 'shared', 'label': 'My TV provider from Settings > TV Everywhere'},
                {'value': 'own', 'label': 'A different TV provider account, just for FOX One'},
                {'value': 'direct', 'label': 'My own FOX One subscription (TV code)'},
            ],
        ),
        ConfigField('mvpd_provider_id', 'TV provider'),
        ConfigField('mvpd_username', 'TV provider username', placeholder='username or email'),
        ConfigField('mvpd_password', 'TV provider password', field_type='password', secret=True),
        ConfigField(
            'refresh_token',
            'FOX One refresh token (fallback)',
            field_type='password',
            secret=True,
            hidden=True,
            help_text='Optional fallback used only if no linked TV-provider (MVPD) account is configured, or MVPD re-auth fails. Capture the identityhydra refresh_token from an authenticated fox.com browser session. Anonymous-only: cannot unlock paid FOX Sports channels.',
        ),
        ConfigField(
            'access_token',
            'FOX One access token (advanced)',
            field_type='password',
            secret=True,
            hidden=True,
            placeholder='Bearer ...',
            help_text='Optional fallback for debugging. The scraper refreshes this automatically through the linked TV-provider (MVPD) account when configured.',
        ),
        ConfigField(
            'platform_location',
            'FOX One platform location (advanced)',
            field_type='password',
            secret=True,
            hidden=True,
            help_text='Optional fallback for debugging. The scraper derives and refreshes this automatically from FOX location services.',
        ),
    ]

    def _location_headers(self) -> dict[str, str]:
        """Extra headers FOX's real web client sends on every product/curated
        content call, confirmed via a real-browser HAR capture
        (dev/foxone/4.har): without these, the two D2C_LR_LINEAR_GUIDE
        containers on the live landing page (the local-affiliate slot) come
        back with item_count: 0 even though they're listed — the anonymous
        _headers() alone only gets you the fixed national lineup. Distinct
        from the opaque x-platform-location value _dtc_headers() uses for
        *playback* — this API wants the zip/DMA split into their own plain
        headers, plus a bearer token under a different header name
        (x-fox-userauth, not x-access-token).

        x-fox-zipcode/x-fox-dma must be the ACCOUNT'S HOME location (the
        home_zip_code config), not the caller's IP-geolocated
        "current" location — confirmed live 2026-08-12: sending the IP-geo
        zip/DMA there populated whichever market this server's own outbound
        IP happens to geolocate to (Ohio, in this box's case) and left the
        SECOND local-guide container empty; sending the account's actual home
        zip/DMA in all four fields populated BOTH containers with that home
        market's real local stations instead. This is what makes
        home_zip_code do something real rather than being a red herring next
        to server-side IP geolocation.

        Best-effort: swallows any auth/location failure and returns {} so an
        install with no TV-provider (MVPD) account configured still gets the national
        lineup exactly as before, just without the location-gated local
        channel.
        """
        try:
            access_token = self._ensure_access_token()
            combined = self._ensure_platform_location(access_token)
        except Exception:
            return {}
        parts = combined.split(',')
        home = _decode_location_part(parts[1]) if len(parts) > 1 else {}
        headers = {'x-fox-userauth': f'Bearer {access_token}'}
        if home.get('home_zip_code'):
            headers['x-fox-zipcode'] = str(home['home_zip_code'])
            headers['x-fox-home-zipcode'] = str(home['home_zip_code'])
        if home.get('home_metro_code'):
            headers['x-fox-dma'] = str(home['home_metro_code'])
            headers['x-fox-home-dma'] = str(home['home_metro_code'])
        try:
            entitlements = self._ensure_entitlements(access_token)
        except Exception:
            entitlements = ''
        if entitlements:
            headers['x-fox-content-entitlement'] = base64.b64encode(gzip.compress(entitlements.encode())).decode()
        return headers

    def _get_json(self, path_or_url: str) -> dict:
        if path_or_url.startswith('http'):
            url = path_or_url
        else:
            url = f'{_API_BASE}/{path_or_url.lstrip("/")}'
        headers = {**_headers(), **self._location_headers()}
        r = self.session.get(url, headers=headers, timeout=30)
        r.raise_for_status()
        data = r.json()
        if not data.get('status'):
            error = data.get('error') or {}
            raise RuntimeError(error.get('err_msg') or error.get('err_str') or f'FOX One API failed for {url}')
        return data.get('data') or {}

    def _container_page(self, uri: str) -> dict:
        return self._get_json(uri)

    def _epg_page(self, uri: str) -> dict:
        # FOX intermittently answers a single guide page with 424/5xx while the
        # pages around it are fine (seen 2026-10-08, page 5 of one channel).
        for attempt in range(3):
            try:
                return self._container_page(uri)
            except requests.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else 0
                body = (exc.response.text or '')[:300] if exc.response is not None else ''
                logger.warning(
                    '[fox-one] guide page HTTP %s (attempt %d/3) for %s: %s',
                    status, attempt + 1, uri, body,
                )
                if attempt == 2 or not (status == 424 or status >= 500):
                    raise
            except (requests.ConnectionError, requests.Timeout) as exc:
                logger.warning('[fox-one] guide page request failed (attempt %d/3) for %s: %s', attempt + 1, uri, exc)
                if attempt == 2:
                    raise
            time.sleep(1 + attempt)

    def _discover_channels(self) -> list[FoxOneChannel]:
        # Empty event slots fill the list, pushing real channels past page 1.
        containers: list = []
        for number in range(1, 9):
            batch = self._get_json(_LIVE_PAGE.format(page=number)).get('containers') or []
            containers.extend(batch)
            if len(batch) < 25:
                break
        channels: list[FoxOneChannel] = []
        seen: set[str] = set()

        for container in containers:
            if not isinstance(container, dict):
                continue
            uri = container.get('uri')
            container_id = str(container.get('container_id') or '')
            if not uri or not container_id:
                continue

            detail = self._container_page(uri)
            items = detail.get('items') or []
            first = next((item for item in items if isinstance(item, dict)), {})
            call_sign = str(first.get('call_sign') or _TITLE_TO_CALL_SIGN.get(str(container.get('title') or ''), '')).upper()
            if not call_sign:
                network = str(first.get('network') or '').upper()
                if network == 'FOX':
                    call_sign = 'FOX'
            if not call_sign or call_sign in seen:
                continue
            if call_sign in _EXCLUDED_CALL_SIGNS:
                seen.add(call_sign)
                continue

            supported = _SUPPORTED_BY_CALL_SIGN.get(call_sign)
            override = _CHANNEL_OVERRIDES.get(call_sign)
            target_id = supported[0] if supported else None
            fallback_name = (supported[1] if supported else None) or (override[0] if override else call_sign)
            category = (supported[2] if supported else None) or (override[1] if override else 'Entertainment')
            if override:
                name = override[0]
            elif supported:
                name = str(first.get('network') or first.get('station_name') or fallback_name)
            else:
                # Unmapped call signs are local-affiliate/sister stations discovered
                # via the geo-personalized live guide (see _location_headers) —
                # their item's `network` field is just the generic literal
                # "FOX"/"MNTV", not a real station name, so skip straight to the
                # call sign instead of that unhelpful generic value.
                name = str(first.get('station_name') or fallback_name)
            logo = (
                (first.get('station_affiliate_logo') if call_sign in _STATION_LOGO_FIRST else None)
                or _image(first.get('networks_info', [{}])[0].get('images') if first.get('networks_info') else None, 'primary', 'secondary')
                or first.get('station_affiliate_logo')
                or _image(detail.get('images'), 'primary')
                or _image(container.get('images'), 'primary')
                or (FOX_TVE_CHANNELS[target_id].logo_url if target_id in FOX_TVE_CHANNELS else None)
            )
            gracenote = first.get('gracenote') if isinstance(first.get('gracenote'), dict) else {}
            # FOX's API returns the literal placeholder string "TBD" for
            # station_id on channels it hasn't assigned a real Gracenote ID
            # to yet (confirmed live 2026-08-10) — stored as-is that becomes a
            # bogus gracenote_id that breaks Channels DVR guide matching once
            # routed through the Gracenote-variant output.
            raw_station_id = str(gracenote.get('station_id') or '').strip()
            upstream_gracenote_id = raw_station_id if raw_station_id and raw_station_id.upper() != 'TBD' else None
            # FOX's own API supplies a real ID for most national channels, but
            # not always (TBD placeholder, or missing entirely) — fall back to
            # the community call-sign map (local-affiliate rows are market-
            # specific and simply won't have an entry there).
            gracenote_id = resolve_gracenote('fox_one', upstream_id=upstream_gracenote_id, lookup_key=call_sign.lower())
            channels.append(FoxOneChannel(
                source_channel_id=call_sign.lower(),
                name=name,
                container_id=container_id,
                call_sign=call_sign,
                target_fox_tve_id=target_id,
                logo_url=logo,
                category=category,
                gracenote_id=gracenote_id,
            ))
            seen.add(call_sign)
        return channels

    def fetch_channels(self):
        return [
            ChannelData(
                source_channel_id=channel.source_channel_id,
                name=channel.name,
                slug=f'fox-one-{_slug(channel.name)}',
                logo_url=channel.logo_url,
                stream_url=channel.stream_url,
                stream_type='hls',
                category=channel.category,
                language='en',
                country='US',
                gracenote_id=channel.gracenote_id,
                guide_key=f'FOXONE:{channel.source_channel_id.upper()}',
                description=None,
            )
            for channel in self._discover_channels()
        ]

    def fetch_epg(self, channels, **kwargs):
        by_id = {channel.source_channel_id: channel for channel in self._discover_channels()}
        wanted = {ch.source_channel_id for ch in channels}
        programs: list[ProgramData] = []

        for source_channel_id in wanted:
            channel = by_id.get(source_channel_id)
            if not channel:
                continue
            uri = f'/product/curated/container/v1/live-geo/detail/{channel.container_id}?page=1&size=15'
            channel_start = len(programs)
            for _ in range(30):
                try:
                    data = self._epg_page(uri)
                except requests.RequestException as exc:
                    # A deep page failing shouldn't discard the guide already
                    # collected; a channel with nothing at all still raises so
                    # a real outage or auth failure surfaces on the source.
                    if len(programs) == channel_start:
                        raise
                    logger.warning(
                        '[fox-one] %s: guide page failed, keeping %d programs already fetched: %s',
                        source_channel_id, len(programs) - channel_start, exc,
                    )
                    break
                for item in data.get('items') or []:
                    if not isinstance(item, dict):
                        continue
                    start = _parse_time(item.get('start_time'))
                    end = _parse_time(item.get('end_time'))
                    if not start or not end or end <= start:
                        continue
                    images = item.get('images') if isinstance(item.get('images'), dict) else {}
                    programs.append(ProgramData(
                        source_channel_id=source_channel_id,
                        title=item.get('title') or channel.name,
                        description=item.get('description'),
                        start_time=start,
                        end_time=end,
                        poster_url=_image(images, 'still', 'video_list', 'series_list', 'series_detail', 'dcg_mark_poster'),
                        category=_genre(item, channel.category),
                        rating=(item.get('ratings') or [{}])[0].get('rating') if item.get('ratings') else None,
                        season=item.get('season_number') or None,
                        episode=item.get('episode_number') or None,
                        original_air_date=_parse_date(item.get('first_release_date')),
                        is_live=item.get('airing_type') == 'live',
                        series_id=item.get('series_id'),
                        episode_id=item.get('entity_id') or item.get('tms_id') or item.get('foxipedia_id'),
                    ))
                next_uri = ((data.get('scroll') or {}).get('next') or '').replace('\\u0026', '&')
                if not next_uri or next_uri == uri:
                    break
                uri = next_uri
        return programs

    def _current_asset_id(self, container_id: str | None) -> str | None:
        if not container_id:
            return None
        data = self._container_page(f'/product/curated/container/v1/live-geo/detail/{container_id}?page=1&size=15')
        now = _now_utc()
        fallback = None
        for item in data.get('items') or []:
            if not isinstance(item, dict):
                continue
            asset_id = item.get('entity_id')
            if not asset_id:
                continue
            fallback = fallback or asset_id
            start = _parse_time(item.get('start_time'))
            end = _parse_time(item.get('end_time'))
            if start and end and start <= now < end:
                return asset_id
        return fallback

    def _clean_token(self, value: str | None) -> str:
        token = (value or '').strip()
        if token.lower().startswith('bearer '):
            token = token[7:].strip()
        return token

    def _ensure_device_id(self) -> str:
        if self._signin_method() == 'direct':
            # The direct session is tied to the device that asked for its code.
            device_id = self._direct_stored().get('device_id')
            if device_id:
                return device_id
        device_id = (self.config.get('device_id') or '').strip()
        if not device_id:
            device_id = str(uuid.uuid4())
            self._update_config('device_id', device_id)
        return device_id

    def _token_expires_at(self) -> float:
        for key in ('access_expires_at', 'access_token_expires_at'):
            try:
                expires = float(self.config.get(key) or 0)
            except (TypeError, ValueError):
                expires = 0
            if expires > 10_000_000_000:
                expires /= 1000
            if expires:
                return expires
        return 0

    def _signin_method(self) -> str:
        method = (self.config.get('signin_method') or '').strip()
        return method if method in ('own', 'direct') else 'shared'

    def _source_id(self) -> int | None:
        from ..models import Source

        row = Source.query.with_entities(Source.id).filter_by(name='fox_one').first()
        return row[0] if row else None

    def _direct_stored(self, *, reload: bool = False) -> dict:
        if reload:
            source_id = self._source_id()
            if source_id:
                sess = load_source_cache(source_id).get(DIRECT_CACHE_KEY) or {}
                self.cache[DIRECT_CACHE_KEY] = sess
        return self.cache.get(DIRECT_CACHE_KEY) or {}

    def _direct_access_token(self) -> str:
        """The direct subscription's access token, renewed when due. FOX hands
        out a new refresh token on renewal, so only one process renews at a time
        and the result is saved at once."""
        def usable(s):
            return s.get('access') and float(s.get('access_exp') or 0) > time.time() + _TOKEN_REFRESH_SKEW

        sess = self._direct_stored()
        if usable(sess):
            return sess['access']
        lock = None
        try:
            import redis
            from flask import current_app

            lock = redis.from_url(current_app.config['REDIS_URL']).lock(
                _DIRECT_LOCK_KEY, timeout=40, blocking_timeout=15)
            if not lock.acquire():
                lock = None
        except Exception:  # noqa: BLE001 — renewing unlocked beats not playing
            lock = None
        try:
            sess = self._direct_stored(reload=True)
            if usable(sess):
                return sess['access']
            if not sess.get('refresh'):
                raise TVEAuthError('FOX One: sign in with a code on the Sources page.')
            # The refresh token is part of the URL: never log it or the response URL.
            try:
                r = self.session.post(
                    f'{_ACCOUNT_TOKEN_API}/{sess["refresh"]}', timeout=20,
                    headers=_direct_headers({'Authorization': f'Bearer {sess.get("access")}'}),
                    json={'deviceId': sess.get('device_id')})
            except requests.RequestException as exc:
                raise TVEAuthError(f'FOX One: could not renew the sign-in ({type(exc).__name__}); will retry.') from None
            if r.status_code in (400, 401, 403, 404):
                self._direct_signin_lost(r.status_code)
                raise TVEAuthError(f'FOX One: {_DIRECT_SIGNIN_LOST}')
            data = r.json() if r.ok else {}
            if not data.get('accessToken'):
                raise TVEAuthError(f'FOX One: renewing the sign-in returned HTTP {r.status_code}; will retry.')
            sess = _direct_session(data, sess.get('device_id'), sess)
            self.cache[DIRECT_CACHE_KEY] = sess
            source_id = self._source_id()
            if source_id:
                persist_source_cache_updates(source_id, {DIRECT_CACHE_KEY: sess})
            logger.info('[fox-one] renewed the direct sign-in')
            return sess['access']
        finally:
            if lock is not None:
                try:
                    lock.release()
                except Exception:  # noqa: BLE001
                    pass

    def _direct_signin_lost(self, status: int) -> None:
        logger.warning('[fox-one] %s (HTTP %s)', _DIRECT_SIGNIN_LOST, status)
        self._update_config('direct_signed_in_at', 0)
        self._update_config('signin_error', _DIRECT_SIGNIN_LOST)
        self._update_config('signin_error_at', int(time.time()))

    def _mvpd_login(self) -> FoxOneMvpdLogin | None:
        """The TV-provider login FOX One is set up to use, or None if it has
        none (then only the hidden refresh_token fallback can sign in)."""
        if self._signin_method() == 'direct':
            return None
        if self._signin_method() == 'own':
            mso_id = (self.config.get('mvpd_provider_id') or '').strip()
            if not mso_id:
                return None
            return FoxOneMvpdLogin(
                mso_id=mso_id,
                username=(self.config.get('mvpd_username') or '').strip(),
                password=self.config.get('mvpd_password') or '',
                cookie_jar=None,
                shared=False,
            )

        from ..tve.accounts import shared_tve_account

        account = shared_tve_account()
        if not (account and account.is_enabled and account.has_credentials()):
            return None
        cfg = account.config or {}
        return FoxOneMvpdLogin(
            mso_id=(cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or cfg.get('adobe_mso_id') or 'Cox').strip(),
            username=account.username or '',
            password=account.password or '',
            cookie_jar=cfg.get('xfinity_cookie_jar'),
            shared=True,
        )

    def record_signin_result(self, login: FoxOneMvpdLogin, error: str | None, *, how: str = '') -> None:
        """Record a sign-in outcome on the FOX One source (shown on its card),
        and on the shared TV-provider account when that's the one used."""
        from .. import db
        from ..tve.accounts import shared_tve_account

        if error:
            self._update_config('signin_error', error[:300])
            self._update_config('signin_error_at', int(time.time()))
        else:
            self._update_config('signin_error', '')
            self._update_config('signin_error_at', 0)
        if not login.shared:
            return
        account = shared_tve_account()
        if not account:
            return
        account.last_auth_status = 'error' if error else 'ok'
        account.last_auth_message = (
            f'FOX One {login.mso_id} MVPD auth failed: {error}' if error
            else f'FOX One access token obtained through {login.mso_id} MVPD{how}.'
        )[:500]
        account.last_auth_at = datetime.now(timezone.utc)
        db.session.commit()

    def _home_zip_code(self) -> str:
        """The FOX One source's own home ZIP, falling back to the value
        older installs saved on the shared TV-provider account (Settings >
        TV Everywhere) before FOX One moved to Premium Sources."""
        own = (self.config.get('home_zip_code') or '').strip()
        if own:
            return own
        from ..tve.accounts import shared_tve_account

        account = shared_tve_account()
        return ((account.config or {}).get('home_zip_code') or '').strip() if account else ''

    @staticmethod
    def _foxone_auth_headers() -> dict[str, str]:
        return {
            'Accept': 'application/json',
            'x-api-key': _PLATFORM_API_KEY,
            'x-ori-client-api-key': _API_KEY,
            'Referer': 'https://auth.fox.com/',
            'Origin': 'https://auth.fox.com',
        }

    def _foxone_mvpd_register(self, mso_id: str):
        """Registers a FOX One adobeauthn/regcode request and returns
        (session, request_id, device_id, mso_login_url, page_response)
        without completing any login — this is the scripted part that's
        never blocked by an MSO's bot defense. Split out of
        _authenticate_via_mvpd() (2026-08-17) so a browser-assisted pairing
        (app.worker.run_foxone_browser_login) can drive this registration
        scripted, then hand a real browser just the mso_login_url/
        page_response instead of the whole method needing a synchronous,
        blocking login_to_mvpd() call it can't make for MSOs that require a
        human (YouTubeTV, Sling).

        A device_id can get stuck replaying an old, never-completed MVPD-link
        request — adoberegcode just echoes our own redirect_url back as a no-op
        authenticateURL instead of a real api.auth.adobe.com link, and retrying
        with the same device_id never clears it. One retry with a freshly minted
        device_id always gets a clean slot, so that's tried automatically before
        giving up — no manual "re-auth" button needed."""
        for attempt in range(2):
            device_id = self._ensure_device_id()
            xid = str(uuid.uuid4())
            session = self.new_session(headers={'User-Agent': _UA})

            start_url = (
                f'{_ID_BASE}/adobeauthn/v1/auth?client_id={_HYDRA_CLIENT_ID}&device_id={device_id}'
                '&redirect_uri=https%3A%2F%2Fwww.fox.com%2Fcallback'
                f'&options=apikey%3D{_API_KEY}%26xid%3D{xid}'
            )
            r = session.get(start_url, allow_redirects=True, timeout=20)
            r.raise_for_status()
            match = re.search(r'request_id=([^&]+)', r.url)
            if not match:
                raise RuntimeError('FOX One adobeauthn did not return a request_id')
            request_id = match.group(1)

            headers = self._foxone_auth_headers()
            # The redirect_url must be the SPA's own /callback route with polling_mvpd
            # and a flat apikey param appended, matching what the real fox.com frontend
            # sends — not the bare landing-page URL adobeauthn redirected to (r.url).
            # A mismatched redirect_url makes adoberegcode degrade to echoing it back
            # as a no-op authenticateURL instead of a real api.auth.adobe.com link,
            # which just serves FOX's generic (long-cached, often stale) landing page.
            callback_url = r.url.replace('/foxone/mvpd?', '/foxone/mvpd/callback?', 1)
            redirect_url = f'{callback_url}&polling_mvpd={mso_id}&apikey={_API_KEY}'
            params = {'mvpd_id': mso_id, 'device_id': device_id, 'first_screen': 'true', 'redirect_url': redirect_url}
            r2 = session.get(f'{_ID_BASE}/regcode/v1/adoberegcode', params=params, headers=headers, timeout=20)
            r2.raise_for_status()
            auth_url = r2.json().get('authenticateURL')
            if not auth_url:
                raise RuntimeError('FOX One adoberegcode did not return authenticateURL')

            if urlparse(auth_url).netloc == _ADOBE_AUTHENTICATE_HOST:
                break
            if attempt == 0:
                self._update_config('device_id', '')
                self._update_config('platform_location', '')
                self._update_config('platform_location_cached_at', 0)
                continue
            raise RuntimeError(
                f'FOX One adoberegcode returned a non-Adobe authenticateURL host '
                f'even after a fresh device_id: {urlparse(auth_url).netloc}'
            )

        r3 = session.get(auth_url, allow_redirects=False, timeout=20)
        mso_login_url = r3.headers.get('location') or ''
        return session, request_id, device_id, mso_login_url, r3

    def _foxone_mvpd_finish(self, session, request_id: str, device_id: str, mso_id: str) -> tuple[str, float]:
        """The requests/complete + checkauthn tail — split out of
        _authenticate_via_mvpd() (2026-08-17) so a browser-assisted pairing
        (app.worker.run_foxone_browser_login) can call it once a human has
        completed the MVPD's own login, same as _authenticate_via_mvpd()
        calls it right after a scripted login completes. `session`
        must be the SAME one _foxone_mvpd_register() returned (FOX binds the
        completed login server-side to `request_id`/`device_id`, not to a
        particular session, but this endpoint still expects the session that
        carries the earlier adobeauthn/regcode cookies)."""
        headers = self._foxone_auth_headers()
        rc = session.post(
            f'{_ID_BASE}/adobeauthn/v1/requests/complete',
            json={'request_id': request_id, 'mvpd_id': mso_id, 'status': 'authenticated'},
            headers={**headers, 'Content-Type': 'application/json'},
            timeout=20,
        )
        rc.raise_for_status()
        if not rc.json().get('redirect_to'):
            raise RuntimeError('FOX One MVPD completion did not report success')

        check = session.get(
            f'{_ID_BASE}/adobeauthn/v3/checkauthn',
            params={'device_id': device_id, 'requestor': 'foxone', 'client_id': _HYDRA_CLIENT_ID},
            headers=headers,
            timeout=20,
        )
        check.raise_for_status()
        access_token = self._clean_token(check.json().get('accessToken'))
        if not access_token:
            raise RuntimeError('FOX One checkauthn did not return accessToken')

        expires_at = _jwt_exp(access_token) or (time.time() + 3600)
        return access_token, expires_at

    def _authenticate_via_mvpd(
        self, mso_id: str, username: str, password: str, cookie_jar: dict | None = None,
    ) -> tuple[str, float]:
        """Link this device to FOX One's entitlement system through an MVPD
        (TV-provider) sign-in, mirroring the same Adobe Pass SAML dance
        fox_tve.py already automates — just via FOX One's own adobeauthn/
        regcode endpoints instead of fox_tve's legacy api3.fox.com ones.
        Tokens from the two are not interchangeable (different OAuth
        client_id), so FOX One needs its own pass at this.

        The MVPD's actual sign-in mechanics live in app/tve/mvpd/ via
        login_to_mvpd(), which raises a clear error for any MSO with no
        scripted backend (Cox/Spectrum, YouTubeTV, Sling) rather than
        posting credentials into the wrong login form. Those MSOs can only
        complete via the browser-assisted pairing flow
        (app.worker.run_foxone_browser_login), which calls
        _foxone_mvpd_register()/_foxone_mvpd_finish() directly instead of
        this synchronous wrapper.
        """
        from ..tve.mvpd import login_to_mvpd, require_scripted_mvpd_login

        require_scripted_mvpd_login(mso_id, where="on FOX One's card under Sources", key='foxone')
        session, request_id, device_id, mso_login_url, r3 = self._foxone_mvpd_register(mso_id)
        page_html, page_url = (r3.text, str(r3.url)) if not mso_login_url else ('', mso_login_url)
        login_to_mvpd(mso_id, page_html, page_url, username, password, cookie_jar=cookie_jar, key='foxone')

        return self._foxone_mvpd_finish(session, request_id, device_id, mso_id)

    def _recheck_mvpd_token(self, mso_id: str) -> tuple[str, float] | None:
        """A fresh token for this device's existing MVPD sign-in, or None if
        FOX no longer has it signed in. The token lasts 24h but the sign-in
        behind it far longer — confirmed live 2026-09-28: checkauthn from a
        brand-new session with just the saved device_id returned a new token
        whose authn_expire was ~90 days out. Network errors, 429 and 5xx
        raise instead: they say nothing about the sign-in, and falling
        through to a fresh login from there fails for Cox/Spectrum."""
        device_id = (self.config.get('device_id') or '').strip()
        if not device_id:
            return None
        try:
            check = self.session.get(
                f'{_ID_BASE}/adobeauthn/v3/checkauthn',
                params={'device_id': device_id, 'requestor': 'foxone', 'client_id': _HYDRA_CLIENT_ID},
                headers=self._foxone_auth_headers(),
                timeout=20,
            )
        except requests.RequestException as exc:
            raise TVEAuthError(f'FOX One: could not reach FOX to check the saved {mso_id} sign-in; will retry: {exc}') from exc
        if check.status_code == 429 or check.status_code >= 500:
            raise TVEAuthError(f'FOX One: FOX returned HTTP {check.status_code} checking the saved {mso_id} sign-in; will retry.')
        try:
            token = self._clean_token(check.json().get('accessToken')) if check.ok else ''
        except ValueError:
            token = ''
        claims = _jwt_payload(token) if token else None
        if not claims or claims.get('mvpdid') != mso_id:
            logger.warning('[fox-one] saved %s sign-in not recognized by FOX (HTTP %s)', mso_id, check.status_code)
            return None
        logger.info('[fox-one] refreshed expired token for saved %s sign-in', mso_id)
        return token, float(claims.get('exp') or (time.time() + 3600))

    def _ensure_access_token(self) -> str:
        if self._signin_method() == 'direct':
            return self._direct_access_token()
        access_token = self._clean_token(self.config.get('access_token'))
        if access_token and self._token_expires_at() > time.time() + _TOKEN_REFRESH_SKEW:
            return access_token

        login = self._mvpd_login()
        mvpd_exc: Exception | None = None
        if login:
            try:
                rechecked = self._recheck_mvpd_token(login.mso_id)
            except TVEAuthError:
                if access_token and self._token_expires_at() > time.time():
                    return access_token
                raise
            if rechecked:
                access_token, expires_at = rechecked
                self._update_config('access_token', access_token)
                self._update_config('access_expires_at', expires_at)
                return access_token
            try:
                access_token, expires_at = self._authenticate_via_mvpd(
                    login.mso_id, login.username, login.password, login.cookie_jar,
                )
            except Exception as exc:
                # A provider with no scripted sign-in (anything but
                # Comcast_SSO/DTV, see login_to_mvpd()) fails here on every
                # resolve/audit once its token expires — recorded so the
                # FOX One card tells the admin to sign in again.
                self.record_signin_result(login, str(exc))
                mvpd_exc = exc
                if not access_token:
                    raise
            else:
                self.record_signin_result(login, None)
                self._update_config('access_token', access_token)
                self._update_config('access_expires_at', expires_at)
                self._update_config('access_token_captured_at', int(time.time()))
                return access_token

        refresh_token = self._clean_token(self.config.get('refresh_token') or self.config.get('fox_one_refresh_token'))
        if not refresh_token:
            # Only reuse the existing token if it hasn't actually expired yet
            # (it failed the refresh-skew check above, but may still be good
            # for a few more minutes). A genuinely expired token must not be
            # handed out as if auth succeeded — that just turns a clear MVPD
            # auth failure into an opaque 401 further downstream.
            if access_token and self._token_expires_at() > time.time():
                return access_token
            raise mvpd_exc or ValueError('FOX One native playback requires either a linked TV-provider (MVPD) account or a configured refresh_token.')

        r = self.session.post(
            _HYDRA_TOKEN_API,
            headers={
                'User-Agent': _UA,
                'Accept': 'application/json',
                'Content-Type': 'application/x-www-form-urlencoded',
                'Origin': 'https://www.fox.com',
                'Referer': 'https://www.fox.com/',
                'x-api-key': _API_KEY,
            },
            data={
                'grant_type': 'refresh_token',
                'refresh_token': refresh_token,
                'scope': 'openid offline',
                'client_id': _HYDRA_CLIENT_ID,
            },
            timeout=30,
        )
        r.raise_for_status()
        data = r.json()
        access_token = self._clean_token(data.get('access_token'))
        if not access_token:
            raise RuntimeError('FOX One token refresh did not return access_token')

        expires_at = data.get('expires_at')
        try:
            expires_at = float(expires_at or 0)
        except (TypeError, ValueError):
            expires_at = 0
        if expires_at > 10_000_000_000:
            expires_at /= 1000
        if not expires_at:
            expires_at = time.time() + float(data.get('expires_in') or 86400)

        self._update_config('access_token', access_token)
        self._update_config('access_expires_at', expires_at)
        self._update_config('access_token_captured_at', int(time.time()))
        new_refresh = self._clean_token(data.get('refresh_token'))
        if new_refresh:
            self._update_config('refresh_token', new_refresh)
        return access_token

    def _ent_headers(self, access_token: str, *, include_device: bool = True) -> dict[str, str]:
        headers = {
            'User-Agent': _UA,
            'Accept': 'application/json',
            'Content-Type': 'application/json',
            'Origin': 'https://www.fox.com',
            'Referer': 'https://www.fox.com/',
            'Authorization': f'Bearer {access_token}',
            'x-access-token': f'Bearer {access_token}',
            'x-api-key': _API_KEY,
        }
        if include_device:
            headers['x-device-xid'] = self._ensure_device_id()
        return headers

    def _metadata_header(self, data: dict, key: str) -> str | None:
        metadata = ((data.get('data') or {}).get('metadata') or data.get('metadata') or {})
        value = metadata.get(key)
        return value.strip() if isinstance(value, str) and value.strip() else None

    def _ensure_platform_location(self, access_token: str) -> str:
        configured = (self.config.get('platform_location') or '').strip()
        try:
            cached_at = float(self.config.get('platform_location_cached_at') or 0)
        except (TypeError, ValueError):
            cached_at = 0
        has_dynamic_auth = (self._signin_method() == 'direct' or bool(self.config.get('refresh_token'))
                            or self._mvpd_login() is not None)
        if configured and (not has_dynamic_auth or cached_at > time.time() - _LOCATION_TTL):
            return configured

        locator = self.session.get(
            f'{_ENT_BASE}/locator/v1/location',
            headers=self._ent_headers(access_token),
            timeout=30,
        )
        locator.raise_for_status()
        locator_data = locator.json()
        platform_location = self._metadata_header(locator_data, 'x-platform-location')
        if not platform_location:
            raise RuntimeError('FOX locator response did not include x-platform-location')

        location_data = (locator_data.get('data') or {}).get('location') or {}
        home_zip = (self._home_zip_code() or location_data.get('zip_code') or '').strip()
        home_location = None
        home_headers = self._ent_headers(access_token, include_device=False)
        home = self.session.get(
            f'{_ENT_BASE}/user-preferences/v1/home-location',
            headers=home_headers,
            timeout=30,
        )
        if home.status_code == 404 and home_zip:
            home = self.session.put(
                f'{_ENT_BASE}/user-preferences/v1/home-location',
                headers=home_headers,
                json={'home_zip_code': home_zip},
                timeout=30,
            )
        if home.status_code != 404:
            home.raise_for_status()
            home_location = self._metadata_header(home.json(), 'x-ent-home-location')

        combined = ','.join(part for part in (platform_location, home_location) if part)
        self._update_config('platform_location', combined)
        self._update_config('platform_location_cached_at', time.time())
        return combined

    def _ensure_entitlements(self, access_token: str) -> str:
        """The account's granted content SKUs, as the comma-joined
        `sku:type` string FOX's own client sends verbatim in the
        x-fox-content-entitlement header (see _location_headers). Confirmed
        live via dev/foxone/4.har: without this header, location-gated
        containers — including the local-affiliate guide slot, gated behind
        the `us.foxlocal` SKU — silently return item_count: 0 instead of an
        error, even though the caller is otherwise fully authenticated and
        located."""
        cached = self.cache.get('entitlements') or {}
        cached_at = float(cached.get('cached_at') or 0)
        if cached.get('value') and (time.time() - cached_at) < _ENTITLEMENTS_TTL:
            return cached['value']

        r = self.session.get(
            f'{_ENT_BASE}/userentitlements/v1/userentitlements',
            headers={
                'User-Agent': _UA,
                'Accept': 'application/json',
                'Authorization': f'Bearer {access_token}',
                'x-api-key': _API_KEY,
            },
            timeout=30,
        )
        r.raise_for_status()
        results = ((r.json() or {}).get('data') or {}).get('results') or []
        skus = [
            f'{item["contentSku"]}:{item["entitlementType"][0]}'
            for item in results
            if isinstance(item, dict) and item.get('contentSku') and item.get('entitlementType')
        ]
        value = ','.join(skus)
        self._update_cache('entitlements', {'value': value, 'cached_at': time.time()})
        return value

    def _dtc_headers(self) -> dict[str, str]:
        access_token = self._ensure_access_token()
        platform_location = self._ensure_platform_location(access_token)
        return {
            'User-Agent': _UA,
            'Accept': '*/*',
            'Content-Type': 'application/json',
            'Origin': 'https://www.fox.com',
            'Referer': 'https://www.fox.com/',
            'x-access-token': f'Bearer {access_token}',
            'x-api-key': _API_KEY,
            'x-device-capabilities': 'drm/widevine',
            'x-platform-location': platform_location,
        }

    def _has_native_playback_config(self) -> bool:
        return bool(
            self._signin_method() == 'direct'
            or self.config.get('refresh_token')
            or (self.config.get('access_token') and self.config.get('platform_location'))
            or self._mvpd_login() is not None
        )

    def _resolve_dtc(self, container_id: str | None) -> str:
        # NOTE: watchlive's playbackUrl is a single-use ticket — its embedded `exp`
        # is a 24h signature window, but Fox's edge rejects a *second* GET to the
        # same ticket URL with 403 "Too late" (replay protection). Do not cache or
        # reuse the returned URL across calls; always redeem a fresh one.
        asset_id = self._current_asset_id(container_id)
        if not asset_id:
            raise ValueError(f'FOX One could not determine current asset for container {container_id}')
        device_id = self._ensure_device_id()
        payload = {
            'asset': {'id': asset_id},
            'stream': {'type': 'live'},
            'device': {
                'capabilities': ['drm/widevine'],
                'model': ' WPF Device',
                'width': 1215,
                'height': 922,
                'os': 'Windows',
                'osv': '10',
            },
            'ad': {
                'did': device_id,
                'customParams': {'xid': device_id, 'isNationSku': False, 'isNationSub': False},
                'capabilities': ['ssai'],
            },
            'debug': {'traceId': ''},
            'privacy': {'us': '1YNN', 'lat': False},
        }
        r = self.session.post(_PLAYBACK_API, headers=self._dtc_headers(), json=payload, timeout=30)
        if r.status_code in (401, 403):
            # A clean, definitive denial from FOX's own CanIPlay entitlement
            # service (confirmed live 2026-08-17: "user not entitled:
            # Resource is not supported by MVPD" — the exact same message
            # fox_tve.py's own MVPD gate uses for its sports channels) —
            # not a transient failure, so it needs to be classified the same
            # way Discovery/AMCN's own entitlement denials are, or it falls
            # through to a bare requests.HTTPError that audit/play-time
            # treat as a generic transient error instead of auto-disabling
            # the channel (code review, 2026-08-17).
            try:
                detail = r.json().get('entitlementIssues') or r.text[:300]
            except ValueError:
                detail = r.text[:300]
            raise TVENotAuthorizedError(f'FOX One: not entitled for asset {asset_id}: {detail}')
        r.raise_for_status()
        data = r.json()
        playback_url = ((data.get('stream') or {}).get('playbackUrl') or '').strip()
        if not playback_url:
            raise RuntimeError(f'FOX One playback response did not include playbackUrl for {asset_id}')
        return playback_url

    def _delegate(self) -> FoxTVEScraper:
        return FoxTVEScraper(config=self.config)

    def _absorb_delegate_updates(self, delegate: FoxTVEScraper) -> None:
        for key, value in getattr(delegate, '_pending_config_updates', {}).items():
            self._pending_config_updates[key] = value
        for key, value in getattr(delegate, '_pending_cache_updates', {}).items():
            self._pending_cache_updates[key] = value

    def audit_resolve(self, raw_url: str) -> str:
        _, target_id, container_id = _stream_parts(raw_url)
        if self._has_native_playback_config():
            return self._resolve_dtc(container_id)
        if not target_id or target_id not in FOX_TVE_CHANNELS:
            raise ValueError(f'FOX One stream requires native playback config: {raw_url}')
        delegate = self._delegate()
        try:
            return delegate.audit_resolve(FOX_TVE_CHANNELS[target_id].stream_url)
        finally:
            self._absorb_delegate_updates(delegate)

    def resolve(self, raw_url: str) -> str:
        _, target_id, container_id = _stream_parts(raw_url)
        if self._has_native_playback_config():
            return self._resolve_dtc(container_id)
        if not target_id or target_id not in FOX_TVE_CHANNELS:
            raise ValueError(f'FOX One stream requires native playback config: {raw_url}')
        delegate = self._delegate()
        try:
            return delegate.resolve(FOX_TVE_CHANNELS[target_id].stream_url)
        finally:
            self._absorb_delegate_updates(delegate)
