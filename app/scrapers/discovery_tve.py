"""
discovery_tve.py — Discovery TV Everywhere, on WBD's "Bolt" / Max platform.

Rebuilt 2026-12-30. Discovery retired the old SonicAPI (api.discovery.com /
watch.hgtv.com "gauth") + clear-HLS-on-Uplynk path: channelPlaybackInfo still
returns 200 with entitlement but Uplynk 403s every signed URL, which is the
"Discovery Family channels not working" 403 reported for Philo (and seen by
Channels DVR's own TVE too). Live TVE now runs on the same Bolt platform as
cnn_tve.py and hbomax.py:

- Web API host is *.api.bolt.discovery.com. Anonymous/bootstrap/playbackInfo go
  to default.any-any.prd.api.bolt.discovery.com; the TVE homemarket CMS
  (channel list + guide) is default.tve-amer.prd.api.bolt.discovery.com. The
  Widevine license proxy is on *.api.discomax.com (shared with HBO Max/CNN).
- The web client authenticates by COOKIE (an `st` JWT, iss=fpa-issuer, ~4h),
  no Authorization header and no HMAC. The sign-in (web `/gauth/broker/authorize`
  → Adobe Pass requestor `discovery` → the TV provider, e.g. DirecTV → `/v2/login`)
  is Arkose-gated, so it is driven by a headless Camoufox web login
  (discovery_tve_login.py) that harvests the cookie jar — the cookie-jar pattern
  of hbomax.py / the Xfinity TVE source. A headless phone-link (gauth-broker
  device flow) is possible too and is planned as a second sign-in option; see
  project_discovery_tve_bolt_migration memory.
- Playback: POST /any/playback/v1/playbackInfo with the editId → Widevine DASH
  on *.live.us.prd.media.max.com and a pre-signed license URL. Bridge-only (DRM),
  default-off per channel by the stream audit when the plan doesn't include it.

The channel list and guide are discovered from the Bolt CMS at scrape time (the
UUID channelId/editId pairs rotate), then matched by network name to _NETWORKS
so the long-standing numeric channel ids, categories and Gracenote mappings
carry across the platform migration unchanged.
"""
from __future__ import annotations

import base64
import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone

from .base import BaseScraper, ChannelData, ConfigField, ProgramData, infer_language
from ..gracenote_map import resolve_gracenote
from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

SOURCE = 'discovery_tve'
_SUBSCRIPTION = 'subscription'
CHANNEL_SCHEME = 'discovery-tve://channel/'    # a linear channel: <sourceChannelId>/<editId>
UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36')
SITE = 'https://play.discovery.com'

# Bolt hosts (web).
ANON = 'https://default.any-any.prd.api.bolt.discovery.com'    # anon token, bootstrap, playbackInfo
HOME = 'https://default.tve-amer.prd.api.bolt.discovery.com'   # TVE homemarket: cms routes
# Any Bolt license URL; each tune's real pre-signed one comes from playbackInfo.
LICENSE_BASE = 'https://busy.any-any.prd.api.discomax.com/drm-proxy/any/drm-proxy/drm/license/widevine'

# Web client identity (from a 2026-12-30 play.discovery.com capture).
CLIENT_VERSION = '22.0.3'
# appBundle for playbackInfo. Max/CNN use their own bundle id; Discovery web is
# the `discovery` app. Verified/adjusted at first live tune.
APP_BUNDLE = 'discovery'

# The TVE homemarket CMS surfaces that list the linear networks and their guide.
CHANNELS_ROUTE = '/cms/routes/schedule'
_ROUTE_PARAMS = {'include': 'default',
                 'decorators': 'viewingHistory,isFavorite,contentAction,badges'}

_SIGN_IN_MSG = ('Discovery TVE: not signed in yet — sign in with your TV provider '
                'for Discovery TVE under Settings (on your phone works too).')

# Per-network metadata, so the Bolt UUID channels keep the numeric ids,
# categories and Gracenote mappings they had on the old platform. Keyed by a
# normalised network name; value is (stable_source_channel_id, category).
# Aliases (second+ keys) cover name drift between platforms.
_NETWORKS: dict[str, tuple[str, str]] = {
    'tlc': ('161', 'Lifestyle'),
    'food network': ('162', 'Food'),
    'discovery': ('163', 'Documentary'),
    'discovery channel': ('163', 'Documentary'),
    'discovery life': ('164', 'Lifestyle'),
    'investigation discovery': ('165', 'Crime'),
    'id': ('165', 'Crime'),
    'science': ('166', 'Science'),
    'science channel': ('166', 'Science'),
    'sci': ('166', 'Science'),
    'animal planet': ('167', 'Animals'),
    'own': ('168', 'Entertainment'),
    'oprah winfrey network': ('168', 'Entertainment'),
    'destination america': ('169', 'Travel'),
    'discovery turbo': ('170', 'Auto'),
    'motortrend': ('170', 'Auto'),
    'ahc': ('171', 'Documentary'),
    'american heroes channel': ('171', 'Documentary'),
    'hgtv': ('172', 'Lifestyle'),
    'cooking channel': ('174', 'Food'),
    'travel channel': ('175', 'Travel'),
    'trvl channel': ('175', 'Travel'),
    'trvl': ('175', 'Travel'),
    'magnolia network': ('222', 'Lifestyle'),
    'magnolia': ('222', 'Lifestyle'),
}


# Canonical display name by stable id, where the Bolt CMS uses an abbreviation
# (SCI, TRVL Channel, Magnolia). Other networks keep the CMS name.
_DISPLAY_NAMES = {
    '166': 'Science',
    '175': 'Travel Channel',
    '222': 'Magnolia Network',
}


def _norm(name: str) -> str:
    return ' '.join((name or '').strip().lower().split())


def _network_meta(name: str) -> tuple[str | None, str]:
    """(stable numeric id or None, category) for a Bolt network name."""
    key = _norm(name)
    if key in _NETWORKS:
        return _NETWORKS[key]
    # Loose match: a stored alias contained in the Bolt name (e.g. "Science"
    # inside "Science Channel") or vice-versa. Skip short aliases (id, sci, ahc,
    # own, …) here — as bare substrings they mis-map unrelated names, and each
    # already has an exact full-name key above, so nothing real is lost.
    for alias, meta in _NETWORKS.items():
        if len(alias) < 4:
            continue
        if alias in key or key in alias:
            return meta
    return None, 'Documentary'


class DiscoveryTVEScraper(BaseScraper):
    """Discovery's linear TVE networks via the Bolt/Max platform (Widevine DASH)."""

    source_name = 'discovery_tve'
    added_in = '5.0.0'
    display_name = 'Discovery TVE'
    ui_networks_hint = 'Food Network, HGTV, TLC, Discovery, ID, Animal Planet, OWN'
    source_category = 'tve'
    is_premium = True
    scrape_interval = 180
    stream_audit_enabled = True
    license_url = LICENSE_BASE
    all_channels_require_drm_bridge = True

    # How the account is entitled: through a TV provider (Adobe Pass TVE, the
    # browser sign-in below) or a direct Discovery+ subscription. Same pattern
    # as sportsnet_pittsburgh_tve / dazn_tve: the generic card renderer shows
    # this choice and hides the TV-provider section for a direct subscriber.
    config_schema = [
        ConfigField('sign_in_method', 'How do you sign in?', field_type='select', default='tve',
                    options=[{'value': 'tve', 'label': 'Through my TV provider (cable / streaming package)'},
                             {'value': _SUBSCRIPTION, 'label': 'Direct with a Discovery+ account'}],
                    help_text='TV provider: sign in with your provider below. Discovery+: sign in with your '
                              'Discovery+ account (direct sign-in is being added — use a TV provider for now).'),
    ]

    def __init__(self, config: dict | None = None):
        super().__init__(config)
        self.session.headers.update({'User-Agent': UA})

    def _subscriber(self) -> bool:
        """True when set to a direct Discovery+ subscription rather than a TV
        provider. (The Discovery+ sign-in itself is wired separately.)"""
        return (self.config.get('sign_in_method') or 'tve') == _SUBSCRIPTION

    # ── auth / session ───────────────────────────────────────────────────────

    def _signed_in(self) -> bool:
        jar = self.config.get('cookie_jar') or {}
        return bool(jar.get('cookies'))

    def _device_id(self) -> str:
        jar = self.config.get('cookie_jar') or {}
        return jar.get('device_id') or str(uuid.uuid5(uuid.NAMESPACE_DNS, 'fc-discovery-tve'))

    def _cookie_header(self) -> str:
        jar = (self.config.get('cookie_jar') or {}).get('cookies') or []
        return '; '.join(f"{c['name']}={c['value']}" for c in jar if c.get('name'))

    def _headers(self, extra: dict | None = None) -> dict:
        dev = self._device_id()
        h = {
            'Origin': SITE, 'Referer': SITE + '/',
            'Accept-Language': 'en-US,en',
            'x-device-info': (f'discovery/{CLIENT_VERSION} (desktop/desktop; Windows/NT 10.0; '
                              f'{dev}/{uuid.uuid5(uuid.NAMESPACE_DNS, dev).hex[:16]})'),
            'x-disco-client': f'WEB:NT 10.0:discovery:{CLIENT_VERSION}',
            'x-disco-params': 'realm=bolt,bid=tve,features=ar',
            'x-wbd-preferred-language': 'en-US,en',
        }
        cookie = self._cookie_header()
        if cookie:
            h['Cookie'] = cookie
        if extra:
            h.update(extra)
        return h

    def _bootstrap_state(self) -> str:
        """A fresh x-wbd-session-state for this cookie session (playbackInfo wants
        one), cached briefly in the source cache."""
        cached = self.cache.get('discovery_state') or {}
        if cached.get('state') and time.time() - float(cached.get('at') or 0) < 600:
            return cached['state']
        try:
            r = self.session.post(f'{ANON}/session-context/headwaiter/v1/bootstrap',
                                  headers=self._headers(), json={}, timeout=20)
            state = r.headers.get('x-wbd-session-state') or ''
        except Exception as exc:  # noqa: BLE001
            logger.debug('[discovery-tve] bootstrap failed: %s', exc)
            state = ''
        self._update_cache('discovery_state', {'state': state, 'at': time.time()})
        return state

    def _refresh_token(self) -> bool:
        """Exchange the stored refresh token (rt cookie) for a fresh Bolt access
        token (st). The st expires ~4h after sign-in and playbackInfo then 400s
        with invalid.access.token; this renews it in place — no full re-sign-in,
        no MVPD round-trip — and persists the updated jar via the play path's
        pending-config flush. Returns True when the jar was updated.

        Verified 2026-12-30: POST refreshToken/exchange?realm=bolt with the rt
        cookie returns an authenticated (anonymous=false) token good for ~4h."""
        jar = dict(self.config.get('cookie_jar') or {})
        cookies = list(jar.get('cookies') or [])
        if not any(c.get('name') == 'rt' for c in cookies):
            return False
        try:
            r = self.session.post(f'{ANON}/refreshToken/exchange?realm=bolt',
                                  headers=self._headers({'Content-Type': 'application/json'}),
                                  json={}, timeout=20)
        except Exception as exc:  # noqa: BLE001
            logger.warning('[discovery-tve] token refresh failed: %s', exc)
            return False
        attrs = (_json(r).get('data') or {}).get('attributes') or {} if r.ok else {}
        new_st = attrs.get('token')
        if not r.ok or not new_st or attrs.get('anonymous'):
            logger.warning('[discovery-tve] token refresh refused: HTTP %s %s anon=%s',
                           r.status_code, _err(r), attrs.get('anonymous'))
            return False
        # The new st comes in the body; rt (and occasionally others) rotate via
        # Set-Cookie — merge both so the NEXT refresh still has a valid rt.
        updates = {'st': new_st}
        for ck in r.cookies:
            updates[ck.name] = ck.value
        seen = set()
        for c in cookies:
            n = c.get('name')
            if n in updates:
                c['value'] = updates[n]
                seen.add(n)
        for n, v in updates.items():
            if n not in seen:
                cookies.append({'name': n, 'value': v})
        jar['cookies'] = cookies
        jar['captured_at'] = int(time.time())
        self._update_config('cookie_jar', jar)
        self._update_config('cookie_jar_captured_at', jar['captured_at'])
        # the cached session-state belongs to the old token; force a re-bootstrap
        self._update_cache('discovery_state', {})
        logger.info('[discovery-tve] access token refreshed (good ~4h)')
        return True

    # Renew when under this much life remains. It must exceed (st TTL − scrape
    # interval): the st lives ~4h and scrapes run every 3h, so the scrape after
    # a refresh lands with ~1h left — the threshold has to be above that or the
    # proactive renewal never fires and the token only gets refreshed reactively
    # every ~2 scrapes (~6h), which an idle box can't survive if the rt lapses
    # first. 90 min clears the ~60 min steady-state remainder with margin for
    # clock skew and a slow scrape.
    _REFRESH_SLACK_SECONDS = 90 * 60

    def _refresh_if_near_expiry(self) -> None:
        """Proactively renew the st before it lapses, so an idle box never lets
        the session die between scrapes (which would force a re-sign-in). Paired
        with the sub-4h scrape cadence this keeps both the st and the rotating rt
        continuously fresh, independent of the rt's own (unmeasured) lifetime.
        Best-effort: the reactive refresh on the request below still covers an
        already-expired token (e.g. the first scrape after a long outage)."""
        left = _st_seconds_left(self.config.get('cookie_jar') or {})
        if left is not None and left < self._REFRESH_SLACK_SECONDS:
            logger.info('[discovery-tve] access token has %.0f min left; renewing ahead of expiry', left / 60)
            self._refresh_token()

    def _sign_in_needed(self) -> TVEAuthError:
        from ..tve.signin_notice import mark_signin_needed
        mark_signin_needed('discovery', _SIGN_IN_MSG)
        return TVEAuthError(_SIGN_IN_MSG)

    # ── channels / EPG ───────────────────────────────────────────────────────

    def _cms_channels(self) -> list[dict]:
        """The playable linear networks from the Bolt CMS, each with upcoming
        airings. Cached for the run."""
        cached = getattr(self, '_channels_cache', None)
        if cached is not None:
            return cached
        # Renew the token ahead of its ~4h expiry so the session stays alive on
        # an idle box (see _refresh_if_near_expiry). Runs once per scrape, since
        # this result is cached for the run.
        self._refresh_if_near_expiry()
        r = self.session.get(f'{HOME}{CHANNELS_ROUTE}', headers=self._headers(),
                             params=_ROUTE_PARAMS, timeout=30)
        # Belt-and-braces: if the token had already lapsed (e.g. first scrape
        # after a long gap), the request 401s/invalid-tokens — refresh from the
        # rt and retry (same as resolve()). The worker persists the rotated jar
        # after the scrape.
        if _invalid_token(r) and self._refresh_token():
            r = self.session.get(f'{HOME}{CHANNELS_ROUTE}', headers=self._headers(),
                                 params=_ROUTE_PARAMS, timeout=30)
        if r.status_code in (401, 403):
            raise self._sign_in_needed()
        r.raise_for_status()
        channels = _parse_channels(r.json() or {})
        if not channels:
            raise RuntimeError('Discovery TVE: the CMS listed no playable channels')
        self._channels_cache = channels
        return channels

    def fetch_channels(self) -> list[ChannelData]:
        self.excluded_channel_ids = set()
        if not self._signed_in():
            logger.info('[discovery-tve] not signed in; no channels')
            return []
        channels = self._cms_channels()
        out: list[ChannelData] = []
        seen_ids: set[str] = set()
        for ch in channels:
            num_id, category = _network_meta(ch['name'])
            # Keep the stable numeric id when the network is known, so numbers,
            # Gracenote locks and the enabled flag survive the migration. A new
            # network falls back to its Bolt channelId.
            source_id = num_id or f'b-{ch["id"]}'
            if source_id in seen_ids:
                # Two networks resolved to the same stable id (a loose-match
                # mis-map). Don't let one silently overwrite the other on
                # upsert: fall back to this one's unique Bolt channelId.
                logger.warning('[discovery-tve] %r collided on id %s; using its Bolt id instead',
                               ch['name'], source_id)
                num_id, source_id = None, f'b-{ch["id"]}'
            seen_ids.add(source_id)
            name = _DISPLAY_NAMES.get(num_id or '', ch['name'])
            gracenote = resolve_gracenote('discovery_tve', lookup_key=source_id)
            out.append(ChannelData(
                source_channel_id=source_id,
                name=name,
                slug=f'{_norm(name).replace(" ", "-")}-tve',
                logo_url=ch.get('logo'),
                # First component is source_channel_id (not the Bolt channelId),
                # so resolve()'s per-tune license cache key matches the id the
                # license proxy passes. The Bolt channelId isn't needed again —
                # playbackInfo keys only on the editId. (Mirrors hbomax.py.)
                stream_url=f'{CHANNEL_SCHEME}{source_id}/{ch["edit_id"]}',
                stream_type='dash',
                category=category,
                language=infer_language(ch['name']),
                country='US',
                guide_key=source_id,
                gracenote_id=gracenote,
            ))
        logger.debug('[discovery-tve] %d channels', len(out))
        return out

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        if not self._signed_in():
            return []
        wanted = {c.source_channel_id for c in channels}
        programs: list[ProgramData] = []
        try:
            cms = self._cms_channels()
        except TVEAuthError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning('[discovery-tve] no guide this run: %s', exc)
            return []
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        for ch in cms:
            num_id, category = _network_meta(ch['name'])
            source_id = num_id or f'b-{ch["id"]}'
            if source_id not in wanted:
                continue
            airings = ch.get('airings') or []
            if airings:
                programs.extend(ProgramData(source_channel_id=source_id, category=category, **a)
                                for a in airings)
                continue
            # Placeholder when the CMS gave no listings for this network.
            programs.extend(
                ProgramData(
                    source_channel_id=source_id,
                    title=f'{ch["name"]} Live',
                    description=f'Live {ch["name"]} TV Everywhere programming.',
                    start_time=now + timedelta(hours=i),
                    end_time=now + timedelta(hours=i + 1),
                    category=category,
                    is_live=True,
                )
                for i in range(24)
            )
        logger.debug('[discovery-tve] %d guide entries', len(programs))
        return programs

    # ── playback ─────────────────────────────────────────────────────────────

    def _playback_request(self, edit_id: str):
        state = self._bootstrap_state()
        return self.session.post(
            f'{ANON}/any/playback/v1/playbackInfo',
            headers=self._headers({'Content-Type': 'application/json',
                                   **({'x-wbd-session-state': state} if state else {})}),
            json=self._playback_body(edit_id), timeout=25)

    def resolve(self, raw_url: str) -> str:
        channel_id, edit_id = _parse_stream_url(raw_url)
        if not self._signed_in():
            raise self._sign_in_needed()
        r = self._playback_request(edit_id)
        # The Bolt access token (st) has a ~4h TTL; once it lapses playbackInfo
        # 400s with invalid.access.token (and a bare 401 means the same). Renew
        # it from the stored refresh token and retry once before giving up —
        # otherwise every channel dies 4h after sign-in (soak, 2026-12-30).
        if _invalid_token(r) and self._refresh_token():
            r = self._playback_request(edit_id)
        if not r.ok:
            # The error raised below carries the status and code, and is logged by the caller.
            logger.debug('[discovery-tve] playbackInfo refused for %s: HTTP %s code=%r body=%.300s',
                         edit_id, r.status_code, _err(r), (r.text or '').replace('\n', ' '))
        if _invalid_token(r) or (r.status_code == 403 and 'anonymous' in _err(r)):
            logger.warning('[discovery-tve] session rejected (HTTP %s %s); re-auth needed',
                           r.status_code, _err(r))
            raise self._sign_in_needed()
        if r.status_code == 403:
            if _not_in_plan(_err(r)):
                raise TVENotAuthorizedError(
                    f'Discovery TVE: your plan does not include this channel: HTTP {r.status_code} {_err(r)}')
            raise RuntimeError(f'Discovery TVE: playback refused: HTTP {r.status_code} {_err(r)}')
        body = _json(r)
        url = (body.get('manifest') or {}).get('url')
        if not url:
            raise RuntimeError(f'Discovery TVE: no stream for {edit_id}: HTTP {r.status_code} {_err(r)}')
        license_url = ((((body.get('drm') or {}).get('schemes') or {}).get('widevine')) or {}).get('licenseUrl')
        streams = dict(self.cache.get('discovery_streams') or {})
        streams[channel_id] = {'license': license_url, 'at': time.time()}
        self._update_cache('discovery_streams', streams)
        logger.info('[discovery-tve] stream session for %s (%s)', edit_id, url.split('/')[2])
        return url

    def _playback_body(self, edit_id: str) -> dict:
        return {
            'appBundle': APP_BUNDLE, 'consumptionType': 'streaming', 'editId': edit_id,
            'deviceInfo': {
                'deviceId': self._device_id(), 'browser': {'name': 'Chrome', 'version': '141.0.0.0'},
                'make': 'desktop', 'model': 'desktop', 'os': {'name': 'Windows', 'version': 'NT 10.0'},
                'platform': 'WEB', 'deviceType': 'web',
                'player': {'sdk': {'name': 'Beam Player Desktop', 'version': CLIENT_VERSION},
                           'mediaEngine': {'name': 'GLUON_BROWSER', 'version': '11.1.0'},
                           'playerView': {'height': 1080, 'width': 1920}},
            },
            'capabilities': {
                'manifests': {'formats': {'dash': {}}},
                'contentProtection': {'contentDecryptionModules': [
                    {'drmKeySystem': 'widevine', 'maxSecurityLevel': 'L3'}]},
            },
            'gdpr': False, 'firstPlay': False, 'userPreferences': {'uiLanguage': 'en'},
            'playbackSessionId': str(uuid.uuid4()), 'applicationSessionId': str(uuid.uuid4()),
        }

    # ── DRM license proxy wiring ─────────────────────────────────────────────

    @classmethod
    def get_license_url(cls, config: dict, channel_id: str | None = None) -> str | None:
        key = channel_id or ''
        cached = ((config.get('discovery_streams') or {}).get(key) or {}).get('license')
        return cached or cls.license_url

    @classmethod
    def prepare_license_request(cls, challenge: bytes, config: dict, channel_id: str | None = None, **kwargs):
        return challenge, {'Content-Type': 'application/octet-stream', 'User-Agent': UA,
                           'Origin': SITE, 'Referer': SITE + '/'}


def _parse_stream_url(raw_url: str) -> tuple[str, str]:
    """(sourceChannelId, editId) from a discovery-tve://channel/<id>/<editId> URL.
    The first component is the channel's source_channel_id (the license proxy's
    lookup key), not the Bolt channelId."""
    if not (raw_url or '').startswith(CHANNEL_SCHEME):
        raise ValueError(f'Unsupported Discovery TVE stream URL: {raw_url}')
    channel_id, _, edit_id = raw_url[len(CHANNEL_SCHEME):].partition('/')
    if not (channel_id and edit_id):
        raise ValueError(f'Unsupported Discovery TVE stream URL: {raw_url}')
    return channel_id, edit_id


def _parse_channels(data: dict) -> list[dict]:
    """Parse a Bolt CMS JSON:API route for the linear networks.

    Verified live 2026-12-30 (/cms/routes/schedule): the 15 Discovery networks
    are `distributionChannel` entities, each with an `edit` relationship (the
    editId playbackInfo needs) and `images`; `airing` items carry the guide and
    reference their network via a `distributionChannel` relationship. Same shape
    as hbomax.py.
    """
    inc = data.get('included') or []
    images = {x['id']: (x.get('attributes') or {})
              for x in inc if x.get('type') == 'image'}

    def ref(x, name):
        d = ((x.get('relationships') or {}).get(name) or {}).get('data')
        if isinstance(d, list):
            return d[0].get('id') if d and isinstance(d[0], dict) else None
        return d.get('id') if isinstance(d, dict) else None

    def image(x, *kinds):
        refs = ((x.get('relationships') or {}).get('images') or {}).get('data') or []
        by_kind = {}
        for rr in refs:
            attrs = images.get(rr.get('id')) or {}
            by_kind.setdefault(attrs.get('kind'), attrs.get('src'))
        return next((by_kind[k] for k in kinds if by_kind.get(k)),
                    next((v for v in by_kind.values() if v), None))

    # Airings grouped by the distributionChannel they belong to.
    airings: dict[str, dict] = {}
    for x in inc:
        if x.get('type') != 'airing':
            continue
        a = x.get('attributes') or {}
        start, end = _dt(a.get('scheduleStart')), _dt(a.get('scheduleEnd'))
        title = (a.get('showName') or a.get('name') or '').strip()
        if not (start and end and end > start and title):
            continue
        name = (a.get('name') or '').strip()
        cid = ref(x, 'distributionChannel')
        if not cid:
            continue
        airings.setdefault(cid, {})[start] = {
            'title': title,
            'episode_title': name if name and name != title else None,
            'start_time': start,
            'end_time': end,
            'description': a.get('description'),
            'season': a.get('seasonNumber'),
            'episode': a.get('episodeNumber'),
            'program_type': 'episode' if a.get('episodeNumber') else None,
            'poster_url': image(x, 'default', 'cover-artwork-horizontal', 'cover-artwork'),
            'is_live': True,
        }

    out = []
    for x in inc:
        if x.get('type') != 'distributionChannel':
            continue
        edit_id = ref(x, 'edit')
        if not edit_id:
            continue
        name = ((x.get('attributes') or {}).get('name') or '').strip()
        if not name:
            continue
        out.append({
            'id': x['id'], 'name': name, 'edit_id': edit_id,
            'logo': image(x, 'logo-left', 'cover-artwork-square', 'default', 'cover-artwork'),
            'airings': [v for _, v in sorted(airings.get(x['id'], {}).items())],
        })
    return out


def _not_in_plan(code: str) -> bool:
    code = (code or '').lower()
    if any(word in code for word in ('geo', 'concurren', 'limit', 'region')):
        return False
    return any(word in code for word in ('access.denied', 'entitle', 'package', 'subscription', 'missingpackage'))


def _dt(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace('Z', '+00:00'))
    except (ValueError, TypeError):
        return None


def _json(r):
    try:
        body = r.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _err(r) -> str:
    body = _json(r)
    errors = body.get('errors') if isinstance(body, dict) else None
    if errors and isinstance(errors[0], dict):
        return errors[0].get('code') or errors[0].get('detail') or ''
    return ''


def _invalid_token(r) -> bool:
    """The Bolt access token (st) is stale/malformed/missing: a bare 401, or a
    400 whose code is invalid.access.token (expired, the real-world case from
    the 2026-12-30 soak) or invalid.token (malformed/blank). All are cured by
    refreshing the token from the stored rt."""
    return r.status_code == 401 or (r.status_code == 400
                                    and _err(r) in ('invalid.access.token', 'invalid.token'))


def _st_seconds_left(jar: dict) -> float | None:
    """Seconds until the stored Bolt access token (st) expires, read from its
    JWT exp claim; None when there's no readable st/exp. Used to renew the token
    proactively before it lapses rather than only after a request has failed."""
    st = next((c.get('value') for c in (jar.get('cookies') or [])
               if c.get('name') == 'st'), None)
    if not st:
        return None
    try:
        payload = st.split('.')[1]
        payload += '=' * (-len(payload) % 4)
        exp = json.loads(base64.urlsafe_b64decode(payload)).get('exp')
        return float(exp) - time.time() if exp else None
    except Exception:  # noqa: BLE001
        return None
