
from __future__ import annotations

import html as _html
import hashlib
import json
import logging
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from typing import Any

import requests as _requests

from . import stream_pin
from .base import BaseScraper, ChannelData, ConfigField, ProgramData, ScrapeRetrySoonError, infer_language_from_metadata
from .category_utils import infer_category_from_name
from ..gracenote_map import resolve_gracenote

logger = logging.getLogger(__name__)


def _title_key(text: str) -> str:
    """Case/punctuation-insensitive form, so "Who Did it?" matches "Who Did It"."""
    return re.sub(r"[\W_]+", "", text).casefold()

# Sources played through the Amazon DASH manifest proxy and Widevine license
# proxy (/play/<source>/<id>/dash.mpd, /play/<source>/license).
AMAZON_DRM_SOURCES = frozenset({'amazon_prime_free', 'amazon_sports'})


class AmazonPrimeFreeScraper(BaseScraper):
    """
    FastChannels scraper for Amazon Prime Video free linear (FAST) channels.

    - Scrapes channel metadata from the Live TV page and paginated collection API.
    - Builds near-term EPG from the station.schedule arrays embedded in those responses.
    - Resolves live DASH stream URLs via direct HTTP calls to Amazon's PRS endpoint
      (no browser required). All channels are bulk-resolved during scrape in ~30s using
      parallel requests. URLs are cached ~1.5 h in source.config.
    - Streams are CENC-encrypted DASH (Widevine + PlayReady); DRM-capable clients only
      (e.g. Kodi + inputstream.adaptive).
    """

    source_name = "amazon_prime_free"
    added_in = '1.9.0'
    advanced = True
    source_aliases = ("amazon-prime-free",)
    display_name = "Amazon Prime Free Channels"
    scrape_interval = 100  # minutes — keep well under the 2-hour DASH URL TTL
    config_required = True

    stream_audit_enabled = True
    source_category = 'account'
    # Every Amazon Free channel uses the CENC/Widevine bridge path.
    all_channels_require_drm_bridge = True
    audit_requires_config = ['cookie_header']
    license_url = 'https://atv-ps.amazon.com/playback/drm-linear/GetWidevineLicense'
    kodi_props = {
        'inputstream': 'inputstream.adaptive',
        'inputstream.adaptive.manifest_type': 'mpd',
        'inputstream.adaptive.license_type': 'com.widevine.alpha',
    }

    phase_timeouts = {
        "init":      30,
        "bootstrap": 60,
        "channels":  180,   # bulk PRS resolution: ~30s typical, 180s generous ceiling
        "epg":       300,
    }

    config_schema = [
        ConfigField(
            "amazon_email",
            "Amazon Email",
            field_type="text",
            placeholder="you@example.com",
            help_text="Your Amazon account email. Used with Auto-Login to obtain session cookies automatically.",
        ),
        ConfigField(
            "amazon_password",
            "Amazon Password",
            field_type="password",
            secret=True,
            help_text="Your Amazon account password. Leave blank to sign in with a code Amazon texts to your phone.",
        ),
        ConfigField(
            "cookie_header",
            "Amazon Cookie Header",
            field_type="password",
            secret=True,
            help_text="Active session cookies. Populated automatically by Auto-Login, or paste manually from browser DevTools.",
        ),
    ]

    LIVE_TV_URL = "https://www.amazon.com/gp/video/livetv"
    PAGINATE_URL = "https://www.amazon.com/gp/video/api/paginateCollection"

    DEFAULT_HEADERS = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Referer": "https://www.amazon.com/gp/video/storefront/",
    }

    PAGINATE_HEADERS = {
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Referer": "https://www.amazon.com/gp/video/livetv",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
        "X-Requested-With": "XMLHttpRequest",
        "X-Amzn-Client-Ttl-Seconds": "15",
    }

    # Observed in the analyzed HAR. Keep these centralized so they are easy to adjust.
    # The full dynamicFeatures list (matching what browsers send) is required for
    # hasMoreItems=True — a shorter list causes Amazon to truncate pagination at ~10 items.
    PAGINATE_DEFAULT_PARAMS: dict[str, Any] = {
        "pageType": "home",
        "pageId": "live",
        "collectionType": "Container",
        "actionScheme": "default",
        "payloadScheme": "default",
        "decorationScheme": "web-decoration-asin-v4",
        "featureScheme": "web-features-v6",
        "widgetScheme": "web-explore-v33",
        "variant": "desktopWindows",
        "journeyIngressContext": "28|CgVQcmltZQoLZnJlZXdpdGhhZHM=",
        "pageSize": 100,
        "dynamicFeatures": [
            "integration",
            "CLIENT_DECORATION_ENABLE_DAAPI",
            "ENABLE_DRAPER_CONTENT",
            "HorizontalPagination",
            "CleanSlate",
            "EpgContainerPagination",
            "ENABLE_GPCI",
            "SupportsImageTextLinkTextInStandardHero",
            "Remaster",
            "SupportsChannelWidget",
            "PromotionalBannerSupported",
            "HERO_IMAGE_OPTIONAL",
            "RemoveFromContinueWatching",
            "ENABLE_CSIR",
            "SearchChannelBundles",
            "LinearStationsInHero",
            "LinearStationInAllCarousels",
            "SupportChannelItemDecoration",
            "TvodMovieBundles",
        ],
    }

    _STATION_NEEDLE = '"station":{'

    # Direct HTTP stream URL resolution (no browser required)
    _PRS_URL = "https://atv-ps.amazon.com/cdp/catalog/GetPlaybackResources"
    _STREAM_URL_TTL = 5400   # 1.5 hours — well under Amazon's 2-hour TTL
    _MAX_VIDEO_RESOLUTION = '480p'
    _NATIVE_MAX_VIDEO_RESOLUTION = '1080p'
    _PRS_WORKERS = 20        # parallel HTTP workers for bulk resolution
    _PRS_TIMEOUT = 10        # per-request timeout (seconds)
    _PE_MISS_LIMIT = 3       # same as the worker's grace for missing channels
    _LIVE_TV_ATTEMPTS = 3
    _LIVE_TV_RETRY_SECONDS = 5
    _PAGE_RETRY_SECONDS = (3, 8)   # waits between tries of one listing page
    # Envelopes come from the Live TV listing, so an expired one can be replaced
    # from there at play time. Sports gets its own from the event's page.
    _LISTING_ENVELOPES = True

    def __init__(self, config: dict | None = None):
        super().__init__(config)

        self._cookie_header = (self.config.get("cookie_header") or "").strip()
        self._marketplace_id = "ATVPDKIKX0DER"
        self._ux_locale = "en_US"
        user_agent = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
        )

        self.session.headers.update(self.DEFAULT_HEADERS)
        self.session.headers.update({"User-Agent": user_agent})
        if self._cookie_header:
            self.session.headers["Cookie"] = self._cookie_header

        # Stable device UUID for PRS calls — Amazon associates the deviceID with auth state.
        # Generate once and persist so we reuse the same identity across scrapes.
        self._prs_device_id: str = (
            self.config.get("prs_device_id") or str(uuid.uuid4())
        )
        if not self.config.get("prs_device_id"):
            self._pending_config_updates["prs_device_id"] = self._prs_device_id

        # PRS request headers (shared across all parallel workers)
        at_main = self._extract_cookie("at-main") or ""
        self._prs_headers = {
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Authorization": f"Bearer {at_main}",
            "Cookie": self._cookie_header,
            "Origin": "https://www.amazon.com",
            "Referer": "https://www.amazon.com/",
            "User-Agent": user_agent,
        }

        # fetch_channels() populates this; fetch_epg() reads from it.
        self._station_cache: dict[str, dict[str, Any]] = {}

        # Stream URL cache: {station_id: {"url": str, "expires_at": float}}
        # Persisted in the source_cache table across scrapes (kept out of config so
        # Source-entity loads never deserialize it).
        raw_cache = self.cache.get("stream_url_cache") or {}
        self._stream_url_cache: dict[str, dict[str, Any]] = (
            raw_cache if isinstance(raw_cache, dict) else {}
        )

        # Per-channel playback envelopes harvested from the livetv carousel during scrape:
        # {station_gti: {"pe": str, "expiry": ms, "asin": str}}. Each channel's PE is bound to
        # THAT channel's content — using one channel's PE for another returns the wrong stream.
        # The PE TTL is ~3 h and the scrape interval is well under that, so a scraped PE is
        # normally still valid at play time; if not, resolve() reads the listing again.
        # channel_pe lives in the source_cache table (regenerable, pruned each scrape).
        raw_cpe = self.cache.get("channel_pe") or {}
        self._channel_pe: dict[str, dict[str, Any]] = (
            raw_cpe if isinstance(raw_cpe, dict) else {}
        )
        self._harvested_channel_pe_ids: set[str] = set()
        # Set when station pagination stopped before Amazon said it was done.
        self._listing_cut_short = False
        # Error codes from the last GetLivePlaybackResources call in _resolve_live().
        self._live_errors: list[str] = []

    # ------------------------------------------------------------------
    # DRM / license support
    # ------------------------------------------------------------------

    @classmethod
    def get_license_url(cls, config: dict, channel_id: str | None = None) -> str | None:
        from urllib.parse import urlencode
        import uuid as _uuid
        params = {
            'deviceID': config.get('prs_device_id', '') or '',
            'deviceTypeID': 'AOAGZA014O5RE',
            'gascEnabled': 'false',
            'marketplaceID': 'ATVPDKIKX0DER',
            'uxLocale': 'en_US',
            'firmware': '1',
            'nerid': _uuid.uuid4().hex[:18] + '00',
        }
        if channel_id:
            params['titleId'] = channel_id
        return f'{cls.license_url}?{urlencode(params)}'

    # The player's GetLivePlaybackResources returns a *coherent* session: manifest URLs,
    # sessionHandoffToken, and the Widevine service certificate all keyed to the same content
    # keys. The Widevine license server only entitles keys from this endpoint, so both stream
    # resolution (resolve()) and SHT acquisition use it. The catalog GetPlaybackResources
    # endpoint returns a manifest with a DIFFERENT, unentitled KID — licensing that KID against
    # this session's SHT returns 403 Denied. Captured from the real web player; see
    # dev/lab_notes_amazon_drm.md.
    _LIVE_PRS_URL = "https://atv-ps.amazon.com/playback/prs/GetLivePlaybackResources"

    @classmethod
    def _channel_pe_for(cls, config: dict, title_id: str) -> str | None:
        """Return the playbackEnvelope bound to `title_id`: the value scraped from the livetv
        carousel if still valid, else a freshly minted one via enrichItemMetadata (cookies
        only, no browser)."""
        import time as _time
        entry = (config.get('channel_pe') or {}).get(title_id) or {}
        pe = entry.get('pe')
        # expiry is epoch-ms when Amazon supplies it; 0 means unspecified.
        # Freshly harvested carousel envelopes often have no expiry field.
        expiry = float(entry.get('expiry') or 0) / 1000.0
        if pe and (not expiry or expiry > _time.time() + 60):
            return pe
        return cls._enrich_pe(config, entry.get('asin'))

    @classmethod
    def _enrich_pe(cls, config: dict, asin: str | None) -> str | None:
        """Mint a fresh per-channel playbackEnvelope for `asin` via the web enrichItemMetadata
        API (uses session cookies; no playbackEnvelope or browser required)."""
        if not asin:
            return None
        import requests as _req
        cookie = config.get('cookie_header', '') or ''
        ua = ('Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36')
        data = {
            'metadataToEnrich': json.dumps({'placement': 'HOVER', 'playback': True}),
            'titleIDsToEnrich': json.dumps([asin]),
            'currentUrl': 'https://www.amazon.com/gp/video/livetv',
        }
        try:
            r = _req.post('https://www.amazon.com/gp/video/api/enrichItemMetadata', data=data,
                          headers={'Content-Type': 'application/x-www-form-urlencoded',
                                   'X-Requested-With': 'XMLHttpRequest', 'Cookie': cookie,
                                   'Referer': 'https://www.amazon.com/gp/video/livetv',
                                   'User-Agent': ua}, timeout=12)
            node = (r.json().get('enrichments') or {}).get(asin) or {}
            for pa in (node.get('playbackActions') or []):
                pe = (pa.get('playbackExperienceMetadata') or {}).get('playbackEnvelope')
                if pe:
                    logger.info('[amazon] minted fresh PE for %s via enrich (%d chars)', asin, len(pe))
                    return pe
        except Exception as exc:
            logger.warning('[amazon] enrichItemMetadata failed for %s: %s', asin, exc)
        return None

    @classmethod
    def _get_live_playback_resources(cls, config: dict, title_id: str,
                                     pe: str | None = None,
                                     errors: list[str] | None = None) -> dict | None:
        """POST GetLivePlaybackResources with the full multi-resource body and return the
        parsed response (livePlaybackUrls + sessionization + widevineServiceCertificate), or
        None on error. `pe` must be the per-channel playbackEnvelope for `title_id` — the
        endpoint returns whatever content the PE is bound to, ignoring title_id otherwise.
        An error code Amazon answers with is added to `errors`."""
        import uuid as _uuid
        import requests as _req
        pe = pe or cls._channel_pe_for(config, title_id)
        if not pe:
            return None
        cookie = config.get('cookie_header', '') or ''
        device_id = config.get('prs_device_id', '') or ''
        ua = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36')
        params = {
            'deviceID': device_id, 'deviceTypeID': 'AOAGZA014O5RE', 'gascEnabled': 'false',
            'marketplaceID': 'ATVPDKIKX0DER', 'uxLocale': 'en_US', 'firmware': '1',
            'titleId': title_id, 'nerid': _uuid.uuid4().hex[:18] + '00',
        }
        body = {
            'globalParameters': {
                'deviceCapabilityFamily': 'WebPlayer',
                'playbackEnvelope': pe,
                'capabilityDiscriminators': {
                    'operatingSystem': {'name': 'Windows', 'version': 'unknown'},
                    'middleware': {'name': 'Chrome', 'version': '146.0.0.0'},
                    'nativeApplication': {'name': 'Chrome', 'version': '146.0.0.0'},
                    'hfrControlMode': 'Legacy',
                    'displayResolution': {'height': 1080, 'width': 1920},
                },
                'sessionTrackingMode': 'WITH_SESSION_HANDOFF',
                'userWatchSessionId': str(_uuid.uuid4()),
            },
            'widevineServiceCertificateRequest': {},
            'playbackDataRequest': {},
            # The default 480p request receives SD-policy keys and representations up to
            # 576p, which desktop L3 CDMs can license. Native FC Player requests 1080p
            # through its own manifest and license URLs; its L1 CDM can use the HD-policy
            # keys. Keep the two sessions separate because Amazon rejects HD keys on L3.
            'livePlaybackUrlsRequest': {
                'device': {
                    'firmwareVersion': 'UNKNOWN', 'hdcpLevel': '1.4',
                    'liveManifestTypes': ['Accumulating', 'Live'],
                    'maxVideoResolution': (config.get('_amazon_max_video_resolution')
                                           or cls._MAX_VIDEO_RESOLUTION),
                    'operatingSystem': 'Windows',
                    'supportedStreamingTechnologies': ['DASH'],
                    'streamingTechnologies': {'DASH': {
                        'bitrateAdaptations': ['CBR', 'CVBR'], 'codecs': ['H264'],
                        'drmKeyScheme': 'DualKey', 'drmType': 'Widevine',
                        'dynamicRangeFormats': ['None'],
                        'edgeDeliveryAuthorizationSchemes': ['PVExchangeV1', 'Transparent'],
                        'fragmentRepresentations': ['ByteOffsetRange', 'SeparateFile'],
                        'frameRates': ['Standard'],
                    }},
                    'thumbnailRepresentations': ['None'],
                },
                'playbackSettingsRequest': {
                    'firmware': 'UNKNOWN', 'playerType': 'xp',
                    'responseFormatVersion': '1.0.0', 'titleId': title_id,
                },
            },
        }
        try:
            r = _req.post(cls._LIVE_PRS_URL, params=params, json=body, headers={
                'Content-Type': 'application/json', 'Cookie': cookie,
                'Origin': 'https://www.amazon.com', 'Referer': 'https://www.amazon.com/',
                'User-Agent': ua,
            }, timeout=12)
            data = r.json()
        except Exception as exc:
            logger.warning('[amazon] GetLivePlaybackResources failed for %s: %s', title_id[:40], exc)
            return None
        if data.get('globalError'):
            logger.warning('[amazon] GetLivePlaybackResources globalError for %s: %s',
                           title_id[:40], data['globalError'])
            if errors is not None and isinstance(data['globalError'], dict):
                errors.append(str(data['globalError'].get('code') or ''))
            return None
        return data

    @classmethod
    def _get_session_handoff_token(cls, config: dict, channel_id: str) -> str | None:
        """Return a sessionHandoffToken coherent with the manifest resolve() serves: use the
        browser-cached value if fresh (< 4 min), else fetch a fresh one from the same
        GetLivePlaybackResources endpoint using this channel's playbackEnvelope."""
        import time as _time
        pe = cls._channel_pe_for(config, channel_id)
        if not pe:
            return None
        shtc = config.get('sht_cache') or {}
        cap = config.get('_amazon_max_video_resolution') or cls._MAX_VIDEO_RESOLUTION
        cache_key = channel_id if cap == cls._MAX_VIDEO_RESOLUTION else f'{channel_id}@{cap}'
        cached = shtc.get(cache_key) if channel_id else None
        if cached and isinstance(cached, dict):
            age = _time.time() - float(cached.get('ts', 0))
            if age < 240 and cached.get('token'):
                logger.debug('[amazon] using cached sessionHandoffToken for %s (age=%.0fs)', channel_id, age)
                return cached['token']
        data = cls._get_live_playback_resources(config, channel_id, pe)
        if not data:
            return None
        token = (data.get('sessionization') or {}).get('sessionHandoffToken')
        if token:
            logger.debug('[amazon] fresh SHT via GetLivePlaybackResources for %s (%d chars)',
                        channel_id, len(token))
            return token
        logger.warning('[amazon] GetLivePlaybackResources missing sessionHandoffToken for %s', channel_id)
        return None

    @classmethod
    def prepare_license_request(cls, challenge: bytes, config: dict, channel_id: str | None = None, sht: str | None = None) -> tuple[bytes, dict]:
        import base64 as _b64
        cookie = config.get('cookie_header', '') or ''
        # The license body must carry THIS channel's playbackEnvelope — the one the manifest
        # and SHT were derived from — or Amazon returns 403 Denied.
        playback_envelope = cls._channel_pe_for(config, channel_id) if channel_id else ''

        # Use pre-fetched SHT if provided (caller cached it); otherwise fetch fresh.
        session_handoff_token = sht
        if session_handoff_token is None and playback_envelope and channel_id:
            session_handoff_token = cls._get_session_handoff_token(config, channel_id)

        body_dict: dict = {
            'includeHdcpTestKey': True,
            'licenseChallenge': _b64.b64encode(challenge).decode('ascii'),
        }
        if playback_envelope:
            body_dict['playbackEnvelope'] = playback_envelope
        if session_handoff_token:
            body_dict['sessionHandoffToken'] = session_handoff_token

        body = json.dumps(body_dict).encode('utf-8')
        headers = {
            'Cookie': cookie,
            'Content-Type': 'text/plain',
            'Origin': 'https://www.amazon.com',
            'Referer': 'https://www.amazon.com/',
            'User-Agent': (
                'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                '(KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36'
            ),
        }
        return body, headers

    @classmethod
    def process_license_response(cls, response_bytes: bytes) -> bytes:
        """Amazon returns JSON with base64-encoded license at widevineLicense.license."""
        try:
            import base64 as _b64
            data = json.loads(response_bytes)
            wv = data.get('widevineLicense') or {}
            encoded = (wv.get('license') if isinstance(wv, dict) else '') or ''
            if encoded:
                return _b64.b64decode(encoded + '==')
        except Exception:
            pass
        return response_bytes

    @classmethod
    def get_kodi_props_for_channel(cls, base_url: str, source_channel_id: str) -> dict[str, str]:
        props = dict(cls.kodi_props)
        props['inputstream.adaptive.license_key'] = (
            f'{base_url}/play/amazon_prime_free/license?channel_id={source_channel_id}||R{{SSM}}|'
        )
        return props

    def fetch_channels(self) -> list[ChannelData]:
        self._station_cache = {}
        self._harvested_channel_pe_ids = set()
        # A channel without a current free playback envelope cannot obtain a
        # license, so report it as excluded (deactivated on this scrape) rather
        # than missing. Channels absent from the listing keep the default
        # three-miss grace: a short pagination run once dropped 210 at once.
        self.excluded_channel_ids = set()

        # Stop here without a real page: going on with no channels would empty
        # the saved playback envelopes, and the kept channels couldn't play.
        html = self._live_tv_html()
        if not html:
            raise ScrapeRetrySoonError("Amazon did not return its Live TV page, so this scrape was skipped.")

        stations = self._extract_initial_stations(html)
        self._harvest_pe_from_html(html)

        seed = self._extract_pagination_seed(html)
        if seed:
            paged = self._paginate_stations(seed)
            for station in paged.values():
                station_id = self._station_id(station)
                if station_id and station_id not in stations:
                    stations[station_id] = station
        else:
            logger.warning("[%s] could not find pagination seed in Live TV HTML", self.source_name)

        channels: list[ChannelData] = []
        skipped_no_free_pe: list[str] = []
        for station_id, station in stations.items():
            if station_id not in self._harvested_channel_pe_ids:
                label = (station.get("name") or station_id).strip()
                skipped_no_free_pe.append(_html.unescape(label))
                self.excluded_channel_ids.add(station_id)
                continue
            channel = self._channel_from_station(station_id, station)
            if channel:
                channels.append(channel)
                self._station_cache[station_id] = station

        channels.sort(key=lambda c: c.name.lower())
        if skipped_no_free_pe:
            preview = ", ".join(skipped_no_free_pe[:10])
            if len(skipped_no_free_pe) > 10:
                preview += f", +{len(skipped_no_free_pe) - 10} more"
            logger.info("[%s] skipped %d stations without a current free playback envelope",
                        self.source_name, len(skipped_no_free_pe))
            logger.debug("[%s] skipped stations: %s", self.source_name, preview)
        logger.debug("[%s] %d channels", self.source_name, len(channels))

        # A listing that was cut short is worth another try soon.
        self.retry_soon = self._listing_cut_short

        # Persist the per-channel playback envelopes harvested from the carousel. A channel
        # missing from this listing stays active for a few scrapes, so its last envelope stays
        # too; it goes after the same number of misses, so the map doesn't grow unbounded.
        if self._channel_pe:
            live_ids = {c.source_channel_id for c in channels}
            kept: dict[str, dict[str, Any]] = {}
            carried = 0
            for station_id, entry in self._channel_pe.items():
                if station_id in live_ids:
                    kept[station_id] = entry
                elif station_id not in self.excluded_channel_ids:
                    # A cut-short listing says nothing about what it left out.
                    missed = int(entry.get("missed") or 0) + (0 if self._listing_cut_short else 1)
                    if missed < self._PE_MISS_LIMIT:
                        kept[station_id] = {**entry, "missed": missed}
                        carried += 1
            self._channel_pe = kept
            self._update_cache("channel_pe", dict(kept))
            logger.debug("[%s] harvested playback envelopes for %d/%d channels, kept %d for channels not listed",
                         self.source_name, len(kept) - carried, len(channels), carried)

        # Stream URLs are resolved lazily at play time in resolve() via GetLivePlaybackResources
        # (the only endpoint whose manifest KID the Widevine license path entitles). No bulk
        # pre-warm: that requires a valid playbackEnvelope per channel and the catalog URLs it
        # produced were unplayable (wrong KID → 403 Denied at license time).
        return channels

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        programs: list[ProgramData] = []
        seen: set[tuple[str, int, int, str]] = set()

        for channel in channels:
            station = self._station_cache.get(channel.source_channel_id)
            if not station:
                continue

            # Amazon sends releaseYear on nearly every airing (local news
            # included), so only a movie channel's is a film's release year.
            movie_channel = "movie" in (getattr(channel, "category", None) or "").casefold()
            for airing in station.get("schedule", []):
                program = self._program_from_schedule(channel.source_channel_id, airing,
                                                      movie_channel=movie_channel)
                if not program:
                    continue

                dedupe_key = (
                    program.source_channel_id,
                    int(program.start_time.timestamp()),
                    int(program.end_time.timestamp()),
                    program.title,
                )
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                programs.append(program)

        programs.sort(key=lambda p: (p.source_channel_id, p.start_time, p.title))
        logger.debug("[%s] %d EPG entries", self.source_name, len(programs))
        return programs

    def resolve(self, raw_url: str) -> str:
        """Resolve a playable, DRM-entitled DASH manifest at play time via
        GetLivePlaybackResources, using THIS channel's playbackEnvelope. The manifest's KID is
        entitled by the license proxy's SHT session (also fetched with this channel's PE)."""
        if not raw_url.startswith("primefree://"):
            return raw_url

        station_id = raw_url[len("primefree://"):]
        # The scrape may drop a channel's free playback envelope while the
        # channel row and a previously resolved manifest are still cached.
        # That manifest cannot be licensed without the matching envelope.
        pe = self._channel_pe_for({**self.config, **self.cache}, station_id)
        if not pe:
            pe = self._refresh_envelope(station_id)
        if not pe:
            # A stream already playing holds its license; don't cut it off.
            pinned = stream_pin.get(self.source_name, self._stream_cache_key(station_id))
            if pinned:
                return pinned
            logger.warning("[%s] no current playback envelope for %s",
                           self.source_name, station_id[:40])
            return None
        pe_entry = self._channel_pe.get(station_id) or {}
        known_expiry = float(pe_entry.get('expiry') or 0) / 1000
        if pe_entry and (pe_entry.get('pe') != pe
                         or (known_expiry and known_expiry <= time.time() + 60)):
            # enrichItemMetadata returned a fresh envelope. Reuse it for the
            # following manifest polls and the license proxy's SHT request.
            refreshed = {**pe_entry, 'pe': pe, 'expiry': int((time.time() + 300) * 1000)}
            self._channel_pe[station_id] = refreshed
            self._update_cache('channel_pe', {**(self.cache.get('channel_pe') or {}),
                                              station_id: refreshed})
        pe_fingerprint = hashlib.sha256(pe.encode('utf-8')).hexdigest()[:16]
        cache_key = self._stream_cache_key(station_id)
        # A URL being played is kept past its TTL and envelope changes.
        pinned = stream_pin.get(self.source_name, cache_key)
        if pinned:
            return pinned
        cached = self._stream_url_cache.get(cache_key)
        if (cached and cached.get("expires_at", 0) > time.time()
                and cached.get("pe_fingerprint") == pe_fingerprint):
            logger.debug("[%s] resolve cache hit for %s", self.source_name, station_id[:40])
            return stream_pin.hold(self.source_name, cache_key, cached["url"])

        if not self._cookie_header:
            logger.warning("[%s] no cookie_header — cannot resolve stream URL for %s",
                           self.source_name, station_id[:40])
            return raw_url
        logger.debug("[%s] resolving live stream for %s", self.source_name, station_id[:40])
        url = self._resolve_live(station_id, pe)
        if not url and any(code.startswith('PlaybackEnvelope') for code in self._live_errors):
            # Amazon refused the envelope: get another and try once more.
            fresh = self._refresh_envelope(station_id)
            if fresh and fresh != pe:
                pe_fingerprint = hashlib.sha256(fresh.encode('utf-8')).hexdigest()[:16]
                url = self._resolve_live(station_id, fresh)

        if not url and stream_pin.once(f'{self.source_name}:envelope-rescrape', 600):
            self._requested_rescrape = True

        if url:
            self._stream_url_cache[cache_key] = {
                "url": url,
                "expires_at": time.time() + self._STREAM_URL_TTL,
                "pe_fingerprint": pe_fingerprint,
            }
            updated = dict(self.cache.get("stream_url_cache") or {})
            updated[cache_key] = self._stream_url_cache[cache_key]
            self._update_cache("stream_url_cache", updated)
            return stream_pin.hold(self.source_name, cache_key, url)

        logger.warning("[%s] could not resolve live stream for %s", self.source_name, station_id[:40])
        return None

    def _refresh_envelope(self, station_id: str) -> str | None:
        """A new playback envelope for one channel, read from the Live TV listing
        at play time because the saved one expired. The rest were saved by the
        same scrape and are as old, so a rescrape is asked for too. At most once
        a minute per channel, since a player keeps asking for its manifest."""
        if not self._LISTING_ENVELOPES or not self._cookie_header:
            return None
        if not stream_pin.once(f'{self.source_name}:envelope:{station_id}', 60):
            return None
        if stream_pin.once(f'{self.source_name}:envelope-rescrape', 600):
            self._requested_rescrape = True
        self._LIVE_TV_ATTEMPTS = 1   # a player is waiting: no pauses between tries
        started = time.time()
        self._harvested_channel_pe_ids = set()
        try:
            html = self._live_tv_html()
            if html:
                self._harvest_pe_from_html(html)
                seed = self._extract_pagination_seed(html)
                if seed and station_id not in self._harvested_channel_pe_ids:
                    self._harvest_until(seed, station_id)
        except Exception as exc:  # noqa: BLE001
            logger.warning('[%s] could not read the listing for a new playback envelope: %s',
                           self.source_name, type(exc).__name__)
        if self._harvested_channel_pe_ids:
            self._update_cache('channel_pe', dict(self._channel_pe))
        found = station_id in self._harvested_channel_pe_ids
        logger.info('[%s] playback envelope expired for %s: %s after %.1fs', self.source_name,
                    station_id[:40], 'got a new one' if found else 'found no new one', time.time() - started)
        return self._channel_pe[station_id]['pe'] if found else None

    def _harvest_until(self, seed: dict[str, Any], station_id: str) -> None:
        """Read listing pages four at a time until one has the channel. One after
        another, the last page takes about 12s, longer than a player waits; the
        first page's token works for every page (confirmed live 2026-12-24)."""
        size = int(self.PAGINATE_DEFAULT_PARAMS['pageSize'])

        def fetch(start: int) -> dict:
            r, error, _again = self._try_get(self.PAGINATE_URL, headers=self.PAGINATE_HEADERS, params={
                **self.PAGINATE_DEFAULT_PARAMS, 'paginationTargetId': seed['pagination_target_id'],
                'serviceToken': seed['service_token'], 'startIndex': str(start)})
            if r is None:
                logger.warning('[%s] listing page at %d failed: %s', self.source_name, start, error)
                return {'hasMoreItems': True}
            try:
                return r.json()
            except ValueError:
                return {}

        start = int(seed['start_index'])
        with ThreadPoolExecutor(max_workers=4) as pool:
            for _ in range(6):   # up to 2,400 channels
                pages = list(pool.map(fetch, range(start, start + 4 * size, size)))
                for page in pages:
                    for entity in page.get('entities') or []:
                        self._harvest_pe_from_entity(entity)
                if (station_id in self._harvested_channel_pe_ids
                        or not all(page.get('hasMoreItems') for page in pages)):
                    return
                start += 4 * size

    def forget_stream(self, station_id: str, url: str) -> bool:
        """Stop reusing a manifest URL that failed to load, so the next
        resolve() can return another. False if nothing was holding it."""
        cache_key = self._stream_cache_key(station_id)
        pinned = stream_pin.get(self.source_name, cache_key)
        stream_pin.drop(self.source_name, cache_key, url)
        cached = self._stream_url_cache.pop(cache_key, None)
        return bool(pinned or cached)

    def note_manifest(self, station_id: str, url: str, mpd: str) -> None:
        stream_pin.note_manifest(self.source_name, self._stream_cache_key(station_id), url, mpd)

    def _stream_cache_key(self, station_id: str) -> str:
        cap = self.config.get('_amazon_max_video_resolution') or self._MAX_VIDEO_RESOLUTION
        return station_id if cap == self._MAX_VIDEO_RESOLUTION else f'{station_id}@{cap}'

    def audit_resolve(self, raw_url: str) -> str:
        """Liveness-only resolution for the stream audit. Uses the catalog endpoint
        (cookies only, no playbackEnvelope) since the audit just checks the manifest is
        reachable — it does not exercise DRM. Keeps audits independent of PE freshness."""
        if not raw_url.startswith("primefree://"):
            return raw_url
        station_id = raw_url[len("primefree://"):]
        if not self._cookie_header:
            return raw_url
        url = self._resolve_channels([station_id]).get(station_id, "")
        return url if (url and not url.startswith("prs_error:")) else None

    def _resolve_live(self, title_id: str, pe: str | None = None) -> str | None:
        """Resolve the live DASH manifest URL from a GetLivePlaybackResources session."""
        self._live_errors = []
        data = self._get_live_playback_resources(self.config, title_id, pe, errors=self._live_errors)
        if not data:
            return None
        url_sets = data.get("livePlaybackUrls", {}).get("urlSets", {})
        default_id = data.get("livePlaybackUrls", {}).get("defaultUrlSetId", "")
        url = self._pick_manifest_from_urlsets(url_sets, default_id)
        if url:
            return url
        # Fallback: scan the response for a manifest URL (prefer a Qwilt host for clean URLs).
        blob = json.dumps(data)
        mpds = re.findall(r'https://[^"\\]+?\.mpd[^"\\]*', blob)
        if not mpds:
            return None
        return next((u for u in mpds if "qw" in u.lower()), mpds[0])

    @staticmethod
    def _pick_manifest_from_urlsets(url_sets: dict, default_id: str = "") -> str:
        """Pick a manifest URL from a PRS urlSets dict: prefer Qwilt CDN (clean URL, no
        obfuscating auth tokens), then the default set, then the first available."""
        for sdata in url_sets.values():
            m = sdata.get("urls", {}).get("manifest", {})
            if m.get("cdn") == "Qwilt" and m.get("url"):
                return m["url"]
        if default_id:
            u = url_sets.get(default_id, {}).get("urls", {}).get("manifest", {}).get("url", "")
            if u:
                return u
        for sdata in url_sets.values():
            u = sdata.get("urls", {}).get("manifest", {}).get("url", "")
            if u:
                return u
        return ""

    # ------------------------------------------------------------------
    # Direct HTTP stream URL resolution (Amazon PRS endpoint)
    # ------------------------------------------------------------------

    def _extract_cookie(self, name: str) -> str | None:
        m = re.search(rf'(?:^|;\s*){re.escape(name)}=([^;]+)', self._cookie_header)
        return m.group(1).strip() if m else None

    def _resolve_channels(self, station_ids: list[str]) -> dict[str, str]:
        """
        Resolves DASH manifest URLs for the given station GIPs via direct HTTP calls
        to Amazon's GetPlaybackResources PRS endpoint.  Uses a thread pool for parallel
        resolution — typical throughput is 20+ channels/second.

        Returns {station_id: dash_url} for all successfully resolved channels.
        Streams are CENC-encrypted (Widevine + PlayReady); DRM-capable clients only.
        """
        if not self._cookie_header:
            return {}

        results: dict[str, str] = {}

        import requests as _requests  # local import to avoid shadowing module-level name

        def _resolve_one(gip: str) -> tuple[str, str]:
            try:
                r = _requests.get(
                    self._PRS_URL,
                    params={
                        "deviceID": self._prs_device_id,
                        "deviceTypeID": "AOAGZA014O5RE",
                        "gascEnabled": "false",
                        "marketplaceID": self._marketplace_id,
                        "uxLocale": self._ux_locale,
                        "firmware": "1",
                        "playerType": "xp",
                        "operatingSystemName": "Windows",
                        "operatingSystemVersion": "10.0",
                        "deviceApplicationName": "Chrome",
                        "asin": gip,
                        "consumptionType": "Streaming",
                        "desiredResources": "PlaybackUrls,PlaybackSettings",
                        "resourceUsage": "CacheResources",
                        "videoMaterialType": "LiveStreaming",
                        "userWatchSessionId": str(uuid.uuid4()),
                        "displayWidth": "1920",
                        "displayHeight": "1080",
                        "deviceStreamingTechnologyOverride": "DASH",
                        "deviceDrmOverride": "CENC",
                        "deviceAdInsertionTypeOverride": "SSAI",
                        "deviceVideoCodecOverride": "H264",
                        # SD (not HD): Amazon labels the Widevine key with an HD/SD policy
                        # marker (PSSH protobuf field 5). HD keys are released only to L1
                        # hardware CDMs — desktop Chrome/Shaka and Linux Kodi run L3 software
                        # CDMs and get 403 {"code":"Denied"}. SD-policy keys release to L3,
                        # so SD plays on every client (capped ~576p vs 1080p). See
                        # dev/lab_notes_amazon_drm.md.
                        "deviceVideoQualityOverride": "SD",
                        "liveManifestType": "accumulating,live",
                        "playerAttributes": json.dumps({
                            "middlewareName": "Chrome",
                            "middlewareVersion": "146.0.0.0",
                            "nativeApplicationName": "Chrome",
                            "nativeApplicationVersion": "146.0.0.0",
                            "supportedAudioCodecs": "AAC",
                            "frameRate": "HFR",
                            "H264.codecLevel": "4.2",
                            "H265.codecLevel": "0.0",
                            "AV1.codecLevel": "0.0",
                        }, separators=(",", ":")),
                    },
                    headers=self._prs_headers,
                    timeout=self._PRS_TIMEOUT,
                )
                body = r.json()
            except Exception as exc:
                logger.debug("[%s] PRS request failed for %s: %s", self.source_name, gip[:40], exc)
                return gip, ""

            url_sets = body.get("playbackUrls", {}).get("urlSets", {})
            if not url_sets:
                top_err = body.get("error", {}).get("errorCode", "")
                res_err = body.get("errorsByResource", {}).get("PlaybackUrls", {}).get("errorCode", "")
                err = top_err or res_err
                if err:
                    logger.warning("[%s] PRS error for %s: %s", self.source_name, gip[:40], err)
                    return gip, f"prs_error:{err}"
                return gip, ""

            # Prefer Qwilt CDN (clean URL, no obfuscating auth tokens in path)
            for sdata in url_sets.values():
                m = sdata.get("urls", {}).get("manifest", {})
                if m.get("cdn") == "Qwilt" and m.get("url"):
                    return gip, m["url"]
            # Fall back to default or first available
            default_id = body.get("playbackUrls", {}).get("defaultUrlSetId", "")
            manifest = (
                url_sets.get(default_id, {}).get("urls", {}).get("manifest", {}).get("url", "")
                or next(
                    (s.get("urls", {}).get("manifest", {}).get("url", "")
                     for s in url_sets.values()
                     if s.get("urls", {}).get("manifest", {}).get("url")),
                    "",
                )
            )
            return gip, manifest

        logger.info("[%s] resolving %d stream URLs via PRS (%d workers)...",
                    self.source_name, len(station_ids), self._PRS_WORKERS)
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=self._PRS_WORKERS) as pool:
            for gip, url in pool.map(_resolve_one, station_ids):
                if url and not url.startswith("prs_error:"):
                    results[gip] = url
        elapsed = time.time() - t0
        logger.info("[%s] PRS resolved %d/%d stream URLs in %.1fs",
                    self.source_name, len(results), len(station_ids), elapsed)
        return results

    # ------------------------------------------------------------------
    # HTML / JSON extraction helpers
    # ------------------------------------------------------------------

    def _try_get(self, url: str, **kwargs) -> tuple[_requests.Response | None, str, bool]:
        """(response, error, worth another try) for one GET."""
        try:
            r = self.session.get(url, timeout=30, **kwargs)
        except _requests.RequestException as exc:
            return None, type(exc).__name__, isinstance(
                exc, (_requests.exceptions.ConnectionError, _requests.exceptions.Timeout))
        if r.status_code < 400:
            return r, '', False
        return None, f'HTTP {r.status_code}', r.status_code == 429 or r.status_code >= 500

    def get(self, url: str, **kwargs) -> _requests.Response | None:
        """BaseScraper.get, but its log line leaves out the query string:
        Amazon's is over 2 KB and carries session tokens."""
        r, error, _again = self._try_get(url, **kwargs)
        if r is None:
            logger.warning('[%s] GET %s failed: %s', self.source_name, url.split('?')[0], error)
        return r

    def _get_page(self, url: str, **kwargs) -> _requests.Response | None:
        """GET for a listing page. Amazon answers 503 now and then and is fine
        moments later, so errors like that are retried; one that lasts raises
        ScrapeRetrySoonError. None for an error that won't clear by itself."""
        path = url.split('?')[0]
        attempts = len(self._PAGE_RETRY_SECONDS) + 1
        for attempt in range(1, attempts + 1):
            r, error, again = self._try_get(url, **kwargs)
            if r is not None:
                if attempt > 1:
                    logger.info('[%s] %s answered on attempt %d', self.source_name, path, attempt)
                return r
            logger.warning('[%s] GET %s failed: %s (attempt %d/%d)', self.source_name, path, error,
                           attempt, attempts if again else attempt)
            if not again:
                return None
            if attempt < attempts:
                time.sleep(self._PAGE_RETRY_SECONDS[attempt - 1])
        raise ScrapeRetrySoonError(f'Amazon did not answer ({error}), so this scrape was skipped.')

    def _live_tv_html(self) -> str | None:
        """The Live TV page, or None. Amazon now and then answers with a small
        "Amazon.com" page (HTTP 200, no channels) in its place; the same
        request a few seconds later normally gets the real one."""
        for attempt in range(1, self._LIVE_TV_ATTEMPTS + 1):
            if attempt > 1:
                time.sleep(self._LIVE_TV_RETRY_SECONDS)
            page = self.get(self.LIVE_TV_URL)
            if not page:
                continue
            html = page.text
            if self._STATION_NEEDLE in html or self._extract_pagination_seed(html):
                return html
            title = re.search(r"<title[^>]*>([^<]*)", html)
            logger.info("[%s] Live TV page came back without channels (attempt %d/%d, %d chars, title %r)",
                        self.source_name, attempt, self._LIVE_TV_ATTEMPTS, len(html),
                        title.group(1).strip()[:80] if title else "")
        return None

    def _extract_initial_stations(self, html: str) -> dict[str, dict[str, Any]]:
        stations: dict[str, dict[str, Any]] = {}
        start = 0

        while True:
            idx = html.find(self._STATION_NEEDLE, start)
            if idx == -1:
                break

            obj_start = idx + len('"station":')
            blob = self._extract_balanced_json(html, obj_start)
            start = obj_start + 1
            if not blob:
                continue

            try:
                station = json.loads(blob)
            except json.JSONDecodeError:
                continue

            station_id = self._station_id(station)
            if station_id:
                stations[station_id] = station

        logger.debug("[%s] extracted %d stations from initial HTML", self.source_name, len(stations))
        return stations

    # ------------------------------------------------------------------
    # Per-channel playbackEnvelope harvesting
    # ------------------------------------------------------------------

    @staticmethod
    def _asin_from_fallback(url: str) -> str:
        m = re.search(r'/gp/video/detail/([A-Za-z0-9]{8,})', url or '')
        return m.group(1) if m else ''

    def _record_pe(self, gti: str, meta: dict, fallback_url: str = '') -> None:
        pe = (meta or {}).get('playbackEnvelope')
        if gti and pe:
            gti = str(gti)
            self._channel_pe[gti] = {
                'pe': pe,
                'expiry': (meta or {}).get('expiryTime', 0),
                'asin': self._asin_from_fallback(fallback_url),
            }
            self._harvested_channel_pe_ids.add(gti)

    def _harvest_pe_from_entity(self, entity: dict) -> None:
        """Capture a channel's playbackEnvelope from a paginate carousel entity."""
        for pa in (entity.get('playbackActions') or []):
            meta = pa.get('playbackExperienceMetadata') or {}
            gti = pa.get('channelId') or meta.get('channelId')
            if gti and meta.get('playbackEnvelope'):
                self._record_pe(gti, meta, pa.get('fallbackUrl', ''))
                return

    def _harvest_pe_from_html(self, html: str) -> None:
        """Capture playbackEnvelopes for the initial-page channels embedded in the livetv HTML.
        In a playbackAction object `channelId`, `fallbackUrl` and `expiryTime` precede the
        nested `playbackExperienceMetadata.playbackEnvelope`, so associate each envelope with
        the nearest preceding channelId in the same object."""
        for m in re.finditer(r'"playbackEnvelope":"((?:[^"\\]|\\.)+)"', html):
            pe = m.group(1)
            back = html[max(0, m.start() - 1500):m.start()]
            cids = re.findall(r'"channelId":"(amzn1\.dv\.gti\.[0-9a-f-]+)"', back)
            if not cids:
                continue
            gti = cids[-1]
            # Cached envelopes are from prior scrapes and must be refreshed and
            # marked as harvested on this scrape. Only skip duplicate envelopes
            # found earlier in the current HTML response.
            if gti in self._harvested_channel_pe_ids:
                continue
            # Before the envelope since at least 2026-12; accept it after one too.
            exp = (re.search(r'"expiryTime":(\d+)', back[back.rindex(gti):])
                   or re.search(r'"expiryTime":(\d+)', html[m.end():m.end() + 100]))
            fb = re.findall(r'"fallbackUrl":"([^"]+)"', back)
            self._record_pe(gti, {
                'playbackEnvelope': pe,
                'expiryTime': int(exp.group(1)) if exp else 0,
            }, fb[-1] if fb else '')

    def _extract_pagination_seed(self, html: str) -> dict[str, Any] | None:
        # All three fields live in the same JSON object in the page HTML.
        # There may be multiple pagination blocks (e.g. "Live events" and "Your stations").
        # We want the one whose EpgGroup entities contain station objects.
        pattern = re.compile(
            r'"paginationServiceToken":"(?P<token>[^"]+)"'
            r'[^}]{0,300}?"paginationStartIndex":(?P<start>\d+)'
            r'[^}]{0,300}?"paginationTargetId":"(?P<target>[^"]+)"',
            re.DOTALL,
        )
        best = None
        for m in pattern.finditer(html):
            # Check if station objects appear in the 5000 chars following this block —
            # that indicates this is the linear-station carousel, not a content carousel.
            window = html[m.start(): m.start() + 5000]
            if '"station":{' in window:
                best = m
                break  # take the first block that has station entities after it

        if best is None:
            # Fallback: use the last pagination block found (stations tend to be last)
            matches = list(pattern.finditer(html))
            if not matches:
                return None
            best = matches[-1]

        return {
            "start_index": int(best.group("start")),
            "pagination_target_id": best.group("target"),
            "service_token": best.group("token"),
        }

    def _paginate_stations(self, seed: dict[str, Any]) -> dict[str, dict[str, Any]]:
        stations: dict[str, dict[str, Any]] = {}
        start_index = int(seed["start_index"])
        pagination_target_id = seed["pagination_target_id"]
        service_token = seed["service_token"]
        has_more = True
        page_no = 0
        self._listing_cut_short = False

        while has_more and page_no < 200:
            params = dict(self.PAGINATE_DEFAULT_PARAMS)
            params.update(
                {
                    "paginationTargetId": pagination_target_id,
                    "serviceToken": service_token,
                    "startIndex": str(start_index),
                }
            )

            try:
                response = self._get_page(self.PAGINATE_URL, params=params, headers=self.PAGINATE_HEADERS)
            except ScrapeRetrySoonError:
                response = None   # keep the stations read so far
            if not response:
                self._listing_cut_short = True
                break

            try:
                payload = response.json()
            except ValueError:
                if self._cookie_header:
                    self._listing_cut_short = True
                    logger.warning("[%s] non-JSON paginateCollection response at startIndex=%s — cookies may be expired", self.source_name, start_index)
                else:
                    logger.info("[%s] pagination requires auth (no cookie configured) — using %d channels from initial page only", self.source_name, len(stations))
                break

            entities = payload.get("entities", []) or []
            logger.debug("[%s] page startIndex=%s: %d entities, hasMoreItems=%s",
                         self.source_name, start_index, len(entities), payload.get("hasMoreItems"))
            for entity in entities:
                station = entity.get("station") or {}
                station_id = self._station_id(station)
                if station_id:
                    stations[station_id] = station
                    self._harvest_pe_from_entity(entity)

            has_more = bool(payload.get("hasMoreItems"))

            # Amazon returns an updated serviceToken in each response — must use it
            # for the next request or subsequent pages return empty results.
            pagination = payload.get("pagination") or {}
            next_token = pagination.get("serviceToken") or pagination.get("token")
            if next_token:
                service_token = next_token

            next_index = payload.get("startIndex")
            if has_more:
                if isinstance(next_index, int) and next_index > start_index:
                    start_index = next_index
                else:
                    start_index += len(entities)
                    if not entities:
                        self._listing_cut_short = True
                        break
            page_no += 1

        logger.debug("[%s] extracted %d stations from pagination (%d pages)", self.source_name, len(stations), page_no)
        return stations

    @staticmethod
    def _extract_balanced_json(text: str, start_idx: int) -> str | None:
        depth = 0
        in_str = False
        esc = False
        started = False

        for i in range(start_idx, len(text)):
            ch = text[i]
            if not started:
                if ch == "{":
                    started = True
                    depth = 1
                else:
                    continue
                continue

            if in_str:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    in_str = False
                continue

            if ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    return text[start_idx : i + 1]

        return None

    # ------------------------------------------------------------------
    # Station / EPG mapping helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _station_id(station: dict[str, Any]) -> str | None:
        station_id = station.get("id")
        if not station_id:
            return None
        return str(station_id)

    def _channel_from_station(self, station_id: str, station: dict[str, Any]) -> ChannelData | None:
        name = _html.unescape((station.get("name") or "").strip())
        if not name:
            return None

        if station.get("isOnLinearNewsPage") or station.get("genre") == "news":
            category = "News"
        elif station.get("genre"):
            category = station["genre"].title()
        else:
            category = infer_category_from_name(name) or "Entertainment"

        return ChannelData(
            source_channel_id=station_id,
            name=name,
            stream_url=f"primefree://{station_id}",
            logo_url=station.get("logo"),
            category=category,
            language=infer_language_from_metadata(name, category),
            stream_type='dash',
            gracenote_id=resolve_gracenote('amazon_prime_free', lookup_key=station_id),
        )

    def _program_from_schedule(self, source_channel_id: str, airing: dict[str, Any],
                               movie_channel: bool = False) -> ProgramData | None:
        try:
            start_ms = int(airing["start"])
            end_ms = int(airing["end"])
        except (KeyError, TypeError, ValueError):
            return None

        if end_ms <= start_ms:
            return None

        metadata = airing.get("metadata") or {}
        # Episodic airings carry the show in seriesTitle and the episode name in
        # title. Guide title = show (so search finds it), sub-title = episode.
        # hideSeriesTitle is only Amazon's UI hint on single-show channels.
        airing_title = (metadata.get("title") or "").strip()
        series_title = (metadata.get("seriesTitle") or "").strip()
        title = series_title or airing_title or "Unknown"
        episode_title = None
        if series_title and airing_title and _title_key(airing_title) != _title_key(series_title):
            episode_title = airing_title
        season = self._positive_int(metadata.get("seasonNumber")) if series_title else None
        episode = self._positive_int(metadata.get("episodeNumber")) if series_title else None
        # Date-numbered uploads arrive as S2025 E20250621; keep the year-season,
        # drop the date "episode" so the guide doesn't show S2025E20250621.
        if episode and episode > 9999:
            episode = None
        synopsis = metadata.get("synopsis")
        poster = self._pick_image_url(metadata)
        rating = self._pick_rating(metadata)
        release_year = metadata.get("releaseYear")

        description = synopsis
        if release_year:
            description = f"{synopsis} ({release_year})" if synopsis else str(release_year)
        original_air_date = None
        if movie_channel and not series_title and str(release_year or "").isdigit() and 1900 <= int(release_year) <= datetime.now(timezone.utc).year + 1:
            original_air_date = date(int(release_year), 1, 1)

        return ProgramData(
            source_channel_id=source_channel_id,
            title=title,
            start_time=datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc),
            end_time=datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc),
            description=description,
            poster_url=poster,
            category=self._guess_program_category(metadata),
            rating=rating,
            episode_title=episode_title,
            season=season,
            episode=episode,
            original_air_date=original_air_date,
            # Series airings on movie channels (Lionsgate's Hell on Wheels) are
            # still episodes; this keeps their sub-title/episode-num in XMLTV.
            program_type="episode" if series_title else None,
        )

    @staticmethod
    def _positive_int(value: Any) -> int | None:
        try:
            n = int(value)
        except (TypeError, ValueError):
            return None
        return n if n > 0 else None

    @staticmethod
    def _pick_image_url(metadata: dict[str, Any]) -> str | None:
        for key in ("image", "modalImage"):
            image = metadata.get(key) or {}
            url = image.get("url")
            if url:
                return str(url)
        return None

    @staticmethod
    def _pick_rating(metadata: dict[str, Any]) -> str | None:
        rating = metadata.get("contentMaturityRating") or {}
        value = rating.get("rating")
        return str(value) if value else None

    @staticmethod
    def _guess_program_category(metadata: dict[str, Any]) -> str | None:
        badge = (metadata.get("linearBadge") or {}).get("label")
        # "ON NOW" is a UI badge on whatever is airing at scrape time, not a
        # genre; it used to land in XMLTV as a "Current" category.
        if badge == "LIVE":
            return "Live"
        return None
