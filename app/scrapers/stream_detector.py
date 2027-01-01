"""
Stream detector: given a URL (web page or direct stream link), discover the
working stream URL and the minimum HTTP headers the player needs.

Detection flow:
  1. YouTube URLs → resolved via yt-dlp (separate path).
  2. If URL already looks like a stream (.m3u8, .mp4, .webm), go straight to probe.
  3. Otherwise fetch the page, extract all stream candidates from JS/HTML,
     then follow <iframe src> chains up to MAX_IFRAME_DEPTH levels deep.
     HLS (.m3u8) candidates are collected first; direct video (.mp4, .webm)
     candidates are appended as lower-priority fallbacks.
  4. For each candidate, try four header combos in order:
       bare → User-Agent only → + Referer → + Origin
     HLS: the playlist must contain #EXTM3U.
     Direct video: a HEAD (or GET) must return a video/* content-type.
  5. Return DetectionResult with the first working URL + headers combo.
"""
from __future__ import annotations
import base64
import hashlib
import hmac
import json
import logging
import html
import os
import re
import secrets
import time
import uuid
import xml.etree.ElementTree as ET
from functools import lru_cache
from dataclasses import dataclass, field
from urllib.parse import urlsplit, urlunsplit, urljoin, parse_qs, unquote, quote

import requests

logger = logging.getLogger(__name__)

_BROWSER_UA = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
    'AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/145.0.0.0 Safari/537.36'
)

# Match bare .m3u8 URLs in HTML/JS source
_M3U8_RE = re.compile(
    r'https?://[^\s"\'<>()\[\]{}]+?\.m3u8(?:\?[^\s"\'<>()\[\]{}]*)?',
    re.IGNORECASE,
)
# Match JS object properties like src: "...", file: "...", url: "..."
# Covers both HLS (.m3u8) and direct video (.mp4, .webm) values
_PROP_RE = re.compile(
    r'''(?:src|source|file|url|hls|video|stream)\s*[:=]\s*['"]?(https?://[^\s'"<>()\[\]{}]+?\.(?:m3u8|mp4|webm|mjpg|mjpeg|jpg|jpeg)(?:\?[^\s'"<>()\[\]{}]*)?)''',
    re.IGNORECASE,
)
# Match bare direct-video URLs (.mp4, .webm) — lower priority than HLS
_VIDEO_URL_RE = re.compile(
    r'https?://[^\s"\'<>()\[\]{}]+?\.(?:mp4|webm|mjpg|mjpeg|jpg|jpeg)(?:\?[^\s"\'<>()\[\]{}]*)?',
    re.IGNORECASE,
)
_IFRAME_RE = re.compile(r'''<iframe[^>]+?src\s*=\s*['"]?([^'">\s]+)''', re.IGNORECASE)
_HUDL_EMBED_RE = re.compile(
    r'''https?://vcloud\.hudl\.com/broadcast/embed/(\d+)(?:[/?#]|$)''',
    re.IGNORECASE,
)
# Third-party domains that only serve ads, analytics, or tracking — never video.
# Skipping them avoids wasting the detection budget on GTM noscript iframes etc.
# HLS candidates intercepted by Playwright that are never the target stream —
# typically news-ticker widgets or ad pre-rolls on pirate sports pages.
# Each entry is (host_pattern, network_key): the candidate is suppressed only
# when its host matches the pattern AND network_key is absent from the page host
# (so detecting abcnews.go.com itself still works).
_PLAYWRIGHT_FALSE_POSITIVE_HOSTS: list[tuple[re.Pattern, str]] = [
    (re.compile(r'^abcnews-streams\.', re.IGNORECASE), 'abcnews'),
    (re.compile(r'^cbsn[-.]', re.IGNORECASE), 'cbsn'),
    (re.compile(r'^nbcnews-streams\.', re.IGNORECASE), 'nbcnews'),
    (re.compile(r'^foxnews-streams\.', re.IGNORECASE), 'foxnews'),
    (re.compile(r'^msnbc-streams\.', re.IGNORECASE), 'msnbc'),
]

_IFRAME_SKIP_HOSTS = frozenset({
    'www.googletagmanager.com', 'googletagmanager.com',
    'www.google-analytics.com', 'google-analytics.com',
    'www.googleadservices.com', 'googleadservices.com',
    'imasdk.googleapis.com',
    'www.doubleclick.net', 'doubleclick.net',
    'tpc.googlesyndication.com', 'pagead2.googlesyndication.com',
    'securepubads.g.doubleclick.net',
    'connect.facebook.net', 'www.facebook.com',
    'bat.bing.com',
    'www.clarity.ms',
    'cdn.heapanalytics.com',
    'cdn.segment.com',
    'cdn.amplitude.com',
})
# Domain suffixes whose subdomains serve ad video (VAST/pre-roll) manifests but
# never the target live stream.  Checked as host-suffix in _run_playwright_candidates
# so that pubads.g.doubleclick.net, securepubads.g.doubleclick.net, etc. are all
# covered by the single entry 'doubleclick.net'.
_PLAYWRIGHT_AD_HOST_SUFFIXES: frozenset[str] = frozenset({
    'doubleclick.net',       # Google DFP / GAM (pubads, securepubads, …)
    'googlesyndication.com', # Google AdSense / display
    'googleadservices.com',  # Google Ads tracking
    '2mdn.net',              # Google ad CDN (DoubleClick CDN)
    'adsystem.amazon.com',   # Amazon Advertising
})
_SCRIPT_SRC_RE = re.compile(r'''<script[^>]+?src\s*=\s*['"]?([^'">\s]+)''', re.IGNORECASE)
_SCRIPT_BLOCK_RE = re.compile(r'''<script\b[^>]*>(.*?)</script>''', re.IGNORECASE | re.DOTALL)
_META_VIDEO_RE = re.compile(
    r'''<meta[^>]+(?:property|name)\s*=\s*['"](og:video|twitter:video)['"][^>]+content\s*=\s*['"]([^'"]+)['"]''',
    re.IGNORECASE,
)
_META_PLAYER_RE = re.compile(
    r'''<meta[^>]+(?:property|name)\s*=\s*['"](twitter:player)['"][^>]+content\s*=\s*['"]([^'"]+)['"]''',
    re.IGNORECASE,
)
_JSON_URL_RE = re.compile(r'''https?://[^\s"'<>()\[\]{}]+?\.json(?:\?[^\s"'<>()\[\]{}]*)?''', re.IGNORECASE)
_JSON_REL_RE = re.compile(r'''['"]([^'"]+?\.json(?:\?[^'"]*)?)['"]''', re.IGNORECASE)
_BROWNRICE_STREAMURL_RE = re.compile(r'''camera\[['"]streamurl['"]\]\s*=\s*['"]([^'"]+)['"]''')
_BROWNRICE_NAME_RE = re.compile(r'''camera\[['"]name['"]\]\s*=\s*['"]([^'"]+)['"]''')
_BROWNRICE_TYPEID_RE = re.compile(r'''camera\[['"]typeid['"]\]\s*=\s*['"]([^'"]+)['"]''')
_PLAYER_RELATIVE_MEDIA_RE = re.compile(
    r'''(?:file|src|contentUrl)\s*[:=]\s*['"]([^'"]+?\.(?:m3u8|mp4|webm|mjpg|mjpeg|jpg|jpeg)(?:\?[^'"]*)?)['"]''',
    re.IGNORECASE,
)
_STATE_URL_RE = re.compile(
    r'''(?:["']?(?:streamingUrl|liveStreamingUrl|manifestUrl|masterUrl|hlsUrl|dashUrl|videoUrl|playerUrl|contentUrl|url|src|file|stream)["']?)\s*[:=]\s*['"]([^'"]+?\.(?:m3u8|mp4|webm|mjpg|mjpeg|jpg|jpeg)(?:\?[^'"]*)?)['"]''',
    re.IGNORECASE,
)
_IPCAMLIVE_IFRAME_RE = re.compile(
    r'https?://[a-z0-9]+\.ipcamlive\.com/player/player\.php\?[^"\'<>\s]*?alias=([A-Za-z0-9_-]+)',
    re.IGNORECASE,
)
_IPCAMLIVE_STREAMSTATE_URL = 'https://g1.ipcamlive.com/player/getcamerastreamstate.php'
_OXBLUE_IFRAME_RE = re.compile(r'https?://app\.oxblue\.com/\?openlink=([^&"\']+)', re.IGNORECASE)
_OXBLUE_OPENLINK_RE = re.compile(r'^https?://app\.oxblue\.com/\?openlink=([^&]+)', re.IGNORECASE)
_STEAM_WATCH_RE = re.compile(r'^https?://steamcommunity\.com/broadcast/watch/(\d+)', re.IGNORECASE)
_STEAM_BROADCASTSINFO_RE = re.compile(r'''data-broadcastsinfo="([^"]+)"''', re.IGNORECASE)
_STEAM_SESSION_RE = re.compile(r'''g_sessionID\s*=\s*"([^"]+)"''', re.IGNORECASE)
_EXPLORE_LIVECAM_RE = re.compile(r'^https?://(www\.)?explore\.org/livecams(?:/|$)', re.IGNORECASE)
_ABCNEWS_LIVE_RE = re.compile(r'^https?://(www\.)?abcnews\.com/(live|Live)(?:[?#].*)?$', re.IGNORECASE)
_CBS_LIVE_STREAM_RE = re.compile(r'^https?://(www\.)?cbs\.com/live-tv/stream/[^/?#]+/?(?:[?#].*)?$', re.IGNORECASE)
_STREAMSPORTS99_LIVE_RE = re.compile(
    r'''^https?://(www\.)?streamsports99\.(?:su|tv)/live-tv/([^/?#]+?)__([^/?#]+)(?:[?#].*)?$''',
    re.IGNORECASE,
)
_SHOUT_TV_LIVE_RE = re.compile(r'^https?://(www\.)?watch\.shout-tv\.com/live/\d+(?:[?#].*)?$', re.IGNORECASE)
_HEARTLAND_PLUS_RE = re.compile(
    r'^https?://(?:www\.)?watchheartlandplus\.com/(?:live/play/([^/?#]+)|live-tv)(?:[?#].*)?$',
    re.IGNORECASE,
)
_NBCNEWS_WATCH_RE = re.compile(r'^https?://(www\.)?nbcnews\.com/watch(?:[?#].*)?$', re.IGNORECASE)
_NBCNEWS_CALLLETTERS_RE = re.compile(r'''callLetters":"([^"]+)''', re.IGNORECASE)
_NBCNEWS_PLAYER_CALLLETTERS_RE = re.compile(
    r'''var\s+callletters\s*=\s*decodeURIComponent\(\s*'([^']+)'\s*\)''',
    re.IGNORECASE,
)
_CBS_STREAMING_URL_RE = re.compile(
    r'''"(?:streamingUrl|liveStreamingUrl)"\s*:\s*"?((?:https?:\\?/\\?/)[^"']+)''',
    re.IGNORECASE,
)
_NBCNEWS_FASTCHANNEL_ENTRY_RE = re.compile(
    r'''([A-Za-z0-9_]+):\{streamKey:.*?,hashUrl:"([^"]*)",scheduleKey:"([^"]+)"\}'''
)
_NBCNEWS_PORTABLEPLAYER_RE = re.compile(
    r'''([A-Z0-9_]+):"(https?://[^"]+/portableplayer/[^"]+)"'''
)
_NEWSON_STATION_RE = re.compile(
    r'''^https?://(www\.)?newson\.us/stationDetails/(\d+)(?:[?#].*)?/?$''',
    re.IGNORECASE,
)
_THETVAPP_RE = re.compile(
    r'''^https?://(www\.)?thetvapp\.to/tv/([^/?#]+?)(?:-live-stream)?/?(?:[?#].*)?$''',
    re.IGNORECASE,
)
_THETVAPP_STREAM_NAME_RE = re.compile(
    r'''<div[^>]+id=["']stream_name["'][^>]+name=["']([^"']+)["']''',
    re.IGNORECASE,
)
_VIDEASY_PLAYER_RE = re.compile(
    r'''^https?://(www\.)?player\.videasy\.net/(?:movie|tv)/[^/?#]+(?:[?#].*)?$''',
    re.IGNORECASE,
)
_VIDEASY_IFRAME_RE = re.compile(
    r'''https?://(www\.)?player\.videasy\.net/(?:movie|tv)/[^"'\s<>]+''',
    re.IGNORECASE,
)
_VIDEASY_TITLE_RE = re.compile(
    r'''(?:id=["']playerTitle["'][^>]*>([^<]+)</span>|class=["'][^"']*\bmedia-title\b[^"']*["'][^>]*>([^<]+)</h1>)''',
    re.IGNORECASE,
)
_VIDEASY_YEAR_RE = re.compile(
    r'''(?:Movie|TV)\s*•\s*(\d{4})''',
    re.IGNORECASE,
)
_VIDEASY_IMDB_RE = re.compile(r'''tt\d{7,9}''', re.IGNORECASE)
_GRAY_QUICKPLAY_PLAYER_RE = re.compile(
    r'''<meta[^>]+(?:property|name)\s*=\s*['"](player)['"][^>]+content\s*=\s*['"]quickplay['"]''',
    re.IGNORECASE,
)
_GRAY_QUICKPLAY_FEATURE_RE = re.compile(r'VisualMedia/QuickplayLivePlayer', re.IGNORECASE)
_GRAY_QUICKPLAY_LIVE_CARD_RE = re.compile(
    r'''qp-live-card.*?quickplay\.com/image/([A-Z0-9-]+)/0-16x9\.jpg\?width=250''',
    re.IGNORECASE | re.DOTALL,
)
_OZOLIO_IFRAME_RE = re.compile(
    r'''https?://relay\.ozolio\.com/pub\.api\?[^"'<> ]*cmd=iframe[^"'<> ]*oid=([^&"'<> ]+)''',
    re.IGNORECASE,
)
_OZOLIO_CAMERA_DOC_RE = re.compile(
    r'''camera_doc\s*:\s*["']([^"']+)["']''',
    re.IGNORECASE,
)
_ANTMEDIA_PLAY_RE = re.compile(
    r'^https?://([^/]+)/(?:[^/?#]+)/play\.html(?:[?#].*)?$',
    re.IGNORECASE,
)
_BALTIC_AUTH_TOKEN_RE = re.compile(
    r'''action\s*:\s*['"]auth_token['"][^{}]{0,200}?id\s*:\s*(\d+)''',
    re.IGNORECASE | re.DOTALL,
)
_SKYLINE_SOURCE_RE = re.compile(
    r'''source\s*:\s*['"]([^'"]+?m3u8\?a=[^'"]+)['"]''',
    re.IGNORECASE,
)
_EARTHCAM_EMBED_RE = re.compile(
    r'''https?://share\.earthcam\.net/embed/([^"'<>/\s]+)!/([^"'<>/\s]+)!''',
    re.IGNORECASE,
)
_EARTHCAM_VIDEO_EMBED_RE = re.compile(r'''(?:https?:)?//[^'"\s>]+?/js/video/embed\.php\?[^'"\s>]+''', re.IGNORECASE)
_EARTHCAM_PLAYER_PAGE_RE = re.compile(
    r'''^https?://share\.earthcam\.net/([^/?#]+)\.([^/?#]+)!?(?:[/?#]|$)''',
    re.IGNORECASE,
)
_TVPASS_CHANNEL_RE = re.compile(r'^https?://(www\.)?tvpass\.org/channel/([^/?#]+)', re.IGNORECASE)
_BIGO_PAGE_RE = re.compile(r'^https?://(?:www\.)?bigo\.tv/(?:[a-z]{2}/)?(\d+)(?:[/?#]|$)', re.IGNORECASE)
_NIMO_PAGE_RE = re.compile(r'^https?://(?:www\.)?nimo\.tv/([^/?#]+)(?:[/?#]|$)', re.IGNORECASE)
# anchorId and roomId embedded as SSR JSON in the nimo.tv room page HTML
_NIMO_ANCHOR_ID_RE = re.compile(r'"anchorId"\s*:\s*(\d{10,})')
_NIMO_ROOM_ID_RE = re.compile(r'"roomId"\s*:\s*(\d{6,})')
# Stream name pattern: su{anchorId}r{32-char-hex} — appears in liveScreenshot URLs
_NIMO_WS_STREAM_NAME_RE = re.compile(rb'su\d{10,}r[a-f0-9]{20,}')
# Static signing fm key for ctype=nimo_web/appid=81 (from hysdkd.js — DWq8BcJ3h6DJt6TY_$0_$1_$2_$3)
_NIMO_FM_ENCODED = 'RFdxOEJjSjNoNkRKdDZUWV8kMF8kMV8kMl8kMw=='
_NIMO_FM_DECODED = base64.b64decode(_NIMO_FM_ENCODED).decode()  # DWq8BcJ3h6DJt6TY_$0_$1_$2_$3
# AES-128-CBC key/IV for api.nimo.tv encrypted endpoints (keyType=2)
_NIMO_AES_KEY = b'cuFxxDSU9MCv8qdH'
_VIDEOLINQ_PAGE_RE = re.compile(r'^https?://control\.videolinq\.com/public/([A-Za-z0-9_-]+)', re.IGNORECASE)
_VIDEOLINQ_IFRAME_RE = re.compile(r'''https?://control\.videolinq\.com/public/([A-Za-z0-9_-]+)''', re.IGNORECASE)
_LIGHTCAST_PLAYER_PAGE_RE = re.compile(r'''/player/(\d+)(?:/(\d+))?''', re.IGNORECASE)
_LIGHTCAST_PLAYER_URL_RE = re.compile(
    r'''https?:\\?/\\?/(?:www\.lightcast\.com\\?/embed|embed\.cdn01\.net)\\?/player\.php[^"'<>\s]+''',
    re.IGNORECASE,
)
# cdn01.net is Lightcast's CDN domain — player.php and config2.php are the same API
_LIGHTCAST_PLAYER_HOSTS = frozenset({'www.lightcast.com', 'embed.cdn01.net'})
_LIGHTCAST_CONFIG_URL_RE = re.compile(r'''var\s+configUrl\s*=\s*['"]([^'"]+)['"]''', re.IGNORECASE)
_LIGHTCAST_FILE_RE = re.compile(r'''file\s*:\s*["']([^"']+)["']''', re.IGNORECASE)

_YOUTUBE_RE = re.compile(
    r'^https?://(www\.)?(youtube\.com/(watch|live|embed/|@|channel|user|c/|shorts/)|youtu\.be/)',
    re.IGNORECASE,
)
# Forms _YOUTUBE_RE doesn't cover but the YouTube resolver should still own when
# one is entered directly: the mobile/music hosts and bare playlists.
_YOUTUBE_ALT_RE = re.compile(
    r'^https?://((m|music)\.youtube\.com/|(www\.)?youtube\.com/playlist\b)',
    re.IGNORECASE,
)
_YOUTUBE_CHANNEL_PATH_RE = re.compile(r'^/(@[^/]+|(?:channel|user|c)/[^/]+)(?:/.*)?$', re.IGNORECASE)
_YOUTUBE_NOT_LIVE_ERROR = (
    "This YouTube video isn't a live stream. Custom channels need a live "
    'stream; to make a channel from videos or playlists, use a tool such '
    'as ErsatzTV or Tunarr.'
)
# yt-dlp options that keep a playlist (a channel page, or watch?v=…&list=…) from
# being extracted video by video: that ran for minutes in the web worker and got
# the container OOM-killed (issue #148).  A playlist never yields a stream here
# anyway.  playlist_items also stops a long list from being paged through.
_YTDLP_NO_PLAYLIST_OPTS = {
    'noplaylist': True,
    'extract_flat': 'in_playlist',
    'playlist_items': '1',
}


def is_youtube_page(url: str | None) -> bool:
    return bool(url and (_YOUTUBE_RE.match(url) or _YOUTUBE_ALT_RE.match(url)))


def _youtube_live_url(url: str) -> str:
    """A channel URL (any tab) pointed at the channel's current live stream;
    any other YouTube URL unchanged."""
    parts = urlsplit(url)
    match = _YOUTUBE_CHANNEL_PATH_RE.match(parts.path)
    if not match or (parts.hostname or '').lower().endswith('youtu.be'):
        return url
    return f'https://www.youtube.com/{match.group(1)}/live'


_TWITCH_RE = re.compile(
    r'^https?://(www\.)?(twitch\.tv/(?:videos/|clip/|[^/?#]+)|player\.twitch\.tv/[^?#]+)',
    re.IGNORECASE,
)
# Player clients tried in order. YouTube expanded its GVS PO Token requirement
# to web_safari/web/ios/tv in mid-2026 — without a PO token provider those
# clients return zero formats ("No video formats found!"), and the first client
# that resolves wins. android goes first: confirmed 2026-10-26 it plays a live
# stream cleanly for minutes, as does mweb. android_vr still resolves live
# streams without a PO token, but YouTube now 403s their segments ~30s in, so
# it would "resolve fine" and then die mid-stream; it stays as a late fallback
# for content the others can't serve (it covers some android excludes). `tv`
# only returns storyboard-image formats for live streams, so it's left out.
_YT_PLAYER_CLIENTS = ('android', 'mweb', 'android_vr', 'web_safari', 'web', 'ios')

# Automatic fallback when YouTube starts refusing a client's segments (as it did to
# android_vr in 2026-10): a client can still resolve a live stream and then have
# every segment 403 a few seconds in. googlevideo URLs don't name the client, but a
# resolve's `ei` value appears in both its manifest URL and every segment URL, so
# each resolve records ei -> client, and the custom segment proxy reports 403s back
# here. A client that collects _YT_403_DEMOTE_AT of them inside _YT_403_WINDOW_S is
# moved to the end of the order for _YT_DEMOTE_S, so the next tune uses the next
# client without a code change. The stream that hit the 403s still drops.
_YT_EI_RE = re.compile(r'/ei/([^/]+)/')
_YT_EI_TTL_S = 6 * 60 * 60  # googlevideo URLs expire within about 6h
_YT_403_WINDOW_S = 120
_YT_403_DEMOTE_AT = 5
_YT_DEMOTE_S = 24 * 60 * 60


def _yt_redis():
    import redis
    return redis.from_url(os.environ.get('REDIS_URL', 'redis://localhost:6379/0'))


def _yt_client_order() -> tuple[str, ...]:
    """_YT_PLAYER_CLIENTS with currently demoted clients moved to the end (kept,
    not dropped, so a run where every client is demoted still tries them all)."""
    try:
        r = _yt_redis()
        demoted = {c for c in _YT_PLAYER_CLIENTS if r.exists(f'yt:demoted:{c}')}
    except Exception:  # noqa: BLE001 — no Redis means no fallback, not no YouTube
        return _YT_PLAYER_CLIENTS
    if not demoted:
        return _YT_PLAYER_CLIENTS
    return (tuple(c for c in _YT_PLAYER_CLIENTS if c not in demoted)
            + tuple(c for c in _YT_PLAYER_CLIENTS if c in demoted))


def _yt_note_resolve(stream_url: str, client: str) -> None:
    match = _YT_EI_RE.search(stream_url or '')
    if not match:
        return
    try:
        _yt_redis().setex(f'yt:ei:{match.group(1)}', _YT_EI_TTL_S, client)
    except Exception:  # noqa: BLE001
        pass


def note_youtube_segment_403(segment_url: str) -> None:
    """Called by the custom segment proxy for a googlevideo 403; demotes the client
    that produced this stream once it has collected enough of them recently."""
    match = _YT_EI_RE.search(segment_url or '')
    if not match:
        return
    try:
        r = _yt_redis()
        client = r.get(f'yt:ei:{match.group(1)}')
        if not client:
            return
        client = client.decode()
        key = f'yt:403:{client}'
        count = r.incr(key)
        if count == 1:
            r.expire(key, _YT_403_WINDOW_S)
        if count >= _YT_403_DEMOTE_AT and r.set(f'yt:demoted:{client}', '1', nx=True, ex=_YT_DEMOTE_S):
            r.delete(key)
            logger.warning(
                '[youtube] client=%s got %d segment 403s within %ds — trying the other clients '
                'first for the next %dh', client, count, _YT_403_WINDOW_S, _YT_DEMOTE_S // 3600)
    except Exception:  # noqa: BLE001
        pass


def _ytdlp_verbose_enabled() -> bool:
    """yt-dlp's full extractor trace is noisy; gate it behind an env flag so an
    operator can flip it on (FC_YTDLP_VERBOSE=1) to debug a specific channel
    without a code change or redeploy."""
    return (os.environ.get('FC_YTDLP_VERBOSE') or '').strip().lower() in ('1', 'true', 'yes', 'on')


class _YtdlpLogger:
    """Bridge yt-dlp's internal logging into our application logger.

    yt-dlp calls debug()/info()/warning()/error() on whatever object is passed
    as ydl_opts['logger']. Routing those through our logger puts the verbose
    extractor trace — player-client fallbacks, n-signature solving, JS runtime
    selection — in the container log right next to our own [youtube] lines.
    """

    def __init__(self, prefix: str = '[yt-dlp]'):
        self._prefix = prefix

    def debug(self, msg):
        # yt-dlp prefixes genuine debug lines with '[debug] '; anything else is a
        # stdout line (e.g. the format table) it also funnels through debug().
        if isinstance(msg, str) and msg.startswith('[debug] '):
            logger.debug('%s %s', self._prefix, msg)
        else:
            logger.info('%s %s', self._prefix, msg)

    def info(self, msg):
        logger.info('%s %s', self._prefix, msg)

    def warning(self, msg):
        logger.warning('%s %s', self._prefix, msg)

    def error(self, msg):
        logger.error('%s %s', self._prefix, msg)

# Content-types accepted for non-HLS direct video probing
_VIDEO_CONTENT_TYPES = ('video/', 'audio/', 'application/octet-stream')
_BLOCKED_STATUS_CODES = {403, 429, 451, 503}
_OXBLUE_APP_ID = 'fc18eb502cb52d060bd93897e21d9491'
_OXBLUE_API_BASE = 'https://api.oxblue.com/v1'


def _sync_playwright():
    from playwright.sync_api import sync_playwright
    return sync_playwright


_STEALTH_INIT_SCRIPT = """
(function () {
    // Remove the automation flag all fingerprinters check first.
    Object.defineProperty(navigator, 'webdriver', {get: () => undefined});

    // Ensure plugins array is non-empty (empty = headless giveaway).
    try {
        if (!navigator.plugins || !navigator.plugins.length) {
            Object.defineProperty(navigator, 'plugins', {
                get: () => { const a = [1,2,3,4,5]; a.__proto__ = navigator.plugins.__proto__; return a; }
            });
        }
    } catch(e) {}

    // Natural language list.
    try {
        Object.defineProperty(navigator, 'languages', {get: () => ['en-US', 'en']});
    } catch(e) {}

    // Chrome runtime object expected by many fingerprinters.
    if (!window.chrome) {
        window.chrome = {runtime: {}, loadTimes: function(){}, csi: function(){}, app: {}};
    }

    // Fix permissions query so 'notifications' check doesn't expose automation.
    try {
        const _origQuery = window.navigator.permissions.query.bind(navigator.permissions);
        window.navigator.permissions.query = (p) =>
            p.name === 'notifications'
                ? Promise.resolve({state: Notification.permission})
                : _origQuery(p);
    } catch(e) {}
})();
"""


@dataclass
class DetectionResult:
    stream_url: str | None = None
    stream_type: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    needs_proxy: bool = False   # True when segment access also requires headers
    success: bool = False
    error: str | None = None
    is_youtube: bool = False
    resolver: str | None = None
    opaque_id: str | None = None  # e.g. 'videolinq://<id>' for fast re-resolution


def _nimo_aes_encrypt(plaintext: str) -> str | None:
    """AES-128-CBC encrypt plaintext with nimo.tv's keyType=2 key, return uppercase hex."""
    try:
        try:
            from Cryptodome.Cipher import AES as _AES
            from Cryptodome.Util.Padding import pad as _pad
        except ImportError:
            from Crypto.Cipher import AES as _AES  # type: ignore[no-redef]
            from Crypto.Util.Padding import pad as _pad  # type: ignore[no-redef]
        ct = _AES.new(_NIMO_AES_KEY, _AES.MODE_CBC, _NIMO_AES_KEY).encrypt(
            _pad(plaintext.encode(), 16)
        )
        return ct.hex().upper()
    except Exception:
        return None


class StreamDetector:
    MAX_IFRAME_DEPTH = 3
    TIMEOUT = 12
    DETECT_BUDGET_SECONDS = 45
    PLAYWRIGHT_MIN_REMAINING_SECONDS = 13

    def __init__(self, stage_callback=None):
        self._stage_callback = stage_callback
        self._last_stage: tuple[str, str | None] | None = None

    def _set_stage(self, stage: str, detail: str | None = None) -> None:
        if not self._stage_callback:
            return
        key = (stage, detail)
        if key == self._last_stage:
            return
        self._last_stage = key
        try:
            self._stage_callback(stage, detail)
        except Exception:
            pass

    def detect(self, input_url: str) -> DetectionResult:
        self._candidate_resolvers: dict[str, str] = {}
        self._candidate_page_urls: dict[str, str] = {}
        self._videolinq_id_map: dict[str, str] = {}  # HLS URL → VideoLinq channel ID
        self._ipcamlive_id_map: dict[str, str] = {}  # HLS URL → ipcamlive alias
        self._trusted_hls: set[str] = set()          # URLs from provider APIs (skip segment probe)
        self._detect_deadline = time.perf_counter() + self.DETECT_BUDGET_SECONDS
        self._detect_budget_hit = False
        self._set_stage('starting', urlsplit(input_url).netloc or None)
        # Fast path for yt-dlp-native sites we know it can own cleanly.
        if is_youtube_page(input_url):
            self._set_stage('yt-dlp', urlsplit(input_url).netloc or None)
            try:
                return self._resolve_youtube(input_url)
            finally:
                self._detect_deadline = None
        # Bigo fast path — direct API call is faster and more reliable than yt-dlp's extractor.
        if _BIGO_PAGE_RE.match(input_url):
            self._set_stage('checking embedded APIs', urlsplit(input_url).netloc or None)
            with requests.Session() as _s:
                _s.headers.update({'User-Agent': _BROWSER_UA})
                bigo_candidates = self._extract_bigo_provider_candidates(_s, input_url, '')
            if bigo_candidates:
                with requests.Session() as _s:
                    _s.headers.update({'User-Agent': _BROWSER_UA})
                    result = self._probe(_s, bigo_candidates[0], input_url, self._origin_of(input_url))
                if not result.resolver:
                    result.resolver = 'bigo'
                return result
        if _NIMO_PAGE_RE.match(input_url):
            self._set_stage('checking embedded APIs', urlsplit(input_url).netloc or None)
            nimo_candidates = self._extract_nimo_provider_candidates(input_url)
            if nimo_candidates:
                with requests.Session() as _s:
                    _s.headers.update({'User-Agent': _BROWSER_UA})
                    result = self._probe(_s, nimo_candidates[0], input_url, self._origin_of(input_url))
                if not result.resolver:
                    result.resolver = 'nimo'
                return result
            return DetectionResult(error='No live stream found on nimo.tv page (stream may be offline)')
        if _TWITCH_RE.match(input_url):
            self._set_stage('twitch', urlsplit(input_url).netloc or None)
            try:
                return self._resolve_twitch(input_url)
            finally:
                self._detect_deadline = None
        best_failure: DetectionResult | None = None
        _p = urlsplit(input_url)
        _url_for_extractor_check = urlunsplit((_p.scheme, _p.netloc, _p.path, '', ''))
        if self._yt_dlp_has_dedicated_extractor(_url_for_extractor_check):
            self._set_stage('yt-dlp', _url_for_extractor_check)
            result = self._resolve_yt_dlp_url(input_url)
            if result.success:
                return result
            if result.stream_type or result.error:
                best_failure = result

        try:
            from curl_cffi import requests as _cffi
            session = _cffi.Session(impersonate='chrome120')
            # curl_cffi sets the correct matching UA for the impersonated browser;
            # overriding it with a mismatched version defeats fingerprint spoofing.
        except Exception:
            session = requests.Session()
            session.headers.update({'User-Agent': _BROWSER_UA})

        try:
            if self._is_stream_url(input_url):
                candidates = [input_url]
                page_url = input_url
            else:
                page_url = input_url
                self._set_stage('checking embedded APIs', urlsplit(input_url).netloc or None)
                candidates = self._extract_lightcast_provider_candidates(session, input_url, '')
                if not candidates:
                    candidates = self._extract_bigo_provider_candidates(session, input_url, '')
                if not candidates:
                    self._set_stage('fetching page', urlsplit(input_url).netloc or None)
                    candidates = self._extract_from_page(session, input_url, depth=0)
                if not candidates:
                    if self._detect_budget_hit:
                        return DetectionResult(error=f'Detection timed out after {self.DETECT_BUDGET_SECONDS}s')
                    return best_failure or DetectionResult(error='No stream URL found on page or in iframes')

            origin = self._origin_of(page_url)
            self._set_stage('probing candidates', urlsplit(page_url).netloc or None)

            for candidate in candidates:
                candidate = self._unwrap_stream_wrapper(html.unescape(candidate))
                if _YOUTUBE_RE.match(candidate):
                    result = self._resolve_youtube(candidate)
                    if result.success:
                        return result
                    if result.stream_type or result.error:
                        if self._is_blocked_failure(best_failure) and not self._is_blocked_failure(result):
                            continue
                        if self._is_blocked_failure(result):
                            best_failure = result
                            continue
                        best_failure = result
                    continue
                if _TWITCH_RE.match(candidate):
                    result = self._resolve_twitch(candidate)
                    if result.success:
                        return result
                    if result.stream_type or result.error:
                        if self._is_blocked_failure(best_failure) and not self._is_blocked_failure(result):
                            continue
                        if self._is_blocked_failure(result):
                            best_failure = result
                            continue
                        best_failure = result
                    continue
                candidate_page_url = self._candidate_page_urls.get(candidate) or page_url
                candidate_origin = self._origin_of(candidate_page_url)
                result = self._probe(session, candidate, candidate_page_url, candidate_origin)
                if result.success:
                    if not result.resolver:
                        result.resolver = self._candidate_resolvers.get(candidate) or 'page scrape'
                    vl_id = self._videolinq_id_map.get(candidate)
                    if vl_id:
                        result.opaque_id = f'videolinq://{vl_id}'
                    ipc_alias = self._ipcamlive_id_map.get(candidate)
                    if ipc_alias:
                        result.opaque_id = f'ipcamlive://{ipc_alias}'
                    return result
                if result.stream_type or result.error:
                    if self._is_blocked_failure(best_failure) and not self._is_blocked_failure(result):
                        continue
                    if self._is_blocked_failure(result):
                        best_failure = result
                        continue
                    best_failure = result

            if self._detect_budget_hit:
                return DetectionResult(error=f'Detection timed out after {self.DETECT_BUDGET_SECONDS}s')
            if best_failure:
                if not best_failure.stream_url and candidates:
                    best_failure.stream_url = self._unwrap_stream_wrapper(html.unescape(candidates[0]))
                return best_failure

            if candidates:
                return DetectionResult(
                    stream_url=candidates[0],
                    error='Stream URL found but no header combination allowed access',
                )
            return DetectionResult(error='No stream found')

        except Exception as exc:
            logger.warning('[detector] unexpected error for %s: %s', input_url[:80], exc)
            return DetectionResult(error=str(exc))
        finally:
            self._detect_deadline = None

    # ------------------------------------------------------------------ helpers

    def _detect_budget_remaining(self) -> float | None:
        deadline = getattr(self, '_detect_deadline', None)
        if deadline is None:
            return None
        return deadline - time.perf_counter()

    def _detect_budget_exhausted(self) -> bool:
        remaining = self._detect_budget_remaining()
        if remaining is None:
            return False
        if remaining <= 0:
            self._detect_budget_hit = True
            return True
        return False

    @staticmethod
    def _is_stream_url(url: str) -> bool:
        path = urlsplit(url).path.lower()
        return any(ext in path for ext in ('.m3u8', '.mp4', '.webm', '.mpd', '.mjpg', '.mjpeg', '.jpg', '.jpeg')) or path.endswith('.ts')

    @staticmethod
    def _is_hls_url(url: str) -> bool:
        path = urlsplit(url).path.lower()
        return '.m3u8' in path

    @staticmethod
    def infer_stream_type(url: str | None, content_type: str | None = None) -> str | None:
        path = urlsplit(url or '').path.lower()
        ct = (content_type or '').split(';', 1)[0].strip().lower()

        if '.m3u8' in path or 'mpegurl' in ct:
            return 'hls'
        if '.mpd' in path or ct in ('application/dash+xml', 'video/vnd.mpeg.dash.mpd'):
            return 'dash'
        if path.endswith('.ts') or ct in ('video/mp2t', 'video/mp2t;charset=utf-8'):
            return 'mpegts'
        if '.mjpg' in path or '.mjpeg' in path or ct.startswith('multipart/x-mixed-replace'):
            return 'mjpeg'
        if '.jpg' in path or '.jpeg' in path or ct == 'image/jpeg':
            return 'jpeg_snapshot'
        if '.mp4' in path or ct == 'video/mp4':
            return 'mp4'
        if '.webm' in path or ct == 'video/webm':
            return 'webm'
        if '.mov' in path or ct == 'video/quicktime':
            return 'mov'
        if '.mkv' in path or ct == 'video/x-matroska':
            return 'mkv'
        if ct.startswith('video/') or ct.startswith('audio/'):
            return 'direct'
        return None

    @staticmethod
    def _origin_of(url: str) -> str:
        p = urlsplit(url)
        return f'{p.scheme}://{p.netloc}'

    @staticmethod
    def _is_blocked_failure(result: DetectionResult | None) -> bool:
        if not result or result.success:
            return False
        err = (result.error or '').lower()
        return (
            result.error == 'Unauthorized'
            or 'blocked or restricted' in err
            or 'access denied' in err
            or 'auth required' in err
        )

    @staticmethod
    def _unwrap_stream_wrapper(url: str) -> str:
        """
        Some pages expose player wrapper URLs whose query params contain the real
        stream URL. Prefer the nested stream when present.
        """
        try:
            parsed = urlsplit(url)
            params = parse_qs(parsed.query)
        except Exception:
            return url

        for key in ('param', 'src', 'url', 'stream', 'file'):
            values = params.get(key) or []
            for value in values:
                candidate = unquote((value or '').strip())
                if candidate and StreamDetector._is_stream_url(candidate):
                    return candidate
        return url

    def _extract_from_page(
        self,
        session: requests.Session,
        url: str,
        depth: int,
        referer: str | None = None,
    ) -> list[str]:
        if depth > self.MAX_IFRAME_DEPTH or self._detect_budget_exhausted():
            return []
        try:
            self._set_stage('fetching page', urlsplit(url).netloc or None)
            headers = {'Referer': referer} if referer else None
            r = session.get(url, timeout=self.TIMEOUT, headers=headers)
            if not r.ok and r.status_code in _BLOCKED_STATUS_CODES:
                # PerimeterX and similar WAFs fingerprint the TLS handshake; a
                # single retry with a different impersonation often gets through.
                try:
                    from curl_cffi import requests as _cffi_retry
                    _alt_r = _cffi_retry.Session(impersonate='safari17_0').get(
                        url, timeout=8, headers=headers,
                    )
                    if _alt_r.ok:
                        r = _alt_r
                except Exception:
                    pass
            if not r.ok:
                # Pages behind bot-protection (Cloudflare JS challenge, etc.) block
                # plain HTTP requests but a real browser can still load them.  Fall
                # through to Playwright so we still capture the HLS manifest request.
                if r.status_code in _BLOCKED_STATUS_CODES:
                    nexstar_candidates = self._extract_nexstar_wordpress_candidates(session, url)
                    for _c in nexstar_candidates:
                        self._candidate_resolvers.setdefault(_c, 'nexstar anvato live')
                        self._candidate_page_urls.setdefault(_c, url)
                    if nexstar_candidates:
                        return nexstar_candidates
                    videasy_candidates = self._extract_videasy_provider_candidates(session, url, '')
                    if videasy_candidates:
                        return videasy_candidates
                    # Bot-protected page: give Playwright extra time for the challenge to
                    # resolve and the real page + video player to initialise.
                    return self._run_playwright_candidates(url, max_wait_ms=25000)
                return []
            text = r.text
        except Exception as exc:
            logger.debug('[detector] page fetch failed %s: %s', url[:80], exc)
            return []

        # Priority extractors: known live-cam / embed providers whose stream URL
        # should take precedence over generic m3u8 URLs baked into the page HTML
        # (e.g. related-story clips that are VOD, not the actual live feed).
        _priority_hls: list[str] = []
        _nexstar = self._extract_nexstar_anvato_live_candidates(session, url, text)
        if not _nexstar and 'nexstarVideoPluginSettings' in text:
            # A Nexstar page whose HTML leaves the player out (FOX 8 when the
            # retry gets past its bot check); the WordPress copy has it.
            _nexstar = self._extract_nexstar_wordpress_candidates(session, url)
        for _c in _nexstar:
            if _c not in _priority_hls:
                _priority_hls.append(_c)
                self._candidate_resolvers.setdefault(_c, 'nexstar anvato live')
                self._candidate_page_urls.setdefault(_c, url)
        for _c in self._extract_videolinq_provider_candidates(session, url, text):
            if _c not in _priority_hls:
                _priority_hls.append(_c)
                self._candidate_resolvers.setdefault(_c, 'videolinq')
                self._candidate_page_urls.setdefault(_c, url)
        for _c in self._extract_ipcamlive_provider_candidates(session, url, text):
            if _c not in _priority_hls:
                _priority_hls.append(_c)
                self._candidate_resolvers.setdefault(_c, 'ipcamlive')
                self._candidate_page_urls.setdefault(_c, url)
        for _c in self._extract_earthcam_provider_candidates(session, url, text):
            if _c not in _priority_hls:
                _priority_hls.append(_c)
                self._candidate_resolvers.setdefault(_c, 'earthcam')
        hudl_embedded = bool(_HUDL_EMBED_RE.search(url) or _HUDL_EMBED_RE.search(html.unescape(text)))
        for _c in self._extract_hudl_provider_candidates(session, url, text):
            if _c not in _priority_hls:
                _priority_hls.append(_c)
                self._candidate_resolvers.setdefault(_c, 'hudl')
                self._candidate_page_urls.setdefault(_c, url)

        # A recognised live embed takes priority over unrelated page media.
        _known_live_embed_found = (
            bool(_VIDEOLINQ_IFRAME_RE.search(text)) or bool(_VIDEOLINQ_PAGE_RE.match(url))
            or bool(_IPCAMLIVE_IFRAME_RE.search(html.unescape(text)))
            or bool(_EARTHCAM_EMBED_RE.search(html.unescape(text)))
            or bool(_EARTHCAM_PLAYER_PAGE_RE.match(url))
            or hudl_embedded
        )

        # Use the provider's stream, or report it offline. Generic extraction can
        # mistake a background video or ad for the live player (WZDM embeds both
        # a Hudl broadcast and a looping YouTube video).
        if _known_live_embed_found:
            return _priority_hls

        hls_candidates, video_candidates = self._extract_generic_candidates(text)

        # Prepend so priority candidates are probed before generic page-level m3u8s.
        for _c in reversed(_priority_hls):
            if _c not in hls_candidates:
                hls_candidates.insert(0, _c)

        state_hls, state_video = self._extract_embedded_state_candidates(text, url)
        for c in state_hls:
            if c not in hls_candidates:
                hls_candidates.append(c)
        for c in state_video:
            if c not in video_candidates:
                video_candidates.append(c)

        # URLs in data-* attributes are HTML-entity-encoded with backslash-escaped
        # slashes (e.g. data-playlist-config="...https:\/\/...m3u8...").  Decode
        # the full page and re-run generic extraction to surface those URLs.
        decoded_text = html.unescape(text).replace('\\/', '/')
        if decoded_text != text:
            dec_hls, dec_video = self._extract_generic_candidates(decoded_text)
            for c in dec_hls:
                if c not in hls_candidates:
                    hls_candidates.append(c)
            for c in dec_video:
                if c not in video_candidates:
                    video_candidates.append(c)

        # When a recognised live-cam embed (VideoLinq, ipcamlive) is the primary player,
        # suppress generic-scrape false positives.  News station pages (e.g. Nexstar/WPRI)
        # embed alongside the cam:
        #   • Anvato VOD news clips in article carousels → lura.live m3u8 URLs that pass
        #     #EXTM3U validation but are entirely unrelated to the live cam
        #   • CMS banner images (WordPress /wp-content/uploads/*.jpg) that look like
        #     JPEG snapshot feeds to the generic regex
        # Both cam providers always serve HLS, so neither category is a valid fallback.
        if _known_live_embed_found:
            hls_candidates = [c for c in hls_candidates
                              if 'lura.live' not in urlsplit(c).netloc.lower()]
            video_candidates = []

        # Custom provider APIs run before iframe recursion so they can use
        # page-local bootstrap config without brute-forcing every nested document.
        self._set_stage('checking embedded APIs', urlsplit(url).netloc or None)
        if self._detect_budget_exhausted():
            return self._merge_with_iframe_candidates(
                session,
                url,
                depth,
                text,
                hls_candidates,
                video_candidates,
            )
        custom_candidates = self._extract_custom_api_candidates(session, url, text)
        for c in custom_candidates:
            if '.m3u8' in c.lower():
                if c not in hls_candidates:
                    hls_candidates.append(c)
            elif c not in video_candidates:
                video_candidates.append(c)

        if any(self._is_playable_provider_candidate(c) for c in custom_candidates):
            return hls_candidates + video_candidates

        if not hls_candidates and not video_candidates and not self._detect_budget_exhausted():
            self._set_stage('trying browser fallback', urlsplit(url).netloc or None)
            for c in self._extract_playwright_fallback_candidates(url, text):
                if '.m3u8' in c.lower():
                    if c not in hls_candidates:
                        hls_candidates.append(c)
                elif c not in video_candidates:
                    video_candidates.append(c)

        return self._merge_with_iframe_candidates(
            session,
            url,
            depth,
            text,
            hls_candidates,
            video_candidates,
        )

    @staticmethod
    def _extract_generic_candidates(text: str) -> tuple[list[str], list[str]]:
        hls_candidates: list[str] = []
        video_candidates: list[str] = []

        # HLS — highest priority
        for m in _M3U8_RE.finditer(text):
            c = m.group(0).rstrip('"\'\\')
            if c not in hls_candidates:
                hls_candidates.append(c)

        for m in _PROP_RE.finditer(text):
            c = m.group(1).rstrip('"\'\\')
            if '.m3u8' in c.lower():
                if c not in hls_candidates:
                    hls_candidates.append(c)
            else:
                if c not in video_candidates:
                    video_candidates.append(c)

        # Direct video (mp4, webm) — lower priority
        for m in _VIDEO_URL_RE.finditer(text):
            c = m.group(0).rstrip('"\'\\')
            if c not in hls_candidates and c not in video_candidates:
                video_candidates.append(c)

        return hls_candidates, video_candidates

    def _extract_custom_api_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []

        for extractor in (
            self._extract_lightcast_provider_candidates,
            self._extract_bigo_provider_candidates,
            self._extract_gray_quickplay_provider_candidates,
            self._extract_abcnews_provider_candidates,
            self._extract_cbs_provider_candidates,
            self._extract_streamsports99_provider_candidates,
            self._extract_newson_provider_candidates,
            self._extract_thetvapp_provider_candidates,
            self._extract_videasy_provider_candidates,
            self._extract_ozolio_provider_candidates,
            self._extract_antmedia_provider_candidates,
            self._extract_balticlivecam_provider_candidates,
            self._extract_skyline_provider_candidates,
            self._extract_shouttv_provider_candidates,
            self._extract_heartland_plus_provider_candidates,
            self._extract_explore_provider_candidates,
            self._extract_nbcnews_provider_candidates,
            self._extract_tvpass_provider_candidates,
            self._extract_earthcam_provider_candidates,
            self._extract_twitter_player_candidates,
            self._extract_pooembed_provider_candidates,
            lambda _session, _url, page_text: self._extract_meta_video_candidates(page_text, url),
            self._extract_brownrice_provider_candidates,
            self._extract_oxblue_provider_candidates,
            self._extract_steam_provider_candidates,
            self._extract_player_config_candidates,
            self._extract_json_config_candidates,
        ):
            for c in extractor(session, url, text):
                if c not in candidates:
                    candidates.append(c)
                    self._candidate_resolvers.setdefault(c, 'custom api')

        return candidates

    def _extract_nexstar_anvato_live_candidates(
        self,
        session: requests.Session,
        url: str,
        page_text: str,
    ) -> list[str]:
        """Resolve Nexstar's live Anvato player through its public metadata API.

        The page may show an email sign-in overlay, but its live player gets a
        signed HLS URL from Lura without a KTLA login cookie.  Read the player
        ID and public API key from the current page so rotating URLs are never
        stored as the source of truth.
        """
        if 'data-nexstar-video=' not in page_text or 'nexstarVideoPluginSettings' not in page_text:
            return []

        settings_match = re.search(r'var\s+nexstarVideoPluginSettings\s*=\s*', page_text)
        if not settings_match:
            return []
        try:
            settings, _ = json.JSONDecoder().raw_decode(page_text[settings_match.end():])
            provider = settings['providerSettings']['anvato']
        except (ValueError, KeyError, TypeError):
            return []

        api_base = provider.get('videoApiBaseUrl') or ''
        api_parts = urlsplit(api_base)
        if api_parts.scheme != 'https' or api_parts.hostname != 'tkx.mp.lura.live' or api_parts.path.rstrip('/') != '/rest/v2/mcp/video':
            return []

        def key_for(video_id):
            override = (provider.get('overrides') or {}).get(video_id) or {}
            return override.get('anvack') or provider.get('anvack')

        return self._resolve_nexstar_live_players(session, url, page_text, api_base, key_for)

    def _extract_nexstar_wordpress_candidates(
        self,
        session: requests.Session,
        url: str,
    ) -> list[str]:
        """Find a Nexstar live player when the station's page itself is blocked.

        Nexstar station sites answer scripts with a bot-check page (403), but
        their WordPress API still returns the page body, player markup
        included. The live page's slug is the last part of its path
        (kxan.com/live-stream/, ktla.com/on-air/live-streaming/).
        """
        parts = urlsplit(url)
        segments = [s for s in parts.path.split('/') if s]
        if parts.scheme != 'https' or not parts.hostname or not segments:
            return []
        slug = segments[-1]
        if not re.fullmatch(r'[a-z0-9-]+', slug):
            return []
        try:
            response = session.get(
                f'https://{parts.hostname}/wp-json/wp/v2/pages',
                params={'slug': slug, '_fields': 'link,content'},
                timeout=self.TIMEOUT,
            )
            if not response.ok:
                return []
            pages = response.json()
        except (ValueError, requests.RequestException) as exc:
            logger.debug('[detector] Nexstar WordPress lookup failed: %s', exc)
            return []
        if not isinstance(pages, list):
            return []
        pages = [p for p in pages if isinstance(p, dict)]
        if not pages:
            return []
        # Pages under different parents can share a slug (KRQE has
        # /live-stream/ and /contact/live-stream/): take the one at this path.
        wanted = parts.path.rstrip('/')
        page = next((p for p in pages
                     if urlsplit(str(p.get('link') or '')).path.rstrip('/') == wanted), pages[0])
        content = page.get('content')
        rendered = content.get('rendered') if isinstance(content, dict) else None
        if not isinstance(rendered, str) or 'data-nexstar-video=' not in rendered:
            return []
        from .free_networks._common import ANVATO_ACCESS_KEY
        return self._resolve_nexstar_live_players(
            session, url, rendered, 'https://tkx.mp.lura.live/rest/v2/mcp/video',
            lambda _video_id: ANVATO_ACCESS_KEY,
        )

    def _resolve_nexstar_live_players(
        self,
        session: requests.Session,
        url: str,
        page_text: str,
        api_base: str,
        key_for,
    ) -> list[str]:
        """Return Lura HLS URLs for the live Anvato players in page_text."""
        candidates: list[str] = []
        for match in re.finditer(r'data-nexstar-video="([^"]+)"', page_text):
            try:
                player = json.loads(html.unescape(match.group(1)))
            except (ValueError, TypeError):
                continue
            attributes = player.get('attributes') or {}
            if player.get('provider') != 'anvato' or attributes.get('type') != 'live':
                continue
            video_id = player.get('id') or attributes.get('id') or ''
            if not isinstance(video_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', video_id):
                continue
            api_key = key_for(video_id)
            if not isinstance(api_key, str) or not re.fullmatch(r'[A-Za-z0-9]+', api_key):
                continue
            try:
                response = session.get(
                    f'{api_base.rstrip("/")}/{video_id}',
                    params={'anvack': api_key},
                    headers={'Referer': url, 'Origin': self._origin_of(url)},
                    timeout=self.TIMEOUT,
                )
                if not response.ok:
                    continue
                body = response.text.strip()
                # Lura currently wraps JSON in anvatoVideoJSONLoaded(...).
                if body.startswith('anvatoVideoJSONLoaded('):
                    body = body[len('anvatoVideoJSONLoaded('):].rstrip(';').rstrip(')')
                metadata = json.loads(body)
                if not isinstance(metadata, dict):
                    continue
            except (ValueError, TypeError, requests.RequestException) as exc:
                logger.debug('[detector] Nexstar Anvato metadata failed: %s', exc)
                continue
            for published in metadata.get('published_urls') or []:
                if not isinstance(published, dict):
                    continue
                stream_url = published.get('embed_url') or ''
                parts = urlsplit(stream_url)
                if parts.scheme != 'https' or not (parts.hostname or '').endswith('.mp.lura.live'):
                    continue
                if not parts.path.endswith('.m3u8') or stream_url in candidates:
                    continue
                candidates.append(stream_url)
                self._trusted_hls.add(stream_url)
        return candidates

    @staticmethod
    def _is_playable_provider_candidate(candidate: str) -> bool:
        if _YOUTUBE_RE.match(candidate) or _TWITCH_RE.match(candidate):
            return True
        stream_type = StreamDetector.infer_stream_type(candidate)
        return stream_type in {'hls', 'dash', 'mpegts', 'mp4', 'webm', 'mov', 'mkv', 'direct'}

    def _extract_lightcast_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        player_urls = self._lightcast_player_urls(url, text)
        if not player_urls:
            return []

        candidates: list[str] = []
        headers = {'User-Agent': _BROWSER_UA}

        for player_url in player_urls:
            try:
                player_resp = session.get(
                    player_url,
                    timeout=self.TIMEOUT,
                    headers={**headers, 'Referer': url},
                )
                if not player_resp.ok:
                    continue

                config_match = _LIGHTCAST_CONFIG_URL_RE.search(player_resp.text)
                if not config_match:
                    continue
                config_url = urljoin(player_url, html.unescape(config_match.group(1)))
                config_resp = session.get(
                    config_url,
                    timeout=self.TIMEOUT,
                    headers={**headers, 'Referer': player_url},
                )
                if not config_resp.ok:
                    continue

                for candidate in self._lightcast_candidates_from_config(
                    session,
                    config_url,
                    player_url,
                    config_resp.text,
                ):
                    if candidate not in candidates:
                        candidates.append(candidate)
                        self._candidate_resolvers.setdefault(candidate, 'lightcast')
                        self._candidate_page_urls.setdefault(candidate, player_url)
            except Exception as exc:
                logger.debug('[detector] lightcast lookup failed %s: %s', player_url[:80], exc)

        return candidates

    def _lightcast_player_urls(self, url: str, text: str) -> list[str]:
        urls: list[str] = []
        parsed = urlsplit(url)
        netloc = parsed.netloc.lower()

        if netloc in _LIGHTCAST_PLAYER_HOSTS and parsed.path.rstrip('/').endswith('/player.php'):
            urls.append(url)

        target_ids: set[str] = set()
        page_match = _LIGHTCAST_PLAYER_PAGE_RE.search(parsed.path)
        if page_match:
            target_ids.update(part for part in page_match.groups() if part)

        if target_ids and netloc not in _LIGHTCAST_PLAYER_HOSTS:
            for target_id in sorted(target_ids):
                urls.append(
                    'https://www.lightcast.com/embed/player.php?'
                    f'id={target_id}&type=live&multiBitrate=1&from_site=WebApp&site=webapp'
                )

        decoded_text = html.unescape(text).replace('\\/', '/')
        for match in _LIGHTCAST_PLAYER_URL_RE.finditer(decoded_text):
            player_url = match.group(0).rstrip('"\'\\')
            try:
                player_id = (parse_qs(urlsplit(player_url).query).get('id') or [''])[0]
            except Exception:
                player_id = ''
            if target_ids and player_id not in target_ids:
                continue
            if player_url not in urls:
                urls.append(player_url)

        return urls[:6]

    def _lightcast_candidates_from_config(
        self,
        session: requests.Session,
        config_url: str,
        player_url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []
        decoded_text = html.unescape(text).replace('\\/', '/')

        for match in _M3U8_RE.finditer(decoded_text):
            candidate = match.group(0).rstrip('"\'\\')
            if candidate not in candidates:
                candidates.append(candidate)

        for match in _LIGHTCAST_FILE_RE.finditer(decoded_text):
            file_url = html.unescape(match.group(1)).replace('\\/', '/').rstrip('"\'\\')
            if not file_url:
                continue
            if '.m3u8' in urlsplit(file_url).path.lower():
                candidate = urljoin(config_url, file_url)
                if candidate not in candidates:
                    candidates.append(candidate)
                continue
            if 'playlist_m3u8' not in file_url.lower():
                continue

            wrapper_url = urljoin(config_url, file_url)
            try:
                wrapper_resp = session.get(
                    wrapper_url,
                    timeout=self.TIMEOUT,
                    headers={'User-Agent': _BROWSER_UA, 'Referer': player_url},
                )
                if not wrapper_resp.ok or '#EXTM3U' not in wrapper_resp.text:
                    continue
                wrapper_text = html.unescape(wrapper_resp.text).replace('\\/', '/')
                for m3u8_match in _M3U8_RE.finditer(wrapper_text):
                    candidate = m3u8_match.group(0).rstrip('"\'\\')
                    if candidate not in candidates:
                        candidates.append(candidate)
            except Exception as exc:
                logger.debug('[detector] lightcast playlist fetch failed %s: %s', wrapper_url[:80], exc)

        return candidates

    def _extract_bigo_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        m = _BIGO_PAGE_RE.match(url)
        if not m:
            return []
        site_id = m.group(1)
        try:
            r = session.post(
                'https://ta.bigo.tv/official_website/studio/getInternalStudioInfo',
                data={'siteId': site_id},
                timeout=self.TIMEOUT,
                headers={'Referer': 'https://www.bigo.tv/', 'Origin': 'https://www.bigo.tv'},
            )
            if not r.ok:
                return []
            data = r.json().get('data') or {}
            if not data.get('alive'):
                logger.debug('[detector] bigo siteId=%s is offline', site_id)
                return []
            hls = (data.get('hls_src') or '').strip()
            if not hls:
                return []
            self._candidate_resolvers.setdefault(hls, 'bigo')
            self._candidate_page_urls.setdefault(hls, url)
            return [hls]
        except Exception as exc:
            logger.debug('[detector] bigo api failed for %s: %s', site_id, exc)
            return []

    def _extract_nimo_provider_candidates(self, url: str) -> list[str]:
        """
        Nimo.tv (Huya's international platform).

        Flow:
        1. Fetch the channel page SSR JSON to get anchorId, roomId, liveStreamStatus.
        2. POST to api.nimo.tv batchLiveRoomInfo (AES-128-CBC encrypted body) with
           the roomId.  The response liveRoomViewList[0].liveScreenshot URL embeds
           the stream name: su{anchorId}r{32-char-hex}.
        3. Compute a fresh wsSecret using the static nimo_web signing key discovered
           in hysdkd.js:
             fm_decoded = base64("DWq8BcJ3h6DJt6TY_$0_$1_$2_$3")
             seqid = uid + Date.now()    [uid = random uint32 for anonymous viewer]
             wsSecret = MD5(fm_decoded.replace($0→uid, $1→stream_name, $2→seqid, $3→wsTime))
        4. Return HLS URL: https://al.hls.nimo.tv/live/{stream_name}.m3u8?{anti_code}
        """
        if not _NIMO_PAGE_RE.match(url):
            return []

        # --- Step 1: page SSR JSON → anchorId, roomId, live status ---
        try:
            r = requests.get(url, headers={'User-Agent': _BROWSER_UA}, timeout=self.TIMEOUT)
            if not r.ok:
                return []
            html_text = r.text
            anchor_m = _NIMO_ANCHOR_ID_RE.search(html_text)
            room_m = _NIMO_ROOM_ID_RE.search(html_text)
            if not anchor_m or not room_m:
                logger.debug('[detector] nimo: anchorId/roomId not found for %s', url[:60])
                return []
            room_id = room_m.group(1)
            status_m = re.search(r'"liveStreamStatus"\s*:\s*(\d+)', html_text)
            if status_m and status_m.group(1) != '1':
                logger.debug('[detector] nimo: stream offline (status=%s) for %s',
                             status_m.group(1), url[:60])
                return []
        except Exception as exc:
            logger.debug('[detector] nimo: page fetch failed for %s: %s', url[:60], exc)
            return []

        # --- Step 2: batchLiveRoomInfo → stream name from liveScreenshot ---
        try:
            body_enc = _nimo_aes_encrypt(
                '{"requestSource":"WEB","udbDeviceType":"WEB","deviceType":7,'
                '"version":"1.0.5","userId":0}'
            )
            if body_enc is None:
                logger.debug('[detector] nimo: AES unavailable')
                return []
            api_url = (f'https://api.nimo.tv/oversea/nimo/api/v2/liveRoom'
                       f'/batchLiveRoomInfo/US/{room_id}/1033')
            r2 = requests.post(
                api_url,
                data={'keyType': '2', 'body': body_enc},
                headers={'User-Agent': _BROWSER_UA,
                         'Origin': 'https://www.nimo.tv',
                         'Referer': 'https://www.nimo.tv/'},
                timeout=self.TIMEOUT,
            )
            if not r2.ok:
                logger.debug('[detector] nimo: batchLiveRoomInfo HTTP %s', r2.status_code)
                return []
            views = (r2.json().get('data') or {}).get('result', {}).get('liveRoomViewList', [])
            if not views:
                logger.debug('[detector] nimo: no live room data for roomId=%s', room_id)
                return []
            screenshot = views[0].get('liveScreenshot', '')
            stream_m = _NIMO_WS_STREAM_NAME_RE.search(screenshot.encode())
            if not stream_m:
                logger.debug('[detector] nimo: stream name not in liveScreenshot for %s', url[:60])
                return []
            stream_name = stream_m.group(0).decode()
        except Exception as exc:
            logger.debug('[detector] nimo: batchLiveRoomInfo error for %s: %s', url[:60], exc)
            return []

        # --- Step 3: compute fresh anti-code ---
        try:
            import random as _random
            uid = _random.randint(0, 0xffffffff)
            ts_ms = int(time.time() * 1000)
            seqid = uid + ts_ms
            ws_time = format(int(time.time()), 'x')
            fm_input = (_NIMO_FM_DECODED
                        .replace('$0', str(uid))
                        .replace('$1', stream_name)
                        .replace('$2', str(seqid))
                        .replace('$3', ws_time))
            ws_secret = hashlib.md5(fm_input.encode()).hexdigest()
            anti_code = (f'wsSecret={ws_secret}&wsTime={ws_time}&seqid={seqid}'
                         f'&ctype=nimo_web&appid=81&u={uid}&t=110&sv=2601201125'
                         f'&fm={_NIMO_FM_ENCODED}')
        except Exception as exc:
            logger.debug('[detector] nimo: anti-code computation failed: %s', exc)
            return []

        hls_url = f'https://al.hls.nimo.tv/live/{stream_name}.m3u8?{anti_code}'
        logger.info('[detector] nimo: stream %s → %s', stream_name, hls_url[:100])
        self._candidate_resolvers.setdefault(hls_url, 'nimo')
        self._candidate_page_urls.setdefault(hls_url, url)
        return [hls_url]

    def _extract_heartland_plus_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        """
        Heartland+ / Luken TV live channels use Revlet's anonymous session API.

        Player pages are static Next.js shells; the HLS URL is returned by
        /service/api/v1/page/stream after bootstrapping a session ID.
        """
        match = _HEARTLAND_PLUS_RE.match(url)
        if not match:
            return []

        slug = (match.group(1) or '').strip('/')
        stream_path = f'live/play/{slug}' if slug else None
        try:
            api = requests.Session()
            api.headers.update({
                'User-Agent': _BROWSER_UA,
                'Referer': 'https://watchheartlandplus.com/',
            })
            box_id = str(uuid.uuid4())
            token_resp = api.get(
                'https://lukentv-api.revlet.net/service/api/v1/get/token',
                params={
                    'tenant_code': 'lukentv',
                    'box_id': box_id,
                    'product': 'lukentv',
                    'device_id': '5',
                    'display_lang_code': 'ENG',
                    'device_sub_type': 'Chrome,145.0.0.0,Windows',
                    'timezone': 'America/New_York',
                },
                timeout=self.TIMEOUT,
            )
            if not token_resp.ok:
                return []
            token_data = token_resp.json()
            response = token_data.get('response') or {}
            session_id = response.get('sessionId') or token_data.get('sessionId')
            if not session_id:
                return []
            api.headers.update({
                'box-id': box_id,
                'session-id': session_id,
                'tenant-code': 'lukentv',
            })

            if not stream_path:
                stream_path = self._heartland_first_stream_path(api)
            if not stream_path:
                return []

            stream_resp = api.get(
                'https://lukentv-api.revlet.net/service/api/v1/page/stream',
                params={'path': stream_path},
                timeout=self.TIMEOUT,
            )
            if not stream_resp.ok:
                return []
            data = stream_resp.json()
            if not data.get('status'):
                return []

            streams = (data.get('response') or {}).get('streams') or []
            candidates: list[str] = []
            ordered_streams = sorted(
                streams,
                key=lambda item: 0 if 'hdnts=' in str(item.get('url') or '') else 1,
            )
            for item in ordered_streams:
                hls = str(item.get('url') or '').strip()
                if not hls or '.m3u8' not in hls.lower():
                    continue
                if hls not in candidates:
                    candidates.append(hls)
                    self._candidate_resolvers.setdefault(hls, 'heartland+')
                    self._candidate_page_urls.setdefault(hls, url)
            return candidates
        except Exception as exc:
            logger.debug('[detector] heartland+ api failed for %s: %s', url[:80], exc)
            return []

    def _heartland_first_stream_path(self, api: requests.Session) -> str | None:
        try:
            content_resp = api.get(
                'https://lukentv-api.revlet.net/service/api/v1/page/content',
                params={'path': 'live-tv', 'count': 24},
                timeout=self.TIMEOUT,
            )
            if not content_resp.ok:
                return None
            data = content_resp.json()
        except Exception:
            return None

        def walk(node):
            if isinstance(node, dict):
                if node.get('key') == 'targetPath':
                    value = node.get('value')
                    if isinstance(value, str) and value.startswith('live/play/'):
                        return value
                target = node.get('target')
                if isinstance(target, dict):
                    path = target.get('path')
                    if isinstance(path, str) and path.startswith('live/play/'):
                        return path
                for value in node.values():
                    found = walk(value)
                    if found:
                        return found
            elif isinstance(node, list):
                for item in node:
                    found = walk(item)
                    if found:
                        return found
            return None

        return walk(data)

    def _extract_gray_quickplay_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        parsed = urlsplit(url)
        host = parsed.netloc.lower()
        if 'gray' not in host and not (
            _GRAY_QUICKPLAY_PLAYER_RE.search(text)
            or _GRAY_QUICKPLAY_FEATURE_RE.search(text)
        ):
            return []

        if not parsed.scheme or not parsed.netloc:
            return []

        site_parts = [part for part in host.split('.') if part and part != 'www']
        site = site_parts[0] if site_parts else ''
        if not site:
            return []

        live_match = _GRAY_QUICKPLAY_LIVE_CARD_RE.search(text)
        if not live_match:
            return []

        content_id = (live_match.group(1) or '').strip()
        if not content_id:
            return []

        try:
            api = requests.Session()
            api.headers.update({'User-Agent': _BROWSER_UA})
            access_resp = api.get(
                urljoin(f'{parsed.scheme}://{parsed.netloc}', '/pf/api/v3/content/fetch/quickplay-platform-auth-iam'),
                params={'query': '{}'},
                timeout=self.TIMEOUT,
            )
            if not access_resp.ok:
                return []
            access_data = access_resp.json() or {}
            access_token = (access_data.get('access_token') or '').strip()
            if not access_token:
                return []

            device_id = str(secrets.token_hex(16))
            auth_resp = api.post(
                'https://auth-gw.api.gray.quickplay.com/platform/access/token',
                headers={
                    'Authorization': f'Bearer {access_token}',
                    'Content-Type': 'application/json',
                    'Referer': f'{parsed.scheme}://{parsed.netloc}/',
                    'X-Client-Id': 'gray-gm-web',
                    'User-Agent': _BROWSER_UA,
                },
                json={'deviceId': device_id},
                timeout=self.TIMEOUT,
            )
            if not auth_resp.ok:
                return []
            auth_data = auth_resp.json() or {}
            auth_token = ((auth_data.get('data') or {}).get('token') or '').strip()
            if not auth_token:
                return []

            reg_resp = api.post(
                'https://device-register-service.api.gray.quickplay.com/device/app/register',
                headers={
                    'Authorization': f'Bearer {access_token}',
                    'Content-Type': 'application/json',
                    'Referer': f'{parsed.scheme}://{parsed.netloc}/',
                    'X-Authorization': auth_token,
                    'X-Client-Id': 'gray-gm-web',
                    'User-Agent': _BROWSER_UA,
                },
                json={'uniqueId': device_id},
                timeout=self.TIMEOUT,
            )
            if not reg_resp.ok:
                return []
            reg_data = reg_resp.json() or {}
            reg_payload = reg_data.get('data') or {}
            secret_b64 = (reg_payload.get('secret') or '').strip()
            if not secret_b64:
                return []

            try:
                device_secret = base64.b64decode(secret_b64)
            except Exception:
                device_secret = secret_b64.encode('utf-8')
            now = int(time.time())
            device_jwt = self._gray_quickplay_jwt(
                {
                    'deviceId': device_id,
                    'aud': 'playback-auth-service',
                    'iat': now,
                    'exp': now + 86400 * 100,
                },
                device_secret,
            )

            play_resp = api.post(
                'https://playback-auth-service.api.gray.quickplay.com/media/content/authorize',
                headers={
                    'Authorization': f'Bearer {access_token}',
                    'Content-Type': 'application/json',
                    'Referer': f'{parsed.scheme}://{parsed.netloc}/',
                    'X-Authorization': auth_token,
                    'X-Client-Id': 'gray-gm-web',
                    'X-Device-Id': device_jwt,
                    'X-Property-Id': f'gm|{site}|{site}',
                    'User-Agent': _BROWSER_UA,
                },
                json={
                    'deviceName': 'web',
                    'deviceId': device_id,
                    'contentId': content_id,
                    'contentTypeId': 'live',
                    'catalogType': 'channel',
                    'mediaFormat': 'hls',
                    'drm': 'none',
                    'delivery': 'streaming',
                    'disableSsai': 'false',
                    'urlParameters': {
                        'ads.npa': '1',
                        'ads.url': url,
                        'ads.vpos': 'midroll',
                    },
                    'playbackMode': 'live',
                    'quality': 'medium',
                    'supportedResolution': 'FHD',
                },
                timeout=self.TIMEOUT,
            )
            if not play_resp.ok:
                return []

            play_data = play_resp.json() or {}
            content_url = ((play_data.get('data') or {}).get('contentUrl') or '').strip()
            if content_url:
                self._candidate_resolvers.setdefault(content_url, 'gray quickplay')
                return [content_url]
        except Exception as exc:
            logger.debug('[detector] gray quickplay lookup failed %s: %s', url[:80], exc)
            return []

        return []

    def _extract_thetvapp_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        match = _THETVAPP_RE.match(url)
        if not match:
            return []

        stream_name = self._thetvapp_stream_name(text)
        if not stream_name:
            return []

        # Fast path: the session already fetched the page (server-set cookies in jar).
        # The /token/ endpoint often works without JS-set auth cookies.
        stream_url = self._thetvapp_fetch_token(session, url, stream_name)
        if stream_url:
            self._candidate_resolvers.setdefault(stream_url, 'thetvapp')
            return [stream_url]

        # Slow path: JS on the page sets auth cookies before /token/ will respond.
        # Use Playwright and wait for network activity to settle instead of a fixed sleep.
        try:
            from playwright.sync_api import sync_playwright
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for thetvapp fallback: %s', exc)
            return []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                page.goto(url, wait_until='networkidle', timeout=30000)
                result = page.evaluate(
                    """async (name) => {
                      const resp = await fetch('/token/' + name, { credentials: 'same-origin' });
                      const text = await resp.text();
                      return { ok: resp.ok, status: resp.status, text };
                    }""",
                    stream_name,
                )
                browser.close()

            if not result or not result.get('ok'):
                return []

            try:
                data = json.loads(result.get('text') or '{}')
            except Exception:
                return []

            stream_url = (data.get('url') or '').strip()
            if stream_url:
                self._candidate_resolvers.setdefault(stream_url, 'thetvapp')
                return [stream_url]
        except Exception as exc:
            logger.debug('[detector] thetvapp lookup failed %s: %s', url[:80], exc)
            return []

        return []

    @staticmethod
    def _thetvapp_fetch_token(session: requests.Session, url: str, stream_name: str) -> str | None:
        """Call the /token/ endpoint directly using the existing requests session."""
        try:
            parsed = urlsplit(url)
            token_url = f'{parsed.scheme}://{parsed.netloc}/token/{stream_name}'
            resp = session.get(token_url, timeout=10)
            if not resp.ok:
                return None
            data = resp.json()
            return (data.get('url') or '').strip() or None
        except Exception:
            return None

    def _extract_cbs_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        if not _CBS_LIVE_STREAM_RE.match(url):
            return []

        candidates: list[str] = []
        body = html.unescape(text).replace('\\/', '/')
        for m in _CBS_STREAMING_URL_RE.finditer(body):
            candidate = html.unescape((m.group(1) or '').strip()).replace('\\/', '/')
            if candidate.startswith('http') and candidate not in candidates:
                candidates.append(candidate)
        return candidates

    def _extract_streamsports99_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        match = _STREAMSPORTS99_LIVE_RE.match(url)
        if not match:
            return []

        name = unquote((match.group(2) or '').strip())
        code = unquote((match.group(3) or '').strip())
        if not name or not code:
            return []

        player_url = (
            'https://cdnlivetv.tv/api/v1/channels/player/'
            f'?name={quote(name, safe="")}'
            f'&code={quote(code, safe="")}'
            '&user=cdnlivetv&plan=free'
        )

        stream_url = self._resolve_cdnlivetv_player_stream(player_url, url)
        if not stream_url:
            return []

        resolvers = getattr(self, '_candidate_resolvers', None)
        page_urls = getattr(self, '_candidate_page_urls', None)
        if resolvers is not None:
            resolvers.setdefault(stream_url, 'streamsports99')
        if page_urls is not None:
            page_urls.setdefault(stream_url, player_url)
        return [stream_url]

    def _resolve_cdnlivetv_player_stream(self, player_url: str, referer_url: str) -> str | None:
        """
        cdnlivetv's player page obfuscates the HLS URL behind a browser-only
        OPlayer bootstrap. Use Playwright to intercept the player config and
        return the actual manifest URL.
        """
        try:
            sync_playwright = _sync_playwright()
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for cdnlivetv fallback: %s', exc)
            return None

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                context = browser.new_context(
                    extra_http_headers={
                        'Referer': referer_url,
                        'Origin': 'https://cdnlivetv.tv',
                        'User-Agent': _BROWSER_UA,
                    },
                )
                page = context.new_page()
                page.add_init_script(
                    """
                    let __oplayer;
                    Object.defineProperty(window, 'OPlayer', {
                      configurable: true,
                      get() { return __oplayer; },
                      set(v) {
                        __oplayer = v;
                        try {
                          if (v && typeof v.make === 'function') {
                            const orig = v.make.bind(v);
                            v.make = function(sel, cfg) {
                              try {
                                window.__stream_src = cfg && cfg.source && cfg.source.src ? String(cfg.source.src) : null;
                              } catch (e) {}
                              return orig(sel, cfg);
                            };
                          }
                        } catch (e) {}
                      },
                    });
                    """
                )
                page.goto(player_url, wait_until='load', timeout=30000)
                try:
                    page.wait_for_function("window.__stream_src", timeout=10000)
                except Exception:
                    pass
                stream_url = page.evaluate("window.__stream_src || null")
                browser.close()
            if stream_url:
                return html.unescape(str(stream_url).strip()) or None
        except Exception as exc:
            logger.debug('[detector] cdnlivetv player lookup failed %s: %s', player_url[:80], exc)
            return None

        return None

    @staticmethod
    def _gray_quickplay_jwt(payload: dict, secret: bytes) -> str:
        header = {'alg': 'HS256', 'typ': 'JWT'}
        header_b64 = base64.urlsafe_b64encode(
            json.dumps(header, separators=(',', ':'), sort_keys=True).encode('utf-8')
        ).rstrip(b'=')
        payload_b64 = base64.urlsafe_b64encode(
            json.dumps(payload, separators=(',', ':'), sort_keys=True).encode('utf-8')
        ).rstrip(b'=')
        signing_input = b'.'.join((header_b64, payload_b64))
        signature = hmac.new(secret, signing_input, hashlib.sha256).digest()
        signature_b64 = base64.urlsafe_b64encode(signature).rstrip(b'=')
        return b'.'.join((header_b64, payload_b64, signature_b64)).decode('ascii')

    @staticmethod
    def _thetvapp_stream_name(text: str) -> str | None:
        match = _THETVAPP_STREAM_NAME_RE.search(text)
        if not match:
            return None
        value = html.unescape((match.group(1) or '').strip())
        return value or None

    @staticmethod
    def _videasy_player_url(url: str, text: str) -> str | None:
        parsed = urlsplit(url)
        if _VIDEASY_PLAYER_RE.match(url):
            return url
        if parsed.netloc.lower() == 'anixtv.us.cc':
            params = parse_qs(parsed.query)
            tmdb_id = (params.get('id', [''])[0] or '').strip()
            if not tmdb_id:
                return None
            media_type = (params.get('type', ['movie'])[0] or 'movie').strip().lower()
            color = (params.get('color', ['00A8E1'])[0] or '00A8E1').strip()
            if media_type == 'tv':
                season = (params.get('season', ['1'])[0] or '1').strip()
                episode = (params.get('episode', ['1'])[0] or '1').strip()
                return (
                    f'https://player.videasy.net/tv/{tmdb_id}/{season}/{episode}'
                    f'?color={color}&nextEpisode=true&autoplayNextEpisode=true'
                )
            return (
                f'https://player.videasy.net/movie/{tmdb_id}'
                f'?color={color}&nextEpisode=true&autoplayNextEpisode=true'
            )

        if 'player.videasy.net' in text:
            for match in _VIDEASY_IFRAME_RE.finditer(text):
                candidate = html.unescape(match.group(0)).strip()
                if candidate:
                    return candidate
        return None

    @staticmethod
    def _videasy_title(text: str) -> str | None:
        match = _VIDEASY_TITLE_RE.search(text)
        if not match:
            return None
        value = html.unescape((match.group(1) or match.group(2) or '').strip())
        return value or None

    @staticmethod
    def _videasy_year(text: str) -> int | None:
        match = _VIDEASY_YEAR_RE.search(text)
        if not match:
            return None
        try:
            return int(match.group(1))
        except Exception:
            return None

    @staticmethod
    def _videasy_imdb_id(text: str) -> str | None:
        match = _VIDEASY_IMDB_RE.search(text)
        if not match:
            return None
        value = (match.group(0) or '').strip()
        return value or None

    @staticmethod
    def _videasy_media_context(url: str) -> tuple[str | None, str | None, int, int]:
        parsed = urlsplit(url)
        params = parse_qs(parsed.query)
        media_type = (params.get('type', ['movie'])[0] or 'movie').strip().lower()
        if media_type not in ('movie', 'tv'):
            media_type = 'movie'

        tmdb_id = (params.get('id', [''])[0] or '').strip()
        if not tmdb_id:
            player_match = re.search(r'''/([0-9]+)(?:[?#]|$)''', parsed.path)
            if player_match:
                tmdb_id = player_match.group(1)

        season_id = 1
        episode_id = 1
        if media_type == 'tv':
            try:
                season_id = int((params.get('season', ['1'])[0] or '1').strip())
            except Exception:
                season_id = 1
            try:
                episode_id = int((params.get('episode', ['1'])[0] or '1').strip())
            except Exception:
                episode_id = 1

        return tmdb_id or None, media_type, season_id, episode_id

    def _extract_videasy_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        player_url = self._videasy_player_url(url, text)
        tmdb_id, media_type, season_id, episode_id = self._videasy_media_context(url)
        if not tmdb_id or not media_type:
            return []

        try:
            sync_playwright = _sync_playwright()
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for videasy fallback: %s', exc)
            return []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                if not player_url:
                    page.goto(url, wait_until='domcontentloaded', timeout=30000)
                    page.wait_for_timeout(1500)
                    page_html = page.content()
                    player_url = self._videasy_player_url(page.url, page_html) or self._videasy_player_url(url, page_html)
                    if not player_url:
                        browser.close()
                        return []

                page.goto(player_url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(1500)
                body_text = page.evaluate("() => document.body ? document.body.innerText || '' : ''")
                lines = [line.strip() for line in body_text.splitlines() if line.strip()]
                title = lines[0] if lines else None
                year = next((int(line) for line in lines if re.fullmatch(r'(?:19|20)\d{2}', line)), None)
                imdb_id = self._videasy_imdb_id(page.content()) or self._videasy_imdb_id(text)
                if not title or not year:
                    browser.close()
                    return []
                result = page.evaluate(
                    """async (payload) => {
                      let req;
                      window.webpackChunk_N_E = window.webpackChunk_N_E || [];
                      window.webpackChunk_N_E.push([[Math.random()], {}, function(r){ req = r; }]);
                      if (!req) return null;
                      const mod = req(1520) || {};
                      const providers = mod.i || [];
                      for (const provider of providers) {
                        try {
                          const ret = await provider.get(payload);
                          const sources = Array.isArray(ret && ret.sources) ? ret.sources : [];
                          if (sources.length) {
                            return {
                              provider: provider.name || null,
                              sources,
                              subtitles: Array.isArray(ret && ret.subtitles) ? ret.subtitles : [],
                            };
                          }
                        } catch (e) {}
                      }
                      return null;
                    }""",
                    {
                        'title': title,
                        'extraData': {
                            'tmdbId': tmdb_id,
                            'imdbId': imdb_id,
                            'mediaType': media_type,
                            'titleEnglish': title,
                            'titlePortuguese': title,
                            'titleSpanish': title,
                            'titleFrench': title,
                            'titleGerman': title,
                            'year': year,
                            'seasonId': season_id,
                            'episodeId': episode_id,
                            'b35ebba4': '',
                        },
                    },
                )
                browser.close()
        except Exception as exc:
            logger.debug('[detector] videasy lookup failed %s: %s', player_url[:80], exc)
            return []

        if not result:
            return []

        candidates: list[str] = []
        resolvers = getattr(self, '_candidate_resolvers', None)
        page_urls = getattr(self, '_candidate_page_urls', None)
        for source in result.get('sources') or []:
            if not isinstance(source, dict):
                continue
            candidate = (source.get('url') or source.get('src') or source.get('file') or '').strip()
            if not candidate or candidate in candidates:
                continue
            candidates.append(candidate)
            if resolvers is not None:
                resolvers.setdefault(candidate, 'videasy')
            if page_urls is not None:
                page_urls.setdefault(candidate, player_url)

        return candidates

    def _extract_newson_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        match = _NEWSON_STATION_RE.match(url)
        if not match:
            return []

        station_id = (match.group(2) or '').strip()
        if not station_id:
            return []

        try:
            api = requests.Session()
            api.headers.update({'User-Agent': _BROWSER_UA})
            detail_resp = api.get(
                f'https://newson-api.triple-it.nl/v5api/detail/station/{station_id}',
                params={'platformType': 'website'},
                timeout=self.TIMEOUT,
            )
            if not detail_resp.ok:
                return []

            detail = detail_resp.json() or {}
            item = detail.get('item') or {}
            playables = item.get('playables') or {}

            ordered_playables = [
                playables.get('live'),
                playables.get('alwayson'),
                playables.get('vod'),
            ]
            candidates: list[str] = []
            for playable in ordered_playables:
                if not isinstance(playable, dict):
                    continue
                playable_id = (playable.get('id') or '').strip()
                playable_type = (playable.get('videoType') or '').strip()
                if not playable_id or not playable_type:
                    continue

                item_resp = api.get(
                    f'https://newson-api.triple-it.nl/v5api/item/{playable_type}/{playable_id}',
                    params={'platformType': 'website'},
                    timeout=self.TIMEOUT,
                )
                if not item_resp.ok:
                    continue

                item_data = item_resp.json() or {}
                sources = item_data.get('sources') or []
                if not sources:
                    continue

                source = (sources[0].get('file') or '').strip()
                if source and source not in candidates:
                    candidates.append(source)

            return candidates
        except Exception as exc:
            logger.debug('[detector] newson lookup failed %s: %s', station_id, exc)
            return []

    def _extract_ozolio_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        oid = self._ozolio_camera_oid(url, text)
        if not oid:
            return []

        try:
            api = requests.Session()
            api.headers.update({'User-Agent': _BROWSER_UA})
            init = api.get(
                'https://relay.ozolio.com/ses.api',
                params={
                    'cmd': 'init',
                    'oid': oid,
                    'ver': '5',
                    'channel': '0',
                    'control': '0',
                    'document': url,
                },
                timeout=self.TIMEOUT,
            )
            if init.status_code != 200:
                return []
            init_data = init.json() or {}
            session_data = init_data.get('session') or {}
            session_id = (session_data.get('id') or '').strip()
            outputs = init_data.get('outputs') or []
            if not session_id or not outputs:
                return []

            output = next(
                (
                    item for item in outputs
                    if str(item.get('media') or '').upper() == 'LIVE'
                    and str(item.get('type') or '').lower() != 'preroll'
                ),
                outputs[0],
            )
            output_id = (output.get('id') or '').strip()
            formats = [f.strip().upper() for f in (output.get('formats') or '').split(';') if f.strip()]
            output_format = next(
                (fmt for fmt in ('M3U8', 'MJPEG', 'IMAGE', 'VAST') if fmt in formats),
                formats[0] if formats else 'M3U8',
            )
            if not output_id:
                return []

            open_resp = api.get(
                'https://relay.ozolio.com/ses.api',
                params={
                    'cmd': 'open',
                    'oid': session_id,
                    'output': output_id,
                    'format': output_format,
                    'profile': 'AUTO',
                },
                timeout=self.TIMEOUT,
            )
            if open_resp.status_code != 200:
                return []
            open_data = open_resp.json() or {}
            source = ((open_data.get('output') or {}).get('source') or '').strip()
            if source:
                return [source]
        except Exception as exc:
            logger.debug('[detector] ozolio lookup failed %s: %s', oid, exc)
            return []

        return []

    def _extract_antmedia_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        parsed = urlsplit(url)
        if 'antmedia.cloud' not in parsed.netloc.lower():
            return []

        params = parse_qs(parsed.query)
        stream_id = (params.get('id') or [''])[0].strip()
        play_order = (params.get('playOrder') or [''])[0].strip().lower()
        if not stream_id or 'hls' not in play_order:
            return []

        parts = [p for p in parsed.path.split('/') if p]
        if not parts:
            return []

        app = parts[0]
        manifest = f'{parsed.scheme}://{parsed.netloc}/{app}/streams/{stream_id}.m3u8'
        return [manifest]

    def _extract_balticlivecam_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        parsed = urlsplit(url)
        if not parsed.netloc.lower().endswith('balticlivecam.com'):
            return []

        match = _BALTIC_AUTH_TOKEN_RE.search(text)
        if not match:
            return []

        camera_id = (match.group(1) or '').strip()
        if not camera_id:
            return []

        try:
            ajax = requests.Session()
            ajax.headers.update({
                'User-Agent': _BROWSER_UA,
                'Referer': url,
                'X-Requested-With': 'XMLHttpRequest',
            })
            resp = ajax.post(
                urljoin(url, '/wp-admin/admin-ajax.php'),
                data={
                    'action': 'auth_token',
                    'id': camera_id,
                    'embed': '0',
                    'main_referer': url,
                },
                timeout=self.TIMEOUT,
            )
            if not resp.ok:
                return []

            body = html.unescape(resp.text)
            m = _M3U8_RE.search(body)
            if m:
                return [m.group(0).rstrip('"\'\\')]
        except Exception as exc:
            logger.debug('[detector] balticlivecam lookup failed %s: %s', camera_id, exc)
            return []

        return []

    def _extract_skyline_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        if 'skylinewebcams.com' not in urlsplit(url).netloc.lower():
            return []

        m = _SKYLINE_SOURCE_RE.search(text)
        if not m:
            return []

        source = html.unescape((m.group(1) or '').strip())
        if not source:
            return []

        source = source.replace('livee.', 'live.')
        if source.startswith('http'):
            return [source]

        return [f'https://hd-auth.skylinewebcams.com/{source.lstrip("/")}']

    @staticmethod
    def _ozolio_camera_oid(url: str, text: str) -> str | None:
        parsed = urlsplit(url)
        if parsed.netloc.lower().endswith('ozolio.com'):
            params = parse_qs(parsed.query)
            for key in ('oid', 'camera_doc', 'cameraDoc'):
                values = params.get(key) or []
                for value in values:
                    v = unquote((value or '').strip())
                    if v:
                        return v

        match = _OZOLIO_IFRAME_RE.search(text)
        if match:
            return html.unescape(match.group(1)).strip() or None

        match = _OZOLIO_CAMERA_DOC_RE.search(text)
        if match:
            return html.unescape(match.group(1)).strip() or None

        return None

    def _extract_abcnews_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        url_l = url.lower()
        if not (
            _ABCNEWS_LIVE_RE.match(url)
            or '/live/video/special-live-' in url_l
            or 'abcnews.com/live' in url_l
        ):
            return []

        candidates: list[str] = []
        playwright_url = self._abcnews_playwright_manifest_url(url)
        if playwright_url:
            candidates.append(playwright_url)

        return candidates

    def _extract_nbcnews_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        url_l = url.lower()
        if not (
            _NBCNEWS_WATCH_RE.match(url)
            or '/video-layout/amp_video/' in url_l
            or '/portableplayer/' in url_l
        ):
            return []

        candidates: list[str] = []
        if _NBCNEWS_WATCH_RE.match(url):
            hash_fragment = (urlsplit(url).fragment or '').strip()
            if hash_fragment:
                schedule_key = self._nbc_schedule_key_for_hash(session, url, text, hash_fragment)
                if schedule_key:
                    portableplayer_url = self._nbc_portableplayer_url_for_schedule(session, url, text, schedule_key)
                    if portableplayer_url:
                        layout_url = self._nbc_video_layout_url(session, portableplayer_url, url)
                        if layout_url:
                            candidates.extend(self._nbc_media_candidates_from_layout(session, layout_url))

                # The local NBC fast-channel pages are assembled client-side and can
                # still need one browser pass to resolve the fully interpolated HLS
                # URL. Use Playwright only as a last-mile fallback.
                playwright_url = self._nbc_playwright_manifest_url(url)
                if playwright_url and playwright_url not in candidates:
                    candidates.insert(0, playwright_url)

        if '/video-layout/amp_video/' in url_l:
            candidates.extend(self._nbc_media_candidates_from_layout(session, url))

        return candidates

    def _abcnews_playwright_manifest_url(self, live_url: str) -> str | None:
        try:
            from playwright.sync_api import sync_playwright
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for ABC News fallback: %s', exc)
            return None

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                seen: list[str] = []

                def on_request(req):
                    req_url = req.url
                    parsed = urlsplit(req_url)
                    if '.m3u8' not in parsed.path.lower():
                        return
                    if 'linear-abcnews' not in parsed.netloc.lower() and 'media.dssott.com' not in parsed.netloc.lower():
                        return
                    seen.append(req_url)

                page.on('request', on_request)
                page.goto(live_url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(10000)
                browser.close()

            for candidate in reversed(seen):
                parsed = urlsplit(candidate)
                if '.m3u8' not in parsed.path.lower():
                    continue
                if 'media.dssott.com' not in parsed.netloc.lower():
                    continue
                return candidate
        except Exception as exc:
            logger.debug('[detector] playwright ABC News fallback failed %s: %s', live_url[:80], exc)
            return None

        return None

    def _nbc_media_candidates_from_layout(
        self,
        session: requests.Session,
        layout_url: str,
    ) -> list[str]:
        try:
            r = session.get(layout_url, timeout=self.TIMEOUT)
            if not r.ok:
                return []
        except Exception as exc:
            logger.debug('[detector] nbcnews layout fetch failed %s: %s', layout_url[:80], exc)
            return []

        body = html.unescape(r.text).replace('\\/', '/')
        hls_candidates, video_candidates = self._extract_generic_candidates(body)
        return hls_candidates + video_candidates

    def _nbc_schedule_key_for_hash(
        self,
        session: requests.Session,
        page_url: str,
        text: str,
        hash_fragment: str,
    ) -> str | None:
        hash_url = hash_fragment if hash_fragment.startswith('#') else f'#{hash_fragment}'
        for script_url in self._page_script_urls(text, page_url):
            try:
                r = session.get(script_url, timeout=self.TIMEOUT)
                if not r.ok:
                    continue
            except Exception as exc:
                logger.debug('[detector] nbcnews fastchannel fetch failed %s: %s', script_url[:80], exc)
                continue

            for m in _NBCNEWS_FASTCHANNEL_ENTRY_RE.finditer(r.text):
                if (m.group(2) or '').strip() == hash_url:
                    return (m.group(3) or '').strip() or None
        return None

    def _nbc_portableplayer_url_for_schedule(
        self,
        session: requests.Session,
        page_url: str,
        text: str,
        schedule_key: str,
    ) -> str | None:
        for script_url in self._page_script_urls(text, page_url):
            try:
                r = session.get(script_url, timeout=self.TIMEOUT)
                if not r.ok:
                    continue
            except Exception as exc:
                logger.debug('[detector] nbcnews player map fetch failed %s: %s', script_url[:80], exc)
                continue

            if 'portableplayer' not in r.text or schedule_key not in r.text:
                continue

            m = re.search(
                rf'{re.escape(schedule_key)}:"(https?://[^"]+/portableplayer/[^"]+)"',
                r.text,
            )
            if m:
                return html.unescape(m.group(1)).strip()

        return None

    @staticmethod
    def _nbc_callletters(text: str) -> str | None:
        match = _NBCNEWS_CALLLETTERS_RE.search(text)
        if not match:
            return None
        value = (match.group(1) or '').strip()
        return value or None

    def _nbc_video_layout_url(
        self,
        session: requests.Session,
        portableplayer_url: str,
        page_url: str,
    ) -> str | None:
        parsed_player = urlsplit(portableplayer_url)
        if not parsed_player.scheme or not parsed_player.netloc:
            return None

        query = (parsed_player.query or '').replace('CID=', 'noid=').replace('cmsID=', 'noid=')
        if not query:
            return None

        callletters = self._nbc_callletters_from_player(session, portableplayer_url)
        callletters = (callletters or '').lower()
        if not callletters:
            return None

        watch_url = page_url.split('#', 1)[0]
        watch_origin = self._origin_of(watch_url)
        random_token = secrets.token_hex(4)
        return (
            f'{parsed_player.scheme}://{parsed_player.netloc}/video-layout/amp_video/?'
            f'{query}'
            f'&turl={quote(watch_url, safe="")}'
            f'&ourl={quote(watch_origin, safe="")}'
            f'&lp=5&fullWidth=y'
            f'&random={random_token}'
            f'&callletters={quote(callletters, safe="")}'
            f'&embedded=true&autoplay=true'
        )

    def _nbc_callletters_from_player(
        self,
        session: requests.Session,
        portableplayer_url: str,
    ) -> str | None:
        try:
            r = session.get(portableplayer_url, timeout=self.TIMEOUT)
            if not r.ok:
                return None
        except Exception as exc:
            logger.debug('[detector] nbcnews player fetch failed %s: %s', portableplayer_url[:80], exc)
            return None

        match = _NBCNEWS_PLAYER_CALLLETTERS_RE.search(r.text)
        if match:
            value = html.unescape((match.group(1) or '').strip())
            return value or None

        return None

    def _nbc_playwright_manifest_url(self, watch_url: str) -> str | None:
        try:
            from playwright.sync_api import sync_playwright
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for NBC fallback: %s', exc)
            return None

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                seen: list[str] = []

                page.on(
                    'request',
                    lambda req: seen.append(req.url)
                    if ('m3u8' in req.url or 'cloudfront' in req.url or 'freewheel' in req.url.lower())
                    else None,
                )
                page.goto(watch_url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(8000)
                browser.close()

            for candidate in reversed(seen):
                parsed = urlsplit(candidate)
                if '.m3u8' not in parsed.path.lower():
                    continue
                if 'scorecardresearch.com' in parsed.netloc.lower():
                    continue
                if 'cloudfront' not in parsed.netloc.lower() and 'freewheel' not in parsed.netloc.lower():
                    continue
                return candidate
        except Exception as exc:
            logger.debug('[detector] playwright NBC fallback failed %s: %s', watch_url[:80], exc)
            return None

        return None

    @staticmethod
    def _page_script_urls(text: str, base_url: str) -> list[str]:
        urls: list[str] = []
        for m in _SCRIPT_SRC_RE.finditer(text):
            src = html.unescape((m.group(1) or '').strip())
            if not src:
                continue
            abs_url = urljoin(base_url, src)
            if abs_url not in urls:
                urls.append(abs_url)
        return urls

    def _extract_explore_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        if not _EXPLORE_LIVECAM_RE.match(url):
            return []

        api = requests.Session()
        api.headers.update({'User-Agent': _BROWSER_UA})
        try:
            r = api.get(
                'https://omega.explore.org/api/initial',
                params={'contenttype': 'livecams', 'pageType': 'livecams'},
                timeout=self.TIMEOUT,
            )
            if r.status_code != 200:
                return []
            data = r.json() or {}
            livecam = (data.get('data') or {}).get('default_livecam') or {}
            video_id = (livecam.get('video_id') or '').strip()
            if not video_id:
                return []
        except Exception as exc:
            logger.debug('[detector] explore lookup failed %s: %s', url[:80], exc)
            return []

        candidates: list[str] = []
        for candidate in (
            f'https://www.youtube.com/live/{video_id}',
            f'https://www.youtube.com/watch?v={video_id}',
            f'https://www.youtube.com/embed/{video_id}',
        ):
            if candidate not in candidates:
                candidates.append(candidate)
        return candidates

    def _extract_tvpass_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        match = _TVPASS_CHANNEL_RE.match(url)
        if not match:
            return []

        slug = unquote(match.group(2)).strip()
        if not slug:
            return []

        page_session = requests.Session()
        page_session.headers.update({'User-Agent': _BROWSER_UA})
        try:
            page_resp = page_session.get(url, timeout=self.TIMEOUT)
            stream_name = self._tvpass_stream_name(page_resp.text) or slug
            token = page_session.get(
                f'https://tvpass.org/token/{stream_name}',
                headers={
                    'Referer': url,
                    'Origin': 'https://tvpass.org',
                    'User-Agent': _BROWSER_UA,
                },
                timeout=self.TIMEOUT,
            )
            if token.status_code != 200:
                return []
            payload = token.json() or {}
            stream_url = (payload.get('url') or '').strip()
            if not stream_url:
                return []
        except Exception as exc:
            logger.debug('[detector] tvpass lookup failed %s: %s', slug, exc)
            return []

        return [stream_url]

    @staticmethod
    def _tvpass_stream_name(text: str) -> str | None:
        match = re.search(r'''id=["']stream_name["'][^>]+name=["']([^"']+)["']''', text, re.IGNORECASE)
        if match:
            value = html.unescape(match.group(1)).strip()
            if value:
                return value
        return None

    @staticmethod
    def _earthcam_player_urls(url: str, text: str) -> list[str]:
        urls: list[str] = []

        page_match = _EARTHCAM_PLAYER_PAGE_RE.match(url)
        if page_match:
            left = (page_match.group(1) or '').strip()
            right = (page_match.group(2) or '').strip().rstrip('!')
            if left and right:
                urls.append(f'https://share.earthcam.net/{left}.{right}!')

        decoded_text = html.unescape(text).replace('\\/', '/')
        for match in _EARTHCAM_EMBED_RE.finditer(decoded_text):
            left = (match.group(1) or '').strip()
            right = (match.group(2) or '').strip()
            if not left or not right:
                continue
            player_url = f'https://share.earthcam.net/{left}.{right}!'
            if player_url not in urls:
                urls.append(player_url)

        return urls[:4]

    def _extract_earthcam_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        del session  # EarthCam's final HLS URL is easier to capture from the player runtime.
        candidates: list[str] = []

        for player_url in self._earthcam_player_urls(url, text):
            for candidate in self._run_playwright_candidates(player_url, max_wait_ms=15000):
                if candidate not in candidates:
                    candidates.append(candidate)
                    self._candidate_resolvers[candidate] = 'earthcam'
                    self._candidate_page_urls.setdefault(candidate, player_url)

        return candidates

    def _extract_twitter_player_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []

        for m in _META_PLAYER_RE.finditer(text):
            player_url = urljoin(url, html.unescape((m.group(2) or '').strip()))
            if not player_url:
                continue
            try:
                r = session.get(player_url, timeout=self.TIMEOUT)
                if not r.ok:
                    continue
            except Exception as exc:
                logger.debug('[detector] twitter player fetch failed %s: %s', player_url[:80], exc)
                continue

            player_scripts = [
                urljoin(player_url, html.unescape((sm.group(1) or '').strip()))
                for sm in _SCRIPT_SRC_RE.finditer(r.text)
                if (sm.group(1) or '').strip()
            ]

            for script_url in player_scripts:
                try:
                    sr = session.get(script_url, timeout=self.TIMEOUT)
                    if not sr.ok:
                        continue
                except Exception as exc:
                    logger.debug('[detector] twitter player script fetch failed %s: %s', script_url[:80], exc)
                    continue

                script_text = sr.text.replace('\\/', '/')
                final_embed_urls = _EARTHCAM_VIDEO_EMBED_RE.findall(script_text)
                for final_embed_url in final_embed_urls:
                    final_url = urljoin(script_url, html.unescape(final_embed_url))
                    try:
                        fr = session.get(final_url, timeout=self.TIMEOUT)
                        if not fr.ok:
                            continue
                    except Exception as exc:
                        logger.debug('[detector] earthcam final embed fetch failed %s: %s', final_url[:80], exc)
                        continue

                    final_text = fr.text.replace('\\/', '/')
                    for c in self._extract_generic_candidates(final_text)[0] + self._extract_generic_candidates(final_text)[1]:
                        if c not in candidates:
                            candidates.append(c)
                    for c in self._extract_custom_api_candidates(session, final_url, final_text):
                        if c not in candidates:
                            candidates.append(c)

        return candidates

    @staticmethod
    def _extract_meta_video_candidates(text: str, base_url: str) -> list[str]:
        candidates: list[str] = []

        for m in _META_VIDEO_RE.finditer(text):
            candidate = urljoin(base_url, html.unescape((m.group(2) or '').strip()))
            if not candidate:
                continue
            if not (StreamDetector._is_stream_url(candidate) or _YOUTUBE_RE.match(candidate)):
                continue
            if candidate not in candidates:
                candidates.append(candidate)

        return candidates

    def _merge_with_iframe_candidates(
        self,
        session: requests.Session,
        url: str,
        depth: int,
        text: str,
        hls_candidates: list[str],
        video_candidates: list[str],
    ) -> list[str]:

        # Recurse into iframes, keeping HLS-first ordering
        iframe_hls: list[str] = []
        iframe_video: list[str] = []
        for m in _IFRAME_RE.finditer(text):
            if self._detect_budget_exhausted():
                break
            src = m.group(1).strip()
            if not src or src.startswith('javascript:') or src.startswith('about:'):
                continue
            iframe_url = urljoin(url, html.unescape(src))
            if urlsplit(iframe_url).netloc.lower() in _IFRAME_SKIP_HOSTS:
                continue
            self._set_stage('following iframe', urlsplit(iframe_url).netloc or None)
            if _YOUTUBE_RE.match(iframe_url):
                iframe_hls.append(iframe_url)
                continue
            for c in self._extract_from_page(session, iframe_url, depth + 1, referer=url):
                if self._detect_budget_exhausted():
                    break
                if c in hls_candidates or c in video_candidates:
                    continue
                if '.m3u8' in c.lower():
                    iframe_hls.append(c)
                else:
                    iframe_video.append(c)

        return hls_candidates + iframe_hls + video_candidates + iframe_video

    def _extract_brownrice_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []

        # Brownrice embeds sometimes expose the synthesized stream components
        # directly in page JS.
        for c in self._extract_brownrice_candidates(text):
            if c not in candidates:
                candidates.append(c)

        # Some Brownrice embeds only expose a bootstrap script URL in the page.
        for script_url in self._brownrice_script_urls(text, url):
            try:
                sr = session.get(script_url, timeout=self.TIMEOUT)
                if not sr.ok:
                    continue
                for c in self._extract_brownrice_candidates(sr.text):
                    if c not in candidates:
                        candidates.append(c)
            except Exception as exc:
                logger.debug('[detector] brownrice script fetch failed %s: %s', script_url[:80], exc)

        return candidates

    def _extract_hudl_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        """Read the live Content entry from Hudl's broadcast VMAP, excluding ads."""
        ids: list[str] = []
        for source in (url, html.unescape(text)):
            for match in _HUDL_EMBED_RE.finditer(source):
                if match.group(1) not in ids:
                    ids.append(match.group(1))

        candidates: list[str] = []
        for broadcast_id in ids:
            if self._detect_budget_exhausted():
                break
            try:
                embed_url = f'https://vcloud.hudl.com/broadcast/embed/{broadcast_id}'
                response = session.get(
                    f'https://vcloud.hudl.com/api/broadcast/vmap/{broadcast_id}',
                    headers={'Referer': embed_url},
                    timeout=self.TIMEOUT,
                )
                if not response.ok:
                    continue
                root = ET.fromstring(response.text)
                for content in root.iter('Content'):
                    if content.get('type') != 'live' or content.get('streaming') != 'true':
                        continue
                    stream_url = (content.text or '').strip()
                    if self._is_hls_url(stream_url) and stream_url not in candidates:
                        candidates.append(stream_url)
            except Exception as exc:
                logger.debug('[detector] hudl VMAP lookup failed %s: %s', broadcast_id, exc)

        return candidates

    def _extract_videolinq_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        """
        VideoLinq embeds (control.videolinq.com/public/{id}) expose a JSON API at
        /playerwizard/public/{id} that returns the live HLS URL directly, without
        needing to render the SPA.  We detect the embed ID either from the page URL
        (when we're recursing into the iframe itself) or from iframe src attributes
        in the parent page HTML.
        """
        ids: list[str] = []
        m = _VIDEOLINQ_PAGE_RE.match(url)
        if m:
            ids.append(m.group(1))
        for m in _VIDEOLINQ_IFRAME_RE.finditer(text):
            vid = m.group(1)
            if vid not in ids:
                ids.append(vid)
        if not ids:
            return []

        candidates: list[str] = []
        for vid in ids:
            api_url = f'https://control.videolinq.com/playerwizard/public/{vid}'
            try:
                r = session.get(api_url, timeout=self.TIMEOUT, headers={'Referer': url})
                if not r.ok:
                    continue
                data = r.json()
                hls = (data.get('hlsPath') or '').strip()
                if hls and hls not in candidates:
                    candidates.append(hls)
                    self._videolinq_id_map[hls] = vid
                    self._trusted_hls.add(hls)
            except Exception as exc:
                logger.debug('[detector] videolinq api failed %s: %s', api_url, exc)

        return candidates

    def _extract_ipcamlive_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        """
        ipcamlive embeds (g1.ipcamlive.com/player/player.php?alias={alias}) expose a
        JSON API at getcamerastreamstate.php that returns the live CDN address and a
        stream ID.  The HLS playlist is at {address}streams/{streamid}/stream.m3u8.
        """
        decoded = html.unescape(text)
        aliases: list[str] = []
        for m in _IPCAMLIVE_IFRAME_RE.finditer(decoded):
            alias = m.group(1)
            if alias not in aliases:
                aliases.append(alias)
        if not aliases:
            return []

        candidates: list[str] = []
        for alias in aliases:
            try:
                r = session.get(
                    _IPCAMLIVE_STREAMSTATE_URL,
                    params={
                        'alias': alias,
                        'type': 'hls',
                        'browser': 'Chrome',
                        'browser_ver': '120',
                        'os': 'Windows 10',
                    },
                    timeout=self.TIMEOUT,
                    headers={'Referer': f'https://g1.ipcamlive.com/player/player.php?alias={alias}'},
                )
                if not r.ok:
                    continue
                details = (r.json() or {}).get('details') or {}
                if str(details.get('streamavailable', '0')) != '1':
                    continue
                address = (details.get('address') or '').rstrip('/')
                streamid = (details.get('streamid') or '').strip()
                if not address or not streamid:
                    continue
                hls = f'{address}/streams/{streamid}/stream.m3u8'
                if hls not in candidates:
                    candidates.append(hls)
                    self._ipcamlive_id_map[hls] = alias
            except Exception as exc:
                logger.debug('[detector] ipcamlive api failed %s: %s', alias, exc)

        return candidates

    def _extract_oxblue_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        openlink = self._oxblue_openlink(url, text)
        if not openlink:
            return []

        try:
            api = requests.Session()
            api.headers.update({
                'User-Agent': _BROWSER_UA,
                'X-APP-ID': _OXBLUE_APP_ID,
            })
            auth = api.post(
                f'{_OXBLUE_API_BASE}/openlink-sessions',
                json={'openLink': openlink},
                timeout=self.TIMEOUT,
            )
            if auth.status_code not in (200, 201):
                return []
            session_id = (auth.json() or {}).get('sessionID')
            if not session_id:
                return []

            api.headers['Authorization'] = f'Bearer {session_id}'
            cameras = api.get(f'{_OXBLUE_API_BASE}/cameras', timeout=self.TIMEOUT)
            if cameras.status_code != 200:
                return []
            camera_list = (cameras.json() or {}).get('cameras') or []
        except Exception as exc:
            logger.debug('[detector] oxblue lookup failed %s: %s', openlink, exc)
            return []

        candidates: list[str] = []
        for camera in camera_list:
            # OxBlue open links sometimes present a "live" view that is really a
            # public recorded MP4 fallback; prefer the URL the player itself uses.
            use_rec_video = camera.get('useRecVideo')
            if use_rec_video in (True, 1, '1', 'true', 'True'):
                candidate = (camera.get('videoPathMP4') or '').strip()
                if candidate and candidate not in candidates:
                    candidates.append(candidate)
                continue

            cam_id = (camera.get('id') or '').strip()
            if cam_id:
                hls_url = f'https://livestream.oxblue.com/hls/OxStreamer/{cam_id}/index.m3u8'
                if hls_url not in candidates:
                    candidates.append(hls_url)

        return candidates

    @staticmethod
    def _oxblue_openlink(url: str, text: str) -> str | None:
        parsed = urlsplit(url)
        if parsed.netloc.lower() == 'app.oxblue.com':
            params = parse_qs(parsed.query)
            values = params.get('openlink') or params.get('openLink') or []
            if values:
                return unquote(values[0]).strip()

        match = _OXBLUE_IFRAME_RE.search(text)
        if match:
            return unquote(match.group(1)).strip()
        return None

    def _extract_steam_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        steamid = self._steam_broadcast_steamid(url, text)
        session_id = self._steam_page_session_id(text)
        if not steamid or not session_id:
            return []

        try:
            info = session.get(
                'https://steamcommunity.com/broadcast/getbroadcastinfo/',
                params={'steamid': steamid, 'broadcastid': 0},
                timeout=self.TIMEOUT,
            )
            if info.status_code != 200:
                return []
            info_data = info.json() or {}
            if not info_data.get('is_online'):
                return []

            mpd = session.get(
                'https://steamcommunity.com/broadcast/getbroadcastmpd/',
                params={
                    'steamid': steamid,
                    'broadcastid': 0,
                    'viewertoken': 0,
                    'sessionid': session_id,
                    'watchlocation': 5,
                },
                timeout=self.TIMEOUT,
            )
            if mpd.status_code != 200:
                return []
            mpd_data = mpd.json() or {}
        except Exception as exc:
            logger.debug('[detector] steam broadcast lookup failed %s: %s', steamid, exc)
            return []

        candidates: list[str] = []
        for key in ('hls_url', 'url'):
            candidate = (mpd_data.get(key) or '').strip()
            if candidate and candidate not in candidates:
                candidates.append(candidate)
        return candidates

    @staticmethod
    def _steam_broadcast_steamid(url: str, text: str) -> str | None:
        match = _STEAM_WATCH_RE.match(url)
        if match:
            return match.group(1)

        info_match = _STEAM_BROADCASTSINFO_RE.search(text)
        if not info_match:
            return None
        try:
            raw = html.unescape(info_match.group(1))
            data = json.loads(raw)
        except Exception:
            return None
        steamid = (data.get('steamid') or '').strip()
        return steamid or None

    @staticmethod
    def _steam_page_session_id(text: str) -> str | None:
        match = _STEAM_SESSION_RE.search(text)
        if not match:
            return None
        value = (match.group(1) or '').strip()
        return value or None

    @staticmethod
    def _extract_brownrice_candidates(text: str) -> list[str]:
        streamurl_m = _BROWNRICE_STREAMURL_RE.search(text)
        name_m = _BROWNRICE_NAME_RE.search(text)
        typeid_m = _BROWNRICE_TYPEID_RE.search(text)
        if not streamurl_m or not name_m:
            return []

        streamurl = streamurl_m.group(1).rstrip('/')
        name = name_m.group(1).strip()
        typeid = (typeid_m.group(1).strip() if typeid_m else '')
        if not streamurl or not name:
            return []

        if typeid == '20':
            suffix = f'/{name}/{name}.stream_360p/playlist.m3u8'
        elif typeid == '5':
            suffix = f'/{name}/{name}.stream_aac/playlist.m3u8'
        else:
            suffix = f'/{name}/{name}.stream/main_playlist.m3u8'
        return [f'{streamurl}{suffix}']

    @staticmethod
    def _brownrice_script_urls(text: str, base_url: str) -> list[str]:
        urls: list[str] = []
        for m in _SCRIPT_SRC_RE.finditer(text):
            src = (m.group(1) or '').strip()
            if not src:
                continue
            abs_url = urljoin(base_url, src)
            if 'brownrice.com/' not in abs_url:
                continue
            if 'sn=' not in abs_url and 'bri_embed' not in text:
                continue
            if abs_url not in urls:
                urls.append(abs_url)
        return urls

    def _extract_player_config_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []

        # JW Player / Video.js style config often stores media URLs in script
        # blocks as relative or absolute file/src/contentUrl values.
        for block in _SCRIPT_BLOCK_RE.findall(text):
            if not any(token in block.lower() for token in ('jwplayer', 'videojs', 'sources', 'playlist', 'contenturl')):
                continue
            for m in _PLAYER_RELATIVE_MEDIA_RE.finditer(block):
                candidate = urljoin(url, m.group(1).strip())
                if candidate not in candidates:
                    candidates.append(candidate)

        return candidates

    def _extract_embedded_state_candidates(
        self,
        text: str,
        base_url: str,
    ) -> tuple[list[str], list[str]]:
        hls_candidates: list[str] = []
        video_candidates: list[str] = []

        blocks = list(_SCRIPT_BLOCK_RE.findall(text))
        if not blocks:
            blocks = [text]

        for raw_block in blocks:
            block = html.unescape(raw_block).replace('\\/', '/')

            # Common page-state keys like streamingUrl/liveStreamingUrl often
            # appear inside inline JS blobs rather than as stand-alone URLs.
            for m in _STATE_URL_RE.finditer(block):
                candidate = urljoin(base_url, html.unescape((m.group(1) or '').strip()))
                if not candidate:
                    continue
                if not self._is_stream_url(candidate):
                    continue
                stream_type = self.infer_stream_type(candidate)
                if stream_type == 'hls':
                    if candidate not in hls_candidates:
                        hls_candidates.append(candidate)
                else:
                    if candidate not in video_candidates:
                        video_candidates.append(candidate)

            # If a block looks like pure JSON, recurse through it directly.
            stripped = block.strip()
            if stripped.startswith('{') or stripped.startswith('['):
                try:
                    data = json.loads(stripped)
                except Exception:
                    continue
                for candidate in self._media_urls_from_json(data, base_url):
                    stream_type = self.infer_stream_type(candidate)
                    if stream_type == 'hls':
                        if candidate not in hls_candidates:
                            hls_candidates.append(candidate)
                    else:
                        if candidate not in video_candidates:
                            video_candidates.append(candidate)

        return hls_candidates, video_candidates

    def _extract_shouttv_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        if not _SHOUT_TV_LIVE_RE.match(url):
            return []

        candidates: list[str] = []
        playwright_url = self._shouttv_playwright_hls_url(url)
        if playwright_url:
            candidates.append(playwright_url)
        return candidates

    def _shouttv_playwright_hls_url(self, live_url: str) -> str | None:
        try:
            sync_playwright = _sync_playwright()
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for Shout TV fallback: %s', exc)
            return None

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                seen: list[str] = []
                hls_json: list[str] = []

                def on_response(resp):
                    if 'dge-streaming.imggaming.com/api/v3/streaming/events/' not in resp.url:
                        return
                    try:
                        data = resp.json()
                    except Exception:
                        return
                    for key in ('hlsUrl',):
                        candidate = (data.get(key) or '').strip()
                        if candidate and candidate not in hls_json:
                            hls_json.append(candidate)

                page.on('response', on_response)
                page.goto(live_url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(12000)
                browser.close()

                if hls_json:
                    return hls_json[0]
        except Exception as exc:
            logger.debug('[detector] playwright Shout TV fallback failed %s: %s', live_url[:80], exc)
            return None

        return None

    def _extract_pooembed_provider_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        parsed = urlsplit(url)
        if parsed.netloc.lower() != 'pooembed.eu' or not parsed.path.startswith('/embed-noads/'):
            return []

        try:
            sync_playwright = _sync_playwright()
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for pooembed fallback: %s', exc)
            return []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                page = browser.new_page()
                seen: list[str] = []

                def on_request(req):
                    req_url = req.url
                    if '.m3u8' not in urlsplit(req_url).path.lower():
                        return
                    if req_url not in seen:
                        seen.append(req_url)

                page.on('request', on_request)
                page.goto(url, wait_until='domcontentloaded', timeout=30000)
                page.wait_for_timeout(12000)
                browser.close()

            for candidate in seen:
                self._candidate_resolvers.setdefault(candidate, 'pooembed')
                return [candidate]
        except Exception as exc:
            logger.debug('[detector] pooembed lookup failed %s: %s', url[:80], exc)
            return []

        return []

    @staticmethod
    def _page_likely_needs_playwright_fallback(text: str) -> bool:
        lower = text.lower()
        return (
            'jwplayer' in lower
            or 'videojs' in lower
            or 'hls.js' in lower
            or 'hlsjs' in lower
            or 'm3u8' in lower
            or ('iframe' in lower and 'src=' in lower)
            or ('player' in lower and 'embed' in lower)
            or ('video' in lower and 'source' in lower)
        )

    def _run_playwright_candidates(self, url: str, max_wait_ms: int = 12000) -> list[str]:
        """
        Launch a stealthy headless browser for *url* and collect .m3u8 URLs via:
          - network request interception (catches HLS manifest requests)
          - network response body scan (catches m3u8 URLs embedded in JSON API responses)
          - rendered DOM scan (catches m3u8 URLs baked into script tags / data attrs)

        max_wait_ms controls how long we wait after goto() for the player to initialise.
        Use a higher value (e.g. 25000) for bot-protected pages that need challenge resolution
        time before the real page and video player load.
        """
        if self._detect_budget_exhausted():
            return []

        remaining = self._detect_budget_remaining()
        if remaining is not None and remaining < self.PLAYWRIGHT_MIN_REMAINING_SECONDS:
            self._detect_budget_hit = True
            return []

        try:
            self._set_stage('trying browser fallback', urlsplit(url).netloc or None)
            sync_playwright = _sync_playwright()
        except Exception as exc:
            logger.debug('[detector] playwright unavailable for generic fallback: %s', exc)
            return []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(
                    headless=True,
                    args=[
                        '--disable-blink-features=AutomationControlled',
                        '--no-sandbox',
                        '--disable-setuid-sandbox',
                    ],
                )
                context = browser.new_context(
                    viewport={'width': 1920, 'height': 1080},
                    user_agent=_BROWSER_UA,
                    locale='en-US',
                    timezone_id='America/New_York',
                )
                page = context.new_page()
                page.add_init_script(_STEALTH_INIT_SCRIPT)
                seen: list[str] = []

                page_netloc = urlsplit(url).netloc.lower()

                def _add_candidate(candidate_url: str) -> None:
                    c = candidate_url.rstrip('"\'\\')
                    if not c or c in seen:
                        return
                    netloc = urlsplit(c).netloc.lower()
                    # Drop known ad-network CDNs (Google IMA pre-rolls, etc.)
                    if any(netloc == s or netloc.endswith('.' + s)
                           for s in _PLAYWRIGHT_AD_HOST_SUFFIXES):
                        return
                    for _pat, _key in _PLAYWRIGHT_FALSE_POSITIVE_HOSTS:
                        if _pat.search(netloc) and _key not in page_netloc:
                            return
                    seen.append(c)

                def on_request(req):
                    if '.m3u8' in urlsplit(req.url).path.lower():
                        _add_candidate(req.url)

                def on_response(resp):
                    resp_url = resp.url
                    if '.m3u8' in urlsplit(resp_url).path.lower():
                        _add_candidate(resp_url)
                        return
                    ct = (resp.headers.get('content-type') or '').lower()
                    if 'json' not in ct and 'javascript' not in ct:
                        return
                    # Skip large bundles (JS frameworks etc.) to avoid blocking.
                    try:
                        cl = int(resp.headers.get('content-length') or 0)
                        if cl > 500_000:
                            return
                    except Exception:
                        pass
                    try:
                        body = resp.text()
                        for m in _M3U8_RE.finditer(body):
                            _add_candidate(m.group(0))
                    except Exception:
                        pass

                page.on('request', on_request)
                page.on('response', on_response)

                page.goto(url, wait_until='domcontentloaded', timeout=30000)

                remaining_after_goto = self._detect_budget_remaining()
                budget_ms = int(remaining_after_goto * 1000) if remaining_after_goto is not None else max_wait_ms
                wait_budget = min(max_wait_ms, budget_ms)

                # Poll in 1-second ticks so we can exit early once a candidate appears.
                elapsed = 0
                poll_ms = 1000
                while elapsed < wait_budget and not self._detect_budget_exhausted():
                    page.wait_for_timeout(poll_ms)
                    elapsed += poll_ms
                    if seen:
                        break

                # Final fallback: scan the fully-rendered DOM for baked-in m3u8 URLs.
                if not seen:
                    try:
                        content = page.content()
                        for m in _M3U8_RE.finditer(content):
                            _add_candidate(m.group(0))
                    except Exception:
                        pass

                browser.close()

            resolvers = getattr(self, '_candidate_resolvers', {})
            page_urls = getattr(self, '_candidate_page_urls', {})
            for c in seen:
                resolvers.setdefault(c, 'playwright fallback')
                page_urls.setdefault(c, url)
            if seen:
                return seen
        except Exception as exc:
            logger.debug('[detector] generic playwright fallback failed %s: %s', url[:80], exc)

        return []

    def _extract_playwright_fallback_candidates(self, url: str, text: str) -> list[str]:
        if not self._page_likely_needs_playwright_fallback(text):
            return []
        return self._run_playwright_candidates(url)

    def _extract_json_config_candidates(
        self,
        session: requests.Session,
        url: str,
        text: str,
    ) -> list[str]:
        candidates: list[str] = []

        for json_url in self._config_json_urls(text, url):
            try:
                r = session.get(json_url, timeout=self.TIMEOUT)
                if not r.ok:
                    continue
                data = r.json()
            except Exception as exc:
                logger.debug('[detector] config json fetch failed %s: %s', json_url[:80], exc)
                continue

            for c in self._media_urls_from_json(data, json_url):
                if c not in candidates:
                    candidates.append(c)

        return candidates

    @staticmethod
    def _config_json_urls(text: str, base_url: str) -> list[str]:
        urls: list[str] = []

        for m in _JSON_URL_RE.finditer(text):
            candidate = m.group(0).strip()
            if candidate not in urls:
                urls.append(candidate)

        for block in _SCRIPT_BLOCK_RE.findall(text):
            if not any(token in block.lower() for token in ('json', 'config', 'playlist', 'source', 'media')):
                continue
            for m in _JSON_REL_RE.finditer(block):
                candidate = urljoin(base_url, m.group(1).strip())
                if candidate not in urls:
                    urls.append(candidate)

        return urls

    @staticmethod
    def _media_urls_from_json(data, base_url: str) -> list[str]:
        candidates: list[str] = []

        def add_candidate(value: str):
            value = (value or '').strip()
            if not value:
                return
            lower = value.lower()
            if not any(ext in lower for ext in ('.m3u8', '.mp4', '.webm', '.mjpg', '.mjpeg', '.jpg', '.jpeg')):
                return
            candidate = urljoin(base_url, value)
            if candidate not in candidates:
                candidates.append(candidate)

        def walk(node):
            if isinstance(node, dict):
                for key, value in node.items():
                    if isinstance(value, str) and key.lower() in ('file', 'src', 'contenturl', 'url', 'stream'):
                        add_candidate(value)
                    walk(value)
            elif isinstance(node, list):
                for item in node:
                    walk(item)
            elif isinstance(node, str):
                add_candidate(node)

        walk(data)
        return candidates

    def _probe(
        self,
        session: requests.Session,
        stream_url: str,
        page_url: str,
        origin: str,
    ) -> DetectionResult:
        self._set_stage('probing candidate', urlsplit(stream_url).netloc or None)
        combos: list[dict[str, str]] = [
            {},
            {'User-Agent': _BROWSER_UA},
            {'User-Agent': _BROWSER_UA, 'Referer': page_url},
            {'User-Agent': _BROWSER_UA, 'Referer': page_url, 'Origin': origin},
        ]

        if self._is_hls_url(stream_url):
            return self._probe_hls(session, stream_url, page_url, origin, combos)
        return self._probe_direct(session, stream_url, combos)

    def _probe_hls(
        self,
        session: requests.Session,
        stream_url: str,
        page_url: str,
        origin: str,
        combos: list[dict],
    ) -> DetectionResult:
        seen_statuses: set[int] = set()
        for headers in combos:
            try:
                r = session.get(stream_url, headers=headers, timeout=self.TIMEOUT)
                if r.status_code != 200:
                    seen_statuses.add(r.status_code)
                    continue
                text = r.text
                if '#EXTM3U' not in text:
                    continue

                needs_proxy = False
                # Skip segment probing for provider API URLs — we trust the source.
                if stream_url not in getattr(self, '_trusted_hls', set()):
                    seg_url = self._first_segment_url(session, text, stream_url, headers)
                    if seg_url:
                        needs_proxy = not self._segment_ok(session, seg_url, headers)

                return DetectionResult(
                    stream_url=stream_url,
                    stream_type='hls',
                    headers=headers,
                    needs_proxy=needs_proxy,
                    success=True,
                    resolver=self._candidate_resolvers.get(stream_url) or 'page scrape',
                )
            except Exception as exc:
                logger.debug('[detector] hls probe error %s: %s', stream_url[:80], exc)
                continue

        if 401 in seen_statuses:
            return DetectionResult(
                stream_url=stream_url,
                stream_type='hls',
                error='Unauthorized',
            )
        if seen_statuses & _BLOCKED_STATUS_CODES:
            return DetectionResult(
                stream_url=stream_url,
                stream_type='hls',
                error='Blocked or restricted',
            )
        return DetectionResult(
            error=f'Stream URL found but no header combination worked: {stream_url[:80]}'
        )

    def _probe_direct(
        self,
        session: requests.Session,
        stream_url: str,
        combos: list[dict],
    ) -> DetectionResult:
        """Probe a non-HLS direct video URL (mp4, webm, etc.)."""
        seen_statuses: set[int] = set()
        for headers in combos:
            try:
                # Prefer HEAD to avoid downloading the file
                r = session.head(stream_url, headers=headers, timeout=self.TIMEOUT,
                                 allow_redirects=True)
                if r.status_code == 405:
                    # Server doesn't support HEAD — tiny range GET instead
                    r = session.get(stream_url,
                                    headers={**headers, 'Range': 'bytes=0-1023'},
                                    timeout=self.TIMEOUT, stream=True)
                    r.close()
                if r.status_code not in (200, 206):
                    seen_statuses.add(r.status_code)
                    continue
                ct = r.headers.get('Content-Type', '').lower()
                stream_type = self.infer_stream_type(r.url or stream_url, ct)
                if not any(ct.startswith(t) for t in _VIDEO_CONTENT_TYPES) and stream_type not in ('mjpeg', 'jpeg_snapshot'):
                    continue
                stream_type = stream_type or 'direct'
                if stream_type == 'mjpeg':
                    return DetectionResult(
                        stream_url=stream_url,
                        stream_type='mjpeg',
                        headers=headers,
                        needs_proxy=False,
                        success=False,
                        error='MJPEG stream detected, but MJPEG custom channels are not supported',
                        resolver=self._candidate_resolvers.get(stream_url) or 'page scrape',
                    )
                if stream_type == 'jpeg_snapshot':
                    return DetectionResult(
                        stream_url=stream_url,
                        stream_type='jpeg_snapshot',
                        headers=headers,
                        needs_proxy=False,
                        success=False,
                        error='JPEG snapshot feed detected, but JPEG snapshot custom channels are not supported',
                        resolver=self._candidate_resolvers.get(stream_url) or 'page scrape',
                    )

                logger.info('[detector] direct video probe OK %s ct=%s', stream_url[:80], ct)
                return DetectionResult(
                    stream_url=stream_url,
                    stream_type=stream_type,
                    headers=headers,
                    needs_proxy=False,
                    success=True,
                    resolver=self._candidate_resolvers.get(stream_url) or 'page scrape',
                )
            except Exception as exc:
                logger.debug('[detector] direct probe error %s: %s', stream_url[:80], exc)
                continue

        if 401 in seen_statuses:
            return DetectionResult(
                stream_url=stream_url,
                stream_type=self.infer_stream_type(stream_url) or 'direct',
                error='Unauthorized',
            )
        if seen_statuses & _BLOCKED_STATUS_CODES:
            return DetectionResult(
                stream_url=stream_url,
                stream_type=self.infer_stream_type(stream_url) or 'direct',
                error='Blocked or restricted',
            )
        return DetectionResult(
            error=f'Direct video URL found but not accessible: {stream_url[:80]}'
        )

    def _resolve_twitch(self, url: str) -> DetectionResult:
        """
        Extract a playable stream URL from a Twitch channel/page using yt-dlp.
        Twitch URLs can resolve to live HLS, clips, or archived VODs depending
        on what the channel exposes at the moment.
        """
        try:
            import yt_dlp
        except ImportError:
            return DetectionResult(
                error='yt-dlp is not installed — rebuild the container to enable Twitch support',
                resolver='yt-dlp',
            )

        last_error = 'Extraction failed'
        try:
            ydl_opts = {
                'skip_download': True,
                'format': 'best[protocol~=m3u8]/best',
            }
            ydl_opts.update(self._ytdlp_log_opts('[yt-dlp:twitch]'))
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(url, download=False)

            if not info:
                return DetectionResult(error=last_error, resolver='yt-dlp')

            headers = self._extract_http_headers(info)
            protocol = str(info.get('protocol') or '')
            stream_url = info.get('manifest_url') if 'm3u8' in protocol else info.get('url') or info.get('manifest_url')
            if not stream_url or not str(stream_url).startswith('http'):
                return DetectionResult(error=last_error, resolver='yt-dlp')

            stream_url = str(stream_url)
            if not self._yt_n_ok(stream_url):
                logger.debug('[twitch] n-param unsolved, skipping')
                return DetectionResult(
                    stream_url=stream_url,
                    stream_type='hls' if 'm3u8' in protocol else (self.infer_stream_type(stream_url) or 'direct'),
                    error='Extracted URL appears throttled (n parameter too long)',
                    headers=headers,
                    needs_proxy=bool(headers),
                    resolver='yt-dlp',
                )

            logger.info('[twitch] resolved url=%s…', stream_url[:80])
            stream_type = 'hls' if 'm3u8' in protocol else (self.infer_stream_type(stream_url) or 'direct')
            return self._finalize_extracted_stream(stream_url, stream_type, headers, 'yt-dlp')
        except Exception as exc:
            last_error = str(exc)
            logger.debug('[twitch] failed: %s', exc)
            return DetectionResult(error=last_error, resolver='yt-dlp')

    @staticmethod
    @lru_cache(maxsize=1)
    def _yt_dlp_extractor_list() -> list:
        """Build the non-generic yt-dlp extractor list once per process."""
        try:
            from yt_dlp.extractor import gen_extractors
            return [
                ie for ie in gen_extractors()
                if (getattr(ie, 'IE_NAME', '') or type(ie).__name__).lower() != 'generic'
            ]
        except Exception:
            return []

    @staticmethod
    @lru_cache(maxsize=512)
    def _yt_dlp_has_dedicated_extractor(url: str) -> bool:
        for ie in StreamDetector._yt_dlp_extractor_list():
            try:
                if ie.suitable(url):
                    return True
            except Exception:
                continue
        return False

    @staticmethod
    def _extract_http_headers(info) -> dict[str, str]:
        """
        Collect playback-relevant HTTP headers from yt-dlp info objects.

        We keep Referer/Origin/User-Agent style headers, but intentionally drop
        Cookie so we do not forward extractor auth as a browser cookie.
        """
        headers: dict[str, str] = {}

        def _merge(candidate):
            if not isinstance(candidate, dict):
                return
            for key, value in candidate.items():
                if not value:
                    continue
                if str(key).lower() == 'cookie':
                    continue
                headers[str(key)] = str(value)

        if isinstance(info, dict):
            _merge(info.get('http_headers'))
            for fmt in info.get('requested_formats') or []:
                if isinstance(fmt, dict):
                    _merge(fmt.get('http_headers'))
            if not headers:
                for fmt in info.get('formats') or []:
                    if isinstance(fmt, dict):
                        _merge(fmt.get('http_headers'))
        return headers

    @staticmethod
    def _yt_dlp_no_stream_error(info, fallback: str = 'Extraction failed') -> str:
        """
        Build a more informative yt-dlp failure message when the extractor
        matched a page but did not return a playable stream URL.
        """
        if not isinstance(info, dict):
            return fallback

        extractor = (
            info.get('extractor_key')
            or info.get('ie_key')
            or info.get('extractor')
            or ''
        )
        title = (info.get('title') or '').strip()
        kind = 'playlist/page'
        if title and extractor:
            return f'yt-dlp matched {extractor} for {title!r}, but no playable stream was returned'
        if extractor:
            return f'yt-dlp matched {extractor}, but no playable stream was returned'
        if info.get('entries'):
            return 'yt-dlp extracted a playlist/page, but no playable stream was returned'
        return fallback

    def _probe_without_extra_headers(
        self,
        session: requests.Session,
        stream_url: str,
        stream_type: str,
    ) -> DetectionResult:
        """
        Second-stage probe using only the session defaults.

        This tells us whether extractor-returned headers are actually required
        or were just incidental metadata from yt-dlp.
        """
        origin = self._origin_of(stream_url)
        if stream_type == 'hls' or self._is_hls_url(stream_url):
            return self._probe_hls(session, stream_url, stream_url, origin, [{}])
        return self._probe_direct(session, stream_url, [{}])

    def _finalize_extracted_stream(
        self,
        stream_url: str,
        stream_type: str,
        headers: dict[str, str],
        resolver: str,
        *,
        is_youtube: bool = False,
    ) -> DetectionResult:
        """
        Normalize extracted streams so we only keep headers when they are
        actually required for playback.
        """
        if not headers or is_youtube:
            # YouTube CDN URLs (googlevideo.com) are always publicly accessible —
            # the yt-dlp headers are informational, not required for playback.
            return DetectionResult(
                stream_url=stream_url,
                stream_type=stream_type,
                headers={},
                needs_proxy=False,
                success=True,
                is_youtube=is_youtube,
                resolver=resolver,
            )

        session = requests.Session()
        session.headers.update({'User-Agent': _BROWSER_UA})
        bare = self._probe_without_extra_headers(session, stream_url, stream_type)
        if bare.success and not bare.needs_proxy:
            return DetectionResult(
                stream_url=stream_url,
                stream_type=stream_type,
                headers={},
                needs_proxy=False,
                success=True,
                is_youtube=is_youtube,
                resolver=resolver,
            )

        return DetectionResult(
            stream_url=stream_url,
            stream_type=stream_type,
            headers=headers,
            needs_proxy=True,
            success=True,
            is_youtube=is_youtube,
            resolver=resolver,
        )

    def _resolve_yt_dlp_url(self, url: str) -> DetectionResult:
        """
        Generic yt-dlp fallback for sites yt-dlp already has a dedicated extractor for.
        This is used before the page scraper so we don't re-implement common video hosts.
        """
        try:
            import yt_dlp
        except ImportError:
            return DetectionResult(
                error='yt-dlp is not installed — rebuild the container to enable yt-dlp support',
                resolver='yt-dlp',
            )

        last_error = 'Extraction failed'
        try:
            ydl_opts = {
                'skip_download': True,
                'format': 'best[protocol~=m3u8]/best',
            }
            ydl_opts.update(_YTDLP_NO_PLAYLIST_OPTS)
            ydl_opts.update(self._ytdlp_log_opts('[yt-dlp:generic]'))
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(url, download=False)

            if not info:
                return DetectionResult(error=last_error, resolver='yt-dlp')

            headers = self._extract_http_headers(info)
            protocol = str(info.get('protocol') or '')
            stream_url = info.get('manifest_url') if 'm3u8' in protocol else info.get('url') or info.get('manifest_url')
            if not stream_url or not str(stream_url).startswith('http'):
                return DetectionResult(
                    error=self._yt_dlp_no_stream_error(info, last_error),
                    resolver='yt-dlp',
                )

            stream_url = str(stream_url)
            if not self._yt_n_ok(stream_url):
                logger.debug('[ytdlp] n-param unsolved for %s', url[:80])
                return DetectionResult(
                    stream_url=stream_url,
                    stream_type='hls' if 'm3u8' in protocol else (self.infer_stream_type(stream_url) or 'direct'),
                    error='Extracted URL appears throttled (n parameter too long)',
                    headers=headers,
                    needs_proxy=bool(headers),
                    resolver='yt-dlp',
                )

            logger.info('[ytdlp] resolved url=%s…', stream_url[:80])
            stream_type = 'hls' if 'm3u8' in protocol else (self.infer_stream_type(stream_url) or 'direct')
            return self._finalize_extracted_stream(stream_url, stream_type, headers, 'yt-dlp')
        except Exception as exc:
            last_error = str(exc)
            logger.debug('[ytdlp] failed for %s: %s', url[:80], exc)
            return DetectionResult(error=last_error, resolver='yt-dlp')

    def _first_segment_url(
        self,
        session: requests.Session,
        text: str,
        base_url: str,
        headers: dict,
    ) -> str | None:
        """
        Return the first .ts segment URL from a playlist.
        If the playlist is a master, fetches the first variant to find a segment.
        """
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        skip_next = False
        for line in lines:
            if line.startswith('#EXT-X-STREAM-INF'):
                skip_next = True
                continue
            if line.startswith('#'):
                continue
            abs_url = line if line.startswith('http') else urljoin(base_url, line)
            if skip_next:
                # It's a variant playlist URL; fetch it to get an actual segment
                skip_next = False
                try:
                    vr = session.get(abs_url, headers=headers, timeout=self.TIMEOUT)
                    if vr.ok and '#EXTM3U' in vr.text:
                        return self._first_segment_url(session, vr.text, abs_url, headers)
                except Exception:
                    pass
                return None
            return abs_url
        return None

    @staticmethod
    def _ytdlp_log_opts(prefix: str) -> dict:
        """Logging-related ydl_opts: full trace when FC_YTDLP_VERBOSE is set,
        otherwise the usual quiet defaults."""
        if _ytdlp_verbose_enabled():
            return {'verbose': True, 'logger': _YtdlpLogger(prefix)}
        return {'quiet': True, 'no_warnings': True}

    @staticmethod
    def _info_has_pot(info) -> bool:
        """Heuristic: did yt-dlp attach a PO token to the chosen format(s)?
        GVS-bound URLs carry the token as a `pot=` query param (progressive) or a
        `/pot/<token>/` path segment (HLS manifests). Used only as a log signal."""
        try:
            urls: list[str] = []
            for fmt in info.get('requested_formats') or []:
                if isinstance(fmt, dict) and fmt.get('url'):
                    urls.append(str(fmt['url']))
            for key in ('url', 'manifest_url'):
                if info.get(key):
                    urls.append(str(info[key]))
            return any(('pot=' in u) or ('/pot/' in u) for u in urls)
        except Exception:
            return False

    def _resolve_youtube(self, url: str) -> DetectionResult:
        """
        Extract a playable stream URL from a YouTube page using yt-dlp.
        Tries multiple player clients in order; prefers HLS (m3u8) formats.
        YouTube URLs expire, so callers should set redetect_on_play=True.
        """
        try:
            import yt_dlp
        except ImportError:
            return DetectionResult(
                is_youtube=True,
                error='yt-dlp is not installed — rebuild the container to enable YouTube support',
                resolver='yt-dlp',
            )

        url = _youtube_live_url(url)
        last_error = 'Extraction failed'
        # Remember the first client that returned only a throttled (n-param
        # unsolved) URL. If no client yields a clean URL we report a specific
        # reason instead of swallowing it as a bare "extraction failed".
        throttled_client: str | None = None

        for client in _yt_client_order():
            try:
                ydl_opts = {
                    'skip_download': True,
                    # Prefer combined HLS (covers m3u8, m3u8_native, etc.), fall back to best
                    'format': 'best[protocol~=m3u8]/best',
                    # Use Node (installed via NodeSource, >= v22) to solve YouTube's
                    # n-signature JS challenge. yt-dlp's EJS engine does not enable node
                    # by default, so we name it explicitly; the distro's older node is
                    # rejected as "unsupported", which is why the image pins Node 24.
                    'js_runtimes': {'node': {'exe': 'node'}},
                    'extractor_args': {
                        'youtube': {
                            'player_client': [client],
                            # Accept formats that lack a PO token (we don't run a PO-token
                            # provider — the JS runtime alone is what unblocks these streams).
                            'formats': ['missing_pot'],
                            # Skip the player config + webpage requests — fewer bot-trigger
                            # requests; not needed since we don't bind a PO token. android_vr
                            # is the exception: skipping the webpage fetch there trips
                            # YouTube's "Sign in to confirm you're not a bot" check, so it
                            # still needs that request to establish a visitor context.
                            'player_skip': ['configs'] if client == 'android_vr' else ['configs', 'webpage'],
                            'skip': ['dash', 'translated_subs'],
                        }
                    },
                }
                ydl_opts.update(_YTDLP_NO_PLAYLIST_OPTS)
                ydl_opts.update(self._ytdlp_log_opts(f'[yt-dlp:{client}]'))
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(url, download=False)

                if not info:
                    logger.debug('[youtube] client=%s returned no info', client)
                    continue

                if info.get('_type') in ('playlist', 'multi_video'):
                    logger.info('[youtube] %s is a playlist, not a live stream', url[:80])
                    return DetectionResult(
                        error=_YOUTUBE_NOT_LIVE_ERROR, is_youtube=True, resolver='yt-dlp',
                    )

                # Custom channels pass a live stream through; an upload (or an
                # ended livestream) only yields one progressive file, which
                # clients choke on as a channel (issue #93).  Same answer from
                # every client, so stop here.
                live_status = info.get('live_status')
                if live_status in ('not_live', 'was_live', 'post_live'):
                    logger.info('[youtube] %s is not live (live_status=%s)', url[:80], live_status)
                    return DetectionResult(
                        error=_YOUTUBE_NOT_LIVE_ERROR,
                        is_youtube=True,
                        resolver='yt-dlp',
                    )

                headers = self._extract_http_headers(info)
                protocol = str(info.get('protocol') or '')
                # Prefer manifest_url for m3u8 protocols (HLS playlist), else url
                if 'm3u8' in protocol:
                    stream_url = info.get('manifest_url') or info.get('url')
                else:
                    stream_url = info.get('url') or info.get('manifest_url')

                if not stream_url or not str(stream_url).startswith('http'):
                    last_error = self._yt_dlp_no_stream_error(info, last_error)
                    logger.debug('[youtube] client=%s no playable url (%s)', client, last_error)
                    continue

                stream_url = str(stream_url)
                pot_used = self._info_has_pot(info)
                stream_type = 'hls' if 'm3u8' in protocol else (self.infer_stream_type(stream_url) or 'direct')

                if not self._yt_n_ok(stream_url):
                    logger.info(
                        '[youtube] client=%s n-param unsolved (throttled), pot=%s',
                        client, pot_used,
                    )
                    last_error = 'Extracted URL appears throttled (n parameter unsolved)'
                    if throttled_client is None:
                        throttled_client = client
                    continue

                logger.info(
                    '[youtube] resolved via client=%s pot=%s type=%s url=%s…',
                    client, pot_used, stream_type, stream_url[:80],
                )
                _yt_note_resolve(stream_url, client)
                return self._finalize_extracted_stream(
                    stream_url,
                    stream_type,
                    headers,
                    'yt-dlp',
                    is_youtube=True,
                )
            except Exception as exc:
                last_error = str(exc)
                logger.debug('[youtube] client=%s failed: %s', client, exc)
                # About the channel, not the client: the others say the same.
                if 'channel is not currently live' in last_error:
                    logger.info('[youtube] %s: channel is not live', url[:80])
                    return DetectionResult(
                        error="This YouTube channel isn't live right now. Custom channels need a live stream.",
                        is_youtube=True,
                        resolver='yt-dlp',
                    )
                continue

        # Every client either failed or returned only throttled URLs. We don't
        # serve the throttled URL (callers gate on success, and throttled
        # googlevideo URLs are bandwidth-limited) — it's tracked only so we can
        # report a specific reason instead of a bare "extraction failed".
        if throttled_client is not None:
            logger.warning(
                '[youtube] all clients throttled for %s (first throttled client=%s)',
                url[:80], throttled_client,
            )
            return DetectionResult(
                error=(
                    'YouTube returned only throttled formats (n parameter unsolved) — the JS '
                    'challenge could not be solved. Ensure a supported JS runtime (Node >= 22) '
                    'is installed.'
                ),
                is_youtube=True,
                resolver='yt-dlp',
            )

        logger.warning('[youtube] extraction failed for %s: %s', url[:80], last_error)
        return DetectionResult(is_youtube=True, error=f'YouTube extraction failed: {last_error}', resolver='yt-dlp')

    @staticmethod
    def _yt_n_ok(url: str) -> bool:
        """Return False if the YouTube n parameter looks unsolved (throttled)."""
        from urllib.parse import urlparse, parse_qs
        qs = parse_qs(urlparse(url).query)
        n_vals = qs.get('n', [])
        if not n_vals:
            return True  # no n param — not a throttled CDN URL
        return len(n_vals[0]) <= 20  # short = solved, long = failed

    @staticmethod
    def _segment_ok(session: requests.Session, seg_url: str, headers: dict) -> bool:
        try:
            r = session.get(
                seg_url,
                headers={**headers, 'Range': 'bytes=0-2047'},
                timeout=10,
                stream=True,
            )
            r.close()
            return r.status_code in (200, 206)
        except Exception:
            return False
