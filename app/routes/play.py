"""
/play/<source>/<channel_id>.m3u8

Resolves the real stream URL at request time and issues a 302 redirect.
If the resolved manifest contains DRM (SAMPLE-AES or AES-128), the channel
is automatically marked is_active=False so it drops out of M3U/EPG output.
It remains visible in the admin channels page so users can see what was
disabled and manually re-enable if desired.
"""
import base64
import hashlib
import hmac
import json
import logging
import posixpath
import re
import secrets
import threading
import time as _time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote as _url_quote, unquote, urljoin, urlsplit, urlunsplit, parse_qs as _parse_qs

import requests as _requests
from werkzeug.exceptions import HTTPException

from flask import Blueprint, redirect, abort, request, Response, render_template, g, stream_with_context, current_app, jsonify
from app.config_store import persist_source_config_updates, persist_source_cache_updates, load_source_cache
from ..hls import inspect_hls_drm, parse_stream_info, relay_host_ok, rewrite_playlist, with_segment_extension
from ..log_numbers import log_numbers
from ..models import Channel, Source
from ..url import public_base_url
from ..scrapers import registry
from ..scrapers.playlist import is_playlist_source, redact_url as _redact_url
from .custom_proxy import (
    _absolutize_hls_manifest,
    _custom_proxy_headers,
    _log_custom_play_path,
    _redetect_custom_stream_with_info,
    _url_is_hls,
    configure_custom_proxy,
    custom_proxy_bp,
)
from .directv_proxy import (
    _directv_activate_identity,
    _directv_device_session_id,
    _directv_error_requires_reauth,
    _fetch_prismcast_with_retry,
    _directv_identity_cache_key,
    _directv_identity_ttl,
    _directv_response,
    _directv_trigger_reauth,
    configure_directv_proxy,
    directv_proxy_bp,
)
from .fox_tve_proxy import (
    _FOX_TVE_PROXY_REQUIRED_CHANNELS,
    configure_fox_tve_proxy,
    fox_tve_proxy_bp,
)
from .paramount_proxy import configure_paramount_proxy, paramount_proxy_bp
from .plex_proxy import plex_proxy_bp, playlist_url as _plex_playlist_url
from .free_networks_proxy import configure_free_networks_proxy, free_networks_proxy_bp, needs_proxy as _free_networks_needs_proxy
from .warner_proxy import configure_warner_proxy, warner_proxy_bp


from ..scrapers.cspan import (
    CDN_HEADERS as _CSPAN_CDN_HEADERS,
    CDN_HOST_SUFFIX as _CSPAN_CDN_HOST_SUFFIX,
    STALE_VOD_MINUTES as _CSPAN_STALE_VOD_MINUTES,
    pick_best_variant as _cspan_pick_best_variant,
    build_live_window as _cspan_build_live_window,
    rewrite_media_playlist as _cspan_rewrite_media_playlist,
    latest_program_date_time as _cspan_latest_program_date_time,
    CSpanScraper,
)

# Persistent session for C-SPAN segment/manifest fetches. Carries the Referer
# the segment CDN (m3u8-l2.c-spanvideo.org) requires; reuses TCP/TLS across the
# ~6s manifest poll interval.
_CSPAN_PROXY_SESSION = _requests.Session()
_CSPAN_PROXY_SESSION.headers.update(_CSPAN_CDN_HEADERS)


from ..scrapers.amazon_prime_free import AMAZON_DRM_SOURCES
from ..scrapers.base import StreamDeadError
from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError
from .tasks import trigger_channel_auto_disable

logger = logging.getLogger(__name__)

play_bp = Blueprint('play', __name__)


@play_bp.url_value_preprocessor
def _folded_source_urls(endpoint, values):
    """/play/<old source>/<id>... from before Adult Swim, Bally Sports Live and
    Hallmark became Free Networks networks (cached M3Us, saved links) plays the
    moved channel: free_networks/<old source>.<id> (app/folded_sources.py)."""
    if values and 'source_name' in values and 'channel_id' in values:
        from ..folded_sources import legacy_play_target
        target = legacy_play_target(values['source_name'], values['channel_id'])
        if target:
            values['source_name'], values['channel_id'] = target

_BROWSER_UA = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
    'AppleWebKit/537.36 (KHTML, like Gecko) '
    'Chrome/145.0.0.0 Safari/537.36'
)


def _gone_response() -> Response:
    """410 for a confirmed-dead channel (which is also being auto-disabled).
    Tells clients the resource is permanently gone so they stop retrying.
    no-store, because a channel can come back (re-enabled after a new sign-in)
    and browsers otherwise cache a 410 indefinitely, as PrismCast's Chrome did."""
    return Response(
        'Channel is no longer available.\n',
        status=410,
        mimetype='text/plain',
        headers={'Cache-Control': 'no-store'},
    )


def channel_for_keyed_id(channel_id: int) -> Channel:
    """The channel a bridge playlist URL (/play/capture|charon|prismcast/<id>,
    /watch/<id>) means. Row ids are reused, since the channels table has no
    AUTOINCREMENT, so playlists also carry ?src=<source>&scid=<source_channel_id>
    &r=<row birth> (m3u._channel_key_query). When the id's row is now another
    channel, the key finds the right one. When the key finds nothing but the id's
    row has the same birth, it's the same row with its source_channel_id (or source
    name) changed in place, e.g. rehome_by_guide_key, so that row is used. Otherwise
    410. URLs without the key (older playlists, internal redirects, channels with
    no source_channel_id) go by id as before."""
    from ..generators.m3u import row_birth
    src = (request.args.get('src') or '').strip()
    scid = request.args.get('scid') or ''
    birth = (request.args.get('r') or '').strip()
    channel = Channel.query.get(channel_id)
    if not src or not scid:
        if channel is None:
            abort(404)
        return channel
    if (channel is not None and channel.source_channel_id == scid
            and channel.source and channel.source.name == src):
        return channel
    # A matching birth is the same row, whatever its key is now. Check it before
    # the key: a row re-keyed in place may see its old scid taken by a newer row.
    if channel is not None and birth and row_birth(channel) == birth:
        logger.info('[play] channel id %s was re-keyed in place (%s:%s -> %s:%s); using it',
                    channel_id, src, scid[:60],
                    channel.source.name if channel.source else '-', (channel.source_channel_id or '')[:60])
        return channel
    keyed = (Channel.query.join(Source)
             .filter(Source.name == src, Channel.source_channel_id == scid)
             .first())
    if keyed is not None:
        logger.warning('[play] channel id %s no longer matches its playlist key %s:%s; using channel id %s',
                       channel_id, src, scid[:60], keyed.id)
        return keyed
    logger.warning('[play] channel id %s no longer matches its playlist key %s:%s, and that channel is gone',
                   channel_id, src, scid[:60])
    abort(_gone_response())


def _channel_is_retired(channel: Channel) -> bool:
    deadline = getattr(channel, 'retire_at', None)
    if deadline is None:
        return False
    if deadline.tzinfo is None:
        deadline = deadline.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) >= deadline


def _unavailable_response(reason: str | None = None) -> Response:
    """503 + Retry-After for a transient upstream failure (timeout, CDN hiccup,
    expired token). Well-behaved clients back off and retry instead of hammering
    or giving up permanently. `reason` (a resolve error) goes out as
    X-FastChannels-Error so the admin player can say why."""
    headers = {'Retry-After': '30'}
    if reason:
        headers['X-FastChannels-Error'] = _error_header(reason)
    return Response(
        'Stream temporarily unavailable.\n',
        status=503,
        mimetype='text/plain',
        headers=headers,
    )


def _error_header(reason: str) -> str:
    """A resolve error made safe for a response header: URLs cut to their host
    (paths and queries can carry tokens), one line, ASCII, capped."""
    text = re.sub(r'https?://\S+', lambda m: _redact_url(m.group(0)).replace('\u2026', '...'), str(reason))
    text = ' '.join(text.split())
    return text.encode('ascii', 'replace').decode('ascii')[:300]

def _stream_upstream_response(
    upstream: _requests.Response,
    *,
    status: int = 200,
    content_type: str | None = None,
    headers: dict | None = None,
    label: str = 'upstream',
) -> Response:
    request_id = getattr(g, 'request_id', '-')
    upstream_status = upstream.status_code
    bytes_sent = 0

    def generate():
        nonlocal bytes_sent
        try:
            for chunk in upstream.iter_content(chunk_size=64 * 1024):
                if chunk:
                    bytes_sent += len(chunk)
                    yield chunk
        except _requests.RequestException as exc:
            _record_proxy_failure(
                label=label,
                request_id=request_id,
                upstream_status=upstream_status,
                bytes_sent=bytes_sent,
                error=exc,
            )
            logger.warning(
                '[%s] stream interrupted request_id=%s upstream_status=%s bytes=%s: %s',
                label, request_id, upstream_status, bytes_sent, exc,
            )
        except Exception as exc:
            _record_proxy_failure(
                label=label,
                request_id=request_id,
                upstream_status=upstream_status,
                bytes_sent=bytes_sent,
                error=type(exc).__name__,
            )
            logger.exception(
                '[%s] stream failed request_id=%s upstream_status=%s bytes=%s',
                label, request_id, upstream_status, bytes_sent,
            )
        finally:
            upstream.close()
            logger.debug(
                '[%s] stream closed request_id=%s upstream_status=%s bytes=%s',
                label, request_id, upstream_status, bytes_sent,
            )

    response = Response(
        stream_with_context(generate()),
        status=status,
        content_type=content_type,
        headers=headers or {},
    )
    response.call_on_close(upstream.close)
    return response


configure_custom_proxy(
    unavailable_response=_unavailable_response,
    stream_upstream_response=_stream_upstream_response,
)
play_bp.register_blueprint(custom_proxy_bp)
configure_directv_proxy(
    unavailable_response=_unavailable_response,
    stream_upstream_response=_stream_upstream_response,
)
play_bp.register_blueprint(directv_proxy_bp)


_PROXY_FAILURE_REDIS = None


def _proxy_failure_redis():
    global _PROXY_FAILURE_REDIS
    if _PROXY_FAILURE_REDIS is not None:
        return _PROXY_FAILURE_REDIS
    try:
        import redis as _redis
        _PROXY_FAILURE_REDIS = _redis.from_url(
            current_app.config['REDIS_URL'],
            socket_connect_timeout=1,
            socket_timeout=1,
        )
    except Exception:
        _PROXY_FAILURE_REDIS = False
    return _PROXY_FAILURE_REDIS


def _record_proxy_failure(
    *,
    label: str,
    request_id: str,
    upstream_status: int,
    bytes_sent: int,
    error: str,
) -> None:
    rdb = _proxy_failure_redis()
    if not rdb:
        return
    try:
        event = json.dumps({
            'timestamp': _time.time(),
            'label': label,
            'request_id': request_id,
            'upstream_status': upstream_status,
            'bytes': bytes_sent,
            'error': str(error)[:240],
        })
        key = 'fc:proxy:failures'
        rdb.lpush(key, event)
        rdb.ltrim(key, 0, 49)
        rdb.expire(key, 900)
    except Exception:
        pass


def get_recent_proxy_failures(since: float | None = None) -> list[dict]:
    rdb = _proxy_failure_redis()
    if not rdb:
        return []
    try:
        events = []
        for raw in rdb.lrange('fc:proxy:failures', 0, 49):
            event = json.loads(raw)
            if since is not None and float(event.get('timestamp', 0)) < since:
                continue
            events.append(event)
        return events
    except Exception:
        return []


# DASH manifest requests can repeat for as long as someone watches, so their [play]
# line is written once per start. These routes resolve on their own instead of
# going through play(), which writes it for the rest.
_UNLOGGED_DASH_ENDPOINTS = frozenset('play.' + name for name in (
    'amazon_dash_proxy', 'roku_dash_proxy', 'spectrum_dash_proxy', 'hulu_live_dash',
    'dazn_tve_dash', 'fubo_dash_proxy', 'philo_dash_proxy', 'sling_dash_proxy',
    'vidaa_dash_proxy', 'pbs_dash_proxy', 'nbc_tve_dash_proxy',
))
_DASH_TUNE_QUIET_SECONDS = 30


def _new_dash_tune(source_name: str, raw_id: str, client_ip: str) -> bool:
    """True when this client hasn't asked for this manifest in the last 30 s."""
    rdb = _watch_debug_redis()
    if not rdb:
        return True    # no Redis: better a repeated line than none
    key = f'play_tune:{source_name}:{raw_id}:{client_ip}'
    try:
        if rdb.set(key, 1, nx=True, ex=_DASH_TUNE_QUIET_SECONDS):
            return True
        rdb.expire(key, _DASH_TUNE_QUIET_SECONDS)
        return False
    except Exception:
        return True


@play_bp.before_request
def _note_stream_request() -> None:
    """Lets the bridge watchdog tell a stick that never asked for its stream."""
    if not request.path.endswith(('.mpd', '.m3u8')):
        return
    from ..stick_network import note_stream_request
    rdb = _watch_debug_redis()
    if rdb:
        note_stream_request(rdb, request.path, request.headers.get('User-Agent') or '')


@play_bp.before_request
def _log_dash_tune() -> None:
    """The [play] line for those routes: once when a client starts a channel, then
    nothing while its requests keep coming."""
    if request.endpoint not in _UNLOGGED_DASH_ENDPOINTS:
        return
    source_name = request.path.split('/')[2]
    raw_id = unquote(request.view_args['channel_id'])
    client_ip = _client_ip()
    if not _new_dash_tune(source_name, raw_id, client_ip):
        return
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == raw_id)
        .first()
    )
    if channel:    # an unknown channel is the route's 404
        logger.info('[play] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s',
                    getattr(g, 'request_id', '-'), client_ip, source_name, raw_id, channel.name)


def _client_ip() -> str:
    forwarded = (request.headers.get('X-Forwarded-For') or '').strip()
    if forwarded:
        return forwarded.split(',', 1)[0].strip()
    real_ip = (request.headers.get('X-Real-IP') or '').strip()
    if real_ip:
        return real_ip
    return request.remote_addr or 'unknown'


_ADB_ADDRESS_RE = re.compile(r'^[A-Za-z0-9.\-]{1,255}(?::\d{1,5})?$')


def _fc_player_adb_override(raw: str | None) -> str | None:
    """Per-request adb target supplied by ah4c's bmitune.sh as ?adb=<tunerip>.

    When one FastChannels install fronts multiple ah4c tuners, each wired to its own
    streaming stick, ah4c is the tuner manager: it allocates a tuner per tune and
    passes that stick's adb address into bmitune.sh. FastChannels does the `am start`
    server-side, so it has to be told which stick to hit. We trust the well-formed
    host[:port] ah4c hands us (it's already trusted on the LAN); anything malformed or
    absent falls back to the single configured fc_player_bridge_adb_address.
    """
    raw = (raw or '').strip()
    if not raw:
        return None
    if not _ADB_ADDRESS_RE.match(raw):
        logger.warning('[fc-player] ignoring malformed ?adb= override: %r', raw)
        return None
    return raw


def _stream_info_summary(si: dict | None) -> tuple:
    """Comparable tuple of the badge-relevant fields of a stream_info dict.
    Used to skip a DB write when only volatile fields (per-session variant
    bandwidths/ordering) changed but the displayed resolution/codec did not."""
    si = si or {}
    return (
        si.get('max_resolution'), si.get('max_height'), si.get('video_codec'),
        bool(si.get('has_4k')), bool(si.get('has_hd')), bool(si.get('resolution_estimated')),
    )


def _refresh_stream_info_async(app, channel_id: int, current_stream_info: dict | None, master_text: str) -> None:
    """Parse stream_info from an already-fetched HLS master playlist and persist it
    on a background thread when the displayed resolution/codec summary changed.

    Used by the manifest-proxy endpoints (stirr/…), which fetch the master server-side
    on every poll. The summary guard means a watched channel is written at most once
    per actual resolution change — the per-poll DB read uses the caller's already-loaded
    `current_stream_info`, so a steady stream does no DB work at all after the first write.
    """
    new_info = parse_stream_info(master_text)
    if not new_info:
        return
    if _stream_info_summary(current_stream_info) == _stream_info_summary(new_info):
        return

    def _persist():
        with app.app_context():
            try:
                from ..extensions import db
                ch = db.session.get(Channel, channel_id)
                # Re-check under the fresh row to avoid a redundant write if another
                # worker/thread already refreshed it between the guard and here.
                if ch is not None and (
                    _stream_info_summary(ch.stream_info) != _stream_info_summary(new_info)
                ):
                    ch.stream_info = new_info
                    db.session.commit()
                    logger.debug('[play] refreshed stream_info for channel %s: %s',
                                 channel_id, new_info.get('max_resolution') or '?')
            except Exception as exc:
                from ..extensions import db
                db.session.rollback()
                logger.debug('[play] stream_info refresh failed for channel %s: %s', channel_id, exc)

    threading.Thread(target=_persist, daemon=True).start()


configure_fox_tve_proxy(
    unavailable_response=_unavailable_response,
    refresh_stream_info_async=_refresh_stream_info_async,
)
play_bp.register_blueprint(fox_tve_proxy_bp)
configure_paramount_proxy(
    unavailable_response=_unavailable_response,
    gone_response=_gone_response,
    refresh_stream_info_async=_refresh_stream_info_async,
    channel_is_retired=_channel_is_retired,
)
play_bp.register_blueprint(paramount_proxy_bp)
play_bp.register_blueprint(plex_proxy_bp)
configure_free_networks_proxy(
    unavailable_response=_unavailable_response,
    gone_response=_gone_response,
    refresh_stream_info_async=_refresh_stream_info_async,
    channel_is_retired=_channel_is_retired,
)
play_bp.register_blueprint(free_networks_proxy_bp)
configure_warner_proxy(
    unavailable_response=_unavailable_response,
    gone_response=_gone_response,
    refresh_stream_info_async=_refresh_stream_info_async,
    channel_is_retired=_channel_is_retired,
)
play_bp.register_blueprint(warner_proxy_bp)


def _check_manifest(url: str, session) -> tuple[str | None, dict | None]:
    """
    Fetch the HLS manifest at url and return (reason, stream_info):
      reason       — a disable reason string if the stream is unplayable, else None.
                     'Unauthorized' on 401 so callers can handle expired tokens.
                     None on any fetch error (fail open — don't disable on hiccups).
      stream_info  — parsed master-playlist variant stats (resolution/codec) when
                     `url` resolved to a master playlist, else None. Lets the caller
                     refresh the resolution badge for free off this same fetch.
    """
    stream_info = None
    try:
        from urllib.parse import urljoin
        r = session.get(url, timeout=8)
        if r.status_code == 401:
            return 'Unauthorized', None
        if r.status_code != 200:
            return None, None
        text = r.text

        # EXT-X-KEY and EXT-X-PLAYLIST-TYPE only appear in media playlists,
        # not master playlists. If we landed on a master, parse stream_info from
        # it (before drilling in) then fetch the first variant for the DRM/VOD check.
        if '#EXT-X-STREAM-INF' in text:
            stream_info = parse_stream_info(text)
            for line in text.splitlines():
                line = line.strip()
                if line and not line.startswith('#'):
                    try:
                        rv = session.get(urljoin(url, line), timeout=8)
                        if rv.status_code == 200:
                            text = rv.text
                    except Exception:
                        pass
                    break

        if '#EXT-X-PLAYLIST-TYPE:VOD' in text and '#EXT-X-ENDLIST' in text:
            logger.info('[play] finished VOD playlist in manifest: %s', _redact_url(url))
            return 'VOD', stream_info

        drm = inspect_hls_drm(text)
        if drm:
            logger.info('[play] DRM detected (%s) in manifest: %s', drm['drm_type'], _redact_url(url))
            return 'DRM', stream_info
    except Exception as e:
        logger.debug('[play] manifest check fetch failed (ignoring): %s', e)
    return None, stream_info


@play_bp.route('/play/<source_name>/<channel_id>.m3u')
def play_vlc(source_name: str, channel_id: str):
    """Return a tiny M3U playlist so VLC (or any media player) can open the stream directly."""
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    base_url = request.host_url.rstrip('/')
    stream_url = f'{base_url}/play/{source_name}/{channel_id}.m3u8'
    playlist = f'#EXTM3U\n#EXTINF:-1,{channel.name}\n{stream_url}\n'
    return Response(
        playlist,
        mimetype='audio/x-mpegurl',
        headers={'Content-Disposition': f'attachment; filename="{channel_id}.m3u"'},
    )


_PRIVATE_IP_RE = re.compile(
    r'^(localhost|127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|::1|0\.0\.0\.0)',
    re.IGNORECASE,
)


def _host_in_cdn_suffix(host: str, suffix: str) -> bool:
    """True only if ``host`` is exactly ``suffix`` or a real subdomain of it.

    A bare ``host.endswith(suffix)`` matches attacker-registrable siblings like
    ``xc-spanvideo.org`` for the suffix ``c-spanvideo.org`` (no label boundary),
    which turns the segment proxy into an SSRF/open relay. Anchor on a leading
    dot so only the domain and its subdomains pass.
    """
    host = host.lower()
    suffix = suffix.lower()
    return host == suffix or host.endswith('.' + suffix)



_BEIN_WINDOW = 200  # segments kept: 10 minutes of 3 s


def _trim_media_playlist(text: str, keep: int = _BEIN_WINDOW) -> str:
    """The last `keep` segments of a live media playlist. beIN's carry hours of
    them (4800, 1.4 MB each), reloaded every 3 s for video, audio and subtitles."""
    header, segments, tags = [], [], []
    for line in text.splitlines():
        if not line.strip():
            continue
        if not line.startswith('#'):
            segments.append(tags + [line])
            tags = []
        elif segments or tags or line.startswith(('#EXTINF', '#EXT-X-PROGRAM-DATE-TIME', '#EXT-X-DISCONTINUITY:')):
            tags.append(line)
        else:
            header.append(line)
    # Delta updates aren't served from the trimmed list, so don't offer them.
    header = [re.sub(r',?CAN-SKIP-UNTIL=[0-9.]+', '', line) for line in header]
    dropped, kept = segments[:-keep], segments[-keep:]
    if dropped:
        for i, line in enumerate(header):
            if line.startswith('#EXT-X-MEDIA-SEQUENCE:'):
                header[i] = f'#EXT-X-MEDIA-SEQUENCE:{int(line.split(":", 1)[1]) + len(dropped)}'
        gone = [line for segment in dropped for line in segment]
        cuts = gone.count('#EXT-X-DISCONTINUITY')
        if cuts:
            old = next((l for l in header if l.startswith('#EXT-X-DISCONTINUITY-SEQUENCE:')), None)
            base = int(old.split(':', 1)[1]) if old else 0
            header = [l for l in header if l != old] + [f'#EXT-X-DISCONTINUITY-SEQUENCE:{base + cuts}']
        new_map = next((l for l in reversed(gone) if l.startswith('#EXT-X-MAP:')), None)
        if new_map:
            header = [l for l in header if not l.startswith('#EXT-X-MAP:')] + [new_map]
    return '\n'.join(header + [line for segment in kept for line in segment] + tags) + '\n'


def _bein_fetch(url: str) -> _requests.Response:
    """A dropped read from the CDN must not reach the player as a 503: FFmpeg
    ends the recording on one."""
    for attempt in range(3):
        try:
            r = _requests.get(url, timeout=10)
            if r.status_code < 500 or attempt == 2:
                r.raise_for_status()
                return r
        except (_requests.ConnectionError, _requests.Timeout, _requests.exceptions.ChunkedEncodingError):
            if attempt == 2:
                raise
        _time.sleep(0.5)


def _bein_playlist(channel_id: str, variant: str | None):
    """beIN's Vimeo CDN address stops working (403) about an hour after it is
    issued, so its playlists come through here: each reload uses a current
    address (resolve() renews it). Segments load straight from the CDN."""
    from urllib.parse import unquote as _unquote, urljoin

    channel = (Channel.query.join(Source)
               .filter(Source.name == 'bein_connect', Channel.source_channel_id == _unquote(channel_id))
               .first())
    scraper_cls = registry.get('bein_connect')
    if not channel or not scraper_cls:
        abort(404)
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except Exception as e:  # noqa: BLE001
        # Requests exceptions can carry a signed URL; log only their type.
        detail = type(e).__name__
        if not isinstance(e, _requests.RequestException):
            detail = f'{detail}: {_error_header(str(e))}'
        logger.warning('[bein-proxy] resolve failed for %s: %s', channel.source_channel_id, detail)
        return _unavailable_response(str(e))
    finally:
        for pending, persist in ((scraper._pending_config_updates, persist_source_config_updates),
                                 (scraper._pending_cache_updates, persist_source_cache_updates)):
            if pending:
                try:
                    persist(channel.source_id, pending, wait=False)
                except Exception as e:  # noqa: BLE001
                    db.session.rollback()
                    logger.warning('[bein-proxy] failed to persist: %s', e)

    url = urljoin(master_url, variant) if variant else master_url
    # The variant comes from the client: stay on the stream's own CDN host.
    if urlsplit(url).scheme != 'https' or urlsplit(url).netloc != urlsplit(master_url).netloc:
        abort(400)
    try:
        r = _bein_fetch(url)
    except Exception as e:  # noqa: BLE001
        # Requests exceptions can carry the signed URL; log only its type.
        logger.warning('[bein-proxy] playlist fetch failed for %s: %s', channel.source_channel_id, type(e).__name__)
        return _unavailable_response()

    # The admin player (?browser=1) can't load from the CDN itself; DVR clients do.
    browser = request.args.get('browser') == '1'
    relay = (_browser_relay_mapper('bein_connect', _url_quote(channel.source_channel_id, safe=''), scraper_cls)
             if browser else None)
    if variant:
        return _browser_playlist_response(rewrite_playlist(_trim_media_playlist(r.text), r.url, relay))
    # Master: send each variant back here, named relative to the master so the
    # name stays valid when the address (and the token in its path) changes.
    base = f'/play/bein_connect/{_url_quote(channel.source_channel_id, safe="")}/variant.m3u8?v='
    root = urljoin(master_url, '/')
    master_dir = urlsplit(urljoin(master_url, '.')).path

    def to_variant(absolute: str, kind: str) -> str:
        if not absolute.startswith(root):
            return absolute
        rel = posixpath.relpath(urlsplit(absolute).path, master_dir)
        return request.host_url.rstrip('/') + base + _url_quote(rel, safe='') + ('&browser=1' if browser else '')

    return _browser_playlist_response(rewrite_playlist(r.text, master_url, to_variant))


@play_bp.route('/play/bein_connect/<channel_id>/proxy.m3u8')
def bein_master_proxy(channel_id: str):
    return _bein_playlist(channel_id, None)


@play_bp.route('/play/bein_connect/<channel_id>/variant.m3u8')
def bein_variant_proxy(channel_id: str):
    variant = request.args.get('v', '')
    if not variant:
        abort(400)
    return _bein_playlist(channel_id, variant)


@play_bp.route('/play/cspan/segment')
def cspan_segment_proxy():
    """
    Segment proxy for C-SPAN's media CDN (m3u8-l2.c-spanvideo.org), which 403s
    any request lacking `Referer: https://www.c-span.org/`. Segment URLs come
    from manifests we already fetched from C-SPAN's own hosts, so we only guard
    HTTPS + host suffix + private IPs against SSRF.
    """
    from urllib.parse import urlsplit, unquote as _unquote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if not _host_in_cdn_suffix(host, _CSPAN_CDN_HOST_SUFFIX):
        logger.warning('[cspan-seg] blocked non-C-SPAN host: %s', host)
        abort(403)
    if _PRIVATE_IP_RE.match(host):
        abort(403)
    try:
        # allow_redirects=False: the host allowlist only vets the original URL,
        # so a 3xx to an internal address would otherwise bypass it (SSRF).
        r = _CSPAN_PROXY_SESSION.get(url, timeout=(5, 30), stream=True, allow_redirects=False)
        if r.status_code != 200:
            abort(r.status_code)
        return _stream_upstream_response(
            r,
            status=200,
            content_type=r.headers.get('Content-Type', 'video/MP2T'),
            headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'},
            label='cspan-seg-proxy',
        )
    except _requests.RequestException as e:
        # Narrow to request errors so the abort(r.status_code) above (a werkzeug
        # HTTPException, itself an Exception) propagates the real CDN status
        # instead of being masked as 502 — a rolled-segment 404 / Referer 403
        # should surface as-is for logging and client backoff.
        logger.warning('[cspan-seg] fetch failed for %s: %s', url[:80], e)
        abort(502)






@play_bp.route('/play/cspan/<channel_id>/proxy.m3u8')
def cspan_manifest_proxy(channel_id: str):
    """
    Manifest proxy for C-SPAN floor feeds.

    Resolves the live event's master (via the scraper's cached /congress/ scrape),
    picks the best variant, fetches its media playlist, and rewrites segment URLs
    to go through cspan_segment_proxy (which adds the required Referer). Manifests
    are on an open host, but segments are Referer-gated, so the client can't fetch
    them directly.
    """
    from urllib.parse import urlsplit, unquote as _unquote, quote as _quote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'cspan', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper = CSpanScraper(config=channel.source.config or {})

    def _fetch_live(force: bool):
        """Resolve → master → best variant. Returns ((variant_r, master_r), None)
        on success, or (None, reason) where reason is 'gone' (nothing live now),
        'dead' (event manifest 403'd — a floor session rolled to a new Part), or
        'error'."""
        try:
            m_url = scraper.resolve(channel.stream_url, force=force)
        except Exception as e:
            logger.warning('[cspan-proxy] resolve failed for %s: %s', raw_id, e)
            return None, 'error'
        if not m_url or not m_url.startswith('http'):
            return None, 'gone'
        # The master URL comes from a scraped /congress page (data-videofile).
        # Vet its host against the C-SPAN CDN allowlist before fetching it
        # server-side, so a poisoned/injected page can't turn this into an SSRF.
        m_host = urlsplit(m_url).netloc.split(':')[0].lower()
        if not _host_in_cdn_suffix(m_host, _CSPAN_CDN_HOST_SUFFIX):
            logger.warning('[cspan-proxy] blocked non-C-SPAN master host for %s: %s', raw_id, m_host)
            return None, 'gone'
        try:
            m_r = _CSPAN_PROXY_SESSION.get(m_url, timeout=10)
        except Exception as e:
            logger.warning('[cspan-proxy] master fetch failed for %s: %s', raw_id, e)
            return None, 'error'
        if m_r.status_code != 200:
            return None, 'dead'
        v_url = _cspan_pick_best_variant(m_r.text, m_r.url)
        if v_url:
            try:
                v_r = _CSPAN_PROXY_SESSION.get(v_url, timeout=10)
                v_r.raise_for_status()
            except Exception as e:
                logger.warning('[cspan-proxy] variant fetch failed for %s: %s', raw_id, e)
                return None, 'error'
        elif '#EXTINF' in m_r.text:
            # Some event manifests return a media playlist directly, not a master.
            v_r = m_r
        else:
            return None, 'error'
        return (v_r, m_r), None

    result, reason = _fetch_live(force=False)
    # A dead master (403) means the cached event id 403'd — a floor session rolled
    # to a new Part. Force one fresh discovery (rate-limited in the scraper).
    if reason == 'dead':
        result, reason = _fetch_live(force=True)
    if result is None:
        # 'gone' (recess) / 'dead' / 'error' — all transient, not a dead channel.
        return _unavailable_response()
    variant_r, master_r = result

    # An #EXT-X-ENDLIST means this event has ended (a floor session's Part is done).
    # Prefer a newer LIVE Part if one exists; otherwise fall through and serve the
    # ended session as a finite VOD (below) so the player shows the recorded session
    # rather than failing.
    if '#EXT-X-ENDLIST' in variant_r.text:
        logger.info('[cspan-proxy] %s event ended — checking for a newer live Part', raw_id)
        alt, _alt_reason = _fetch_live(force=True)
        if alt is not None and '#EXT-X-ENDLIST' not in alt[0].text:
            variant_r, master_r = alt

    # Still ended after the recheck above: only serve it as a "just wrapped up"
    # VOD if it's actually recent. /congress/?chamber=<x> has no live/ended
    # signal of its own — it keeps pointing at the last-aired event's manifest
    # long after it ended (observed: still serving a session from the PREVIOUS
    # day) — so without this check a quiet chamber replays a stale clip from the
    # top on every play, which looks like the stream is "stuck on repeat".
    if '#EXT-X-ENDLIST' in variant_r.text:
        last = _cspan_latest_program_date_time(variant_r.text)
        if last is not None:
            age = datetime.now(timezone.utc) - last
            if age > timedelta(minutes=_CSPAN_STALE_VOD_MINUTES):
                logger.info(
                    '[cspan-proxy] %s ended session is stale (last segment %s, %.0fm old) — '
                    'unavailable instead of replaying it',
                    raw_id, last.isoformat(), age.total_seconds() / 60,
                )
                return _unavailable_response()

    # Refresh the resolution/codec badge off the master we just fetched.
    from flask import current_app as _current_app
    _refresh_stream_info_async(
        _current_app._get_current_object(), channel.id, channel.stream_info, master_r.text,
    )

    base_url = request.host_url.rstrip('/')

    def _rewrite_segment(abs_url: str) -> str:
        seg_host = urlsplit(abs_url).netloc.split(':')[0].lower()
        # Route C-SPAN-hosted segments through the Referer-adding proxy; leave
        # anything else (should not occur) direct.
        if _host_in_cdn_suffix(seg_host, _CSPAN_CDN_HOST_SUFFIX):
            return with_segment_extension(
                f'{base_url}/play/cspan/segment?url={_quote(abs_url, safe="")}', abs_url)
        return abs_url

    if '#EXT-X-ENDLIST' in variant_r.text:
        # Ended session → serve the whole thing as a finite VOD (keep ENDLIST) so
        # the player shows the recorded session/slate instead of failing. Keeping
        # ENDLIST is what prevents the stall: the player treats it as VOD, not a
        # live stream waiting on segments that will never come.
        body = _cspan_rewrite_media_playlist(variant_r.text, variant_r.url, _rewrite_segment)
    else:
        # Live session → C-SPAN's EVENT playlist holds the whole session from
        # segment 0, so trim to a sliding window that begins at the live edge.
        body = _cspan_build_live_window(variant_r.text, variant_r.url, _rewrite_segment)

    return Response(
        body,
        mimetype='application/vnd.apple.mpegurl',
        headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'},
    )

@play_bp.route('/play/samsung/<channel_id>/proxy.m3u8')
def samsung_manifest_proxy(channel_id: str):
    """Fetch one Samsung master and make its relative playlist URLs absolute."""
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'samsung', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    if request.args.get('via') != 'play':
        logger.info(
            '[play] request ip=%s source=samsung channel_id=%s channel_name=%s',
            _client_ip(), raw_id, channel.name,
        )

    try:
        r = _requests.get(
            channel.stream_url,
            allow_redirects=True,
            timeout=10,
            headers={'User-Agent': 'okhttp/4.12.0'},
        )
        r.raise_for_status()
    except Exception as e:
        logger.warning('[samsung-proxy] master fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    return Response(
        _absolutize_hls_manifest(r.text, r.url),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/pluto/<channel_id>/proxy.m3u8')
def pluto_manifest_proxy(channel_id: str):
    """
    Manifest proxy for Pluto TV channels.

    Pluto's stitcher CDN only echoes the Origin header back for pluto.tv origins;
    any other origin gets Access-Control-Allow-Origin: http://pluto.tv — a mismatch
    that blocks Shaka Player.  We proxy both the master and variant manifests so the
    browser never sends a cross-origin request to the stitcher CDN directly.
    Segment and AES-key URLs inside variant playlists point to a different CDN
    (siloh-ns1.plutotv.net) that returns Access-Control-Allow-Origin: * and can be
    fetched directly by the browser.
    """
    from urllib.parse import unquote as _unquote, quote as _quote
    import re as _re

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'pluto', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('pluto')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except Exception as e:
        logger.warning('[pluto-proxy] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    if not master_url or not master_url.startswith('http'):
        return _unavailable_response()

    from ..scrapers.pluto import X_FORWARD as _PLUTO_X_FORWARD, BOOT_HEADERS as _PLUTO_BOOT_HEADERS
    _stream_url = channel.stream_url or ''
    _parts = _stream_url[len('pluto://'):].split('/', 1) if _stream_url.startswith('pluto://') else []
    _country = _parts[0] if _parts else 'us_east'
    _master_hdrs = {
        'accept': '*/*',
        'accept-language': 'en-US,en;q=0.9',
        'origin': 'https://pluto.tv',
        'referer': 'https://pluto.tv/',
        'user-agent': _PLUTO_BOOT_HEADERS.get('user-agent', ''),
    }
    if _country in _PLUTO_X_FORWARD:
        _master_hdrs.update(_PLUTO_X_FORWARD[_country])

    try:
        r = _requests.get(master_url, headers=_master_hdrs, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[pluto-proxy] master fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    effective_url = r.url
    base_url = request.host_url.rstrip('/')

    # The region rides along so the variant proxy can send the same
    # X-Forwarded-For: the stitcher decides ads on the variant fetches too (#92).
    _region_qs = f'c={_quote(_country, safe="")}&' if _PLUTO_X_FORWARD.get(_country, {}).get('X-Forwarded-For') else ''

    def _proxy_url(abs_url: str) -> str:
        return f'{base_url}/play/pluto/variant?{_region_qs}url={_quote(abs_url, safe="")}'

    def _abs(rel: str) -> str:
        return rel if rel.startswith('http') else urljoin(effective_url, rel)

    def _rewrite_uri(m):
        return f'URI="{_proxy_url(_abs(m.group(1)))}"'

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            line = _proxy_url(_abs(stripped))
        elif stripped.startswith('#EXT-X-MEDIA') and 'URI=' in stripped:
            line = _re.sub(r'URI="([^"]+)"', _rewrite_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/pluto/variant')
def pluto_variant_proxy():
    """
    Proxy a Pluto TV variant/subtitle/audio playlist through the server so the
    stitcher CDN always sees the server's origin rather than the browser's.
    Segment and AES-key URLs inside the variant are absolute siloh-ns1.plutotv.net
    URLs that return ACAO: * and are fetched directly by the browser.
    """
    from urllib.parse import urlsplit, unquote as _unquote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if not (host.endswith('.pluto.tv') or host.endswith('.plutotv.net')):
        logger.warning('[pluto-variant] blocked non-Pluto host: %s', host)
        abort(403)
    if _PRIVATE_IP_RE.match(host):
        abort(403)
    from ..scrapers.pluto import BOOT_HEADERS as _PLUTO_BOOT_HEADERS, X_FORWARD as _PLUTO_X_FORWARD
    _variant_hdrs = {
        'accept': '*/*',
        'accept-language': 'en-US,en;q=0.9',
        'origin': 'https://pluto.tv',
        'referer': 'https://pluto.tv/',
        'user-agent': _PLUTO_BOOT_HEADERS.get('user-agent', ''),
    }
    # Only known regions; the value never comes from the request itself.
    _xff = _PLUTO_X_FORWARD.get(request.args.get('c', ''), {}).get('X-Forwarded-For')
    if _xff:
        _variant_hdrs['X-Forwarded-For'] = _xff
    try:
        r = _requests.get(url, headers=_variant_hdrs, timeout=10)
        r.raise_for_status()
    except Exception as e:
        # Requests exceptions can include the full URL and its signed JWT.
        logger.warning('[pluto-variant] fetch failed for host %s: %s', host, type(e).__name__)
        abort(502)
    return Response(
        r.content,
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/<source_name>/<channel_id>/proxy.m3u8')
def browser_master_proxy(source_name: str, channel_id: str):
    """
    Same-origin master playlist for sources with browser_master_proxy (Tubi, MLB).

    Shaka follows the 302 from our play route to the CDN with Origin: null (a
    cross-origin redirect). Some CDNs send no CORS header for that origin, or
    Chrome rejects null-origin + wildcard ACAO. Fetching the master server-side
    and returning it from our origin removes the redirect. Every URL in it is
    made absolute, so variants and segments load straight from the CDN with the
    page's real Origin — except on the source's browser_relay_hosts (CDNs that
    refuse that Origin too), whose URLs go through browser_relay below.

    Sources with their own /play/<source>/<id>/proxy.m3u8 route match that
    route first (a static segment outranks <source_name>).
    """
    from urllib.parse import unquote as _unquote

    scraper_cls = registry.get(source_name)
    if not scraper_cls or not getattr(scraper_cls, 'browser_master_proxy', False):
        abort(404)
    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper = scraper_cls(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except Exception as e:
        logger.warning('[browser-proxy] %s resolve failed for %s: %s', source_name, raw_id[:40], e)
        return _unavailable_response(str(e))
    finally:
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass

    if not master_url or not master_url.startswith('http'):
        return _unavailable_response()

    try:
        r = _requests.get(master_url, timeout=10)
        r.raise_for_status()
    except Exception as e:
        # Requests exceptions can carry the signed URL; log only its type.
        logger.warning('[browser-proxy] %s master fetch failed for %s: %s', source_name, raw_id[:40],
                       type(e).__name__)
        return _unavailable_response()

    return _browser_playlist_response(rewrite_playlist(r.text, r.url, _browser_relay_mapper(source_name, channel_id,
                                                                                           scraper_cls)))


def _browser_playlist_response(body: str) -> Response:
    return Response(body, mimetype='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})


def _browser_relay_mapper(source_name: str, channel_id: str, scraper_cls):
    """map_url for rewrite_playlist: URLs on the source's relay hosts go through
    /play/<source>/<id>/relay; the rest load straight from the CDN."""
    hosts = getattr(scraper_cls, 'browser_relay_hosts', frozenset())
    if not hosts:
        return None
    base = f'/play/{_url_quote(source_name, safe="")}/{_url_quote(channel_id, safe="")}/relay?url='

    def mapper(url: str, kind: str) -> str:
        return base + _url_quote(url, safe='') if relay_host_ok(urlsplit(url).hostname, hosts) else url
    return mapper


@play_bp.route('/play/<source_name>/<channel_id>/relay')
def browser_relay(source_name: str, channel_id: str):
    """A playlist or segment on one of the source's browser_relay_hosts, fetched
    server-side for the admin player (those CDNs reject the page's Origin)."""
    scraper_cls = registry.get(source_name)
    url = request.args.get('url', '')
    parts = urlsplit(url)
    if (not scraper_cls or not getattr(scraper_cls, 'browser_master_proxy', False) or parts.scheme != 'https'
            or not relay_host_ok(parts.hostname, getattr(scraper_cls, 'browser_relay_hosts', frozenset()))):
        abort(403)
    try:
        r = _requests.get(url, timeout=(5, 20), stream=True)
    except Exception as e:
        logger.warning('[browser-relay] %s fetch failed (%s): %s', source_name, parts.hostname, type(e).__name__)
        abort(502)
    if r.status_code != 200:
        r.close()
        logger.warning('[browser-relay] %s %s answered HTTP %s', source_name, parts.hostname, r.status_code)
        abort(502)
    if parts.path.endswith('.m3u8') or 'mpegurl' in (r.headers.get('Content-Type') or '').lower():
        text = r.text
        return _browser_playlist_response(
            rewrite_playlist(text, r.url, _browser_relay_mapper(source_name, channel_id, scraper_cls)))

    def generate():
        try:
            for chunk in r.iter_content(64 * 1024):
                if chunk:
                    yield chunk
        finally:
            r.close()

    headers = {'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'}
    if r.headers.get('Content-Length'):
        headers['Content-Length'] = r.headers['Content-Length']
    return Response(generate(), content_type=r.headers.get('Content-Type') or 'video/mp2t', headers=headers,
                    direct_passthrough=True)


@play_bp.route('/play/fubo/<channel_id>/proxy.m3u8')
def fubo_manifest_proxy(channel_id: str):
    from urllib.parse import unquote as _unquote, quote as _quote
    import re as _re

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'fubo', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('fubo')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except StreamDeadError as e:
        logger.error('[fubo-proxy] channel confirmed dead for %s: %s', raw_id[:40], e)
        if request.args.get('preview') == '1':
            return _unavailable_response(str(e))
        trigger_channel_auto_disable(channel.id, 'Dead')
        return _gone_response()
    except Exception as e:
        logger.warning('[fubo-proxy] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    if not master_url or not master_url.startswith('http'):
        return _unavailable_response()

    try:
        from curl_cffi import requests as _cffi
        r = _cffi.get(master_url, impersonate='chrome', timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[fubo-proxy] master fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    effective_url = r.url
    base_url = request.host_url.rstrip('/')

    def _proxy_url(abs_url: str) -> str:
        return f'{base_url}/play/fubo/variant?url={_quote(abs_url, safe="")}'

    def _abs(rel: str) -> str:
        return rel if rel.startswith('http') else urljoin(effective_url, rel)

    def _rewrite_uri(m):
        return f'URI="{_proxy_url(_abs(m.group(1)))}"'

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            line = _proxy_url(_abs(stripped))
        elif stripped.startswith('#EXT-X-MEDIA') and 'URI=' in stripped:
            line = _re.sub(r'URI="([^"]+)"', _rewrite_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/fubo/variant')
def fubo_variant_proxy():
    from urllib.parse import urlsplit, unquote as _unquote, quote as _quote
    import re as _re

    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if not host.endswith('.fubo.tv'):
        logger.warning('[fubo-variant] blocked non-Fubo host: %s', host)
        abort(403)
    if _PRIVATE_IP_RE.match(host):
        abort(403)

    try:
        from curl_cffi import requests as _cffi
        r = _cffi.get(url, impersonate='chrome', timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[fubo-variant] fetch failed for %s: %s', url[:80], e)
        abort(502)

    base_url = request.host_url.rstrip('/')

    def _seg_proxy(abs_url: str) -> str:
        return f'{base_url}/play/fubo/seg?url={_quote(abs_url, safe="")}'

    def _abs(rel: str) -> str:
        return rel if rel.startswith('http') else urljoin(url, rel)

    def _rewrite_key_uri(m):
        return f'URI="{_seg_proxy(_abs(m.group(1)))}"'

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            # Segment URL
            line = _seg_proxy(_abs(stripped))
        elif stripped.startswith('#EXT-X-KEY') and 'URI=' in stripped:
            # AES-128 key URI — proxy so it also comes from the server IP
            line = _re.sub(r'URI="([^"]+)"', _rewrite_key_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/fubo/seg')
def fubo_segment_proxy():
    from urllib.parse import urlsplit, unquote as _unquote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if not host.endswith('.fubo.tv'):
        logger.warning('[fubo-seg] blocked non-Fubo host: %s', host)
        abort(403)
    if _PRIVATE_IP_RE.match(host):
        abort(403)

    try:
        r = _requests.get(url, timeout=(5, 30), stream=True)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[fubo-seg] fetch failed for %s: %s', url[:80], e)
        abort(502)

    content_type = r.headers.get('Content-Type', 'application/octet-stream')
    # Stream the segment chunk-by-chunk; r.content would buffer the whole
    # (multi-MB) segment into the worker before sending, defeating stream=True.
    return _stream_upstream_response(
        r,
        content_type=content_type,
        headers={'Access-Control-Allow-Origin': '*'},
        label='fubo-seg',
    )


@play_bp.route('/play/tcl/<channel_id>/proxy.m3u8')
def tcl_manifest_proxy(channel_id: str):
    """
    Manifest proxy for TCL TV+ channels routed through FutureToday/Publica's
    SSAI pipeline (stream-us-east-1.getpublica.com). That manifest CDN reflects
    Access-Control-Allow-Origin correctly, but the raw content segments it
    references live on a separate origin (e.g. ftlive.cachefly.net) that sends
    no CORS headers at all — Shaka's browser fetch() gets blocked outright
    (NETWORK.HTTP_ERROR). Proxy every tier so segments are always fetched
    server-side, regardless of which CDN Publica points to.
    """
    from urllib.parse import unquote as _unquote, quote as _quote
    import re as _re

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'tcl', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('tcl')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except Exception as e:
        logger.warning('[tcl-proxy] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    if not master_url or not master_url.startswith('http'):
        return _unavailable_response()

    try:
        r = _requests.get(master_url, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[tcl-proxy] master fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    effective_url = r.url
    base_url = request.host_url.rstrip('/')

    def _proxy_url(abs_url: str) -> str:
        return f'{base_url}/play/tcl/variant?url={_quote(abs_url, safe="")}'

    def _abs(rel: str) -> str:
        return rel if rel.startswith('http') else urljoin(effective_url, rel)

    def _rewrite_uri(m):
        return f'URI="{_proxy_url(_abs(m.group(1)))}"'

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            line = _proxy_url(_abs(stripped))
        elif stripped.startswith('#EXT-X-MEDIA') and 'URI=' in stripped:
            line = _re.sub(r'URI="([^"]+)"', _rewrite_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/tcl/variant')
def tcl_variant_proxy():
    from urllib.parse import urlsplit, unquote as _unquote, quote as _quote
    import re as _re

    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if not host.endswith('.getpublica.com'):
        logger.warning('[tcl-variant] blocked non-Publica host: %s', host)
        abort(403)
    if _PRIVATE_IP_RE.match(host):
        abort(403)

    try:
        r = _requests.get(url, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[tcl-variant] fetch failed for %s: %s', url[:80], e)
        abort(502)

    base_url = request.host_url.rstrip('/')

    def _seg_proxy(abs_url: str) -> str:
        return f'{base_url}/play/tcl/seg?url={_quote(abs_url, safe="")}'

    def _abs(rel: str) -> str:
        return rel if rel.startswith('http') else urljoin(url, rel)

    def _rewrite_key_uri(m):
        return f'URI="{_seg_proxy(_abs(m.group(1)))}"'

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            # Segment URL — may point at any CDN Publica's SSAI stitches in
            # (content origin, ad-network creatives, etc.), not just cachefly.
            line = _seg_proxy(_abs(stripped))
        elif stripped.startswith('#EXT-X-KEY') and 'URI=' in stripped:
            line = _re.sub(r'URI="([^"]+)"', _rewrite_key_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/tcl/seg')
def tcl_segment_proxy():
    """
    Fetch a TCL/Publica content segment server-side and hand it back with a
    permissive CORS header. Segments are only reachable via URLs we ourselves
    extracted from a variant playlist already validated in tcl_variant_proxy,
    so no host allowlist beyond blocking private IPs is applied here — Publica's
    SSAI stitches in segments from whatever CDN a given ad/content slot uses.
    """
    from urllib.parse import urlsplit, unquote as _unquote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        abort(400)
    host = parsed.netloc.split(':')[0].lower()
    if _PRIVATE_IP_RE.match(host):
        abort(403)

    try:
        r = _requests.get(url, timeout=(5, 30), stream=True)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[tcl-seg] fetch failed for %s: %s', url[:80], e)
        abort(502)

    # cachefly's Wasabi-backed origin sends a bogus Content-Type for .ts
    # segments (observed: text/vnd.trolltech.linguist) which can confuse
    # Shaka's segment sniffing. Only override for .ts video segments — this
    # proxy also serves the subtitle track's .vtt segments, which need their
    # real Content-Type preserved.
    upstream_ct = r.headers.get('Content-Type', '')
    if parsed.path.lower().endswith('.ts') and not upstream_ct.startswith(('video/', 'audio/')):
        content_type = 'video/mp2t'
    else:
        content_type = upstream_ct or 'application/octet-stream'

    return _stream_upstream_response(
        r,
        content_type=content_type,
        headers={'Access-Control-Allow-Origin': '*'},
        label='tcl-seg',
    )


_STIRR_PROXY_SESSION: _requests.Session | None = None

# Redis client for Amazon SHT (sessionHandoffToken) caching across gunicorn workers.
# SHT is required in every Widevine license body and normally costs ~500ms to fetch
# from GetLivePlaybackResources.  Caching it avoids a PRS round-trip on every renewal.
_AMAZON_SHT_REDIS: 'redis.Redis | None' = None


def _amazon_sht_redis() -> 'redis.Redis | None':
    global _AMAZON_SHT_REDIS
    if _AMAZON_SHT_REDIS is None:
        try:
            import redis as _r
            from flask import current_app
            _AMAZON_SHT_REDIS = _r.from_url(
                current_app.config['REDIS_URL'],
                decode_responses=True,
                socket_timeout=1,
                socket_connect_timeout=1,
            )
        except Exception:
            pass
    return _AMAZON_SHT_REDIS



_WATCH_DEBUG_REDIS: 'redis.Redis | None' = None
_WATCH_DEBUG_KEY_PREFIX = 'watch_debug:'
_WATCH_DEBUG_TTL = 300


def _watch_debug_redis() -> 'redis.Redis | None':
    global _WATCH_DEBUG_REDIS
    if _WATCH_DEBUG_REDIS is None:
        try:
            import redis as _r
            from flask import current_app
            _WATCH_DEBUG_REDIS = _r.from_url(
                current_app.config['REDIS_URL'],
                decode_responses=True,
                socket_timeout=1,
                socket_connect_timeout=1,
            )
        except Exception:
            pass
    return _WATCH_DEBUG_REDIS


def _watch_debug_key(request_id: str) -> str:
    return _WATCH_DEBUG_KEY_PREFIX + re.sub(r'[^A-Za-z0-9_.:-]', '_', request_id[:80])


def get_watch_debug_snapshot(request_id: str) -> dict:
    request_id = (request_id or '').strip()[:80]
    if not request_id:
        return {}
    rdb = _watch_debug_redis()
    if not rdb:
        return {}
    try:
        raw = rdb.get(_watch_debug_key(request_id))
        return json.loads(raw) if raw else {}
    except Exception:
        return {}


def _record_watch_debug_snapshot(request_id: str, channel: Channel, event: str, state: dict, extra: dict) -> None:
    request_id = (request_id or '').strip()[:80]
    if not request_id or request_id == '-':
        return
    rdb = _watch_debug_redis()
    if not rdb:
        return
    key = _watch_debug_key(request_id)
    now = _time.time()
    try:
        existing_raw = rdb.get(key)
        existing = json.loads(existing_raw) if existing_raw else {}
    except Exception:
        existing = {}
    try:
        decoded = int(state.get('decoded') or 0)
    except Exception:
        decoded = 0
    try:
        ready_state = int(state.get('ready_state') or 0)
    except Exception:
        ready_state = 0
    snapshot = dict(existing)
    snapshot.update({
        'request_id': request_id,
        'channel_id': channel.id,
        'source': channel.source.name if channel.source else None,
        'source_channel_id': channel.source_channel_id,
        'channel_name': channel.name,
        'last_event': event,
        'last_state': {k: v for k, v in state.items() if v is not None},
        'last_extra': {str(k)[:40]: str(v)[:300] for k, v in extra.items()},
        'updated_at': now,
    })
    snapshot['events'] = int(snapshot.get('events') or 0) + 1
    snapshot['max_ready_state'] = max(int(snapshot.get('max_ready_state') or 0), ready_state)
    snapshot['max_decoded'] = max(int(snapshot.get('max_decoded') or 0), decoded)
    if event in {'video-playing', 'video-canplay', 'video-loadeddata'}:
        snapshot['browser_playback'] = True
    if event == 'player-error':
        snapshot['player_error'] = True
        snapshot['player_error_extra'] = snapshot['last_extra']
    # A single "last event" overwrites on every call, so a fast cascade (a fatal
    # decode error followed by appendBuffer failures once the media element is
    # dead, or transient status lines that flash by faster than a person can
    # read them) silently loses everything but the tail. Keep the full
    # chronological sequence instead — skip 'heartbeat' since that's just a
    # periodic liveness ping, not a state transition worth keeping.
    if event != 'heartbeat':
        event_log = list(existing.get('event_log') or [])
        event_log.append({'age_ms': state.get('age_ms'), 'event': event, 'extra': snapshot['last_extra']})
        snapshot['event_log'] = event_log[-60:]
    try:
        rdb.setex(key, _WATCH_DEBUG_TTL, json.dumps(snapshot))
    except Exception:
        pass



def _stirr_session() -> _requests.Session:
    """Persistent lax-TLS session for Stirr CDN fetches. Created once, reused per worker."""
    global _STIRR_PROXY_SESSION
    if _STIRR_PROXY_SESSION is None:
        from ..scrapers.stirr import StirrScraper
        _STIRR_PROXY_SESSION = StirrScraper._make_cdn_session()
    return _STIRR_PROXY_SESSION


@play_bp.route('/play/stirr/<channel_id>/proxy.m3u8')
def stirr_manifest_proxy(channel_id: str):
    """
    Manifest proxy for STIRR channels.

    STIRR resolves to IP-bound URLs (ssai.aniview.com, weathernationtv.com, etc.)
    whose vx_token JWT is bound to the server's IP.  If the client follows a 302
    redirect directly it fails token validation because the client has a different IP.
    Instead we proxy both the master and variant manifests through FastChannels (so
    the CDN always sees the server IP), then rewrite variant URLs so the client hits
    this proxy again on each refresh.  Segments go straight to the CDN.
    """
    import secrets
    from urllib.parse import quote as _quote, unquote as _unquote
    from ..scrapers.stirr import StirrScraper

    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'stirr', Channel.source_channel_id == _unquote(channel_id))
        .first_or_404()
    )

    scraper = StirrScraper(config=channel.source.config or {})
    try:
        master_url = scraper.resolve(channel.stream_url)
    except StreamDeadError as e:
        logger.error('[stirr-proxy] channel confirmed dead for %s: %s', channel_id, e)
        if request.args.get('preview') == '1':
            return _unavailable_response(str(e))
        trigger_channel_auto_disable(channel.id, 'Dead')
        return _gone_response()
    except Exception as e:
        logger.warning('[stirr-proxy] resolve failed for %s: %s', channel_id, e)
        return _unavailable_response()

    if not master_url or not master_url.startswith(('http://', 'https://')):
        logger.warning('[stirr-proxy] resolve returned non-HTTP URL for %s: %s', channel_id, (master_url or '')[:60])
        return _unavailable_response()

    # Stirr SSAI URLs contain an unfilled nonce template [vx_nonce] that must be
    # substituted before the request — aniview returns 422 if it's left as-is.
    master_url = master_url.replace('[vx_nonce]', secrets.token_hex(16))

    # Fetch master playlist with the correct server-side headers/IP.
    # Use a lax-TLS session so CDN hosts with non-standard cipher requirements work.
    _hdrs = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    _sess = _stirr_session()
    try:
        master_r = _sess.get(master_url, headers=_hdrs, timeout=10)
        master_r.raise_for_status()
    except Exception as e:
        logger.warning('[stirr-proxy] master fetch failed for %s: %s', channel_id, e)
        return _unavailable_response()

    # Refresh the resolution/codec badge off this same master fetch. STIRR redirects
    # here instead of through the generic play path, so this is the only play-time
    # hook that sees its manifest — and the lax-TLS session above reaches CDN hosts
    # (weathernationtv etc.) the audit's plain session can't. Fire-and-forget; the
    # summary guard means at most one write per actual resolution change.
    from flask import current_app as _current_app
    _refresh_stream_info_async(
        _current_app._get_current_object(), channel.id, channel.stream_info, master_r.text,
    )

    # Rewrite variant playlist lines AND EXT-X-MEDIA URI= attributes to go through
    # this proxy so every manifest fetch uses the server IP.  The URI= attribute in
    # #EXT-X-MEDIA tags (e.g. subtitle playlists) is a relative path that must also
    # be proxied — clients with AUTOSELECT=YES will fetch it automatically, and a 404
    # on a DEFAULT subtitle track causes Channels DVR to drop the stream entirely.
    import re as _re
    base_url = request.host_url.rstrip('/')
    effective_master_url = master_r.url

    def _rewrite_uri(m):
        rel = m.group(1)
        abs_url = urljoin(effective_master_url, rel)
        encoded = _quote(abs_url, safe='')
        return f'URI="{base_url}/play/stirr/variant?url={encoded}"'

    lines = []
    for line in master_r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            # Bare URL line (variant playlist reference)
            abs_url = urljoin(effective_master_url, stripped)
            encoded = _quote(abs_url, safe='')
            line = f'{base_url}/play/stirr/variant?url={encoded}'
        elif stripped.startswith('#EXT-X-MEDIA') and 'URI=' in stripped:
            # Rewrite URI= attribute inside EXT-X-MEDIA tags (subtitles, audio, etc.)
            line = _re.sub(r'URI="([^"]+)"', _rewrite_uri, line)
        lines.append(line)

    return Response(
        '\n'.join(lines),
        mimetype='application/vnd.apple.mpegurl',
        headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'},
    )


@play_bp.route('/play/stirr/variant')
def stirr_variant_proxy():
    """
    Proxy a STIRR variant playlist through the server so the IP-bound session
    token in the URL is always validated against the server's IP.

    Segment URI handling depends on whether the CDN emits absolute or relative
    references:
      - Absolute (aniview SSAI): left as-is — the client fetches them directly.
      - Relative (e.g. stream.weathernationtv.com origin): resolved to absolute
        and routed through /play/stirr/segment.  These origins require a legacy
        SECLEVEL=1 TLS handshake many clients can't negotiate, so the server's
        lax-TLS session must do the fetch.  (Such segments are tokenless, so the
        relative form is a reliable signal that they share the variant's origin.)
    """
    import re as _re
    from urllib.parse import urlsplit, unquote as _unquote, quote as _quote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or not parsed.netloc:
        abort(400)
    if _PRIVATE_IP_RE.match(parsed.netloc.split(':')[0]):
        logger.warning('[stirr-variant] blocked SSRF attempt to: %s', parsed.netloc)
        abort(403)
    _hdrs = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    try:
        r = _stirr_session().get(url, headers=_hdrs, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[stirr-variant] fetch failed for %s: %s', url[:80], e)
        abort(502)

    base_url = request.host_url.rstrip('/')
    effective_url = r.url

    def _seg_proxy(abs_url: str) -> str:
        return with_segment_extension(f'{base_url}/play/stirr/segment?url={_quote(abs_url, safe="")}', abs_url)

    def _rewrite_tag_uri(m):
        ref = m.group(1)
        if ref.startswith(('http://', 'https://')):
            return f'URI="{ref}"'
        return f'URI="{_seg_proxy(urljoin(effective_url, ref))}"'

    out_lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if not stripped:
            out_lines.append(line)
        elif stripped.startswith('#'):
            # Relative key/init-segment refs (EXT-X-KEY / EXT-X-MAP) need the same
            # treatment; absolute ones are left untouched.
            if 'URI="' in stripped:
                line = _re.sub(r'URI="([^"]+)"', _rewrite_tag_uri, line)
            out_lines.append(line)
        elif stripped.startswith(('http://', 'https://')):
            out_lines.append(line)
        else:
            out_lines.append(_seg_proxy(urljoin(effective_url, stripped)))

    return Response(
        '\n'.join(out_lines),
        status=200,
        mimetype='application/vnd.apple.mpegurl',
        headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'},
    )


@play_bp.route('/play/stirr/segment')
def stirr_segment_proxy():
    """
    Proxy a STIRR media segment (or key / init segment) through the server's
    lax-TLS session.

    Used for CDN origins (e.g. stream.weathernationtv.com) that emit relative
    segment URIs and require a legacy SECLEVEL=1 TLS handshake.  Fetching these
    server-side guarantees playback regardless of the client's TLS stack.  The
    segments carry no session token, so nothing client-specific is forwarded.
    """
    from urllib.parse import urlsplit, unquote as _unquote
    raw = request.args.get('url', '')
    if not raw:
        abort(400)
    url = _unquote(raw)
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or not parsed.netloc:
        abort(400)
    if _PRIVATE_IP_RE.match(parsed.netloc.split(':')[0]):
        logger.warning('[stirr-segment] blocked SSRF attempt to: %s', parsed.netloc)
        abort(403)
    _hdrs = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    try:
        r = _stirr_session().get(url, headers=_hdrs, timeout=(5, 30), stream=True)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[stirr-segment] fetch failed for %s: %s', url[:80], e)
        abort(502)
    content_type = (r.headers.get('Content-Type') or 'video/mp2t').split(';')[0].strip()
    return _stream_upstream_response(
        r,
        status=200,
        content_type=content_type,
        headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'},
        label='stirr-segment',
    )



def _mpd_head_has_base(mpd: str) -> bool:
    """True when the MPD declares a <BaseURL> before its first Period.

    Proxies that serve a manifest from our origin add a top-level BaseURL when
    it lacks one, so relative segment paths resolve against the CDN, not us.
    Only the header counts: server-inserted ad periods carry their own BaseURL,
    and checking the whole document switched the fix off for every content
    period from the first ad break on (CNN TVE in FC Player, 2026-11-13). A
    period's absolute BaseURL overrides the top-level one, so adding it is safe.
    """
    return bool(re.search(r'<BaseURL\b', mpd.partition('<Period')[0]))


@play_bp.route('/play/amazon_prime_free/<channel_id>/dash.mpd')
@play_bp.route('/play/amazon_sports/<channel_id>/dash.mpd')
def amazon_dash_proxy(channel_id: str):
    """
    DASH manifest proxy for Amazon Prime Free channels and Amazon Sports events.

    Amazon's CDN allows only Origin: https://www.amazon.com, so browsers
    can't fetch the MPD directly.  This endpoint proxies the manifest through
    our server with permissive CORS headers and rewrites relative <BaseURL>
    elements to absolute CDN URLs so Shaka can resolve segment URLs.
    The endpoint is polled every 5 s by Shaka for live content updates.
    """
    from urllib.parse import unquote as _unquote, urljoin as _urljoin, quote as _quote
    source_name = request.path.split('/')[2]
    scraper_cls = registry.get(source_name)
    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel or not scraper_cls:
        abort(404)

    config = dict(channel.source.config or {})
    if request.args.get('hd') == '1':
        config['_amazon_max_video_resolution'] = scraper_cls._NATIVE_MAX_VIDEO_RESOLUTION
    scraper = scraper_cls(config=config)
    dash_url = scraper.resolve(channel.stream_url)

    if scraper._pending_config_updates:
        try:
            persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
        except Exception:
            pass
    if getattr(scraper, '_pending_cache_updates', None):
        try:
            persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
        except Exception:
            pass
    if getattr(scraper, '_requested_rescrape', False):
        from .tasks import trigger_scrape
        trigger_scrape(source_name)

    if not dash_url or not dash_url.startswith('http'):
        logger.warning('[amazon-dash] no resolved URL for %s', raw_id[:40])
        return _unavailable_response()

    try:
        r = _requests.get(dash_url, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[amazon-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        # The cached manifest URL is still within our local TTL but the live
        # session behind it may have already died server-side (Amazon rotates
        # live sessions well under our 1.5h cache window). Evict it and
        # re-resolve once so a dead cache entry doesn't wedge playback for
        # the rest of the TTL.
        station_id = channel.stream_url[len('primefree://'):] \
            if channel.stream_url.startswith('primefree://') else None
        if station_id and scraper.forget_stream(station_id, dash_url):
            fresh_url = scraper.resolve(channel.stream_url)
            if getattr(scraper, '_pending_cache_updates', None):
                try:
                    persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
                except Exception:
                    pass
            if fresh_url and fresh_url.startswith('http') and fresh_url != dash_url:
                try:
                    r = _requests.get(fresh_url, timeout=10)
                    r.raise_for_status()
                    dash_url = fresh_url
                except Exception as e2:
                    logger.warning('[amazon-dash] retry after cache evict also failed for %s: %s',
                                   raw_id[:40], e2)
                    return _unavailable_response()
            else:
                return _unavailable_response()
        else:
            return _unavailable_response()

    scraper.note_manifest(channel.stream_url.removeprefix('primefree://'), dash_url, r.text)

    # Rewrite relative <BaseURL> elements to absolute CDN URLs.
    # Amazon's MPD uses relative paths (e.g. ../../../../iad-nitro/...) that
    # Shaka would try to resolve against our proxy origin — not the CDN.
    # The regex handles optional XML attributes (e.g. serviceLocation=, dvb:priority=).
    def _abs(m):
        url = m.group(1).strip()
        if not url.startswith('http'):
            url = _urljoin(dash_url, url)
        return f'<BaseURL>{url}</BaseURL>'

    mpd = re.sub(r'<BaseURL[^>]*>([^<]+)</BaseURL>', _abs, r.text)

    # Some Amazon manifests have no <BaseURL> at all and use relative paths in
    # SegmentTemplate media/initialization attributes.  Without a base, the DASH
    # player resolves those paths against our proxy URL and requests segments from
    # us (→ 404).  Inject a global <BaseURL> pointing to the CDN directory so
    # segment requests go directly to the CDN.
    if not _mpd_head_has_base(mpd):
        cdn_base = _urljoin(dash_url, '.')  # CDN directory containing the .mpd
        mpd = mpd.replace('<Period ', f'<BaseURL>{cdn_base}</BaseURL>\n  <Period ', 1)

    return Response(
        mpd,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/roku/<channel_id>/dash.mpd')
def roku_dash_proxy(channel_id: str):
    """DASH (Widevine) variant for a Roku channel — the browser/EME path that the
    watch page and PrismCast bridge use when the HLS variant is FairPlay.

    Unlike Amazon, Roku's MPD CDN sends Access-Control-Allow-Origin and uses an
    absolute <BaseURL>, so no body proxy/rewrite is needed — we 302-redirect Shaka
    straight to the osm MPD. resolve_dash() also caches the per-session Widevine
    license URL (persisted to source_cache) so /play/roku/license can read it back.
    """
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'roku', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('roku')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        result = scraper.resolve_dash(channel.stream_url)
    except Exception as e:
        logger.warning('[roku-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    finally:
        # Persist the dash_cache (license URL) so the license proxy — a separate
        # request — can read the per-session URL just resolved here.
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    mpd_url = (result or {}).get('mpd_url')
    if not mpd_url or not mpd_url.startswith('http'):
        logger.warning('[roku-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    return redirect(mpd_url, code=302)


@play_bp.route('/play/spectrum/<channel_id>/dash.mpd')
def spectrum_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest redirect for a Spectrum channel.

    Every Spectrum channel is DASH+CENC — there's no separate HLS variant to fall
    back to, unlike Roku/Fubo above. This dedicated .../dash.mpd route (rather than
    the generic /play/spectrum/<id>.m3u8) exists purely so fc_player/ExoPlayer infers
    the DASH extractor from the URL extension instead of the HLS one — confirmed live
    2026-09-17 that the generic .m3u8-suffixed proxy URL made ExoPlayer try to parse
    the (correctly DASH) response as an HLS playlist and fail with "Input does not
    start with the #EXTM3U header". Spectrum's CDN sends no CORS header of its own,
    but a 302 is fine here since only native players (fc_player/PrismCast) use this
    route, never the browser watch page — no body proxy/rewrite needed.
    """
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'spectrum', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('spectrum')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        mpd_url = scraper.resolve(channel.stream_url)
    except Exception as e:
        logger.warning('[spectrum-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    finally:
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    if not mpd_url or not mpd_url.startswith('http'):
        logger.warning('[spectrum-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    return redirect(mpd_url, code=302)


@play_bp.route('/play/versant_tve/<channel_id>/dash.mpd')
def versant_tve_dash(channel_id: str):
    """The play proxy under a .mpd name, for the same reason as spectrum_dash_proxy:
    FastChannels Player picks its parser from the URL extension, and on the
    generic .m3u8 URL it parsed Versant's DASH manifest as HLS and failed
    (confirmed on a Fire TV 2026-10-17). The manifest needs no rewriting — its
    BaseURLs are absolute and MediaTailor allows CORS — so this is the ordinary
    resolve + 302, error handling included."""
    from urllib.parse import unquote as _unquote
    return play('versant_tve', _unquote(channel_id))


@play_bp.route('/play/<any(nesn_tve, monumental_tve, altitude_tve, myoutdoortv_tve):source>/<channel_id>/dash.mpd')
def viewlift_tve_dash(source: str, channel_id: str):
    """The ViewLift sources (NESN, Monumental, Altitude, MyOutdoorTV) under a
    .mpd name for FastChannels Player, like versant_tve_dash (same platform)."""
    from urllib.parse import unquote as _unquote
    return play(source, _unquote(channel_id))


@play_bp.route('/play/sportsnet_pittsburgh_tve/<channel_id>/dash.mpd')
def sportsnet_pittsburgh_tve_dash(channel_id: str):
    """SNP+ (a DASH event) under a .mpd name for FastChannels Player, like
    versant_tve_dash. SNP itself is HLS and plays from the .m3u8 URL."""
    from urllib.parse import unquote as _unquote
    return play('sportsnet_pittsburgh_tve', _unquote(channel_id))


@play_bp.route('/play/paramount/<channel_id>/dash.mpd')
def paramount_dash(channel_id: str):
    """Paramount+ Channels under a .mpd name for FastChannels Player, like
    versant_tve_dash: on the .m3u8 URL the Player parsed the DASH manifest as
    HLS (ERROR_CODE_PARSING_MANIFEST_MALFORMED, Fire TV 2026-11-14). The
    ordinary resolve + 302."""
    from urllib.parse import unquote as _unquote
    return play('paramount', _unquote(channel_id))


@play_bp.route('/play/hbomax/<channel_id>/dash.mpd')
def hbomax_dash(channel_id: str):
    """HBO Max channels and events under a .mpd name for FastChannels Player, like
    versant_tve_dash/paramount_dash: on the .m3u8 URL the Player parsed the
    Bolt DASH manifest as HLS (ERROR_CODE_PARSING_MANIFEST_MALFORMED, Fire TV
    2026-11-17).

    Served, not a 302 (hbomax_manifest_response), so its WebVTT captions can be
    fixed (app/dash_text.py). A refresh comes back with the session URL as ?s=
    (the manifest's <Location>) and fetches that session again: resolve()
    starts a new HBO playback session on every call. When HBO refuses the
    session, this tunes again."""
    from urllib.parse import unquote as _unquote
    raw_id = _unquote(channel_id)
    session_url = request.args.get('s') or ''
    if session_url:
        if (not hmac.compare_digest(request.args.get('sig') or '', _hbomax_sig(session_url))
                or not (urlsplit(session_url).hostname or '').endswith('.max.com')):
            abort(403)
        try:
            r = _requests.get(session_url, timeout=10)
        except Exception as e:
            logger.warning('[hbomax] manifest refresh failed for %s: %s', raw_id, e)
            r = None
        if r is not None and r.status_code == 200:
            return hbomax_manifest_response(r, raw_id)
        logger.info('[hbomax] session refused on refresh (HTTP %s) for %s; tuning again',
                    getattr(r, 'status_code', '-'), raw_id)
    return play('hbomax', raw_id)


def _hbomax_sig(url: str) -> str:
    key = (current_app.secret_key or 'fastchannels').encode()
    return hmac.new(key, b'hbomax|' + url.encode(), hashlib.sha256).hexdigest()[:32]


def hbomax_manifest_response(r, channel_id: str):
    """HBO Max's manifest (the fetched response r) served from our URL: segment
    URLs absolute, standalone WebVTT timing fixed, and a <Location> that brings
    refreshes back to hbomax_dash with this session."""
    import html as _html
    from urllib.parse import quote as _quote
    from .. import dash_text
    upstream = str(r.url)
    text = dash_text.absolutize_segment_urls(r.text, upstream)
    text = dash_text.fix_segmented_webvtt(text, upstream, request.host_url)
    here = (f'{request.host_url.rstrip("/")}/play/hbomax/{_quote(channel_id, safe="")}/dash.mpd'
            f'?s={_quote(upstream, safe="")}&sig={_hbomax_sig(upstream)}')
    location = f'<Location>{_html.escape(here, quote=False)}</Location>'
    text = re.sub(r'<Location>[^<]*</Location>', '', text)
    text = text.replace('<Period', location + '<Period', 1)
    return Response(text, mimetype='application/dash+xml',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})


@play_bp.route('/play/vix/<channel_id>/dash.mpd')
def vix_dash(channel_id: str):
    """ViX under a .mpd name for FastChannels Player, like versant_tve_dash.
    Lura's manifests carry absolute segment URLs, so it's the ordinary
    resolve + 302."""
    from urllib.parse import unquote as _unquote
    return play('vix', _unquote(channel_id))


@play_bp.route('/play/peacock/<channel_id>/dash.mpd')
def peacock_dash(channel_id: str):
    """Widevine DASH, absolute BaseURL — ordinary resolve + 302, same as the
    other native-DRM sources' dedicated dash.mpd routes."""
    from urllib.parse import unquote as _unquote
    return play('peacock', _unquote(channel_id))


@play_bp.route('/play/hulu_live/<channel_id>/dash.mpd')
def hulu_live_dash(channel_id: str):
    """Hulu + Live TV's manifest, served (not redirected) for FastChannels
    Player, PrismCast and the admin/watch players alike. Hulu's own MPD
    refreshes are a proprietary patch format no standard player applies, so
    HuluLiveScraper.live_manifest() hands out a full MPD on every poll, with
    the <Location> removed so players keep polling here. This also covers
    CORS: Hulu's manifest host allows only www.hulu.com, its segment hosts '*'
    (the MPD's BaseURLs are absolute). ?hd=1 is the 1080p L1 manifest, which
    only FastChannels Player gets (prepare_player_extras)."""
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (Channel.query.join(Source)
               .filter(Source.name == 'hulu_live', Channel.source_channel_id == raw_id).first())
    if not channel:
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()
    scraper_cls = registry.get('hulu_live')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        mpd = scraper.live_manifest(channel.stream_url, hd=request.args.get('hd') == '1')
    except Exception as e:
        logger.warning('[hulu_live-dash] manifest failed for %s (%s): %s', channel.name, raw_id[:40], e)
        return _unavailable_response()
    finally:
        # The per-tune license URL (dash_cache) must be saved before the
        # player's license request, a separate request, reads it back.
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass
    return Response(mpd, mimetype='application/dash+xml',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})


# Lura's segment hosts (live-N.vix.com) send CORS to https://vix.com only, so a
# browser on any other origin gets the manifest and keys but no segments.
# FastChannels Player doesn't enforce CORS and keeps vix_dash's plain 302; the
# admin/watch players get vix_browser_dash, which relays every segment.
_VIX_SEG_ATTR_RE = re.compile(r'\b(sourceURL|media|initialization)="(https?://[^"]+)"')
_VIX_LOCATION_RE = re.compile(r'<Location>([^<]*)</Location>')


def _vix_sig(url: str) -> str:
    key = (current_app.secret_key or 'fastchannels').encode()
    return hmac.new(key, url.encode(), hashlib.sha256).hexdigest()[:32]


@play_bp.route('/play/vix/<channel_id>/browser.mpd')
def vix_browser_dash(channel_id: str):
    """ViX's manifest for a browser player, with every segment URL pointed at
    vix_segment. The manifest's <Location> (Lura's session URL, which the player
    refreshes from every few seconds) is pointed back here with that URL as ?s=,
    so a refresh fetches the same Lura session instead of starting a new tune."""
    import html as _html
    from urllib.parse import unquote as _unquote, quote as _quote

    raw_id = _unquote(channel_id)
    session_url = request.args.get('s') or ''
    if session_url and (not hmac.compare_digest(request.args.get('sig') or '', _vix_sig(session_url))
                        or not (urlsplit(session_url).hostname or '').endswith('.lura.live')):
        abort(403)
    r = None
    if session_url:
        try:
            r = _requests.get(session_url, timeout=(5, 15))
        except Exception as e:
            logger.warning('[vix-browser] session refresh failed for %s: %s', raw_id, e)
        if r is not None and r.status_code != 200:
            logger.info('[vix-browser] session HTTP %s for %s; re-tuning', r.status_code, raw_id)
            r = None
    if r is None:
        channel = (Channel.query.join(Source)
                   .filter(Source.name == 'vix', Channel.source_channel_id == raw_id).first())
        scraper_cls = registry.get('vix')
        if not channel or not scraper_cls:
            abort(404)
        try:
            scraper = scraper_cls(config={**(channel.source.config or {}), **load_source_cache(channel.source.id)})
            mpd_url = scraper.resolve(channel.stream_url)
            if scraper._pending_cache_updates:
                persist_source_cache_updates(channel.source.id, scraper._pending_cache_updates, wait=False)
            r = _requests.get(mpd_url, timeout=(5, 15))
        except Exception as e:
            logger.warning('[vix-browser] resolve failed for %s: %s', raw_id, e)
            return _unavailable_response()
        if r.status_code != 200:
            logger.warning('[vix-browser] manifest HTTP %s for %s', r.status_code, raw_id)
            return _unavailable_response()

    base = request.host_url.rstrip('/') + f'/play/vix/{_quote(raw_id, safe="")}'

    def _seg(m):
        url = _html.unescape(m.group(2))
        relayed = f'{base}/seg?u={_quote(url, safe="")}&sig={_vix_sig(url)}'
        return f'{m.group(1)}="{_html.escape(relayed)}"'

    def _location(m):
        url = _html.unescape(m.group(1))
        here = f'{base}/browser.mpd?s={_quote(url, safe="")}&sig={_vix_sig(url)}'
        return f'<Location>{_html.escape(here, quote=False)}</Location>'

    mpd = _VIX_SEG_ATTR_RE.sub(_seg, r.text)
    mpd = _VIX_LOCATION_RE.sub(_location, mpd)
    return Response(mpd, mimetype='application/dash+xml',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})


@play_bp.route('/play/vix/<channel_id>/seg')
def vix_segment(channel_id: str):
    """One segment named by a manifest vix_browser_dash served — signed, so this
    relays nothing else."""
    url = request.args.get('u') or ''
    host = urlsplit(url).hostname or ''
    if (not url.startswith('https://')
            or not (host.endswith('.vix.com') or host.endswith('.lura.live'))
            or not hmac.compare_digest(request.args.get('sig') or '', _vix_sig(url))):
        abort(403)
    try:
        r = _requests.get(url, timeout=(5, 30), stream=True)
    except Exception as e:
        logger.warning('[vix-seg] fetch failed for %s: %s', url[:80], e)
        abort(502)
    if r.status_code != 200:
        status = r.status_code
        r.close()
        logger.warning('[vix-seg] HTTP %s for %s', status, url[:80])
        abort(502 if status >= 500 else status)
    return _stream_upstream_response(
        r, content_type=r.headers.get('Content-Type', 'application/octet-stream'),
        headers={'Access-Control-Allow-Origin': '*'}, label='vix-seg')


@play_bp.route('/play/tennis_tve/<channel_id>/dash.mpd')
def tennis_tve_dash(channel_id: str):
    """Tennis Channel under a .mpd name for FastChannels Player, like vix_dash.
    Its Akamai manifest carries absolute BaseURLs, so it's the ordinary
    resolve + 302."""
    from urllib.parse import unquote as _unquote
    return play('tennis_tve', _unquote(channel_id))


@play_bp.route('/play/cnn_tve/<channel_id>/dash.mpd')
def cnn_tve_dash(channel_id: str):
    """CNN under a .mpd name for FastChannels Player, like vix_dash. play()
    answers with the manifest body rather than a 302 (cnn_manifest_response)."""
    from urllib.parse import unquote as _unquote
    return play('cnn_tve', _unquote(channel_id))


@play_bp.route('/play/discovery_tve/<channel_id>/dash.mpd')
def discovery_tve_dash(channel_id: str):
    """Discovery under a .mpd name for FastChannels Player, like tennis_tve_dash.
    Bolt/Max DASH; on the .m3u8 URL the Player parsed the manifest as HLS and
    failed (Fire TV 2026-12-30). The manifest carries relative segment URLs and
    no <BaseURL>, so they resolve against the post-302 CDN URL — the ordinary
    resolve + 302 is enough (no serve/rewrite needed, unlike hbomax)."""
    from urllib.parse import unquote as _unquote
    return play('discovery_tve', _unquote(channel_id))


@play_bp.route('/play/dash-text/init/<int:timescale>.mp4')
def dash_text_init(timescale: int):
    """The init segment of the fragmented MP4 WebVTT track that
    dash_text.fix_segmented_webvtt() puts in a manifest."""
    from .. import dash_text
    if not 0 < timescale <= 10_000_000:
        abort(404)
    return Response(dash_text.wvtt_init_segment(timescale), mimetype='video/mp4',
                    headers={'Access-Control-Allow-Origin': '*', 'Cache-Control': 'max-age=86400'})


@play_bp.route('/play/dash-text/<sig>/<int:timescale>/<prefix_b64>/<filename>')
def dash_text_segment(sig: str, timescale: int, prefix_b64: str, filename: str):
    """One packager WebVTT segment repackaged as a fragmented MP4 WebVTT media
    segment (app/dash_text.py). ?t= is the segment's start (the template's
    $Time$). Signed: it fetches only what a manifest of ours named."""
    from .. import dash_text
    url = dash_text.segment_source(sig, timescale, prefix_b64, filename)
    try:
        start = int(request.args.get('t', ''))
    except ValueError:
        start = -1
    if not url or start < 0:
        abort(403)
    # Host and file only: the path between them is the CDN's token.
    where = f'{urlsplit(url).hostname} {filename}'
    try:
        r = _requests.get(url, timeout=(5, 15))
    except Exception as e:
        logger.warning('[dash-text] fetch failed for %s: %s', where, e)
        abort(502)
    if r.status_code != 200:
        logger.warning('[dash-text] HTTP %s for %s', r.status_code, where)
        abort(502 if r.status_code >= 500 else r.status_code)
    r.encoding = 'utf-8'
    seq = int(re.search(r'(\d+)\.vtt$', filename).group(1)) if re.search(r'(\d+)\.vtt$', filename) else 0
    return Response(dash_text.vtt_to_wvtt_segment(r.text, start, timescale, seq), mimetype='video/mp4',
                    headers={'Access-Control-Allow-Origin': '*', 'Cache-Control': 'max-age=60'})


def _renew_cnn_stream(scraper, channel) -> str:
    """A new CNN stream session after the CDN refused the cached URL."""
    scraper.forget_stream(channel.stream_url)
    url = scraper.resolve(channel.stream_url)
    if getattr(scraper, '_pending_cache_updates', None):
        try:
            persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
        except Exception as e:
            from ..extensions import db
            db.session.rollback()
            logger.warning('[cnn-tve] failed to persist the new stream session: %s', e)
    return url


def cnn_manifest_response(manifest_url: str, renew=None):
    """CNN's manifest served from our URL with absolute segment URLs.

    Bolt's manifest has no BaseURL; its SegmentTemplate paths are relative to
    the manifest URL, whose path carries the CDN token. A client that resolves
    them against the URL it requested instead of the 302's target (ffmpeg's
    dash demuxer does) sends every segment request to us: a 404, or with the
    token path in it, gunicorn's "Request Line is too large". So the relative
    media/initialization templates are made absolute. Not an injected
    <BaseURL>: the token path has '&'s, and ffmpeg re-parses BaseURL text as
    XML and drops it. Refreshes come back here and reuse the tune's URL
    (resolve()) for as long as the CDN serves it; when it refuses it (4xx),
    renew() starts one new session and that manifest is served instead.
    """
    from .. import dash_text
    try:
        r = _requests.get(manifest_url, timeout=10)
        if renew is not None and 400 <= r.status_code < 500:
            logger.info('[cnn-tve] CDN refused the stream session (HTTP %s), starting a new one', r.status_code)
            r = _requests.get(renew(), timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[cnn-tve] manifest fetch failed: %s', e)
        return _unavailable_response()
    upstream = str(r.url)
    manifest_text = dash_text.absolutize_segment_urls(r.text, upstream)
    manifest_text = dash_text.fix_segmented_webvtt(manifest_text, upstream, request.host_url)
    return Response(
        manifest_text,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


def _is_hudl_master(url: str) -> bool:
    try:
        return urlsplit(url).netloc.lower() == 'vcloud.hudl.com'
    except Exception:
        return False


def hudl_master_response(master_url: str):
    """Hudl's live master served from our URL, so a browser can play it.

    vcloud.hudl.com answers the master with no Access-Control-Allow-Origin,
    so after our 302 Shaka's fetch() is blocked (NETWORK.HTTP_ERROR, status 0).
    The variants, subtitles and segments it lists are on CloudFront, which
    sends ACAO *, so only the master needs relaying: its URIs are made
    absolute and the player fetches everything else straight from the CDN.
    Used by NCAA and NSN games. On a failed fetch the caller's plain 302 is
    returned, which every non-browser client plays.
    """
    try:
        r = _requests.get(master_url, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[hudl] master fetch failed, redirecting instead: %s', e)
        return redirect(master_url, 302)
    upstream = str(r.url)

    def _abs(uri: str) -> str:
        return uri if re.match(r'https?://', uri) else urljoin(upstream, uri)

    lines = []
    for line in r.text.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            line = _abs(stripped)
        elif 'URI="' in stripped:
            line = re.sub(r'URI="([^"]+)"', lambda m: f'URI="{_abs(m.group(1))}"', line)
        lines.append(line)
    return Response(
        '\n'.join(lines) + '\n',
        mimetype='application/vnd.apple.mpegurl',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


def _dazn_stream(channel_id: str):
    """(source, scraper, resolved stream) for a DAZN channel; the stream's
    cache entry is persisted so the segment relay and license proxy see it."""
    channel = (
        Channel.query.join(Source)
        .filter(Source.name == 'dazn_tve', Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    scraper_cls = registry.get('dazn_tve')
    if not scraper_cls:
        abort(404)
    cfg = {**(channel.source.config or {}), **load_source_cache(channel.source_id)}
    scraper = scraper_cls(config=cfg)
    try:
        stream = scraper.resolve_stream(channel.stream_url)
    finally:
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
    return channel, stream


@play_bp.route('/play/dazn_tve/<channel_id>/dash.mpd')
def dazn_tve_dash(channel_id: str):
    """DAZN's manifest, relayed. Its CDN token is bound to the user agent that
    asked for it (dazn_tve.UA) and its segment URLs are relative, so the
    manifest is fetched here and pointed at dazn_tve_segment, which fetches
    each segment with that user agent and the token. Segments stay encrypted;
    the player gets keys through the license proxy as usual."""
    from urllib.parse import unquote as _unquote, quote as _quote
    from ..scrapers.dazn_tve import UA as _DAZN_UA

    raw_id = _unquote(channel_id)
    try:
        _, stream = _dazn_stream(raw_id)
    except HTTPException:
        raise  # an unknown channel is a 404, not a retryable 503
    except Exception as e:
        logger.warning('[dazn-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    try:
        r = _requests.get(stream['manifest'], headers={'User-Agent': _DAZN_UA}, timeout=(5, 15))
    except Exception as e:
        logger.warning('[dazn-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    if r.status_code != 200:
        logger.warning('[dazn-dash] manifest HTTP %s for %s', r.status_code, raw_id[:40])
        return _unavailable_response()
    mpd = r.text
    # Some channels (Unbeaten) redirect to a partner's ad-insertion server
    # whose manifest has absolute BaseURLs on segment hosts that aren't
    # user-agent bound and send CORS, so it's served untouched. Only DAZN's
    # own CDN needs the relay.
    # Only the MPD header decides: an ad period's own absolute BaseURL must not
    # switch the relay off for the content periods (see _mpd_head_has_base).
    if not re.search(r'<BaseURL[^>]*>\s*https?://', mpd.partition('<Period')[0]):
        if urlsplit(r.url).netloc != urlsplit(stream['manifest']).netloc:
            base = r.url.split('?', 1)[0].rsplit('/', 1)[0] + '/'
        else:
            base = request.host_url.rstrip('/') + f'/play/dazn_tve/{_quote(raw_id, safe="")}/seg/'
        mpd = re.sub(r'<BaseURL>(?!\s*https?://)[^<]*</BaseURL>\s*', '', mpd)
        mpd = mpd.replace('<Period', f'<BaseURL>{base}</BaseURL>\n  <Period', 1)
    return Response(mpd, mimetype='application/dash+xml',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})


@play_bp.route('/play/dazn_tve/<channel_id>/seg/<path:segment>')
def dazn_tve_segment(channel_id: str, segment: str):
    """One DAZN segment from the CDN directory of the channel's cached
    manifest — never any other host — with the token and user agent it's
    bound to (see dazn_tve_dash)."""
    from urllib.parse import unquote as _unquote
    from ..scrapers.dazn_tve import UA as _DAZN_UA

    raw_id = _unquote(channel_id)
    if '..' in segment or segment.startswith('/'):
        abort(400)
    source = Source.query.filter_by(name='dazn_tve').first()
    if not source:
        abort(404)
    stream = ((load_source_cache(source.id).get('dazn_streams') or {}).get(raw_id)) or {}
    if not stream.get('manifest'):
        # Dropped from the cache (a sign-in change, or another channel's
        # write racing this one's): resolve it again rather than stall.
        try:
            _, stream = _dazn_stream(raw_id)
        except HTTPException:
            raise
        except Exception as e:
            logger.warning('[dazn-seg] re-resolve failed for %s: %s', raw_id[:40], e)
            abort(503)
    cdn_dir = stream['manifest'].split('?', 1)[0].rsplit('/', 1)[0]
    query = request.query_string.decode()
    url = f'{cdn_dir}/{segment}?' + (f'{query}&' if query else '') + (stream.get('token_param') or '')
    try:
        r = _requests.get(url, headers={'User-Agent': _DAZN_UA}, timeout=(5, 30), stream=True)
    except Exception as e:
        logger.warning('[dazn-seg] fetch failed for %s: %s', segment[:60], e)
        abort(502)
    if r.status_code != 200:
        status = r.status_code
        r.close()
        logger.warning('[dazn-seg] HTTP %s for %s', status, segment[:60])
        abort(502 if status >= 500 else status)
    return _stream_upstream_response(
        r, content_type=r.headers.get('Content-Type', 'application/octet-stream'),
        headers={'Access-Control-Allow-Origin': '*'}, label='dazn-seg')


_FUBO_MPD_SEG_ATTR_RE = re.compile(r'(initialization|media)="([^"]+)"')


def _fubo_mpd_inject_segment_token(mpd_text: str, manifest_url: str) -> str:
    """Fubo's DASH SegmentTemplate omits the hdnts auth token on init/media segment
    URLs for some channels (confirmed live 2026-08-27: ESPN, ESPN2, SEC Network — ACC
    Network and FAST-tier channels already embed their own per-segment token and are
    untouched here) even though the manifest URL itself carries one. Akamai then 403s
    every segment fetch with "invalid_token". The manifest-level token's ACL is a full
    wildcard (acl=/*), so it's valid for any path on the same host — confirmed live by
    fetching a bare init segment with this token appended (200, previously 403).
    """
    qs = _parse_qs(urlsplit(manifest_url).query)
    token = (qs.get('hdnts') or [None])[0]
    if not token:
        return mpd_text

    def _inject(m):
        attr, value = m.group(1), m.group(2)
        if 'hdnts=' in value:
            return m.group(0)
        # value is raw XML attribute text (still XML-escaped, e.g. any existing "&" in
        # the template is already "&amp;") — a literal query-string "&" here must be
        # escaped the same way, or the manifest becomes invalid XML.
        sep = '&amp;' if '?' in value else '?'
        return f'{attr}="{value}{sep}hdnts={token}"'

    return _FUBO_MPD_SEG_ATTR_RE.sub(_inject, mpd_text)


@play_bp.route('/play/fubo/<channel_id>/dash.mpd')
def fubo_dash_proxy(channel_id: str):
    """DASH (Widevine) variant for a Fubo channel — the browser/EME path that the
    watch page and PrismCast bridge use when the HLS variant is FairPlay-only.

    Fubo's DASH CDN sends Access-Control-Allow-Origin (confirmed live) and uses
    absolute segment URLs, so this proxies the manifest body (rather than a plain
    302) only to run _fubo_mpd_inject_segment_token — see its docstring. resolve_dash()
    also caches the per-session Widevine license URL + token (persisted to
    source_cache) so /play/fubo/license can read it back.
    """
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'fubo', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('fubo')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        result = scraper.resolve_dash(channel.stream_url)
    except Exception as e:
        logger.warning('[fubo-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    finally:
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    mpd_url = (result or {}).get('mpd_url')
    if not mpd_url or not mpd_url.startswith('http'):
        logger.warning('[fubo-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    try:
        r = _requests.get(mpd_url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=10)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[fubo-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        return redirect(mpd_url, code=302)

    mpd = _fubo_mpd_inject_segment_token(r.text, mpd_url)
    return Response(
        mpd,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )




@play_bp.route('/play/philo/<channel_id>/dash.mpd')
def philo_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest proxy for a Philo channel — the browser/EME path
    the watch page and PrismCast bridge use.

    Philo's MPD is served from www.philo.com with CORS locked to its own origin,
    so Shaka can't fetch it cross-origin — we proxy the manifest body here with
    permissive CORS.  Segment URLs in the MPD are absolute CDN URLs whose hosts
    send Access-Control-Allow-Origin: * , so Shaka fetches those directly (no
    body rewrite needed).  resolve() also caches the per-session x-dt-auth-token
    (persisted to source_cache) so /play/philo/license can read it back.
    """
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'philo', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('philo')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    r = None
    try:
        for attempt in range(2):
            try:
                dash_url = scraper.resolve(channel.stream_url)
            except Exception as e:
                logger.warning('[philo-dash] resolve failed for %s: %s', raw_id[:40], e)
                return _unavailable_response()

            if not dash_url or not dash_url.startswith('http'):
                logger.warning('[philo-dash] no DASH URL for %s', raw_id[:40])
                return _unavailable_response()

            try:
                r = _requests.get(dash_url, timeout=10, headers={
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                                  '(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36',
                    'Origin': 'https://www.philo.com',
                    'Referer': 'https://www.philo.com/',
                })
                r.raise_for_status()
                break
            except Exception as e:
                logger.warning('[philo-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
                r = None
                if attempt == 0:
                    # A cached playback session can go stale server-side (Philo
                    # returns 410 Gone) well before our own _DASH_TTL expires it —
                    # mint a fresh session instead of replaying the same dead URL
                    # for up to 6 more hours.
                    scraper.expire_cached_dash(raw_id)
                    continue
    finally:
        # Persist the dash_cache (auth token) so the license proxy — a separate
        # request — can read the per-session token just resolved here.
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    if r is None:
        return _unavailable_response()

    # Philo's dynamic MPD includes a <Location> pointing back to Philo's
    # CORS-locked manifest URL. Shaka honors that on refresh and bypasses this
    # proxy, causing periodic NETWORK.HTTP_ERROR stalls. Remove it so refreshes
    # continue against the same same-origin /play/philo/.../dash.mpd URL.
    manifest_text = re.sub(r'<Location>.*?</Location>\s*', '', r.text, flags=re.DOTALL)

    return Response(
        manifest_text,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/sling/<channel_id>/boundary-status')
def sling_boundary_status(channel_id: str):
    """Lightweight status check for fc_player's own client-side polling (see
    fc_player_bridge.sling_boundary_status for the full design note) — lets the app
    ask "is my next content block live yet?" and swap its own MediaItem locally the
    instant it is, instead of waiting on the server-side watchdog's adb round trip.
    Read-only; never mutates the block-boundary/retuned Redis state.
    """
    from urllib.parse import unquote as _unquote
    from .. import fc_player_bridge

    raw_id = _unquote(channel_id)
    return jsonify(fc_player_bridge.sling_boundary_status(raw_id))


@play_bp.route('/play/sling/<channel_id>/boundary-ack', methods=['POST'])
def sling_boundary_ack(channel_id: str):
    """fc_player calls this right after a successful Lever 2 local swap, so the
    server-side watchdog (Lever 1) sees the boundary as already handled and skips its
    own redundant adb retune — see fc_player_bridge.mark_boundary_handled_by_client.
    """
    from urllib.parse import unquote as _unquote
    from .. import fc_player_bridge

    raw_id = _unquote(channel_id)
    fc_player_bridge.mark_boundary_handled_by_client(raw_id)
    return ('', 204)


_ISO_DURATION_RE = re.compile(
    r'^P(?:(?P<d>[\d.]+)D)?(?:T(?:(?P<h>[\d.]+)H)?(?:(?P<m>[\d.]+)M)?(?:(?P<s>[\d.]+)S)?)?$')


def _iso_duration_s(value: str | None) -> float | None:
    m = _ISO_DURATION_RE.match(value or '')
    if not m or not any(m.groupdict().values()):
        return None
    parts = {k: float(v) for k, v in m.groupdict().items() if v}
    return (parts.get('d', 0) * 86400 + parts.get('h', 0) * 3600
            + parts.get('m', 0) * 60 + parts.get('s', 0))


def _sling_unbound_live_period(mpd: str) -> str:
    """Let Media3 bound the live period by wall clock instead of its declared length.

    Media3 applies MPD@mediaPresentationDuration (the whole block, e.g. PT7080S) to the
    last period, and a last period with a known end has every segment counted as already
    available. So it buffers past what Sling has published and 404s. mediaPresentationDuration
    is always dropped; the last period's own duration is dropped only while its end is still
    ahead. A block can be several periods with an ad gap between them (365BLK, confirmed
    2026-09-24: period 1 ended at 5223.9s, period 2 started at 5282.0s), and once a period
    has ended its bound is real. Keeping it stops the player at the actual end instead of
    running into segments that will never exist. Earlier periods are left alone — Media3
    bounds them by the next period's start.

    The end of the block itself is not a real end: the next block carries on from it (see
    sling_timeline), so a period that runs to there always loses its bound.
    """
    total_match = re.search(r'<(?:\w+:)?MPD\b[^>]*?\smediaPresentationDuration="([^"]*)"', mpd)
    mpd = re.sub(r'(<(?:\w+:)?MPD\b[^>]*?)\s+mediaPresentationDuration="[^"]*"', r'\1', mpd)
    periods = list(re.finditer(r'<(?:\w+:)?Period\b[^>]*>', mpd))
    if not periods:
        return mpd
    last = periods[-1]
    tag = last.group(0)
    dur_match = re.search(r'\sduration="([^"]*)"', tag)
    if not dur_match:
        return mpd
    ast_match = re.search(r'availabilityStartTime="([^"]+)"', mpd)
    start_match = re.search(r'\sstart="([^"]*)"', tag)
    try:
        ast = datetime.fromisoformat(ast_match.group(1).replace('Z', '+00:00')).timestamp()
        period_end = _iso_duration_s(start_match.group(1)) + _iso_duration_s(dur_match.group(1))
        end = ast + period_end
        total = _iso_duration_s(total_match.group(1)) if total_match else None
        if total is not None and abs(total - period_end) < 1:
            end = None
    except (AttributeError, TypeError, ValueError):
        end = None
    # Sling publishes ~6s ahead of wall clock, so within 4s of the end every segment exists.
    if end is None or end > _time.time() + 4:
        mpd = mpd[:last.start()] + tag.replace(dur_match.group(0), '', 1) + mpd[last.end():]
    return mpd


@play_bp.route('/play/sling/<channel_id>/dash.mpd')
def sling_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest proxy for Sling bridge playback.

    Sling's MPD is currently CORS-open and uses absolute BaseURL entries, so this
    route is mainly a same-origin debug hook matching the other DASH DRM sources.
    Segment URLs stay direct to Sling's CDN.
    """
    from urllib.parse import unquote as _unquote

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'sling', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    # Players refresh this manifest every ~2s (minimumUpdatePeriod), and resolve() is a
    # schedule.qvt call to Sling's API each time — ~1800/hour per viewer. The resolved
    # clipslist URL is fixed for the whole block (.../<block start>/<block end>/
    # spanning_ads.mpd, no token), so reuse it until shortly before the block ends.
    # Expiring 5s early keeps every poll across a transition resolving fresh, as
    # before; the 60s cap bounds staleness if Sling reschedules a block early.
    rdb = _amazon_sht_redis()
    dash_cache_key = f'sling:dash_url:{raw_id}'
    dash_url = None
    if rdb:
        try:
            dash_url = rdb.get(dash_cache_key)
        except Exception:
            pass

    if not dash_url:
        scraper_cls = registry.get('sling')
        if not scraper_cls:
            return _unavailable_response()
        scraper = scraper_cls(config=channel.source.config or {})
        next_boundary = None
        try:
            dash_url = scraper.resolve(channel.stream_url)
        except Exception as e:
            logger.warning('[sling-dash] resolve failed for %s: %s', raw_id[:40], e)
            return _unavailable_response()
        finally:
            if getattr(scraper, '_pending_cache_updates', None):
                try:
                    persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
                except Exception:
                    pass
            if scraper._pending_config_updates:
                try:
                    persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
                except Exception:
                    pass
            next_boundary = getattr(scraper, 'last_schedule_next', None)
            if next_boundary:
                try:
                    from .. import fc_player_bridge
                    fc_player_bridge.note_block_boundary(f'sling:{raw_id}', next_boundary)
                except Exception:
                    pass

        if rdb and dash_url and dash_url.startswith('http') and next_boundary:
            from .. import fc_player_bridge
            boundary_ts = fc_player_bridge.block_boundary_ts(next_boundary)
            ttl = int(min(boundary_ts - _time.time() - 5, 60)) if boundary_ts else 0
            if ttl >= 5:
                try:
                    rdb.setex(dash_cache_key, ttl, dash_url)
                except Exception:
                    pass

    if not dash_url or not dash_url.startswith('http'):
        logger.warning('[sling-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    try:
        r = _requests.get(dash_url, timeout=10, headers={
            'Origin': 'https://watch.sling.com',
            'Referer': 'https://watch.sling.com/',
            'Accept': '*/*',
        })
        r.raise_for_status()
    except Exception as e:
        logger.warning('[sling-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    from ..sling_timeline import join_block
    mpd = join_block(rdb, raw_id, r.text)
    # Sling's manifest embeds a raw <laurl licenseUrl="http://p-drmwv.movetv.com/widevine/proxy"/>
    # inside the Widevine ContentProtection block. Shaka (watch page) and inputstream.adaptive
    # (Kodi bridge) both ignore it in favor of our explicitly configured license server, but
    # Media3/ExoPlayer (FastChannels Player) picks it up instead of the MediaItem-level
    # licenseUri override — confirmed live 2026-08-25 via a 403 straight to movetv.com that never
    # reached our /play/sling/license proxy (which attaches Sling's required auth headers).
    # Stripping it has no legitimate use for any consumer, so it's unconditional.
    # The XML namespace prefix movenetworks uses for these rotates per-fetch (seen: v1:,
    # ms:, move: — confirmed live 2026-08-25), so match any/no prefix rather than a fixed one.
    mpd = re.sub(r'<(?:\w+:)?laurl\b[^>]*/>', '', mpd, flags=re.IGNORECASE)
    mpd = re.sub(r'<(?:\w+:)?laurl\b[^>]*>.*?</(?:\w+:)?laurl>', '', mpd, flags=re.IGNORECASE | re.DOTALL)
    # movenetworks' own custom namespace attribute carrying the same raw proxy URL,
    # attached directly to the generic mp4protection ContentProtection element.
    mpd = re.sub(r'\s+\w+:widevineProxy="[^"]*"', '', mpd, flags=re.IGNORECASE)
    # Each clipslist block is type="dynamic" but declares its full length up front
    # (<Period duration="PT1680S">). A bounded period makes Media3 count every segment in
    # the block as already available (its window comes out dynamic=false), so
    # FastChannels Player buffers past what Sling has actually published (~6s ahead of
    # wall clock), 404s at the edge, and excludes each rendition it tries in turn —
    # sliding down the ladder to 288p. Confirmed live 2026-09-24 through a logging proxy
    # on the bridge stick: ~1.6 segment 404s/s for the whole block, matching a forum
    # report of endless ContainerMediaChunk 404s with a periodically soft picture.
    # Without a declared duration the segment count is unbounded and Media3 limits
    # availability to wall clock, playing suggestedPresentationDelay behind the edge.
    # Block ends don't depend on the period length — the boundary swap/retune
    # (fc_player_bridge) handles those.
    if re.search(r'<(?:\w+:)?MPD\b[^>]*\btype="dynamic"', mpd):
        mpd = _sling_unbound_live_period(mpd)
        # That wall-clock bound is the player's own clock unless the MPD names a time
        # source, and Sling's has no <UTCTiming>: a client running more than ~6s fast
        # would request unpublished segments again. Stamp our (NTP-synced) server time
        # in with the direct scheme — Media3 and Shaka both support it, and it costs no
        # extra round trip.
        if not re.search(r'<(?:\w+:)?UTCTiming\b', mpd):
            now_iso = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'
            mpd = re.sub(
                r'</((?:\w+:)?)MPD>',
                lambda m: (f'<{m.group(1)}UTCTiming schemeIdUri="urn:mpeg:dash:utc:direct:2014" '
                           f'value="{now_iso}"/></{m.group(1)}MPD>'),
                mpd, count=1,
            )

    return Response(
        mpd,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/vidaa/<channel_id>/dash.mpd')
def vidaa_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest proxy for Vidaa's DRM tiles, for the watch page
    and PrismCast bridge. The upstream evrideo manifest has no CORS headers at
    all (unlike its segments, which reflect Origin fine), so proxy the manifest
    body server-side with permissive CORS; segments stay direct."""
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'vidaa', Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel or not channel.stream_url:
        abort(404)

    try:
        r = _requests.get(channel.stream_url, timeout=10, allow_redirects=True)
        r.raise_for_status()
    except Exception as e:
        logger.warning('[vidaa-dash] manifest fetch failed for %s: %s', channel_id, e)
        return _unavailable_response()

    mpd = r.text

    return Response(
        mpd,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/pbs/<channel_id>/dash.mpd')
def pbs_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest proxy for an opt-in PBS DRM station feed — the
    browser/EME path the watch page and PrismCast bridge use.

    PBS's drm_dash_url is a redirect stub (urs-anonymous-detect.pbs.org/redirect/...)
    and CORS on the resolved CDN manifest is unconfirmed, so this proxies the
    manifest body server-side with permissive CORS, same as Philo/Sling.
    """
    from urllib.parse import unquote as _unquote, urljoin as _urljoin

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'pbs', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('pbs')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        dash_url = scraper.resolve_dash(channel.stream_url)
    except Exception as e:
        logger.warning('[pbs-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    finally:
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    if not dash_url or not dash_url.startswith('http'):
        logger.warning('[pbs-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    try:
        r = _requests.get(dash_url, timeout=10, headers={
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                          '(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36',
            'Origin': 'https://player.pbs.org',
            'Referer': 'https://player.pbs.org/',
        })
        r.raise_for_status()
    except Exception as e:
        logger.warning('[pbs-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    # Same issue as Philo: the dynamic MPD includes a <Location> pointing back to
    # PBS's own redirect stub. Shaka honors that on refresh and bypasses this
    # proxy, so strip it — refreshes then keep hitting this same-origin route.
    manifest_text = re.sub(r'<Location>.*?</Location>\s*', '', r.text, flags=re.DOTALL)

    # Some PBS feed packagers (confirmed on the ga-main/PBS-KIDS profiles) omit
    # <BaseURL> and use bare relative SegmentTemplate paths, which the DASH spec
    # resolves against the *manifest's own retrieval URL* — since we're serving
    # this manifest from our own /play/pbs/... URL, Shaka would resolve segments
    # against our origin instead of the real CDN, 404ing every segment. Inject an
    # explicit BaseURL pointing at the real upstream directory (r.url, the final
    # URL after redirects) so relative paths resolve correctly. Other profiles
    # (e.g. kids-main via MediaTailor) already ship an absolute BaseURL — leave
    # those alone.
    if not _mpd_head_has_base(manifest_text):
        upstream_dir = _urljoin(str(r.url), '.')
        manifest_text = re.sub(
            r'(<MPD\b[^>]*>)',
            lambda m: f'{m.group(1)}<BaseURL>{upstream_dir}</BaseURL>',
            manifest_text, count=1,
        )

    return Response(
        manifest_text,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/nbc_tve/<channel_id>/dash.mpd')
def nbc_tve_dash_proxy(channel_id: str):
    """DASH (Widevine) manifest proxy for nbc_tve — drops the Dolby Digital+
    (ec-3) audio AdaptationSet before handing the manifest to Shaka.

    NBC publishes both an ec-3 and a plain AAC (mp4a.40.2) audio track, but
    Chrome refuses to negotiate a Widevine key system at all for ec-3: asking
    for it fails the whole load with Shaka 6001
    (DRM.REQUESTED_KEY_SYSTEM_CONFIG_UNAVAILABLE), verified on Chrome/Windows.
    AAC is therefore the only playable track here, and dropping ec-3 outright
    is more reliable than the player-side `preferredAudioCodecs` hint.

    Also injects a <BaseURL>: NBC's manifest has none and uses relative
    SegmentTemplate paths, which the DASH spec resolves against the manifest's
    own URL — i.e. our /play/... origin — so without it every segment 404s.
    Same fix as pbs_dash_proxy.
    """
    from urllib.parse import unquote as _unquote, urljoin as _urljoin

    raw_id = _unquote(channel_id)
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == 'nbc_tve', Channel.source_channel_id == raw_id)
        .first()
    )
    if not channel:
        abort(404)

    scraper_cls = registry.get('nbc_tve')
    if not scraper_cls:
        return _unavailable_response()
    scraper = scraper_cls(config=channel.source.config or {})
    try:
        dash_url = scraper.resolve(channel.stream_url)
    except Exception as e:
        logger.warning('[nbc-tve-dash] resolve failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()
    finally:
        if getattr(scraper, '_pending_cache_updates', None):
            try:
                persist_source_cache_updates(channel.source_id, scraper._pending_cache_updates, wait=False)
            except Exception:
                pass
        if scraper._pending_config_updates:
            try:
                persist_source_config_updates(channel.source_id, scraper._pending_config_updates, wait=False)
            except Exception:
                pass

    if not dash_url or not dash_url.startswith('http'):
        logger.warning('[nbc-tve-dash] no DASH URL for %s', raw_id[:40])
        return _unavailable_response()

    try:
        r = _requests.get(dash_url, timeout=10, headers={
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                          '(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36',
            'Referer': 'https://www.nbc.com/',
        })
        r.raise_for_status()
    except Exception as e:
        logger.warning('[nbc-tve-dash] manifest fetch failed for %s: %s', raw_id[:40], e)
        return _unavailable_response()

    # Same issue as Philo/PBS: NBC's manifest includes an absolute <Location>
    # pointing straight back at MediaTailor's own origin. Shaka honors that on
    # its next periodic manifest refresh and bypasses this proxy entirely —
    # undoing both the ec-3 audio drop and the injected <BaseURL> below, and
    # breaking playback shortly after it starts. Strip it so refreshes keep
    # hitting this same-origin route.
    manifest_text = re.sub(r'<Location>.*?</Location>\s*', '', r.text, flags=re.DOTALL)

    # NBC publishes two audio AdaptationSets: AAC (mp4a.40.2) and Dolby Digital+
    # (ec-3). Which one actually plays is client-dependent, so make it selectable
    # via ?audio= for diagnosis:
    #   aac (default) — drop ec-3. The only combination that plays under Widevine.
    #   ec3           — drop AAC. Fails with Shaka 6001 on Chrome; kept as a
    #                   diagnostic to re-confirm that, not as a usable mode.
    #   all           — leave both and let the client pick.
    audio_pref = (request.args.get('audio') or 'aac').strip().lower()
    drop_codec = {'aac': 'ec-3', 'ec3': 'mp4a.40.2'}.get(audio_pref)

    def _drop_audio(match):
        return '' if drop_codec and f'codecs="{drop_codec}"' in match.group(0) else match.group(0)

    manifest_text = re.sub(
        r'<AdaptationSet mimeType="audio/mp4".*?</AdaptationSet>\s*',
        _drop_audio, manifest_text, flags=re.DOTALL,
    )

    if not _mpd_head_has_base(manifest_text):
        upstream_dir = _urljoin(str(r.url), '.')
        manifest_text = re.sub(
            r'(<MPD\b[^>]*>)',
            lambda m: f'{m.group(1)}<BaseURL>{upstream_dir}</BaseURL>',
            manifest_text, count=1,
        )

    return Response(
        manifest_text,
        mimetype='application/dash+xml',
        headers={
            'Cache-Control': 'no-cache',
            'Access-Control-Allow-Origin': '*',
        },
    )


@play_bp.route('/play/<source_name>/license', methods=['POST'])
@play_bp.route('/play/<source_name>/license/<channel_id>', methods=['POST'])
def license_proxy(source_name: str, channel_id: str | None = None):
    """DRM license proxy — forwards Widevine challenges to the scraper's license_url
    with source-specific auth headers so clients don't need credentials.
    Pass ?channel_id=<id> for scrapers that need per-channel auth (e.g. Sling)."""
    from ..models import Source
    scraper_cls = registry.get(source_name)
    if not scraper_cls or not getattr(scraper_cls, 'license_url', None):
        abort(404)
    source = Source.query.filter_by(name=source_name).first()
    if not source:
        abort(404)
    challenge = request.get_data()
    if not challenge:
        abort(400)
    if len(challenge) > 65536:
        abort(413)
    # Merge source_cache (e.g. Amazon's channel_pe) over config so the scraper
    # classmethods that read playback envelopes see them — they moved out of config.
    cfg = {**(source.config or {}), **load_source_cache(source.id)}
    channel_id = channel_id or request.args.get('channel_id') or None
    if source_name in AMAZON_DRM_SOURCES and request.args.get('hd') == '1':
        cfg['_amazon_max_video_resolution'] = scraper_cls._NATIVE_MAX_VIDEO_RESOLUTION
    amazon_pe_fingerprint = None
    if source_name in AMAZON_DRM_SOURCES:
        if not channel_id:
            return jsonify({'error': 'Amazon license request is missing channel_id.'}), 400
        pe = scraper_cls._channel_pe_for(cfg, channel_id)
        if not pe:
            logger.warning('[amazon-license] no current playback envelope for %s', channel_id[:40])
            return jsonify({'error': f'{scraper_cls.display_name} playback is unavailable for this channel.'}), 503
        # A refreshed envelope must be used by both the SHT request and the
        # license body in this request, even before the next carousel scrape.
        pe_entry = (cfg.get('channel_pe') or {}).get(channel_id) or {}
        known_expiry = float(pe_entry.get('expiry') or 0) / 1000
        if pe_entry.get('pe') != pe or (known_expiry and known_expiry <= _time.time() + 60):
            cfg['channel_pe'] = {**(cfg.get('channel_pe') or {}), channel_id: {
                **pe_entry, 'pe': pe, 'expiry': int((_time.time() + 300) * 1000),
            }}
        import hashlib as _hashlib
        amazon_pe_fingerprint = _hashlib.sha256(pe.encode('utf-8')).hexdigest()[:16]
    license_url = scraper_cls.get_license_url(cfg, channel_id=channel_id)
    if not license_url:
        abort(404)

    # Fetch (or reuse) the sessionHandoffToken before building the license body.
    # _get_session_handoff_token() calls GetLivePlaybackResources (~500ms) on every
    # invocation because sht_cache is never written anywhere.  Cache the token in
    # Redis so repeated license renewals skip the PRS round-trip.
    sht = None
    if channel_id and source_name in AMAZON_DRM_SOURCES:
        rdb = _amazon_sht_redis()
        cap = cfg.get('_amazon_max_video_resolution') or scraper_cls._MAX_VIDEO_RESOLUTION
        _sht_key = f'amz_sht:{source_name}:{channel_id}:{cap}:{amazon_pe_fingerprint}'
        if rdb:
            try:
                sht = rdb.get(_sht_key)
            except Exception:
                pass
        if not sht:
            sht = scraper_cls._get_session_handoff_token(cfg, channel_id)
            if sht and rdb:
                try:
                    rdb.setex(_sht_key, 600, sht)
                except Exception:
                    pass

    directv_sid = None
    if source_name == 'directv':
        directv_sid, _ = _directv_device_session_id()
        rdb = _amazon_sht_redis()
        identity_key = _directv_identity_cache_key(source.id, directv_sid)
        if request.args.get('reset_identity') == '1' and rdb:
            try:
                rdb.delete(identity_key)
            except Exception:
                pass
        identity_cookie = None
        if rdb:
            try:
                identity_cookie = rdb.get(identity_key) or None
            except Exception:
                identity_cookie = None
        if identity_cookie:
            logger.debug('[directv-license] identity cache hit sid=%s', directv_sid[:8])
        else:
            logger.debug('[directv-license] identity cache miss sid=%s', directv_sid[:8])
        if not identity_cookie:
            identity_cookie, expires_at, activation_payload, activation_status, activation_error = _directv_activate_identity(
                scraper_cls, cfg, challenge,
            )
            if activation_error and _directv_error_requires_reauth(activation_status or 0, activation_error):
                _directv_trigger_reauth(source, f'activation HTTP {activation_status}')
            if identity_cookie and rdb:
                try:
                    rdb.setex(identity_key, _directv_identity_ttl(expires_at), identity_cookie)
                except Exception:
                    pass
            if activation_payload:
                if activation_payload[:2] == b'\x08\x05' and rdb:
                    try:
                        rdb.setex(f'amz_service_cert:{source_name}', 86400, activation_payload)
                    except Exception:
                        pass
                return _directv_response(activation_payload, activation_status or 200, directv_sid)
        if identity_cookie:
            cfg = {**cfg, 'identity_cookie': identity_cookie}

    body, headers = scraper_cls.prepare_license_request(challenge, cfg, channel_id=channel_id, sht=sht)
    headers.setdefault('Content-Type', 'application/octet-stream')
    # Cache the raw challenge in Redis so test scripts can replay it
    if channel_id:
        _rdb = _amazon_sht_redis()
        if _rdb:
            try:
                import base64 as _b64
                _rdb.setex(f'amz_challenge:{channel_id}', 300, _b64.b64encode(challenge))
            except Exception:
                pass
    post_license = getattr(scraper_cls, 'post_license_request', None)

    def _send_license():
        if callable(post_license):
            return post_license(license_url, body, headers, timeout=15)
        return _requests.post(license_url, data=body, headers=headers, timeout=15)

    try:
        r = _send_license()
    except Exception as e:
        logger.warning('[license-proxy] %s request failed: %s', source_name, e)
        abort(502)

    # Philo's DRMtoday token is tied to the channel's playback session. The
    # session cache can outlive the token, so refresh only this channel once
    # after a 403 rather than borrowing another channel's token.
    if r.status_code == 403 and source_name == 'philo' and channel_id:
        try:
            fresh_cfg = {**(source.config or {}), **load_source_cache(source.id)}
            fresh_scraper = scraper_cls(config=fresh_cfg)
            fresh_scraper.expire_cached_dash(channel_id)
            fresh_scraper.resolve(f'philo://{channel_id}')
            if getattr(fresh_scraper, '_pending_cache_updates', None):
                persist_source_cache_updates(source.id, fresh_scraper._pending_cache_updates, wait=False)
            if getattr(fresh_scraper, '_pending_config_updates', None):
                persist_source_config_updates(source.id, fresh_scraper._pending_config_updates, wait=False)
            cfg = {**(source.config or {}), **load_source_cache(source.id)}
            body, headers = scraper_cls.prepare_license_request(
                challenge, cfg, channel_id=channel_id, sht=sht)
            headers.setdefault('Content-Type', 'application/octet-stream')
            logger.info('[philo-license] refreshed playback session after HTTP 403 channel=%s', channel_id)
            r = _send_license()
        except Exception as e:
            logger.warning('[philo-license] channel refresh after HTTP 403 failed: %s', e)

    # Spectrum rejects a license with 401 INVALID_TOKEN when the cached per-stream
    # AST/streamSessionId is reused for a later tune or was minted under an access
    # token that has since been refreshed. Mint a fresh stream session and retry
    # once; the license URL carries streamSessionId, so it's rebuilt too.
    # Disney TVE refuses an expired token (401) or a channel's outdated rights context
    # (403): only a tune renews them, and a player that tunes nothing (a saved
    # recording, hours later) gets the old ones.
    if channel_id and (
            (source_name == 'spectrum' and r.status_code == 401)
            or (source_name == 'disney_tve' and scraper_cls.license_needs_new_stream(r, cfg, channel_id))):
        first_status = r.status_code
        try:
            fresh_cfg = {**(source.config or {}), **load_source_cache(source.id)}
            fresh_scraper = scraper_cls(config=fresh_cfg)
            fresh_scraper.expire_cached_stream(channel_id)
            # Stored stream_url, not rebuilt from channel_id: a Travel Channel
            # is spectrum://travel/<id> and must re-mint with travelChannel=true.
            channel = (
                Channel.query.join(Source)
                .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
                .first()
            )
            fresh_scraper.resolve(channel.stream_url if channel and channel.stream_url
                                  else f'spectrum://{channel_id}')
            if getattr(fresh_scraper, '_pending_cache_updates', None):
                persist_source_cache_updates(source.id, fresh_scraper._pending_cache_updates, wait=False)
            if getattr(fresh_scraper, '_pending_config_updates', None):
                persist_source_config_updates(source.id, fresh_scraper._pending_config_updates, wait=False)
            cfg = {**(source.config or {}), **load_source_cache(source.id)}
            license_url = scraper_cls.get_license_url(cfg, channel_id=channel_id) or license_url
            body, headers = scraper_cls.prepare_license_request(
                challenge, cfg, channel_id=channel_id, sht=sht)
            headers.setdefault('Content-Type', 'application/octet-stream')
            logger.info('[%s-license] minted a fresh stream session after HTTP %s '
                        'request_id=%s channel=%s: %s',
                        source_name, first_status, getattr(g, 'request_id', '-'), channel_id,
                        (r.content or b'')[:200])
            r = _send_license()
            logger.info('[%s-license] license retry completed request_id=%s channel=%s '
                        'status=%d bytes=%d',
                        source_name, getattr(g, 'request_id', '-'), channel_id, r.status_code, len(r.content or b''))
        except Exception as e:
            logger.warning('[%s-license] channel refresh after HTTP %s failed '
                           'request_id=%s channel=%s: %s',
                           source_name, first_status, getattr(g, 'request_id', '-'), channel_id, e)
    logger.debug('[license-proxy] %s channel=%s -> HTTP %s (%d bytes)',
                 source_name, channel_id or '-', r.status_code, len(r.content))
    if r.status_code >= 400:
        _record_proxy_failure(
            label=f'{source_name}-license',
            request_id=getattr(g, 'request_id', '-'),
            upstream_status=r.status_code,
            bytes_sent=len(r.content or b''),
            error=f'license HTTP {r.status_code}',
        )
        logger.warning(
            '[license-proxy] %s request_id=%s channel=%s upstream returned HTTP %s '
            '(%d bytes): %s',
            source_name, getattr(g, 'request_id', '-'), channel_id or '-',
            r.status_code, len(r.content or b''),
            (r.content or b'')[:300],
        )
    response_bytes = scraper_cls.process_license_response(r.content)
    # Some license servers (e.g. PBS's proxy.drm.pbs.org) report failure with an HTTP
    # 2xx and a JSON error envelope in the body instead of a real 4xx/5xx. Handing that
    # straight to the CDM produces a confusing DRM.LICENSE_RESPONSE_REJECTED instead of
    # an obvious network error, so report it as one here.
    _effective_status = r.status_code
    _is_error_body = getattr(scraper_cls, 'is_license_error_response', None)
    if callable(_is_error_body) and r.status_code < 400 and _is_error_body(response_bytes):
        _effective_status = 502
        logger.warning(
            '[license-proxy] %s channel=%s upstream returned HTTP %s but the body looks '
            'like an error envelope — reporting 502: %s',
            source_name, channel_id or '-', r.status_code, (response_bytes or b'')[:300],
        )
        _record_proxy_failure(
            label=f'{source_name}-license',
            request_id=getattr(g, 'request_id', '-'),
            upstream_status=r.status_code,
            bytes_sent=len(response_bytes or b''),
            error='license response looks like an error envelope despite HTTP 2xx',
        )
    # If Amazon returned a SERVICE_CERTIFICATE (Widevine type 5), cache it for
    # the /certificate endpoint so Shaka can pre-fetch it via serverCertificateUri.
    if response_bytes and response_bytes[:2] == b'\x08\x05':
        _rdb = _amazon_sht_redis()
        if _rdb:
            try:
                _rdb.setex(f'amz_service_cert:{source_name}', 86400, response_bytes)
            except Exception:
                pass
    if source_name == 'directv' and r.status_code == 403:
        _rdb = _amazon_sht_redis()
        if _rdb and directv_sid:
            try:
                _rdb.delete(_directv_identity_cache_key(source.id, directv_sid))
            except Exception:
                pass
        if _directv_error_requires_reauth(r.status_code, r.content):
            _directv_trigger_reauth(source, f'license HTTP {r.status_code}')
        logger.warning('[directv-license] license HTTP 403 channel=%s body=%s',
                       channel_id or '-', r.content[:500])
    if source_name == 'directv' and directv_sid:
        return _directv_response(response_bytes, _effective_status, directv_sid)
    return Response(response_bytes, status=_effective_status, content_type='application/octet-stream')


@play_bp.route('/play/<source_name>/certificate', methods=['GET'])
def license_certificate(source_name: str):
    """Return the Widevine service certificate for this source so Shaka can configure
    privacy-mode license requests (serverCertificateUri). Prefer a scraper's dedicated
    certificate endpoint when it has one; otherwise use Widevine's legacy two-byte
    SERVICE_CERTIFICATE_REQUEST against the normal license endpoint."""
    from ..models import Source
    scraper_cls = registry.get(source_name)
    if not scraper_cls or not getattr(scraper_cls, 'license_url', None):
        abort(404)
    source = Source.query.filter_by(name=source_name).first()
    if not source:
        abort(404)
    # Try cache first
    _rdb = _amazon_sht_redis()
    if _rdb:
        try:
            cached = _rdb.get(f'amz_service_cert:{source_name}')
            if cached:
                return Response(cached, status=200, content_type='application/octet-stream')
        except Exception:
            pass
    cfg = {**(source.config or {}), **load_source_cache(source.id)}

    # Prefer a source-native certificate endpoint when the scraper has one (Cox Contour
    # did: its /license endpoint returned an outer SignedMessage wrapper that Android
    # refuses to install as a service certificate).
    fetch_service_certificate = getattr(scraper_cls, 'fetch_service_certificate', None)
    if callable(fetch_service_certificate):
        try:
            cert_bytes = fetch_service_certificate(cfg, timeout=15)
        except Exception as e:
            logger.warning('[cert] %s dedicated fetch failed: %s', source_name, e)
            abort(502)
        if cert_bytes:
            if _rdb:
                try:
                    _rdb.setex(f'amz_service_cert:{source_name}', 86400, cert_bytes)
                except Exception:
                    pass
            return Response(cert_bytes, status=200, content_type='application/octet-stream')
        abort(502)

    # Generic fallback: fetch live with a minimal SERVICE_CERTIFICATE_REQUEST challenge.
    # Merge source_cache (Amazon channel_pe) over config — see license_proxy.
    dummy_challenge = b'\x08\x04'  # Widevine SERVICE_CERTIFICATE_REQUEST
    channel_id = request.args.get('channel_id') or None
    license_url = scraper_cls.get_license_url(cfg, channel_id=channel_id)
    if not license_url:
        abort(404)
    body, headers = scraper_cls.prepare_license_request(dummy_challenge, cfg, channel_id=channel_id, sht='')
    try:
        r = _requests.post(license_url, data=body, headers=headers, timeout=15)
    except Exception as e:
        logger.warning('[cert] %s fetch failed: %s', source_name, e)
        abort(502)
    cert_bytes = scraper_cls.process_license_response(r.content)
    if cert_bytes and cert_bytes[:2] == b'\x08\x05':
        rdb = _amazon_sht_redis()
        if rdb:
            try:
                rdb.setex(f'amz_service_cert:{source_name}', 86400, cert_bytes)
            except Exception:
                pass
        return Response(cert_bytes, status=200, content_type='application/octet-stream')
    logger.warning('[cert] %s returned unexpected response (not a service certificate)', source_name)
    abort(502)




def _save_playback_updates(source_id, scraper):
    from ..extensions import db

    # Like other play routes, use the short lock timeout. A deferred cache
    # write must not replace an entitlement error or discard a usable tune.
    for persist, updates in ((persist_source_config_updates, scraper._pending_config_updates),
                             (persist_source_cache_updates, scraper._pending_cache_updates)):
        if updates:
            try:
                persist(source_id, updates, wait=False)
            except Exception as exc:
                db.session.rollback()
                logger.warning('[playback] source %s persistence failed (%s)', source_id, type(exc).__name__)


def resolve_playback(channel, drm):
    """Resolve an external tune and save the credentials needed by subsequent requests."""
    scraper = registry.get(channel.source.name)(config=channel.source.config or {})
    try:
        if drm == 'fairplay':
            session = scraper.resolve_fairplay(channel.stream_url)
            if session and not (session.get('license_url') and scraper.fairplay_certificate_url):
                return scraper, None
        else:
            session = {'manifest': scraper.resolve(channel.stream_url)}
        if not session or not (session.get('manifest') or '').startswith(('https://', 'http://')):
            return scraper, None
        return scraper, session
    finally:
        _save_playback_updates(channel.source_id, scraper)


def _fairplay_channel(source_name, channel_id):
    from .external_player import _catalog_channel
    cls = registry.get(source_name)
    if not cls or 'fairplay' not in cls.playback_drm or not channel_id:
        abort(404)
    channel = _catalog_channel(source_name, channel_id)
    if channel is None:
        abort(404)
    if _channel_is_retired(channel):
        abort(410)
    return channel


def _fairplay_session(channel):
    try:
        scraper, session = resolve_playback(channel, 'fairplay')
    except Exception as exc:
        logger.warning('[fairplay] resolve failed (%s)', type(exc).__name__)
        abort(502)
    if not session:
        abort(502)
    return scraper, session


@play_bp.get('/play/<source_name>/<channel_id>/fairplay.m3u8')
def fairplay_manifest(source_name, channel_id):
    channel = _fairplay_channel(source_name, channel_id)
    _, session = _fairplay_session(channel)
    response = redirect(session['manifest'], 302)
    response.cache_control.no_store = True
    return response


@play_bp.get('/play/<source_name>/fairplay/certificate')
def fairplay_certificate(source_name):
    _fairplay_channel(source_name, request.args.get('channel_id'))
    url = registry.get(source_name).fairplay_certificate_url
    key = 'fairplay:cert:' + hashlib.sha256(url.encode()).hexdigest()
    redis = _amazon_sht_redis()
    if redis:
        try:
            cached = redis.get(key)
            if cached:
                return Response(base64.b64decode(cached, validate=True), mimetype='application/octet-stream')
        except Exception:
            logger.debug('[fairplay] certificate cache unavailable')
    try:
        result = _requests.get(url, timeout=15)
        result.raise_for_status()
    except _requests.RequestException:
        abort(502)
    mime = result.headers.get('Content-Type', '').lower()
    if (result.status_code != 200 or not result.content.strip() or mime.startswith('text/')
            or 'json' in mime or 'xml' in mime or result.content.lstrip().startswith((b'<', b'{', b'['))):
        abort(502)
    if redis:
        try:
            redis.setex(key, 86400, base64.b64encode(result.content).decode('ascii'))
        except Exception:
            logger.debug('[fairplay] certificate cache write failed')
    return Response(result.content, mimetype='application/octet-stream')


@play_bp.post('/play/<source_name>/fairplay/license')
def fairplay_license(source_name):
    channel = _fairplay_channel(source_name, request.args.get('channel_id'))
    key_uri = request.headers.get('X-FC-Key-URI', '')
    spc = request.stream.read(131073)
    if len(spc) > 131072:
        abort(413)
    if not spc or not key_uri.startswith('skd://') or not key_uri[6:].strip():
        abort(400)
    scraper = registry.get(source_name)(config=channel.source.config or {})
    try:
        for attempt in range(2):
            session = scraper.resolve_fairplay(channel.stream_url)
            if not session:
                raise ValueError('Missing FairPlay session')
            try:
                ckc = scraper.fairplay_license(spc, key_uri, session)
                break
            except _requests.HTTPError as exc:
                # Retire rejected credentials even if the single retry fails.
                if not scraper.expire_rejected_fairplay(channel.stream_url, exc.response) or attempt:
                    raise
    except Exception as exc:
        logger.warning('[fairplay] license failed (%s)', type(exc).__name__)
        abort(502)
    finally:
        _save_playback_updates(channel.source_id, scraper)
    if not ckc:
        abort(502)
    return Response(ckc, mimetype='application/octet-stream', headers={'Cache-Control': 'no-store'})


@play_bp.route('/play/<source_name>/<channel_id>.m3u8')
def play(source_name: str, channel_id: str):
    client_ip = _client_ip()
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        logger.warning('[play] request ip=%s unknown channel %s/%s', client_ip, source_name, channel_id)
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()

    # The admin watch-page preview appends ?preview=1 — a read-only "does this
    # play?" check. A failure on a preview must NOT auto-disable the channel or
    # drop its number (previewing a review-status channel the account isn't
    # entitled to would otherwise retire it); we still resolve and report why.
    _is_preview = request.args.get('preview') == '1'

    # A web page (custom, or a capture_page source's channel) is recorded by
    # Built-in Capture, like any capture channel.
    from ..capture.pageurl import is_page_channel
    if is_page_channel(channel):
        from ..capture import is_active as _capture_active
        if not _capture_active():
            return Response('This channel is a web page, which needs Built-in Capture. '
                            'Install and turn it on first (Settings > Built-in Capture).',
                            status=503, mimetype='text/plain')
        return redirect(f'{request.host_url.rstrip("/")}/play/capture/{channel.id}.m3u8', 302)

    # Custom channels log full detail (incl. cache/resolver) via _log_custom_play_path.
    # CNN's dash.mpd is refetched through here every 4s for as long as it plays
    # (cnn_manifest_response); the tune itself is logged by the bridge trigger or the
    # watch page, and a new CNN stream session by cnn_tve.resolve(). A dash.mpd
    # refresh (the same client within 30 s) logs nothing at all, like the routes
    # in _UNLOGGED_DASH_ENDPOINTS.
    _dash_refresh = (request.path.endswith('/dash.mpd')
                     and not _new_dash_tune(source_name, channel_id, client_ip))
    _quiet = (source_name == 'custom' or _dash_refresh
              or (source_name == 'cnn_tve' and request.path.endswith('/dash.mpd')))
    _log_play_req = logger.debug if _quiet else logger.info
    if not _dash_refresh:
        _log_play_req(
            '[play] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s',
            getattr(g, 'request_id', '-'), client_ip, source_name, channel_id, channel.name,
            '' if _quiet else log_numbers(channel),
        )

    if source_name == 'samsung':
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/samsung/{encoded_id}/proxy.m3u8?via=play",
            302,
        )

    # FOX TVE is not architecturally uniform: fox_weather is served as a static
    # PLAYLIST-TYPE:VOD Uplynk asset with a frozen MEDIA-SEQUENCE that our proxy
    # rewrites into a live-looking one (removing the proxy would break it), and
    # fox_news/fox_business need 247.fox*.com segment auth-query rewriting. Both
    # genuinely need the manifest proxy. The fox_sports_* channels (FS1/FS2/FOX/
    # BTN/Deportes/Soccer Plus) are the opposite: resolve_fox_sports_hls() mints
    # a fresh, uncached DVP session on every single client poll (~0.87s Fox API
    # round trip each time) even though they're genuinely live-tagged already and
    # need no rewriting — confirmed via live testing 2026-08-06 that the derived
    # media playlist URL stays valid and correctly advancing for 2+ minutes past
    # the master ticket's own ~90s expiry, same shape as the FOX One stutter fix.
    if source_name == 'fox_tve' and channel.source_channel_id in _FOX_TVE_PROXY_REQUIRED_CHANNELS:
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/{source_name}/{encoded_id}/proxy.m3u8",
            302,
        )

    # Paramount+ matches: the AES-128 key needs the account's token, so the
    # playlists go through the proxy that routes key requests through us.
    # Local CBS (local:*) needs it to hold the stream's session cookie.
    # Paramount+ Channels (channel:<slug>) are Widevine DASH and take the
    # normal resolve + 302 path below.
    # A match can instead be Widevine DASH: the bridges load it from dash.mpd
    # (the normal resolve below), and anyone else is handed to a bridge.
    if source_name == 'paramount' and channel.source_channel_id.startswith(('event:', 'local:')):
        from ..scrapers.paramount import channel_is_drm_event
        if not channel_is_drm_event(channel):
            from urllib.parse import quote as _quote
            encoded_id = _quote(channel.source_channel_id, safe='')
            return redirect(
                f"{request.host_url.rstrip('/')}/play/paramount/{encoded_id}/proxy.m3u8",
                302,
            )
        if not request.path.endswith('/dash.mpd'):
            return _drm_event_handoff(channel)

    # Free Networks whose playlists need rewriting (Network.proxied, e.g.
    # TrillerTV's CloudFront signature) go through the Free Networks proxy.
    if source_name == 'free_networks' and _free_networks_needs_proxy(channel):
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/free_networks/{encoded_id}/proxy.m3u8",
            302,
        )

    # NCAA 24/7: Warner's variant playlists have a blank line after the header
    # EXT-X-MAP that panics Channels DVR's parser; the relay drops it.
    if source_name == 'ncaa' and channel.source_channel_id.startswith('station:'):
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/ncaa/{encoded_id}/proxy.m3u8",
            302,
        )

    # TBS/TNT/truTV/TCM: their Akamai tokens break in clients that normalize URL
    # escapes, so everything below the master goes through the proxy.
    if source_name == 'warner_tve':
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/warner_tve/{encoded_id}/proxy.m3u8",
            302,
        )

    # Pluto with "Route playlists through FastChannels": the stitcher picks ads by
    # the IP fetching the playlists, so the proxy fetches them with the channel
    # region's X-Forwarded-For. A 302 straight to the stitcher would leave a
    # viewer outside that region with the looping error slate in every break (#92).
    # 'local' already uses the server's own IP, so it gains nothing from the proxy.
    if source_name == 'pluto' and (channel.stream_url or '').startswith('pluto://') \
            and not channel.stream_url.startswith('pluto://local/'):
        from ..scrapers.pluto import routes_playlists as _pluto_routes_playlists
        if _pluto_routes_playlists(channel.source.config):
            from urllib.parse import quote as _quote
            encoded_id = _quote(channel.source_channel_id, safe='')
            return redirect(
                f"{request.host_url.rstrip('/')}/play/pluto/{encoded_id}/proxy.m3u8",
                302,
            )

    # NBC and PBS's DASH manifests have no BaseURL and relative segment paths.
    # A 302 straight to them works only in clients that resolve those against
    # the 302's target; ffmpeg's dash demuxer resolves them against this URL
    # and asks us for the segments. Their dash.mpd proxies add the BaseURL.
    if source_name == 'nbc_tve' or (source_name == 'pbs' and (channel.stream_type or '').lower() == 'dash'):
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        _new_dash_tune(source_name, channel.source_channel_id, client_ip)    # logged above
        return redirect(
            f"{request.host_url.rstrip('/')}/play/{source_name}/{encoded_id}/dash.mpd",
            302,
        )

    scraper_cls = registry.get(source_name)
    scraper = None
    # Distinguish a confirmed-dead channel (permanent — being auto-disabled) from
    # a transient resolve failure (timeout, CDN hiccup, expired token). They get
    # different HTTP responses below so clients back off correctly.
    resolve_dead = False
    resolve_error = None
    if scraper_cls:
        scraper = scraper_cls(config=channel.source.config or {})
        try:
            resolved_url = scraper.resolve(channel.stream_url)
        except StreamDeadError as e:
            logger.error(
                '[play] channel confirmed dead ip=%s source=%s channel_id=%s channel_name=%s: %s',
                client_ip, source_name, channel_id, channel.name, e,
            )
            resolved_url = None
            if _is_preview:
                resolve_error = str(e)
            else:
                trigger_channel_auto_disable(channel.id, 'Dead')
                resolve_dead = True
        except TVENotAuthorizedError as e:
            # A definitive "no" from Adobe Pass (the TV-provider account
            # simply isn't entitled to this network) — same certainty class
            # as StreamDeadError, not a transient resolve failure, so it
            # gets the same immediate-disable treatment instead of silently
            # retrying this exact doomed resolve() on every future play
            # request. Audit already special-cases this identically (see
            # run_stream_audit's own TVENotAuthorizedError branch); this was
            # the one place it fell through to the generic branch below
            # instead (confirmed live 2026-08-17: Discovery TVE's TLC).
            logger.error(
                '[play] channel not authorized ip=%s source=%s channel_id=%s channel_name=%s: %s',
                client_ip, source_name, channel_id, channel.name, e,
            )
            resolved_url = None
            if _is_preview:
                resolve_error = str(e)
            else:
                trigger_channel_auto_disable(channel.id, 'NotAuthorized')
                resolve_dead = True
        except TVEAuthError as e:
            # A missing or expired TV-provider sign-in is an expected 503,
            # not an unhandled scraper failure. The per-network settings row
            # carries the actionable sign-in message.
            logger.warning(
                '[play] TVE authorization unavailable request_id=%s source=%s channel_id=%s: %s',
                getattr(g, 'request_id', '-'), source_name, channel_id, e,
            )
            resolved_url = None
            resolve_error = str(e)
        except Exception as e:
            logger.error(
                '[play] resolve failed request_id=%s ip=%s source=%s channel_id=%s channel_name=%s: %s',
                getattr(g, 'request_id', '-'), client_ip, source_name, channel_id, channel.name, e,
            )
            resolved_url = None
            resolve_error = str(e)
        finally:
            from ..extensions import db
            if scraper._pending_config_updates:
                try:
                    persist_source_config_updates(
                        channel.source_id,
                        scraper._pending_config_updates,
                        wait=False,
                    )
                except Exception as ce:
                    db.session.rollback()
                    logger.warning('[play] failed to persist config updates: %s', ce)
            if getattr(scraper, '_pending_cache_updates', None):
                try:
                    persist_source_cache_updates(
                        channel.source_id,
                        scraper._pending_cache_updates,
                        wait=False,
                    )
                except Exception as ce:
                    db.session.rollback()
                    logger.warning('[play] failed to persist cache updates: %s', ce)
            if getattr(scraper, '_requested_rescrape', False):
                try:
                    from .tasks import trigger_scrape
                    trigger_scrape(source_name)
                    logger.info('[play] triggered background rescrape for %s after resolve failure', source_name)
                except Exception as rs_e:
                    logger.warning('[play] trigger_scrape failed for %s: %s', source_name, rs_e)
    else:
        resolved_url = channel.stream_url

    if not resolved_url or not resolved_url.startswith(('http://', 'https://')):
        return _gone_response() if resolve_dead else _unavailable_response(resolve_error)

    # STIRR channels resolve to URLs with IP-bound session tokens — proxy all
    # Stirr streams so every manifest fetch goes through the server IP, regardless
    # of which CDN (ssai.aniview.com, weathernationtv.com, etc.) is serving.
    if source_name == 'stirr':
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/stirr/{encoded_id}/proxy.m3u8",
            302,
        )

    # beIN: the CDN address expires mid-stream (see _bein_playlist).
    if source_name == 'bein_connect':
        return redirect(
            f"{request.host_url.rstrip('/')}/play/bein_connect/{_url_quote(channel.source_channel_id, safe='')}/proxy.m3u8",
            302,
        )

    # C-SPAN floor feeds: manifests are open but segments are Referer-gated, so
    # every stream goes through the manifest proxy (which rewrites segments through
    # the Referer-adding segment proxy).
    if source_name == 'cspan':
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        return redirect(
            f"{request.host_url.rstrip('/')}/play/cspan/{encoded_id}/proxy.m3u8",
            302,
        )

    # Custom channels with a page_url: re-detect the stream URL at play time
    # (TTL-cached so the page fetch only runs once per 5 minutes).
    custom_lookup = {'path': 'stored', 'resolver': '-', 'elapsed_ms': 0}
    if source_name == 'custom' and channel.page_url:
        fresh_url, custom_headers, custom_lookup = _redetect_custom_stream_with_info(channel)
        if fresh_url:
            resolved_url = fresh_url
    else:
        custom_headers = channel.custom_headers or {}

    # For custom channels that currently resolve to a direct video clip instead
    # of HLS, either hand the client the raw MP4 directly or fall back to the
    # synthetic live manifest for other direct-video types.
    if source_name == 'custom' and channel.page_url and resolved_url:
        has_proxy_headers = bool(custom_headers)
        if _url_is_hls(resolved_url):
            _needs_relay = (
                getattr(channel, 'proxy_segments', False)
                or has_proxy_headers
                or bool((channel.custom_headers or {}).get('_session_variants'))
            )
            if _needs_relay:
                from urllib.parse import quote as _quote
                encoded_id = _quote(channel.source_channel_id, safe='')
                _log_custom_play_path(
                    client_ip=client_ip,
                    channel=channel,
                    channel_id=channel_id,
                    lookup=custom_lookup,
                    resolved_url=resolved_url,
                    redirect_kind='hls-proxy',
                )
                return redirect(
                    f"{request.host_url.rstrip('/')}/play/custom/{encoded_id}/proxy.m3u8",
                    302,
                )
        elif (channel.stream_type or '').lower() == 'mp4':
            if has_proxy_headers:
                from urllib.parse import quote as _quote
                encoded_id = _quote(channel.source_channel_id, safe='')
                _log_custom_play_path(
                    client_ip=client_ip,
                    channel=channel,
                    channel_id=channel_id,
                    lookup=custom_lookup,
                    resolved_url=resolved_url,
                    redirect_kind='direct-proxy',
                )
                return redirect(
                    f"{request.host_url.rstrip('/')}/play/custom/{encoded_id}/direct",
                    302,
                )
            _log_custom_play_path(
                client_ip=client_ip,
                channel=channel,
                channel_id=channel_id,
                lookup=custom_lookup,
                resolved_url=resolved_url,
                redirect_kind='direct-mp4',
            )
            return redirect(resolved_url, 302)
        else:
            from urllib.parse import quote as _quote
            encoded_id = _quote(channel.source_channel_id, safe='')
            _log_custom_play_path(
                client_ip=client_ip,
                channel=channel,
                channel_id=channel_id,
                lookup=custom_lookup,
                resolved_url=resolved_url,
                redirect_kind='synthetic-live',
            )
            return redirect(
                f"{request.host_url.rstrip('/')}/play/custom/{encoded_id}/live.m3u8",
                302,
            )

    # Custom channels with segment proxying, required headers, or session-variant
    # masters: serve a manifest proxy so the client never needs to send custom
    # headers and stale session tokens are transparently refreshed.
    if source_name == 'custom' and (
        getattr(channel, 'proxy_segments', False)
        or custom_headers
        or bool((channel.custom_headers or {}).get('_session_variants'))
    ):
        from urllib.parse import quote as _quote
        encoded_id = _quote(channel.source_channel_id, safe='')
        _log_custom_play_path(
            client_ip=client_ip,
            channel=channel,
            channel_id=channel_id,
            lookup=custom_lookup,
            resolved_url=resolved_url,
            redirect_kind='proxy',
        )
        return redirect(
            f"{request.host_url.rstrip('/')}/play/custom/{encoded_id}/proxy.m3u8",
            302,
        )

    # TCL channels routed through FutureToday/Publica's SSAI pipeline: the
    # manifest CDN (getpublica.com) sets CORS correctly, but the content
    # segments it stitches in live on a separate origin (e.g. cachefly.net)
    # that sends none at all, blocking Shaka's browser fetch(). Gated on the
    # resolved host (not the stored source= tag) so any future TCL channel
    # that resolves through this same CDN picks up the proxy automatically.
    if source_name == 'tcl' and resolved_url:
        from urllib.parse import urlsplit as _urlsplit
        if _urlsplit(resolved_url).netloc.lower().endswith('.getpublica.com'):
            from urllib.parse import quote as _quote
            encoded_id = _quote(channel.source_channel_id, safe='')
            return redirect(
                f"{request.host_url.rstrip('/')}/play/tcl/{encoded_id}/proxy.m3u8",
                302,
            )

    # Fire-and-forget manifest check — detect DRM or dead streams without
    # blocking the redirect. The check runs in a background thread so Channels
    # DVR gets the 302 immediately, avoiding 504s on slow upstream sources.
    #
    # Skip for muxed/non-HLS streams (e.g. HDHomeRun MPEG-TS): the probe parses
    # HLS manifests, so it's useless here, AND a plain GET on a continuous live
    # TS never trips its inactivity timeout — it would buffer the stream forever
    # and pin a tuner. LAN OTA streams also can't carry DRM, so there's nothing
    # to detect.
    _is_muxed = (channel.stream_type or '').lower() in ('mpegts', 'ts', 'mp4')
    # A user's playlist isn't probed either. Its provider may count every
    # connection against a stream limit, and this fetch comes from the server
    # — a second IP alongside the viewer's player. It's also the user's own
    # list: a VOD or DRM entry in it is theirs to keep or remove, not ours to
    # auto-disable.
    _is_playlist = is_playlist_source(source_name)
    _manifest_check = getattr(scraper_cls, 'play_manifest_check', True) if scraper_cls else True
    # A Widevine match is DRM on purpose; the check would disable it.
    _drm_match = source_name == 'paramount' and channel.source_channel_id.startswith('event:')
    if (channel.is_active and resolved_url and resolved_url.startswith('http')
            and not _is_muxed and not _is_playlist and not _drm_match and _manifest_check
            and not _is_preview):
        from flask import current_app
        _app = current_app._get_current_object()
        _channel_id = channel.id
        _source_name = source_name
        _source_id = channel.source_id
        _already_bridged = bool(channel.requires_drm_bridge)
        def _bg_check():
            import requests
            # Use a plain session without retry adapters — this is a one-shot
            # health probe; retries just add latency in the background thread.
            s = requests.Session()
            reason, stream_info = _check_manifest(resolved_url, s)
            # Refresh the resolution/codec badge off the same manifest fetch, for the
            # redirect-to-CDN sources that reach this generic path (xumo/roku/plex/
            # localnow). Proxied sources (stirr) refresh in their own proxy
            # endpoints instead. Only write when the displayed summary changes, so the
            # per-tune probe doesn't churn the DB on volatile session metadata.
            if stream_info:
                with _app.app_context():
                    try:
                        from ..extensions import db
                        _ch = db.session.get(Channel, _channel_id)
                        if _ch is not None and (
                            _stream_info_summary(_ch.stream_info) != _stream_info_summary(stream_info)
                        ):
                            _ch.stream_info = stream_info
                            db.session.commit()
                            logger.debug('[play] refreshed stream_info for channel %s: %s',
                                         _channel_id, stream_info.get('max_resolution') or '?')
                    except Exception as _si_exc:
                        from ..extensions import db
                        db.session.rollback()
                        logger.debug('[play] stream_info refresh failed for channel %s: %s',
                                     _channel_id, _si_exc)
            if not reason:
                return
            if reason == 'Unauthorized' and _source_name == 'roku':
                # OSM session token has expired. Clear both osm_session AND
                # stream_url_cache — all cached OSM URLs embed the same stale
                # token, and _load_stream_url_cache() would otherwise extract it
                # and rebuild _osm_session from the cache, defeating the clear.
                logger.warning('[play] Roku OSM token expired (401) — clearing osm_session and stream_url_cache')
                with _app.app_context():
                    try:
                        # osm_session + stream_url_cache now live in source_cache;
                        # None overwrites the row value, which the loaders treat as empty.
                        persist_source_cache_updates(_source_id, {
                            'osm_session': None,
                            'stream_url_cache': None,
                        }, wait=False)
                    except Exception as e:
                        logger.warning('[play] failed to clear osm_session: %s', e)
                return
            with _app.app_context():
                # A bridged channel is SUPPOSED to be DRM — run_channel_auto_disable
                # would just return "already bridged". Skip enqueuing that no-op
                # job (and its alarming "auto-disable" log line) on every tune. Same
                # condition as the job's, so a setup with no bridge still disables.
                if (reason.startswith('DRM') and _already_bridged
                        and getattr(registry.get(_source_name), 'license_url', None)):
                    from ..drm_bridge import drm_bridge_mode_for
                    if drm_bridge_mode_for(_source_name):
                        return
                trigger_channel_auto_disable(_channel_id, reason)

        threading.Thread(target=_bg_check, daemon=True).start()

    if not _dash_refresh:
        logger.debug(
            '[play] redirect request_id=%s ip=%s source=%s channel_id=%s channel_name=%s → %s',
            getattr(g, 'request_id', '-'), client_ip, source_name, channel_id, channel.name,
            # A playlist URL can carry its key in the path.
            _redact_url(resolved_url) if source_name == 'custom' or is_playlist_source(source_name) else resolved_url[:80],
        )
    if source_name == 'custom':
        _log_custom_play_path(
            client_ip=client_ip,
            channel=channel,
            channel_id=channel_id,
            lookup=custom_lookup,
            resolved_url=resolved_url,
            redirect_kind='direct',
        )
    if source_name == 'cnn_tve':
        return cnn_manifest_response(resolved_url, renew=lambda: _renew_cnn_stream(scraper, channel))
    if source_name == 'hbomax' and request.path.endswith('/dash.mpd'):
        try:
            r = _requests.get(resolved_url, timeout=10)
            r.raise_for_status()
        except Exception as e:
            logger.warning('[hbomax] manifest fetch failed: %s', e)
            return _unavailable_response()
        return hbomax_manifest_response(r, channel_id)
    if _is_hudl_master(resolved_url):
        return hudl_master_response(resolved_url)
    # Plex ad-break segment URLs have no extension, which ends the stream in
    # strict FFmpeg players; the proxy playlists add one (see plex_proxy).
    if source_name == 'plex':
        return redirect(_plex_playlist_url(resolved_url, channel=channel.stream_url) or resolved_url, 302)
    return redirect(resolved_url, 302)


from ..drm_bridge import DRM_BRIDGE_TRUSTED_SOURCES as _DRM_BRIDGE_TRUSTED_SOURCES


@play_bp.route('/play/fc-player/warm-stop-ack', methods=['POST'])
def fc_player_warm_stop_ack():
    """fc_player's warmStop() calls this right after ah4c tells it a viewer
    disconnected, so the block-boundary watchdog stops tracking a channel nobody's
    watching anymore — see fc_player_bridge.clear_active_channel_tracking. Generic
    across sources (channel_key is 'source:id', not sling-specific like the
    boundary-status/-ack routes), since warm_stop itself applies to any bridged
    source, not just Sling's clipslist channels.
    """
    from .. import fc_player_bridge

    channel_key = (request.args.get('channel_key') or '').strip()
    fc_player_bridge.clear_active_channel_tracking(channel_key)
    return ('', 204)


@play_bp.route('/play/fc-player/<source_name>/<channel_id>.m3u8')
def play_fc_player_bridge(source_name: str, channel_id: str):
    """
    Single play URL for the FastChannels Player bridge feed, triggering the
    FastChannels Player app (app/fc_player/) over adb:
      - normal channel -> identical to /play/<source>/<id>.m3u8 (resolve + 302 to CDN)
      - bridge channel -> trigger_channel() on the device, then redirect to the
        encoder's fixed stream URL immediately (speed-first design — return as soon as
        the device acknowledges the trigger, don't wait for real decode to start).
    """
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()

    from ..scrapers.paramount import channel_is_drm_event
    needs_bridge = source_name in _DRM_BRIDGE_TRUSTED_SOURCES and bool(
        channel.requires_drm_bridge or (source_name == 'paramount' and channel_is_drm_event(channel)))
    if not needs_bridge:
        return play(source_name, channel_id)

    from .. import fc_player_bridge
    from ..models import AppSettings

    settings = AppSettings.get()
    encoder_url = settings.effective_fc_player_bridge_encoder_url()
    ah4c_url = settings.effective_fc_player_bridge_ah4c_url()
    if not fc_player_bridge.hardware_bridge_active(settings):
        logger.error(
            '[fc-player] play request for %s/%s but no hardware capture path is enabled/configured',
            source_name, channel_id,
        )
        return Response('Hardware capture is not enabled or configured.\n', status=503, mimetype='text/plain')

    try:
        extras = fc_player_bridge.prepare_player_extras(channel, request.host_url)
    except fc_player_bridge.PlayerPrepareError as e:
        logger.error('[fc-player] %s for %s/%s', e, source_name, channel_id)
        return _unavailable_response()
    manifest_url = extras['stream_url']
    license_url = extras.get('license_url')

    adb_override = _fc_player_adb_override(request.args.get('adb'))
    if not adb_override and not settings.effective_fc_player_bridge_adb_address():
        # ah4c-only setups have no saved device IP; the tuner's address has to
        # arrive as ?adb= from bmitune.sh.
        logger.error('[fc-player] play request for %s/%s without ?adb= and no saved device IP',
                     source_name, channel_id)
        return Response('No device address: the request had no ?adb= and no device IP is saved.\n',
                        status=503, mimetype='text/plain')
    triggered = fc_player_bridge.trigger_channel(
        manifest_url, license_url, name=channel.name or 'FastChannels',
        channel_key=f'{source_name}:{channel_id}',
        adb_address=adb_override,
    )
    via_adbtuner = request.args.get('via') == 'adbtuner'
    if adb_override and request.args.get('retune') != '1' and not via_adbtuner:
        # ?adb= without via=adbtuner means ah4c's bmitune.sh made this call;
        # remember which script set it's running so the Bridge page can flag
        # tuners that need a re-export. ADBTuner's configuration (app/adbtuner.py)
        # sends via=adbtuner and has no script set.
        from ..ah4c_export import SCRIPTS_VERSION_RE
        from ..bridge_devices import note_ah4c_scripts_version
        reported = (request.args.get('scripts') or '').strip()
        note_ah4c_scripts_version(adb_override, reported if SCRIPTS_VERSION_RE.match(reported) else '')
    logger.info(
        '[fc-player] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s adb=%s triggered=%s -> %s',
        getattr(g, 'request_id', '-'), _client_ip(), source_name, channel_id, channel.name,
        log_numbers(channel),
        adb_override or 'default', triggered,
        'adbtuner (trigger-only)' if via_adbtuner else 'encoder' if encoder_url else 'ah4c (trigger-only)',
    )
    if via_adbtuner:
        # ADBTuner relays its own encoder and confirms playback itself (focus,
        # then an active video decoder); it only needs the trigger acknowledged.
        return Response('', status=204)
    if encoder_url:
        return redirect(encoder_url, 302)
    # ah4c-only setup: ah4c is already relaying its own HDMI capture and calls this
    # route (via the exported bmitune.sh) purely to fire the adb play trigger, then
    # confirms playback itself with `adb shell dumpsys media_session`. There's no
    # encoder URL to redirect to, so just acknowledge the trigger.
    return Response('', status=204)


def _drm_event_handoff(channel):
    """Send a tune of a Widevine match, listed with the normal channels, to
    whichever bridge is set up. Decided now because the format isn't known when
    the playlist is built."""
    from .. import capture, fc_player_bridge
    from ..generators.m3u import _ah4c_play_url
    from ..models import AppSettings

    settings = AppSettings.get()
    source_name = channel.source.name
    capturable = (settings.bridge_enabled and capture.is_active()
                  and source_name not in capture.INCOMPATIBLE_SOURCES
                  and channel.id not in capture.restricted_channel_ids())
    capture_url = f'/play/capture/{channel.id}.m3u8'
    target = None
    if fc_player_bridge.ah4c_bridge_active(settings):
        ah4c_url = (settings.effective_fc_player_bridge_ah4c_url() or '').strip().rstrip('/')
        target = _ah4c_play_url(channel, ah4c_url)
        if settings.ah4c_capture_fallover and capturable:
            from ..ah4c_routing import claim_tuner
            if not claim_tuner(ah4c_url, f'{source_name}:{channel.source_channel_id}'):
                target = capture_url
    elif fc_player_bridge.adbtuner_bridge_active(settings):
        # ADBTuner's source list carries every match (with_drm_matches), and it
        # re-reads that list when asked for a key it doesn't know yet.
        from ..adbtuner import stream_url as _adbtuner_stream_url
        from ..generators.m3u import _tvg_id
        target = _adbtuner_stream_url(settings.effective_adbtuner_url(), settings.adbtuner_list_id,
                                      _tvg_id(channel))
    elif fc_player_bridge.hdmi_bridge_active(settings):
        target = f'/play/fc-player/{source_name}/{_url_quote(channel.source_channel_id, safe="")}.m3u8'
    elif capturable:
        target = capture_url
    elif settings.bridge_enabled and settings.prismcast_capture_configured():
        target = f'/play/prismcast/{channel.id}.ts'
    if not target:
        logger.warning('[play] %s/%s is Widevine and no bridge is set up',
                       source_name, channel.source_channel_id)
        message = 'This match is Widevine-protected and needs a DRM bridge (Settings > Bridge).'
        return Response(message + '\n', status=503, mimetype='text/plain',
                        headers={'X-FastChannels-Error': message})
    logger.info('[play] %s/%s is Widevine -> %s', source_name, channel.source_channel_id, target.split('?')[0])
    return redirect(target, 302)


def _capture_can_take(channel, source_name: str) -> bool:
    """Whether Built-in Capture is on and able to play this bridge channel."""
    from .. import capture
    from ..generators.m3u import _prismcast_capturable
    return (capture.is_active()
            and source_name not in capture.INCOMPATIBLE_SOURCES
            and channel.id not in capture.restricted_channel_ids()
            and _prismcast_capturable(channel))


@play_bp.route('/play/auto/<source_name>/<channel_id>.m3u8')
def play_auto(source_name: str, channel_id: str):
    """
    One play URL per channel for the single-playlist output
    (generate_combined_m3u), routed when Channels DVR tunes rather than
    when the playlist is built:
      - normal channel -> identical to /play/<source>/<id>.m3u8 (resolve + 302 to CDN)
      - bridge channel -> 302 to ah4c's /play/tuner/<source>:<id>. ah4c picks a
        free tuner and calls back /play/fc-player/... to start playback, or
        answers 500 itself when every tuner is busy.
      - bridge channel, every ah4c tuner busy -> 302 to /play/capture/<id>.m3u8
        when Built-in Capture can play it and the fallover is on (#115).

    Deciding here keeps a channel's URL the same when it starts or stops
    needing the bridge, and keeps ah4c's address out of the playlist. ah4c only
    for now: the fixed-encoder path has no "device busy" refusal, so it can't
    share a source with channels that need no stream limit.
    """
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()

    needs_bridge = bool(channel.requires_drm_bridge) and source_name in _DRM_BRIDGE_TRUSTED_SOURCES
    if not needs_bridge:
        return play(source_name, channel_id)

    from .. import fc_player_bridge
    from ..generators.m3u import _ah4c_play_url
    from ..models import AppSettings

    settings = AppSettings.get()
    if not fc_player_bridge.ah4c_bridge_active(settings):
        logger.error('[play-auto] %s/%s needs the bridge but ah4c Capture is not enabled/configured',
                     source_name, channel_id)
        return Response('This channel needs the bridge, and ah4c Capture is not enabled or configured.\n',
                        status=503, mimetype='text/plain')
    ah4c_url = (settings.effective_fc_player_bridge_ah4c_url() or '').strip().rstrip('/')
    if settings.ah4c_capture_fallover and _capture_can_take(channel, source_name):
        from ..ah4c_routing import claim_tuner
        if not claim_tuner(ah4c_url, f'{source_name}:{channel_id}'):
            logger.info('[play-auto] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s '
                        '-> capture (every ah4c tuner is busy)',
                        getattr(g, 'request_id', '-'), _client_ip(), source_name, channel_id, channel.name,
                        log_numbers(channel))
            return redirect(f'/play/capture/{channel.id}.m3u8', 302)
    target = _ah4c_play_url(channel, ah4c_url)
    logger.info('[play-auto] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s -> ah4c',
                getattr(g, 'request_id', '-'), _client_ip(), source_name, channel_id, channel.name,
                log_numbers(channel))
    return redirect(target, 302)


@play_bp.route('/play/auto-capture/<source_name>/<channel_id>.m3u8')
def play_auto_capture(source_name: str, channel_id: str):
    """
    play_auto's twin for the built-in capture add-on's single playlist
    (generate_combined_m3u via='capture'):
      - normal channel -> identical to /play/<source>/<id>.m3u8
      - DRM channel    -> 302 to /play/capture/<id>.m3u8, which starts or joins a
        capture and answers 503 when every capture tuner is in use.
    """
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()

    from .. import capture
    from ..generators.m3u import _needs_prismcast_bridge, _prismcast_capturable
    if not (_needs_prismcast_bridge(channel) and _prismcast_capturable(channel)):
        return play(source_name, channel_id)
    if source_name in capture.INCOMPATIBLE_SOURCES or channel.id in capture.restricted_channel_ids():
        return Response('This channel needs a bridge, and its provider refuses Built-in Capture.\n',
                        status=422, mimetype='text/plain')
    if not capture.is_active():
        logger.error('[play-auto-capture] %s/%s needs the bridge but Built-in Capture is off',
                     source_name, channel_id)
        return Response('This channel needs a bridge, and Built-in Capture is not installed or is turned off.\n',
                        status=503, mimetype='text/plain')
    logger.info('[play-auto-capture] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s -> capture',
                getattr(g, 'request_id', '-'), _client_ip(), source_name, channel_id, channel.name,
                log_numbers(channel))
    return redirect(f'/play/capture/{channel.id}.m3u8', 302)


@play_bp.route('/play/fc-player/<source_name>/<channel_id>.m3u')
def play_fc_player_bridge_vlc(source_name: str, channel_id: str):
    """.m3u sibling of play_fc_player_bridge, same purpose as play_vlc: hand VLC (or
    any media player) a downloadable playlist instead of a bare .m3u8 URL the browser
    would otherwise try to render inline."""
    channel = (
        Channel.query
        .join(Source)
        .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
        .first()
    )
    if not channel:
        abort(404)
    base_url = request.host_url.rstrip('/')
    stream_url = f'{base_url}/play/fc-player/{source_name}/{channel_id}.m3u8'
    adb_override = _fc_player_adb_override(request.args.get('adb'))
    if adb_override:
        stream_url += f'?adb={adb_override}'
    playlist = f'#EXTM3U\n#EXTINF:-1,{channel.name}\n{stream_url}\n'
    return Response(
        playlist,
        mimetype='audio/x-mpegurl',
        headers={'Content-Disposition': f'attachment; filename="{channel_id}.m3u"'},
    )


_PRISMCAST_HLS_SESSION_RE = re.compile(r'^(.*)/hls/([^/]+)/stream\.m3u8(?:\?.*)?$')


def _prismcast_ts_url(hls_url: str) -> str | None:
    """PrismCast serves each capture two ways — HLS at /hls/<id>/stream.m3u8 and
    raw MPEG-TS at /stream/<id>. Same session, sibling path."""
    m = _PRISMCAST_HLS_SESSION_RE.match(hls_url)
    if not m:
        return None
    return f'{m.group(1)}/stream/{m.group(2)}'


@play_bp.route('/play/prismcast/<int:channel_id>.ts')
def prismcast_bridge_ts(channel_id):
    """MPEG-TS variant of the generic PrismCast DRM bridge (see generate_prismcast_m3u).

    The M3U's normal bridge entry hands clients PrismCast's ad-hoc `/play?url=`
    trigger directly, which resolves to an HLS capture. Some downstream players
    (e.g. TS-only fallback chains) need a plain MPEG-TS stream instead, and
    PrismCast exposes the same capture at a sibling /stream/<id> path — so this
    route triggers the capture server-side, follows it to the resolved HLS
    session URL, and 302s the client to the MPEG-TS sibling instead.
    """
    from ..models import AppSettings
    from ..generators.m3u import _prismcast_bridge_url
    channel = channel_for_keyed_id(channel_id)
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not settings.prismcast_capture_configured():
        return Response('PrismCast bridge mode is disabled or not configured.\n', status=503, mimetype='text/plain')
    inner_base_url = (settings.effective_prismcast_inner_url() or public_base_url()).strip().rstrip('/')
    play_url = _prismcast_bridge_url(channel, prismcast_url, inner_base_url)

    r = _fetch_prismcast_with_retry(play_url, channel_id, 'prismcast-ts', stream=True)
    if r.status_code >= 400:
        abort(r.status_code)
    ts_url = _prismcast_ts_url(r.url)
    if not ts_url:
        logger.warning('[prismcast-ts] unexpected PrismCast URL shape for channel=%s: %s', channel_id, r.url)
        abort(502)
    return redirect(ts_url, 302)


@play_bp.route('/watch/<int:channel_id>')
def watch(channel_id):
    capture_request_id = (request.args.get('fc_request_id') or '').strip()
    if capture_request_id:
        g.request_id = capture_request_id[:80]
    from .api_playback import _get_playback_info
    from flask import make_response
    from ..models import AppSettings
    # Version param busts stale browser caches from before this route existed.
    if '_v' not in request.args:
        qs = request.args.to_dict(flat=True)
        qs['_v'] = '3'
        from urllib.parse import urlencode as _urlencode
        return redirect(f'{request.path}?{_urlencode(qs)}', 302)
    channel = channel_for_keyed_id(channel_id)
    info = _get_playback_info(channel, fast_mode=False, browser=True)
    settings = AppSettings.get()
    max_height = int(settings.prismcast_max_height or 0)
    play_url = info.get('preview_url') or info.get('play_url') or ''
    if play_url and play_url.startswith('/'):
        play_url = urljoin(request.host_url, play_url.lstrip('/'))
    resp = make_response(render_template(
        'watch.html',
        channel=channel,
        play_url=play_url,
        playback_mode=info.get('playback_mode', 'hls'),
        stream_type=info.get('stream_type', 'hls'),
        license_url=info.get('license_url') or '',
        watch_debug=request.args.get('debug') == '1',
        request_id=getattr(g, 'request_id', ''),
        max_height=max_height,
        live_edge_sync=bool(channel.source and channel.source.name == 'philo'),
        is_fc_player_bridge=info.get('is_fc_player_bridge', False),
        # Capture add-on (app/capture): unmuted, no overlay, exposes window.__fcCapture.
        capture_mode=request.args.get('capture') == '1',
        capture_height=request.args.get('h', type=int) or 0,
        # Never offered to the capture itself: it would be capturing its own output.
        capture_url='' if request.args.get('capture') == '1' else (info.get('capture_url') or ''),
    ))
    resp.headers['Cache-Control'] = 'no-store'
    return resp


# Public test videos for the PrismCast setup test (Shaka Player's own demo
# assets): the same clip in the clear and with Widevine, so a setup can be
# checked without any source, sign-in or live event.
SETUP_TEST_STREAMS = {
    'clear': {
        'label': 'Clear video',
        'manifest': 'https://storage.googleapis.com/shaka-demo-assets/angel-one/dash.mpd',
        'license': '',
    },
    'drm': {
        'label': 'DRM video (Widevine)',
        'manifest': 'https://storage.googleapis.com/shaka-demo-assets/angel-one-widevine/dash.mpd',
        'license': 'https://cwip-shaka-proxy.appspot.com/no_auth',
    },
}


@play_bp.route('/watch/setup-test/<any(clear, drm):kind>')
def setup_test_page(kind):
    from flask import make_response
    resp = make_response(render_template(
        'prismcast_test.html',
        stream=SETUP_TEST_STREAMS[kind],
        request_id=(request.args.get('fc_request_id') or '')[:80],
    ))
    resp.headers['Cache-Control'] = 'no-store'
    return resp


@play_bp.route('/watch/setup-test/<any(clear, drm):kind>/report', methods=['POST'])
def setup_test_report(kind):
    payload = request.get_json(silent=True) or {}
    request_id = str(payload.get('request_id') or '').strip()[:80]
    rdb = _watch_debug_redis()
    if request_id and rdb:
        report = {k: str(payload[k])[:300] for k in ('error', 'error_data', 'size', 'ua') if payload.get(k)}
        report.update({k: bool(payload.get(k)) for k in ('secure', 'eme')})
        if 'widevine' in payload:
            report['widevine'] = bool(payload['widevine'])
        frames = payload.get('frames')
        report['frames'] = frames if isinstance(frames, int) else 0
        try:
            rdb.setex(_watch_debug_key(request_id), _WATCH_DEBUG_TTL, json.dumps(report))
        except Exception:
            pass
    return Response(status=204)


@play_bp.route('/watch/<int:channel_id>/debug', methods=['POST'])
def watch_debug(channel_id):
    channel = Channel.query.get_or_404(channel_id)
    payload = request.get_json(silent=True) or {}
    debug_request_id = str(payload.get('request_id') or getattr(g, 'request_id', '-'))[:80]
    event = str(payload.get('event') or 'event')[:48]
    extra = payload.get('extra') if isinstance(payload.get('extra'), dict) else {}
    state = {
        'seq': payload.get('seq'),
        'age_ms': payload.get('age_ms'),
        'current_time': payload.get('current_time'),
        'ready_state': payload.get('ready_state'),
        'network_state': payload.get('network_state'),
        'paused': payload.get('paused'),
        'ended': payload.get('ended'),
        'seeking': payload.get('seeking'),
        'buffered_end': payload.get('buffered_end'),
        'buffered_ahead': payload.get('buffered_ahead'),
        'video_size': payload.get('video_size'),
        'dropped': payload.get('dropped'),
        'decoded': payload.get('decoded'),
    }
    compact_state = {k: v for k, v in state.items() if v is not None}
    compact_extra = {str(k)[:40]: str(v)[:800] for k, v in extra.items()}
    _record_watch_debug_snapshot(debug_request_id, channel, event, compact_state, extra)
    # Logged only with debug logging on (Settings → Advanced), ?debug=1 or not. The
    # snapshot above is kept either way: the bridge diagnostics test reads it.
    from ..debug_flag import debug_logging_enabled
    if not debug_logging_enabled():
        return Response(status=204)
    logger.info(
        '[watch-debug] request_id=%s event=%s ip=%s channel_id=%s source=%s source_channel_id=%s channel_name=%s state=%s extra=%s',
        debug_request_id,
        event,
        request.headers.get('X-Forwarded-For') or request.remote_addr,
        channel.id,
        channel.source.name if channel.source else None,
        channel.source_channel_id,
        channel.name,
        compact_state,
        compact_extra,
    )
    return Response(status=204)
