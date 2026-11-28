"""Plex playlist proxy: keeps strict FFmpeg playing through ad breaks.

At a commercial break Plex's playlists name MediaTailor segment URLs that have
no file extension. FFmpeg's HLS demuxer (extension_picky, on by default in
recent releases) rejects the whole playlist ("is not in
allowed_segment_extensions"), fails the reload and ends the stream with exit
code 0. So the master and variant playlists come through here and those URLs
get a harmless query parameter ending in .ts. Segments still load straight from
the CDNs.

The upstream playlist URLs carry the Plex token, so they are held in Redis under
a hash rather than put in our own URLs (which land in the access log).
"""
import hashlib
import logging
from urllib.parse import urljoin, urlsplit

import redis as _redis
import requests as _requests
from flask import Blueprint, Response, abort, current_app, request

from ..hls import rewrite_playlist

logger = logging.getLogger(__name__)
plex_proxy_bp = Blueprint('plex_proxy', __name__)

_HTTP = _requests.Session()
_REDIS = None
_KEY_PREFIX = 'plex:playlist:'
_TTL = 6 * 3600        # renewed on every reload, so it outlasts any one session
_MEDIA_EXTENSIONS = ('.ts', '.aac', '.m4s', '.mp4', '.vtt')


def _redis_client():
    global _REDIS
    if _REDIS is None:
        _REDIS = _redis.from_url(current_app.config['REDIS_URL'], decode_responses=True,
                                 socket_timeout=2, socket_connect_timeout=2)
    return _REDIS


def playlist_url(url: str) -> str | None:
    """Our address for an upstream playlist, or None if it can't be stored."""
    key = hashlib.sha256(url.encode()).hexdigest()[:32]
    try:
        _redis_client().set(_KEY_PREFIX + key, url, ex=_TTL)
    except Exception as e:
        logger.warning('[plex-proxy] could not store playlist URL: %s', type(e).__name__)
        return None
    return f"{request.host_url.rstrip('/')}/play/plex/playlist/{key}.m3u8"


def add_segment_extension(url: str) -> str:
    # FFmpeg looks only at what follows the last "." in the whole URL.
    if url.lower().endswith(_MEDIA_EXTENSIONS):
        return url
    return f"{url}{'&' if '?' in url else '?'}fc_ext=.ts"


def _rewrite(text: str, base_url: str) -> str:
    # In a master only the video/audio playlists come through us; subtitle
    # playlists stay direct (their segments are not MPEG-TS).
    proxied = set()
    lines = [line.strip() for line in text.splitlines()]
    for previous, line in zip(lines, lines[1:]):
        if previous.startswith('#EXT-X-STREAM-INF') and line and not line.startswith('#'):
            proxied.add(urljoin(base_url, line))

    def mapper(url: str, kind: str) -> str:
        if kind == 'segment':
            return add_segment_extension(url)
        if kind == 'playlist' and url in proxied:
            return playlist_url(url) or url
        return url

    return rewrite_playlist(text, base_url, mapper)


def _fetch(url: str, headers: dict, host: str):
    """GET with one retry. FFmpeg ends the stream on a single failed reload, and
    a dropped keep-alive connection or a passing 5xx usually clears at once."""
    r = None
    for attempt in (1, 2):
        try:
            r = _HTTP.get(url, headers=headers, timeout=(5, 10))
        except _requests.RequestException as e:
            # Requests exceptions can carry the tokened URL; log only the type.
            logger.warning('[plex-proxy] fetch failed (%s, attempt %d): %s', host, attempt, type(e).__name__)
            r = None
        else:
            if r.status_code < 500:
                break
    return r


@plex_proxy_bp.route('/play/plex/playlist/<key>.m3u8')
def plex_playlist(key: str):
    try:
        client = _redis_client()
        url = client.get(_KEY_PREFIX + key)
        if url:
            client.expire(_KEY_PREFIX + key, _TTL)
    except Exception as e:
        logger.warning('[plex-proxy] could not read playlist URL: %s', type(e).__name__)
        abort(503)
    if not url:
        abort(404)    # expired or restarted: the player tunes /play again

    headers = {}
    if request.headers.get('User-Agent'):
        headers['User-Agent'] = request.headers['User-Agent']
    host = urlsplit(url).hostname
    r = _fetch(url, headers, host)
    if r is None:
        abort(502)
    if r.status_code != 200:
        logger.warning('[plex-proxy] %s answered HTTP %s', host, r.status_code)
        abort(r.status_code if r.status_code >= 400 else 502)

    return Response(_rewrite(r.text, r.url), mimetype='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})
