import logging
import os
import re
import threading
import time
from urllib.parse import urljoin

from flask import Blueprint, Response, abort, redirect, request, send_file, stream_with_context
from ..generators.m3u import (
    generate_m3u,
    generate_gracenote_m3u,
    generate_mixed_m3u,
    feed_number_kwargs,
    feed_to_query_filters,
    _MASTER_GRACENOTE_START,
    generate_prismcast_m3u,
    generate_fc_player_m3u,
)
from ..generators.xmltv import feed_xml_artifact_key, generate_xmltv_stream
from ..models import AppSettings, Feed
from ..url import public_base_url
from ..xml_cache import (
    get_artifact, get_xml_artifact, note_artifact_request, xml_artifact_path,
    _xml_stale_path, _GLOBAL_XML_STALE,
)

log = logging.getLogger(__name__)

output_bp = Blueprint('output', __name__)

_EXTERNAL_PLAYLIST_CACHE = {}
_EXTERNAL_PLAYLIST_TTL = 30.0
_EXTERNAL_PLAYLIST_FAIL_TTL = 5.0
_EXTERNAL_PLAYLIST_MAX_BYTES = 2 * 1024 * 1024
_EXTERNAL_PLAYLIST_DEADLINE = 8.0
_EXTERNAL_PLAYLIST_LOCK = threading.Lock()
_EXTERNAL_PLAYLIST_INFLIGHT = {}
_EXTINF_ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')


def _parse_external_playlist(text: str, base_url: str) -> dict:
    """Index an external tuner playlist by channel number/name, tvg-id and channel-id."""
    maps = {'by_num_name': {}, 'by_tvg_id': {}, 'by_channel_id': {}, 'raw_channel_id': {}}
    pending = None
    for raw in (text or '').lstrip('\ufeff').splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith('#EXTINF'):
            head, in_quotes, name = line, False, ''
            for i, ch in enumerate(line):
                if ch == '"':
                    in_quotes = not in_quotes
                elif ch == ',' and not in_quotes:
                    head, name = line[:i], line[i + 1:].strip()
                    break
            attrs = dict(_EXTINF_ATTR_RE.findall(head))
            pending = (attrs, name)
            continue
        if line.startswith('#'):
            continue
        if pending is None:
            continue
        attrs, name = pending
        pending = None
        stream = urljoin(base_url, line)
        num = (attrs.get('tvg-chno') or attrs.get('channel-number') or '').strip()
        tvg_name = (attrs.get('tvg-name') or name or '').strip()
        if num and tvg_name:
            maps['by_num_name'][(num, tvg_name)] = stream
        tvg_id = (attrs.get('tvg-id') or '').strip()
        if tvg_id:
            maps['by_tvg_id'][tvg_id] = stream
        for key in ('channel-id', 'tvg-id'):
            val = (attrs.get(key) or '').strip()
            if val:
                maps['by_channel_id'][val] = stream
        raw_channel_id = (attrs.get('channel-id') or '').strip()
        # A source-qualified guide ID already identifies the provider. Don't
        # also offer its stream to another provider through the bare ID.
        if raw_channel_id and not tvg_id.endswith((f'.{raw_channel_id}', f':{raw_channel_id}')):
            maps['raw_channel_id'].setdefault(raw_channel_id, []).append(stream)
    return maps


def _read_external_chunks(resp, deadline):
    raw = getattr(resp, 'raw', None)
    if raw is not None and hasattr(raw, 'read1'):
        while True:
            if time.monotonic() > deadline:
                raise ValueError('playlist fetch exceeded deadline')
            chunk = raw.read1(8192, decode_content=True)
            if not chunk:
                break
            yield chunk
    else:
        for chunk in resp.iter_content(8192):
            if time.monotonic() > deadline:
                raise ValueError('playlist fetch exceeded deadline')
            if chunk:
                yield chunk


def _fetch_external_playlist(url: str, deadline: float) -> dict | None:
    """Fetch one external playlist, ending at the deadline including body reads."""
    import requests
    try:
        with requests.get(url, timeout=(2, 5), stream=True) as resp:
            if resp.status_code != 200:
                log.warning('[bridge] external tuner playlist answered HTTP %s', resp.status_code)
                return None
            chunks = []
            size = 0
            for chunk in _read_external_chunks(resp, deadline):
                size += len(chunk)
                if size > _EXTERNAL_PLAYLIST_MAX_BYTES:
                    raise ValueError('playlist exceeds 2 MB')
                chunks.append(chunk)
            text = b''.join(chunks).decode('utf-8', errors='replace')
            if not text.lstrip('\ufeff').lstrip().startswith('#EXTM3U'):
                raise ValueError('response is not an M3U playlist')
            return _parse_external_playlist(text, resp.url or url)
    except Exception as exc:
        log.warning('[bridge] external tuner playlist failed: %s', type(exc).__name__)
        return None


def _store_external_playlist(url: str, entries, previous: dict, event) -> None:
    with _EXTERNAL_PLAYLIST_LOCK:
        now = time.monotonic()
        if entries is None:
            _EXTERNAL_PLAYLIST_CACHE[url] = (now + _EXTERNAL_PLAYLIST_FAIL_TTL, previous)
        else:
            _EXTERNAL_PLAYLIST_CACHE[url] = (now + _EXTERNAL_PLAYLIST_TTL, entries)
        for old_url, (expires_at, _entries) in list(_EXTERNAL_PLAYLIST_CACHE.items()):
            if old_url != url and expires_at <= now:
                _EXTERNAL_PLAYLIST_CACHE.pop(old_url, None)
        _EXTERNAL_PLAYLIST_INFLIGHT.pop(url, None)
        event.set()


def _refresh_external_playlist(url: str, previous: dict, event) -> None:
    entries = None
    try:
        entries = _fetch_external_playlist(url, time.monotonic() + _EXTERNAL_PLAYLIST_DEADLINE)
    finally:
        _store_external_playlist(url, entries, previous, event)


def _external_playlist_entries(settings) -> dict:
    """Fetch and cache the optional external tuner playlist used by /channels.m3u8.

    Only cache checks and updates hold the lock. A stale cached playlist is
    returned at once while its single background worker refreshes it. The
    in-flight marker stays until that worker ends, so slow sources cannot pile
    up workers; only the first fetch without a cache waits, up to the deadline.
    """
    url = (getattr(settings, 'external_player_playlist_url', '') or '').strip()
    if not url:
        return {}
    with _EXTERNAL_PLAYLIST_LOCK:
        now = time.monotonic()
        cached = _EXTERNAL_PLAYLIST_CACHE.get(url)
        if cached and cached[0] > now:
            return cached[1]
        previous = cached[1] if cached else {}
        inflight = _EXTERNAL_PLAYLIST_INFLIGHT.get(url)
        if inflight is None:
            event = threading.Event()
            _EXTERNAL_PLAYLIST_INFLIGHT[url] = event
            leader = True
        else:
            event = inflight
            leader = False
    if not leader:
        if cached:
            return previous
        event.wait(_EXTERNAL_PLAYLIST_DEADLINE)
        with _EXTERNAL_PLAYLIST_LOCK:
            cached = _EXTERNAL_PLAYLIST_CACHE.get(url)
            return cached[1] if cached else {}
    try:
        threading.Thread(
            target=_refresh_external_playlist,
            args=(url, previous, event),
            daemon=True,
        ).start()
    except Exception as exc:
        log.warning('[bridge] external tuner playlist worker could not start: %s', type(exc).__name__)
        _store_external_playlist(url, None, previous, event)
    if cached:
        return previous
    event.wait(_EXTERNAL_PLAYLIST_DEADLINE)
    with _EXTERNAL_PLAYLIST_LOCK:
        cached = _EXTERNAL_PLAYLIST_CACHE.get(url)
        return cached[1] if cached else {}

@output_bp.route('/channels.m3u8')
@output_bp.route('/m3u/bridge')
def m3u_bridge():
    """One bridge playlist for every DRM channel, routed by each source's bridge choice."""
    settings = AppSettings.get()
    if not settings.bridge_enabled:
        return Response('Bridge mode is off (Bridge page).\n', status=503, mimetype='text/plain',
                        headers={'Retry-After': '15'})
    from .. import fc_player_bridge
    external_entries = (_external_playlist_entries(settings)
                        if fc_player_bridge.external_player_configured(settings) else {})
    from ..generators.m3u import generate_bridge_m3u
    content = generate_bridge_m3u(_filters(), base_url=public_base_url(),
                                  external_entries=external_entries)
    return Response(content, mimetype='application/x-mpegurl',
                    headers={'Content-Disposition': 'attachment; filename="fastchannels-bridge.m3u"',
                             'Cache-Control': 'no-store, max-age=0, must-revalidate'})


def _log_epg_request(label: str, path, stale: bool) -> None:
    """Log detailed diagnostics for an EPG XML request."""
    ua      = request.headers.get('User-Agent', '–')
    ip      = request.headers.get('X-Forwarded-For') or request.remote_addr
    ims     = request.headers.get('If-Modified-Since', '–')
    inm     = request.headers.get('If-None-Match', '–')
    enc     = request.headers.get('Accept-Encoding', '–')

    if path is not None and path.exists():
        stat      = path.stat()
        size_mb   = stat.st_size / 1_048_576
        from datetime import datetime, timezone
        mtime_str = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    else:
        size_mb   = 0.0
        mtime_str = '–'

    # Stale marker details
    key       = label.replace('/', '-')
    key_stale = _xml_stale_path(key)
    if key_stale.exists():
        from datetime import datetime, timezone
        sm = datetime.fromtimestamp(key_stale.stat().st_mtime, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        stale_src = f'key-marker mtime={sm}'
    elif _GLOBAL_XML_STALE.exists():
        from datetime import datetime, timezone
        gm = datetime.fromtimestamp(_GLOBAL_XML_STALE.stat().st_mtime, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        stale_src = f'global-marker mtime={gm}'
    else:
        stale_src = 'none'

    decision = '503 WARMING' if path is None else f'200 OK ({size_mb:.1f} MB, stale={stale})'

    log.debug(
        '[epg:%s] %s from %s | ua="%s" | '
        'If-Modified-Since=%s If-None-Match=%s Accept-Encoding=%s | '
        'artifact: exists=%s stale=%s mtime=%s size=%.1fMB | '
        'stale-marker: %s | '
        'response: %s',
        label, request.method, ip, ua,
        ims, inm, enc,
        path is not None and path.exists(), stale, mtime_str, size_mb,
        stale_src,
        decision,
    )


# How long a request waits for an on-request build before falling back to the
# old file (or a 503 if there is none). A 113 MB native XML took ~23s in testing.
_ON_REQUEST_BUILD_WAIT_SECONDS = 60


def _wait_for_build(cache_key: str, path, *, ext: str):
    """Enqueue a build of `cache_key` and wait for a new file to land."""
    import time
    from .tasks import trigger_artifact_build
    old_mtime = path.stat().st_mtime if path is not None and path.exists() else None
    trigger_artifact_build(cache_key)
    deadline = time.monotonic() + _ON_REQUEST_BUILD_WAIT_SECONDS
    while time.monotonic() < deadline:
        current = get_artifact(cache_key, ext=ext)
        if current is not None:
            try:
                if old_mtime is None or current.stat().st_mtime != old_mtime:
                    return current
            except OSError:
                pass
        time.sleep(0.25)
    log.warning('[artifacts] on-request build of %s did not finish in %ss; serving %s',
                cache_key, _ON_REQUEST_BUILD_WAIT_SECONDS,
                'the previous file' if path is not None else 'a 503')
    return path


def _artifact(cache_key: str, *, ext: str):
    """get_artifact for a client request: records the request, and builds the
    artifact first if refresh passes have been skipping it as idle. A missing
    artifact that isn't idle (a new feed) is left to the refresh pass already
    building it, so the request gets the usual quick 503 instead of waiting."""
    idle = note_artifact_request(cache_key)
    path = get_artifact(cache_key, ext=ext)
    if idle:
        path = _wait_for_build(cache_key, path, ext=ext)
    return path


def _xml_artifact(cache_key: str):
    """get_xml_artifact counterpart of _artifact. An idle XML that's still
    current (no scrape since it was last built) is served without a rebuild."""
    idle = note_artifact_request(cache_key)
    path, stale = get_xml_artifact(cache_key)
    if idle and (path is None or stale):
        _wait_for_build(cache_key, path, ext='xml')
        path, stale = get_xml_artifact(cache_key)
    return path, stale


def _filters():
    f = {}
    if s := request.args.getlist('source'):
        f['source'] = s
    if c := request.args.getlist('category'):
        f['category'] = c
    if l := request.args.get('language'):
        f['language'] = l
    if q := request.args.get('search'):
        f['search'] = q
    return f


def _send_feed_artifact(path, *, mimetype: str, download_name: str):
    response = send_file(
        path,
        mimetype=mimetype,
        as_attachment=True,
        download_name=download_name,
        conditional=False,
        etag=False,
        max_age=0,
    )
    # Force clients to fetch the full artifact every time instead of
    # revalidating against ETag/Last-Modified and receiving 304 responses.
    response.headers['Cache-Control'] = 'no-store, max-age=0, must-revalidate'
    response.headers['Pragma'] = 'no-cache'
    response.headers['Expires'] = '0'
    response.headers.pop('ETag', None)
    response.headers.pop('Last-Modified', None)
    return response

@output_bp.route('/m3u')
def m3u():
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        content = generate_m3u(filters, base_url=base_url)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels.m3u"'})
    path = _artifact('master-m3u', ext='m3u')
    if path is None:
        return Response(
            'M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels.m3u',
    )


@output_bp.route('/m3u/gracenote')
def m3u_gracenote():
    """
    Gracenote-backed M3U for Channels DVR.

    Contains only channels with a valid Gracenote ID in their slug
    (stored as "{play_id}|{gracenote_id}" by the Roku scraper).
    Uses tvc-guide-stationid so Channels DVR routes guide data through
    Gracenote rather than our XMLTV — the two cannot be mixed per source.
    Supports the same ?source=, ?category=, ?language=, ?search= filters
    as the standard /m3u endpoint.
    """
    base_url     = public_base_url()
    filters      = _filters()
    if filters:
        # namespace_start without a feed numbers from the master Gracenote rows.
        gn_start     = _MASTER_GRACENOTE_START
        content = generate_gracenote_m3u(filters, base_url=base_url, namespace_start=gn_start)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-gracenote.m3u"'})
    path = _artifact('master-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            'Gracenote M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-gracenote.m3u',
    )


@output_bp.route('/m3u/mixed')
def m3u_mixed():
    """
    EXPERIMENTAL: single playlist mixing Gracenote and XMLTV guide mappings
    per channel, for Channels DVR servers running the beta "mixed mappings"
    Custom Source support (community.getchannels.com/t/46907). Pairs with
    the standard /epg.xml. See generate_mixed_m3u for details.
    """
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        content = generate_mixed_m3u(filters, base_url=base_url)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-mixed.m3u"'})
    path = _artifact('master-mixed-m3u', ext='m3u')
    if path is None:
        return Response(
            'Mixed M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-mixed.m3u',
    )


@output_bp.route('/epg.xml')
def epg_xml():
    base_url = public_base_url()
    filters = _filters()
    if filters:
        return Response(
            stream_with_context(generate_xmltv_stream(filters, base_url=base_url)),
            mimetype='application/xml',
            headers={'Content-Disposition': 'attachment; filename="fastchannels.xml"'},
        )

    path, stale = _xml_artifact('master')
    _log_epg_request('master', path, stale)
    if path is None:
        return Response(
            'EPG artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/xml',
        download_name='fastchannels.xml',
    )


@output_bp.route('/feeds/<slug>/m3u')
def feed_m3u(slug):
    feed     = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-m3u', ext='m3u')
    if path is None:
        return Response(
            f'Feed M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/gracenote')
def feed_m3u_gracenote(slug):
    feed     = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (blocked := _split_guide_only(feed)):
        return blocked
    path = _artifact(f'feed-{slug}-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            f'Feed Gracenote M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-gracenote.m3u',
    )


@output_bp.route('/feeds/<slug>/epg.xml')
def feed_epg(slug):
    feed     = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    # Preserve the Default feed URL without a second copy of the same guide.
    cache_key = feed_xml_artifact_key(feed)
    path, stale = _xml_artifact(cache_key)
    _log_epg_request(cache_key, path, stale)
    if path is None:
        return Response(
            f'Feed XML artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/xml',
        download_name=f'{slug}.xml',
    )


@output_bp.route('/feeds/<slug>/native/m3u')
def feed_native_m3u(slug):
    if not AppSettings.get().native_output_enabled:
        abort(404)
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-native-m3u', ext='m3u')
    if path is None:
        return Response(
            f'Feed native M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-native.m3u',
    )


@output_bp.route('/feeds/<slug>/native/epg.xml')
def feed_native_epg(slug):
    if not AppSettings.get().native_output_enabled:
        abort(404)
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path, stale = _xml_artifact(f'feed-{feed.slug}-native')
    _log_epg_request(f'feed-{feed.slug}-native', path, stale)
    if path is None:
        return Response(
            f'Feed native XML artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/xml',
        download_name=f'{slug}-native.xml',
    )


@output_bp.route('/feeds/<slug>/m3u/mixed')
def feed_m3u_mixed(slug):
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-mixed-m3u', ext='m3u')
    if path is None:
        return Response(
            f'Feed mixed M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-mixed.m3u',
    )


def _prismcast_not_configured():
    return Response(
        'PrismCast bridge mode is disabled or not configured. Enable it in Bridge settings.\n',
        status=409,
        mimetype='text/plain',
    )


@output_bp.route('/m3u/prismcast')
def m3u_prismcast():
    """PrismCast DRM-bridge M3U: each entry routes through PrismCast's /play?url=
    so its headless Chrome renders /watch/<id> (decrypting DRM) and re-streams to
    Channels DVR. Pair with /epg.xml."""
    from ..models import AppSettings
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        inner = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
        content = generate_prismcast_m3u(filters, base_url=base_url,
                                         prismcast_url=prismcast_url, inner_base_url=inner)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-prismcast.m3u"'})
    path = _artifact('master-prismcast-m3u', ext='m3u')
    if path is None:
        return Response(
            'PrismCast M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-prismcast.m3u',
    )


@output_bp.route('/m3u/prismcast/ts')
def m3u_prismcast_ts():
    """MPEG-TS variant of the PrismCast DRM-bridge M3U: DRM entries point at our
    own /play/prismcast/<id>.ts resolver, which 302s to PrismCast's raw-TS
    capture output instead of its HLS one. Generated live (not artifact-cached)
    since it's meant for occasional consumption by external fallback tooling,
    not repeated DVR polling."""
    from ..models import AppSettings
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    base_url = public_base_url()
    inner = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
    content = generate_prismcast_m3u(_filters(), base_url=base_url,
                                     prismcast_url=prismcast_url, inner_base_url=inner, ts=True)
    return Response(content, mimetype='application/x-mpegurl',
                    headers={'Content-Disposition': 'attachment; filename="fastchannels-prismcast-ts.m3u"'})


@output_bp.route('/m3u/prismcast/gracenote')
def m3u_prismcast_gracenote():
    """Gracenote-guide variant of the PrismCast M3U: only channels with a
    Gracenote ID, emitted with tvc-guide-stationid so Channels DVR routes guide
    data through Gracenote. DRM channels still bridge through PrismCast."""
    from ..models import AppSettings
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        inner        = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
        gn_start     = _MASTER_GRACENOTE_START
        content = generate_prismcast_m3u(filters, base_url=base_url,
                                         prismcast_url=prismcast_url, inner_base_url=inner,
                                         namespace_start=gn_start, gracenote=True)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-prismcast-gracenote.m3u"'})
    path = _artifact('master-prismcast-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            'PrismCast Gracenote M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-prismcast-gracenote.m3u',
    )


@output_bp.route('/m3u/watch')
def m3u_watch_compat():
    """Backward-compat alias: the watch-page M3U was renamed to /m3u/prismcast.
    308-redirect so existing DVR/player bookmarks keep working (query string preserved)."""
    return redirect('/m3u/prismcast' + (f'?{request.query_string.decode()}' if request.query_string else ''), code=308)


@output_bp.route('/feeds/<slug>/m3u/watch')
def feed_m3u_watch_compat(slug):
    """Backward-compat alias for the renamed /feeds/<slug>/m3u/prismcast route."""
    qs = f'?{request.query_string.decode()}' if request.query_string else ''
    return redirect(f'/feeds/{slug}/m3u/prismcast{qs}', code=308)


@output_bp.route('/feeds/<slug>/m3u/prismcast')
def feed_m3u_prismcast(slug):
    """PrismCast DRM-bridge M3U for a feed. Pair with /feeds/<slug>/epg.xml."""
    from ..models import AppSettings
    settings = AppSettings.get()
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-prismcast-m3u', ext='m3u')
    if path is None:
        return Response(
            f'PrismCast M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-prismcast.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/prismcast/ts')
def feed_m3u_prismcast_ts(slug):
    """MPEG-TS variant of the PrismCast DRM-bridge M3U for a feed — see
    m3u_prismcast_ts for what changes. Generated live (not artifact-cached),
    matching the master ts route."""
    from ..models import AppSettings
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    base_url = public_base_url()
    inner = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
    filters = feed_to_query_filters(feed.filters or {})
    kw = feed_number_kwargs(feed)
    content = generate_prismcast_m3u(filters, base_url=base_url,
                                     prismcast_url=prismcast_url, inner_base_url=inner,
                                     ts=True, **kw)
    return Response(content, mimetype='application/x-mpegurl',
                    headers={'Content-Disposition': f'attachment; filename="{slug}-prismcast-ts.m3u"'})


@output_bp.route('/feeds/<slug>/m3u/prismcast/gracenote')
def feed_m3u_prismcast_gracenote(slug):
    """Gracenote-guide variant of the PrismCast DRM-bridge M3U for a feed.
    Pair with the Gracenote guide, not /feeds/<slug>/epg.xml."""
    from ..models import AppSettings
    settings = AppSettings.get()
    if not settings.prismcast_capture_configured():
        return _prismcast_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (blocked := _split_guide_only(feed)):
        return blocked
    path = _artifact(f'feed-{slug}-prismcast-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            f'PrismCast Gracenote M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-prismcast-gracenote.m3u',
    )


def _fc_player_not_configured():
    return Response(
        'FastChannels Player bridge is not enabled/configured. Set it up in Settings.\n',
        status=409,
        mimetype='text/plain',
    )


def _fc_player_bridge_ready() -> bool:
    """The fixed-stream Player playlist needs the HDMI Capture path."""
    from .. import fc_player_bridge
    return fc_player_bridge.hdmi_bridge_active()


def _ah4c_bridge_ready() -> bool:
    """ah4c output needs global policy plus its own usable capture path."""
    from .. import fc_player_bridge
    return fc_player_bridge.ah4c_bridge_active()


@output_bp.route('/m3u/fc-player')
def m3u_fc_player():
    """FastChannels Player DRM-bridge M3U: every channel uses the same
    /play/fc-player/<source>/<id>.m3u8 URL shape — play_fc_player_bridge decides
    per-request whether a channel actually needs the device trigger or just resolves
    directly. Pair with /epg.xml."""
    from .. import fc_player_bridge
    if not _fc_player_bridge_ready():
        return _fc_player_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        content = generate_fc_player_m3u(filters, base_url=base_url)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-fc-player.m3u"'})
    path = _artifact('master-fc-player-m3u', ext='m3u')
    if path is None:
        return Response(
            'FastChannels Player M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-fc-player.m3u',
    )


def _fc_player_ah4c_not_configured():
    return Response(
        'ah4c support is not enabled/configured. Set it up in Settings > FastChannels Player.\n',
        status=409,
        mimetype='text/plain',
    )


@output_bp.route('/m3u/fc-player/ah4c')
def m3u_fc_player_ah4c():
    """ah4c-routed variant of the FastChannels Player bridge M3U: every entry points
    at ah4c's own /play/tuner/<channel> instead of our /play/fc-player/... route, so
    playback goes through whatever HDMI encoder ah4c is driving. Pair with /epg.xml,
    same as the standard variant — guide data doesn't depend on capture hardware."""
    from ..models import AppSettings
    settings = AppSettings.get()
    ah4c_url = (settings.effective_fc_player_bridge_ah4c_url() or '').strip()
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        content = generate_fc_player_m3u(filters, base_url=base_url, ah4c_base_url=ah4c_url)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-fc-player-ah4c.m3u"'})
    path = _artifact('master-fc-player-ah4c-m3u', ext='m3u')
    if path is None:
        return Response(
            'FastChannels Player ah4c M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-fc-player-ah4c.m3u',
    )


@output_bp.route('/m3u/fc-player/ah4c/gracenote')
def m3u_fc_player_ah4c_gracenote():
    """Gracenote-guide variant of the ah4c-routed FastChannels Player bridge M3U:
    only channels with a Gracenote ID, emitted with tvc-guide-stationid, entries
    pointing at ah4c's /play/tuner/<channel>."""
    from ..models import AppSettings
    settings = AppSettings.get()
    ah4c_url = (settings.effective_fc_player_bridge_ah4c_url() or '').strip()
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        gn_start     = _MASTER_GRACENOTE_START
        content = generate_fc_player_m3u(filters, base_url=base_url, ah4c_base_url=ah4c_url,
                                          namespace_start=gn_start, gracenote=True)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-fc-player-ah4c-gracenote.m3u"'})
    path = _artifact('master-fc-player-ah4c-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            'FastChannels Player ah4c Gracenote M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-fc-player-ah4c-gracenote.m3u',
    )


@output_bp.route('/m3u/fc-player/gracenote')
def m3u_fc_player_gracenote():
    """Gracenote-guide variant of the FastChannels Player bridge M3U: only channels
    with a Gracenote ID, emitted with tvc-guide-stationid."""
    from .. import fc_player_bridge
    if not _fc_player_bridge_ready():
        return _fc_player_not_configured()
    base_url = public_base_url()
    filters  = _filters()
    if filters:
        gn_start     = _MASTER_GRACENOTE_START
        content = generate_fc_player_m3u(filters, base_url=base_url,
                                          namespace_start=gn_start, gracenote=True)
        return Response(content, mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-fc-player-gracenote.m3u"'})
    path = _artifact('master-fc-player-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            'FastChannels Player Gracenote M3U artifact is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name='fastchannels-fc-player-gracenote.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/fc-player')
def feed_m3u_fc_player(slug):
    """FastChannels Player DRM-bridge M3U for a feed. Pair with /feeds/<slug>/epg.xml."""
    from .. import fc_player_bridge
    if not _fc_player_bridge_ready():
        return _fc_player_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-fc-player-m3u', ext='m3u')
    if path is None:
        return Response(
            f'FastChannels Player M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-fc-player.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/fc-player/ah4c')
def feed_m3u_fc_player_ah4c(slug):
    """ah4c-routed variant of the FastChannels Player bridge M3U for a feed.
    Pair with /feeds/<slug>/epg.xml, same as the standard variant."""
    from ..models import AppSettings
    settings = AppSettings.get()
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-fc-player-ah4c-m3u', ext='m3u')
    if path is None:
        return Response(
            f'FastChannels Player ah4c M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-fc-player-ah4c.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/fc-player/ah4c/gracenote')
def feed_m3u_fc_player_ah4c_gracenote(slug):
    """Gracenote-guide variant of the ah4c-routed FastChannels Player bridge M3U
    for a feed. Pair with the Gracenote guide, not /feeds/<slug>/epg.xml."""
    from ..models import AppSettings
    settings = AppSettings.get()
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (blocked := _split_guide_only(feed)):
        return blocked
    path = _artifact(f'feed-{slug}-fc-player-ah4c-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            f'FastChannels Player ah4c Gracenote M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-fc-player-ah4c-gracenote.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/fc-player/gracenote')
def feed_m3u_fc_player_gracenote(slug):
    """Gracenote-guide variant of the FastChannels Player bridge M3U for a feed.
    Pair with the Gracenote guide, not /feeds/<slug>/epg.xml."""
    from .. import fc_player_bridge
    if not _fc_player_bridge_ready():
        return _fc_player_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (blocked := _split_guide_only(feed)):
        return blocked
    path = _artifact(f'feed-{slug}-fc-player-gracenote-m3u', ext='m3u')
    if path is None:
        return Response(
            f'FastChannels Player Gracenote M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-fc-player-gracenote.m3u',
    )


def _split_guide_only(feed):
    """Gracenote playlists are only built for feeds in split guide mode (a mixed
    feed's DVR sources use its mixed playlists), so for a mixed feed say so rather
    than serve a leftover file or warm forever."""
    if (feed.guide_mode or 'split') == 'mixed':
        return Response(
            f'Feed {feed.slug} uses one mixed playlist, so it has no separate Gracenote playlist. '
            'Use its mixed playlist instead.\n',
            status=404,
            mimetype='text/plain',
        )
    return None


def _feed_bridge_mixed_artifact(slug: str, key: str, label: str):
    """Serve a mixed-guide bridge playlist. These are only built for feeds in
    mixed guide mode, so anything else is a 404 rather than a forever-warming 503."""
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (feed.guide_mode or 'split') != 'mixed':
        return Response(
            f'Feed {feed.slug} is not in mixed guide mode. Turn it on from the Feeds page.\n',
            status=404,
            mimetype='text/plain',
        )
    path = _artifact(f'feed-{slug}-{key}-mixed-m3u', ext='m3u')
    if path is None:
        return Response(
            f'{label} mixed M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-{key}-mixed.m3u',
    )


@output_bp.route('/feeds/<slug>/m3u/prismcast/mixed')
def feed_m3u_prismcast_mixed(slug):
    """Mixed-guide PrismCast DRM-bridge M3U for a feed. Pair with /feeds/<slug>/epg.xml."""
    from ..models import AppSettings
    if not AppSettings.get().prismcast_capture_configured():
        return _prismcast_not_configured()
    return _feed_bridge_mixed_artifact(slug, 'prismcast', 'PrismCast')


@output_bp.route('/feeds/<slug>/m3u/fc-player/mixed')
def feed_m3u_fc_player_mixed(slug):
    """Mixed-guide FastChannels Player bridge M3U for a feed. Pair with /feeds/<slug>/epg.xml."""
    if not _fc_player_bridge_ready():
        return _fc_player_not_configured()
    return _feed_bridge_mixed_artifact(slug, 'fc-player', 'FastChannels Player')


@output_bp.route('/feeds/<slug>/m3u/fc-player/ah4c/mixed')
def feed_m3u_fc_player_ah4c_mixed(slug):
    """Mixed-guide ah4c-routed FastChannels Player bridge M3U for a feed.
    Pair with /feeds/<slug>/epg.xml."""
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    return _feed_bridge_mixed_artifact(slug, 'fc-player-ah4c', 'FastChannels Player ah4c')


def _adbtuner_bridge_ready() -> bool:
    """ADBTuner's DVR playlists need the method on and Set up done (the list id)."""
    from .. import fc_player_bridge
    return fc_player_bridge.adbtuner_bridge_active()


def _adbtuner_not_configured():
    return Response(
        'ADBTuner is not turned on or not set up. Set it up on the Bridge page.\n',
        status=409,
        mimetype='text/plain',
    )


@output_bp.route('/m3u/fc-player/adbtuner-source')
def m3u_fc_player_adbtuner_source():
    """The playlist ADBTuner's passthrough list polls (app/adbtuner.py): every
    bridge channel, both guide types, at its /play/fc-player/... URL. ADBTuner
    keys each channel on its channel-id and serves it at
    /stream/passthrough/<list_id>/<channel-id>; the DVR uses the ADBTuner
    playlists below, not this one. Built live if the artifact isn't there yet,
    because ADBTuner fetches it while Set up creates the list."""
    from ..models import AppSettings
    settings = AppSettings.get()
    if not (settings.bridge_enabled and settings.fc_player_bridge_enabled
            and settings.effective_adbtuner_url()):
        return _adbtuner_not_configured()
    path = _artifact('master-fc-player-adbtuner-source-m3u', ext='m3u')
    if path is None:
        return Response(generate_fc_player_m3u({}, base_url=public_base_url(), gracenote=None,
                                               with_drm_matches=True, bridge_method='adbtuner'),
                        mimetype='application/x-mpegurl')
    return _send_feed_artifact(path, mimetype='application/x-mpegurl',
                               download_name='fastchannels-adbtuner-source.m3u')


def _feed_adbtuner_artifact(slug: str, key: str, filename: str):
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(f'feed-{slug}-{key}', ext='m3u')
    if path is None:
        return Response(
            f'FastChannels Player ADBTuner M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(path, mimetype='application/x-mpegurl', download_name=filename)


@output_bp.route('/feeds/<slug>/m3u/fc-player/adbtuner')
def feed_m3u_fc_player_adbtuner(slug):
    """ADBTuner-routed FastChannels Player bridge M3U for a feed: every entry is
    ADBTuner's /stream/passthrough/... URL. Pair with /feeds/<slug>/epg.xml."""
    if not _adbtuner_bridge_ready():
        return _adbtuner_not_configured()
    return _feed_adbtuner_artifact(slug, 'fc-player-adbtuner-m3u', f'{slug}-fc-player-adbtuner.m3u')


@output_bp.route('/feeds/<slug>/m3u/fc-player/adbtuner/gracenote')
def feed_m3u_fc_player_adbtuner_gracenote(slug):
    """Gracenote half of the ADBTuner-routed bridge M3U (split guide mode)."""
    if not _adbtuner_bridge_ready():
        return _adbtuner_not_configured()
    return _feed_adbtuner_artifact(slug, 'fc-player-adbtuner-gracenote-m3u',
                                   f'{slug}-fc-player-adbtuner-gracenote.m3u')


@output_bp.route('/feeds/<slug>/m3u/fc-player/adbtuner/mixed')
def feed_m3u_fc_player_adbtuner_mixed(slug):
    """Mixed-guide ADBTuner-routed bridge M3U for a feed. Pair with /feeds/<slug>/epg.xml."""
    if not _adbtuner_bridge_ready():
        return _adbtuner_not_configured()
    return _feed_bridge_mixed_artifact(slug, 'fc-player-adbtuner', 'FastChannels Player ADBTuner')


@output_bp.route('/feeds/<slug>/m3u/combined/ah4c')
def feed_m3u_combined_ah4c(slug):
    """Whole feed in one playlist: mixed-guide standard channels plus the bridge
    channels routed through ah4c. Register it in Channels DVR as an MPEG-TS
    source and pair it with /feeds/<slug>/epg.xml. Mixed guide mode only."""
    if not _ah4c_bridge_ready():
        return _fc_player_ah4c_not_configured()
    feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    if (feed.guide_mode or 'split') != 'mixed':
        return Response(
            f'Feed {feed.slug} is not in mixed guide mode. Turn it on from the Feeds page.\n',
            status=404,
            mimetype='text/plain',
        )
    path = _artifact(f'feed-{slug}-combined-ah4c-m3u', ext='m3u')
    if path is None:
        return Response(
            f'Combined ah4c M3U artifact for {feed.slug} is warming. Retry shortly.',
            status=503,
            mimetype='text/plain',
            headers={'Retry-After': '15'},
        )
    return _send_feed_artifact(
        path,
        mimetype='application/x-mpegurl',
        download_name=f'{slug}-combined-ah4c.m3u',
    )
