import logging

from flask import Blueprint, Response, redirect, request, send_file, stream_with_context
from ..generators.m3u import feed_number_kwargs, feed_to_query_filters, generate_fc_player_m3u, generate_prismcast_m3u
from ..generators.playlists import playlist_builders, playlist_key
from ..generators.xmltv import feed_xml_artifact_key, generate_xmltv_stream
from ..models import AppSettings, Feed
from ..url import public_base_url
from ..xml_cache import (
    get_artifact, get_xml_artifact, gracenote_playlist_answer, note_artifact_request,
    note_gracenote_request, note_playlist_fetch, _xml_stale_path, _GLOBAL_XML_STALE,
)

log = logging.getLogger(__name__)

output_bp = Blueprint('output', __name__)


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


# ── playlists ─────────────────────────────────────────────────────────────────
#
# One route serves every playlist: the ones in _PATHS, at /m3u<path> for all
# channels and /feeds/<slug>/m3u<path> for a feed. Before 6.6.0 each came as two
# or three (#122); the old URLs still work:
#   .../mixed      the same playlist
#   .../gracenote  see _gracenote_answer

def _refused(message: str, status: int) -> Response:
    return Response(message + '\n', status=status, mimetype='text/plain')


def _prismcast_blocked():
    if not AppSettings.get().prismcast_capture_configured():
        return _refused('PrismCast bridge mode is disabled or not configured. Enable it in Bridge settings.', 409)


def _fc_player_blocked():
    from .. import fc_player_bridge
    if not fc_player_bridge.hdmi_bridge_active():
        return _refused('FastChannels Player bridge is not enabled/configured. Set it up in Settings.', 409)


def _ah4c_blocked():
    from .. import fc_player_bridge
    if not fc_player_bridge.ah4c_bridge_active():
        return _refused('ah4c support is not enabled/configured. Set it up in Settings > FastChannels Player.', 409)


def _adbtuner_blocked():
    from .. import fc_player_bridge
    if not fc_player_bridge.adbtuner_bridge_active():
        return _refused('ADBTuner is not turned on or not set up. Set it up on the Bridge page.', 409)


def _capture_blocked():
    from .. import capture
    if not capture.is_active():
        return _refused('Built-in Capture is not installed or is turned off (Bridge page).', 503)
    if not AppSettings.get().bridge_enabled:
        return _refused('Bridge mode is off (Bridge page), so no DRM channels are marked for capture.', 503)


def _charon_blocked():
    from .charon import _not_ready
    return _not_ready()


# URL path below /m3u -> (variant in app/generators/playlists.py, why it can't be
# served right now or None). '' is the regular playlist.
_PATHS = {
    '': ('', lambda: None),
    '/prismcast': ('prismcast', _prismcast_blocked),
    '/fc-player': ('fc-player', _fc_player_blocked),
    '/fc-player/ah4c': ('fc-player-ah4c', _ah4c_blocked),
    '/fc-player/adbtuner': ('fc-player-adbtuner', _adbtuner_blocked),
    '/capture': ('capture', _capture_blocked),
    '/charon': ('charon', _charon_blocked),
    '/combined/ah4c': ('combined-ah4c', _ah4c_blocked),
    '/combined/capture': ('combined-capture', _capture_blocked),
    '/combined/charon': ('combined-charon', _charon_blocked),
}
_FEED_ONLY = ('/fc-player/adbtuner', '/combined/ah4c', '/combined/capture', '/combined/charon')


def combined_playlist_paths() -> dict[str, str | None]:
    """Feed API field -> path below /feeds/<slug> of each whole-feed playlist
    (regular channels plus one bridge method's), None while it can't be served."""
    return {f"combined_{path.rsplit('/', 1)[-1]}_url": f'/m3u{path}' if blocked() is None else None
            for path, (_variant, blocked) in _PATHS.items() if path.startswith('/combined/')}


def _client() -> str:
    """Who is asking, for telling whether one client reads two playlists. The
    program name is part of it because behind Docker's NAT every client can
    have the same address."""
    ip = request.headers.get('X-Forwarded-For') or request.remote_addr or ''
    agent = (request.headers.get('User-Agent') or '').split('/', 1)[0]
    return f'{ip} {agent}'


def _playlist_id(path: str, slug: str | None, filters: dict) -> str:
    """A playlist as note_playlist_fetch records it."""
    return f'{slug or ""}|{path}|{sorted(filters.items())}'


def _m3u_response(content: str, download_name: str) -> Response:
    return Response(content, mimetype='application/x-mpegurl',
                    headers={'Content-Disposition': f'attachment; filename="{download_name}.m3u"'})


def _gracenote_answer(path: str, slug: str | None, filters: dict):
    """What a retired .../gracenote URL answers, or None for the full playlist.
    Its channels are in the playlist without the suffix now, which can also be
    part of the feed's single-source one."""
    variant = _PATHS[path][0]
    note_gracenote_request(variant, slug, filtered=bool(filters))
    carriers = [_playlist_id(path, slug, filters)]
    feed_slug = slug or ('default' if not filters else None)
    if feed_slug:
        carriers += [_playlist_id(p, feed_slug, {}) for p in _PATHS if p.startswith('/combined/')
                     and (path == '' or p.endswith(path.rsplit('/', 1)[-1]))]
    if feed_slug == 'default':
        # The main playlists and the Default feed's are the same channels.
        carriers += [_playlist_id(path, None, {}), _playlist_id(path, 'default', {})]
    answer = gracenote_playlist_answer(_client(), carriers)
    if answer == 'empty':
        return _m3u_response('#EXTM3U\n', 'fastchannels-gracenote')
    if answer == 'wait':
        return Response(
            'This playlist was merged into the one without /gracenote in FastChannels 6.6.0. '
            'Remove this source once that one has refreshed.\n',
            status=503, mimetype='text/plain', headers={'Retry-After': '3600'})
    return None


def _serve_playlist(path: str, slug: str | None = None, *, gracenote: bool = False):
    variant, blocked = _PATHS[path]
    if (refusal := blocked()) is not None:
        return refusal
    if slug:
        Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    filters = {} if slug else _filters()
    if gracenote and (answer := _gracenote_answer(path, slug, filters)) is not None:
        return answer

    download_name = '-'.join(p for p in (slug or 'fastchannels', variant) if p)
    if filters:
        # Filtered master playlists are built live, not cached.
        response = _m3u_response(
            playlist_builders(None, public_base_url(), filters=filters)[variant](), download_name)
    else:
        cached = _artifact(playlist_key(variant, slug), ext='m3u')
        if cached is None:
            return _warming('Playlist')
        response = _send_feed_artifact(cached, mimetype='application/x-mpegurl',
                                       download_name=f'{download_name}.m3u')
    if not gracenote and request.method == 'GET':
        note_playlist_fetch(_client(), _playlist_id(path, slug, filters))
    return response


def _warming(what: str) -> Response:
    return Response(f'{what} is being built. Retry shortly.\n', status=503, mimetype='text/plain',
                    headers={'Retry-After': '15'})


def _add_playlist_routes() -> None:
    for path in _PATHS:
        name = path.strip('/').replace('/', '_').replace('-', '_')
        combined = path.startswith('/combined/')
        for prefix, scope in (('/m3u', 'm3u'), ('/feeds/<slug>/m3u', 'feed_m3u')):
            if scope == 'm3u' and path in _FEED_ONLY:
                continue
            endpoint = f'{scope}_{name}' if name else scope

            def view(slug=None, path=path):
                return _serve_playlist(path, slug)

            def gracenote_view(slug=None, path=path):
                return _serve_playlist(path, slug, gracenote=True)

            output_bp.add_url_rule(prefix + path, endpoint, view)
            if not combined:
                output_bp.add_url_rule(f'{prefix}{path}/mixed', f'{endpoint}_mixed', view)
                output_bp.add_url_rule(f'{prefix}{path}/gracenote', f'{endpoint}_gracenote', gracenote_view)


_add_playlist_routes()


@output_bp.route('/feeds/<slug>/native/m3u')
def feed_native_m3u(slug):
    """From before 6.6.0, when the regular playlist left out channels with a
    Gracenote ID: the regular playlist without Gracenote IDs or channel
    descriptions, so what's set up on this URL looks the same as before."""
    Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
    path = _artifact(playlist_key('native', slug), ext='m3u')
    if path is None:
        return _warming('Playlist')
    return _send_feed_artifact(path, mimetype='application/x-mpegurl', download_name=f'{slug}-native.m3u')


def _prismcast_ts(slug: str | None):
    """MPEG-TS variant of the PrismCast playlists: DRM entries point at our own
    /play/prismcast/<id>.ts resolver, which 302s to PrismCast's raw-TS capture
    output instead of its HLS one. Generated live (not artifact-cached) since
    it's meant for occasional consumption by external fallback tooling, not
    repeated DVR polling."""
    if (refusal := _prismcast_blocked()) is not None:
        return refusal
    settings = AppSettings.get()
    base_url = public_base_url()
    filters, kw = _filters(), {}
    if slug:
        feed = Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()
        filters, kw = feed_to_query_filters(feed.filters or {}), feed_number_kwargs(feed)
    content = generate_prismcast_m3u(
        filters, base_url=base_url, prismcast_url=(settings.effective_prismcast_url() or '').strip(),
        inner_base_url=(settings.effective_prismcast_inner_url() or base_url).strip(), ts=True, **kw)
    return _m3u_response(content, f'{slug or "fastchannels"}-prismcast-ts')


@output_bp.route('/m3u/prismcast/ts')
def m3u_prismcast_ts():
    return _prismcast_ts(None)


@output_bp.route('/feeds/<slug>/m3u/prismcast/ts')
def feed_m3u_prismcast_ts(slug):
    return _prismcast_ts(slug)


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


@output_bp.route('/m3u/fc-player/adbtuner-source')
def m3u_fc_player_adbtuner_source():
    """The playlist ADBTuner's passthrough list polls (app/adbtuner.py): every
    bridge channel at its /play/fc-player/... URL. ADBTuner keys each channel on
    its channel-id and serves it at /stream/passthrough/<list_id>/<channel-id>;
    the DVR uses the ADBTuner playlists, not this one. Built live if the artifact
    isn't there yet, because ADBTuner fetches it while Set up creates the list."""
    settings = AppSettings.get()
    if not (settings.bridge_enabled and settings.fc_player_bridge_enabled
            and settings.effective_adbtuner_url()):
        return _refused('ADBTuner is not turned on or not set up. Set it up on the Bridge page.', 409)
    path = _artifact(playlist_key('fc-player-adbtuner-source'), ext='m3u')
    if path is None:
        return Response(generate_fc_player_m3u({}, base_url=public_base_url(), with_drm_matches=True),
                        mimetype='application/x-mpegurl')
    return _send_feed_artifact(path, mimetype='application/x-mpegurl',
                               download_name='fastchannels-adbtuner-source.m3u')


# ── guides ────────────────────────────────────────────────────────────────────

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


@output_bp.route('/feeds/<slug>/epg.xml')
@output_bp.route('/feeds/<slug>/native/epg.xml')
def feed_epg(slug):
    """A feed's guide: every channel of its playlists. The native URL is an alias
    from before 6.6.0, when this one left out channels with a Gracenote ID."""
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
