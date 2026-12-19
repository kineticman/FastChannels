"""Charon bridge method — a Charon server (github.com/nuken/Charon) as the encoder.

Charon is a Windows app: a pool of real Chrome tuners that capture a tab with
Chrome's own (usually hardware) H.264 encoder and serve MPEG-TS. Since Charon
1.1.6 another app can ask it to tune any page from a trusted origin:

    GET <charon>/stream/url?u=<url-encoded page>&name=<label>

That origin must be in Charon's Trusted Origins, which also makes Chrome treat it
as a secure context, so Widevine (EME) works on our /watch pages over plain http.
Charon answers 403 for an untrusted origin and 503 + Retry-After when all of its
tuners are busy, so no stream limit is needed on the Channels DVR side.

Public (DVR clients can't sign in):
    /m3u/charon[/gracenote]                      bridge-only playlists
    /feeds/<slug>/m3u/charon[/gracenote|/mixed]  the same per feed
    /feeds/<slug>/m3u/combined/charon            whole feed in one playlist
    /play/charon/<id>.ts                         302 to Charon's /stream/url
    /play/auto-charon/<source>/<id>.m3u8         tune-time routing for the above

Admin:
    POST /api/charon/test
    POST /api/feeds/<id>/push-charon-to-dvr            bridge-only source(s) in Channels DVR
    POST /api/feeds/<id>/push-combined-charon-to-dvr   whole feed as one Channels DVR source
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from urllib.parse import quote, urlsplit

import requests
from flask import Blueprint, Response, abort, g, jsonify, redirect, request

from ..log_numbers import log_numbers
from ..models import AppSettings, Channel, Feed, Source
from ..url import public_base_url

logger = logging.getLogger(__name__)

charon_bp = Blueprint('charon', __name__)

# Charon 1.1.6 is the first release with /stream/url and Trusted Origins.
_MIN_VERSION_HINT = 'Charon 1.1.6 or newer'
_TEST_SECONDS = 25           # longest the setup test reads the test stream
_TEST_FRAMES = 60            # decoded frames that count as "playing"


def _text(msg: str, status: int, retry_after: int | None = None) -> Response:
    headers = {'Retry-After': str(retry_after)} if retry_after else {}
    return Response(msg.rstrip() + '\n', status=status, mimetype='text/plain', headers=headers)


def charon_url() -> str:
    return (AppSettings.get().effective_charon_url() or '').strip().rstrip('/')


def watch_base_url() -> str:
    """The address Charon's Chrome loads our /watch pages from: the Server URL.
    Charon runs on another computer, so loopback never works here."""
    return (public_base_url() or '').strip().rstrip('/')


def origin_of(url: str) -> str:
    """scheme://host[:port], lower-case, default port dropped: the form Charon
    compares Trusted Origins in (CharonConfig.NormalizeOrigin)."""
    parts = urlsplit(url or '')
    if parts.scheme not in ('http', 'https') or not parts.hostname:
        return ''
    host = parts.hostname.lower()
    if ':' in host:
        host = f'[{host}]'
    default = 80 if parts.scheme == 'http' else 443
    port = f':{parts.port}' if parts.port and parts.port != default else ''
    return f'{parts.scheme}://{host}{port}'


def stream_url(charon: str, page_url: str, name: str) -> str:
    return f'{charon}/stream/url?u={quote(page_url, safe="")}&name={quote(name or "", safe="")}'


def _watch_url(channel_id: int, request_id: str = '') -> str:
    # capture=1: unmuted, no overlay or cursor (templates/watch.html). _v is the
    # cache-buster /watch would otherwise redirect to add.
    url = f'{watch_base_url()}/watch/{channel_id}?capture=1&_v=3'
    if request_id:
        url += f'&fc_request_id={quote(request_id, safe="")}'
    return url


# ── playlist output ───────────────────────────────────────────────────────────

def _not_ready() -> Response | None:
    settings = AppSettings.get()
    if not settings.bridge_enabled:
        return _text('Bridge mode is off (Bridge page), so no DRM channels are marked for Charon.', 503)
    if not settings.charon_capture_configured():
        return _text('Charon is turned off or has no server URL (Bridge page).', 503)
    return None


def _serve_artifact(key: str, download_name: str, what: str) -> Response:
    from .output import _artifact, _send_feed_artifact
    path = _artifact(key, ext='m3u')
    if path is None:
        return _text(f'{what} is being built. Retry shortly.', 503, retry_after=15)
    return _send_feed_artifact(path, mimetype='application/x-mpegurl', download_name=download_name)


@charon_bp.route('/m3u/charon')
def m3u_charon():
    """DRM channels through Charon, standard-guide half (pair with /epg.xml).
    Import alongside the regular M3U. Filters (?source= etc.) build it live."""
    if (blocked := _not_ready()):
        return blocked
    from ..generators.m3u import generate_charon_m3u
    from .output import _filters
    if (filters := _filters()):
        return Response(generate_charon_m3u(filters, base_url=public_base_url()),
                        mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-charon.m3u"'})
    return _serve_artifact('master-charon-m3u', 'fastchannels-charon.m3u', 'The Charon playlist')


@charon_bp.route('/m3u/charon/gracenote')
def m3u_charon_gracenote():
    """Gracenote-guide half of /m3u/charon (tvc-guide-stationid, no XMLTV)."""
    if (blocked := _not_ready()):
        return blocked
    from ..generators.m3u import generate_charon_m3u, _MASTER_GRACENOTE_START
    from .output import _filters
    if (filters := _filters()):
        return Response(generate_charon_m3u(filters, base_url=public_base_url(), gracenote=True,
                                            namespace_start=_MASTER_GRACENOTE_START),
                        mimetype='application/x-mpegurl',
                        headers={'Content-Disposition': 'attachment; filename="fastchannels-charon-gracenote.m3u"'})
    return _serve_artifact('master-charon-gracenote-m3u', 'fastchannels-charon-gracenote.m3u',
                           'The Charon Gracenote playlist')


def _feed(slug: str) -> Feed:
    return Feed.query.filter_by(slug=slug, is_enabled=True).first_or_404()


def _mixed_only(feed) -> Response | None:
    if (feed.guide_mode or 'split') != 'mixed':
        return _text(f'Feed {feed.slug} is not in mixed guide mode. Turn it on from the Feeds page.', 404)
    return None


@charon_bp.route('/feeds/<slug>/m3u/charon')
def feed_m3u_charon(slug):
    """A feed's Charon playlist, standard-guide half. Pair with /feeds/<slug>/epg.xml."""
    if (blocked := _not_ready()):
        return blocked
    feed = _feed(slug)
    return _serve_artifact(f'feed-{feed.slug}-charon-m3u', f'{feed.slug}-charon.m3u',
                           f'The Charon playlist for {feed.slug}')


@charon_bp.route('/feeds/<slug>/m3u/charon/gracenote')
def feed_m3u_charon_gracenote(slug):
    if (blocked := _not_ready()):
        return blocked
    feed = _feed(slug)
    from .output import _split_guide_only
    if (blocked := _split_guide_only(feed)):
        return blocked
    return _serve_artifact(f'feed-{feed.slug}-charon-gracenote-m3u', f'{feed.slug}-charon-gracenote.m3u',
                           f'The Charon Gracenote playlist for {feed.slug}')


@charon_bp.route('/feeds/<slug>/m3u/charon/mixed')
def feed_m3u_charon_mixed(slug):
    """A mixed-guide feed's Charon playlist: one Channels DVR source for both guides."""
    if (blocked := _not_ready()):
        return blocked
    feed = _feed(slug)
    if (blocked := _mixed_only(feed)):
        return blocked
    return _serve_artifact(f'feed-{feed.slug}-charon-mixed-m3u', f'{feed.slug}-charon-mixed.m3u',
                           f'The Charon playlist for {feed.slug}')


@charon_bp.route('/feeds/<slug>/m3u/combined/charon')
def feed_m3u_combined_charon(slug):
    """The whole feed in one playlist: standard channels direct, DRM channels through
    Charon, decided at tune time (/play/auto-charon/...). Mixed guide mode only."""
    if (blocked := _not_ready()):
        return blocked
    feed = _feed(slug)
    if (blocked := _mixed_only(feed)):
        return blocked
    return _serve_artifact(f'feed-{feed.slug}-combined-charon-m3u', f'{feed.slug}-combined-charon.m3u',
                           f'The single playlist for {feed.slug}')


# ── play ──────────────────────────────────────────────────────────────────────

def _charon_channel(channel, include_drm_matches: bool = True) -> bool:
    """A channel Charon serves: a DRM channel Chrome can play, not on a site only
    Built-in Capture signs in to, and not assigned to another bridge method.
    include_drm_matches also accepts tune-time Paramount matches for the explicit
    /play/charon handoff; the combined auto route keeps its old channel test."""
    from ..capture import SITE_SOURCES
    from ..drm_bridge import source_uses_bridge
    from ..generators.m3u import _needs_prismcast_bridge, _prismcast_capturable
    from .play import _channel_needs_bridge
    needs = _channel_needs_bridge(channel) if include_drm_matches else _needs_prismcast_bridge(channel)
    return (needs and _prismcast_capturable(channel)
            and not (channel.source and channel.source.name in SITE_SOURCES)
            and source_uses_bridge(channel.source, 'charon'))


@charon_bp.route('/play/charon/<int:channel_id>.ts')
def play_charon(channel_id: int):
    """Hand the client to Charon: a 302 to its /stream/url for this channel's
    /watch page. The client then reads MPEG-TS straight from Charon, and gets
    Charon's own 503 when its tuners are all busy."""
    from .play import _channel_is_retired, _client_ip, _gone_response, channel_for_keyed_id, play
    channel = channel_for_keyed_id(channel_id)
    if _channel_is_retired(channel):
        return _gone_response()
    if not _charon_channel(channel):
        from ..capture import SITE_SOURCES
        from ..drm_bridge import source_uses_bridge
        from ..generators.m3u import _prismcast_capturable
        from .play import _channel_needs_bridge
        if (_channel_needs_bridge(channel) and _prismcast_capturable(channel)
                and not (channel.source and channel.source.name in SITE_SOURCES)
                and not source_uses_bridge(channel.source, 'charon')):
            return _text('This channel is assigned to another bridge method in FastChannels.', 409)
        # Not (or no longer) a DRM channel: play it directly like any other.
        return play(channel.source.name, channel.source_channel_id)
    if (blocked := _not_ready()):
        return blocked
    request_id = getattr(g, 'request_id', '') or ''
    target = stream_url(charon_url(), _watch_url(channel.id, request_id), channel.name)
    logger.info('[charon] request_id=%s ip=%s source=%s channel_id=%s channel_name=%s%s -> %s',
                request_id or '-', _client_ip(), channel.source.name, channel.source_channel_id,
                channel.name, log_numbers(channel), charon_url())
    return redirect(target, 302)


@charon_bp.route('/play/auto-charon/<source_name>/<channel_id>.m3u8')
def play_auto_charon(source_name: str, channel_id: str):
    """The single playlist's URL (generate_combined_m3u via='charon'), routed when
    Channels DVR tunes: a DRM channel goes to Charon, anything else straight to
    its stream, so a channel keeps its URL if it starts or stops needing the bridge."""
    from .play import _channel_is_retired, _gone_response, play
    channel = (Channel.query.join(Source)
               .filter(Source.name == source_name, Channel.source_channel_id == channel_id)
               .first())
    if not channel:
        abort(404)
    if _channel_is_retired(channel):
        return _gone_response()
    if not _charon_channel(channel, include_drm_matches=False):
        from ..capture import SITE_SOURCES
        from ..drm_bridge import source_uses_bridge
        from ..generators.m3u import _needs_prismcast_bridge, _prismcast_capturable
        if (_needs_prismcast_bridge(channel) and _prismcast_capturable(channel)
                and not (channel.source and channel.source.name in SITE_SOURCES)
                and not source_uses_bridge(channel.source, 'charon')):
            return _text('This channel is assigned to another bridge method in FastChannels.', 409)
        return play(source_name, channel_id)
    return redirect(f'/play/charon/{channel.id}.ts', 302)


# ── setup test ────────────────────────────────────────────────────────────────

def _check(label: str, ok: bool | None, detail: str, fix: str = '') -> dict:
    return {'label': label, 'state': 'ok' if ok else ('skip' if ok is None else 'fail'),
            'detail': detail, 'fix': fix}


def _test_report(request_id: str) -> dict:
    """What the setup-test page reported (play.setup_test_report), or {}."""
    from .play import _watch_debug_key, _watch_debug_redis
    rdb = _watch_debug_redis()
    if not rdb:
        return {}
    try:
        raw = rdb.get(_watch_debug_key(request_id))
        return json.loads(raw) if raw else {}
    except Exception:
        return {}


@charon_bp.route('/api/charon/test', methods=['POST'])
def test_charon():
    """Setup check: Charon reachable and new enough, our address in its Trusted
    Origins, then the built-in Widevine test video played through /stream/url.
    Passes on what the test page itself reports (frames decoded), as the PrismCast
    test does, since a stream of bytes flows even when the page shows an error."""
    charon = charon_url()
    if not charon:
        return jsonify({'error': 'Enter the Charon server address first.'}), 400
    base = watch_base_url()
    origin = origin_of(base)
    checks = []

    host = (urlsplit(base).hostname or '').lower()
    if not base or host in ('localhost', '127.0.0.1', '::1'):
        checks.append(_check('FastChannels address', False,
                             f'The Server URL is {base or "not set"}, which Charon\'s computer can\'t reach.',
                             'Set Settings > FastChannels Server URL to this server\'s LAN address, '
                             'e.g. http://192.168.1.20:5523.'))
        return jsonify({'ok': False, 'checks': checks, 'origin': origin})
    checks.append(_check('FastChannels address', True, f'Charon will load channels from {base}.'))

    try:
        r = requests.get(f'{charon}/api/status', timeout=5, headers={'Accept': 'application/json'})
        r.raise_for_status()
        status = r.json()
    except (requests.RequestException, ValueError) as exc:
        checks.append(_check('Charon reachable', False, f'No answer from {charon}/api/status ({type(exc).__name__}).',
                             'Check that Charon is running, the address and port (48590 by default) are right, '
                             'and Windows Firewall allows Charon on private networks.'))
        return jsonify({'ok': False, 'checks': checks, 'origin': origin})
    max_tuners = status.get('maxTuners')
    checks.append(_check('Charon reachable', True, f'Charon answered, with {max_tuners} tuner(s).'))

    trusted = status.get('trustedOrigins')
    if trusted is None:
        checks.append(_check('Trusted Origins', False, 'This Charon has no Trusted Origins setting.',
                             f'Update to {_MIN_VERSION_HINT}.'))
        return jsonify({'ok': False, 'checks': checks, 'origin': origin})
    if origin not in [origin_of(t) for t in trusted]:
        checks.append(_check('Trusted Origins', False, f'{origin} is not in Charon\'s Trusted Origins.',
                             f'In Charon (dashboard or window), add {origin} to Trusted Origins and save, '
                             'then test again.'))
        return jsonify({'ok': False, 'checks': checks, 'origin': origin})
    checks.append(_check('Trusted Origins', True, f'{origin} is trusted, so DRM can play over http.'))

    request_id = f'charon-test-{uuid.uuid4().hex[:12]}'
    page = f'{base}/watch/setup-test/drm?fc_request_id={request_id}'
    started = time.monotonic()
    received, first_byte, report = 0, None, {}
    try:
        with requests.get(stream_url(charon, page, 'FastChannels setup test'),
                          stream=True, timeout=(5, 20)) as resp:
            if resp.status_code == 503:
                checks.append(_check('Test video', False, 'All of Charon\'s tuners are busy.',
                                     'Stop a stream or raise Max Tuners in Charon, then test again.'))
                return jsonify({'ok': False, 'checks': checks, 'origin': origin})
            if resp.status_code != 200:
                checks.append(_check('Test video', False,
                                     f'Charon answered HTTP {resp.status_code}: {resp.text[:200].strip()}'))
                return jsonify({'ok': False, 'checks': checks, 'origin': origin})
            next_poll = 0.0
            for chunk in resp.iter_content(chunk_size=65536):
                received += len(chunk)
                now = time.monotonic() - started
                if first_byte is None and chunk:
                    first_byte = now
                if now >= next_poll:
                    next_poll = now + 1
                    report = _test_report(request_id)
                    if (report.get('frames') or 0) >= _TEST_FRAMES or report.get('error'):
                        break
                if now >= _TEST_SECONDS:
                    break
    except requests.RequestException as exc:
        logger.info('[charon] setup test stream ended: %s', exc)
    report = _test_report(request_id) or report

    frames = int(report.get('frames') or 0)
    if not report:
        checks.append(_check('Test video', False,
                             f'Charon sent {received:,} bytes, but the test page never loaded in its Chrome.',
                             f'Open {page.split("?")[0]} in a browser on the Charon computer. If it doesn\'t load, '
                             'the Server URL or a firewall is blocking it.'))
    elif report.get('widevine') is False or not report.get('eme'):
        checks.append(_check('Test video', False, 'The page loaded, but Chrome offered no Widevine.',
                             f'Make sure {origin} is in Trusted Origins exactly, and restart Charon.'))
    elif frames < _TEST_FRAMES:
        why = report.get('error') or 'no error reported'
        checks.append(_check('Test video', False, f'Only {frames} frame(s) decoded ({why}).'))
    else:
        timing = f', first video after {first_byte:.1f} s' if first_byte is not None else ''
        checks.append(_check('Test video', True,
                             f'Charon played the Widevine test video: {frames} frames at '
                             f'{report.get("size") or "?"}{timing}.'))
    ok = all(c['state'] == 'ok' for c in checks)
    logger.info('[charon] setup test %s: %s', 'passed' if ok else 'failed', checks[-1]['detail'])
    return jsonify({'ok': ok, 'checks': checks, 'origin': origin})


# ── Channels DVR ──────────────────────────────────────────────────────────────

def _push_preflight():
    """(dvr_url, None) when a Charon push can go ahead, else (None, response)."""
    settings = AppSettings.get()
    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return None, (jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400)
    if not settings.charon_capture_configured():
        return None, (jsonify({'error': 'Charon is turned off or has no server URL. '
                                        'Set it up on the Bridge page.'}), 400)
    return dvr_url, None


def _too_many(count: int, what: str):
    from .api_dvr import _CHANNELS_DVR_RECOMMENDED_MAX
    if count > _CHANNELS_DVR_RECOMMENDED_MAX and not bool((request.get_json(silent=True) or {}).get('force')):
        return jsonify({
            'error': f'{what} has {count} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409
    return None


@charon_bp.route('/api/feeds/<int:feed_id>/push-charon-to-dvr', methods=['POST'])
def push_feed_charon(feed_id):
    """Register this feed's Charon output in Channels DVR: one mixed source, or a
    standard + Gracenote pair in split guide mode. MPEG-TS, and no stream limit:
    Charon refuses a tune itself when all of its tuners are busy."""
    from .api_dvr import _dvr_error_response, _dvr_put_source, _mixed_guide_unsupported, _stale_gracenote_source
    from ..generators.m3u import (_charon_bridge_channels, _has_gracenote_claim, feed_number_kwargs,
                                  feed_to_query_filters, generate_charon_m3u)
    from ..xml_cache import write_artifact

    feed = Feed.query.get_or_404(feed_id)
    dvr_url, blocked = _push_preflight()
    if blocked:
        return blocked
    filters = feed_to_query_filters(feed.filters or {})
    channels = _charon_bridge_channels(filters)
    gn_count = sum(1 for ch in channels if _has_gracenote_claim(ch))
    std_count = len(channels) - gn_count
    if not channels:
        return jsonify({'error': 'This feed has no channels Charon can play.'}), 400

    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    if (blocked := _too_many(len(channels) if mixed else max(std_count, gn_count), 'This Charon output')):
        return blocked

    base = public_base_url()
    kw = feed_number_kwargs(feed)
    m3u = f'{base}/feeds/{feed.slug}/m3u'
    std_name = f'FastChannels {feed.name} Charon'
    gn_name = f'FastChannels {feed.name} Charon Gracenote'
    epg = f'{base}/feeds/{feed.slug}/epg.xml'
    added = []
    try:
        if mixed:
            write_artifact(f'feed-{feed.slug}-charon-mixed-m3u',
                           lambda fp: fp.write(generate_charon_m3u(filters, base_url=base, gracenote=None, **kw)),
                           ext='m3u')
            r = _dvr_put_source(dvr_url, std_name, 'MPEG-TS', f'{m3u}/charon/mixed', epg, mixed=True)
            r.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [std_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, gn_name)})
        if gn_count:
            write_artifact(f'feed-{feed.slug}-charon-gracenote-m3u',
                           lambda fp: fp.write(generate_charon_m3u(filters, base_url=base, gracenote=True, **kw)),
                           ext='m3u')
            r = _dvr_put_source(dvr_url, gn_name, 'MPEG-TS', f'{m3u}/charon/gracenote')
            r.raise_for_status()
            added.append(gn_name)
        if std_count:
            write_artifact(f'feed-{feed.slug}-charon-m3u',
                           lambda fp: fp.write(generate_charon_m3u(filters, base_url=base, **kw)), ext='m3u')
            r = _dvr_put_source(dvr_url, std_name, 'MPEG-TS', f'{m3u}/charon', epg)
            r.raise_for_status()
            added.append(std_name)
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout, requests.exceptions.HTTPError) as exc:
        return _dvr_error_response(exc)
    return jsonify({'ok': True, 'sources_added': added})


@charon_bp.route('/api/feeds/<int:feed_id>/push-combined-charon-to-dvr', methods=['POST'])
def push_feed_combined_charon(feed_id):
    """Register the whole feed as ONE Channels DVR source: mixed-guide standard
    channels plus the DRM channels through Charon, routed at tune time. Takes the
    feed's main source name, so it replaces the regular push in place, and reports
    the sources it makes redundant. MPEG-TS: Charon's output is a transport stream,
    and an MPEG-TS-type source plays the HLS channels too."""
    from .api_dvr import (_dvr_error_response, _dvr_put_source, _feed_combined_charon_redundant_sources,
                          _mixed_guide_unsupported, _stale_sources)
    from ..generators.m3u import combined_channel_count, feed_number_kwargs, feed_to_query_filters, generate_combined_m3u
    from ..generators.xmltv import feed_xml_artifact_key, write_xmltv
    from ..xml_cache import write_artifact, write_xml_artifact

    feed = Feed.query.get_or_404(feed_id)
    dvr_url, blocked = _push_preflight()
    if blocked:
        return blocked
    if (feed.guide_mode or 'split') != 'mixed':
        return jsonify({'error': 'The single playlist needs this feed in mixed guide mode. '
                                 'Switch the feed to one mixed playlist first.'}), 409
    if (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked

    base = public_base_url()
    filters = feed_to_query_filters(feed.filters or {})
    channel_count = combined_channel_count(filters, 'charon')
    if channel_count == 0:
        return jsonify({'error': 'This feed has no eligible channels to add to Channels DVR.'}), 400
    if (blocked := _too_many(channel_count, 'This feed')):
        return blocked

    kw = feed_number_kwargs(feed)
    xml_key = feed_xml_artifact_key(feed)
    write_xml_artifact(
        xml_key,
        lambda fp: write_xmltv(fp, {} if xml_key == 'master' else filters,
                               base_url=base, feed_name=None if xml_key == 'master' else feed.name),
    )
    write_artifact(f'feed-{feed.slug}-combined-charon-m3u',
                   lambda fp: fp.write(generate_combined_m3u(filters, base_url=base, via='charon', **kw)),
                   ext='m3u')

    name = f'FastChannels {feed.name}'
    try:
        r = _dvr_put_source(dvr_url, name, 'MPEG-TS', f'{base}/feeds/{feed.slug}/m3u/combined/charon',
                            f'{base}/feeds/{feed.slug}/epg.xml', mixed=True)
        r.raise_for_status()
    except (requests.exceptions.ConnectionError, requests.exceptions.Timeout, requests.exceptions.HTTPError) as exc:
        return _dvr_error_response(exc)
    return jsonify({'ok': True, 'sources_added': [name], 'mixed': True, 'channel_count': channel_count,
                    'stream_type': 'MPEG-TS',
                    'stale_sources': _stale_sources(dvr_url, _feed_combined_charon_redundant_sources(feed))})
