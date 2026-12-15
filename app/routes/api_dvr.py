import logging
import re
import secrets
import time as _time
import requests as _req

logger = logging.getLogger(__name__)

from flask import Blueprint, jsonify, request
from types import SimpleNamespace
from sqlalchemy import or_
from ..extensions import db
from ..models import Source, Channel, AppSettings, Feed
from ..scrapers import registry
from ..scrapers.base import missing_audit_config
from ..url import public_base_url
from .tasks import (
    held_auto_disable_reason,
    hold_auto_disable,
    trigger_xml_refresh,
)
from ..xml_cache import (
    get_artifact,
    get_xml_artifact,
    note_artifact_request,
)
from .admin import _feed_split_counts

dvr_bp = Blueprint('api_dvr', __name__)

_CHANNELS_DVR_RECOMMENDED_MAX = 750


def _dvr_source_key(name: str) -> str:
    """Channels DVR keys a custom source by its alphanumeric-stripped name."""
    return re.sub(r'[^a-zA-Z0-9]', '', name)


def _dvr_get_source(dvr_url: str, name: str, timeout: int = 15) -> dict:
    """A custom source's settings, or {} if there is no such source (Channels
    DVR answers 200 with an empty object for a name it doesn't know)."""
    r = _req.get(f"{dvr_url}/providers/m3u/sources/{_dvr_source_key(name)}", timeout=timeout, verify=False)
    r.raise_for_status()
    try:
        data = r.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _dvr_put_source(dvr_url: str, name: str, dvr_type: str, url: str, xmltv_url: str = '',
                    *, mixed: bool = False, timeout: int = 30):
    """Create or update a custom M3U source.

    PUT replaces the source's whole settings object, so start from what the
    DVR already has: anything the user set there themselves (stream limit,
    start number, logo preference) would otherwise be wiped on every re-push.
    An existing source is then told to re-read its playlist.

    mixed=True sets guide_preference='gracenote' ("Use Gracenote IDs from
    playlist when present"), which is what lets one source carry both
    tvc-guide-stationid and XMLTV-mapped channels. A source created before
    Channels DVR 2026.08.14 has no guide_preference and is treated as XMLTV
    only, so it has to be sent explicitly.
    """
    existing = _dvr_get_source(dvr_url, name, timeout=timeout)
    payload = dict(existing)
    payload.pop('version', None)
    payload.update({'name': name, 'type': dvr_type, 'source': 'URL', 'url': url})
    payload.setdefault('refresh', '24')
    if xmltv_url:
        payload['xmltv_url'] = xmltv_url
        payload.setdefault('xmltv_refresh', '3600')
    else:
        payload.pop('xmltv_url', None)
        payload.pop('xmltv_refresh', None)
    if mixed:
        payload['guide_preference'] = 'gracenote'
    source_url = f"{dvr_url}/providers/m3u/sources/{_dvr_source_key(name)}"
    resp = _req.put(source_url, json=payload, timeout=timeout, verify=False)
    # The DVR loads a new source's playlist straight away, but an existing one
    # keeps its old channel list until the next scheduled refresh (24h) unless
    # told to re-read it — which matters when the URL just changed.
    if resp.ok and existing:
        try:
            _req.post(f"{source_url}/refresh", timeout=timeout, verify=False)
        except _req.exceptions.RequestException:
            logger.warning('[dvr] refresh after updating source %r failed', name, exc_info=True)
    return resp


# First Channels DVR build where one Custom Source can mix XMLTV and Gracenote
# mappings AND reliably reloads its XMLTV guide (the feature landed in
# 2026.08.14.1836; the guide-reload bug was fixed in 2026.08.25.0133).
_MIXED_GUIDE_MIN_DVR_VERSION = (2026, 8, 25, 133)


def _parse_dvr_version(version: str) -> tuple[int, ...] | None:
    """'2026.10.06.0736' -> (2026, 10, 6, 736); None if it isn't that shape."""
    m = re.fullmatch(r'(\d{4})\.(\d{1,2})\.(\d{1,2})\.(\d{1,4})', (version or '').strip())
    return tuple(int(g) for g in m.groups()) if m else None


def _mixed_guide_unsupported(dvr_url: str):
    """A 409 the user can override if this Channels DVR may not support a
    mixed-guide source, else None. A server without the feature accepts the
    push but ignores the Gracenote IDs, leaving those channels with no guide
    and no error anywhere.

    Two cases, both read from /status:
      * version older than _MIXED_GUIDE_MIN_DVR_VERSION — the feature isn't there;
      * a new enough version on the stable track — the feature shipped in
        pre-releases and we can't tell from here whether stable has it yet.
    The request can carry confirm_mixed=true to push anyway. If /status can't
    be fetched or has an unfamiliar version string, carry on and let the push
    itself report any connection problem.
    """
    if (request.get_json(silent=True) or {}).get('confirm_mixed'):
        return None
    try:
        r = _req.get(f"{dvr_url}/status", timeout=8, verify=False)
        r.raise_for_status()
        status = r.json()
        version = str(status.get('version') or '')
    except Exception:
        return None
    parsed = _parse_dvr_version(version)
    if parsed is None:
        return None
    if parsed < _MIXED_GUIDE_MIN_DVR_VERSION:
        error = (f'Channels DVR {version} is too old for mixed guide mode, which needs '
                 '2026.08.25 or newer. Gracenote channels in this feed would show no guide. '
                 'Update Channels DVR, or switch this feed back to separate standard + '
                 'Gracenote playlists.')
    elif status.get('prerelease') is False:
        error = (f'Channels DVR {version} is on the stable track. Mixed guide sources '
                 'arrived in the pre-release track and may not be in stable yet; if they '
                 "aren't, Gracenote channels in this feed will show no guide.")
    else:
        return None
    return jsonify({
        'error': error,
        'requires_mixed_confirm': True,
        'dvr_version': version,
        'dvr_prerelease': status.get('prerelease'),
    }), 409


def _feed_gracenote_source_names(feed: Feed) -> dict[str, str]:
    """The Gracenote-half DVR sources a split-mode push registers for a feed,
    mapped to the playlist path each one points at. A mixed-mode push makes
    them redundant (their channels now ride in the main source)."""
    base = f'/feeds/{feed.slug}/m3u'
    return {
        f'FastChannels {feed.name} Gracenote':                       f'{base}/gracenote',
        f'FastChannels {feed.name} PrismCast Gracenote':             f'{base}/prismcast/gracenote',
        f'FastChannels {feed.name} Android Bridge Gracenote':        f'{base}/fc-player/gracenote',
        f'FastChannels {feed.name} Android Bridge Gracenote (ah4c)': f'{base}/fc-player/ah4c/gracenote',
        f'FastChannels {feed.name} Built-in Capture Gracenote':      f'{base}/capture/gracenote',
        f'FastChannels {feed.name} Charon Gracenote':                f'{base}/charon/gracenote',
    }


def _feed_combined_capture_redundant_sources(feed: Feed) -> dict[str, tuple[str, ...]]:
    """DVR sources the single capture playlist (generate_combined_m3u via='capture')
    makes redundant: the feed's Gracenote half plus its separate capture sources."""
    base = f'/feeds/{feed.slug}/m3u'
    return {
        f'FastChannels {feed.name} Gracenote':                  (f'{base}/gracenote',),
        f'FastChannels {feed.name} Built-in Capture':           (f'{base}/capture', f'{base}/capture/mixed'),
        f'FastChannels {feed.name} Built-in Capture Gracenote': (f'{base}/capture/gracenote',),
    }


def _feed_combined_charon_redundant_sources(feed: Feed) -> dict[str, tuple[str, ...]]:
    """DVR sources the single Charon playlist (generate_combined_m3u via='charon')
    makes redundant: the feed's Gracenote half plus its separate Charon sources."""
    base = f'/feeds/{feed.slug}/m3u'
    return {
        f'FastChannels {feed.name} Gracenote':        (f'{base}/gracenote',),
        f'FastChannels {feed.name} Charon':           (f'{base}/charon', f'{base}/charon/mixed'),
        f'FastChannels {feed.name} Charon Gracenote': (f'{base}/charon/gracenote',),
    }


# The single-playlist pushes: (main-source playlist path suffix, redundant-source map).
_COMBINED_PUSHES = (
    ('combined/ah4c', lambda feed: _feed_combined_ah4c_redundant_sources(feed)),
    ('combined/capture', lambda feed: _feed_combined_capture_redundant_sources(feed)),
    ('combined/charon', lambda feed: _feed_combined_charon_redundant_sources(feed)),
)


def _feed_combined_ah4c_redundant_sources(feed: Feed) -> dict[str, tuple[str, ...]]:
    """DVR sources the single ah4c playlist (generate_combined_ah4c_m3u) makes
    redundant, mapped to the playlist paths each may point at: the feed's
    Gracenote halves plus its separate ah4c bridge source."""
    base = f'/feeds/{feed.slug}/m3u'
    return {
        f'FastChannels {feed.name} Gracenote':                       (f'{base}/gracenote',),
        f'FastChannels {feed.name} Android Bridge (ah4c)':           (f'{base}/fc-player/ah4c', f'{base}/fc-player/ah4c/mixed'),
        f'FastChannels {feed.name} Android Bridge Gracenote (ah4c)': (f'{base}/fc-player/ah4c/gracenote',),
    }


def _dvr_source_points_at(dvr_url: str, name: str, path: str | tuple[str, ...]) -> bool:
    """True if the DVR has a source by this name whose playlist URL is still
    our `path` (or one of them) — i.e. it's one we registered and nobody has
    repurposed."""
    url = (_dvr_get_source(dvr_url, name).get('url') or '').split('?', 1)[0].rstrip('/')
    return url.endswith(path)


def _stale_sources(dvr_url: str, candidates: dict) -> list[str]:
    """The candidates ({name: path(s)}) still registered in the DVR and still
    pointing at us. Best-effort: the push that asks has already succeeded."""
    stale = []
    for name, path in candidates.items():
        try:
            if _dvr_source_points_at(dvr_url, name, path):
                stale.append(name)
        except Exception:
            logger.warning('[dvr] could not check for leftover source %r', name, exc_info=True)
    return stale


def _stale_gracenote_source(dvr_url: str, feed: Feed, name: str) -> list[str]:
    """[name] if that split-mode Gracenote source is still registered in the
    DVR after a mixed push, else []. Best-effort: the push already succeeded."""
    try:
        path = _feed_gracenote_source_names(feed)[name]
        return [name] if _dvr_source_points_at(dvr_url, name, path) else []
    except Exception:
        logger.warning('[dvr] could not check for leftover source %r', name, exc_info=True)
        return []


def _ensure_feed_dvr_artifacts(feed: Feed, base_url: str, *, has_gracenote: bool,
                               prismcast: bool = False, fc_player: bool = False,
                               capture: bool = False, ah4c_url: str | None = None,
                               force_refresh: bool = False, mixed: bool = False) -> None:
    """Ensure feed artifacts exist before handing URLs to Channels DVR.

    Normal output serving is allowed to keep stale M3U files on disk while the
    async refresh job catches up. A DVR import is a user-triggered snapshot, so
    force_refresh rebuilds this feed synchronously to reflect recent channel
    enable/disable edits before Channels DVR fetches the URL.
    """
    from ..generators.xmltv import feed_xml_artifact_key
    xml_key = feed_xml_artifact_key(feed)
    if prismcast:
        std_key = f'feed-{feed.slug}-prismcast-m3u'
        gn_key  = f'feed-{feed.slug}-prismcast-gracenote-m3u'
    elif capture:
        std_key = f'feed-{feed.slug}-capture-m3u'
        gn_key  = f'feed-{feed.slug}-capture-gracenote-m3u'
    elif fc_player:
        std_key = f'feed-{feed.slug}-fc-player-m3u'
        gn_key  = f'feed-{feed.slug}-fc-player-gracenote-m3u'
    else:
        std_key = f'feed-{feed.slug}-m3u'
        gn_key  = f'feed-{feed.slug}-gracenote-m3u'

    # Channels DVR is about to fetch these, so count that as a request now:
    # refresh passes skip idle artifacts, and _ready below waits on them. Once
    # noted they're no longer idle, so an idle one's out-of-date file would be
    # served as-is — rebuild this feed now instead.
    idle = [note_artifact_request(key) for key in (xml_key, std_key, gn_key)]
    if any(idle):
        force_refresh = True

    if force_refresh:
        from ..generators.m3u import (
            generate_gracenote_m3u,
            generate_m3u,
            generate_prismcast_m3u,
            generate_capture_m3u,
            generate_fc_player_m3u,
            feed_number_kwargs,
            feed_to_query_filters,
        )
        from ..generators.xmltv import write_xmltv
        from ..xml_cache import write_artifact, write_xml_artifact

        filters = feed_to_query_filters(feed.filters or {})
        std_kw = gn_kw = feed_number_kwargs(feed)

        write_xml_artifact(
            xml_key,
            lambda fp: write_xmltv(fp, {} if xml_key == 'master' else filters,
                                   base_url=base_url, feed_name=None if xml_key == 'master' else feed.name),
        )

        if mixed:
            # Mixed guide mode: one playlist per output instead of a std/Gracenote pair.
            from ..generators.m3u import generate_mixed_m3u
            if prismcast:
                settings = AppSettings.get()
                prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/') if settings.prismcast_capture_configured() else ''
                prismcast_inner = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
                key, writer = f'feed-{feed.slug}-prismcast-mixed-m3u', lambda fp: fp.write(generate_prismcast_m3u(
                    filters, base_url=base_url, prismcast_url=prismcast_url,
                    inner_base_url=prismcast_inner, gracenote=None, **std_kw))
            elif capture:
                key, writer = f'feed-{feed.slug}-capture-mixed-m3u', lambda fp: fp.write(generate_capture_m3u(
                    filters, base_url=base_url, gracenote=None, **std_kw))
            elif fc_player and ah4c_url:
                key, writer = f'feed-{feed.slug}-fc-player-ah4c-mixed-m3u', lambda fp: fp.write(generate_fc_player_m3u(
                    filters, base_url=base_url, ah4c_base_url=ah4c_url, gracenote=None, **std_kw))
            elif fc_player:
                key, writer = f'feed-{feed.slug}-fc-player-mixed-m3u', lambda fp: fp.write(generate_fc_player_m3u(
                    filters, base_url=base_url, gracenote=None, **std_kw))
            else:
                key, writer = f'feed-{feed.slug}-mixed-m3u', lambda fp: fp.write(generate_mixed_m3u(
                    filters, base_url=base_url, **std_kw))
            write_artifact(key, writer, ext='m3u')
            return

        if prismcast:
            settings = AppSettings.get()
            prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/') if settings.prismcast_capture_configured() else ''
            prismcast_inner = (settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
            write_artifact(
                std_key,
                lambda fp: fp.write(generate_prismcast_m3u(
                    filters,
                    base_url=base_url,
                    prismcast_url=prismcast_url,
                    inner_base_url=prismcast_inner,
                    **std_kw,
                )),
                ext='m3u',
            )
            if has_gracenote:
                write_artifact(
                    gn_key,
                    lambda fp: fp.write(generate_prismcast_m3u(
                        filters,
                        base_url=base_url,
                        prismcast_url=prismcast_url,
                        inner_base_url=prismcast_inner,
                        gracenote=True,
                        **gn_kw,
                    )),
                    ext='m3u',
                )
        elif capture:
            write_artifact(
                std_key,
                lambda fp: fp.write(generate_capture_m3u(filters, base_url=base_url, **std_kw)),
                ext='m3u',
            )
            if has_gracenote:
                write_artifact(
                    gn_key,
                    lambda fp: fp.write(generate_capture_m3u(filters, base_url=base_url, gracenote=True, **gn_kw)),
                    ext='m3u',
                )
        elif fc_player:
            write_artifact(
                std_key,
                lambda fp: fp.write(generate_fc_player_m3u(filters, base_url=base_url, **std_kw)),
                ext='m3u',
            )
            if has_gracenote:
                write_artifact(
                    gn_key,
                    lambda fp: fp.write(generate_fc_player_m3u(
                        filters,
                        base_url=base_url,
                        gracenote=True,
                        **gn_kw,
                    )),
                    ext='m3u',
                )
            if ah4c_url:
                write_artifact(
                    f'feed-{feed.slug}-fc-player-ah4c-m3u',
                    lambda fp: fp.write(generate_fc_player_m3u(
                        filters, base_url=base_url, ah4c_base_url=ah4c_url, **std_kw,
                    )),
                    ext='m3u',
                )
                if has_gracenote:
                    write_artifact(
                        f'feed-{feed.slug}-fc-player-ah4c-gracenote-m3u',
                        lambda fp: fp.write(generate_fc_player_m3u(
                            filters, base_url=base_url, ah4c_base_url=ah4c_url, gracenote=True, **gn_kw,
                        )),
                        ext='m3u',
                    )
        else:
            write_artifact(
                std_key,
                lambda fp: fp.write(generate_m3u(filters, base_url=base_url, **std_kw)),
                ext='m3u',
            )
            if has_gracenote:
                write_artifact(
                    gn_key,
                    lambda fp: fp.write(generate_gracenote_m3u(
                        filters,
                        base_url=base_url,
                        **gn_kw,
                    )),
                    ext='m3u',
                )
        return

    def _ready() -> bool:
        xml_path, _ = get_xml_artifact(xml_key)
        if get_artifact(std_key, ext='m3u') is None:
            return False
        if xml_path is None:
            return False
        if has_gracenote and get_artifact(gn_key, ext='m3u') is None:
            return False
        return True

    if _ready():
        return

    trigger_xml_refresh()
    deadline = _time.time() + 20
    while _time.time() < deadline:
        if _ready():
            return
        _time.sleep(0.2)
    raise TimeoutError(f'timed out waiting for feed artifacts: {feed.slug}')


def _channel_query_summary(query, parse_gracenote) -> tuple[int, bool]:
    """Return count and whether any channel in the query has a valid Gracenote ID."""
    base_query = query.order_by(None)
    count = base_query.count()
    if count == 0:
        return 0, False

    candidates = (
        base_query.with_entities(Channel.gracenote_id, Channel.slug, Channel.gracenote_mode)
        .filter(
            or_(
                (Channel.gracenote_id != None) & (Channel.gracenote_id != ''),
                Channel.slug.like('%|%'),
            )
        )
        .limit(256)
        .all()
    )
    has_gracenote = any(
        parse_gracenote(SimpleNamespace(
            gracenote_id=row.gracenote_id,
            slug=row.slug,
            gracenote_mode=row.gracenote_mode,
        ))
        for row in candidates
    )
    return count, has_gracenote


def _dvr_stream_format(query) -> str:
    """Channels DVR stream format (the source 'type') for an M3U built from `query`.

    Returns 'MPEG-TS' when every channel is a raw transport stream (e.g. an
    HDHomeRun OTA tuner, stream_type='mpegts') so Channels DVR ingests it via
    ffmpeg without the user having to flip the format by hand. Otherwise 'HLS' —
    the correct default for FAST sources whose /play endpoint serves HLS. A
    source carries a single type, so a mixed feed stays 'HLS' (no regression).
    """
    rows = query.order_by(None).with_entities(Channel.stream_type).all()
    types = {(r[0] or 'hls').lower() for r in rows}
    return 'MPEG-TS' if types and types <= {'mpegts'} else 'HLS'


@dvr_bp.route('/feeds/<int:feed_id>/push-to-dvr', methods=['POST'])
def push_feed_to_dvr(feed_id):
    """Register this feed as custom M3U source(s) in Channels DVR.

    Registers up to two sources:
    - Gracenote source (no EPG URL): only if the feed has channels with
      Gracenote IDs — DVR fetches its own guide data via tvc-guide-stationid.
    - Standard source (with our EPG XML): always registered.
    """
    from ..generators.m3u import _build_channel_query, _parse_gracenote_id, feed_to_query_filters

    feed = Feed.query.get_or_404(feed_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400

    base = public_base_url()

    # Check if this feed has any channels with Gracenote IDs using the same
    # logic as generate_gracenote_m3u() so we don't register an empty source.
    feed_query = _build_channel_query(feed_to_query_filters(feed.filters or {}))
    channel_count, has_gracenote = _channel_query_summary(feed_query, _parse_gracenote_id)
    dvr_type = _dvr_stream_format(feed_query)
    if channel_count == 0:
        return jsonify({'error': 'This feed has no eligible channels to add to Channels DVR.'}), 400

    # standard_count = channels that go into the regular M3U (non-gracenote channels)
    split = _feed_split_counts(feed)
    standard_count = split['standard_count']

    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This feed has {channel_count} channels. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    try:
        _ensure_feed_dvr_artifacts(feed, base, has_gracenote=has_gracenote, force_refresh=True, mixed=mixed)
    except TimeoutError:
        return jsonify({'error': 'Timed out waiting for feed artifacts to build. Try again in a moment.'}), 503

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed)

    gn_name  = f"FastChannels {feed.name} Gracenote"
    epg_name = f"FastChannels {feed.name}"
    sources_added = []

    try:
        if mixed:
            # One source carries both guide types (see _dvr_put_source).
            r0 = _put(epg_name, f"{base}/feeds/{feed.slug}/m3u/mixed", f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
            r0.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [epg_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, gn_name)})

        if has_gracenote:
            r1 = _put(gn_name, f"{base}/feeds/{feed.slug}/m3u/gracenote")
            r1.raise_for_status()
            sources_added.append(gn_name)

        if standard_count > 0:
            r2 = _put(epg_name, f"{base}/feeds/{feed.slug}/m3u", f"{base}/feeds/{feed.slug}/epg.xml")
            r2.raise_for_status()
            sources_added.append(epg_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/feeds/<int:feed_id>/push-native-to-dvr', methods=['POST'])
def push_feed_native_to_dvr(feed_id):
    """Register this feed's native (scraped-only) output as one custom M3U
    source in Channels DVR: every standard channel on our own XMLTV, Gracenote
    assignments ignored. Named "... Native" so it sits alongside the regular
    push rather than overwriting it — it carries the same channels, so it is an
    alternative to that source, not an addition.
    """
    from ..generators.m3u import (
        _build_channel_query, feed_to_query_filters, feed_number_kwargs, generate_native_m3u,
    )
    from ..generators.xmltv import write_xmltv
    from ..xml_cache import write_artifact, write_xml_artifact

    feed = Feed.query.get_or_404(feed_id)
    if not AppSettings.get().native_output_enabled:
        return jsonify({'error': 'Native feed output is disabled in Settings.'}), 409
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400

    base = public_base_url()
    filters = feed_to_query_filters(feed.filters or {})
    feed_query = _build_channel_query(filters)
    channel_count = feed_query.order_by(None).count()
    dvr_type = _dvr_stream_format(feed_query)
    if channel_count == 0:
        return jsonify({'error': 'This feed has no eligible channels to add to Channels DVR.'}), 400

    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This feed has {channel_count} channels. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    # A DVR import is a user-triggered snapshot: rebuild this feed's native
    # artifacts now so the DVR doesn't fetch a stale (or still-warming) file.
    std_kw = feed_number_kwargs(feed)
    write_xml_artifact(
        f'feed-{feed.slug}-native',
        lambda fp: write_xmltv(fp, filters, base_url=base, feed_name=feed.name, native=True),
    )
    write_artifact(
        f'feed-{feed.slug}-native-m3u',
        lambda fp: fp.write(generate_native_m3u(filters, base_url=base, include_description=False,
                                                epg_url=f'{base}/feeds/{feed.slug}/native/epg.xml', **std_kw)),
        ext='m3u',
    )

    name = f"FastChannels {feed.name} Native"
    try:
        r = _dvr_put_source(dvr_url, name, dvr_type,
                            f"{base}/feeds/{feed.slug}/native/m3u", f"{base}/feeds/{feed.slug}/native/epg.xml")
        r.raise_for_status()
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': [name]})


@dvr_bp.route('/feeds/<int:feed_id>/push-prismcast-to-dvr', methods=['POST'])
def push_feed_prismcast_to_dvr(feed_id):
    """Register this feed's PrismCast (DRM-bridge) output as custom M3U source(s)
    in Channels DVR.

    Registers up to two sources, named distinctly from the standard push so they
    sit alongside it rather than overwriting it (Channels DVR keys a source by its
    alphanumeric-stripped name):
    - "… PrismCast Gracenote" (no EPG URL): only if the feed has Gracenote channels
      that PrismCast carries — DVR fetches guide data via tvc-guide-stationid.
    - "… PrismCast" (with our EPG XML): the standard-guide DRM-bridge playlist.
    """
    from ..generators.m3u import _build_channel_query, feed_to_query_filters

    feed = Feed.query.get_or_404(feed_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    if not settings.prismcast_capture_configured():
        return jsonify({'error': 'PrismCast bridge mode is disabled or not configured. Enable it in Bridge settings.'}), 400

    base = public_base_url()

    feed_query = _build_channel_query(feed_to_query_filters(feed.filters or {}))
    dvr_type = _dvr_stream_format(feed_query)

    # PrismCast partitions the same way as the standard feed; use the same counts.
    split = _feed_split_counts(feed)
    std_count = split.get('prismcast_count', 0)
    gn_count  = split.get('prismcast_gracenote_count', 0)
    has_gracenote = gn_count > 0
    if std_count == 0 and gn_count == 0:
        return jsonify({'error': 'This feed has no eligible PrismCast channels to add to Channels DVR.'}), 400

    # Each partition registers as its own DVR source, so gate the recommended-max
    # warning on the larger of the two.
    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    largest = (std_count + gn_count) if mixed else max(std_count, gn_count)
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if largest > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This PrismCast feed has {largest} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': largest,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    try:
        _ensure_feed_dvr_artifacts(feed, base, has_gracenote=has_gracenote, prismcast=True, force_refresh=True, mixed=mixed)
    except TimeoutError:
        return jsonify({'error': 'Timed out waiting for PrismCast feed artifacts to build. Try again in a moment.'}), 503

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed)

    gn_name  = f"FastChannels {feed.name} PrismCast Gracenote"
    std_name = f"FastChannels {feed.name} PrismCast"
    sources_added = []

    try:
        if mixed:
            r0 = _put(std_name, f"{base}/feeds/{feed.slug}/m3u/prismcast/mixed", f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
            r0.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [std_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, gn_name)})

        if has_gracenote:
            r1 = _put(gn_name, f"{base}/feeds/{feed.slug}/m3u/prismcast/gracenote")
            r1.raise_for_status()
            sources_added.append(gn_name)

        if std_count > 0:
            r2 = _put(std_name, f"{base}/feeds/{feed.slug}/m3u/prismcast", f"{base}/feeds/{feed.slug}/epg.xml")
            r2.raise_for_status()
            sources_added.append(std_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/feeds/<int:feed_id>/push-fc-player-to-dvr', methods=['POST'])
def push_feed_fc_player_to_dvr(feed_id):
    """Register this feed's FastChannels Android Bridge Channels (FastChannels
    Player DRM bridge) output, routed through the single fixed encoder_url, as
    custom M3U source(s) in Channels DVR.

    Registers up to two sources, named distinctly from the standard push so they
    sit alongside it rather than overwriting it:
    - "... Android Bridge Gracenote" (no EPG URL): only if the feed has trusted
      bridge channels with a Gracenote ID.
    - "... Android Bridge" (with our EPG XML): the standard-guide bridge playlist.

    See push_feed_fc_player_ah4c_to_dvr for the ah4c-routed sibling — kept as a
    separate route/button/UI section rather than folded into this one so someone
    not using ah4c never sees it.
    """
    from .. import fc_player_bridge

    feed = Feed.query.get_or_404(feed_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    if not fc_player_bridge.hdmi_bridge_active(settings):
        return jsonify({'error': 'FastChannels Player bridge mode is disabled or not configured. Enable it in Bridge settings.'}), 400

    base = public_base_url()

    # Every channel here plays through the HDMI encoder's capture URL (raw
    # transport stream, e.g. Channels DVR's own capture:// stream.mpg), not
    # through the original DRM source's own stream type — so unlike the other
    # push-to-dvr routes, this is never derived from the channels' stream_type.
    dvr_type = 'MPEG-TS'

    split = _feed_split_counts(feed)
    std_count = split.get('drm_bridge_count', 0)
    gn_count  = split.get('drm_bridge_gracenote_count', 0)
    has_gracenote = gn_count > 0
    if std_count == 0 and gn_count == 0:
        return jsonify({'error': 'This feed has no eligible FastChannels Android Bridge channels to add to Channels DVR.'}), 400

    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    largest = (std_count + gn_count) if mixed else max(std_count, gn_count)
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if largest > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This FastChannels Android Bridge feed has {largest} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': largest,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    try:
        _ensure_feed_dvr_artifacts(feed, base, has_gracenote=has_gracenote, fc_player=True, force_refresh=True, mixed=mixed)
    except TimeoutError:
        return jsonify({'error': 'Timed out waiting for FastChannels Android Bridge feed artifacts to build. Try again in a moment.'}), 503

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed)

    gn_name  = f"FastChannels {feed.name} Android Bridge Gracenote"
    std_name = f"FastChannels {feed.name} Android Bridge"
    sources_added = []

    try:
        if mixed:
            r0 = _put(std_name, f"{base}/feeds/{feed.slug}/m3u/fc-player/mixed", f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
            r0.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [std_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, gn_name)})

        if has_gracenote:
            r1 = _put(gn_name, f"{base}/feeds/{feed.slug}/m3u/fc-player/gracenote")
            r1.raise_for_status()
            sources_added.append(gn_name)

        if std_count > 0:
            r2 = _put(std_name, f"{base}/feeds/{feed.slug}/m3u/fc-player", f"{base}/feeds/{feed.slug}/epg.xml")
            r2.raise_for_status()
            sources_added.append(std_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/feeds/<int:feed_id>/push-fc-player-ah4c-to-dvr', methods=['POST'])
def push_feed_fc_player_ah4c_to_dvr(feed_id):
    """ah4c-routed sibling of push_feed_fc_player_to_dvr — same channel set, same
    EPG, but every entry points at ah4c's /play/tuner/<channel> instead of our own
    /play/fc-player/... route. Kept as its own route/button so the two stay in
    separate UI sections and someone not using ah4c never sees this one.

    Registers up to two sources:
    - "... Android Bridge (ah4c)" (with our EPG XML)
    - "... Android Bridge Gracenote (ah4c)" (no EPG URL): only if the feed has
      trusted bridge channels with a Gracenote ID.
    """
    from .. import fc_player_bridge

    feed = Feed.query.get_or_404(feed_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    if not fc_player_bridge.ah4c_bridge_active(settings):
        return jsonify({'error': 'ah4c Capture is disabled or not configured. Enable it in Bridge settings.'}), 400
    ah4c_url = (settings.effective_fc_player_bridge_ah4c_url() or '').strip()

    base = public_base_url()
    dvr_type = 'MPEG-TS'

    split = _feed_split_counts(feed)
    std_count = split.get('drm_bridge_count', 0)
    gn_count  = split.get('drm_bridge_gracenote_count', 0)
    has_gracenote = gn_count > 0
    if std_count == 0 and gn_count == 0:
        return jsonify({'error': 'This feed has no eligible FastChannels Android Bridge channels to add to Channels DVR.'}), 400

    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    largest = (std_count + gn_count) if mixed else max(std_count, gn_count)
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if largest > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This FastChannels Android Bridge feed has {largest} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': largest,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    try:
        _ensure_feed_dvr_artifacts(feed, base, has_gracenote=has_gracenote, fc_player=True,
                                    ah4c_url=ah4c_url, force_refresh=True, mixed=mixed)
    except TimeoutError:
        return jsonify({'error': 'Timed out waiting for FastChannels Android Bridge feed artifacts to build. Try again in a moment.'}), 503

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed)

    ah4c_name    = f"FastChannels {feed.name} Android Bridge (ah4c)"
    ah4c_gn_name = f"FastChannels {feed.name} Android Bridge Gracenote (ah4c)"
    sources_added = []

    try:
        if mixed:
            r0 = _put(ah4c_name, f"{base}/feeds/{feed.slug}/m3u/fc-player/ah4c/mixed", f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
            r0.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [ah4c_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, ah4c_gn_name)})

        if std_count > 0:
            r1 = _put(ah4c_name, f"{base}/feeds/{feed.slug}/m3u/fc-player/ah4c", f"{base}/feeds/{feed.slug}/epg.xml")
            r1.raise_for_status()
            sources_added.append(ah4c_name)

        if has_gracenote:
            r2 = _put(ah4c_gn_name, f"{base}/feeds/{feed.slug}/m3u/fc-player/ah4c/gracenote")
            r2.raise_for_status()
            sources_added.append(ah4c_gn_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/feeds/<int:feed_id>/push-combined-ah4c-to-dvr', methods=['POST'])
def push_feed_combined_ah4c_to_dvr(feed_id):
    """Register the whole feed as ONE Channels DVR source: mixed-guide standard
    channels plus the bridge channels routed through ah4c (see
    generate_combined_ah4c_m3u for why this is ah4c-only).

    Uses the feed's main source name ("FastChannels <feed>"), so it replaces
    the regular push in place rather than sitting beside it, and reports the
    Gracenote / separate ah4c sources that are now redundant.
    """
    from .. import fc_player_bridge
    from ..generators.m3u import (
        combined_ah4c_channel_count, feed_number_kwargs, feed_to_query_filters,
        generate_combined_ah4c_m3u,
    )
    from ..generators.xmltv import feed_xml_artifact_key, write_xmltv
    from ..xml_cache import write_artifact, write_xml_artifact

    feed = Feed.query.get_or_404(feed_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    if not fc_player_bridge.ah4c_bridge_active(settings):
        return jsonify({'error': 'ah4c Capture is disabled or not configured. Enable it in Bridge settings.'}), 400
    if (feed.guide_mode or 'split') != 'mixed':
        return jsonify({'error': 'The single playlist needs this feed in mixed guide mode. '
                                 'Switch the feed to one mixed playlist first.'}), 409
    if (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked

    base = public_base_url()
    filters = feed_to_query_filters(feed.filters or {})
    channel_count = combined_ah4c_channel_count(filters)
    if channel_count == 0:
        return jsonify({'error': 'This feed has no eligible channels to add to Channels DVR.'}), 400

    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This feed has {channel_count} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    std_kw = feed_number_kwargs(feed)
    xml_key = feed_xml_artifact_key(feed)
    write_xml_artifact(
        xml_key,
        lambda fp: write_xmltv(fp, {} if xml_key == 'master' else filters,
                               base_url=base, feed_name=None if xml_key == 'master' else feed.name),
    )
    write_artifact(
        f'feed-{feed.slug}-combined-ah4c-m3u',
        lambda fp: fp.write(generate_combined_ah4c_m3u(filters, base_url=base, **std_kw)),
        ext='m3u',
    )

    name = f"FastChannels {feed.name}"
    try:
        # MPEG-TS: an HLS-type source rejects ah4c's transport stream, while an
        # MPEG-TS-type one plays the HLS channels too.
        r = _dvr_put_source(dvr_url, name, 'MPEG-TS',
                            f"{base}/feeds/{feed.slug}/m3u/combined/ah4c",
                            f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
        r.raise_for_status()
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': [name], 'mixed': True, 'channel_count': channel_count,
                    'stale_sources': _stale_sources(dvr_url, _feed_combined_ah4c_redundant_sources(feed))})


def _dvr_error_response(exc):
    if isinstance(exc, _req.exceptions.ConnectionError):
        return jsonify({'error': 'Could not connect to Channels DVR.'}), 502
    if isinstance(exc, _req.exceptions.Timeout):
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    resp = exc.response
    return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502


def _capture_push_preflight(feed: Feed):
    """(dvr_url, None) when a capture push can go ahead, else (None, response)."""
    from .. import capture
    settings = AppSettings.get()
    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return None, (jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400)
    if not (settings.bridge_enabled and capture.is_active()):
        return None, (jsonify({'error': 'Built-in Capture is not installed or is turned off. '
                                        'Turn it on from the Bridge page.'}), 400)
    return dvr_url, None


@dvr_bp.route('/feeds/<int:feed_id>/push-capture-to-dvr', methods=['POST'])
def push_feed_capture_to_dvr(feed_id):
    """Register this feed's Built-in Capture output in Channels DVR: one mixed
    source, or a standard + Gracenote pair in split guide mode. No stream limit is
    set: when every tuner is busy the capture route turns the tune away itself, and
    anyone who wants Channels DVR to stop sooner sets the limit there."""
    from .. import capture
    feed = Feed.query.get_or_404(feed_id)
    dvr_url, blocked = _capture_push_preflight(feed)
    if blocked:
        return blocked

    split = _feed_split_counts(feed)
    std_count = split.get('capture_count', 0)
    gn_count = split.get('capture_gracenote_count', 0)
    if std_count == 0 and gn_count == 0:
        return jsonify({'error': 'This feed has no channels Built-in Capture can play.'}), 400

    mixed = (feed.guide_mode or 'split') == 'mixed'
    if mixed and (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked
    # The playlists link to HLS or MPEG-TS per the Bridge page; the source must match.
    dvr_type = 'MPEG-TS' if capture.read_config()['stream_format'] == 'ts' else 'HLS'
    largest = (std_count + gn_count) if mixed else max(std_count, gn_count)
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if largest > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This Built-in Capture output has {largest} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': largest,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    base = public_base_url()
    try:
        _ensure_feed_dvr_artifacts(feed, base, has_gracenote=gn_count > 0, capture=True,
                                   force_refresh=True, mixed=mixed)
    except TimeoutError:
        return jsonify({'error': 'Timed out building the capture playlist. Try again in a moment.'}), 503

    std_name = f"FastChannels {feed.name} Built-in Capture"
    gn_name = f"FastChannels {feed.name} Built-in Capture Gracenote"
    epg = f"{base}/feeds/{feed.slug}/epg.xml"
    added = []
    try:
        if mixed:
            r = _dvr_put_source(dvr_url, std_name, dvr_type, f"{base}/feeds/{feed.slug}/m3u/capture/mixed",
                                epg, mixed=True)
            r.raise_for_status()
            return jsonify({'ok': True, 'sources_added': [std_name], 'mixed': True,
                            'stale_sources': _stale_gracenote_source(dvr_url, feed, gn_name)})
        if gn_count:
            r = _dvr_put_source(dvr_url, gn_name, dvr_type, f"{base}/feeds/{feed.slug}/m3u/capture/gracenote")
            r.raise_for_status()
            added.append(gn_name)
        if std_count:
            r = _dvr_put_source(dvr_url, std_name, dvr_type, f"{base}/feeds/{feed.slug}/m3u/capture",
                                epg)
            r.raise_for_status()
            added.append(std_name)
    except (_req.exceptions.ConnectionError, _req.exceptions.Timeout, _req.exceptions.HTTPError) as exc:
        return _dvr_error_response(exc)
    return jsonify({'ok': True, 'sources_added': added})


def _feed_has_raw_ts(filters: dict) -> bool:
    """Whether any of the feed's standard channels is a raw MPEG-TS stream (e.g. an
    HDHomeRun tuner). Channels DVR rejects those in an HLS-type source."""
    from ..generators.m3u import _selected_channels
    return any((ch.stream_type or '').lower() == 'mpegts'
               for ch in _selected_channels(filters, gracenote='mixed'))


@dvr_bp.route('/feeds/<int:feed_id>/push-combined-capture-to-dvr', methods=['POST'])
def push_feed_combined_capture_to_dvr(feed_id):
    """Register the whole feed as ONE Channels DVR source: mixed-guide standard
    channels plus the DRM channels through Built-in Capture, routed at tune time
    (generate_combined_m3u via='capture'). Takes the feed's main source name, so it
    replaces the regular push in place, and reports the sources it makes redundant.
    No stream limit: the capture route refuses a tune itself when its tuners are full."""
    from ..generators.m3u import combined_channel_count, feed_number_kwargs, feed_to_query_filters, generate_combined_m3u
    from ..generators.xmltv import feed_xml_artifact_key, write_xmltv
    from ..xml_cache import write_artifact, write_xml_artifact

    feed = Feed.query.get_or_404(feed_id)
    dvr_url, blocked = _capture_push_preflight(feed)
    if blocked:
        return blocked
    if (feed.guide_mode or 'split') != 'mixed':
        return jsonify({'error': 'The single playlist needs this feed in mixed guide mode. '
                                 'Switch the feed to one mixed playlist first.'}), 409
    if (blocked := _mixed_guide_unsupported(dvr_url)):
        return blocked

    base = public_base_url()
    filters = feed_to_query_filters(feed.filters or {})
    channel_count = combined_channel_count(filters, 'capture')
    if channel_count == 0:
        return jsonify({'error': 'This feed has no eligible channels to add to Channels DVR.'}), 400
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'This feed has {channel_count} channels in one source. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    std_kw = feed_number_kwargs(feed)
    xml_key = feed_xml_artifact_key(feed)
    write_xml_artifact(
        xml_key,
        lambda fp: write_xmltv(fp, {} if xml_key == 'master' else filters,
                               base_url=base, feed_name=None if xml_key == 'master' else feed.name),
    )
    write_artifact(
        f'feed-{feed.slug}-combined-capture-m3u',
        lambda fp: fp.write(generate_combined_m3u(filters, base_url=base, via='capture', **std_kw)),
        ext='m3u',
    )

    name = f"FastChannels {feed.name}"
    # Capture output is HLS, so HLS unless the feed has raw-TS channels, which an
    # HLS-type source rejects (an MPEG-TS-type source plays HLS too).
    dvr_type = 'MPEG-TS' if _feed_has_raw_ts(filters) else 'HLS'
    try:
        r = _dvr_put_source(dvr_url, name, dvr_type,
                            f"{base}/feeds/{feed.slug}/m3u/combined/capture",
                            f"{base}/feeds/{feed.slug}/epg.xml", mixed=True)
        r.raise_for_status()
    except (_req.exceptions.ConnectionError, _req.exceptions.Timeout, _req.exceptions.HTTPError) as exc:
        return _dvr_error_response(exc)

    return jsonify({'ok': True, 'sources_added': [name], 'mixed': True, 'channel_count': channel_count,
                    'stream_type': dvr_type,
                    'stale_sources': _stale_sources(dvr_url, _feed_combined_capture_redundant_sources(feed))})


@dvr_bp.route('/feeds/<int:feed_id>/remove-dvr-gracenote-source', methods=['POST'])
def remove_feed_dvr_gracenote_source(feed_id):
    """Delete a leftover source of this feed from Channels DVR: a split-mode
    Gracenote source, or the separate ah4c bridge source once the single ah4c
    playlist has replaced it.

    Only for a feed in mixed guide mode, only for a name this feed's own pushes
    register (_feed_gracenote_source_names /
    _feed_combined_ah4c_redundant_sources), and only while the DVR source's
    playlist URL is still ours — never an arbitrary source.
    """
    feed = Feed.query.get_or_404(feed_id)
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    if (feed.guide_mode or 'split') != 'mixed':
        return jsonify({'error': 'This feed still uses its separate Gracenote source.'}), 409

    name = ((request.get_json(silent=True) or {}).get('name') or '').strip()
    path = _feed_gracenote_source_names(feed).get(name)
    needs_combined = []  # main-source paths that would make `name` redundant
    if not path:
        # A separate bridge source is only redundant while the feed's main DVR
        # source is the single playlist that absorbed it (ah4c or capture).
        for combined_path, redundant in _COMBINED_PUSHES:
            if name in (candidates := redundant(feed)):
                path = path or candidates[name]
                needs_combined.append(f'/feeds/{feed.slug}/m3u/{combined_path}')
    if not path:
        return jsonify({'error': 'Not a Gracenote source of this feed.'}), 400

    try:
        if needs_combined and not any(
                _dvr_source_points_at(dvr_url, f'FastChannels {feed.name}', p) for p in needs_combined):
            return jsonify({'error': f'"{name}" is still needed: this feed\'s main Channels DVR source '
                                     'is not a single playlist that includes it. Nothing removed.'}), 409
        if not _dvr_source_points_at(dvr_url, name, path):
            return jsonify({'error': f'"{name}" is not in Channels DVR, or no longer points at this feed. Nothing removed.'}), 409
        r = _req.delete(f"{dvr_url}/providers/m3u/sources/{_dvr_source_key(name)}", timeout=30, verify=False)
        r.raise_for_status()
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    logger.info('[dvr] removed leftover source %r for feed %s', name, feed.slug)
    return jsonify({'ok': True, 'removed': name})


@dvr_bp.route('/sources/<int:source_id>/push-to-dvr', methods=['POST'])
def push_source_to_dvr(source_id):
    """Register a source-filtered raw output as custom M3U source(s) in Channels DVR."""
    from ..generators.m3u import _build_channel_query, _parse_gracenote_id

    source = Source.query.get_or_404(source_id)
    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400

    base = public_base_url()
    source_query = _build_channel_query({'source': [source.name]})
    channel_count, has_gracenote = _channel_query_summary(source_query, _parse_gracenote_id)
    dvr_type = _dvr_stream_format(source_query)
    if channel_count == 0:
        return jsonify({'error': f'{source.display_name} has no eligible channels to add to Channels DVR.'}), 400
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'{source.display_name} has {channel_count} channels. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed)

    query_param = f"?source={source.name}"
    std_name = f"FastChannels {source.display_name}"
    gn_name = f"FastChannels {source.display_name} Gracenote"
    sources_added = []

    try:
        if has_gracenote:
            r1 = _put(gn_name, f"{base}/m3u/gracenote{query_param}")
            r1.raise_for_status()
            sources_added.append(gn_name)

        r2 = _put(std_name, f"{base}/m3u{query_param}", f"{base}/epg.xml{query_param}")
        r2.raise_for_status()
        sources_added.append(std_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/raw-output/push-to-dvr', methods=['POST'])
def push_raw_output_to_dvr():
    """Register the full raw output M3U source(s) in Channels DVR."""
    from ..generators.m3u import _build_channel_query, _parse_gracenote_id

    settings = AppSettings.get()

    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400

    base = public_base_url()
    raw_query = _build_channel_query({})
    channel_count, has_gracenote = _channel_query_summary(raw_query, _parse_gracenote_id)
    dvr_type = _dvr_stream_format(raw_query)
    if channel_count == 0:
        return jsonify({'error': 'Raw Output has no eligible channels to add to Channels DVR.'}), 400
    force = bool((request.get_json(silent=True) or {}).get('force'))
    if channel_count > _CHANNELS_DVR_RECOMMENDED_MAX and not force:
        return jsonify({
            'error': f'Raw Output has {channel_count} channels. Channels DVR usually works best at 750 or fewer.',
            'requires_confirm': True,
            'channel_count': channel_count,
            'recommended_max': _CHANNELS_DVR_RECOMMENDED_MAX,
        }), 409

    def _put(name, url, xmltv_url='', mixed=False):
        return _dvr_put_source(dvr_url, name, dvr_type, url, xmltv_url, mixed=mixed, timeout=8)

    std_name = 'FastChannels Raw Output'
    gn_name = 'FastChannels Raw Output Gracenote'
    sources_added = []

    try:
        if has_gracenote:
            r1 = _put(gn_name, f"{base}/m3u/gracenote")
            r1.raise_for_status()
            sources_added.append(gn_name)

        r2 = _put(std_name, f"{base}/m3u", f"{base}/epg.xml")
        r2.raise_for_status()
        sources_added.append(std_name)
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except _req.exceptions.HTTPError as exc:
        resp = exc.response
        return jsonify({'error': f'DVR {resp.status_code}: {resp.text[:300]}'}), 502

    return jsonify({'ok': True, 'sources_added': sources_added})


@dvr_bp.route('/dvr/test-connection', methods=['GET'])
def dvr_test_connection():
    """Ping the configured Channels DVR server and return version info."""
    settings = AppSettings.get()
    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured in Settings.'}), 400
    try:
        r = _req.get(f"{dvr_url}/status", timeout=5, verify=False)
        r.raise_for_status()
        data = r.json()
        return jsonify({
            'ok': True,
            'version': data.get('version', ''),
            'username': data.get('username', ''),
            'subscription': data.get('subscription', ''),
        })
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out.'}), 504
    except Exception as exc:
        return jsonify({'error': str(exc)}), 502


@dvr_bp.route('/settings/prismcast/test', methods=['POST'])
def test_prismcast():
    """First step of the PrismCast setup diagnostic: server reachable, watch-page
    URL is a secure context, and what to capture: two built-in test videos, or
    with {"sources": true} one channel from each DRM source. The page then calls
    test/capture once for each and test/summary for the verdict.
    Designed to catch the common setup mistakes (host networking, loopback secure
    context, blocked ports, wrong URLs)."""
    from urllib.parse import urlparse
    from .play import SETUP_TEST_STREAMS
    from ..config import VERSION
    from ..timezone_utils import current_zoneinfo
    from datetime import datetime
    import socket as _socket
    import os as _os
    import time as _time
    import resource as _resource
    import platform as _platform

    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not prismcast_url:
        return jsonify({'error': 'PrismCast Server URL is not set.'}), 400
    inner = (settings.effective_prismcast_inner_url() or public_base_url() or '').strip().rstrip('/')
    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    _runtime_os = _platform.system() or 'unknown'

    client_probe = request.get_json(silent=True) or {}
    browser_origin = str(client_probe.get('browser_origin') or '').strip()
    browser_secure_context = client_probe.get('browser_secure_context')
    diagnostics = {
        'fastchannels_version': VERSION,
        'tested_at': datetime.now(current_zoneinfo()).strftime('%Y-%m-%d %H:%M:%S %Z (UTC%z)'),
        'test': 'Test my sources' if client_probe.get('sources') else 'Test setup',
        'browser_context': {
            'origin': browser_origin,
            'is_secure_context': browser_secure_context,
        },
        'settings': {
            'public_base_url': public_base_url() or '',
            'prismcast_url': prismcast_url,
            'watch_page_url_base': inner,
            'channels_dvr_url': dvr_url,
            'bridge_enabled': bool(settings.bridge_enabled),
            'prismcast_enabled': bool(settings.prismcast_enabled),
            'prismcast_max_height': int(settings.prismcast_max_height or 0),
            'diagnostic_runtime_os': _runtime_os,
        },
        'topology': {},
        'health': None,
        'health_snapshots': [],
        'upgrade': None,
        'port_probes': [],
        'attempts': [],
        'candidates': [],
        'proxy_failures': [],
        'resources': {},
        'timing_note': 'Timing is measured from FastChannels around PrismCast /play and HLS polling; source resolution inside PrismCast is not exposed.',
    }

    def _resource_snapshot():
        snapshot = {'hostname': _socket.gethostname(), 'pid': _os.getpid(),
                    'load_average': None, 'memory_mb': {}, 'cgroup_memory_mb': {}}
        try:
            snapshot['load_average'] = [round(value, 2) for value in _os.getloadavg()]
        except (AttributeError, OSError):
            pass
        try:
            meminfo = {}
            with open('/proc/meminfo', encoding='utf-8') as _fh:
                for line in _fh:
                    key, _, value = line.partition(':')
                    if key in ('MemTotal', 'MemAvailable', 'MemFree'):
                        meminfo[key] = int(value.strip().split()[0]) / 1024
            snapshot['memory_mb'] = {key: round(value, 1) for key, value in meminfo.items()}
        except (OSError, ValueError):
            pass
        for current_path, max_path in (('/sys/fs/cgroup/memory.current', '/sys/fs/cgroup/memory.max'),
                                       ('/sys/fs/cgroup/memory/memory.usage_in_bytes', '/sys/fs/cgroup/memory/memory.limit_in_bytes')):
            try:
                current = int(open(current_path, encoding='utf-8').read().strip()) / (1024 * 1024)
                raw_max = open(max_path, encoding='utf-8').read().strip()
                limit = None if raw_max == 'max' else int(raw_max) / (1024 * 1024)
                snapshot['cgroup_memory_mb'] = {'current': round(current, 1), 'limit': round(limit, 1) if limit is not None else 'unlimited'}
                break
            except (OSError, ValueError):
                continue
        try:
            usage = _resource.getrusage(_resource.RUSAGE_SELF)
            snapshot['max_rss_mb'] = round(float(usage.ru_maxrss) / 1024, 1)
        except (AttributeError, OSError):
            pass
        return snapshot

    diagnostics['resources'] = _resource_snapshot()

    def _snapshot_health(phase, timeout=4):
        snap = _prismcast_health_snapshot(prismcast_url, phase, timeout)
        diagnostics['health_snapshots'].append(snap)
        return snap

    def _probe_port(label, port, timeout=1.5):
        parsed = urlparse(prismcast_url)
        hostname = parsed.hostname or ''
        probe = {'label': label, 'host': hostname, 'port': port, 'open': False, 'latency_ms': None, 'error': ''}
        if not hostname:
            probe['error'] = 'No PrismCast host configured'
            diagnostics['port_probes'].append(probe)
            return probe
        t0 = _time.time()
        try:
            with _socket.create_connection((hostname, int(port)), timeout=timeout):
                probe['open'] = True
        except Exception as e:
            probe['error'] = type(e).__name__
        probe['latency_ms'] = int((_time.time() - t0) * 1000)
        diagnostics['port_probes'].append(probe)
        return probe

    checks = []
    def add(name, status, detail, fix=None):
        checks.append({'name': name, 'status': status, 'detail': detail, 'fix': fix})

    # 1) PrismCast answers, is healthy, and is a version that works. health_ok
    #    means "worth capturing": a degraded PrismCast (near its stream limit,
    #    say) can still capture.
    health_ok = False
    health_snap = _snapshot_health('before_capture', timeout=8)
    status_code = health_snap.get('status_code')
    health_json = health_snap.get('body') or {}
    if status_code is None:
        add('PrismCast server reachable', 'fail',
            f'Nothing answered at {prismcast_url} ({health_snap.get("error")}).',
            fix='Check that PrismCast is installed and running, and that the PrismCast Server URL '
                'has the right address and port. With Docker host networking the host firewall '
                'also has to allow it (e.g. `sudo ufw allow 5589/tcp`).')
    elif not (health_json.get('version') and health_json.get('status')):
        add('PrismCast server reachable', 'fail',
            f'Something answered at {prismcast_url}, but it is not PrismCast (HTTP {status_code}).',
            fix='Check the port in the PrismCast Server URL. PrismCast uses 5589 unless you changed it.')
    else:
        diagnostics['health'] = health_json
        status = health_json.get('status')
        health_ok = status in ('healthy', 'degraded')
        streams = health_json.get('streams') if isinstance(health_json.get('streams'), dict) else {}
        health_bits = [f"version {health_json.get('version')}"]
        if health_json.get('captureMode'):
            health_bits.append(f"capture {health_json.get('captureMode')}")
        if health_json.get('chrome'):
            health_bits.append(str(health_json.get('chrome')))
        if streams:
            health_bits.append(f"streams {streams.get('active', '?')}/{streams.get('limit', '?')}")
        why = str(health_json.get('message') or '').strip()
        add('PrismCast server reachable',
            'ok' if status == 'healthy' else ('warn' if health_ok else 'fail'),
            f"{prismcast_url} responded ({', '.join(health_bits)})"
            + ('' if status == 'healthy' else f'. PrismCast reports it is {status}. {why}'),
            fix=None if health_ok else 'Restart PrismCast and check its log.')
        if health_json.get('captureMode') == 'ffmpeg' and health_json.get('ffmpegAvailable') is False:
            add('PrismCast FFmpeg', 'fail', 'PrismCast is set to capture with FFmpeg but cannot find it.',
                fix='Install FFmpeg on the PrismCast machine, or switch its capture mode.')

        version = str(health_json.get('version'))
        # Asking PrismCast what the latest release is; absent on old versions.
        try:
            upgrade = _req.get(f'{prismcast_url}/upgrade/info', timeout=4).json()
            diagnostics['upgrade'] = {k: upgrade.get(k) for k in ('latestVersion', 'method', 'updateAvailable')}
        except Exception:
            pass
        latest = (diagnostics['upgrade'] or {}).get('latestVersion')
        if _PRISMCAST_BOXED_PICTURE <= _prismcast_version(version) < _PRISMCAST_BOXED_PICTURE_FIXED:
            add('PrismCast version', 'warn',
                f'PrismCast {version} captures with the picture boxed in by black borders.',
                fix='Update PrismCast to 1.14.0 or newer.')
        else:
            add('PrismCast version', 'info',
                f'PrismCast {version}'
                + (f'; the latest release is {latest}.' if latest and latest != version else '.'))

    if not settings.prismcast_bridge_active():
        off = 'PrismCast' if settings.bridge_enabled else 'Bridge mode'
        add('PrismCast is switched off', 'warn',
            f'{off} is off, so FastChannels is not offering PrismCast playlists, whatever this test finds.',
            fix=f'Turn on {off} on the Bridge page when you are ready to use it.')

    parsed_pc = urlparse(prismcast_url)
    parsed_inner = urlparse(inner)
    _cgroup_text = ''
    try:
        with open('/proc/1/cgroup', encoding='utf-8') as _fh:
            _cgroup_text = _fh.read().lower()
    except Exception:
        pass
    _fastchannels_containerized = bool(
        _os.path.exists('/.dockerenv')
        or any(token in _cgroup_text for token in ('docker', 'containerd', 'kubepods'))
    )
    _pc_host = (parsed_pc.hostname or '').lower()
    _inner_host = (parsed_inner.hostname or '').lower()
    _pc_loopback = _pc_host in ('localhost', '127.0.0.1', '::1')
    _inner_loopback = _inner_host in ('localhost', '127.0.0.1', '::1')
    _public_url = (diagnostics['settings'].get('public_base_url') or '').strip()
    _public_parsed = urlparse(_public_url)
    _public_host = (_public_parsed.hostname or '').lower()
    _public_loopback = _public_host in ('localhost', '127.0.0.1', '::1')
    _docker_socket = _os.path.exists('/var/run/docker.sock')
    _network_mode = (_os.environ.get('PRISMCAST_NETWORK_MODE') or '').strip() or 'unknown'
    diagnostics['topology'] = {
        'fastchannels_runtime': 'docker/container' if _fastchannels_containerized else 'native/unknown',
        'fastchannels_os': _runtime_os,
        'fastchannels_hostname': _socket.gethostname(),
        'prismcast_runtime': (_os.environ.get('PRISMCAST_RUNTIME') or '').strip() or 'unknown',
        'prismcast_host': _pc_host,
        'prismcast_loopback': _pc_loopback,
        'prismcast_network_mode': _network_mode,
        'watch_page_host': _inner_host,
        'watch_page_loopback': _inner_loopback,
        'public_base_host': _public_host,
        'public_base_loopback': _public_loopback,
        'public_watch_host_match': bool(_public_host and _inner_host and _public_host == _inner_host),
        'docker_socket_available': _docker_socket,
        'network_mode_source': 'PRISMCAST_NETWORK_MODE environment variable' if _network_mode != 'unknown' else 'not available without Docker socket inspection',
        'network_mode_note': 'PrismCast network mode is reported from PRISMCAST_NETWORK_MODE when set; otherwise it cannot be inspected here. The captures are what settle it.',
    }
    if _inner_loopback:
        add('Runtime / network topology', 'info',
            f"FastChannels runtime: {diagnostics['topology']['fastchannels_runtime']}; PrismCast runtime: {diagnostics['topology']['prismcast_runtime']}; PrismCast network mode: {diagnostics['topology']['prismcast_network_mode']}; Watch-page host: {_inner_host or '(blank)'}.",
            fix='Loopback requires PrismCast Chrome to share the FastChannels host network namespace. For Docker PrismCast, use network_mode: host.')
    else:
        add('Runtime / network topology', 'info',
            f"FastChannels runtime: {diagnostics['topology']['fastchannels_runtime']}; PrismCast runtime: {diagnostics['topology']['prismcast_runtime']}; PrismCast network mode: {diagnostics['topology']['prismcast_network_mode']}; Watch-page host: {_inner_host or '(blank)'}.",
            fix='PrismCast network mode cannot be verified here because the Docker socket is not mounted; confirm the container can reach the Watch-page host.')
    if _public_loopback and _inner_loopback and not _pc_loopback:
        add('URL consistency', 'info',
            f'Public/watch URL uses {_public_host}, but PrismCast is addressed at {_pc_host}. This is fine if PrismCast runs on this machine, natively or with host networking.',
            fix='A PrismCast container without network_mode: host resolves loopback to itself. The captures below are the real check.')
    elif _public_host and _inner_host and _public_host != _inner_host:
        add('URL consistency', 'info',
            f'Public Base URL host {_public_host} and Watch-page host {_inner_host} differ; this can be intentional, but PrismCast must resolve the Watch-page host.')

    parsed_pc = urlparse(prismcast_url)
    _probe_port('PrismCast API', parsed_pc.port or 5589)
    _probe_port('HDHomeRun emulation (optional)', 5004)
    _probe_port('noVNC (optional)', 6080)

    # 2) Watch-page URL is a browser secure context (required for Widevine/EME)
    host = (urlparse(inner).hostname or '').lower()
    scheme = (urlparse(inner).scheme or '').lower()
    if scheme == 'https' or host == 'localhost' or host.startswith('127.'):
        add('Watch-page URL is a secure context', 'ok',
            f'{inner} — ' + ('trusted HTTPS' if scheme == 'https' else 'loopback')
            + ' — a valid secure-context address. This only checks the URL\'s shape; the '
              'captures below show whether PrismCast can actually reach it.')
        if host == 'localhost' or host.startswith('127.'):
            add('Loopback watch-page routing', 'info',
                'The Watch-page URL uses loopback. That is correct only when PrismCast Chrome shares the host network namespace.',
                fix='For Docker PrismCast, use `network_mode: host`. In bridge networking, 127.0.0.1 points inside the PrismCast container.')
    else:
        add('Watch-page URL is a secure context', 'warn',
            f'{inner} is a plain http:// LAN address — not a secure context, so Widevine/EME will not decrypt (black capture).',
            fix='If PrismCast runs on the same host as FastChannels, set the Watch-page URL to '
                'loopback (http://127.0.0.1:<port>) and run PrismCast with host networking. '
                'Otherwise serve FastChannels over trusted HTTPS.')

    # The server cannot read chrome://flags, but the browser can report the
    # effective result for the exact admin origin. This catches the insecure-origin
    # exception without pretending to inspect Chrome's private settings page.
    # Never a warning: it describes the admin's own browser, not PrismCast's.
    if browser_secure_context is True:
        add('This browser secure context', 'ok',
            f'{browser_origin or "Current browser origin"} reports window.isSecureContext=true.')
    elif browser_secure_context is False:
        add('This browser secure context', 'info',
            f'{browser_origin or "Current browser origin"} reports window.isSecureContext=false. This does not affect PrismCast.',
            'Only needed to play DRM channels in this browser: use HTTPS, or enable chrome://flags/#unsafely-treat-insecure-origin-as-secure for this exact origin and relaunch Chrome.')

    test_sources = bool(client_probe.get('sources'))
    test_channels = []
    if test_sources:
        # 3) Inventory every DRM source before capturing. A successful Amazon test
        # must not hide an untested Roku source.
        candidate_report = _prismcast_candidate_report()
        diagnostics['candidates'] = candidate_report
        test_channels = _prismcast_test_channels(limit=None)
        selected_by_source = {tc.source.name: tc for tc in test_channels if tc.source}
        selected_names = ', '.join(
            f"{source} ({selected_by_source[source].name})"
            for source in selected_by_source
        )
        if selected_names:
            add('DRM bridge candidates', 'ok', f'Selected one candidate per source: {selected_names}.')
        else:
            add('DRM bridge candidates', 'warn', 'No eligible DRM-bridge candidates were selected.')
        for item in candidate_report:
            if item.get('source_enabled') and not item.get('candidate_count'):
                add(f"{item['source']} candidate readiness", 'warn', item['reason'], item.get('fix'))
            if item.get('source_enabled') and item.get('missing_config'):
                add(f"{item['source']} authentication configuration", 'fail',
                    item['auth_detail'], item.get('auth_fix'))

    return jsonify({
        'checks': checks,
        'diagnostics': diagnostics,
        'health_ok': bool(health_ok),
        'test_channels': [
            {'id': tc.id, 'source': tc.source.name if tc.source else '', 'name': tc.name}
            for tc in test_channels
        ] if health_ok else [],
        'builtin_checks': [
            {'check': kind, 'name': stream['label']} for kind, stream in SETUP_TEST_STREAMS.items()
        ] if health_ok and not test_sources else [],
    })


@dvr_bp.route('/settings/prismcast/test/capture', methods=['POST'])
def test_prismcast_capture():
    """Capture one built-in test video ({"check": ...}) or one source's channel
    ({"channel_id": ...}). One request each, so no single request runs for minutes; gunicorn.conf.py keeps the worker from
    recycling under it."""
    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    if not prismcast_url:
        return jsonify({'error': 'PrismCast Server URL is not set.'}), 400
    inner = (settings.effective_prismcast_inner_url() or public_base_url() or '').strip().rstrip('/')
    body = request.get_json(silent=True) or {}
    if body.get('check'):
        return _prismcast_builtin_check(body['check'], prismcast_url, inner)
    channel_id = body.get('channel_id')
    tc = next((c for c in _prismcast_test_channels(limit=None) if c.id == channel_id), None)
    if tc is None:
        return jsonify({'error': 'That channel is no longer a test candidate. Re-run the test.'}), 404

    attempt_log, snapshots = [], []
    started = _time.time()
    # A test must not switch the user's channels off, whatever the play fails with.
    hold_auto_disable(tc.id, 180)
    try:
        ok, detail = _prismcast_capture(tc, f'/watch/{tc.id}', prismcast_url, inner, attempt_log, snapshots)
        refused = held_auto_disable_reason(tc.id)
        _prismcast_stop_capture(prismcast_url, attempt_log[0]['request_id'])
        snapshots.append(_prismcast_health_snapshot(prismcast_url, f'after_stop:{tc.id}'))
    finally:
        # PrismCast keeps the watch page open for a while after we stop polling.
        hold_auto_disable(tc.id, 120)
    why = {'NotAuthorized': "your sign-in isn't authorized for this channel",
           'Dead': 'the source says this stream is gone'}.get(refused)
    if why:
        ok = False
        detail = f'"{tc.name}": {why}. The test left the channel on.'
        attempt_log[0]['failure_class'] = 'source_refused'
    detail = _prismcast_redact(detail)
    # A failed /play returns before the capture reads the watch page's record,
    # which is when it is wanted most.
    from .play import get_recent_proxy_failures, get_watch_debug_snapshot
    watch_debug = get_watch_debug_snapshot(attempt_log[0]['request_id'])
    if watch_debug:
        attempt_log[0]['watch_debug'] = watch_debug
    if not ok:
        attempt_log[0]['prismcast_log'] = _prismcast_log_lines(prismcast_url, attempt_log[0]['request_id'])
    _prismcast_redact_attempt(attempt_log[0])

    return jsonify({
        'ok': ok,
        'detail': detail,
        'attempt': attempt_log[0],
        'health_snapshots': snapshots,
        'proxy_failures': get_recent_proxy_failures(since=started),
    })


@dvr_bp.route('/settings/prismcast/test/summary', methods=['POST'])
def test_prismcast_summary():
    """Turn the setup checks and the capture results into the overall verdict."""
    from urllib.parse import urlparse

    settings = AppSettings.get()
    prismcast_url = (settings.effective_prismcast_url() or '').strip().rstrip('/')
    inner = (settings.effective_prismcast_inner_url() or public_base_url() or '').strip().rstrip('/')
    dvr_url = (settings.effective_channels_dvr_url() or '').strip()
    host = (urlparse(inner).hostname or '').lower()

    body = request.get_json(silent=True) or {}
    checks = [c for c in body.get('checks') or [] if isinstance(c, dict) and c.get('status')]
    results = [r for r in body.get('results') or [] if isinstance(r, dict)]
    attempt_log = [r['attempt'] for r in results if isinstance(r.get('attempt'), dict)]
    proxy_failures = [f for f in body.get('proxy_failures') or [] if isinstance(f, dict)]
    health_ok = bool(body.get('health_ok'))

    def add(name, status, detail, fix=None):
        checks.append({'name': name, 'status': status, 'detail': detail, 'fix': fix})

    builtin = bool(body.get('builtin'))
    if not health_ok:
        add('End-to-end capture', 'skip', 'Skipped — see the PrismCast server check.')
    elif builtin:
        for r in results:
            status = r.get('status') if r.get('status') in ('ok', 'warn', 'fail') else 'fail'
            add(str(r.get('name') or 'Test video'), status, str(r.get('detail') or ''), r.get('fix'))
    elif not results:
        add('End-to-end capture', 'skip',
            'Skipped — no active, enabled DRM-bridge channel is available to test.',
            fix='Enable Bridge DRM channels, scrape or audit a DRM-capable source, then rerun this setup test.')
    else:
        attempts = [str(r.get('detail') or '') for r in results]
        captured = [str(r.get('detail') or '') for r in results if r.get('ok')]
        if any(a.get('auth_failure') for a in attempt_log):
            add('Amazon authentication', 'fail',
                'Amazon playback authentication failed; the configured cookie/session is likely expired or invalid.',
                'Complete Amazon login or replace the cookie header, then rerun the test.')
        if captured:
            failed = [detail for detail in attempts if detail not in captured]
            if failed:
                add('End-to-end capture', 'warn',
                    'Captured: ' + ' | '.join(captured) + ' Failed: ' + ' | '.join(failed))
            else:
                add('End-to-end capture', 'ok', ' | '.join(captured))
        else:
            is_loopback = (host == 'localhost' or host.startswith('127.'))
            fix = ('If channels reach a playable state nowhere, PrismCast\'s Chrome is usually '
                   'failing to reach the Watch-page URL at all, not decrypting it. ')
            if is_loopback:
                fix += ('The Watch-page URL is loopback — if PrismCast runs in Docker, confirm '
                        'it\'s using `network_mode: host`. Without it, `127.0.0.1` resolves '
                        'inside PrismCast\'s own container, not this host, so the connection is '
                        'refused. Being on the same physical host is not enough.')
            else:
                fix += ('Confirm the Watch-page URL is loopback (with PrismCast on host '
                        'networking) or trusted HTTPS, and that PrismCast (Chrome) can reach it.')
            fix += ' If only some channels fail, those channels couldn\'t resolve right now (not a PrismCast problem).'
            add('End-to-end capture', 'fail',
                'No test channel captured. Tried: ' + ' | '.join(attempts), fix=fix)

    failed_attempts = [a for a in attempt_log if a.get('failure_class') and a.get('failure_class') != 'capture_success']
    if failed_attempts and not builtin:
        classes = ', '.join(f"{a.get('source') or 'unknown'}={a.get('failure_class')}" for a in failed_attempts)
        add('Capture failure classification', 'info',
            'Best-effort classification from HTTP status, timing, health, and HLS results: ' + classes,
            'This classification is inferential; PrismCast does not expose its internal browser error in the diagnostic API.')
    license_failures = [
        f for f in proxy_failures
        if str(f.get('label') or '').endswith('-license') and int(f.get('upstream_status') or 0) >= 400
    ]
    if license_failures:
        details = ', '.join(
            f"{f.get('label')} HTTP {f.get('upstream_status')}"
            for f in license_failures[:5]
        )
        add('DRM license proxy failures', 'fail',
            f'One or more DRM license exchanges failed during capture: {details}.')

    # 4) Cross-host firewall note (FastChannels can't test the DVR→PrismCast path directly)
    dvr_host = (urlparse(dvr_url).hostname or '') if dvr_url else ''
    pc_host = (urlparse(prismcast_url).hostname or '')
    if dvr_host and pc_host in ('localhost', '127.0.0.1') and dvr_host not in ('localhost', '127.0.0.1'):
        add('Channels DVR playlist URL', 'warn',
            f'PrismCast Server URL is {prismcast_url}. If Channels DVR runs on another host, it cannot use that loopback address.',
            fix='Set PrismCast Server URL to a LAN or Tailscale address that Channels DVR can reach, while keeping Watch-page URL loopback if PrismCast shares the FastChannels host.')
    if dvr_host and pc_host and dvr_host != pc_host:
        _port = urlparse(prismcast_url).port or 5589
        add('Channels DVR → PrismCast reachability', 'info',
            f'Your DVR ({dvr_host}) and PrismCast ({pc_host}) are on different hosts. FastChannels '
            'reached PrismCast, but your DVR must reach it too — this test can\'t verify that hop.',
            fix=f'If streams time out, open PrismCast’s port on its host: `sudo ufw allow {_port}/tcp`.')

    overall = ('fail' if any(c['status'] == 'fail' for c in checks)
               else 'warn' if any(c['status'] == 'warn' for c in checks)
               else 'ok')
    overall_label = {
        'ok': 'PASS',
        'warn': 'PASS WITH WARNINGS',
        'fail': 'FAIL',
    }[overall]
    return jsonify({
        'checks': checks,
        'overall': overall,
        'overall_label': overall_label,
    })


def _prismcast_builtin_check(kind, prismcast_url, inner):
    """Capture one built-in test video and judge it by what the page reports."""
    from .play import SETUP_TEST_STREAMS, get_watch_debug_snapshot
    stream = SETUP_TEST_STREAMS.get(kind)
    if not stream:
        return jsonify({'error': 'Unknown test video.'}), 404

    label = stream['label']
    tc = SimpleNamespace(id=kind, source=None, source_channel_id='', name=label)
    attempt_log, snapshots = [], []
    captured, capture_detail = _prismcast_capture(
        tc, f'/watch/setup-test/{kind}', prismcast_url, inner, attempt_log, snapshots)
    attempt = attempt_log[0]
    capture_detail = capture_detail.removeprefix(f'"{label}": ').rstrip('.') + '.'

    # The capture can have segments before the page has decoded anything.
    deadline = _time.time() + (10 if captured else 3)
    while True:
        page = get_watch_debug_snapshot(attempt['request_id'])
        if page.get('error') or page.get('frames', 0) >= 24 or _time.time() >= deadline:
            break
        _time.sleep(1)
    _prismcast_stop_capture(prismcast_url, attempt['request_id'])
    snapshots.append(_prismcast_health_snapshot(prismcast_url, f'after_stop:{kind}'))
    attempt.pop('watch_debug', None)    # the same report, read mid-capture
    attempt['test_page'] = page
    attempt['source'] = kind
    played = page.get('frames', 0) >= 24 and not page.get('error')

    ok, status, fix = False, 'fail', None
    if captured and played:
        ok, status = True, 'ok'
        failure_class = 'capture_success'
        detail = f'{label} played and was captured.'
    elif not played and not _prismcast_test_stream_reachable(stream):
        status, failure_class = 'warn', 'test_stream_unreachable'
        detail = (f'{label}: the public test video could not be reached from FastChannels, '
                  'so this check says nothing about your setup.')
        fix = 'Check the internet connection and run the test again later.'
    elif not page:
        failure_class = 'test_page_not_loaded'
        detail = f'{label}: PrismCast never loaded the test page. {capture_detail}'
        fix = (f"PrismCast's Chrome has to reach {inner}. A 127.0.0.1 address only works when PrismCast "
               'shares the host network (Docker: network_mode: host).')
    elif kind == 'drm' and not (page.get('secure') and page.get('eme')):
        failure_class = 'not_secure_context'
        detail = f"{label}: {inner} is not a secure page in PrismCast's Chrome, so it can't play DRM."
        fix = 'Use a loopback Watch-page URL with PrismCast on host networking, or trusted HTTPS.'
    elif kind == 'drm' and page.get('widevine') is False:
        failure_class = 'no_widevine'
        detail = f"{label}: PrismCast's browser has no Widevine, so it can't play DRM."
        fix = "Point PrismCast at Google Chrome (not Chromium), up to date, then restart PrismCast."
    elif not played:
        failure_class = 'test_video_did_not_play'
        why = f" (player error {page['error']})" if page.get('error') else ''
        detail = f"{label}: the test page loaded but the video didn't play{why}."
        fix = ("Check that PrismCast's machine has internet access."
               if kind == 'clear' else
               "If Clear video passed, PrismCast's Chrome can't use Widevine. Check that it is Google Chrome "
               'and up to date, then restart PrismCast.')
    else:
        failure_class = 'capture_failed_after_playback'
        detail = f'{label} played in PrismCast, but no video came out of the capture. {capture_detail}'
        fix = 'Check the PrismCast log from this time.'
    attempt['failure_class'] = failure_class
    if not ok:
        attempt['prismcast_log'] = _prismcast_log_lines(prismcast_url, attempt['request_id'])
    if page.get('error_data'):
        page['error_data'] = _prismcast_redact(page['error_data'])
    _prismcast_redact_attempt(attempt)
    return jsonify({
        'ok': ok, 'status': status, 'name': label, 'detail': detail, 'fix': fix,
        'attempt': attempt, 'health_snapshots': snapshots, 'proxy_failures': [],
    })


def _prismcast_test_stream_reachable(stream) -> bool:
    try:
        _req.get(stream['manifest'], timeout=5).raise_for_status()
        if stream['license']:
            # The two-byte service-certificate request needs no device key.
            _req.post(stream['license'], data=b'\x08\x04', timeout=5).raise_for_status()
        return True
    except _req.exceptions.RequestException:
        return False


# Diagnostics get pasted into public issues. Player errors can quote stream and
# license URLs, whose paths and queries carry tokens: keep the host and file name.
_PRISMCAST_URL_RE = re.compile(r'(https?://[^/\s\'"<>?#]+)([^\s\'"<>]*)')
_PRISMCAST_TOKEN_RE = re.compile(r'[A-Za-z0-9_+/=.~%-]{40,}')


def _prismcast_redact(value):
    if isinstance(value, dict):
        return {k: _prismcast_redact(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_prismcast_redact(v) for v in value]
    if not isinstance(value, str):
        return value

    def short_url(match):
        path = re.split(r'[?#]', match.group(2))[0]
        name = path.rsplit('/', 1)[-1]
        if not path.strip('/'):
            return match.group(1) + path
        return f"{match.group(1)}/…/{name if len(name) < 40 else '…'}"

    parts, end = [], 0
    for match in _PRISMCAST_URL_RE.finditer(value):
        parts += [_PRISMCAST_TOKEN_RE.sub('…', value[end:match.start()]), short_url(match)]
        end = match.end()
    return ''.join(parts) + _PRISMCAST_TOKEN_RE.sub('…', value[end:])


def _prismcast_redact_attempt(attempt):
    """Scrub the parts of a capture attempt that quote what a player or PrismCast said."""
    if attempt.get('play_body'):
        attempt['play_body'] = _prismcast_redact(attempt['play_body'])
    watch_debug = attempt.get('watch_debug') or {}
    for key in ('last_extra', 'player_error_extra', 'event_log'):
        if key in watch_debug:
            watch_debug[key] = _prismcast_redact(watch_debug[key])


# PrismCast releases that capture boxed in (issue #67), and the first fixed one.
_PRISMCAST_BOXED_PICTURE = (1, 12, 1)
_PRISMCAST_BOXED_PICTURE_FIXED = (1, 14, 0)


def _prismcast_version(version: str) -> tuple[int, ...]:
    match = re.match(r'v?(\d+)\.(\d+)\.(\d+)', version or '')
    return tuple(int(part) for part in match.groups()) if match else ()


def _prismcast_log_lines(prismcast_url, request_id) -> list[str]:
    """PrismCast's own log lines for one capture. /play only says that a tune
    failed; the log says why."""
    # PrismCast writes its log file a moment late, so look again briefly.
    for attempt in range(4):
        if attempt:
            _time.sleep(1)
        try:
            entries = _req.get(f'{prismcast_url}/logs', params={'lines': 300}, timeout=4).json()['entries']
            # Each tune logs under its own [tag]; find ours by the watch URL.
            tags = (re.match(r'\[[^\]]+\]', e.get('message', '')) for e in entries
                    if request_id in e.get('message', ''))
            tag = next((m.group(0) for m in tags if m), None)
            if tag:
                lines = [f"{e.get('timestamp')} {e.get('level')} {e['message']}"
                         for e in entries if e.get('message', '').startswith(tag)]
                return [_prismcast_clip(_prismcast_redact(line), 400) for line in lines[-8:]]
        except Exception:
            break
    return []


def _prismcast_stop_capture(prismcast_url, request_id):
    """End the test's own stream now, rather than leaving its page playing and
    holding a capture slot until PrismCast times it out."""
    try:
        for stream in _req.get(f'{prismcast_url}/streams', timeout=4).json()['streams']:
            if request_id in str(stream.get('url') or ''):
                _req.delete(f"{prismcast_url}/streams/{int(stream['id'])}", timeout=4)
    except Exception:
        pass


def _prismcast_clip(value, limit=600):
    text = str(value or '').strip().replace('\n', ' ')
    return text if len(text) <= limit else text[:limit - 3] + '...'


def _prismcast_health_snapshot(prismcast_url, phase, timeout=4):
    t0 = _time.time()
    snap = {'phase': phase, 'ok': False, 'status_code': None, 'latency_ms': None, 'body': None, 'error': ''}
    try:
        r = _req.get(f'{prismcast_url}/health', timeout=timeout)
        snap['status_code'] = r.status_code
        snap['latency_ms'] = int((_time.time() - t0) * 1000)
        try:
            body = r.json()
        except ValueError:
            body = None
        if isinstance(body, dict):
            snap['body'] = body
            snap['ok'] = r.status_code == 200
        else:
            snap['error'] = _prismcast_clip(r.text, 220)
    except Exception as e:
        snap['latency_ms'] = int((_time.time() - t0) * 1000)
        snap['error'] = type(e).__name__
    return snap


def _prismcast_capture(tc, watch_path, prismcast_url, inner, attempt_log, snapshots):
    """Returns (ok, detail). Drives PrismCast and waits for segments to flow."""
    from urllib.parse import quote as _quote

    def _snapshot_health(phase):
        snap = _prismcast_health_snapshot(prismcast_url, phase)
        snapshots.append(snap)
        return snap

    capture_request_id = secrets.token_hex(8)
    watch = f'{inner}{watch_path}?debug=1&capture_probe=1&fc_request_id={capture_request_id}'
    play = f'{prismcast_url}/play?url={_quote(watch, safe="")}&profile=keyboardFullscreen'
    attempt = {
        'request_id': capture_request_id,
        'channel_id': tc.id,
        'source': tc.source.name if tc.source else '',
        'source_channel_id': tc.source_channel_id,
        'channel_name': tc.name,
        'watch_url': watch,
        'prismcast_play_url': play,
        'play_status': None,
        'play_body': '',
        'redirect_url': '',
        'hls_statuses': [],
        'segments': 0,
        'elapsed_seconds': None,
        'prismcast_play_elapsed_seconds': None,
        'hls_probe_elapsed_seconds': None,
        'failure_class': '',
    }
    attempt_log.append(attempt)
    t0 = _time.time()
    play_t0 = _time.time()
    try:
        attempt['health_before_play'] = _snapshot_health(f'before_play:{tc.id}')
        play_t0 = _time.time()
        r = _req.get(play, timeout=25, allow_redirects=False)
        attempt['prismcast_play_elapsed_seconds'] = round(_time.time() - play_t0, 3)
    except _req.exceptions.Timeout:
        attempt['prismcast_play_elapsed_seconds'] = round(_time.time() - play_t0, 3)
        attempt['elapsed_seconds'] = round(_time.time() - t0, 1)
        attempt['failure_class'] = 'watch_page_unreachable_or_capture_start_timeout'
        return False, f'"{tc.name}": PrismCast /play timed out (couldn\'t reach the watch page or reach a playable state).'
    except Exception as e:
        attempt['prismcast_play_elapsed_seconds'] = round(_time.time() - play_t0, 3)
        attempt['elapsed_seconds'] = round(_time.time() - t0, 1)
        attempt['play_body'] = type(e).__name__
        attempt['failure_class'] = 'prismcast_request_error'
        return False, f'"{tc.name}": {type(e).__name__}.'
    attempt['play_status'] = r.status_code
    attempt['health_after_play'] = _snapshot_health(f'after_play:{tc.id}')
    if r.status_code not in (301, 302) or not r.headers.get('Location'):
        body = _prismcast_clip(r.text, 220)
        attempt['play_body'] = _prismcast_clip(r.text)
        attempt['elapsed_seconds'] = round(_time.time() - t0, 1)
        if tc.source and tc.source.name == 'amazon_prime_free' and r.status_code in (401, 403, 500):
            attempt['auth_failure'] = True
            attempt['failure_class'] = 'license_or_auth_failure'
            return False, (f'"{tc.name}": Amazon playback authentication failed '
                           f'(HTTP {r.status_code}); the cookie/session may be missing or expired.')
        attempt['failure_class'] = 'capture_start_failed'
        detail = f'"{tc.name}": PrismCast /play returned HTTP {r.status_code}'
        if body:
            detail += f': {body}'
        return False, detail.rstrip('.') + '.'
    hls = r.headers['Location']
    if not hls.startswith('http'):
        hls = prismcast_url + hls
    attempt['redirect_url'] = hls
    segs = 0
    hls_t0 = _time.time()
    deadline = _time.time() + 20
    while _time.time() < deadline:
        _time.sleep(3)
        try:
            hls_r = _req.get(hls, timeout=8)
            attempt['hls_statuses'].append(hls_r.status_code)
            if hls_r.status_code == 200:
                # Segment entries are the lines that aren't tags or blank.
                segs = sum(1 for line in hls_r.text.splitlines()
                           if line.strip() and not line.startswith('#'))
        except Exception:
            attempt['hls_statuses'].append('error')
        if segs >= 2:
            break
    attempt['segments'] = segs
    attempt['hls_probe_elapsed_seconds'] = round(_time.time() - hls_t0, 3)
    attempt['elapsed_seconds'] = round(_time.time() - t0, 1)
    attempt['health_after_hls'] = _snapshot_health(f'after_hls:{tc.id}')
    try:
        from .play import get_watch_debug_snapshot
        watch_debug = get_watch_debug_snapshot(capture_request_id)
    except Exception:
        watch_debug = {}
    if watch_debug:
        attempt['watch_debug'] = watch_debug
    browser_played = bool(watch_debug.get('browser_playback')) or (
        int(watch_debug.get('max_ready_state') or 0) >= 4
        and int(watch_debug.get('max_decoded') or 0) > 0
    )
    if segs >= 2:
        attempt['failure_class'] = 'capture_success'
        return True, f'Captured "{tc.name}" in {_time.time()-t0:.0f}s — {segs}+ segments flowing. The full chain works.'
    if browser_played:
        attempt['failure_class'] = 'hls_probe_failed_after_browser_playback'
        decoded = int(watch_debug.get('max_decoded') or 0)
        return False, (f'"{tc.name}": browser playback succeeded in PrismCast '
                       f'(decoded {decoded} frame(s)), but the diagnostic HLS probe did not see segments.')
    if 404 in attempt['hls_statuses']:
        attempt['failure_class'] = 'manifest_or_segment_failure'
        return False, f'"{tc.name}": session started but the HLS playlist returned 404 while polling.'
    attempt['failure_class'] = 'manifest_or_segment_failure'
    return False, f'"{tc.name}": session started but produced no video.'


def _prismcast_test_channels(limit: int | None = None) -> list[Channel]:
    """Return deterministic DRM-bridge channels for the PrismCast setup test.

    The setup test is meant to validate the DRM bridge, so candidates must be
    real bridge-required channels from sources with license handling. Generic
    FAST channels are intentionally excluded; a random clear channel can fail
    for source-specific reasons that have nothing to do with PrismCast.
    """
    capable = sorted(set(_drm_bridge_capable_sources()))
    if not capable or (limit is not None and limit <= 0):
        return []

    rows = (Channel.query.join(Source)
            .filter(Source.name.in_(capable),
                    Source.is_enabled == True,
                    Source.epg_only == False,
                    Channel.requires_drm_bridge == True,
                    Channel.is_active == True,
                    Channel.is_enabled == True,
                    Channel.stream_url != None,
                    Channel.source_channel_id != None,
                    Channel.source_channel_id != '')
            .order_by(Source.name.asc(),
                      Channel.number.asc().nullslast(),
                      Channel.name.asc(),
                      Channel.id.asc())
            .all())

    selected = []
    seen_sources = set()
    for ch in rows:
        source_name = ch.source.name if ch.source else None
        if not source_name or source_name in seen_sources:
            continue
        selected.append(ch)
        seen_sources.add(source_name)
        if limit is not None and len(selected) >= limit:
            break
    return selected



def _prismcast_candidate_report() -> list[dict]:
    """Report source prerequisites and bridge-flagged candidate counts."""
    report = []
    for source_name in sorted(set(_drm_bridge_capable_sources())):
        scraper_cls = registry.get(source_name)
        source = Source.query.filter_by(name=source_name).first()
        config = (source.config or {}) if source else {}
        required = [' or '.join(k) if isinstance(k, tuple) else k
                    for k in getattr(scraper_cls, 'audit_requires_config', []) or []]
        missing = missing_audit_config(scraper_cls, config)
        total_active_enabled = 0
        candidate_count = 0
        if source:
            base = Channel.query.filter_by(source_id=source.id, is_active=True, is_enabled=True)
            total_active_enabled = base.count()
            candidate_count = base.filter_by(requires_drm_bridge=True).count()
        source_enabled = bool(source and source.is_enabled and not source.epg_only)
        if not source:
            reason = 'Not tested: source is not present; scrape or enable it before testing.'
            fix = 'Enable and scrape this DRM-capable source.'
        elif not source_enabled:
            reason = 'Not tested: source is disabled or EPG-only.'
            fix = 'Enable the source before running the PrismCast test.'
        elif not candidate_count:
            reason = f'Not tested: no active/enabled channels are marked for bridging ({total_active_enabled} active/enabled channels found).'
            fix = 'Run Stream Audit and enable Bridge DRM channels, then rerun this test.'
        else:
            reason = f'{candidate_count} active/enabled bridge candidate(s) available.'
            fix = None
        if missing:
            if source_name == 'amazon_prime_free' and 'cookie_header' in missing:
                auth_detail = 'Amazon cookie/session header is missing; playback cannot authenticate.'
                auth_fix = 'Complete Amazon login or paste a current cookie header, then rerun the test.'
            else:
                auth_detail = 'Required source configuration is missing: ' + ', '.join(missing) + '.'
                auth_fix = 'Complete the source configuration, then rerun the test.'
        elif required:
            auth_detail = 'Required authentication configuration is present; playback will verify whether it is still valid.'
            auth_fix = None
        else:
            auth_detail = 'No source credentials are required.'
            auth_fix = None
        report.append({
            'source': source_name,
            'source_enabled': source_enabled,
            'total_active_enabled': total_active_enabled,
            'candidate_count': candidate_count,
            'selected_channel_id': None,
            'selected_channel_name': None,
            'required_config': required,
            'missing_config': missing,
            'auth_detail': auth_detail,
            'auth_fix': auth_fix,
            'reason': reason,
            'fix': fix,
        })
    selected = {ch.source.name: ch for ch in _prismcast_test_channels(limit=None) if ch.source}
    for item in report:
        channel = selected.get(item['source'])
        if channel:
            item['selected_channel_id'] = channel.id
            item['selected_channel_name'] = channel.name
    return report


def _drm_bridge_capable_sources() -> list[str]:
    """Source names whose scraper has DRM license handling (can be PrismCast-bridged)."""
    from ..scrapers.registry import drm_capable_source_names
    return drm_capable_source_names()


def _reconcile_drm_bridge_mode() -> None:
    """Apply a global Bridge policy or method-toggle change to existing channels so it
    takes effect at once, without waiting for the next stream audit.

    Per bridge-capable source, recomputes eligibility via drm_bridge.drm_bridge_mode_for
    (true if EITHER bridge can serve it) and reconciles accordingly:
      now eligible     : disabled-DRM channels are recovered — kept active and marked
                         requires_drm_bridge; intrinsically bridge-only rows are flagged too.
      no longer eligible: bridged channels drop back to the legacy disabled state.

    Important: reconciliation is per-source, not global — a source still eligible via
    one bridge (e.g. FastChannels Player) must not be disabled just because the other
    bridge (PrismCast) was toggled off.
    """
    from ..drm_bridge import drm_bridge_mode_for
    capable = _drm_bridge_capable_sources()
    recovered = 0
    intrinsic_flagged = 0
    disabled = 0
    per_source: dict[str, list[str]] = {}
    for source_name in capable:
        if drm_bridge_mode_for(source_name):
            rows = (Channel.query.join(Source)
                    .filter(Source.name == source_name,
                            Channel.disable_reason.like('DRM%'),
                            Channel.is_active == False)
                    .all())
            for ch in rows:
                ch.requires_drm_bridge = True
                ch.is_active = True
                ch.auto_enable()
                ch.disable_reason = None
            recovered += len(rows)
            if rows:
                per_source.setdefault(source_name, []).append(f'recovered {len(rows)}')

            # Also flag intrinsically bridge-only rows without waiting for audit.
            # Most DRM-capable sources only need DASH rows; all-DRM HLS sources such
            # as DirecTV Stream opt in with all_channels_require_drm_bridge.
            _cls = registry.get(source_name)
            if _cls:
                q = (Channel.query.join(Source)
                     .filter(Source.name == source_name,
                             Channel.is_active == True,
                             Channel.requires_drm_bridge == False))
                if not getattr(_cls, 'all_channels_require_drm_bridge', False):
                    q = q.filter(Channel.stream_type == 'dash')
                intrinsic = q.all()
                for ch in intrinsic:
                    ch.requires_drm_bridge = True
                intrinsic_flagged += len(intrinsic)
                if intrinsic:
                    per_source.setdefault(source_name, []).append(f'flagged {len(intrinsic)}')
        else:
            rows = (Channel.query.join(Source)
                    .filter(Source.name == source_name,
                            Channel.requires_drm_bridge == True)
                    .all())
            for ch in rows:
                ch.requires_drm_bridge = False
                ch.is_active = False
                ch.is_enabled = False
                ch.disable_reason = ch.disable_reason or 'DRM'
            disabled += len(rows)
            if rows:
                per_source.setdefault(source_name, []).append(f'disabled {len(rows)}')
    breakdown = '; '.join(f'{name}: {", ".join(parts)}' for name, parts in sorted(per_source.items()))
    logger.info('[drm-bridge] mode reconciled — recovered %d disabled-DRM + flagged %d intrinsic, '
                'disabled %d no-longer-bridged channel(s)%s', recovered, intrinsic_flagged, disabled,
                f' ({breakdown})' if breakdown else '')
    db.session.flush()
