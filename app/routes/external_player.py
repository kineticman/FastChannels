"""Resolve-only API for external tuners that launch FastChannels Player themselves.

APITuner (github.com/matthewfkoch/APITuner, issue #94) drives Android TV devices
through its own HTTP Agent and relays its own HDMI encoder. It needs three things
from us: which channels need the Player, the Player intent extras for one of them,
and their guide. This API never connects to a device, allocates capture hardware
or registers tune tracking; the external tuner owns playback and its lifecycle.
That means our adb-only extras don't apply to these tunes: idle-stop, the Sling
block-boundary adb retune (the Player's own boundary swap still runs), logcat
diagnostics and the Bridge page's device list.

Off unless Bridge → External tuners is on (FastChannels generates the token) or
FC_EXTERNAL_PLAYER_TOKEN is set; requests then need `Authorization: Bearer <token>`.
See fc_player_bridge.external_player_token and docs/external-tuner-api.md. The paths and response shapes are APITuner's v1
contract (its v0.1.35-fastchannels.1 client), so keep them compatible: add fields,
don't rename or remove them.
"""
from __future__ import annotations

import hmac
import logging
from urllib.parse import quote

from flask import Blueprint, Response, jsonify, request, stream_with_context

from .. import fc_player_bridge
from ..drm_bridge import DRM_BRIDGE_TRUSTED_SOURCES
from ..models import AppSettings, Channel, Feed, Source
from ..scrapers import registry
from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

external_player_bp = Blueprint('external_player', __name__)

API_VERSION = 1
_PLAYER_COMPONENT = f'{fc_player_bridge.PLAYER_PACKAGE}/.PlaybackActivity'
_MAX_ID_LEN = 512


@external_player_bp.before_request
def _authorize():
    expected = fc_player_bridge.external_player_token()
    if not expected:
        return jsonify(error='External player API is disabled'), 503
    supplied = request.headers.get('Authorization', '')
    if not hmac.compare_digest(supplied.encode(), f'Bearer {expected}'.encode()):
        return jsonify(error='External player token required'), 401
    return None


@external_player_bp.after_request
def _no_store(response):
    response.headers['Cache-Control'] = 'no-store'
    return response


def _is_retired(channel) -> bool:
    from .play import _channel_is_retired
    return _channel_is_retired(channel)


def _catalog_query():
    """Apply the same feed membership to discovery, XMLTV and direct prepare calls."""
    from ..generators.m3u import _build_channel_query, _drm_bridge_query_filters, feed_to_query_filters

    slug = AppSettings.get().external_player_feed_slug
    filters = {}
    if slug:
        feed = Feed.query.filter_by(slug=slug, is_enabled=True).first()
        if feed is None:
            # Never broaden a disabled or missing feed to the entire catalog.
            return Channel.query.join(Source).filter(False)
        filters = _drm_bridge_query_filters(feed_to_query_filters(feed.filters or {}))

    query = _build_channel_query(filters, activity='drm_bridge').filter(
        Source.name.in_(DRM_BRIDGE_TRUSTED_SOURCES))
    if limit := filters.get('max_channels'):
        # Limit before looking up one channel, otherwise prepare could bypass the cap.
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        ids = (query.with_entities(Channel.id)
               .filter(Channel.retire_at.is_(None) | (Channel.retire_at > now))
               .order_by(Channel.id).limit(limit))
        query = query.filter(Channel.id.in_(ids))
    return query


def _catalog_channels() -> list:
    return [ch for ch in _catalog_query().all() if not _is_retired(ch)]


@external_player_bp.get('/capabilities')
def capabilities():
    return jsonify(version=API_VERSION, capabilities=['catalog', 'prepare', 'xmltv', 'playback'],
                   controls_devices=False, package=fc_player_bridge.PLAYER_PACKAGE)


@external_player_bp.get('/channels')
def channels():
    from ..generators.m3u import _parse_gracenote_id, _tvg_id
    rows = [{
        'source': ch.source.name,
        'channel_id': ch.source_channel_id,
        'name': ch.name,
        'tvg_id': _tvg_id(ch),
        'gracenote_id': _parse_gracenote_id(ch),
        'logo_url': ch.logo_url,
        'group': ch.category,
        'number': ch.number,
        'drm': getattr(registry.get(ch.source.name), 'playback_drm', ()),
    } for ch in _catalog_channels()]
    return jsonify(version=API_VERSION, channels=rows)


def _catalog_channel(source_name: str, channel_id: str):
    """One catalog channel, or None. Same rules as _catalog_channels, for one row."""
    return _catalog_query().filter(Source.name == source_name,
                                   Channel.source_channel_id == channel_id).first()


@external_player_bp.post('/prepare')
def prepare():
    body = request.get_json(silent=True)
    if not isinstance(body, dict) or set(body) != {'source', 'channel_id'}:
        return jsonify(error='Expected source and channel_id only'), 400
    source_name, channel_id = body['source'], body['channel_id']
    if any(not isinstance(v, str) or not v.strip() or len(v) > _MAX_ID_LEN
           for v in (source_name, channel_id)):
        return jsonify(error='Invalid channel identity'), 400

    channel = _catalog_channel(source_name, channel_id)
    if channel is None:
        return jsonify(error='Channel is unavailable or not player-compatible'), 404
    if _is_retired(channel):
        return jsonify(error='Channel has retired'), 410
    try:
        extras = fc_player_bridge.prepare_player_extras(channel, request.host_url)
    except Exception as e:
        # Resolver errors can carry tokens or provider URLs: log the type only.
        logger.warning('[external-player] prepare failed for %s:%s (%s)',
                       source_name, channel_id, type(e).__name__)
        return jsonify(error='Could not prepare channel playback'), 502
    logger.info('[external-player] prepared %s:%s for %s drm=%s',
                source_name, channel_id, request.remote_addr, extras['drm'])
    return jsonify(version=API_VERSION, package=fc_player_bridge.PLAYER_PACKAGE,
                   component=_PLAYER_COMPONENT, intent_extras=extras)


@external_player_bp.post('/playback')
def playback():
    """Resolve before advertising a stream. Only return local player URLs."""
    from .play import resolve_playback

    body = request.get_json(silent=True)
    if (not isinstance(body, dict) or set(body) != {'source', 'channel_id', 'drm'}
            or any(not isinstance(v, str) or not v.strip() or len(v) > _MAX_ID_LEN
                   for v in body.values()) or body['drm'] not in ('widevine', 'fairplay')):
        return jsonify(error='Expected source, channel_id and a supported drm', code='bad_request'), 400

    source, channel_id, drm = body['source'], body['channel_id'], body['drm']
    channel = _catalog_channel(source, channel_id)
    if channel is None:
        return jsonify(error='Channel is unavailable', code='not_available'), 404
    if _is_retired(channel):
        return jsonify(error='Channel has retired', code='retired'), 410
    cls = registry.get(source)
    if not cls or drm not in cls.playback_drm:
        return jsonify(error='DRM unavailable for this channel', code='drm_not_available'), 409
    try:
        _, session = resolve_playback(channel, drm)
        if not session:
            return jsonify(error='No stream for this DRM', code='drm_not_available'), 409
    except TVENotAuthorizedError:
        return jsonify(error='Channel is outside your plan', code='not_in_plan'), 502
    except TVEAuthError:
        return jsonify(error='Sign in again in FastChannels', code='sign_in_needed'), 502
    except Exception as exc:
        logger.warning('[external-player] playback failed for %s (%s)', source, type(exc).__name__)
        return jsonify(error='Could not resolve playback', code='provider_error'), 502

    base = f"{request.host_url}play/{source}"
    cid = quote(channel_id, safe='')
    if drm == 'fairplay':
        stream = f'{base}/{cid}/fairplay.m3u8'
        details = dict(type=drm, license_url=f'{base}/fairplay/license?channel_id={cid}',
                       certificate_url=f'{base}/fairplay/certificate?channel_id={cid}',
                       content_id=cls.fairplay_content_id)
    else:
        stream = f'{base}/{cid}.m3u8'
        details = dict(type=drm, license_url=f'{base}/license?channel_id={cid}')
    return jsonify(version=API_VERSION, stream_url=stream, stream_type='hls', drm=details)


@external_player_bp.get('/xmltv')
def xmltv():
    from ..generators.xmltv import generate_xmltv_stream
    ids = [ch.id for ch in _catalog_channels()]
    if not ids:
        return Response('<?xml version="1.0" encoding="UTF-8"?>\n<tv/>\n', mimetype='application/xml')
    return Response(
        stream_with_context(generate_xmltv_stream({'channel_ids': ids}, base_url=request.host_url)),
        mimetype='application/xml',
    )
