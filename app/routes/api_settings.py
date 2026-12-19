import logging
import os as _os
import json
import time
import requests as _req

logger = logging.getLogger(__name__)
from datetime import datetime, timezone
from urllib.parse import urlsplit, urlunsplit, urljoin
import re

from sqlalchemy import func
from flask import Blueprint, jsonify, request, current_app, Response
from ..extensions import db
from ..models import AppSettings, Source, Channel
from .. import fc_player_bridge
from ..timezone_utils import normalize_timezone_name, write_timezone_cache

from .api_shared import _invalidate_and_refresh_xml
from .api_dvr import _reconcile_drm_bridge_mode
from ..url import public_base_url

settings_bp = Blueprint('api_settings', __name__)


def _origin_host_port(url: str) -> tuple[str, int | None]:
    parsed = urlsplit(url)
    host = (parsed.hostname or '').rstrip('.').lower()
    scheme = (parsed.scheme or '').lower()
    port = parsed.port or (443 if scheme == 'https' else 80 if scheme == 'http' else None)
    return host, port


def _is_self_playlist_url(url: str, own_urls: list[str], server_port: int | None = None) -> bool:
    """Whether url points at FastChannels' own combined bridge playlist.

    Exact canonical origins always match. Loopback addresses match only on the
    port the server process is listening on, not a public proxy port.
    """
    endpoints = ('/channels.m3u8', '/m3u/bridge')
    base_paths = set()
    for own in own_urls:
        if not own:
            continue
        try:
            base_path = urlsplit(own).path.rstrip('/')
        except ValueError:
            base_path = ''
        if base_path and base_path != '/':
            base_paths.add(base_path)
    allowed_paths = set(endpoints)
    for base_path in base_paths:
        allowed_paths.update(base_path + endpoint for endpoint in endpoints)
    try:
        parsed = urlsplit(url)
        if parsed.path.rstrip('/') not in allowed_paths:
            return False
        target = _origin_host_port(url)
    except ValueError:
        return False
    for own in own_urls:
        if not own:
            continue
        try:
            origin = _origin_host_port(own)
        except ValueError:
            continue
        if origin == target:
            return True
    loopbacks = {'127.0.0.1', 'localhost', '::1', '0.0.0.0'}
    return target[0] in loopbacks and server_port is not None and target[1] == server_port


def _normalize_server_url(value: str | None, default_port: int | None = None) -> str | None:
    raw = (value or '').strip()
    if not raw:
        return None

    if '://' not in raw:
        raw = f'http://{raw}'

    try:
        parsed = urlsplit(raw)
    except ValueError:
        return None
    scheme = parsed.scheme or 'http'
    netloc = parsed.netloc or parsed.path
    path = parsed.path if parsed.netloc else ''
    host = netloc.strip()

    if not host:
        return None

    if path not in ('', '/'):
        host = f'{host}{path}'

    if default_port is not None and ':' not in host.rsplit(']', 1)[-1]:
        host = f'{host}:{default_port}'

    return f'{scheme}://{host}'.rstrip('/')


def _normalize_stream_url(value: str | None) -> str | None:
    """Normalize an HTTP stream URL while retaining its required query string.

    The ordinary server-address normalizer intentionally discards a path/query.
    A Channels DVR ``stream.mpg`` link can carry ``format=ts`` and, on some
    installations, a session token, so those are part of this setting's identity.
    """
    raw = (value or '').strip()
    if not raw:
        return None
    if '://' not in raw:
        raw = f'http://{raw}'
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return None
    if parsed.scheme not in {'http', 'https'} or not parsed.netloc:
        return None
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path or '/', parsed.query, ''))


def _bridge_host_from_input(value: str | None) -> str | None:
    """Extract a bare host from a device-bridge IP field — strips any scheme/port
    the user typed. The admin form takes one "IP[:port]" field and derives the
    adb address (:5555, not currently overridable) from it."""
    raw = (value or '').strip()
    if not raw:
        return None
    if '://' not in raw:
        raw = f'http://{raw}'
    return urlsplit(raw).hostname or None


def _looks_like_mpeg_ts(payload: bytes) -> bool:
    """Recognize a short raw MPEG-TS sample without retaining stream contents."""
    if len(payload) < 3 * 188:
        return False
    upper_bound = len(payload) - (2 * 188)
    return any(payload[offset] == 0x47 and payload[offset + 188] == 0x47
               and payload[offset + 376] == 0x47
               for offset in range(upper_bound))


def _mpeg_ts_stream_summary(payload: bytes) -> str:
    """Best-effort codec summary from PAT/PMT packets in a short TS sample."""
    packet_start = next((offset for offset in range(min(188, len(payload)))
                         if offset + 376 < len(payload)
                         and payload[offset] == payload[offset + 188] == payload[offset + 376] == 0x47), None)
    if packet_start is None:
        return 'MPEG-TS packets detected; program map was not available in this sample.'
    pmt_pids: set[int] = set()
    stream_types: set[int] = set()
    for offset in range(packet_start, len(payload) - 187, 188):
        packet = payload[offset:offset + 188]
        if packet[0] != 0x47:
            continue
        pid = ((packet[1] & 0x1f) << 8) | packet[2]
        has_payload = ((packet[3] >> 4) & 0x03) in {1, 3}
        if not has_payload or not (packet[1] & 0x40):
            continue
        payload_offset = 4
        if ((packet[3] >> 4) & 0x03) == 3:
            payload_offset += 1 + packet[4]
        if payload_offset >= len(packet):
            continue
        section = packet[payload_offset + 1 + packet[payload_offset]:]
        if len(section) < 12:
            continue
        if pid == 0 and section[0] == 0x00:  # PAT
            section_end = min(len(section), 3 + (((section[1] & 0x0f) << 8) | section[2]))
            for index in range(8, section_end - 3, 4):
                program = (section[index] << 8) | section[index + 1]
                if program:
                    pmt_pids.add(((section[index + 2] & 0x1f) << 8) | section[index + 3])
        elif pid in pmt_pids and section[0] == 0x02:  # PMT
            section_end = min(len(section), 3 + (((section[1] & 0x0f) << 8) | section[2]))
            program_info_length = ((section[10] & 0x0f) << 8) | section[11]
            index = 12 + program_info_length
            while index + 4 < section_end - 4:
                stream_types.add(section[index])
                es_info_length = ((section[index + 3] & 0x0f) << 8) | section[index + 4]
                index += 5 + es_info_length
    names = {
        0x02: 'MPEG-2 video', 0x1B: 'H.264 video', 0x24: 'H.265/HEVC video',
        0x0F: 'AAC audio', 0x11: 'AAC-LATM audio', 0x03: 'MPEG audio',
        0x04: 'MPEG audio', 0x81: 'AC-3 audio', 0x87: 'E-AC-3 audio',
    }
    identified = [names.get(stream_type, f'stream type 0x{stream_type:02x}')
                  for stream_type in sorted(stream_types)]
    return 'Detected: ' + ', '.join(identified) if identified else 'MPEG-TS packets detected; program map was not available in this sample.'


def _m3u_attr(line: str, name: str) -> str:
    """Return one quoted attribute from an EXTINF line, without trusting it as HTML."""
    match = re.search(rf'\b{re.escape(name)}="([^"]*)"', line, flags=re.IGNORECASE)
    return match.group(1).strip() if match else ''


def _channels_dvr_capture_streams(dvr_url: str) -> list[dict]:
    """Read Channels DVR's native MPEG-TS export and return selectable stream URLs.

    Channels deliberately exposes the direct ``stream.mpg`` address only in its M3U
    export.  Fetching the export here means the user never has to copy its URL or
    hunt for the non-comment line.  The export can be generated with localhost as
    its base; rebuild each URL with the configured DVR host, which is the address
    FastChannels itself can reach from its container.
    """
    base = urlsplit(dvr_url)
    export_url = f'{dvr_url.rstrip("/")}/devices/ANY/channels.m3u?format=ts'
    response = _req.get(export_url, timeout=(3, 12))
    response.raise_for_status()

    choices: list[dict] = []
    seen: set[str] = set()
    extinf = ''
    for raw_line in response.text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.upper().startswith('#EXTINF:'):
            extinf = line
            continue
        if line.startswith('#'):
            continue

        parsed = urlsplit(line)
        if parsed.scheme not in {'http', 'https'} or not parsed.path.endswith('/stream.mpg'):
            extinf = ''
            continue
        stream_url = urlunsplit((base.scheme, base.netloc, parsed.path, parsed.query, ''))
        if stream_url in seen:
            extinf = ''
            continue
        seen.add(stream_url)
        channel_number = _m3u_attr(extinf, 'tvg-chno') or _m3u_attr(extinf, 'channel-number')
        channel_name = (extinf.rsplit(',', 1)[-1].strip() if ',' in extinf else '')
        channel_name = _m3u_attr(extinf, 'tvg-name') or channel_name or 'Unnamed channel'
        label = f'{channel_number} · {channel_name}' if channel_number else channel_name
        choices.append({'label': label, 'stream_url': stream_url})
        extinf = ''

    # Capture devices are commonly named Capture, HDMI, or after their encoder.
    # Keep every usable stream available, but surface likely choices first.
    choices.sort(key=lambda item: (
        not any(word in item['label'].lower() for word in ('capture', 'hdmi', 'encoder', 'usb')),
        item['label'].lower(),
    ))
    return choices


def _capture_source_value(value, label: str) -> str:
    """Validate one user-supplied component of a Channels ``capture://`` URL."""
    value = str(value or '').strip()
    if not value or '\n' in value or '\r' in value:
        raise ValueError(f'{label} is required and cannot contain a line break.')
    return value


@settings_bp.route('/settings/fc-player/create-capture-source', methods=['POST'])
def create_fc_player_capture_source():
    """Create FastChannels' native USB/HDMI capture source in Channels DVR.

    The source is deliberately a Channels *HLS/Text* source.  Channels turns the
    local ``capture://`` input into its own export stream; the bridge later uses
    that export's MPEG-TS ``stream.mpg`` URL.
    """
    settings = AppSettings.get()
    dvr_url = (settings.effective_channels_dvr_url() or '').strip().rstrip('/')
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured. Add it in Settings first.'}), 400

    data = request.get_json(silent=True) or {}
    platform = (data.get('platform') or '').strip().lower()
    if platform not in {'macos', 'windows', 'linux'}:
        return jsonify({'error': 'Choose macOS, Windows, or Linux.'}), 422
    try:
        video = _capture_source_value(data.get('video'), 'Video device')
        audio = _capture_source_value(data.get('audio'), 'Audio device')
        framerate = int(data.get('framerate') or 60)
    except ValueError as exc:
        return jsonify({'error': str(exc)}), 422
    if not 1 <= framerate <= 120:
        return jsonify({'error': 'Frame rate must be between 1 and 120.'}), 422

    # These are the capture syntaxes documented by Channels.  Linux includes
    # audio too: e.g. capture://v4l2/video0/hw:1,0/?framerate=60.
    driver = {'macos': 'avfoundation', 'windows': 'dshow', 'linux': 'v4l2'}[platform]
    capture_url = f'capture://{driver}/{video}/{audio}/?framerate={framerate}'
    source_name = 'FastChannels Capture Card'
    source_id = 'FastChannelsCaptureCard'
    text = (
        '#EXTM3U\n'
        '#EXTINF:-1 channel-id="fastchannels-capture-card",FastChannels Capture Card\n'
        f'{capture_url}\n'
    )
    payload = {
        'name': source_name,
        'type': 'HLS',
        'source': 'Text',
        'url': '',
        'text': text,
        'refresh': '',
        'limit': '',
        'satip': '',
        'numbering': 'ignore',
        'logos': '',
        'xmltv_url': '',
        'xmltv_refresh': '',
    }
    try:
        response = _req.put(f'{dvr_url}/providers/m3u/sources/{source_id}', json=payload,
                            timeout=20, verify=False)
        response.raise_for_status()
    except _req.exceptions.ConnectionError:
        return jsonify({'error': f'Could not connect to Channels DVR at {dvr_url}.'}), 502
    except _req.exceptions.Timeout:
        return jsonify({'error': 'Channels DVR timed out while creating the capture source.'}), 504
    except _req.exceptions.HTTPError as exc:
        body = (exc.response.text or '')[:300] if exc.response is not None else ''
        return jsonify({'error': f'Channels DVR rejected the capture source: {body or exc}'}), 502

    try:
        streams = _channels_dvr_capture_streams(dvr_url)
    except _req.RequestException:
        streams = []
    stream = next((item for item in streams
                   if item['label'].lower().endswith('fastchannels capture card')), None)
    if stream:
        settings.fc_player_bridge_encoder_url = stream['stream_url']
        db.session.commit()
        return jsonify({'ok': True, 'stream_url': stream['stream_url'],
                        'message': 'Created FastChannels Capture Card and selected its MPEG-TS export stream.'})
    return jsonify({'ok': True, 'warning': True,
                    'message': 'Created FastChannels Capture Card. It is still initializing in Channels DVR; use “Find from Channels DVR” in a moment to select its stream.'})


def _stream_debug_path(stream_url: str) -> str:
    """Useful stream identity for diagnostics without exposing host or credentials."""
    parsed = urlsplit(stream_url)
    redacted_keys = {'session', 'token', 'access_token', 'auth', 'authorization', 'key', 'password'}
    query_parts = []
    for part in parsed.query.split('&'):
        if not part:
            continue
        key, separator, value = part.partition('=')
        query_parts.append(f'{key}=[redacted]' if key.lower() in redacted_keys else part)
    query = f'?{"&".join(query_parts)}' if query_parts else ''
    return f'{parsed.path or "/"}{query}'


@settings_bp.route('/settings/lite-mode', methods=['POST'])
def set_lite_mode():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or type(data.get('enabled')) is not bool:
        return jsonify({'error': 'enabled must be a boolean.'}), 400
    row = AppSettings.get()
    row.lite_mode = data['enabled']
    db.session.commit()
    # Deliberately no output invalidation, reconciliation, or rescheduling.
    return jsonify({'lite_mode': row.lite_mode})


@settings_bp.route('/settings', methods=['GET', 'POST'])
def app_settings():
    row = AppSettings.get()
    if request.method == 'POST':
        data = request.get_json(force=True) or {}

        def _server_url_field(key: str, default_port: int | None = None):
            raw = data.get(key)
            if raw is not None and not isinstance(raw, str):
                return False, None
            text = (raw or '').strip()
            if not text:
                return True, None
            value = _normalize_server_url(raw, default_port=default_port)
            if not value or any(c.isspace() for c in text):
                return False, None
            return True, value

        hardware_capture_was_active = fc_player_bridge.hardware_bridge_active(row)
        prismcast_was_active = row.prismcast_capture_configured()
        charon_was_active = row.charon_capture_configured()
        if 'channels_dvr_url' in data:
            ok, url = _server_url_field('channels_dvr_url', default_port=8089)
            if not ok:
                return jsonify({'error': 'Invalid Channels DVR URL.'}), 422
            row.channels_dvr_url = url
        if 'public_base_url' in data:
            ok, url = _server_url_field('public_base_url')
            if not ok:
                return jsonify({'error': 'Invalid public base URL.'}), 422
            row.public_base_url = url
        if 'prismcast_url' in data:
            ok, url = _server_url_field('prismcast_url')
            if not ok:
                return jsonify({'error': 'Invalid PrismCast URL.'}), 422
            row.prismcast_url = url
        if 'prismcast_inner_url' in data:
            ok, url = _server_url_field('prismcast_inner_url')
            if not ok:
                return jsonify({'error': 'Invalid PrismCast inner URL.'}), 422
            row.prismcast_inner_url = url
        if 'prismcast_max_height' in data:
            try:
                max_height = int(data.get('prismcast_max_height') or 0)
            except (TypeError, ValueError):
                return jsonify({'error': 'Invalid PrismCast max resolution.'}), 422
            if max_height not in {0, 360, 480, 720, 1080}:
                return jsonify({'error': 'Invalid PrismCast max resolution.'}), 422
            row.prismcast_max_height = max_height
        bridge_mode_changed = False
        if 'bridge_enabled' in data:
            new_bridge_enabled = bool(data['bridge_enabled'])
            bridge_mode_changed |= new_bridge_enabled != bool(row.bridge_enabled)
            row.bridge_enabled = new_bridge_enabled
        if 'charon_url' in data:
            ok, url = _server_url_field('charon_url', default_port=48590)
            if not ok:
                return jsonify({'error': 'Invalid Charon URL.'}), 422
            row.charon_url = url
        if 'charon_enabled' in data:
            row.charon_enabled = bool(data['charon_enabled'])
        if 'prismcast_enabled' in data:
            new_prismcast_enabled = bool(data['prismcast_enabled'])
            bridge_mode_changed |= new_prismcast_enabled != bool(row.prismcast_enabled)
            row.prismcast_enabled = new_prismcast_enabled
        if 'drm_bridge_enabled' in data:
            # Compatibility for an old, already-open Settings page: its one switch
            # meant both “allow bridges” and “enable PrismCast”.
            legacy_enabled = bool(data['drm_bridge_enabled'])
            bridge_mode_changed |= legacy_enabled != bool(row.bridge_enabled) or legacy_enabled != bool(row.prismcast_enabled)
            row.bridge_enabled = legacy_enabled
            row.prismcast_enabled = legacy_enabled
            row.drm_bridge_enabled = legacy_enabled
        if 'timezone_name' in data:
            tz_name = normalize_timezone_name(data.get('timezone_name'))
            if data.get('timezone_name') and tz_name is None:
                return jsonify({'error': f"Invalid timezone: {data.get('timezone_name')}"}), 422
            row.timezone_name = tz_name
        if 'auto_allow_new_channels' in data:
            row.auto_allow_new_channels = bool(data['auto_allow_new_channels'])
        if 'event_channels_skip_review' in data:
            row.event_channels_skip_review = bool(data['event_channels_skip_review'])
        if 'gracenote_auto_fill' in data:
            row.gracenote_auto_fill = bool(data['gracenote_auto_fill'])
        if 'dvr_epg_auto_refresh' in data:
            row.dvr_epg_auto_refresh = bool(data['dvr_epg_auto_refresh'])
        if 'native_output_enabled' in data:
            row.native_output_enabled = bool(data['native_output_enabled'])
        if 'image_proxy_enabled' in data:
            row.image_proxy_enabled = bool(data['image_proxy_enabled'])
        if 'epg_program_posters' in data:
            row.epg_program_posters = bool(data['epg_program_posters'])
        if 'event_guide_filler' in data:
            row.event_guide_filler = bool(data['event_guide_filler'])
        if 'm3u_rewrite_timestamps' in data:
            row.m3u_rewrite_timestamps = bool(data['m3u_rewrite_timestamps'])
        if 'fc_player_enabled' in data:
            _new_fc_player = bool(data['fc_player_enabled'])
            if _new_fc_player != bool(row.fc_player_bridge_enabled):
                row.fc_player_bridge_enabled = _new_fc_player
                bridge_mode_changed = True
        if 'fc_player_ip' in data:
            _fcp_host = _bridge_host_from_input(data['fc_player_ip'])
            if data.get('fc_player_ip') and not _fcp_host:
                return jsonify({'error': 'Invalid Firestick/Android TV IP address.'}), 422
            row.fc_player_bridge_adb_address = f'{_fcp_host}:5555' if _fcp_host else None
        if 'fc_player_encoder_url' in data:
            encoder_url = _normalize_stream_url(data['fc_player_encoder_url'])
            if data.get('fc_player_encoder_url') and not encoder_url:
                return jsonify({'error': 'Invalid HDMI capture stream URL.'}), 422
            row.fc_player_bridge_encoder_url = encoder_url
        if 'fc_player_hdmi_enabled' in data:
            row.fc_player_bridge_hdmi_enabled = bool(data['fc_player_hdmi_enabled'])
        if 'fc_player_idle_stop_enabled' in data:
            row.fc_player_bridge_idle_stop_enabled = bool(data['fc_player_idle_stop_enabled'])
        if 'fc_player_captions_enabled' in data:
            row.fc_player_bridge_captions_enabled = bool(data['fc_player_captions_enabled'])
        if 'fc_player_audio_mode' in data:
            mode = str(data['fc_player_audio_mode'] or '').strip().lower()
            if mode not in fc_player_bridge.FC_PLAYER_AUDIO_MODES:
                return jsonify({'error': f'fc_player_audio_mode must be one of {", ".join(fc_player_bridge.FC_PLAYER_AUDIO_MODES)}'}), 400
            row.fc_player_bridge_audio_mode = mode
        if 'fc_player_ah4c_enabled' in data:
            row.fc_player_bridge_ah4c_enabled = bool(data['fc_player_ah4c_enabled'])
        if 'fc_player_ah4c_url' in data:
            ok, url = _server_url_field('fc_player_ah4c_url')
            if not ok:
                return jsonify({'error': 'Invalid ah4c URL.'}), 422
            row.fc_player_bridge_ah4c_url = url
        if 'ah4c_capture_fallover' in data:
            row.ah4c_capture_fallover = bool(data['ah4c_capture_fallover'])
        if 'external_player_enabled' in data:
            row.external_player_enabled = bool(data['external_player_enabled'])
            if row.external_player_enabled and not (row.external_player_token or '').strip():
                row.external_player_token = fc_player_bridge.new_external_player_token()
        if 'external_player_playlist_url' in data:
            raw_playlist_url = data.get('external_player_playlist_url')
            if raw_playlist_url is not None and not isinstance(raw_playlist_url, str):
                return jsonify({'error': 'Invalid external tuner playlist URL.'}), 422
            raw_text = (raw_playlist_url or '').strip()
            playlist_url = _normalize_stream_url(raw_playlist_url)
            valid = bool(playlist_url) and not any(c.isspace() for c in raw_text)
            if valid:
                try:
                    parsed = urlsplit(playlist_url)
                    _ = parsed.port
                    valid = bool(parsed.hostname)
                except ValueError:
                    valid = False
            if valid:
                base = public_base_url()
                try:
                    server_port = int(request.environ.get('SERVER_PORT') or 0) or None
                except (TypeError, ValueError):
                    server_port = None
                if _is_self_playlist_url(playlist_url, [request.host_url, base], server_port):
                    return jsonify({'error': 'External tuner playlist URL cannot point at FastChannels itself.'}), 422
            if raw_text and not valid:
                return jsonify({'error': 'Invalid external tuner playlist URL.'}), 422
            row.external_player_playlist_url = playlist_url if valid else None
        if 'adbtuner_enabled' in data:
            row.adbtuner_enabled = bool(data['adbtuner_enabled'])
        if 'adbtuner_url' in data:
            ok, new_url = _server_url_field('adbtuner_url')
            if not ok:
                return jsonify({'error': 'Invalid ADBTuner URL.'}), 422
            if (new_url or '') != (row.adbtuner_url or ''):
                # A list id belongs to one ADBTuner; Set up makes one on the new one.
                row.adbtuner_list_id = None
            row.adbtuner_url = new_url
        if 'adbtuner_api_key' in data:
            row.adbtuner_api_key = (data['adbtuner_api_key'] or '').strip() or None
        # The hardware methods run through the FastChannels Player app, so switching
        # either one on switches the shared hardware-capture toggle on with it — a
        # method toggle that silently does nothing is the trap this avoids. Turning
        # hardware capture off still leaves the method toggles as they were.
        if ((data.get('fc_player_hdmi_enabled') is True or data.get('fc_player_ah4c_enabled') is True
                or data.get('adbtuner_enabled') is True)
                and not row.fc_player_bridge_enabled):
            row.fc_player_bridge_enabled = True
            bridge_mode_changed = True
        # ...and the reverse: with both switched off nothing uses the Player through
        # adb, so the shared flag goes off too. The Bridge page has no separate master
        # switch any more; the method toggles are the whole story.
        if (('fc_player_hdmi_enabled' in data or 'fc_player_ah4c_enabled' in data
             or 'adbtuner_enabled' in data)
                and not row.fc_player_bridge_hdmi_enabled and not row.fc_player_bridge_ah4c_enabled
                and not row.adbtuner_enabled
                and row.fc_player_bridge_enabled):
            row.fc_player_bridge_enabled = False
            bridge_mode_changed = True
        bridge_mode_changed |= hardware_capture_was_active != fc_player_bridge.hardware_bridge_active(row)
        bridge_mode_changed |= prismcast_was_active != row.prismcast_capture_configured()
        bridge_mode_changed |= charon_was_active != row.charon_capture_configured()
        if bridge_mode_changed:
            # Make changed bridge eligibility effective now, rather than waiting for
            # the next source audit.
            _reconcile_drm_bridge_mode()
        if 'gracenote_map_url' in data:
            row.gracenote_map_url = (data['gracenote_map_url'] or '').strip() or None
        if 'gracenote_contribution_url' in data:
            row.gracenote_contribution_url = (data['gracenote_contribution_url'] or '').strip() or None
        if 'debug_logging_enabled' in data:
            row.debug_logging_enabled = bool(data['debug_logging_enabled'])
        db.session.commit()
        write_timezone_cache(row.timezone_name)
        _invalidate_and_refresh_xml()
        row = AppSettings.get()
    # Always :5555 (the standard adb port, not user-overridable), so just strip it
    # back off for display.
    _fc_player_ip_display = _bridge_host_from_input(row.effective_fc_player_bridge_adb_address()) or ''
    return jsonify({
        'channels_dvr_url':  row.effective_channels_dvr_url(),
        'public_base_url':   row.effective_public_base_url(),
        'timezone_name':     row.effective_timezone_name(),
        'auto_allow_new_channels': row.auto_allow_new_channels if row.auto_allow_new_channels is not None else True,
        'event_channels_skip_review': row.event_channels_skip_review if row.event_channels_skip_review is not None else True,
        'gracenote_auto_fill': row.gracenote_auto_fill if row.gracenote_auto_fill is not None else True,
        'dvr_epg_auto_refresh': row.dvr_epg_auto_refresh if row.dvr_epg_auto_refresh is not None else True,
        'native_output_enabled': bool(row.native_output_enabled),
        'image_proxy_enabled': row.image_proxy_enabled if row.image_proxy_enabled is not None else True,
        'epg_program_posters': row.epg_program_posters if row.epg_program_posters is not None else True,
        'event_guide_filler': row.event_guide_filler if row.event_guide_filler is not None else True,
        'm3u_rewrite_timestamps': bool(row.m3u_rewrite_timestamps),
        'gracenote_map_url': row.gracenote_map_url or '',
        'gracenote_contribution_url': row.gracenote_contribution_url or '',
        'prismcast_url': row.effective_prismcast_url() or '',
        'prismcast_inner_url': row.prismcast_inner_url or '',
        'prismcast_max_height': int(row.prismcast_max_height or 0),
        'bridge_enabled': bool(row.bridge_enabled),
        'prismcast_enabled': bool(row.prismcast_enabled),
        'drm_bridge_enabled': bool(row.bridge_enabled),  # deprecated API alias
        'fc_player_enabled': bool(row.fc_player_bridge_enabled),
        'fc_player_ip': _fc_player_ip_display,
        'fc_player_encoder_url': row.saved_fc_player_bridge_encoder_url() or '',
        'fc_player_hdmi_enabled': bool(row.fc_player_bridge_hdmi_enabled),
        'fc_player_idle_stop_enabled': bool(row.fc_player_bridge_idle_stop_enabled),
        'fc_player_captions_enabled': bool(row.fc_player_bridge_captions_enabled),
        'fc_player_audio_mode': row.fc_player_bridge_audio_mode or 'auto',
        'fc_player_ah4c_enabled': bool(row.fc_player_bridge_ah4c_enabled),
        'fc_player_ah4c_url': row.fc_player_bridge_ah4c_url or '',
        'ah4c_capture_fallover': bool(row.ah4c_capture_fallover),
        'adbtuner_enabled': bool(row.adbtuner_enabled),
        'adbtuner_url': row.adbtuner_url or '',
        'adbtuner_api_key_set': bool((row.adbtuner_api_key or '').strip()),
        'adbtuner_list_id': row.adbtuner_list_id,
        **_external_player_state(row),
        'channels_dvr_url_source': 'db' if (row.channels_dvr_url or '').strip() else ('env' if row.env_channels_dvr_url() is not None else 'unset'),
        'public_base_url_source': 'db' if (row.public_base_url or '').strip() else ('env' if row.effective_public_base_url() else 'unset'),
        'timezone_name_source': 'db' if (row.timezone_name or '').strip() else 'system',
        'debug_logging_enabled': bool(row.debug_logging_enabled),
    })


def _external_player_state(row) -> dict:
    """Bridge → External tuners, for the settings API. The token is shown to the
    admin so they can paste it into the external tuner; this route sits behind the
    admin login like the rest of /api/settings."""
    from_env = fc_player_bridge.external_player_token_from_env()
    return {
        'external_player_enabled': bool(from_env) or bool(row.external_player_enabled),
        'external_player_token': from_env or (row.external_player_token or ''),
        'external_player_token_source': 'env' if from_env else 'db',
        'external_player_playlist_url': row.external_player_playlist_url or '',
    }


@settings_bp.route('/settings/external-player/token', methods=['POST'])
def regenerate_external_player_token():
    """Replace the External tuners token. Tuners using the old one get 401 until
    they're given the new one."""
    if fc_player_bridge.external_player_token_from_env():
        return jsonify({'error': f'The token is set by {fc_player_bridge.EXTERNAL_PLAYER_TOKEN_ENV}; '
                                 'change it in your container configuration.'}), 409
    row = AppSettings.get()
    row.external_player_token = fc_player_bridge.new_external_player_token()
    db.session.commit()
    return jsonify(_external_player_state(row))


@settings_bp.route('/settings/fc-player/test', methods=['POST'])
def test_fc_player():
    """adb-reachability check for the configured FastChannels Player device (plus
    whether the player app is installed there), and a check that the encoder/capture
    stream URL is set and reachable — a green result here should mean a bridged
    channel would really work end-to-end, not just that the device is online."""
    from .. import fc_player_bridge
    if not fc_player_bridge.is_configured():
        return jsonify({'ok': False, 'message': 'Enable the bridge and set a device IP first.'}), 400
    ok, message = fc_player_bridge.test_connection()
    if not ok:
        return jsonify({'ok': False, 'message': message})

    # Saved, not effective: the test should work before HDMI Capture is switched on.
    encoder_url = AppSettings.get().saved_fc_player_bridge_encoder_url()
    if not encoder_url:
        return jsonify({
            'ok': True,
            'warning': True,
            'message': f'{message} No encoder/capture stream URL is set — bridged channels will fail with a 503 until you add one.',
        })

    try:
        with _req.get(encoder_url, stream=True, timeout=3) as r:
            if r.ok:
                return jsonify({'ok': True, 'message': f'{message} Encoder/capture stream URL is reachable.'})
            return jsonify({
                'ok': True,
                'warning': True,
                'message': f'{message} Encoder/capture stream URL returned HTTP {r.status_code} — bridged channels may fail.',
            })
    except _req.RequestException:
        return jsonify({
            'ok': True,
            'warning': True,
            'message': f'{message} Encoder/capture stream URL is not reachable — bridged channels will fail until that stream is up.',
        })


@settings_bp.route('/settings/fc-player/capture-diagnostics', methods=['POST'])
def fc_player_capture_diagnostics():
    """Sample the saved capture stream and report its health (Single-port HDMI Capture).

    Opens the capture port for 15 s (or 60 s with ``drift``), so it refuses to run
    while Channels DVR is playing or recording anything, and only one runs at a time.
    """
    from .. import capture_diag
    settings = AppSettings.get()
    url = settings.saved_fc_player_bridge_encoder_url()
    if not url:
        return jsonify({'error': 'Set the capture stream URL above and save it first.'}), 400
    data = request.get_json(silent=True) or {}
    seconds = capture_diag.DRIFT_SECONDS if data.get('drift') else capture_diag.QUICK_SECONDS

    r = fc_player_bridge._redis()
    if not r.set('fc:capture-diag:running', '1', nx=True, ex=seconds + 45):
        return jsonify({'error': 'A capture test is already running.'}), 409
    try:
        busy = (fc_player_bridge._dvr_activity_channel_numbers() or set()) | \
               (fc_player_bridge._dvr_active_recording_channel_numbers() or set())
        if busy:
            return jsonify({'error': 'Channels DVR is playing or recording right now. The capture port '
                                     'can only serve one stream, so try again when it is idle.'}), 409
        result = capture_diag.sample_stream(url, seconds)
    except _req.RequestException as exc:
        logger.info('[capture-diag] could not open capture stream: %s', exc)
        return jsonify({'error': 'Could not open the capture stream. Confirm the URL and that the capture '
                                 'device works in Channels DVR.'}), 502
    except Exception:
        logger.exception('[capture-diag] sample failed')
        return jsonify({'error': 'The capture test failed. See the FastChannels log for details.'}), 500
    finally:
        r.delete('fc:capture-diag:running')

    # DVR host info makes forum/support questions ("native or Docker? which OS?") answerable.
    dvr = {}
    dvr_url = (settings.effective_channels_dvr_url() or '').strip().rstrip('/')
    if dvr_url:
        try:
            st = _req.get(f'{dvr_url}/status', timeout=3).json()
            dvr = {'version': st.get('version'), 'os': st.get('os'), 'arch': st.get('arch')}
        except Exception:
            pass
    return jsonify({'result': result, 'verdicts': capture_diag.verdicts(result), 'dvr': dvr})


@settings_bp.route('/settings/fc-player/capture-streams', methods=['GET'])
def fc_player_capture_streams():
    """Offer Channels DVR MPEG-TS streams for the fixed HDMI Capture path."""
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip().rstrip('/')
    if not dvr_url:
        return jsonify({'error': 'Channels DVR URL is not configured. Add it in Settings first.'}), 400
    try:
        streams = _channels_dvr_capture_streams(dvr_url)
    except _req.RequestException as exc:
        logger.info('[fc-player] could not read Channels DVR M3U export: %s', exc)
        return jsonify({'error': 'FastChannels could not read the Channels DVR M3U export. Verify the DVR URL in Settings and its network reachability.'}), 502

    if not streams:
        return jsonify({'error': 'Channels DVR returned no MPEG-TS stream entries. Confirm the capture device is added and enabled in Channels DVR.'}), 404
    return jsonify({'streams': streams})


@settings_bp.route('/settings/bridge/live-test-channels', methods=['GET'])
def bridge_live_test_channels():
    """Bridge-ready channels that are safe candidates for an explicit live test."""
    rows = (Channel.query.join(Source)
            .filter(Channel.is_active.is_(True), Channel.is_enabled.is_(True),
                    Channel.requires_drm_bridge.is_(True), Source.is_enabled.is_(True))
            .order_by(func.lower(Source.display_name), Channel.name)
            .limit(250).all())
    return jsonify({'channels': [
        {'id': channel.id, 'label': f'{channel.source.display_name} · {channel.name or channel.source_channel_id}'}
        for channel in rows
    ]})


@settings_bp.route('/settings/bridge/live-test', methods=['POST'])
def bridge_live_test():
    """Explicit, disruptive Player → HDMI Capture verification for one channel."""
    settings = AppSettings.get()
    if not fc_player_bridge.hdmi_bridge_active(settings):
        return jsonify({'error': 'Enable Bridge mode, Single-port HDMI Capture, a device IP, and a fixed capture stream first.'}), 409
    data = request.get_json(force=True) or {}
    try:
        channel_id = int(data.get('channel_id'))
    except (TypeError, ValueError):
        return jsonify({'error': 'Choose a bridge-ready channel to test.'}), 422
    channel = (Channel.query.join(Source)
               .filter(Channel.id == channel_id, Channel.is_active.is_(True), Channel.is_enabled.is_(True),
                       Channel.requires_drm_bridge.is_(True), Source.is_enabled.is_(True))
               .first())
    if channel is None:
        return jsonify({'error': 'That channel is no longer eligible for a bridge test. Refresh the list and choose another.'}), 404

    try:
        from .api_playback import _get_playback_info
        info = _get_playback_info(channel, fast_mode=False)
        manifest_url = info.get('preview_url') or info.get('play_url') or ''
        license_url = info.get('license_url') or None
        from ..scrapers.amazon_prime_free import AMAZON_DRM_SOURCES
        if channel.source.name in AMAZON_DRM_SOURCES:
            from urllib.parse import quote as _quote
            encoded_id = _quote(channel.source_channel_id, safe='')
            manifest_url = f'/play/{channel.source.name}/{encoded_id}/dash.mpd?hd=1'
            license_url = (f'{request.host_url.rstrip("/")}/play/{channel.source.name}/license'
                           f'?channel_id={encoded_id}&hd=1')
        elif channel.source.name == 'hulu_live' and manifest_url:
            manifest_url += '?hd=1'  # as prepare_player_extras: the Player gets the 1080p manifest
        if manifest_url.startswith('/'):
            manifest_url = urljoin(request.host_url, manifest_url.lstrip('/'))
        if not manifest_url:
            return jsonify({'error': 'FastChannels could not resolve a playable stream for this channel.'}), 502
        triggered = fc_player_bridge.trigger_channel(
            manifest_url, license_url,
            name=channel.name or 'FastChannels',
            channel_key=f'{channel.source.name}:{channel.source_channel_id}',
        )
    except Exception as exc:
        logger.warning('[fc-player] live bridge test failed to trigger channel=%s: %s', channel.id, exc)
        return jsonify({'error': 'FastChannels could not start the selected channel on the Player device.'}), 502
    if not triggered:
        return jsonify({'error': 'The Player device did not acknowledge the tune request. Check ADB authorization and Device Controls.'}), 502

    # Give the Player a brief chance to navigate before sampling its fixed HDMI
    # stream. This endpoint is intentionally opt-in because it changes the TV.
    time.sleep(4)
    encoder_url = settings.effective_fc_player_bridge_encoder_url()
    started = time.monotonic()
    try:
        with _req.get(encoder_url, stream=True, timeout=(3, 8)) as response:
            response.raise_for_status()
            sample = next(response.iter_content(chunk_size=64 * 1024), b'')
            elapsed_ms = int((time.monotonic() - started) * 1000)
    except _req.RequestException:
        return jsonify({
            'ok': False, 'channel': channel.name or channel.source_channel_id,
            'detail': 'The Player accepted the tune request, but FastChannels could not receive the HDMI capture stream afterward.',
            'endpoint': _stream_debug_path(encoder_url),
        }), 502

    device = fc_player_bridge.device_controls_status()
    payload_ok = bool(sample) and _looks_like_mpeg_ts(sample)
    player_playing = device.get('player_playing') if device.get('ok') else None
    player_visible = bool(device.get('ok') and 'com.fastchannels.player' in (device.get('focus') or ''))
    status = 'ok' if payload_ok and (player_playing or player_visible) else ('warn' if payload_ok else 'fail')
    if payload_ok and player_playing:
        detail = 'Player tune acknowledged; the Player reports playback active and the capture stream returned MPEG-TS after the tune.'
    elif payload_ok and player_visible:
        detail = 'Player tune acknowledged; FastChannels Player is foreground and the capture stream returned MPEG-TS after the tune.'
    elif payload_ok:
        detail = ('Player tune acknowledged and the capture stream returned MPEG-TS, but FastChannels could not confirm active Player playback. '
                  'The stream may be a prior/stale capture; inspect the TV and Player Device Controls.')
    else:
        detail = 'Player tune acknowledged, but the capture endpoint returned data that did not resemble MPEG-TS.'
    return jsonify({
        'ok': payload_ok,
        'status': status,
        'channel': f'{channel.source.display_name} · {channel.name or channel.source_channel_id}',
        'endpoint': _stream_debug_path(encoder_url),
        'bytes_received': len(sample),
        'elapsed_ms': elapsed_ms,
        'content_type': (response.headers.get('Content-Type') or 'unspecified').split(';', 1)[0],
        'media_summary': _mpeg_ts_stream_summary(sample) if payload_ok else 'No recognizable MPEG-TS program data.',
        'player_playing': player_playing,
        'player_visible': player_visible,
        'player_focus': device.get('focus') if device.get('ok') else None,
        'detail': detail,
    })


@settings_bp.route('/settings/bridge/live-test/stop', methods=['POST'])
def bridge_live_test_stop():
    """Stop the Player after an explicit live test (or any fixed HDMI test tune)."""
    if not AppSettings.get().effective_fc_player_bridge_adb_address():
        return jsonify({'error': 'No Single-port HDMI Capture device IP is configured.'}), 409
    if not fc_player_bridge.stop_playback():
        return jsonify({'error': 'FastChannels could not stop the Player device over ADB.'}), 502
    return jsonify({'ok': True, 'message': 'FastChannels Player was stopped on the Single-port HDMI Capture device.'})


@settings_bp.route('/settings/bridge/healthcheck', methods=['POST'])
def bridge_healthcheck():
    """Non-disruptive, forum-shareable health check for hardware bridge setup.

    This intentionally does not tune a channel or change a device. PrismCast has
    its own deeper capture diagnostic, so this check only links users to it.
    """
    from ..scrapers.registry import drm_capable_source_names

    settings = AppSettings.get()
    checks: list[dict] = []

    def add(status: str, name: str, detail: str, fix: str = '') -> None:
        checks.append({'status': status, 'name': name, 'detail': detail, 'fix': fix})

    if settings.bridge_enabled:
        add('ok', 'Bridge mode', 'Enabled. Eligible DRM channels can use a configured capture path.')
    else:
        add('warn', 'Bridge mode', 'Disabled. DRM channels will follow the normal disabled-DRM behavior.',
            'Enable Bridge mode when your capture path is ready.')

    capable_names = set(drm_capable_source_names())
    enabled_source_ids = [source.id for source in Source.query.filter(
        Source.name.in_(capable_names), Source.is_enabled.is_(True), Source.epg_only.is_not(True)
    ).all()] if capable_names else []
    bridge_candidates = (Channel.query.filter(Channel.source_id.in_(enabled_source_ids),
                                               Channel.is_active.is_(True),
                                               Channel.is_enabled.is_(True),
                                               Channel.requires_drm_bridge.is_(True)).count()
                         if enabled_source_ids else 0)
    if not enabled_source_ids:
        add('skip', 'Bridge sources', 'No DRM-capable sources are enabled.')
    elif bridge_candidates:
        add('ok', 'Bridge sources', f'{len(enabled_source_ids)} enabled source(s); {bridge_candidates} channel(s) are marked for bridge output.')
    else:
        if not settings.bridge_enabled:
            fix = 'Turn on Bridge mode, then run Stream Audit on the sources you intend to bridge.'
        elif not (settings.prismcast_capture_configured() or settings.charon_capture_configured()
                  or fc_player_bridge.hardware_capture_configured(settings)):
            fix = ('No capture method is fully set up yet, so channels can\'t be marked. '
                   'Finish setting up ah4c, Single-port HDMI Capture or PrismCast above (each tile lists what is missing).')
        else:
            fix = 'Run Stream Audit on the sources you intend to bridge, and check their channels are enabled.'
        add('warn', 'Bridge sources', f'{len(enabled_source_ids)} DRM-capable source(s) are enabled, but none are marked for bridge output.',
            fix)

    # HDMI Capture is a fixed single-stream path. Probe only when it has been
    # selected/configured, so unused hardware never creates a scary failure.
    if not settings.fc_player_bridge_enabled:
        add('skip', 'Single-port HDMI Capture', 'Hardware capture is disabled.')
    elif not settings.fc_player_bridge_hdmi_enabled and not settings.effective_fc_player_bridge_adb_address():
        add('skip', 'Single-port HDMI Capture', 'Single-port HDMI Capture is disabled.')
    elif not settings.effective_fc_player_bridge_adb_address():
        add('warn', 'Single-port HDMI Capture device', 'No Android TV / Fire TV device IP is configured.',
            'Enter the device IP in Single-port HDMI Capture, then approve its ADB prompt on the TV.')
    else:
        ok, message = fc_player_bridge.test_connection()
        add('ok' if ok else 'fail', 'FastChannels Player device', message,
            '' if ok else 'Enable ADB or Network Debugging, retry, and approve “Allow USB debugging?” on the TV.')

        if ok:
            device_status = fc_player_bridge.device_controls_status()
            if not device_status.get('player_installed'):
                add('warn', 'FastChannels Player version', 'FastChannels Player is not installed on this device.',
                    'Install it from the FastChannels Player devices card above.')
            elif device_status.get('update_available'):
                add('warn', 'FastChannels Player version',
                    f"Installed {device_status.get('player_version')}, but {device_status.get('bundled_version')} "
                    'is bundled in this FastChannels image.',
                    'Click Update on this device in the FastChannels Player devices card above.')
            elif device_status.get('bundled_version_code') is None:
                add('skip', 'FastChannels Player version',
                    f"Installed {device_status.get('player_version')}. "
                    'No bundled release APK in this image to compare against.')
            else:
                add('ok', 'FastChannels Player version', f"Installed {device_status.get('player_version')} — up to date.")

        encoder_url = settings.effective_fc_player_bridge_encoder_url()
        if not settings.fc_player_bridge_hdmi_enabled:
            add('skip', 'Single-port HDMI Capture stream', 'Single-port HDMI Capture is disabled.')
        elif not encoder_url:
            add('skip', 'Single-port HDMI Capture stream', 'No fixed encoder stream is configured.')
        else:
            add('info', 'Single-port HDMI Capture endpoint',
                f'Testing saved stream {_stream_debug_path(encoder_url)} from inside the FastChannels container.')
            host = (urlsplit(encoder_url).hostname or '').lower()
            if host in {'localhost', '127.0.0.1', '::1'}:
                add('warn', 'Docker capture address', 'The capture URL uses localhost, which means the FastChannels container itself—not the Mac or another host.',
                    'For Docker Desktop on macOS, use host.docker.internal or the capture host’s LAN IP.')
            started = time.monotonic()
            try:
                with _req.get(encoder_url, stream=True, timeout=(3, 4)) as response:
                    if not response.ok:
                        add('warn', 'Single-port HDMI Capture stream', f'The fixed encoder stream returned HTTP {response.status_code}.',
                            'Confirm the capture device is powered on and the saved stream URL is correct.')
                    else:
                        sample = next(response.iter_content(chunk_size=32 * 1024), b'')
                        elapsed_ms = int((time.monotonic() - started) * 1000)
                        content_type = (response.headers.get('Content-Type') or 'unspecified').split(';', 1)[0]
                        if not sample:
                            add('fail', 'Single-port HDMI Capture payload', f'The capture endpoint returned HTTP {response.status_code} but sent no data within {elapsed_ms} ms.',
                                'Check the Channels DVR capture device and confirm it is producing a live stream.')
                        elif _looks_like_mpeg_ts(sample):
                            add('ok', 'Single-port HDMI Capture payload',
                                f'Received {len(sample):,} bytes of MPEG-TS capture data in {elapsed_ms} ms ({content_type}). {_mpeg_ts_stream_summary(sample)}')
                        else:
                            add('warn', 'Single-port HDMI Capture payload', f'Received {len(sample):,} bytes in {elapsed_ms} ms, but the sample did not resemble MPEG-TS ({content_type}).',
                                'Open the exact capture stream URL in VLC and verify Channels DVR is serving the expected capture stream.')
            except _req.RequestException:
                add('fail', 'Single-port HDMI Capture payload', 'FastChannels could not connect to the fixed capture stream or receive a payload.',
                    'Confirm the capture host is reachable from Docker and that Channels DVR is producing the stream.')

    # ah4c owns its own capture hardware. Its status endpoint plus the per-tuner
    # ADB checks provide a useful setup check without starting a tune.
    if not settings.fc_player_bridge_ah4c_enabled:
        add('skip', 'ah4c Capture', 'ah4c Capture is disabled.')
    elif not settings.effective_fc_player_bridge_ah4c_url():
        add('warn', 'ah4c Capture', 'ah4c Capture is enabled but its server URL is blank.',
            'Enter the ah4c server URL and save it.')
    else:
        try:
            tuners = fc_player_bridge.verify_ah4c_tuners()
            if not tuners:
                add('warn', 'ah4c tuners', 'ah4c is reachable but reports no configured TUNERn_IP values.',
                    'Configure at least one tuner and TUNERn_IP in ah4c.')
            else:
                authorized = sum(1 for tuner in tuners if tuner.get('authorized'))
                status = 'ok' if authorized == len(tuners) else 'fail'
                add(status, 'ah4c tuners', f'{authorized}/{len(tuners)} tuner device(s) are authorized by FastChannels.',
                    '' if status == 'ok' else 'Retry an action and approve FastChannels’ ADB authorization prompt on each affected TV.')

                outdated = [tuner for tuner in tuners if tuner.get('update_available')]
                installed = [tuner for tuner in tuners if tuner.get('player_installed')]
                if outdated:
                    add('warn', 'ah4c player versions',
                        f'{len(outdated)}/{len(tuners)} tuner device(s) are running an outdated FastChannels Player build '
                        f"(tuner #{', #'.join(str(t['index']) for t in outdated)}).",
                        'Reinstall FastChannels Player on those devices, or rebuild this image to bundle the latest release.')
                elif installed:
                    add('ok', 'ah4c player versions', 'All ah4c tuner devices are running the current bundled FastChannels Player build.')

                # Known only from bmitune.sh's own report on a real tune (ah4c has no
                # API to read its script files), so an untuned tuner stays unknown.
                by_status = {}
                for t in tuners:
                    by_status.setdefault(t['scripts_status'], []).append(t)

                def _nums(rows):
                    # Index is ah4c's 0-based list position (TUNER1_IP is #0), so
                    # show the address too to make it unambiguous.
                    return ', '.join(f"#{t['index']} ({t.get('tuner_ip') or t.get('adb_address')})" for t in rows)

                update_hint = ('Set UPDATE_SCRIPTS=true and FASTCHANNELS_URL in ah4c so updating ah4c '
                               'also updates its scripts, or click "Update ah4c scripts" on the Bridge page '
                               'and run the command it shows. This rechecks on each tuner\'s next tune.')
                outdated_t = by_status.get('outdated', [])
                unversioned_t = by_status.get('unversioned', [])
                unseen = by_status.get('unknown', [])
                if outdated_t or unversioned_t:
                    # 'unversioned' alone is what every ah4c image from before upstream
                    # script versioning ships, so it's informational, not a misconfiguration.
                    parts = []
                    if outdated_t:
                        parts.append(f'{len(outdated_t)}/{len(tuners)} tuner(s) use older ah4c scripts '
                                     f'(tuner {_nums(outdated_t)}).')
                    if unversioned_t:
                        parts.append(f'{len(unversioned_t)}/{len(tuners)} tuner(s) use ah4c scripts that '
                                     f'predate version tracking (tuner {_nums(unversioned_t)}), so '
                                     'FastChannels can\'t tell how old they are.')
                    add('warn' if outdated_t else 'info', 'ah4c scripts',
                        ' '.join(parts) + ' Tuning still works, but newer scripts include fixes.', update_hint)
                elif len(unseen) == len(tuners):
                    add('info', 'ah4c scripts',
                        'No ah4c tunes yet, so FastChannels can\'t tell whether its scripts are up to date.')
                elif unseen:
                    add('ok', 'ah4c scripts',
                        f'ah4c scripts are up to date; tuner {_nums(unseen)} hasn\'t tuned yet.')
                else:
                    add('ok', 'ah4c scripts', 'ah4c scripts are up to date on every tuner.')
        except fc_player_bridge.FcPlayerNotConfigured:
            add('warn', 'ah4c tuners', 'ah4c is not fully configured.', 'Save the ah4c server URL and retry.')
        except (ValueError, _req.RequestException):
            add('fail', 'ah4c server', 'FastChannels could not read ah4c status.',
                'Confirm the ah4c URL, network reachability, and its /api/status endpoint.')

    if settings.prismcast_enabled:
        if settings.effective_prismcast_url():
            add('info', 'PrismCast Capture', 'Configured. Use PrismCast’s dedicated Test setup button for its browser and live-capture diagnostic.')
        else:
            add('warn', 'PrismCast Capture', 'Enabled but no PrismCast server URL is configured.',
                'Enter the PrismCast server URL or turn this method off.')
    else:
        add('skip', 'PrismCast Capture', 'Disabled. Its dedicated diagnostic was not run.')

    if fc_player_bridge.external_player_configured(settings):
        how = (f'token from {fc_player_bridge.EXTERNAL_PLAYER_TOKEN_ENV}'
               if fc_player_bridge.external_player_token_from_env() else 'turned on below')
        add('info', 'External tuners',
            f'On ({how}). An external tuner such as APITuner can list bridge channels and start '
            'FastChannels Player itself, using its own device control and HDMI encoder.')
    else:
        add('skip', 'External tuners', 'Off. Turn it on under External tuners to let a tuner such as '
            'APITuner use FastChannels Player.')

    failed = sum(check['status'] == 'fail' for check in checks)
    warned = sum(check['status'] == 'warn' for check in checks)
    overall = 'fail' if failed else ('warn' if warned else 'ok')
    label = {'ok': 'READY', 'warn': 'NEEDS ATTENTION', 'fail': 'NOT READY'}[overall]
    report = ['FastChannels Bridge Healthcheck', f'Overall: {label}', '']
    for check in checks:
        marker = {'ok': 'PASS', 'warn': 'WARN', 'fail': 'FAIL', 'skip': 'SKIP', 'info': 'INFO'}[check['status']]
        report.append(f'[{marker}] {check["name"]}: {check["detail"]}')
        if check['fix']:
            report.append(f'  Next step: {check["fix"]}')
    return jsonify({
        'overall': overall,
        'overall_label': label,
        'checks': checks,
        'summary': {'ok': sum(check['status'] == 'ok' for check in checks), 'warn': warned,
                    'fail': failed, 'skip': sum(check['status'] == 'skip' for check in checks)},
        'forum_report': '\n'.join(report),
    })


@settings_bp.route('/settings/fc-player/install', methods=['POST'])
def install_fc_player():
    """adb-installs the bundled FastChannels Player release APK onto the configured
    device — no manual sideload step. Live-verified 2026-08-25: works on a device
    that's never had "Apps from Unknown Sources" touched, since adb install goes
    through the privileged shell/package-manager path, not the tap-to-install UI flow
    that setting actually gates."""
    from .. import fc_player_bridge
    address = AppSettings.get().effective_fc_player_bridge_adb_address()
    if not address:
        return jsonify({'ok': False, 'message': 'Set a device IP first.'}), 400
    apk_path = fc_player_bridge.bundled_apk_path()
    if not apk_path:
        return jsonify({
            'ok': False,
            'message': 'No FastChannels Player release is bundled in this build.',
        }), 400
    ok, message = fc_player_bridge.install_app(apk_path)
    return jsonify({'ok': ok, 'message': message})


@settings_bp.route('/settings/fc-player/devices', methods=['GET'])
def list_fc_player_devices():
    """Every known FastChannels Player device (no adb yet — see /devices/probe)."""
    from .. import bridge_devices, fc_player_bridge
    devices, ah4c_error = bridge_devices.known_devices()
    bundled_version, _ = fc_player_bridge.bundled_player_version()
    return jsonify({
        'ok': True,
        'devices': devices,
        'ah4c_error': ah4c_error,
        'bundled_version': bundled_version,
    })


@settings_bp.route('/settings/fc-player/devices/probe', methods=['POST'])
def probe_fc_player_device():
    """Live adb status for one device; the page probes each device in parallel.
    `reconnect` is the card's Request approval / Try connecting button."""
    from .. import bridge_devices
    data = request.get_json(silent=True) or {}
    address = bridge_devices.normalize_address(data.get('address'))
    if not address:
        return jsonify({'ok': False, 'message': 'Invalid device address.'}), 400
    reconnect = bool(data.get('reconnect')) and bridge_devices.is_known(address)
    return jsonify({'ok': True, 'device': bridge_devices.probe(address, reconnect=reconnect)})


@settings_bp.route('/settings/fc-player/devices', methods=['POST'])
def save_fc_player_device():
    """Add a device by hand, or rename a known one."""
    from .. import bridge_devices
    data = request.get_json(silent=True) or {}
    address = bridge_devices.normalize_address(data.get('address'))
    if not address:
        return jsonify({'ok': False, 'message': 'Enter an IP address or hostname (optionally :port).'}), 400
    bridge_devices.save_label(address, data.get('label'), manual=bool(data.get('add')))
    return jsonify({'ok': True, 'address': address})


@settings_bp.route('/settings/fc-player/devices/forget', methods=['POST'])
def forget_fc_player_device():
    """Drop a remembered device. Devices named by settings or ah4c stay listed."""
    from .. import bridge_devices
    address = bridge_devices.normalize_address((request.get_json(silent=True) or {}).get('address'))
    if not address or not bridge_devices.forget(address):
        return jsonify({'ok': False, 'message': 'That device is not remembered.'}), 404
    return jsonify({'ok': True})


@settings_bp.route('/settings/fc-player/devices/install', methods=['POST'])
def install_fc_player_on_device():
    """Install/update the bundled FastChannels Player on one known device.

    `adb install -r` kills the running app, so a device that is actively playing
    (an ah4c tuner mid-recording, say) is refused with busy=True unless the
    caller confirms with force=true."""
    from .. import bridge_devices, fc_player_bridge
    data = request.get_json(silent=True) or {}
    address = bridge_devices.normalize_address(data.get('address'))
    if not address or not bridge_devices.is_known(address):
        return jsonify({'ok': False, 'message': 'Unknown device.'}), 404
    apk_path = fc_player_bridge.bundled_apk_path()
    if not apk_path:
        return jsonify({
            'ok': False,
            'message': 'No FastChannels Player release is bundled in this build.',
        }), 400
    if not data.get('force'):
        status = bridge_devices.probe(address)
        if status.get('player_playing'):
            what = status.get('now_playing') or 'a channel'
            return jsonify({
                'ok': False,
                'busy': True,
                'message': f'This device is playing {what} right now. Updating stops playback '
                           '(and any recording using it).',
            }), 409
    ok, message = fc_player_bridge.install_app(apk_path, address=address)
    return jsonify({'ok': ok, 'message': message})


@settings_bp.route('/settings/fc-player/device-logs', methods=['GET'])
def download_fc_player_device_logs():
    """A device's crash report as a text file."""
    from .. import bridge_devices, fc_player_bridge
    address = bridge_devices.normalize_address(request.args.get('address'))
    if not address or not bridge_devices.is_known(address):
        return jsonify({'ok': False, 'message': 'Unknown device.'}), 404
    ok, text = fc_player_bridge.device_log_report(address)
    if not ok:
        return jsonify({'ok': False, 'message': text}), 502
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d-%H%M')
    return Response(text, mimetype='text/plain', headers={
        'Content-Disposition': f'attachment; filename="fc-device-logs-{stamp}.txt"',
        'Cache-Control': 'no-store',
    })


def _device_controls_target():
    """The device a Device Controls call acts on: `address` from the query
    string or JSON body (any device the devices card lists), else the HDMI
    Capture device. Returns (address or None, error response or None)."""
    from .. import bridge_devices
    raw = request.args.get('address') or (request.get_json(silent=True) or {}).get('address')
    if not raw:
        return None, None
    address = bridge_devices.normalize_address(raw)
    if not address or not bridge_devices.is_known(address):
        return None, (jsonify({'ok': False, 'message': 'Unknown device.'}), 404)
    return address, None


def _device_settings_backup_key(address: str | None) -> str | None:
    from .. import bridge_devices
    return bridge_devices.normalize_address(address or AppSettings.get().effective_fc_player_bridge_adb_address())


def _device_settings_backups() -> dict:
    """Pre-headless power snapshots keyed by device address. Before Device
    Controls worked per device this held one bare snapshot, which belongs to
    the HDMI Capture device."""
    try:
        data = json.loads(AppSettings.get().fc_player_device_settings_backup or '')
    except (TypeError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    if {'stay_on_while_powered', 'screen_off_timeout', 'sleep_timeout'} & data.keys():
        key = _device_settings_backup_key(None)
        return {key: data} if key else {}
    return data


def _save_device_settings_backups(backups: dict) -> None:
    row = AppSettings.get()
    row.fc_player_device_settings_backup = json.dumps(backups, separators=(',', ':')) if backups else None
    db.session.commit()


def _remember_fc_player_device_settings(address: str | None, previous: dict | None) -> None:
    """Save each device's pre-headless snapshot only once, so Restore stays meaningful."""
    key = _device_settings_backup_key(address)
    if not previous or not key:
        return
    backups = _device_settings_backups()
    if key not in backups:
        backups[key] = previous
        _save_device_settings_backups(backups)


@settings_bp.route('/settings/fc-player/device-controls', methods=['GET'])
def fc_player_device_controls_status():
    """Live ADB diagnostics for the Bridge page's Device Controls modal."""
    from .. import fc_player_bridge
    address, error = _device_controls_target()
    if error:
        return error
    status = fc_player_bridge.device_controls_status(address)
    status['restore_available'] = _device_settings_backup_key(address) in _device_settings_backups()
    return jsonify(status), (200 if status.get('ok') else 400)


@settings_bp.route('/settings/fc-player/device-controls/wake', methods=['POST'])
def wake_fc_player_device():
    from .. import fc_player_bridge
    address, error = _device_controls_target()
    if error:
        return error
    ok, message = fc_player_bridge.wake_device(address)
    return jsonify({'ok': ok, 'message': message}), (200 if ok else 400)


@settings_bp.route('/settings/fc-player/device-controls/power', methods=['POST'])
def save_fc_player_device_power():
    """Apply explicit power settings, retaining the first pre-change snapshot."""
    from .. import fc_player_bridge
    address, error = _device_controls_target()
    if error:
        return error
    data = request.get_json(silent=True) or {}
    stay_awake = data.get('stay_awake')
    screen_off_timeout = data.get('screen_off_timeout')
    sleep_timeout = data.get('sleep_timeout')
    if not isinstance(stay_awake, bool):
        return jsonify({'ok': False, 'message': 'Invalid keep-awake setting.'}), 400
    ok, message, previous = fc_player_bridge.set_device_power_settings(
        stay_awake=stay_awake,
        screen_off_timeout=screen_off_timeout,
        sleep_timeout=sleep_timeout,
        address=address,
    )
    if ok:
        _remember_fc_player_device_settings(address, previous)
    return jsonify({'ok': ok, 'message': message}), (200 if ok else 400)


@settings_bp.route('/settings/fc-player/device-controls/headless', methods=['POST'])
def apply_fc_player_headless_preset():
    from .. import fc_player_bridge
    address, error = _device_controls_target()
    if error:
        return error
    ok, message, previous = fc_player_bridge.headless_power_settings(address)
    if ok:
        _remember_fc_player_device_settings(address, previous)
    return jsonify({'ok': ok, 'message': message}), (200 if ok else 400)


@settings_bp.route('/settings/fc-player/device-controls/restore', methods=['POST'])
def restore_fc_player_device_power():
    from .. import fc_player_bridge
    address, error = _device_controls_target()
    if error:
        return error
    key = _device_settings_backup_key(address)
    backups = _device_settings_backups()
    ok, message = fc_player_bridge.restore_device_power_settings(backups.get(key), address)
    if ok:
        backups.pop(key, None)
        _save_device_settings_backups(backups)
    return jsonify({'ok': ok, 'message': message}), (200 if ok else 400)


@settings_bp.route('/settings/fc-player/ah4c-scripts', methods=['GET'])
def export_ah4c_scripts():
    """Downloads a pre-configured ah4c STREAMER_APP script set (prebmitune.sh,
    bmitune.sh, stopbmitune.sh, reboot.sh) for driving FastChannels Player from
    ah4c instead of Hulu/YouTube TV/etc. — see project memory for why ah4c is a
    useful "any HDMI encoder brand" front end for the bridge.

    Takes ?url=<where this server is reachable from the ah4c host> rather than
    inferring it from this request's own Host header — the machine asking for
    this download (someone's browser) and the machine that will actually run
    these scripts (the ah4c container, often a different box entirely) aren't
    guaranteed to share a reachable address. See _normalize_server_url for what
    counts as valid input."""
    from ..ah4c_export import build_ah4c_scripts_tarball

    fastchannels_url = _normalize_server_url(request.args.get('url'))
    if not fastchannels_url:
        return jsonify({'ok': False, 'message': 'A valid FastChannels URL is required.'}), 400

    try:
        tarball = build_ah4c_scripts_tarball(fastchannels_url)
    except ValueError as e:
        return jsonify({'ok': False, 'message': str(e)}), 400
    return Response(
        tarball,
        mimetype='application/gzip',
        headers={'Content-Disposition': 'attachment; filename="fastchannels-ah4c-scripts.tar.gz"'},
    )


def _ah4c_connect_urls(data) -> tuple[str | None, str | None]:
    return (_normalize_server_url(data.get('url'), default_port=7654),
            _normalize_server_url(data.get('fastchannels_url')))


@settings_bp.route('/settings/fc-player/ah4c-connect', methods=['GET'])
def ah4c_connect_preview():
    """Read-only look at an ah4c: its settings now, what Connect would change, and
    what blocks it (missing folders, settings locked by its compose file)."""
    from .. import ah4c_connect, bridge_devices
    row = AppSettings.get()
    base, fastchannels_url = _ah4c_connect_urls(request.args)
    devices = []
    try:
        devices = [d['address'] for d in bridge_devices.known_devices()[0]]
    except Exception:  # device list is only a convenience for the form
        pass
    payload = {
        'compose': ah4c_connect.compose_snippet(row.effective_timezone_name()),
        'known_devices': devices,
    }
    if not base or not fastchannels_url:
        return jsonify({'ok': False, 'message': 'Enter the ah4c address and this FastChannels address.', **payload}), 400
    try:
        info = ah4c_connect.inspect(base, fastchannels_url, row.effective_channels_dvr_url())
    except ah4c_connect.Ah4cConnectError as e:
        return jsonify({'ok': False, 'message': e.message, **e.detail, **payload}), e.status
    return jsonify({'ok': True, 'url': base, **info, **payload})


@settings_bp.route('/settings/fc-player/ah4c-connect', methods=['POST'])
def ah4c_connect_apply():
    """Set ah4c up for FastChannels, then turn on FastChannels' own ah4c Capture
    pointing at it."""
    from .. import ah4c_connect
    data = request.get_json(force=True) or {}
    base, fastchannels_url = _ah4c_connect_urls(data)
    if not base or not fastchannels_url:
        return jsonify({'ok': False, 'message': 'Enter the ah4c address and this FastChannels address.'}), 400
    tuners = data.get('tuners')
    if tuners is not None and (not isinstance(tuners, list) or not all(isinstance(t, dict) for t in tuners)):
        return jsonify({'ok': False, 'message': 'tuners must be a list.'}), 400
    row = AppSettings.get()
    try:
        result = ah4c_connect.apply(base, fastchannels_url, row.effective_channels_dvr_url(),
                                    tuners, bool(data.get('allow_streamer_switch')),
                                    bool(data.get('clear_tuners')),
                                    {k: v for k, v in (data.get('addresses') or {}).items()
                                     if k in ah4c_connect.ADDRESS_KEYS and isinstance(v, str)}
                                    if isinstance(data.get('addresses'), dict) else None)
    except ah4c_connect.Ah4cConnectError as e:
        return jsonify({'ok': False, 'message': e.message, **e.detail}), e.status

    if not result['capture_ready']:
        # Either ah4c isn't on the FastChannels scripts (typically STREAMER_APP pinned
        # to another app in its compose file), or it saved them but hasn't restarted
        # into them (busy, failed, didn't come back). Turning ah4c Capture on here
        # would route channels to tunes that can't work yet. Running Connect again
        # after ah4c restarts finds nothing to change and turns Capture on.
        return jsonify({'ok': True, 'url': base, 'capture_enabled': False, **result})

    # ah4c is running the FastChannels scripts now.
    hardware_capture_was_active = fc_player_bridge.hardware_bridge_active(row)
    row.fc_player_bridge_ah4c_url = base
    row.fc_player_bridge_ah4c_enabled = True
    row.fc_player_bridge_enabled = True
    if hardware_capture_was_active != fc_player_bridge.hardware_bridge_active(row):
        _reconcile_drm_bridge_mode()
    db.session.commit()
    _invalidate_and_refresh_xml()
    return jsonify({'ok': True, 'url': base, 'capture_enabled': True, **result})


@settings_bp.route('/settings/fc-player/ah4c-tuners', methods=['POST'])
def check_ah4c_tuners():
    """Cross-checks ah4c's configured TUNERn_IP list (from its own GET /api/status)
    against what this FastChannels container can reach and is adb-authorized for.
    ah4c and FastChannels are separate adb clients with separate keys, so a tuner
    ah4c is fine with can still show up unauthorized here."""
    from .. import fc_player_bridge
    try:
        tuners = fc_player_bridge.verify_ah4c_tuners()
    except fc_player_bridge.FcPlayerNotConfigured:
        return jsonify({'ok': False, 'message': 'Save an ah4c server URL first.'}), 400
    except ValueError:
        return jsonify({
            'ok': False,
            'message': "ah4c's /api/status didn't return valid JSON — double-check the server URL.",
        }), 502
    except _req.RequestException as e:
        return jsonify({'ok': False, 'message': f"Couldn't reach ah4c at that URL: {e}"}), 502

    if not tuners:
        return jsonify({
            'ok': True,
            'tuners': [],
            'message': 'ah4c reports no configured tuners (no TUNERn_IP values).',
        })
    return jsonify({'ok': True, 'tuners': tuners})


@settings_bp.route('/settings/fc-player/ah4c-activity', methods=['GET'])
def get_ah4c_activity():
    """Read-only activity summary for the ah4c Bridge card; no ADB probes."""
    try:
        return jsonify({'ok': True, **fc_player_bridge.ah4c_activity()})
    except fc_player_bridge.FcPlayerNotConfigured:
        # Not an error: the Bridge page polls this even with ah4c never set up,
        # and only successful responses are kept out of the access log.
        return jsonify({'ok': False, 'message': 'Save an ah4c server URL to see activity.'})
    except (ValueError, TypeError):
        return jsonify({'ok': False, 'message': 'ah4c returned invalid status data.'}), 502
    except _req.RequestException:
        return jsonify({'ok': False, 'message': 'Could not reach ah4c. Check its server URL and availability.'}), 502


@settings_bp.route('/settings/fc-player/ah4c-tuner/<int:index>/<action>', methods=['POST'])
def ah4c_tuner_action(index, action):
    """Release or power cycle one ah4c tuner, through ah4c's own API."""
    actions = {
        'release': fc_player_bridge.release_ah4c_tuner,
        'powercycle': fc_player_bridge.powercycle_ah4c_tuner,
    }
    if action not in actions or index < 0:
        return jsonify({'ok': False, 'message': 'Unknown tuner action.'}), 404
    try:
        ok, message = actions[action](index)
    except fc_player_bridge.FcPlayerNotConfigured:
        return jsonify({'ok': False, 'message': 'Save an ah4c server URL first.'}), 400
    except _req.RequestException:
        return jsonify({'ok': False, 'message': 'Could not reach ah4c. Check its server URL and availability.'}), 502
    return jsonify({'ok': ok, 'message': message})


@settings_bp.route('/settings/fc-player/ah4c-captions', methods=['GET', 'POST'])
def ah4c_player_captions():
    """ah4c's "Use FastChannels Player captions" switch (a CC track made from the
    player's captions). Read from and written to ah4c itself; FastChannels keeps no
    copy, so the card always shows what ah4c has."""
    try:
        if request.method == 'POST':
            data = request.get_json(force=True) or {}
            if not isinstance(data.get('enabled'), bool):
                return jsonify({'ok': False, 'message': 'enabled must be true or false.'}), 400
            state = fc_player_bridge.set_ah4c_player_captions(data['enabled'])
        else:
            state = fc_player_bridge.ah4c_player_captions()
    except fc_player_bridge.FcPlayerNotConfigured:
        return jsonify({'ok': False, 'message': 'Save an ah4c server URL first.'})
    except ValueError as e:
        return jsonify({'ok': False, 'message': str(e) or 'ah4c returned invalid captions data.'}), 502
    except _req.RequestException:
        return jsonify({'ok': False, 'message': 'Could not reach ah4c. Check its server URL and availability.'}), 502
    return jsonify({'ok': True, **state})


@settings_bp.route('/settings/adbtuner/setup', methods=['POST'])
def adbtuner_setup():
    """Install the FastChannels Player configuration in ADBTuner and create (or
    update) the passthrough list that polls our bridge playlist (app/adbtuner.py).
    Safe to run again: it replaces the configuration and keeps the list's id."""
    from .. import adbtuner
    data = request.get_json(force=True) or {}
    fastchannels_url = _normalize_server_url(data.get('fastchannels_url'))
    row = AppSettings.get()
    if not row.adbtuner_enabled:
        return jsonify({'ok': False, 'message': 'Turn ADBTuner on first.'}), 400
    if not (row.adbtuner_url or '').strip():
        return jsonify({'ok': False, 'message': 'Save the ADBTuner URL first.'}), 400
    if not fastchannels_url:
        return jsonify({'ok': False, 'message': 'Enter the FastChannels address ADBTuner should use.'}), 400
    hardware_capture_was_active = fc_player_bridge.hardware_bridge_active(row)
    # ADBTuner fetches the bridge playlist while the list is created, and that
    # playlist only exists with hardware capture on (turning the method on did that).
    row.fc_player_bridge_enabled = True
    db.session.commit()
    try:
        result = adbtuner.set_up(row, fastchannels_url)
    except adbtuner.AdbtunerError as e:
        return jsonify({'ok': False, 'message': str(e)}), 502
    row = AppSettings.get()
    if hardware_capture_was_active != fc_player_bridge.hardware_bridge_active(row):
        _reconcile_drm_bridge_mode()
        db.session.commit()
    _invalidate_and_refresh_xml()
    return jsonify({'ok': True, **result})


@settings_bp.route('/settings/adbtuner/status', methods=['GET'])
def adbtuner_status():
    """ADBTuner's tuners and our passthrough list, for the Bridge card."""
    from .. import adbtuner
    row = AppSettings.get()
    if not (row.adbtuner_url or '').strip():
        # Not an error: the card asks before a URL is saved.
        return jsonify({'ok': False, 'message': 'Save the ADBTuner URL to see its tuners.'})
    try:
        return jsonify({'ok': True, **adbtuner.status(row)})
    except adbtuner.AdbtunerError as e:
        return jsonify({'ok': False, 'message': str(e)}), 502


@settings_bp.route('/fc-player/heartbeat', methods=['POST'])
def fc_player_heartbeat():
    """Periodic "still watching" ping from the /watch page for a channel that fell
    through to the fc-player bridge path (app/templates/watch.html). Channels DVR's
    own activity polling has zero visibility into someone watching through our own
    browser page instead of through Channels DVR, so this is the idle-stop
    watchdog's other signal — see fc_player_bridge.note_web_heartbeat. Always
    best-effort and cheap: no-ops safely whether or not idle-stop is even enabled,
    so the /watch page never needs to know that detail."""
    from .. import fc_player_bridge
    data = request.get_json(silent=True) or {}
    source = (data.get('source') or '').strip()
    channel_id = (data.get('channel_id') or '').strip()
    if source and channel_id:
        fc_player_bridge.note_web_heartbeat(f'{source}:{channel_id}')
    return ('', 204)


_ADMIN_PASSWORD_MIN_LEN = 8


def _admin_login_state(row: AppSettings) -> dict:
    from .. import admin_auth
    return {
        'enabled': bool((row.admin_password_hash or '').strip()),
        'username': (row.admin_username or '').strip(),
        'env_disabled': admin_auth.env_disabled(),
    }


@settings_bp.route('/settings/admin-login', methods=['GET', 'POST', 'DELETE'])
def admin_login_settings():
    """Admin UI login (app/admin_auth.py). POST {username, password} turns it on or
    changes it; DELETE turns it off. Reaching this at all already took a signed-in
    session (or no login configured yet)."""
    from werkzeug.security import generate_password_hash
    from .. import admin_auth
    row = AppSettings.get()
    if request.method == 'POST':
        data = request.get_json(silent=True) or {}
        username = (data.get('username') or '').strip()
        password = data.get('password') or ''
        if not username:
            return jsonify({'error': 'Enter a username.'}), 422
        if len(username) > 64 or any(c.isspace() for c in username):
            return jsonify({'error': 'Username can’t contain spaces or be longer than 64 characters.'}), 422
        if len(password) < _ADMIN_PASSWORD_MIN_LEN:
            return jsonify({'error': f'Password must be at least {_ADMIN_PASSWORD_MIN_LEN} characters.'}), 422
        row.admin_username = username
        row.admin_password_hash = generate_password_hash(password)
        db.session.commit()
        # Keep this browser signed in; every other session is signed out because
        # its token was derived from the old hash.
        admin_auth.sign_in(row.admin_password_hash)
        logger.info('[admin-auth] admin login set for user %r', username)
    elif request.method == 'DELETE':
        row.admin_password_hash = None
        db.session.commit()
        logger.info('[admin-auth] admin login turned off')
    return jsonify(_admin_login_state(row))


@settings_bp.route('/settings/gracenote-auto-clear', methods=['POST'])
def gracenote_auto_clear():
    """Disable auto-fill and clear all auto-assigned Gracenote IDs."""
    from .tasks import trigger_gracenote_auto_clear
    row = AppSettings.get()
    row.gracenote_auto_fill = False
    db.session.commit()
    trigger_gracenote_auto_clear()
    return jsonify({'status': 'queued'})


@settings_bp.route('/settings/gracenote-clear-all', methods=['POST'])
def gracenote_clear_all():
    """Disable auto-fill, clear ALL Gracenote IDs, and set all channels to mode='off'."""
    from .tasks import trigger_gracenote_clear_all
    row = AppSettings.get()
    row.gracenote_auto_fill = False
    db.session.commit()
    trigger_gracenote_clear_all()
    return jsonify({'status': 'queued'})


@settings_bp.route('/settings/backup-db')
def backup_db():
    """Download a gzip-compressed copy of the live SQLite database."""
    import gzip, tempfile, os as _os, sqlite3 as _sqlite3
    db_path = '/data/fastchannels.db'
    if not _os.path.exists(db_path):
        return jsonify({'error': 'Database file not found.'}), 404
    tmp_db  = tempfile.NamedTemporaryFile(suffix='.db',    delete=False)
    tmp_gz  = tempfile.NamedTemporaryFile(suffix='.db.gz', delete=False)
    tmp_db.close(); tmp_gz.close()
    try:
        # SQLite online backup — safe while DB is live
        src = _sqlite3.connect(db_path)
        dst = _sqlite3.connect(tmp_db.name)
        src.backup(dst)
        src.close(); dst.close()
        # Compress
        with open(tmp_db.name, 'rb') as f_in, gzip.open(tmp_gz.name, 'wb', compresslevel=6) as f_out:
            f_out.write(f_in.read())
        ts = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
        filename = f'fastchannels_backup_{ts}.db.gz'
        return current_app.response_class(
            open(tmp_gz.name, 'rb').read(),
            mimetype='application/gzip',
            headers={'Content-Disposition': f'attachment; filename="{filename}"'},
        )
    finally:
        _os.unlink(tmp_db.name)
        _os.unlink(tmp_gz.name)


@settings_bp.route('/settings/restore-db', methods=['POST'])
def restore_db():
    """Accept a .db or .db.gz upload and atomically replace the live database."""
    import gzip as _gzip

    f = request.files.get('db_file')
    if not f:
        return jsonify({'error': 'No file uploaded.'}), 400

    filename = f.filename or ''
    _MAX_DB_SIZE = 200 * 1024 * 1024  # 200 MB
    data = f.read(_MAX_DB_SIZE + 1)
    if len(data) > _MAX_DB_SIZE:
        return jsonify({'error': 'Upload too large — 200 MB maximum.'}), 413

    if filename.lower().endswith('.gz'):
        try:
            data = _gzip.decompress(data)
        except Exception:
            return jsonify({'error': 'Could not decompress .gz file — is it a valid gzip archive?'}), 400

    ok, err = _write_db_and_reload(data)
    if not ok:
        return jsonify({'error': err}), 500
    return jsonify({'status': 'ok'})


def _write_db_and_reload(data: bytes):
    """Validate SQLite bytes, atomically swap them into the live DB, drop stale
    WAL/SHM, and SIGHUP gunicorn so workers reopen fresh connections.

    Returns (ok: bool, error_message: str | None). Shared by the upload-restore
    and on-disk-backup-restore endpoints.
    """
    import signal as _signal
    import tempfile
    from ..schema import prepare_restored_database

    SQLITE_MAGIC = b'SQLite format 3\x00'
    if not data.startswith(SQLITE_MAGIC):
        return False, 'File does not appear to be a valid SQLite database.'

    db_path  = '/data/fastchannels.db'
    tmp = tempfile.NamedTemporaryFile(prefix='fastchannels_restore_', suffix='.db', dir='/data', delete=False)
    tmp_path = tmp.name
    tmp.close()
    try:
        # NamedTemporaryFile creates 0600, and os.replace keeps it: carry the live
        # file's mode over so host-side readers of /data keep access after a restore.
        try:
            _os.chmod(tmp_path, _os.stat(db_path).st_mode & 0o7777)
        except OSError:
            _os.chmod(tmp_path, 0o644)
        with open(tmp_path, 'wb') as fp:
            fp.write(data)
        prepare_restored_database(tmp_path)
        # Atomically replace the live DB first, then remove stale WAL/SHM so new
        # connections get a clean WAL rather than replaying the old one.
        _os.replace(tmp_path, db_path)
        for ext in ('-wal', '-shm'):
            stale = db_path + ext
            if _os.path.exists(stale):
                try:
                    _os.unlink(stale)
                except OSError:
                    pass
    except Exception as exc:
        return False, f'Failed to restore database: {exc}'
    finally:
        for path in (tmp_path, tmp_path + '-wal', tmp_path + '-shm'):
            try:
                _os.unlink(path)
            except OSError:
                pass

    # Gracefully reload gunicorn workers so they open fresh connections to the new DB
    try:
        _os.kill(_os.getppid(), _signal.SIGHUP)
    except Exception:
        pass

    return True, None


# Directory of nightly on-disk DB backups written by app.worker._rq_db_backup.
_LOCAL_BACKUP_DIR = '/data/backups'


@settings_bp.route('/settings/local-backups')
def list_local_backups():
    """List the nightly on-disk DB backups in /data/backups, newest first."""
    import glob as _glob

    out = []
    try:
        for path in _glob.glob(_os.path.join(_LOCAL_BACKUP_DIR, 'fastchannels_backup_*.db.gz')):
            try:
                st = _os.stat(path)
            except OSError:
                continue
            out.append({
                'name':  _os.path.basename(path),
                'size':  st.st_size,
                'mtime': st.st_mtime,
            })
    except Exception:
        pass
    out.sort(key=lambda b: b['name'], reverse=True)
    return jsonify({'backups': out})


@settings_bp.route('/settings/restore-local-backup', methods=['POST'])
def restore_local_backup():
    """Restore the live DB from one of the on-disk nightly backups."""
    import gzip as _gzip

    payload = request.get_json(silent=True) or {}
    name = (payload.get('name') or '').strip()
    if not name:
        return jsonify({'error': 'No backup specified.'}), 400
    # Guard against path traversal — basename only, and must match the expected shape.
    if (name != _os.path.basename(name)
            or not name.startswith('fastchannels_backup_')
            or not name.endswith('.db.gz')):
        return jsonify({'error': 'Invalid backup name.'}), 400

    path = _os.path.join(_LOCAL_BACKUP_DIR, name)
    if not _os.path.isfile(path):
        return jsonify({'error': 'Backup not found.'}), 404

    try:
        with _gzip.open(path, 'rb') as fp:
            data = fp.read()
    except Exception:
        return jsonify({'error': 'Could not read backup archive — it may be corrupt.'}), 400

    ok, err = _write_db_and_reload(data)
    if not ok:
        return jsonify({'error': err}), 500
    return jsonify({'status': 'ok'})
