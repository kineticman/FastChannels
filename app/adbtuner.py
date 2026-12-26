"""ADBTuner (issue #120) as a FastChannels Player capture method.

ADBTuner manages Android TV / Fire TV devices and HDMI encoders, like ah4c. It
plays bridge channels through a "passthrough list": a playlist URL it polls and
re-serves at /stream/passthrough/<list_id>/<key>. On a tune it reserves a free
encoder, runs our configuration's tune commands and relays the encoder:

  1. GET <the channel's URL from our playlist>?adb=<device>&via=adbtuner, which is
     play_fc_player_bridge: FastChannels starts the Player on that device;
  2. WAIT_FOR_FOCUS until com.fastchannels.player is in front;
  3. after the tune, warm-stop the Player and go home.

So FastChannels never talks to ADBTuner while tuning. This module only sets
ADBTuner up through its REST API (/api/v1, x-api-key when its authentication is
on): the configuration above, the passthrough list, and a read of its tuners
and what each is doing (its tune activity, which covers ADBTuner's own
channels too, not only ours).

The key for a passthrough channel is its playlist entry's channel-id attribute
(ADBTuner falls back to tvg-id, then the URL). Our bridge playlists write
channel-id="<_tvg_id(ch)>", so FastChannels can build each channel's ADBTuner
URL itself: see stream_url().
"""
from __future__ import annotations

import logging
import time
from urllib.parse import quote

import requests

from .fc_player_bridge import PLAYER_PACKAGE

logger = logging.getLogger(__name__)

# Fixed, so re-running Set up updates the same configuration in place (ADBTuner's
# import replaces a user configuration with the same uuid) instead of adding one.
CONFIGURATION_UUID = 'fa57c4a1-0000-4000-8000-fc0000000120'
CONFIGURATION_NAME = 'FastChannels Player'
LIST_NAME = 'FastChannels Bridge'
# The bridge playlist ADBTuner polls: every bridge channel, both guide types, at
# its /play/fc-player/... URL (app/routes/output.py m3u_fc_player_adbtuner_source).
SOURCE_PLAYLIST_PATH = '/m3u/fc-player/adbtuner-source'

_TIMEOUT = 15
# Creating the list makes ADBTuner fetch our playlist before it answers.
_LIST_TIMEOUT = 60


class AdbtunerError(Exception):
    """A user-facing reason an ADBTuner request failed."""


def configuration() -> dict:
    """ADBTuner configuration that tunes through play_fc_player_bridge.

    ?adb= gets the tuner's bare IP; FastChannels adds adb's default port (a tuner
    stored as ip:port would otherwise end up as ip:port:5555). via=adbtuner keeps
    these tunes out of the ah4c script-version tracking."""
    return {
        'uuid': CONFIGURATION_UUID,
        'name': CONFIGURATION_NAME,
        'description': 'Plays FastChannels bridge channels in FastChannels Player. '
                       'Installed by FastChannels (Bridge > ADBTuner > Set up); '
                       'running Set up again replaces it.',
        'author': 'FastChannels',
        'version': '1',
        'global_options': {
            'wait_for_video_playback_detection': True,
            'use_fixed_delay': False,
        },
        'pre_tune_commands': [],
        'tune_commands': [
            {'HTTP': {
                'method': 'GET',
                'action': '||TARGET_URL_OR_IDENTIFIER||?adb=||TARGET_DEVICE_IP_ADDRESS||&via=adbtuner',
                'timeout': 30,
            }},
            {'WAIT_FOR_FOCUS': {'package_name': '||TARGET_PACKAGE_NAME||'}},
        ],
        'tune_match_text_commands': [],
        'post_playback_start_commands': [],
        'post_tune_commands': [
            f'am start -n {PLAYER_PACKAGE}/.PlaybackActivity --es command warm_stop',
            'input keyevent KEYCODE_HOME',
        ],
        'timed_keep_active_commands': [],
    }


def stream_url(adbtuner_url: str, list_id: int, key: str) -> str:
    """ADBTuner's URL for one passthrough channel (its PassthroughChannel.stream_path)."""
    return f"{adbtuner_url.rstrip('/')}/stream/passthrough/{int(list_id)}/{quote(key, safe='')}"


class Client:
    def __init__(self, base_url: str, api_key: str | None = None):
        self.base_url = (base_url or '').strip().rstrip('/')
        if not self.base_url:
            raise AdbtunerError('Enter the ADBTuner URL first.')
        self.headers = {'Accept': 'application/json'}
        if (api_key or '').strip():
            self.headers['x-api-key'] = api_key.strip()

    def _request(self, method: str, path: str, *, json=None, timeout=_TIMEOUT):
        url = f'{self.base_url}/api/v1/{path}'
        try:
            resp = requests.request(method, url, headers=self.headers, json=json, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as e:
            # Refused, unresolvable or silent: ADBTuner isn't running there. The
            # urllib3 retry text helps nobody, so leave it out.
            raise AdbtunerError(f"ADBTuner isn't answering at {self.base_url}. "
                                'Check that it is running and that the URL is right.') from e
        except requests.RequestException as e:
            raise AdbtunerError(f"Couldn't reach ADBTuner at {self.base_url}: {e}") from e
        if resp.status_code in (401, 403):
            raise AdbtunerError('ADBTuner refused the request. Its authentication is on: '
                                'enter its API key (ADBTuner Settings).')
        if resp.status_code >= 400:
            detail = ''
            try:
                detail = resp.json().get('detail') or ''
            except ValueError:
                pass
            raise AdbtunerError(f'ADBTuner answered {resp.status_code} for {method} /api/v1/{path}'
                                + (f': {detail}' if detail else ''))
        try:
            return resp.json()
        except ValueError as e:
            raise AdbtunerError(f"ADBTuner's answer to /api/v1/{path} wasn't JSON. "
                                'Is that the ADBTuner URL?') from e

    def health(self) -> dict:
        return self._request('GET', 'health')

    def tuners(self) -> list[dict]:
        rows = self._request('GET', 'tuners')
        return rows if isinstance(rows, list) else []

    def tuner_status(self) -> dict:
        """ADBTuner's reserved tuners, by tuner id (a string in its JSON).

        In 20260918-1 this answers 500 while a passthrough channel (every
        FastChannels tune) is on: its schema wants an integer channel_id and a
        passthrough tune's is 'passthrough:<list>:<key>'. So status() reads tunes
        from activity() and uses this only for maintenance holds."""
        body = self._request('GET', 'tuners/status')
        active = body.get('active_tuners') if isinstance(body, dict) else None
        return active if isinstance(active, dict) else {}

    def activity(self, limit: int = 50) -> list[dict]:
        """Recent tunes, newest first. A tune still on has status 'tuning' or
        'streaming' and no ended_at; ADBTuner marks rows left open by a restart
        'interrupted', so an open row is a live tune."""
        rows = self._request('GET', f'activity?limit={int(limit)}')
        return rows if isinstance(rows, list) else []

    def lists(self) -> list[dict]:
        rows = self._request('GET', 'passthrough-channel-lists')
        return rows if isinstance(rows, list) else []

    def install_configuration(self) -> dict:
        return self._request('POST', 'configurations/import',
                             json={'configurations': [configuration()], 'delete_existing': False})

    def ensure_list(self, playlist_url: str, known_id: int | None = None) -> dict:
        """Create our passthrough list, or update the one we made before.

        Found by id (from the last Set up), then by our playlist URL, then by
        name, so moving FastChannels to a new address updates the list instead
        of leaving a dead one behind. Updating keeps the id, which every ADBTuner
        stream URL contains."""
        body = {
            'name': LIST_NAME,
            'remote_url': playlist_url,
            'configuration_uuid': CONFIGURATION_UUID,
            'package_name': PLAYER_PACKAGE,
            'alternate_package_name': None,
        }
        existing = self.lists()
        match = (next((r for r in existing if known_id and r.get('id') == known_id), None)
                 or next((r for r in existing if r.get('remote_url') == playlist_url), None)
                 or next((r for r in existing if r.get('name') == LIST_NAME), None))
        if match:
            return self._request('PUT', f"passthrough-channel-lists/{int(match['id'])}",
                                 json=body, timeout=_LIST_TIMEOUT)
        return self._request('POST', 'passthrough-channel-lists', json=body, timeout=_LIST_TIMEOUT)


def client_from_settings(settings) -> Client:
    """Client for the saved URL and key, whether or not the method is on yet:
    Set up and the tuner list are used before it's turned on."""
    return Client(settings.adbtuner_url, settings.adbtuner_api_key)


def set_up(settings, fastchannels_url: str) -> dict:
    """Install the configuration and create or update the passthrough list.

    fastchannels_url is the address ADBTuner (and the devices: they fetch the
    manifest from it) use to reach FastChannels. Saves the list id to settings."""
    from .extensions import db

    fastchannels_url = (fastchannels_url or '').strip().rstrip('/')
    if not fastchannels_url.startswith(('http://', 'https://')):
        raise AdbtunerError('Enter the FastChannels address ADBTuner should use, starting with http://')
    client = client_from_settings(settings)
    client.health()
    imported = client.install_configuration()
    playlist_url = f'{fastchannels_url}{SOURCE_PLAYLIST_PATH}'
    row = client.ensure_list(playlist_url, known_id=settings.adbtuner_list_id)
    list_id = row.get('id')
    if not isinstance(list_id, int):
        raise AdbtunerError("ADBTuner didn't return the passthrough list's id.")
    settings.adbtuner_list_id = list_id
    db.session.commit()
    logger.info('[adbtuner] set up at %s: configuration %s, list %s (%s channels) -> %s',
                client.base_url, 'updated' if imported.get('updated') else 'added',
                list_id, row.get('channel_count'), playlist_url)
    return {
        'list_id': list_id,
        'channel_count': row.get('channel_count') or 0,
        'last_fetch_error': row.get('last_fetch_error'),
        'configuration': 'updated' if imported.get('updated') else 'added',
        'playlist_url': playlist_url,
    }


def unreachable_tuners(settings, base_url: str) -> list[dict]:
    """ADBTuner's devices that can't open base_url, as {'name', 'reason'}. Devices
    FastChannels can't ask (no adb approval) are left out: nothing is known about them."""
    from concurrent.futures import ThreadPoolExecutor
    from . import stick_network
    from .bridge_devices import normalize_address
    from .fc_player_bridge import _device_connected

    def probe(tuner):
        address = normalize_address(tuner.get('device_ip_address'))
        if not address or not _device_connected(address)[0]:
            return None
        reachable, reason = stick_network.check(address, base_url)
        if reachable is not False:
            return None
        return {'name': tuner.get('name') or address, 'reason': reason}

    tuners = client_from_settings(settings).tuners()
    if not tuners:
        return []
    with ThreadPoolExecutor(max_workers=min(8, len(tuners))) as pool:
        return [row for row in pool.map(probe, tuners) if row]


_LIVE_TUNE_STATUSES = ('tuning', 'streaming')


def _elapsed(since) -> int | None:
    """Seconds since an ADBTuner epoch time, worked out here so the browser's
    clock doesn't matter."""
    if not isinstance(since, (int, float)):
        return None
    return max(0, int(time.time() - since))


def _tune_activity(row: dict) -> dict:
    """A tuner's live state from its open /activity row."""
    streaming = row.get('status') == 'streaming'
    since = row.get('streaming_at') if streaming else row.get('started_at')
    return {
        'state': 'watching' if streaming else 'tuning',
        'channel': row.get('channel_name') or '',
        'number': row.get('channel_number') or '',
        'provider': row.get('provider_name') or '',
        # Tunes of our passthrough list run our configuration; anything else is
        # a channel set up in ADBTuner itself.
        'fastchannels': row.get('configuration_uuid') == CONFIGURATION_UUID,
        'message': '',
        'elapsed': _elapsed(since),
    }


def _hold_activity(entry: dict, ended: set) -> dict:
    """A reserved tuner with no live tune: ADBTuner's maintenance (installed-app
    checks, remote commands), the clean-up after a tune whose activity has ended
    (stopping the Player, going home), or a tune too new to have its activity."""
    since = entry.get('lock_obtained')
    if entry.get('maintenance'):
        state = 'busy'
    elif entry.get('request_key') and entry['request_key'] in ended:
        state = 'stopping'
    else:
        state = 'starting'
    return {
        'state': state,
        'channel': entry.get('name') or '',
        'number': entry.get('number') or '',
        'provider': entry.get('provider_name') or '',
        # A passthrough tune's provider is its list's name.
        'fastchannels': entry.get('provider_name') == LIST_NAME,
        'message': entry.get('full_message') or '',
        'elapsed': _elapsed(since),
    }


def status(settings) -> dict:
    """Tuners, what each is doing, and our list as ADBTuner reports them, for the
    Bridge card. The live state is best effort: if ADBTuner's activity can't be
    read the tuners are still listed, with activity None."""
    client = client_from_settings(settings)
    rows = client.tuners()
    try:
        live, ended = {}, set()
        for row in client.activity():  # newest first: keep each tuner's latest
            if row.get('status') not in _LIVE_TUNE_STATUSES or row.get('ended_at'):
                ended.add(row.get('request_key'))
            elif row.get('tuner_id') is not None:
                live.setdefault(row['tuner_id'], row)
    except AdbtunerError as e:
        logger.debug('[adbtuner] tune activity unavailable: %s', e)
        live = None
    try:
        held = client.tuner_status() if live is not None else {}
    except AdbtunerError:
        held = {}  # expected while a passthrough tune is on (see tuner_status)

    def activity_for(tuner_id):
        if live is None:
            return None
        if tuner_id in live:
            return _tune_activity(live[tuner_id])
        entry = held.get(str(tuner_id))
        return _hold_activity(entry, ended) if entry else {'state': 'idle'}

    tuners = [{
        'id': t.get('id'),
        'name': t.get('name') or '',
        'device': t.get('device_ip_address') or '',
        'encoder': t.get('streaming_endpoint') or '',
        'priority': t.get('priority'),
        'activity': activity_for(t.get('id')),
    } for t in rows]
    tuners.sort(key=lambda t: (t['priority'] is None, t['priority'] or 0, t['name']))
    our_list = next((r for r in client.lists() if r.get('id') == settings.adbtuner_list_id), None)
    return {
        'url': client.base_url,
        'tuners': tuners,
        'in_use': None if live is None else sum(
            1 for t in tuners if t['activity'] and t['activity']['state'] != 'idle'),
        'list': ({'id': our_list.get('id'), 'channel_count': our_list.get('channel_count') or 0,
                  'last_fetch_error': our_list.get('last_fetch_error'),
                  'remote_url': our_list.get('remote_url')} if our_list else None),
        'list_missing': bool(settings.adbtuner_list_id and not our_list),
    }
