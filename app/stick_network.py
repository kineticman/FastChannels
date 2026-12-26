"""Can a bridge device (Fire TV / Android TV stick) reach FastChannels?

adb only needs FastChannels to reach the stick. Playing needs the other direction
too: FastChannels Player fetches the stream and its license from FastChannels
itself. With a firewall between two VLANs, or a server name the stick can't look
up, a tune is acknowledged, the picture stays black and nothing is logged (forum
#4583). check() tries the connection from the stick; the rest notices a tune
whose stream the stick never asked for.
"""
from __future__ import annotations

import json
import logging
import re
import time
from urllib.parse import unquote, urlsplit

logger = logging.getLogger(__name__)

# A normal tune asks for its stream within about a second; a cold stick needs a few.
_REQUEST_GRACE_S = 15
_AWAITING_KEY = 'fc:fc-player:awaiting-stream'          # hash: device address -> tune
_REQUESTED_PREFIX = 'fc:fc-player:stream-requested:'    # + path -> time of last request
_REQUESTED_TTL_S = 300
_LAST_BASE_PREFIX = 'fc:fc-player:stream-base:'         # + device address
_LAST_BASE_TTL_S = 7 * 24 * 60 * 60

_HOST_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9.\-]*$')
# nc's own wording: on its PATH since Android 11, only inside toybox on Android 9.
_FAILURES = (
    (re.compile(r'refused', re.I), 'refused'),
    (re.compile(r'time[d ]*out', re.I), 'timeout'),
    (re.compile(r'no host|no address associated|unknown host|name or service|not known', re.I), 'name'),
    (re.compile(r'unreachable|no route', re.I), 'route'),
)


def base_of(url: str) -> str:
    parts = urlsplit(url)
    return f'{parts.scheme}://{parts.netloc}'


def check(address: str, base_url: str) -> tuple[bool | None, str]:
    """(reachable, reason): opens a connection from the device to base_url's host and
    port. reachable is None when it can't be told (no nc on the device, an address it
    can't be asked about, adb trouble). The device must already be adb-connected."""
    from .fc_player_bridge import _adb_shell
    try:
        parts = urlsplit(base_url)
        host, port = parts.hostname or '', parts.port or (443 if parts.scheme == 'https' else 80)
    except ValueError:
        return None, ''
    if not _HOST_RE.match(host):
        return None, ''
    ok, output = _adb_shell(address, (
        'if command -v nc >/dev/null; then N=nc; else N="toybox nc"; fi; '
        # HEAD so a web server answers and closes at once; any answer will do.
        f'printf "HEAD / HTTP/1.0\\r\\n\\r\\n" | $N -w 4 {host} {port} 2>&1 | head -c 200; echo; echo FC_DONE'))
    if not ok or 'FC_DONE' not in output:
        return None, ''
    answer = output.split('FC_DONE')[0].strip()
    if not answer.startswith('nc:'):
        if re.search(r'not found|unknown command|usage', answer, re.I) and not answer.startswith('HTTP/'):
            return None, ''
        return True, ''
    kind = next((name for pattern, name in _FAILURES if pattern.search(answer)), None)
    if kind == 'timeout':
        return False, 'no answer. A firewall or VLAN rule may be blocking it'
    if kind == 'refused':
        return False, 'connection refused. Check the address and port'
    if kind == 'name':
        return False, f'the device can\'t look up the name {host}. Use an IP address instead'
    if kind == 'route':
        return False, 'the device has no network route to it'
    return None, ''


def last_base(address: str) -> str | None:
    """The FastChannels address the device's latest tune gave it, if recent."""
    from .fc_player_bridge import _redis
    try:
        return (_redis().get(_LAST_BASE_PREFIX + address) or b'').decode() or None
    except Exception:
        return None


def note_tune(address: str, stream_url: str, name: str, started_at: float) -> None:
    """A device was told to play stream_url. Only streams served by FastChannels count."""
    from .bridge_devices import normalize_address
    from .fc_player_bridge import _redis
    path = unquote(urlsplit(stream_url).path)
    if not path.startswith('/play/'):
        return
    address = normalize_address(address) or address
    try:
        r = _redis()
        r.hset(_AWAITING_KEY, address, json.dumps(
            {'path': path, 'base': base_of(stream_url), 'name': name, 'at': started_at}))
        r.set(_LAST_BASE_PREFIX + address, base_of(stream_url), ex=_LAST_BASE_TTL_S)
    except Exception as e:
        logger.debug('[fc-player] could not note the tune on %s: %s', address, e)


def note_stream_request(r, path: str, user_agent: str) -> None:
    """A manifest was requested. Browsers (the guide preview) are not the device."""
    if user_agent.startswith('Mozilla/') or not path.endswith(('.mpd', '.m3u8')):
        return
    try:
        r.set(_REQUESTED_PREFIX + path, time.time(), ex=_REQUESTED_TTL_S)
    except Exception:
        pass


def check_unrequested_tunes() -> None:
    """Watchdog tick: warn once about each tune whose stream the device never asked for."""
    from .fc_player_bridge import _redis
    r = _redis()
    for raw_address, raw_tune in r.hgetall(_AWAITING_KEY).items():
        address, tune = raw_address.decode(), json.loads(raw_tune)
        waited = time.time() - tune['at']
        requested = float(r.get(_REQUESTED_PREFIX + tune['path']) or 0)
        if requested < tune['at'] and waited < _REQUEST_GRACE_S:
            continue
        # A newer tune may have replaced this one since it was read.
        if r.hget(_AWAITING_KEY, address) == raw_tune:
            r.hdel(_AWAITING_KEY, address)
        # Much older entries mean this process was down, not that the device was silent.
        if requested >= tune['at'] or waited > _REQUESTED_TTL_S:
            continue
        reachable, reason = check(address, tune['base'])
        if reachable is False:
            detail = f'It can\'t reach FastChannels at {tune["base"]}: {reason}.'
        elif reachable:
            detail = f'It can reach FastChannels at {tune["base"]}, so the Player may not have started.'
        else:
            detail = f'Check that it can reach FastChannels at {tune["base"]}.'
        logger.warning('[fc-player] %s was told to play %s but never asked for the stream. %s',
                       address, tune['name'], detail)
