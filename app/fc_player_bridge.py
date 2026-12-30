"""FastChannels Player remote-play trigger — adb orchestration.

For the FastChannels-owned player app (app/fc_player/) — a single-Activity
Media3/ExoPlayer app with no UI of its own to speak of; everything is driven from
here over adb. There is no StreamVault (or any other third-party app) involved: an
earlier design routed playback through StreamVault-IPTV's own UI, but once it was
clear this device needs no on-device browsing at all, that whole integration (and
the fragility that came with it) was dropped in favor of this much smaller app.

Android has no in-process way to launch this: a plain context.startActivity() from
a background service is blocked by the background-activity-start restriction —
confirmed live 2026-08-24 — and the standard workaround (a full-screen-intent
notification) is ALSO blocked on this device by Fire OS's own notification allowlist
("AmazonNotificationService: Package ... is not in allow list"). adb-shell-privileged
launches are exempt from both restrictions, so this triggers playback via a plain
`adb shell am start -n <package>/.PlaybackActivity` with simple string/boolean extras
(no Serializable involved — PlaybackActivity reads plain Intent extras).

Live-validated 2026-08-24: real secure Widevine DASH decode (MediaTek secure hardware
decoder) via a single adb am start call, ~2s from call to first rendered frame.
"""
import json
import logging
import os
import re
import shlex
import struct
import subprocess
import time
from datetime import datetime, timedelta, timezone

import redis
import requests
from flask import current_app

from .logfile import redact
from .models import AppSettings

logger = logging.getLogger(__name__)

_ADB_TIMEOUT = 10
# Fixed — this is our own player app's package (app/fc_player/), not a setting; it never
# varies per install.
_PLAYER_COMPONENT = 'com.fastchannels.player/.PlaybackActivity'

# Where the Dockerfile bundles the latest release APK, when one exists — see its
# comment for why this is fetched from GitHub Releases at image-build time rather
# than committed to git.
_BUNDLED_APK_PATH = '/app/fc_player_release.apk'

# Android's largest accepted timeout. Together with stay_on_while_plugged_in it
# is the closest portable “never” setting for Fire TV / Android TV devices.
_NEVER_TIMEOUT_MS = 2_147_483_647


def bundled_apk_path() -> str | None:
    """The bundled release APK's path, or None if the release asset was unavailable
    when this image was built — the settings page's Install button uses this to know
    whether it has anything to install."""
    return _BUNDLED_APK_PATH if os.path.isfile(_BUNDLED_APK_PATH) else None


_bundled_version_cache: tuple[float, tuple[str | None, int | None]] | None = None


def bundled_player_version() -> tuple[str | None, int | None]:
    """(versionName, versionCode) baked into the bundled release APK, read straight
    out of its compiled AndroidManifest.xml — the same fields `dumpsys package`
    exposes for an installed app, so a bundled-vs-installed comparison is apples to
    apples without needing aapt or a heavy APK-parsing dependency. Memoized by the
    APK file's mtime since it never changes without an image rebuild + restart."""
    global _bundled_version_cache
    path = bundled_apk_path()
    if not path:
        return None, None
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        return None, None
    if _bundled_version_cache and _bundled_version_cache[0] == mtime:
        return _bundled_version_cache[1]
    version = _read_apk_manifest_versions(path)
    _bundled_version_cache = (mtime, version)
    return version


def _bundled_update_status(installed_version_code: int | None) -> dict:
    """Compares an installed player's versionCode against the bundled release APK's,
    for the Device Controls modal and ah4c tuner table. versionCode (a plain,
    strictly-increasing int) is used rather than versionName so ordering is never
    ambiguous the way comparing "5.10.0" against "5.2.0" as strings would be."""
    bundled_name, bundled_code = bundled_player_version()
    update_available = None
    if installed_version_code is not None and bundled_code is not None:
        update_available = installed_version_code < bundled_code
    return {
        'bundled_version': bundled_name,
        'bundled_version_code': bundled_code,
        'update_available': update_available,
    }


def _read_apk_manifest_versions(apk_path: str) -> tuple[str | None, int | None]:
    import zipfile
    try:
        with zipfile.ZipFile(apk_path) as zf:
            manifest = zf.read('AndroidManifest.xml')
    except Exception:
        return None, None
    try:
        return _parse_axml_manifest_versions(manifest)
    except Exception:
        logger.exception('Failed to parse bundled fc-player AndroidManifest.xml')
        return None, None


def _axml_read_utf16_string(data: bytes, pos: int) -> tuple[str, int]:
    length = struct.unpack_from('<H', data, pos)[0]
    if length & 0x8000:
        low = struct.unpack_from('<H', data, pos + 2)[0]
        length = ((length & 0x7FFF) << 16) | low
        pos += 4
    else:
        pos += 2
    raw = data[pos:pos + length * 2]
    return raw.decode('utf-16-le', 'replace'), pos + length * 2 + 2


def _axml_read_utf8_string(data: bytes, pos: int) -> tuple[str, int]:
    # Skip the UTF-16 character-length prefix (1-2 bytes), then read the UTF-8 byte length.
    def _read_len(p: int) -> tuple[int, int]:
        n = data[p]
        if n & 0x80:
            return ((n & 0x7F) << 8) | data[p + 1], p + 2
        return n, p + 1
    _, pos = _read_len(pos)
    byte_len, pos = _read_len(pos)
    raw = data[pos:pos + byte_len]
    return raw.decode('utf-8', 'replace'), pos + byte_len + 1


def _axml_parse_string_pool(data: bytes, chunk_start: int) -> list[str]:
    string_count, _style_count, flags, strings_start, _styles_start = struct.unpack_from(
        '<IIIII', data, chunk_start + 8,
    )
    is_utf8 = bool(flags & 0x100)
    offsets = struct.unpack_from(f'<{string_count}I', data, chunk_start + 28)
    pool_start = chunk_start + strings_start
    strings = []
    for rel in offsets:
        text, _ = (_axml_read_utf8_string if is_utf8 else _axml_read_utf16_string)(data, pool_start + rel)
        strings.append(text)
    return strings


def _parse_axml_manifest_versions(data: bytes) -> tuple[str | None, int | None]:
    """Minimal Android Binary XML reader — just enough to find the <manifest> root
    element's android:versionCode / android:versionName attributes. Chunk layout
    per AOSP's ResourceTypes.h; this format has been stable since Android 1.0."""
    strings: list[str] = []
    pos = 8  # past the outer RES_XML_TYPE chunk header (type, headerSize, size)
    while pos + 8 <= len(data):
        chunk_type, _header_size, chunk_size = struct.unpack_from('<HHI', data, pos)
        if chunk_size <= 0:
            break
        if chunk_type == 0x0001:  # RES_STRING_POOL_TYPE
            strings = _axml_parse_string_pool(data, pos)
        elif chunk_type == 0x0102:  # RES_XML_START_ELEMENT_TYPE
            name_idx = struct.unpack_from('<i', data, pos + 20)[0]
            if 0 <= name_idx < len(strings) and strings[name_idx] == 'manifest':
                attr_start, attr_size, attr_count = struct.unpack_from('<HHH', data, pos + 24)
                base = pos + 16 + attr_start
                version_name = version_code = None
                for i in range(attr_count):
                    entry = base + i * attr_size
                    attr_name_idx = struct.unpack_from('<i', data, entry + 4)[0]
                    raw_value_idx = struct.unpack_from('<i', data, entry + 8)[0]
                    data_type = data[entry + 15]
                    value = struct.unpack_from('<I', data, entry + 16)[0]
                    if not (0 <= attr_name_idx < len(strings)):
                        continue
                    attr_name = strings[attr_name_idx]
                    if attr_name == 'versionCode' and data_type in (0x10, 0x11):
                        version_code = value
                    elif attr_name == 'versionName':
                        if 0 <= raw_value_idx < len(strings):
                            version_name = strings[raw_value_idx]
                        elif data_type == 0x03 and 0 <= value < len(strings):
                            version_name = strings[value]
                return version_name, version_code
        pos += chunk_size
    return None, None

# How long a bridged channel can sit with no confirmed viewer (neither Channels DVR
# activity nor a /watch heartbeat) before we stop it. Matches the old Kodi bridge's
# _ENCODER_IDLE_GRACE_S, which borrowed the same window from a mature third-party
# Channels DVR monitor's own idle-detection grace period.
_IDLE_GRACE_S = 5 * 60

# How often to retry the (heavier) DVR /devices guide-number lookup for a channel
# that hasn't resolved to any guide number yet — bounds how often that bigger call
# happens rather than letting it fire on every single watchdog tick forever.
_DVR_LOOKUP_RETRY_S = 5 * 60

_DVR_POLL_TIMEOUT = 5

# All Redis keys below exist only while idle-stop is enabled and something has been
# triggered; a disabled toggle means trigger_channel() never touches Redis at all for
# any of this, so there's zero added cost for installs that don't opt in.
_BELIEVED_ACTIVE_KEY = 'fc:fc-player:believed-active'
_BELIEVED_ACTIVE_TTL_S = 24 * 60 * 60
_CHANNEL_KEY_KEY = 'fc:fc-player:channel-key'
_TRACKED_CHANNELS_KEY = 'fc:fc-player:tracked-channels'
_DVR_LOOKUP_COOLDOWN_KEY = 'fc:fc-player:dvr-lookup-cooldown'
_IDLE_SINCE_KEY = 'fc:fc-player:idle-since'
_WEB_HEARTBEAT_PREFIX = 'fc:fc-player:web-heartbeat:'
_WEB_HEARTBEAT_TTL_S = 45

# Tracks currently-triggered channels independent of idle-stop (unlike
# _CHANNEL_KEY_KEY above, which only gets set when idle_stop_enabled()) — used solely
# to confirm a pending block-boundary retune still applies to what's actually playing
# before firing it, so tuning away to something else before the boundary hits doesn't
# yank the device back. TTL is generous (a Sling clipslist block runs up to ~2h) but
# not permanent, so a long-idle device doesn't hold stale state forever.
#
# One Redis key PER channel_key (fc:fc-player:active-channel:<channel_key>, value is
# the resolved adb address it's playing on) rather than a single shared slot — a
# single slot silently broke multi-tuner ah4c setups (confirmed 2026-09-15, not yet
# seen in the wild but expected to be common): ah4c always passes a per-tuner
# adb_address override, and the old design only tracked anything when adb_address
# was None, so with N concurrent tuners the server-side watchdog would never
# discover or schedule a retune for any of them — only the client-side Lever 2 swap
# (which never depended on this key at all) would have been protecting those
# streams. Per-channel-key entries mean N concurrent tuners each get independently
# tracked with no extra plumbing from ah4c's side — every tune already flows through
# our own /play/fc-player/... route, so we already see every (channel_key,
# adb_address) pair at trigger time.
_ACTIVE_CHANNEL_PREFIX = 'fc:fc-player:active-channel:'
_ACTIVE_DEVICE_PREFIX = 'fc:fc-player:active-device:'
_ACTIVE_CHANNEL_KEY_TTL_S = 6 * 60 * 60
# Present while the player on a Sling channel is still polling boundary-status (every
# 30 s or faster) or was tuned moments ago. The entries above can't show that another
# FastChannels server or app has taken the stick over, since nothing tells this one.
_PLAYER_CHECKIN_PREFIX = 'fc:fc-player:player-checkin:'
_PLAYER_CHECKIN_TTL_S = 90

# See sling.py resolve()'s last_schedule_next comment: the wall-clock moment a
# content block (e.g. Sling's clipslist/spanning_ads window) ends, keyed by
# channel_key. TTL is set dynamically per-boundary in note_block_boundary().
_BLOCK_BOUNDARY_PREFIX = 'fc:fc-player:block-boundary:'
# Small head start before the first verification poll — firing exactly at the
# declared boundary wastes one poll cycle for certain (schedule.qvt can't possibly
# have flipped yet at T+0), so this just skips the guaranteed-miss first attempt.
_BLOCK_BOUNDARY_INITIAL_DELAY_S = 2
# Once past the initial delay, actively poll resolve() (see _sling_block_confirmed)
# rather than guessing a fixed margin — fire the instant it confirms the new block,
# instead of always waiting the same padded amount regardless of how fast Sling's
# backend actually flips. This is what replaced the old fixed-25s-buffer design
# (2026-09-15) after measuring it wasted most of that margin on a boundary that had
# often already flipped much sooner.
_BLOCK_BOUNDARY_VERIFY_POLL_S = 1.5
# Safety ceiling, in case verification never succeeds (a resolve() failure loop,
# Sling's backend genuinely slow that day, etc.) — fire anyway once we've waited this
# long past the boundary, matching the old fixed-buffer's worst case so this redesign
# is never worse than what it replaced, only potentially much faster.
_BLOCK_BOUNDARY_VERIFY_MAX_WAIT_S = 25
_BLOCK_BOUNDARY_JOINED_MAX_WAIT_S = 120
# Marks a boundary as already handled so a re-scheduled job (or the discovery tick
# noticing the same boundary again before it's cleared) doesn't retune twice.
_BLOCK_BOUNDARY_RETUNED_PREFIX = 'fc:fc-player:block-boundary-retuned:'
# Sling's clipslist manifest URL shape: .../clipslist/<id>/<startZ>/<endZ>/spanning_ads.mpd
_SLING_CLIPSLIST_START_RE = re.compile(r'/clipslist/\d+/(\d{8}T\d{6}Z)/')

# PlaybackActivity.onPlayerError logs at ERROR under this tag (see PlaybackActivity.java)
# rather than reporting back over any network channel — there is none, everything here
# is one-way adb. check_playback_errors() tails logcat for it instead so a failed tune
# (DRM denial, entitlement rejection, decode error) shows up in FastChannels' own log
# stream without pulling logcat off the device by hand.
_PLAYBACK_ERROR_LOG_TAG = 'FCPlayer.Playback'
# onPlayerError only ever fires for errors Media3's own internal playback thread catches
# and wraps into a PlaybackException — a bug anywhere else in the app (onCreate, a
# MediaSession callback, PlayerView's surface handling) runs outside that protection and
# force-closes instead. PlaybackActivity's global UncaughtExceptionHandler (2026-09-14) logs
# those under this SEPARATE tag before chaining to the platform's own crash handling —
# separate from _PLAYBACK_ERROR_LOG_TAG deliberately: confirmed live that logging a real
# forced crash (`adb shell am crash`) under the same tag as onPlayerError made it get
# classified here as a mere "playback error" WARNING instead of an ERROR, since this
# module only had the tag to go on. _ANDROIDRUNTIME_LOG_TAG is a second, independent
# fallback — Android's own platform crash dump, which our handler chains into and which
# would still fire even for a hypothetical crash before our handler gets installed — but
# it's a shared system tag every crashing app on the device writes to, so entries under it
# are filtered to ones naming our own package before being surfaced.
_APP_CRASH_LOG_TAG = 'FCPlayer.Crash'
_ANDROIDRUNTIME_LOG_TAG = 'AndroidRuntime'
_PACKAGE_NAME = 'com.fastchannels.player'
_DEVICE_EVENTS_PREFIX = 'fc:fc-player:device-events:'
# The player's audio diagnostics (AudioDiagnostics.java), surfaced only with debug
# logging on — see check_audio_diagnostics().
_AUDIO_LOG_TAG = 'FCPlayer.Audio'
_LAST_AUDIO_LOGCAT_LINE_KEY = 'fc:fc-player:last-audio-logcat-line'


def _redis():
    return redis.from_url(current_app.config['REDIS_URL'])


def idle_stop_enabled() -> bool:
    """Whether the idle-stop watchdog should be doing anything at all. Cheap gate
    checked first everywhere below, so a disabled toggle costs nothing."""
    settings = AppSettings.get()
    return bool(settings.fc_player_bridge_idle_stop_enabled and is_configured())


# "Bridge audio" (Bridge page): what the player does with Dolby audio. 'auto' is the
# player's own choice (passthrough when the HDMI device claims to accept it); 'pcm'
# decodes on the device; 'stereo' prefers a stereo AAC track, else decodes. For HDMI
# capture cards that only handle stereo PCM.
FC_PLAYER_AUDIO_MODES = ('auto', 'pcm', 'stereo')


def audio_mode() -> str:
    """The Bridge audio setting, applied per trigger like captions_enabled()."""
    mode = AppSettings.get().fc_player_bridge_audio_mode or 'auto'
    return mode if mode in FC_PLAYER_AUDIO_MODES else 'auto'


def captions_enabled() -> bool:
    """Whether the device should render an English subtitle/CC track when the stream
    advertises one. Applied per-trigger (an Intent extra passed at am start time), not
    a live mid-stream toggle — the app has no channel to re-check settings once a
    stream is already playing."""
    return bool(AppSettings.get().fc_player_bridge_captions_enabled)


class FcPlayerNotConfigured(RuntimeError):
    """Raised when required fc_player_bridge settings aren't configured."""


def is_configured() -> bool:
    settings = AppSettings.get()
    return bool(
        settings.fc_player_bridge_enabled
        and settings.effective_fc_player_bridge_adb_address()
    )


def hdmi_capture_configured(settings=None) -> bool:
    """Whether the fixed, single-stream HDMI Capture path is usable. Its own
    toggle is folded into the effective encoder URL (None while it's off)."""
    settings = settings or AppSettings.get()
    return bool(
        settings.fc_player_bridge_enabled
        and settings.effective_fc_player_bridge_adb_address()
        and settings.effective_fc_player_bridge_encoder_url()
    )


def ah4c_capture_configured(settings=None) -> bool:
    """Whether the ah4c multi-tuner Capture path is usable. Doesn't need the saved
    device IP: ah4c's bmitune.sh passes the tuner's address on every tune (?adb=)."""
    settings = settings or AppSettings.get()
    return bool(
        settings.fc_player_bridge_enabled
        and settings.fc_player_bridge_ah4c_enabled
        and settings.effective_fc_player_bridge_ah4c_url()
    )


def adbtuner_capture_configured(settings=None) -> bool:
    """Whether the ADBTuner Capture path is usable: the method is on, and Set up
    has created the passthrough list whose id the ADBTuner playlists need. Like
    ah4c, ADBTuner passes the device's address on every tune (?adb=), so no saved
    device IP is needed."""
    settings = settings or AppSettings.get()
    return bool(
        settings.fc_player_bridge_enabled
        and settings.effective_adbtuner_url()
        and settings.adbtuner_list_id
    )


EXTERNAL_PLAYER_TOKEN_ENV = 'FC_EXTERNAL_PLAYER_TOKEN'


def external_player_token_from_env() -> str:
    return (os.environ.get(EXTERNAL_PLAYER_TOKEN_ENV) or '').strip()


def external_player_token(settings=None) -> str:
    """Bearer token for /api/external-player/v1 (app/routes/external_player.py).
    Empty means the API is off.

    Normally the Bridge page's External tuners toggle, with the token
    FastChannels generated when it was turned on. FC_EXTERNAL_PLAYER_TOKEN, when
    set, turns the API on with that token instead, for installs that keep their
    configuration in compose."""
    from_env = external_player_token_from_env()
    if from_env:
        return from_env
    settings = settings or AppSettings.get()
    if not settings.external_player_enabled:
        return ''
    return (settings.external_player_token or '').strip()


def new_external_player_token() -> str:
    import secrets
    return secrets.token_urlsafe(24)


def external_player_configured(settings=None) -> bool:
    """Whether an external tuner (APITuner) may prepare Player playback. It owns
    the device and the HDMI encoder, so no FastChannels-side capture settings
    are needed."""
    return bool(external_player_token(settings))


def hardware_capture_configured(settings=None) -> bool:
    """Whether any hardware capture path can actually accept a tune: HDMI
    Capture, ah4c or ADBTuner through our adb trigger, or an external tuner
    launching the Player itself. Counting the external tuner keeps DRM channels
    active and marked for bridge output on installs that have no adb device at all."""
    settings = settings or AppSettings.get()
    return (hdmi_capture_configured(settings) or ah4c_capture_configured(settings)
            or adbtuner_capture_configured(settings)
            or external_player_configured(settings))


def hardware_bridge_active(settings=None) -> bool:
    """Whether global Bridge mode and at least one usable hardware path are on."""
    settings = settings or AppSettings.get()
    return bool(settings.bridge_enabled and hardware_capture_configured(settings))


def hdmi_bridge_active(settings=None) -> bool:
    """Whether the global policy and fixed HDMI Capture path are both on."""
    settings = settings or AppSettings.get()
    return bool(settings.bridge_enabled and hdmi_capture_configured(settings))


def adbtuner_bridge_active(settings=None) -> bool:
    """Whether the global policy and usable ADBTuner Capture path are both on."""
    settings = settings or AppSettings.get()
    return bool(settings.bridge_enabled and adbtuner_capture_configured(settings))


def ah4c_bridge_active(settings=None) -> bool:
    """Whether the global policy and usable ah4c Capture path are both on."""
    settings = settings or AppSettings.get()
    return bool(settings.bridge_enabled and ah4c_capture_configured(settings))


def _adb_address() -> str:
    address = AppSettings.get().effective_fc_player_bridge_adb_address()
    if not address:
        raise FcPlayerNotConfigured('fc_player_bridge_adb_address is not configured')
    return address


def test_connection() -> tuple[bool, str]:
    """adb-reachability check for the settings page's Test Connection button.

    Distinguishes "device unreachable" from "reachable but the player app isn't
    installed yet" — the latter is exactly what the (not yet built) install flow
    would need to detect too.
    """
    address = _adb_address()
    try:
        subprocess.run(
            ['adb', 'connect', address],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False,
        )
        state = subprocess.run(
            ['adb', '-s', address, 'get-state'],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception as e:
        return False, f'adb error: {e}'

    if state.returncode != 0 or 'device' not in (state.stdout or ''):
        return False, ("Couldn't reach the device over adb — check the IP and that ADB "
                        "debugging is enabled (Settings > My Fire TV > Developer options).")

    try:
        packages = subprocess.run(
            ['adb', '-s', address, 'shell', 'pm', 'list', 'packages', 'com.fastchannels.player'],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception:
        return True, 'Device reachable over adb.'

    if 'com.fastchannels.player' in (packages.stdout or ''):
        return True, 'Device reachable — FastChannels Player is installed.'
    return True, 'Device reachable, but FastChannels Player is not installed yet.'


def install_app(apk_path: str, timeout: int = 90, address: str | None = None) -> tuple[bool, str]:
    """adb-installs the FastChannels Player APK onto `address`, or the configured
    HDMI Capture device when omitted.

    Works without ever touching the device's "Apps from Unknown Sources" toggle —
    that setting only gates on-device tap-to-install of a downloaded APK file (the
    package installer UI flow); `adb install` goes through the privileged shell/
    package-manager path directly and was never subject to that gate. Live-verified
    2026-08-25: installed cleanly onto a device with that toggle in its default
    (never touched) state.

    Passing `-r` (replace existing) means this also works as the update path once
    something's already installed, as long as it's signed with the same key — see
    project memory on release signing for why that matters.
    """
    address = address or _adb_address()
    try:
        subprocess.run(
            ['adb', 'connect', address],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False,
        )
        result = subprocess.run(
            ['adb', '-s', address, 'install', '-r', apk_path],
            capture_output=True, timeout=timeout, check=False, text=True,
        )
    except Exception as e:
        return False, f'adb error: {e}'

    output = ((result.stdout or '') + (result.stderr or '')).strip()
    if result.returncode == 0 and 'Success' in output:
        return True, 'Installed successfully.'
    return False, output or f'adb install failed (rc={result.returncode})'


_AH4C_STATUS_TIMEOUT = 5


def _ah4c_base_url() -> str:
    """ah4c's own base URL, from the saved setting or its env fallback — independent
    of the "Enable ah4c support" toggle, so the tuner check can run before that's
    flipped on. Raises FcPlayerNotConfigured when no URL is set anywhere."""
    settings = AppSettings.get()
    base = ((settings.fc_player_bridge_ah4c_url or '').strip()
            or (settings.env_fc_player_bridge_ah4c_url() or '')).strip().rstrip('/')
    if not base:
        raise FcPlayerNotConfigured('fc_player_bridge_ah4c_url is not configured')
    return base


def ah4c_activity() -> dict:
    """Read the small, live subset of ah4c status used by the Bridge card."""
    base = _ah4c_base_url()
    resp = requests.get(f'{base}/api/status', timeout=_AH4C_STATUS_TIMEOUT)
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, dict) or not isinstance(data.get('Tuners'), list) or not isinstance(data.get('Readers'), list):
        raise ValueError('ah4c returned an invalid status payload')

    readers = {}
    for entry in data['Readers']:
        if not isinstance(entry, dict) or not isinstance(entry.get('T'), int):
            continue
        readers.setdefault(entry['T'], []).append({
            'channel': str(entry.get('Name') or entry.get('Channel') or '')[:120],
            'elapsed': max(0, int(entry.get('Elapsed') or 0)),
        })
    power = _ah4c_powercycle_configured(base)
    tuners = []
    for index, entry in enumerate(data['Tuners']):
        if not isinstance(entry, dict):
            continue
        tuners.append({
            'index': index,
            'address': str(entry.get('Tunerip') or '')[:120],
            # ENCODERn_URL; blank for a tuner that runs a CMDn command instead.
            'encoder': str(entry.get('Url') or '')[:200],
            'active': entry.get('Active') is True,
            'readers': readers.get(index, []),
            'powercycle': index < len(power) and power[index] is True,
        })
    return {'tuners': tuners, 'status_url': f'{base}/status'}


def _ah4c_powercycle_configured(base: str) -> list:
    """ah4c's GET /api/tuners/powercycle: which tuners have a POWERCYCLEn command.
    Older ah4c has no such route; any failure means no Power cycle buttons, never a
    broken activity card."""
    try:
        resp = requests.get(f'{base}/api/tuners/powercycle', timeout=_AH4C_STATUS_TIMEOUT)
        if resp.status_code != 200:
            return []
        configured = resp.json().get('configured')
        return configured if isinstance(configured, list) else []
    except (requests.RequestException, ValueError, AttributeError):
        return []


# ah4c's POST /api/tuner/<n>/release answers: what each status means to the user.
_AH4C_RELEASE_MESSAGES = {
    'stopped': 'Stopped the tune. The tuner is free.',
    'unstuck': 'The tuner was marked busy with nothing streaming. Ran the stop script and freed it.',
    'idle': 'The tuner was already free.',
    'stopping': 'Stopped the stream; the stop script is still running. Refresh in a moment.',
    'busy': 'A tune is starting on this tuner right now. Left it alone.',
}

# ah4c lets a POWERCYCLEn command run for up to 60 s.
_AH4C_POWERCYCLE_TIMEOUT = 75


def _ah4c_tuner_post(path: str, timeout: float) -> tuple[int, dict]:
    base = _ah4c_base_url()
    resp = requests.post(f'{base}{path}', timeout=timeout)
    try:
        body = resp.json()
    except ValueError:
        body = {}
    return resp.status_code, body if isinstance(body, dict) else {}


def release_ah4c_tuner(index: int) -> tuple[bool, str]:
    """Stop whatever ah4c tuner <index> is streaming and free it (ah4c runs the
    channel's stop script). Returns (ok, message)."""
    code, body = _ah4c_tuner_post(f'/api/tuner/{int(index)}/release', 30)
    if code == 404:
        return False, 'This ah4c cannot release tuners. Update ah4c to a newer version.'
    if code != 200:
        return False, str(body.get('error') or f'ah4c answered {code}.')
    status = str(body.get('status') or '')
    return status in ('stopped', 'unstuck', 'idle'), _AH4C_RELEASE_MESSAGES.get(status, f'ah4c answered: {status or "nothing"}')


def powercycle_ah4c_tuner(index: int) -> tuple[bool, str]:
    """Run ah4c's POWERCYCLEn command for tuner <index> (a smart plug or PoE port,
    for a stick adb can't reach). Returns (ok, message)."""
    code, body = _ah4c_tuner_post(f'/api/tuner/{int(index)}/powercycle', _AH4C_POWERCYCLE_TIMEOUT)
    if code == 200:
        return True, 'Power cycled. The device takes a minute or so to start up again.'
    if code == 404:
        return False, 'This ah4c cannot power cycle tuners. Update ah4c to a newer version.'
    if body.get('unconfigured'):
        return False, 'No power cycle command is set for this tuner in ah4c.'
    return False, str(body.get('error') or f'ah4c answered {code}.')[:500]


def _ah4c_player_captions_state(data) -> dict:
    """The part of ah4c's GET/POST /api/captions answer the Bridge card shows.

    "player" is ah4c's "Use FastChannels Player captions" switch: ah4c reads the
    text FastChannels Player shows and writes it as a CC track. It is separate from
    "enabled", ah4c's own speech-to-text captions, which this never reads or sends.
    ah4c before 2026.12.14 has no "player" field, so it reports supported=False."""
    config = data.get('config') if isinstance(data, dict) else None
    if not isinstance(config, dict):
        raise ValueError('ah4c returned an invalid captions payload')
    supported = isinstance(config.get('player'), bool)
    warnings = data.get('playerWarnings') if supported else None
    return {
        'supported': supported,
        'enabled': supported and config['player'],
        'warnings': [str(w)[:300] for w in warnings if w][:16] if isinstance(warnings, list) else [],
        'captions_url': f'{_ah4c_base_url()}/captions',
    }


def ah4c_player_captions() -> dict:
    """Read ah4c's FastChannels Player captions switch."""
    base = _ah4c_base_url()
    resp = requests.get(f'{base}/api/captions', timeout=_AH4C_STATUS_TIMEOUT)
    if resp.status_code == 404:
        return {'supported': False, 'enabled': False, 'warnings': [], 'captions_url': f'{base}/captions'}
    resp.raise_for_status()
    return _ah4c_player_captions_state(resp.json())


def set_ah4c_player_captions(enabled: bool) -> dict:
    """Turn ah4c's FastChannels Player captions on or off. ah4c's POST /api/captions
    starts from its saved settings and changes only the fields sent, so speech
    captions, model and tuner selection are left as they are. Takes effect from the
    next tune, with no ah4c restart."""
    base = _ah4c_base_url()
    current = ah4c_player_captions()
    if not current['supported']:
        raise ValueError('This ah4c has no FastChannels Player captions setting. Update ah4c to 2026.12.14 or newer.')
    resp = requests.post(f'{base}/api/captions', json={'player': bool(enabled)}, timeout=_AH4C_STATUS_TIMEOUT)
    resp.raise_for_status()
    return _ah4c_player_captions_state(resp.json())


def ah4c_tuner_ips() -> list[tuple[int, str]]:
    """(tuner number, address) for each tuner device ah4c has configured (its
    TUNERn_IP values), read from ah4c's own GET /api/status JSON
    ("Tuners": [{"Tunerip": ...}, ...]).

    The number is the entry's position in that list, which is how ah4c itself
    numbers tuners in its logs (0-based, so TUNER1_IP is tuner 0); blanks and
    duplicates are dropped without renumbering the rest. The address is as ah4c
    reports it — a bare host or a host:port, whatever was put in TUNERn_IP.
    Raises FcPlayerNotConfigured if no ah4c URL is set; lets requests/JSON errors
    propagate so the caller can tell the user why it couldn't ask ah4c."""
    return [(idx, ip) for idx, ip, _url in _ah4c_tuner_entries()]


def _ah4c_tuner_entries() -> list[tuple[int, str, str]]:
    """ah4c_tuner_ips() with each tuner's ENCODERn_URL ("Url"; blank for a tuner
    that runs a CMDn command instead), so a stick can be shown beside its encoder."""
    resp = requests.get(f'{_ah4c_base_url()}/api/status', timeout=_AH4C_STATUS_TIMEOUT)
    resp.raise_for_status()
    tuners = resp.json().get('Tuners') or []
    seen: set[str] = set()
    out: list[tuple[int, str, str]] = []
    for idx, entry in enumerate(tuners):
        ip = str((entry or {}).get('Tunerip') or '').strip()
        if ip and ip not in seen:
            seen.add(ip)
            out.append((idx, ip, str((entry or {}).get('Url') or '').strip()))
    return out


def _adb_state_for(address: str, *, reconnect: bool = False) -> tuple[str, str]:
    """(state, human-readable message) for one device address, from this container's
    own adb client — connects first (same first step a real tune takes), then asks
    adb for the device state. state is one of: 'device' (reachable + this
    container's adb key is authorized), 'unauthorized', 'offline', 'unreachable'.

    reconnect=True drops any existing connection first. `adb connect` is a no-op on
    a connection adb is already holding — including an unauthorized one — and the
    device only raises its "Allow USB debugging?" prompt on a fresh connection, so
    this is the only way to bring back a prompt that was missed or dismissed."""
    try:
        if reconnect:
            subprocess.run(
                ['adb', 'disconnect', address],
                capture_output=True, timeout=_ADB_TIMEOUT, check=False,
            )
        subprocess.run(
            ['adb', 'connect', address],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False,
        )
        state = subprocess.run(
            ['adb', '-s', address, 'get-state'],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception as e:
        return 'unreachable', f'adb error: {e}'

    blob = ((state.stdout or '') + (state.stderr or '')).lower()
    if state.returncode == 0 and (state.stdout or '').strip() == 'device':
        return 'device', 'Authorized — reachable over adb from FastChannels.'
    if 'unauthorized' in blob:
        if reconnect:
            return 'unauthorized', ('Approval prompt sent. On the TV, tick "Always allow from this '
                                    'computer" and choose Allow, then use Refresh. If nothing '
                                    "appeared, wake the device and try again, or switch ADB "
                                    'Debugging off and on in its Developer Options.')
        return 'unauthorized', ("Reachable, but not approved yet. Use Request approval to put the "
                                '"Allow USB debugging?" prompt on the TV, then tick "Always allow '
                                'from this computer" and choose Allow.')
    if 'offline' in blob:
        return 'offline', 'Connected but offline — power-cycle the device or re-approve adb.'
    return 'unreachable', ("No adb connection — check the IP, that the device is powered on, and "
                           'that ADB debugging is enabled.')


def _ms_to_human(ms: int) -> str:
    if ms >= 60_000:
        return f'{ms // 60_000} min'
    if ms >= 1_000:
        return f'{ms // 1_000} s'
    return f'{ms} ms'


# A screen-off timeout stored as (near) 2^31-1 ms is Android's "Never" sentinel.
_NEVER_MS = 2_000_000_000


def _device_os_and_sleep(address: str) -> dict:
    """OS identification and auto-sleep state for one authorized device, in a
    single adb shell round-trip. Only meaningful once _adb_state_for() said
    'device' — a shell is needed. Every field degrades to None/'' on any failure
    so a probe that half-answers never breaks the row."""
    out = {
        'os_label': '',
        'is_fire_os': False,
        'sleep_disabled': None,   # True / False / None (unknown)
        'sleep_detail': '',
        'player_installed': None,  # True / False / None (unknown)
        'player_version': None,    # versionName string when installed
        'player_version_code': None,
        'bundled_version': None,
        'bundled_version_code': None,
        'update_available': None,  # True / False / None (unknown — nothing to compare against)
    }
    # One remote shell, newline-separated, in a fixed order we can index back out.
    # The player dumpsys goes last so its multi-line output cannot shift the
    # OS, sleep, and current-user fields above it.
    remote = (
        'getprop ro.build.version.release; '
        'getprop ro.product.manufacturer; '
        'getprop ro.build.version.fireos; '
        'getprop ro.build.version.name; '
        'settings get secure sleep_timeout; '
        'settings get system screen_off_timeout; '
        'am get-current-user; '
        'dumpsys package com.fastchannels.player'
    )
    try:
        res = subprocess.run(
            ['adb', '-s', address, 'shell', remote],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception:
        return out
    if res.returncode != 0:
        return out

    stdout = res.stdout or ''
    lines = [ln.strip() for ln in stdout.splitlines()]
    lines += [''] * (7 - len(lines))
    release, manufacturer, fireos, build_name, sleep_timeout, screen_off, current_user = lines[:7]
    package_info = '\n'.join(lines[7:])

    # Version metadata is device-wide and can survive a per-user uninstall.
    # Playback launches for the foreground user, so require that user's explicit
    # installed flag before showing a version as confirmation of installation.
    if 'Unable to find package' in package_info:
        out['player_installed'] = False
    elif re.fullmatch(r'[0-9]+', current_user):
        user_state = re.search(
            rf'^User {current_user}:[^\n]*\binstalled=(true|false)\b',
            package_info, re.MULTILINE,
        )
        if user_state:
            out['player_installed'] = user_state.group(1) == 'true'
            if out['player_installed']:
                version_name = re.search(r'\bversionName=(\S+)', package_info)
                version_code = re.search(r'\bversionCode=(\d+)', package_info)
                if version_code:
                    out['player_version_code'] = int(version_code.group(1))
                if version_name:
                    out['player_version'] = version_name.group(1)
                elif version_code:
                    out['player_version'] = f'code {version_code.group(1)}'
                out.update(_bundled_update_status(out['player_version_code']))
    # Missing user or installation state stays Unknown, even if a version exists.

    fire = 'amazon' in manufacturer.lower() or bool(fireos) or 'fire os' in build_name.lower()
    out['is_fire_os'] = fire
    android = f'Android {release}' if release and release.lower() != 'null' else ''
    if fire:
        if fireos and fireos.lower() != 'null':
            fire_label = f'Fire OS {fireos}'
        elif 'fire os' in build_name.lower():
            fire_label = build_name
        else:
            fire_label = 'Fire OS'
        out['os_label'] = f'{fire_label} · {android}' if android else fire_label
    else:
        out['os_label'] = android

    def _as_int(v: str) -> int | None:
        v = (v or '').strip()
        if not v or v.lower() == 'null':
            return None
        try:
            return int(v)
        except ValueError:
            return None

    st, sot = _as_int(sleep_timeout), _as_int(screen_off)

    # `secure sleep_timeout` is the Android TV inactivity-sleep timer. AOSP's
    # PowerManagerService treats any value <= 0 as "no inactivity sleep" — so
    # both 0 and -1 mean it's off (Google TV's "Put device to sleep after →
    # Never" writes -1; some devices/versions use 0 or the ~2^31 sentinel). A
    # real positive value is a live timeout. Phones/tablets don't expose this
    # setting at all (null), so there we fall back to `system
    # screen_off_timeout`, which governs the display/HDMI-output blanking.
    disabled: bool | None = None
    reason = ''
    if st is not None:
        if st <= 0 or st >= _NEVER_MS:
            disabled, reason = True, f'sleep_timeout={st}'
        else:
            disabled, reason = False, f'sleep_timeout={st} ({_ms_to_human(st)})'
    elif sot is not None:
        if sot >= _NEVER_MS:
            disabled, reason = True, f'screen_off_timeout={sot}'
        elif sot > 0:
            disabled, reason = False, f'screen_off_timeout={sot} ({_ms_to_human(sot)})'

    # Always keep the display timeout visible as secondary context — the
    # screensaver / screen-off path is separate from sleep_timeout, and a
    # running player normally holds a wake lock against it, but it's the thing
    # to check next if capture still drops with sleep_timeout already off.
    if reason and st is not None and sot is not None and 'screen_off_timeout' not in reason:
        if sot >= _NEVER_MS:
            reason += ', screen_off_timeout=never'
        elif sot > 0:
            reason += f', screen_off_timeout={_ms_to_human(sot)}'

    out['sleep_disabled'] = disabled
    if reason:
        out['sleep_detail'] = reason
    else:
        # Nothing conclusive — surface the raw values so it can be chased by hand.
        raw = [f'sleep_timeout={sleep_timeout.strip() or "?"}',
               f'screen_off_timeout={screen_off.strip() or "?"}']
        out['sleep_detail'] = ', '.join(raw)
    return out


def verify_ah4c_tuners() -> list[dict]:
    """Pairs each of ah4c's configured TUNERn_IP values with what this FastChannels
    container can actually reach and is authorized for over adb. The two run
    separate adb clients with separate keys, so a tuner ah4c is happy with can
    still be unauthorized (or unreachable) from here — that's exactly what this
    surfaces.

    For tuners that are authorized, it also reports the device OS (flagging Fire
    OS), whether auto-sleep is turned off — a stick that dozes off mid-session
    is a common ah4c-path failure, so "no signal" is easier to chase down when the
    table already says the display sleep timer is still armed — and the installed
    FastChannels Player version after confirming installation for the active
    Android user; ah4c can drive a stick that never got the player sideloaded."""
    results: list[dict] = []
    for idx, ip, encoder_url in _ah4c_tuner_entries():
        # ah4c stores TUNERn_IP as a bare host or host:port; the container's adb
        # keys are always host:5555 (see prebmitune.sh's own optional-port match).
        address = ip if ':' in ip.rsplit(']', 1)[-1] else f'{ip}:5555'
        state, message = _adb_state_for(address)
        row = {
            'index': idx,
            'tuner_ip': ip,
            'encoder_url': encoder_url,
            'adb_address': address,
            'state': state,
            'authorized': state == 'device',
            'message': message,
            'os_label': '',
            'is_fire_os': False,
            'sleep_disabled': None,
            'sleep_detail': '',
            'player_installed': None,
            'player_version': None,
            'player_version_code': None,
            'bundled_version': None,
            'bundled_version_code': None,
            'update_available': None,
        }
        if state == 'device':
            row.update(_device_os_and_sleep(address))
        results.append(row)
    # One script set serves every tuner: the same status on each row.
    from .bridge_devices import ah4c_scripts_status
    scripts = ah4c_scripts_status([r['adb_address'] for r in results])
    for row in results:
        row.update(scripts)
    return results


def _adb_shell(address: str, *command: str, timeout: int = _ADB_TIMEOUT) -> tuple[bool, str]:
    """Run a small adb shell command and return its combined text safely."""
    try:
        result = subprocess.run(
            ['adb', '-s', address, 'shell', *command],
            capture_output=True, timeout=timeout, check=False, text=True,
        )
    except Exception as e:
        return False, f'adb error: {e}'
    text = ((result.stdout or '') + (result.stderr or '')).strip()
    return result.returncode == 0, text


def _device_connected(address: str | None = None) -> tuple[bool, str, str | None]:
    """Connect to `address` (the configured HDMI Capture device when omitted)
    and return its adb address if usable."""
    if not address:
        try:
            address = _adb_address()
        except FcPlayerNotConfigured:
            return False, 'Set a Fire TV / Android TV IP address first.', None
    try:
        subprocess.run(['adb', 'connect', address], capture_output=True,
                       timeout=_ADB_TIMEOUT, check=False)
        state = subprocess.run(['adb', '-s', address, 'get-state'], capture_output=True,
                               timeout=_ADB_TIMEOUT, check=False, text=True)
    except Exception as e:
        return False, f'adb error: {e}', None
    if state.returncode != 0 or 'device' not in (state.stdout or ''):
        return False, 'Could not reach the device over adb. Check its IP and ADB authorization.', None
    return True, '', address


def _setting_number(address: str, namespace: str, name: str) -> int | None:
    ok, value = _adb_shell(address, 'settings', 'get', namespace, name)
    if not ok:
        return None
    try:
        return int(value.strip())
    except (TypeError, ValueError):
        return None


# FastChannels Player's media session PlaybackState in `dumpsys media_session`.
# Accept both PlaybackState renderings: Fire OS prints "state=3", newer AOSP
# (Google TV, onn., Chromecast) prints "state=PLAYING(3)". The optional
# "[A-Z_]+(" swallows the state-name prefix so the capture is always the int
# (3 == STATE_PLAYING).
_PLAYER_SESSION_RE = re.compile(
    r'package=com\.fastchannels\.player(?:(?!\n\s*package=).){0,1200}?'
    r'state=PlaybackState \{state=(?:[A-Z_]+\()?(\d+)', re.S,
)


# Android's DropBox entries worth reading in full. Unlike logcat, which is wiped by
# a reboot, DropBox is kept on disk, so it is what explains "the stick restarted
# during a recording".
_CRASH_DROPBOX_TAGS = (
    'SYSTEM_LAST_KMSG', 'SYSTEM_RECOVERY_KMSG', 'SYSTEM_TOMBSTONE', 'SYSTEM_RESTART', 'SYSTEM_BOOT',
    'system_server_crash', 'system_server_native_crash', 'system_server_watchdog',
    'system_server_anr', 'system_app_crash', 'system_app_native_crash',
    'data_app_crash', 'data_app_native_crash', 'data_app_anr',
)
_REPORT_SECTION_LIMIT = 150_000  # characters; keeps the newest end of long output


def device_log_report(address: str) -> tuple[bool, str]:
    """(ok, text): a crash report for one device, to attach to a support post.
    Secrets, URL paths, account ids, serial, email, IP and MAC addresses are stripped. On failure, text is
    the reason."""
    ok, message, address = _device_connected(address)
    if not ok:
        return False, message

    def _section(title: str, command: str, *, newest: bool = True) -> str:
        _, output = _adb_shell(address, command, timeout=30)
        if len(output) > _REPORT_SECTION_LIMIT:
            output = (output[-_REPORT_SECTION_LIMIT:] if newest
                      else output[:_REPORT_SECTION_LIMIT]) + '\n[trimmed]'
        return f'===== {title} =====\n{output or "(nothing)"}\n'

    sections = [
        _section('Device', 'for p in ro.product.manufacturer ro.product.model '
                           'ro.build.version.release ro.build.display.id; do '
                           'echo "$p: $(getprop $p)"; done'),
        _section('FastChannels Player', f'dumpsys package {_PACKAGE_NAME} | grep -E "version(Name|Code)"'),
        _section('Last boot reason and history',
                 'getprop sys.boot.reason; getprop persist.sys.boot.reason.history; date; uptime'),
        _section('Storage', 'df -h /data'),
        _section('Memory', 'head -n 8 /proc/meminfo'),
        # state=2 is paused, 3 playing. Only these lines: the full dump has titles from other apps.
        _section('Media sessions',
                 'dumpsys media_session | grep -E "package=|state=PlaybackState"'),
        _section('Crash history (DropBox index)', 'dumpsys dropbox | tail -n 300'),
        *(_section(f'DropBox: {tag}', f'dumpsys dropbox --print {tag}')
          for tag in _CRASH_DROPBOX_TAGS),
        _section('Logcat: crash buffer', 'logcat -d -b crash -v time'),
        _section('Logcat: FastChannels Player',
                 f'logcat -d -v time -s {_PLAYBACK_ERROR_LOG_TAG}:V {_APP_CRASH_LOG_TAG}:V '
                 f'{_AUDIO_LOG_TAG}:V {_ANDROIDRUNTIME_LOG_TAG}:E "*:S"'),
        _section('Logcat: recent errors', 'logcat -d -v time -t 2000 "*:E"'),
        # Their own sections, trimmed separately, so they can't push the playback
        # errors above out. Fire OS drops debug lines, so EventLogger mostly shows
        # up only on other Android TV devices.
        _section('Logcat: player diagnostics',
                 'logcat -d -v time -s FCPlayer.Diag:V FCPlayer.EventLogger:V "*:S"'),
        # Everything the app's process logged, so Media3 and DRM warnings are caught
        # whatever their tags. Needs the player running and Android 7+.
        _section('Logcat: player process',
                 f'p=$(pidof {_PACKAGE_NAME}); if [ -n "$p" ]; then logcat -d -v time --pid=${{p%% *}}; '
                 'else echo "(player not running)"; fi'),
    ]
    text = redact('\n'.join(sections))
    _, serial = _adb_shell(address, 'getprop', 'ro.serialno')
    if len(serial) >= 6:
        text = text.replace(serial, '[serial]')
    # Fire OS logs the owner's Amazon account id in file paths and sync errors.
    text = re.sub(r'\bamzn1\.[\w.-]+', '[amazon-id]', text)
    # Amazon's session id, shaped like an order number.
    text = re.sub(r'\b\d{3}-\d{7}-\d{7}\b', '[amazon-session]', text)
    text = re.sub(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[a-z]{2,}\b', '[email]', text, flags=re.IGNORECASE)
    text = re.sub(r'\b(?:[0-9a-f]{2}:){5}[0-9a-f]{2}\b', '[mac]', text, flags=re.IGNORECASE)
    text = re.sub(r'\b(?:10|192\.168|172\.(?:1[6-9]|2\d|3[01])|100\.\d+)(?:\.\d{1,3}){2,3}\b', '[ip]', text)
    return True, text


def device_controls_status(address: str | None = None) -> dict:
    """Return lightweight, user-facing diagnostics for the Device Controls modal.

    This deliberately uses only standard adb shell commands: it works for both
    Fire OS and Android TV, and does not require the bridge feature toggle itself
    to be enabled.
    """
    connected, message, address = _device_connected(address)
    if not connected:
        return {'ok': False, 'message': message}

    _, model = _adb_shell(address, 'getprop', 'ro.product.model')
    _, release = _adb_shell(address, 'getprop', 'ro.build.version.release')
    _, power = _adb_shell(address, 'dumpsys', 'power')
    _, focus = _adb_shell(address, 'dumpsys', 'window')
    _, package_info = _adb_shell(address, 'dumpsys', 'package', 'com.fastchannels.player')
    _, sessions = _adb_shell(address, 'dumpsys', 'media_session')

    wake_match = re.search(r'mWakefulness=(\w+)', power)
    display_match = re.search(r'Display Power:\s*state=(\w+)', power)
    version_name = re.search(r'\bversionName=([^\s]+)', package_info)
    version_code = re.search(r'\bversionCode=(\d+)', package_info)
    focus_match = re.search(r'mCurrentFocus=([^\r\n]+)', focus)
    player_session = _PLAYER_SESSION_RE.search(sessions)

    player_version_code = int(version_code.group(1)) if version_code else None
    result = {
        'ok': True,
        'address': address,
        'model': model.strip() or 'Android TV device',
        'android_version': release.strip() or None,
        'awake': (wake_match.group(1).lower() == 'awake') if wake_match else None,
        'wakefulness': wake_match.group(1) if wake_match else 'Unknown',
        'display_power': display_match.group(1) if display_match else 'Unknown',
        'focus': focus_match.group(1).strip() if focus_match else None,
        'player_installed': bool(version_name),
        'player_version': version_name.group(1) if version_name else None,
        'player_version_code': player_version_code,
        'player_playing': player_session.group(1) == '3' if player_session else False,
        'stay_on_while_powered': _setting_number(address, 'global', 'stay_on_while_plugged_in') or 0,
        'screen_off_timeout': _setting_number(address, 'system', 'screen_off_timeout'),
        'sleep_timeout': _setting_number(address, 'secure', 'sleep_timeout'),
    }
    # Playing needs the device to reach FastChannels; adb only needs the reverse.
    from . import stick_network
    from .url import public_base_url
    # What its last tune gave it, since ah4c can use another address than the Server URL.
    last_base = stick_network.last_base(address)
    base_url = last_base or public_base_url()
    reachable, reason = stick_network.check(address, base_url)
    result.update({'fastchannels_url': base_url, 'reaches_fastchannels': reachable,
                   'reaches_fastchannels_problem': reason,
                   'fastchannels_url_from_tune': bool(last_base)})
    if version_name:
        result.update(_bundled_update_status(player_version_code))
    else:
        result.update({'bundled_version': None, 'bundled_version_code': None, 'update_available': None})
    return result


def wake_device(address: str | None = None) -> tuple[bool, str]:
    connected, message, address = _device_connected(address)
    if not connected:
        return False, message
    ok, output = _adb_shell(address, 'input', 'keyevent', 'KEYCODE_WAKEUP')
    return (True, 'Wake command sent.') if ok else (False, output or 'Could not wake the device.')


def set_device_power_settings(*, stay_awake: bool, screen_off_timeout: int,
                              sleep_timeout: int, address: str | None = None) -> tuple[bool, str, dict | None]:
    """Apply explicit display settings and return the values they replaced."""
    if (not isinstance(screen_off_timeout, int) or not isinstance(sleep_timeout, int)
            or screen_off_timeout < 0 or sleep_timeout < 0
            or screen_off_timeout > _NEVER_TIMEOUT_MS or sleep_timeout > _NEVER_TIMEOUT_MS):
        return False, 'Invalid display timeout.', None
    connected, message, address = _device_connected(address)
    if not connected:
        return False, message, None
    previous = {
        'stay_on_while_powered': _setting_number(address, 'global', 'stay_on_while_plugged_in'),
        'screen_off_timeout': _setting_number(address, 'system', 'screen_off_timeout'),
        'sleep_timeout': _setting_number(address, 'secure', 'sleep_timeout'),
    }
    commands = (
        ('global', 'stay_on_while_plugged_in', '3' if stay_awake else '0'),
        ('system', 'screen_off_timeout', str(screen_off_timeout)),
        ('secure', 'sleep_timeout', str(sleep_timeout)),
    )
    for namespace, name, value in commands:
        ok, output = _adb_shell(address, 'settings', 'put', namespace, name, value)
        if not ok:
            return False, output or f'Could not set {name}.', None
    return True, 'Device power settings saved.', previous


def headless_power_settings(address: str | None = None) -> tuple[bool, str, dict | None]:
    """Apply the safe headless preset: stay awake on power plus max timeouts."""
    return set_device_power_settings(
        stay_awake=True,
        screen_off_timeout=_NEVER_TIMEOUT_MS,
        sleep_timeout=_NEVER_TIMEOUT_MS,
        address=address,
    )


def restore_device_power_settings(previous: dict, address: str | None = None) -> tuple[bool, str]:
    """Restore the exact settings snapshot saved before a headless preset."""
    if not isinstance(previous, dict):
        return False, 'No saved device settings are available to restore.'
    mapping = (
        ('global', 'stay_on_while_plugged_in', previous.get('stay_on_while_powered')),
        ('system', 'screen_off_timeout', previous.get('screen_off_timeout')),
        ('secure', 'sleep_timeout', previous.get('sleep_timeout')),
    )
    connected, message, address = _device_connected(address)
    if not connected:
        return False, message
    for namespace, name, value in mapping:
        if value is not None and (not isinstance(value, int) or value < 0 or value > _NEVER_TIMEOUT_MS):
            return False, 'Saved device settings are invalid.'
        command = ('settings', 'delete', namespace, name) if value is None else (
            'settings', 'put', namespace, name, str(value))
        ok, output = _adb_shell(address, *command)
        if not ok:
            return False, output or f'Could not restore {name}.'
    return True, 'Previous device power settings restored.'


def _dvr_activity_channel_numbers(timeout: int = _DVR_POLL_TIMEOUT) -> set[str] | None:
    """The set of channel numbers Channels DVR currently reports as being watched
    (its `/dvr` status endpoint's `activity` dict, values shaped like
    "Watching ch<N> from <client> (...): ..." — the same undocumented-but-stable
    endpoint third-party monitors like ChannelWatch rely on, and what the old Kodi
    bridge's dvr_encoder_active() used).

    Returns None when this can't be determined (channels_dvr_url not configured, or
    the DVR didn't respond) — never treated as "nothing's active" by callers, since a
    momentary DVR hiccup must never look like an idle stream.
    """
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip().rstrip('/')
    if not dvr_url:
        return None
    try:
        resp = requests.get(f'{dvr_url}/dvr', timeout=timeout)
        resp.raise_for_status()
        activity = resp.json().get('activity') or {}
    except Exception as e:
        logger.warning('[fc-player] DVR activity check failed: %s', e)
        return None
    numbers = set()
    for value in activity.values():
        m = re.match(r'Watching ch(\S+) ', str(value))
        if m:
            numbers.add(m.group(1))
    return numbers


def _dvr_active_recording_channel_numbers(timeout: int = _DVR_POLL_TIMEOUT) -> set[str] | None:
    """Guide numbers Channels DVR is actively recording right now, via its `/dvr/jobs`
    endpoint (each job has `Time`, `Duration`, and a `Channels` guide-number list).

    Added 2026-09-12 after a real community bug report: a scheduled recording gets
    silently cut ~5 minutes in when idle-stop is enabled, because _dvr_activity_
    channel_numbers()'s `/dvr` `activity` dict — scoped to live "Watching ch..."
    client sessions — never gains an entry for an unattended scheduled recording (no
    client tuned in, just the DVR's own recording engine pulling the stream).
    Confirmed live against a real Channels DVR 2026-09-12: `/dvr/jobs` lists every
    scheduled/in-progress job with absolute Time/Duration regardless of whether a
    client is watching, so a job whose window contains "now" is treated as "in use"
    here independent of the `/dvr` activity dict entirely.

    Returns an empty set when DVR was reachable but nothing is recording right now.
    Returns None only when DVR itself couldn't be reached — same "never treated as
    idle" convention as _dvr_activity_channel_numbers().
    """
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip().rstrip('/')
    if not dvr_url:
        return None
    try:
        resp = requests.get(f'{dvr_url}/dvr/jobs', timeout=timeout)
        resp.raise_for_status()
        jobs = resp.json() or []
    except Exception as e:
        logger.warning('[fc-player] DVR jobs check failed: %s', e)
        return None
    now = time.time()
    numbers = set()
    for job in jobs:
        if job.get('Skipped') or job.get('Failed') or job.get('Dead'):
            continue
        start = job.get('Time')
        duration = job.get('Duration')
        if not isinstance(start, (int, float)) or not isinstance(duration, (int, float)):
            continue
        if start <= now <= start + duration:
            numbers.update(str(n) for n in (job.get('Channels') or []))
    return numbers


def _dvr_guide_numbers_for_channel(channel_key: str, timeout: int = _DVR_POLL_TIMEOUT) -> set[str] | None:
    """Every DVR guide number, across all of Channels DVR's configured sources, whose
    channel `ID` matches this channel — found by scanning the `/devices` endpoint for
    an ID shaped like our own generated M3U `channel-id` attribute
    (`f'{source_name}.{source_channel_id}'`, from _tvg_id() in app/generators/m3u.py —
    confirmed live 2026-08-25 that Channels DVR echoes this back verbatim as each
    channel's `ID` field when it imports a custom M3U source).

    Superseded a before/after DVR-activity diff approach (see git history) that
    assumed a trigger always precedes DVR marking the channel "watching" — confirmed
    live 2026-08-25, over a real ~2-hour Channels-DVR-driven viewing session, that
    this assumption doesn't hold: DVR appears to mark a channel active as soon as the
    client's tune request comes in, at or before it calls our own play route, so a
    "what's new since the trigger" diff can permanently see nothing new. Looking up
    the guide number(s) directly sidesteps this timing question entirely — it doesn't
    matter when DVR marked the channel active, only whether it's active now.

    Returns an empty set (not None) when DVR was reachable but nothing matched — e.g.
    the channel was never pushed to any DVR source, or was added some other way that
    didn't preserve our channel-id format; idle-stop then relies solely on the /watch
    heartbeat for this channel. Returns None only when DVR itself couldn't be reached.
    """
    dvr_url = (AppSettings.get().effective_channels_dvr_url() or '').strip().rstrip('/')
    if not dvr_url or ':' not in channel_key:
        return None
    source_name, source_channel_id = channel_key.split(':', 1)
    target_id = f'{source_name}.{source_channel_id}'
    try:
        resp = requests.get(f'{dvr_url}/devices', timeout=timeout)
        resp.raise_for_status()
        devices = resp.json() or []
    except Exception as e:
        logger.warning('[fc-player] DVR /devices lookup failed: %s', e)
        return None
    numbers = set()
    for device in devices:
        for ch in (device.get('Channels') or []):
            if ch.get('ID') == target_id and ch.get('GuideNumber'):
                numbers.add(str(ch['GuideNumber']))
    return numbers


def _note_active_channel_key(channel_key: str, adb_address: str) -> None:
    """Best-effort, independent of idle-stop — see _ACTIVE_CHANNEL_PREFIX. Stores the
    resolved device address (not just an override, if any) so stop_playback() can
    later identify exactly which tracked channel(s) belong to its one single-device
    target, without touching entries that belong to other tuners."""
    try:
        # Update both directions atomically: a device can only play one channel.
        # Clear the prior channel only if this device still owns its entry.
        _redis().eval("""
            local previous = redis.call('GET', KEYS[1])
            if previous and previous ~= ARGV[1] then
                local old_key = ARGV[4] .. previous
                if redis.call('GET', old_key) == ARGV[2] then
                    redis.call('DEL', old_key, ARGV[5] .. previous, ARGV[6] .. previous)
                end
            end
            redis.call('SETEX', KEYS[1], ARGV[3], ARGV[1])
            redis.call('SETEX', KEYS[2], ARGV[3], ARGV[2])
            redis.call('SETEX', KEYS[3], ARGV[7], '1')
        """, 3, _ACTIVE_DEVICE_PREFIX + (adb_address or ''),
            _ACTIVE_CHANNEL_PREFIX + channel_key, _PLAYER_CHECKIN_PREFIX + channel_key,
            channel_key, adb_address or '', _ACTIVE_CHANNEL_KEY_TTL_S,
            _ACTIVE_CHANNEL_PREFIX, _BLOCK_BOUNDARY_PREFIX, _BLOCK_BOUNDARY_RETUNED_PREFIX,
            _PLAYER_CHECKIN_TTL_S)
    except Exception as e:
        logger.warning('[fc-player] _note_active_channel_key failed: %s', e)


def _renew_active_channel_tracking(r, channel_key: str) -> None:
    """Keeps a device's entries alive while it is still playing. They are only written at
    tune time, so a channel left on for more than 6 h lost its block-boundary retune
    (A&E and HGTV soak, 2026-12-27). Never recreates an entry a stop has cleared."""
    address = _tracked_channel_address(r, channel_key)
    if address is not None:
        r.expire(_ACTIVE_CHANNEL_PREFIX + channel_key, _ACTIVE_CHANNEL_KEY_TTL_S)
        r.expire(_ACTIVE_DEVICE_PREFIX + address, _ACTIVE_CHANNEL_KEY_TTL_S)
        r.setex(_PLAYER_CHECKIN_PREFIX + channel_key, _PLAYER_CHECKIN_TTL_S, '1')


def _tracked_channel_address(r, channel_key: str) -> str | None:
    """Ignore stale channel entries unless the device still names that channel."""
    raw = r.get(_ACTIVE_CHANNEL_PREFIX + channel_key)
    if raw is None:
        return None
    address = raw.decode()
    current = r.get(_ACTIVE_DEVICE_PREFIX + address)
    if current != channel_key.encode():
        return None
    return address


def block_boundary_ts(next_pointer: str | None) -> float | None:
    """Epoch seconds embedded in a schedule.qvt-style "_next" pointer
    (.../<guid>/20260915200000/schedule.qvt), or None if it doesn't parse."""
    match = re.search(r'/(\d{14})/', next_pointer or '')
    if not match:
        return None
    try:
        from datetime import datetime, timezone
        return datetime.strptime(match.group(1), '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


def note_block_boundary(channel_key: str, next_pointer: str) -> None:
    """Records when the content block currently playing on channel_key is due to end,
    parsed from a schedule.qvt-style "_next" pointer URL whose path embeds the
    boundary as a 14-digit UTC timestamp (.../<guid>/20260915200000/schedule.qvt) —
    see sling.py resolve()'s last_schedule_next comment for why this matters: a
    client-side manifest refresh can't bridge one of these boundaries on its own, so
    check_block_boundaries_and_retune() uses this to force a fresh tune right as it
    turns over instead of waiting for playback to silently stall.

    Best-effort and non-blocking, called from the hot manifest-poll path (every ~2s
    per active DRM-bridge session) — any failure here must never affect the actual
    manifest response.
    """
    if not channel_key or not next_pointer:
        return
    boundary_ts = block_boundary_ts(next_pointer)
    if boundary_ts is None:
        return
    try:
        ttl = max(60, int(boundary_ts - time.time()) + 600)
        r = _redis()
        r.setex(_BLOCK_BOUNDARY_PREFIX + channel_key, ttl, str(boundary_ts))
    except Exception as e:
        logger.warning('[fc-player] note_block_boundary failed: %s', e)


def pending_block_boundaries() -> list[tuple[str, float]]:
    """Discovery half of the two-part design (app.worker's scheduler owns the other
    half — see _scheduled_fc_player_block_boundary_discovery in worker.py). This alone used to BE the
    watchdog: a 20s-interval poll that fired the retune directly once a boundary had
    passed. Measured live 2026-09-15 that shape wastes up to ~20s of pure
    tick-alignment slop on top of the buffer — the poll only checks every 20s, so a
    boundary that clears the buffer at T+25s might not get noticed until T+35-45s.

    Since the boundary is known (via note_block_boundary(), fed by the player's own
    ~2s manifest-poll cadence) minutes to hours before it's needed, there's no reason
    to wait on a recurring poll to *act* on it — only to *discover* it, which this
    function does. app.worker then schedules a precise one-shot APScheduler job for
    the exact instant, eliminating the tick-alignment waste entirely.

    Returns a list of (channel_key, boundary_ts) for every currently-tracked channel
    with a known, not-yet-fired boundary — plural since ah4c can front multiple
    concurrent tuners (see _ACTIVE_CHANNEL_PREFIX), each independently tracked.
    Usually empty or one entry; scanning is cheap (a handful of Redis keys at most).
    """
    results = []
    try:
        r = _redis()
        for raw_key in r.scan_iter(_ACTIVE_CHANNEL_PREFIX + '*'):
            key_str = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            channel_key = key_str[len(_ACTIVE_CHANNEL_PREFIX):]
            if not channel_key:
                continue
            if _tracked_channel_address(r, channel_key) is None:
                continue
            boundary_raw = r.get(_BLOCK_BOUNDARY_PREFIX + channel_key)
            if boundary_raw is None:
                continue
            if r.exists(_BLOCK_BOUNDARY_RETUNED_PREFIX + channel_key):
                continue
            results.append((channel_key, float(boundary_raw)))
    except Exception as e:
        logger.warning('[fc-player] pending_block_boundaries check failed: %s', e)
    return results


def _sling_resolve_manifest(channel_id: str) -> tuple[str, str] | tuple[None, None]:
    """Fresh resolve() + manifest fetch for this sling channel. Returns
    (dash_url, manifest_text) or (None, None) on any failure."""
    try:
        from .models import Channel, Source
        from .scrapers.registry import get as get_scraper_cls
        channel = (
            Channel.query.join(Source)
            .filter(Source.name == 'sling', Channel.source_channel_id == channel_id)
            .first()
        )
        if not channel:
            return None, None
        scraper_cls = get_scraper_cls('sling')
        if not scraper_cls:
            return None, None
        scraper = scraper_cls(config=channel.source.config or {})
        dash_url = scraper.resolve(channel.stream_url)
        if not dash_url or not dash_url.startswith('http'):
            return None, None
        resp = requests.get(dash_url, timeout=10, headers={
            'Origin': 'https://watch.sling.com', 'Referer': 'https://watch.sling.com/',
        })
        resp.raise_for_status()
        return dash_url, resp.text
    except Exception as e:
        logger.warning('[fc-player] manifest resolve/fetch failed for %s: %s', channel_id, e)
        return None, None


def _sling_segment_url_for_now(manifest_text: str) -> str | None:
    """Parses just enough of a Sling clipslist manifest (availabilityStartTime, the
    video AdaptationSet's SegmentTemplate + first Representation id, a BaseURL) to
    construct the real CDN URL for the segment that should be current right now,
    wall-clock. Returns None if anything doesn't parse as expected — callers treat
    that as "can't verify at this level," not as a failure.
    """
    avail_match = re.search(r'availabilityStartTime="([^"]+)"', manifest_text)
    video_match = re.search(r'<AdaptationSet[^>]*contentType="video".*?</AdaptationSet>', manifest_text, re.DOTALL)
    base_match = re.search(r'<BaseURL[^>]*>([^<]+)</BaseURL>', manifest_text)
    if not (avail_match and video_match and base_match):
        return None
    video_block = video_match.group(0)
    template_match = re.search(r'<SegmentTemplate\b([^>]*)>', video_block)
    rep_match = re.search(r'<Representation\s+id="([^"]+)"', video_block)
    if not (template_match and rep_match):
        return None
    attrs = template_match.group(1)

    def attr(name):
        m = re.search(fr'{name}="([^"]*)"', attrs)
        return m.group(1) if m else None

    timescale, duration, start_number, media = (
        attr('timescale'), attr('duration'), attr('startNumber'), attr('media'))
    if not (timescale and duration and start_number and media):
        return None

    try:
        from datetime import datetime, timezone
        availability_start = datetime.strptime(
            avail_match.group(1), '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).timestamp()
        segment_duration_s = int(duration) / int(timescale)
        elapsed = time.time() - availability_start
        segment_index = max(0, int(elapsed // segment_duration_s))
        number = int(start_number) + segment_index
    except (ValueError, ZeroDivisionError):
        return None

    media_path = media.replace('$RepresentationID$', rep_match.group(1))
    media_path = re.sub(r'\$Number%0(\d+)x\$', lambda m: format(number, f'0{m.group(1)}x'), media_path)
    media_path = media_path.replace('$Number$', str(number))
    return base_match.group(1).rstrip('/') + '/' + media_path


def _sling_block_confirmed(channel_id: str, boundary_ts: float) -> bool:
    """The real verification check: is the new block not just *declared* live (its
    clipslist URL's own start timestamp matches the boundary) but *actually*
    fetchable — does the segment corresponding to right now return real data, not a
    404?

    Confirmed live 2026-09-15 (EventLogger trace, Grit boundary): the clipslist-
    timestamp check alone isn't sufficient — a manifest can correctly report the new
    block has started while individual segments still 404 against the CDN for
    several seconds after (15+ real 404s observed on one run). This closes that gap
    at the verification layer instead of only recovering from it after a stall.

    If segment-level parsing fails for any reason (manifest shape changed, no video
    AdaptationSet found, etc.), falls back to the clipslist-timestamp check alone
    rather than blocking forever on something we can't verify.
    """
    dash_url, manifest_text = _sling_resolve_manifest(channel_id)
    if not manifest_text:
        return False
    match = _SLING_CLIPSLIST_START_RE.search(dash_url or '')
    if not match:
        return False
    from datetime import datetime, timezone
    clipslist_start = datetime.strptime(
        match.group(1), '%Y%m%dT%H%M%SZ').replace(tzinfo=timezone.utc).timestamp()
    if clipslist_start < boundary_ts - 1:
        return False  # still the old block per its own declared window

    # The usual case: the manifest route joins this block onto the one already playing, so
    # there is nothing to restart. Only a block that doesn't continue needs the swap/retune.
    from .sling_timeline import continues_current
    if continues_current(_redis(), channel_id, manifest_text):
        mark_boundary_handled_by_client(channel_id)
        return False

    segment_url = _sling_segment_url_for_now(manifest_text)
    if not segment_url:
        return True  # couldn't parse segment info — clipslist check alone is our best signal

    try:
        seg_resp = requests.get(segment_url, timeout=5, headers={
            'Origin': 'https://watch.sling.com', 'Referer': 'https://watch.sling.com/',
            'Range': 'bytes=0-0',
        })
        return seg_resp.status_code in (200, 206)
    except Exception as e:
        logger.warning('[fc-player] segment readiness check failed for %s: %s', channel_id, e)
        return False


def clear_active_channel_tracking(channel_key: str) -> None:
    """Called (best-effort, fire-and-forget) by fc_player's warmStop() — see
    PlaybackActivity.java — right after ah4c tells it a viewer disconnected. Without
    this, a channel's active-channel/boundary tracking (6h TTL) outlives the actual
    viewing session: the block-boundary discovery tick has no way to know nobody's
    watching anymore, so it keeps scheduling and firing retunes (real adb am start
    calls, relaunching the app) for a channel that was warm-stopped potentially hours
    ago. Confirmed live 2026-09-15 — a Bravo boundary retune fired over an hour after
    the app had been force-stopped.

    The reverse device assignment is removed only if it still names this channel,
    so a delayed stop for an old channel cannot clear a newer device assignment.
    """
    if not channel_key:
        return
    try:
        r = _redis()
        r.eval("""
            local address = redis.call('GET', KEYS[1])
            if address then
                local device_key = ARGV[2] .. address
                if redis.call('GET', device_key) == ARGV[1] then
                    redis.call('DEL', device_key)
                end
            end
            redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
        """, 3, _ACTIVE_CHANNEL_PREFIX + channel_key,
            _BLOCK_BOUNDARY_PREFIX + channel_key, _BLOCK_BOUNDARY_RETUNED_PREFIX + channel_key,
            channel_key, _ACTIVE_DEVICE_PREFIX)
    except Exception as e:
        logger.warning('[fc-player] clear_active_channel_tracking failed for %s: %s', channel_key, e)


def mark_boundary_handled_by_client(channel_id: str) -> None:
    """Called (best-effort, fire-and-forget) by fc_player itself right after a
    successful Lever 2 local swap — see PlaybackActivity.java's onBoundaryStatusResult.
    Claims the same _BLOCK_BOUNDARY_RETUNED_PREFIX marker fire_block_boundary_retune()
    checks, so the server-side one-shot job (Lever 1) sees "already handled" on its
    post-verification-poll re-check and skips its own redundant adb retune.

    Confirmed live 2026-09-15: without this, both paths independently verify against
    the same underlying fact (has Sling's backend actually flipped) on similar poll
    cadences, so they tend to confirm within ~1s of each other and both fire — a
    harmless-but-visible rebuffering blip (redundant am start landing mid-swap) rather
    than a clean one. This doesn't fully eliminate that race (whichever side confirms
    second could still lose to a check that already ran), it just meaningfully shrinks
    the window it can happen in.
    """
    channel_key = f'sling:{channel_id}'
    try:
        r = _redis()
        r.delete(_BLOCK_BOUNDARY_PREFIX + channel_key)
        r.setex(_BLOCK_BOUNDARY_RETUNED_PREFIX + channel_key, 600, '1')
    except Exception as e:
        logger.warning('[fc-player] mark_boundary_handled_by_client failed for %s: %s', channel_id, e)


def sling_boundary_status(channel_id: str) -> dict:
    """Read-only status check for fc_player's own client-side polling (Lever 2,
    2026-09-15): lets PlaybackActivity ask "is my next block live yet?" and swap its
    own MediaItem locally the instant it is, instead of waiting on the server's own
    one-shot job to notice, call back into /play/fc-player/.../m3u8, and trigger a
    fresh adb am start — that whole round trip is pure latency once verification
    itself is done, which is the same check either path needs regardless of who acts
    on it.

    Deliberately never touches _BLOCK_BOUNDARY_RETUNED_PREFIX — only
    fire_block_boundary_retune() claims that, so the server-side one-shot job (see
    worker.py) still runs as a fallback if the client's own swap never happens (a
    dropped poll, an app crash, whatever). Known tradeoff for this first version: if
    both paths do end up firing, that's a harmless redundant am start
    (launchMode="singleTask" + onNewIntent make it a no-op) rather than a deeper
    coordination problem — accepted rather than engineered away for now.

    Returns {"confirmed": bool, "boundary_epoch": float | None}. Cheap when nothing
    is pending; costs one resolve() call when a boundary has passed and isn't yet
    confirmed (same cost fire_block_boundary_retune's own poll loop already pays).
    """
    channel_key = f'sling:{channel_id}'
    try:
        r = _redis()
        # Only the player polls this, every 30 s or faster, so it proves it's still playing.
        _renew_active_channel_tracking(r, channel_key)
        boundary_raw = r.get(_BLOCK_BOUNDARY_PREFIX + channel_key)
        if boundary_raw is None:
            return {'confirmed': False, 'boundary_epoch': None}
        boundary_ts = float(boundary_raw)
        if time.time() < boundary_ts:
            return {'confirmed': False, 'boundary_epoch': boundary_ts}
        confirmed = _sling_block_confirmed(channel_id, boundary_ts)
        return {'confirmed': confirmed, 'boundary_epoch': boundary_ts}
    except Exception as e:
        logger.warning('[fc-player] sling_boundary_status failed for %s: %s', channel_id, e)
        return {'confirmed': False, 'boundary_epoch': None}


def fire_block_boundary_retune(channel_key: str, boundary_ts: float) -> None:
    """The actual action — called by app.worker's precise one-shot job, scheduled for
    boundary_ts + _BLOCK_BOUNDARY_INITIAL_DELAY_S. Force a fresh trigger_channel()
    call: a full re-prepare is the only thing that reliably recovers playback across
    one of these boundaries, since the new block's manifest resets to Period id="1"
    start="PT0S" rather than continuing the timeline the player was already on
    (confirmed live 2026-09-15). Runs regardless of the idle-stop toggle — this is a
    different concern (a scheduled content transition, not an idle viewer).

    Actively polls _sling_current_block_start() rather than trusting a fixed buffer
    had elapsed long enough — fires the instant the new block is confirmed live
    server-side, capped at _BLOCK_BOUNDARY_VERIFY_MAX_WAIT_S past the boundary as a
    fallback so a verification failure loop is never worse than the old fixed-buffer
    design, just potentially not faster than it either.

    Re-verifies everything at fire time (and again after the poll loop, since real
    time has passed) rather than trusting the scheduling-time snapshot — a viewer
    switching channels or the boundary already having been handled both need to still
    short-circuit here, not just at discovery time.
    """
    try:
        r = _redis()
        tracked_address = _tracked_channel_address(r, channel_key)
        if tracked_address is None:
            return  # viewer tuned away (or this tuner stopped) since this was scheduled
        retuned_key = _BLOCK_BOUNDARY_RETUNED_PREFIX + channel_key
        if r.exists(retuned_key):
            return

        source_name, sep, channel_id = channel_key.partition(':')
        if not sep or not source_name or not channel_id:
            return

        if source_name == 'sling':
            # Checked once, before the wait below: a player that gives up during the wait
            # still needs the retune.
            if not r.exists(_PLAYER_CHECKIN_PREFIX + channel_key):
                logger.info('[fc-player] block-boundary retune for %s skipped: the player on %s '
                            'has stopped checking in', channel_key, tracked_address)
                return
            # A joined timeline plays on while Sling is late with the next block (seen 26 s
            # late on History 2026-12-26), so a restart before it arrives only interrupts.
            from .sling_timeline import is_active
            wait_s = _BLOCK_BOUNDARY_JOINED_MAX_WAIT_S if is_active(r, channel_id) else _BLOCK_BOUNDARY_VERIFY_MAX_WAIT_S
            deadline = boundary_ts + wait_s
            confirmed = False
            attempts = 0
            while time.time() < deadline:
                attempts += 1
                if _sling_block_confirmed(channel_id, boundary_ts):
                    confirmed = True
                    break
                if r.exists(retuned_key):
                    return  # joined onto the block already playing, or swapped by the player
                time.sleep(_BLOCK_BOUNDARY_VERIFY_POLL_S)
            logger.info('[fc-player] block-boundary verification for %s: confirmed=%s after %d attempt(s)',
                        channel_key, confirmed, attempts)
            # Re-check post-poll — the poll loop can run for several seconds, during
            # which a viewer could tune away or another path could already handle it.
            tracked_address = _tracked_channel_address(r, channel_key)
            if tracked_address is None or r.exists(retuned_key):
                return

        # Clear immediately (not after the retune attempt) so a retry-worthy failure
        # below doesn't get masked by "already handled" — worst case is one extra
        # retry on the next discovery tick, which is harmless.
        r.delete(_BLOCK_BOUNDARY_PREFIX + channel_key)
        r.setex(retuned_key, 600, '1')

        base_url = (AppSettings.get().effective_public_base_url() or '').rstrip('/')
        if not base_url:
            logger.warning('[fc-player] block-boundary retune for %s skipped: no public_base_url configured', channel_key)
            return
        retune_url = f'{base_url}/play/fc-player/{source_name}/{channel_id}.m3u8'
        # CONFIRMED LIVE BUG, 2026-09-15: this was previously built with no ?adb=
        # at all, so a retune for a channel playing on a non-default device (any
        # ah4c tuner override) silently retuned the WRONG device — the default one
        # — doing nothing for the tuner that was actually stuck. Caught because a
        # real Disney Channel freeze on a non-default device (.91) stayed frozen
        # for a full minute past when the (misdirected) retune reported success.
        # tracked_address is always the resolved device trigger_channel() actually
        # used (see _note_active_channel_key) — passing it back explicitly is a
        # harmless no-op when it happens to equal the configured default, and the
        # fix when it doesn't.
        if tracked_address:
            from urllib.parse import quote as _urlquote
            # retune=1: this call comes from FastChannels, not bmitune.sh, so it
            # carries no scripts= and must not overwrite the tuner's recorded
            # ah4c script version (it made current tuners show as unversioned).
            retune_url += f'?adb={_urlquote(tracked_address)}&retune=1'
        try:
            resp = requests.get(retune_url, timeout=15, allow_redirects=False)
            ok = resp.status_code in (200, 204, 302)
        except Exception as e:
            logger.warning('[fc-player] block-boundary retune request failed for %s: %s', channel_key, e)
            return
        logger.info('[fc-player] block-boundary retune for %s: status=%s', channel_key, resp.status_code)
        if not ok:
            logger.warning('[fc-player] block-boundary retune for %s got unexpected status %s', channel_key, resp.status_code)
    except Exception as e:
        logger.warning('[fc-player] block-boundary retune fire failed: %s', e)


def note_trigger(channel_key: str) -> None:
    """Called at the start of trigger_channel() when idle-stop is enabled: just marks
    that something was triggered and which channel it was. The (heavier) DVR guide-
    number lookup happens later, off the critical path, on the watchdog's own tick —
    see check_idle_and_stop() — so this stays fast enough to never delay the actual
    adb trigger.

    Best-effort and non-blocking: any failure here must never delay or break the
    actual adb trigger, which stays the speed-first critical path.
    """
    try:
        r = _redis()
        r.setex(_BELIEVED_ACTIVE_KEY, _BELIEVED_ACTIVE_TTL_S, '1')
        r.setex(_CHANNEL_KEY_KEY, _BELIEVED_ACTIVE_TTL_S, channel_key)
        r.delete(_TRACKED_CHANNELS_KEY)
        r.delete(_DVR_LOOKUP_COOLDOWN_KEY)
        r.delete(_IDLE_SINCE_KEY)
    except Exception as e:
        logger.warning('[fc-player] note_trigger failed (idle-stop tracking skipped): %s', e)


def note_web_heartbeat(channel_key: str) -> None:
    """Called by the /watch page's periodic ping while it's actively displaying a
    channel that fell through to the fc-player bridge path — an independent "still in
    use" signal alongside DVR activity, since Channels DVR has zero visibility into
    someone watching through our own browser page instead."""
    try:
        _redis().setex(_WEB_HEARTBEAT_PREFIX + channel_key, _WEB_HEARTBEAT_TTL_S, '1')
    except Exception as e:
        logger.warning('[fc-player] note_web_heartbeat failed: %s', e)


def _recent_web_heartbeat(channel_key: str) -> bool:
    try:
        return bool(_redis().exists(_WEB_HEARTBEAT_PREFIX + channel_key))
    except Exception as e:
        logger.warning('[fc-player] web heartbeat check failed: %s', e)
        return False


def stop_playback() -> bool:
    """Force-stops the player app entirely — blunt, but already proven reliable this
    session for clearing stale DRM sessions. No JSON-RPC-style control channel exists
    to ask it to stop gracefully (unlike the old Kodi bridge's Player.Stop).

    Unlike ah4c's graceful warm_stop (see clear_active_channel_tracking, called by the
    app itself over HTTP right after a warm stop), a force-stop kills the process
    outright — no Java code runs, so the app has no chance to tell the server it's no
    longer playing anything. This is the ONLY stop path single-HDMI-Capture-mode
    installs have at all (no ah4c managing per-tuner disconnects there), so without
    clearing tracking here too, those installs would keep the exact phantom-retune bug
    the ack fix addresses for ah4c — confirmed live 2026-09-15 that a warm-stopped
    channel's tracking otherwise outlives the session by hours. Clearing it here
    (server-side, no round-trip needed) covers both single-Capture mode and ah4c's own
    idle-stop fallback in one place.
    """
    try:
        address = _adb_address()
    except FcPlayerNotConfigured:
        return False

    try:
        r = _redis()
        # Only clear tracking for channel(s) actually on THIS device — stop_playback()
        # always targets the single configured default address, so with per-channel
        # entries now possibly spanning multiple ah4c tuners, it must not touch
        # tracking that belongs to a different tuner's stream.
        for raw_key in r.scan_iter(_ACTIVE_CHANNEL_PREFIX + '*'):
            key_str = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            stored_address = (r.get(key_str) or b'').decode()
            if stored_address == address:
                clear_active_channel_tracking(key_str[len(_ACTIVE_CHANNEL_PREFIX):])
    except Exception as e:
        logger.warning('[fc-player] stop_playback: tracking cleanup failed: %s', e)

    try:
        result = subprocess.run(
            ['adb', '-s', address, 'shell', 'am', 'force-stop', 'com.fastchannels.player'],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception as e:
        logger.warning('[fc-player] idle-stop: force-stop failed: %s', e)
        return False
    return result.returncode == 0


def _stop_playback() -> bool:
    """Compatibility name for the idle-stop watchdog's internal call sites."""
    return stop_playback()


def check_idle_and_stop() -> None:
    """Watchdog tick (app.worker's scheduled job). Resolves the triggered channel to
    its DVR guide number(s) via _dvr_guide_numbers_for_channel() (once, then cached),
    and treats it as "in use" if any of: that guide number shows up in DVR's live
    "Watching" activity, DVR has an in-progress recording job for that guide number
    (see _dvr_active_recording_channel_numbers()), or a recent /watch heartbeat
    exists for the same channel.
    """
    if not idle_stop_enabled():
        return
    try:
        r = _redis()
        if not r.exists(_BELIEVED_ACTIVE_KEY):
            return

        channel_key = (r.get(_CHANNEL_KEY_KEY) or b'').decode() or None
        tracked_raw = r.get(_TRACKED_CHANNELS_KEY)
        tracked = set(json.loads(tracked_raw)) if tracked_raw is not None else None

        if tracked is None and channel_key and not r.exists(_DVR_LOOKUP_COOLDOWN_KEY):
            numbers = _dvr_guide_numbers_for_channel(channel_key)
            if numbers is not None:
                # Only cool down after a real answer (even an empty one) — a transient
                # DVR outage shouldn't block retrying again on the very next tick.
                r.setex(_DVR_LOOKUP_COOLDOWN_KEY, _DVR_LOOKUP_RETRY_S, '1')
                if numbers:
                    # Cache a real result for the rest of this trigger's lifetime — the
                    # mapping won't change mid-session.
                    tracked = numbers
                    r.setex(_TRACKED_CHANNELS_KEY, _BELIEVED_ACTIVE_TTL_S, json.dumps(sorted(numbers)))
                    logger.info('[fc-player] idle-stop: resolved DVR guide number(s) %s for %s',
                                sorted(numbers), channel_key)
                else:
                    # Don't cache "nothing found" — leave _TRACKED_CHANNELS_KEY unset so
                    # this stays retryable (on the cooldown above) rather than a
                    # permanent dead end, in case the channel gets pushed to a DVR
                    # source later in the same viewing session.
                    logger.info('[fc-player] idle-stop: no DVR guide number found for %s '
                                '(relying on /watch heartbeat only for now)', channel_key)

        active = False
        if tracked:
            now_numbers = _dvr_activity_channel_numbers()
            if now_numbers is not None and (tracked & now_numbers):
                active = True
            if not active:
                recording_numbers = _dvr_active_recording_channel_numbers()
                if recording_numbers is not None and (tracked & recording_numbers):
                    active = True
        if not active and channel_key and _recent_web_heartbeat(channel_key):
            active = True

        if active:
            r.delete(_IDLE_SINCE_KEY)
            return

        idle_since_raw = r.get(_IDLE_SINCE_KEY)
        now = time.time()
        if idle_since_raw is None:
            r.set(_IDLE_SINCE_KEY, str(now))
            return
        idle_since = float(idle_since_raw)
        if now - idle_since >= _IDLE_GRACE_S:
            logger.info('[fc-player] idle-stop: %s idle >= %ss, stopping playback', channel_key, _IDLE_GRACE_S)
            _stop_playback()
            r.delete(_BELIEVED_ACTIVE_KEY)
            r.delete(_CHANNEL_KEY_KEY)
            r.delete(_TRACKED_CHANNELS_KEY)
            r.delete(_DVR_LOOKUP_COOLDOWN_KEY)
            r.delete(_IDLE_SINCE_KEY)
    except Exception as e:
        logger.warning('[fc-player] idle-stop watchdog tick failed: %s', e)


_LOGCAT_HEADER_RE = re.compile(r'^\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3} \S+/\S+\(\s*\d+\):')


def _group_logcat_entries(text: str) -> list[str]:
    """Group `adb logcat -v time` output back into whole log entries.

    Log.e(tag, msg, throwable) writes ONE entry whose message embeds the full stack
    trace, but `-v time` repeats the IDENTICAL timestamp/tag/pid header on every
    physical line of that trace when printing it — so a naive per-line split (or a
    split on "line starts with a timestamp", since every line does) still shreds one
    error into a dozen. Consecutive lines sharing the exact same header belong to the
    same entry; a changed header (a different call, always at a different
    millisecond in practice) starts a new one.
    """
    entries = []
    current: list[str] = []
    current_header = None
    for line in text.splitlines():
        # `-d` prints a bare "--------- beginning of <buffer>" marker for each ring
        # buffer it dumps (main/system/crash/...) — not a real log line, and it
        # carries no header to attach to whatever entry came before or after it, so
        # drop it outright rather than let it become its own bogus "entry".
        if not line.strip() or line.startswith('--------- beginning of'):
            continue
        m = _LOGCAT_HEADER_RE.match(line)
        header = m.group(0) if m else current_header
        if header != current_header and current:
            entries.append('\n'.join(current))
            current = []
        current_header = header
        current.append(line)
    if current:
        entries.append('\n'.join(current))
    return entries


def _is_relevant_entry(entry: str) -> bool:
    """_ANDROIDRUNTIME_LOG_TAG is a shared system tag — every crashing app on the device
    writes to it, not just ours — so an entry under it only counts if it actually names
    our package (the standard "Process: <pkg>, PID: <pid>" line a FATAL EXCEPTION dump
    always includes). Entries under our own two tags are never filtered here since those
    are already exclusively ours."""
    first_line = entry.splitlines()[0] if entry else ''
    if _ANDROIDRUNTIME_LOG_TAG not in first_line:
        return True
    return _PACKAGE_NAME in entry


def _entry_is_crash(entry: str) -> bool:
    """True for a real crash (our own pre-crash tag, or the platform's own dump naming
    our package — _is_relevant_entry already dropped ones that don't). False for a plain
    _PLAYBACK_ERROR_LOG_TAG entry, which is a playback error Media3 already handled via
    onPlayerError, not an uncaught exception."""
    first_line = entry.splitlines()[0] if entry else ''
    return _APP_CRASH_LOG_TAG in first_line or _ANDROIDRUNTIME_LOG_TAG in first_line


def _entry_summary(entry: str) -> str:
    """One-line summary for the log: for our own tags that's just the first physical
    line, as before. For an AndroidRuntime dump specifically, the first line is only
    ever "FATAL EXCEPTION: <thread>" — the actual exception type/message and the
    process line follow a couple of lines later, so surface up to 3 header-stripped
    lines instead of the uninformative first one alone."""
    lines = entry.splitlines()
    if not lines:
        return entry.strip()
    if _ANDROIDRUNTIME_LOG_TAG not in lines[0]:
        return lines[0].strip()
    content = [ln.split('): ', 1)[-1].strip() for ln in lines[:3]]
    return ' | '.join(c for c in content if c)


# What each tick asks a stick for. The grep runs on the stick: the player's 5-second
# status ticks and per-segment lines share the FCPlayer.Diag tag and must not be sent here.
_DEVICE_EVENTS_CMD = (
    'date "+%m-%d %H:%M:%S.000"; '
    f'logcat -d -v time -s {_PLAYBACK_ERROR_LOG_TAG}:I {_APP_CRASH_LOG_TAG}:E '
    f'{_ANDROIDRUNTIME_LOG_TAG}:E FCPlayer.Diag:I "*:S" '
    f'| grep -E "{_PLAYBACK_ERROR_LOG_TAG}|{_APP_CRASH_LOG_TAG}|{_ANDROIDRUNTIME_LOG_TAG}'
    '|boundary PAUSE|session command|media button"'
)
# Info lines worth keeping. Warnings, errors and crashes always are; the rest of the info
# lines ("playing ...", "first frame ...") are on every normal tune.
_DEVICE_INFO_RE = re.compile(
    r'paused by sleep|awake again|releasing its decoders|boundary PAUSE|session command|quality recovered'
    r'|media button .*action=ACTION_DOWN')
_DEVICE_EVENTS_TUNED_WITHIN = timedelta(hours=24)
_DEVICE_EVENTS_FIRST_LOOK_S = 120
_DEVICE_EVENTS_PER_TICK = 10
_DEVICE_EVENTS_PER_HOUR = 60
_DEVICE_EVENTS_UNREACHABLE_S = 120
_DEVICE_EVENTS_LINE_MAX = 400


def _device_event_targets() -> list[tuple[str, str | None]]:
    """(address, last channel_key) of the HDMI Capture device plus every stick tuned in the
    last day, which is how ah4c's and ADBTuner's sticks are known without asking them."""
    from .bridge_devices import normalize_address
    from .models import BridgeDevice
    targets: dict[str, str | None] = {}
    if is_configured():
        address = _adb_address()
        targets[normalize_address(address) or address] = None
    since = datetime.now(timezone.utc) - _DEVICE_EVENTS_TUNED_WITHIN
    for row in BridgeDevice.query.filter(BridgeDevice.last_tuned_at >= since).all():
        targets[row.address] = row.last_channel_key
    return list(targets.items())


def _error_cause(entry: str) -> str:
    """What went wrong underneath a playback error. Media3's own first line is only
    "Source error" for almost everything; the reason is the last "Caused by" of the trace."""
    causes = re.findall(r'Caused by: ([^\r\n]+)', entry)
    # A timeout is reported on top of the socket it closed; the timeout is the reason.
    causes = [c for c in causes if not c.strip().endswith('Socket closed')] or causes
    if not causes:
        return ''
    # com.example.Outer$InnerException: message -> InnerException: message
    cause = re.sub(r'^(?:[\w]+\.)+(?:\w+\$)?', '', causes[-1]).strip()
    if re.search(r'insufficient.output.protection|output protection', entry, re.I):
        return f'the HDMI connection was refused for protected video (HDCP); {cause}'
    return f'license request: {cause}' if 'DrmSessionException' in entry else cause


def _device_event_text(entry: str) -> str:
    """One readable log line for an entry, without the logcat header's own tag and pid."""
    if _entry_is_crash(entry):
        text = _LOGCAT_HEADER_RE.sub('', _entry_summary(entry)).strip()
    else:
        text = entry.splitlines()[0].split('): ', 1)[-1].strip()
        button = re.match(r'media button from (\S+): .*?keyCode=(\w+)', text)
        if button:
            text = f'{button.group(2)} received from {button.group(1)}'
        elif text.startswith('boundary PAUSE'):
            text = 'paused' + text[len('boundary PAUSE'):]
        cause = _error_cause(entry) if text.startswith('playback error') else ''
        if cause:
            text = f'{text} ({cause})'
    text = redact(text)   # the log itself only cleans debug lines
    return text if len(text) <= _DEVICE_EVENTS_LINE_MAX else text[:_DEVICE_EVENTS_LINE_MAX] + '...'


def _new_device_events(output: str, cursor: str | None) -> tuple[list[tuple[str, int, str]], str]:
    """([(time, level, text)], new cursor) from _DEVICE_EVENTS_CMD's output.

    The cursor is the device-clock time of the newest entry already copied. Its log
    buffer can roll over between two ticks, so "the last line I saw" may be gone while
    several new lines are not. No cursor, or one ahead of the device's clock (New Year:
    logcat prints no year), looks back two minutes instead of replaying the buffer.
    """
    now, _, text = output.partition('\n')
    now = now.strip()
    fmt = '%Y-%m-%d %H:%M:%S.%f'
    year = datetime.now().year
    device_now = datetime.strptime(f'{year}-{now}', fmt)
    if not cursor or cursor > (device_now + timedelta(seconds=5)).strftime(fmt)[5:-3]:
        since = max(device_now - timedelta(seconds=_DEVICE_EVENTS_FIRST_LOOK_S), datetime(year, 1, 1))
        cursor = since.strftime(fmt)[5:-3]
    newest = cursor
    events: dict[str, list] = {}   # repeats (the same line but for its numbers) become one
    for entry in _group_logcat_entries(text):
        when, level = entry[:18], entry[19:20]
        if not _LOGCAT_HEADER_RE.match(entry) or when <= cursor or not _is_relevant_entry(entry):
            continue
        newest = max(newest, when)
        if level == 'I' and not _DEVICE_INFO_RE.search(entry.splitlines()[0]):
            continue
        severity = (logging.ERROR if _entry_is_crash(entry)
                    else logging.INFO if level == 'I' else logging.WARNING)
        line = _device_event_text(entry)
        seen = events.setdefault(re.sub(r'\d+', '#', line), [when, severity, line, 0])
        seen[3] += 1
    return [(when, severity, line + (f' (x{count})' if count > 1 else ''))
            for when, severity, line, count in events.values()], newest


def check_playback_errors() -> None:
    """Watchdog tick (app.worker's scheduled job): copy what went wrong on each stick into
    FastChannels' own log, so a freeze can be looked into later without pulling logcat off
    the device while its small buffer (256 KB on Fire TV, minutes at most) still has it.

    Crashes are logged at ERROR; playback errors, freezes and rebuilds at WARNING; pauses,
    who sent them, and sleep/wake at INFO rather than DEBUG, because nobody has debug
    logging on when the freeze they later report happens (forum #4566). Kept small: normal
    playback logs nothing, repeats are folded, and each stick is limited per tick and per
    hour. Crashes are never dropped.

    Each adb server (this container's included) needs its own `adb connect` before
    `adb -s <address> shell ...` works, and this runs independently of any trigger.
    """
    if not AppSettings.get().fc_player_bridge_enabled:
        return
    r = _redis()
    for address, channel_key in _device_event_targets():
        try:
            _copy_device_events(r, address, channel_key)
        except Exception as e:
            logger.warning('[fc-player] could not copy player events from %s: %s', address, e)


def _copy_device_events(r, address: str, channel_key: str | None) -> None:
    unreachable_key = f'{_DEVICE_EVENTS_PREFIX}unreachable:{address}'
    if r.exists(unreachable_key):
        return
    try:
        subprocess.run(['adb', 'connect', address], capture_output=True,
                       timeout=_ADB_TIMEOUT, check=False)
        result = subprocess.run(['adb', '-s', address, 'shell', _DEVICE_EVENTS_CMD],
                                capture_output=True, timeout=_ADB_TIMEOUT, check=False,
                                text=True, errors='replace')
        output, problem = result.stdout or '', (result.stderr or '').strip()
    except subprocess.TimeoutExpired:
        output, problem = '', 'timed out'
    # The device's clock always comes first. The exit code says nothing: grep's is 1
    # when there is no line to copy.
    if not re.match(r'\d\d-\d\d \d\d:\d\d:\d\d\.000', output):
        r.set(unreachable_key, 1, ex=_DEVICE_EVENTS_UNREACHABLE_S)
        logger.debug('[fc-player] no player log from %s: %s', address, problem[:200] or 'no answer')
        return

    cursor_key = f'{_DEVICE_EVENTS_PREFIX}cursor:{address}'
    events, newest = _new_device_events(output, (r.get(cursor_key) or b'').decode() or None)
    # Saved first: a line that can't be logged must not come back every tick.
    r.set(cursor_key, newest, ex=int(_DEVICE_EVENTS_TUNED_WITHIN.total_seconds()))
    if not events:
        return

    hour_key = f'{_DEVICE_EVENTS_PREFIX}hour:{address}'
    used = int(r.get(hour_key) or 0)
    room = min(_DEVICE_EVENTS_PER_TICK, max(0, _DEVICE_EVENTS_PER_HOUR - used))
    crashes = [e for e in events if e[1] == logging.ERROR]
    others = [e for e in events if e[1] != logging.ERROR]
    for when, severity, line in sorted(crashes + others[:room]):
        logger.log(severity, '[fc-player] %s%s: %s%s [device time %s]', address,
                   f' ({channel_key})' if channel_key and channel_key not in line else '',
                   'app CRASHED: ' if severity == logging.ERROR else '', line, when[6:])
    dropped = len(others) - min(room, len(others))
    if dropped and used < _DEVICE_EVENTS_PER_HOUR:
        logger.warning('[fc-player] %s: %d more player lines not copied, to keep this log small. '
                       'Download logs in Device Controls has them all.', address, dropped)
    # The hour starts at the first line, and one past the limit marks it as reported.
    r.set(hour_key, 0, ex=3600, nx=True)
    r.incrby(hour_key, min(room, len(others)) + (1 if dropped else 0))


def check_audio_diagnostics() -> None:
    """Debug-logging companion to check_playback_errors(): copies the player's
    FCPlayer.Audio lines (chosen audio track, format changes, output encoding — e.g.
    AC3 passthrough vs decoded PCM — underruns, decoder/output errors) into
    FastChannels' log, so an audio complaint on a bridged channel can be matched to
    what the player did without pulling logcat off the device by hand. Only runs with
    debug logging on (Settings → System, or FC_DEBUG), logged at DEBUG; same
    configured-device scope and Redis last-seen bookkeeping as the error watchdog."""
    from .debug_flag import debug_logging_enabled
    if not is_configured() or not debug_logging_enabled():
        return
    try:
        address = _adb_address()
    except FcPlayerNotConfigured:
        return
    ok, text = _adb_shell(address, 'logcat', '-d', '-v', 'time',
                           '-s', f'{_AUDIO_LOG_TAG}:I', '*:S')
    if not ok or not text.strip():
        return
    entries = [e for e in _group_logcat_entries(text) if _AUDIO_LOG_TAG in e]
    if not entries:
        return
    try:
        r = _redis()
        last_seen = (r.get(_LAST_AUDIO_LOGCAT_LINE_KEY) or b'').decode() or None
    except Exception as e:
        logger.warning('[fc-player] audio-diagnostics redis read failed: %s', e)
        return
    if last_seen and last_seen in entries:
        new_entries = entries[entries.index(last_seen) + 1:]
    else:
        # First run or the buffer rolled over: the last tune's worth, not a backlog.
        new_entries = entries[-8:]
    for entry in new_entries:
        logger.debug('[fc-player][audio] %s', _entry_summary(entry))
    try:
        r.set(_LAST_AUDIO_LOGCAT_LINE_KEY, entries[-1])
    except Exception as e:
        logger.warning('[fc-player] audio-diagnostics redis write failed: %s', e)


def trigger_channel(manifest_url: str, license_url: str | None = None, *, name: str = 'FastChannels',
                     channel_key: str | None = None, adb_address: str | None = None) -> bool:
    """Tell the FastChannels Player app to start playing this stream right now.

    manifest_url should already be the fully-resolved play URL (same shape
    _get_playback_info() hands to the watch page — the DRM dash.mpd proxy route for DRM
    channels, the generic play-proxy .m3u8 URL otherwise). Returns True if adb
    acknowledged the am start call — not proof playback actually started; there is no
    separate confirm_playback() here since there's no remote-control channel to poll.

    channel_key (f'{source_name}:{channel_id}') is used both for idle-stop tracking
    (when enabled) and for the block-boundary watchdog's per-channel tracking (always
    on regardless of idle-stop — see _note_active_channel_key).

    adb_address overrides the single configured device for this one trigger — ah4c
    supplies it (per allocated tuner) when it's fronting more than one streaming
    stick. When set, idle-stop tracking is skipped (it's single-device global state,
    and the ah4c stop script already force-stops each stick on its own disconnect) —
    but the block-boundary watchdog tracks this trigger regardless, keyed by
    channel_key rather than a single shared slot, specifically so N concurrent
    ah4c tuners each get independently watched (confirmed live 2026-09-15 that a
    single shared slot silently meant the watchdog never engaged at all for any
    multi-tuner setup, since adb_address is never None there).
    """
    address = adb_address or _adb_address()
    drm = bool(license_url)
    started_at = time.time()

    if channel_key:
        if adb_address is None and idle_stop_enabled():
            note_trigger(channel_key)
        _note_active_channel_key(channel_key, address)
    from .bridge_devices import remember_tune
    remember_tune(address, channel_key)

    try:
        subprocess.run(
            ['adb', 'connect', address],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False,
        )
        # A sleeping device (e.g. ah4c's "sleep all" button) accepts the am start below
        # but never plays. KEYCODE_WAKEUP is a no-op when already awake — unlike
        # KEYCODE_POWER, which toggles. Best-effort: a failed wake shouldn't block the tune.
        woke, wake_output = _adb_shell(address, 'input', 'keyevent', 'KEYCODE_WAKEUP')
        if not woke:
            logger.debug('[fc-player] trigger_channel wake failed: %s', wake_output)
        # `adb shell` reconstructs everything after "shell" into a single string that gets
        # handed to the DEVICE's own shell for interpretation — passing each arg as a separate
        # Python list element does NOT preserve argv boundaries the way a local subprocess.run
        # call would. Confirmed live 2026-08-24: an unescaped "$100000 Pyramid" title lost its
        # "$1" to the remote shell's own variable expansion and the trailing word bled into the
        # next flag, corrupting --ez drm too. Build one explicitly shell-quoted command string
        # instead so the remote shell sees exactly the literal values intended.
        remote_cmd = ' '.join([
            'am', 'start',
            '-n', shlex.quote(_PLAYER_COMPONENT),
            '--es', 'stream_url', shlex.quote(manifest_url),
            '--es', 'title', shlex.quote(name),
            # Identifies this tune to the app's warm-stop command. ah4c's stop
            # hook supplies the same value, allowing the app to ignore a stop
            # that arrives late after a newer tune has already started.
            '--es', 'channel_key', shlex.quote(channel_key or ''),
            '--ez', 'drm', 'true' if drm else 'false',
            '--ez', 'captions', 'true' if captions_enabled() else 'false',
            # Players older than 5.2.13 ignore this extra and keep their default.
            '--es', 'audio_mode', shlex.quote(audio_mode()),
        ])
        if drm:
            remote_cmd += ' --es license_url ' + shlex.quote(license_url)
        result = subprocess.run(
            ['adb', '-s', address, 'shell', remote_cmd],
            capture_output=True, timeout=_ADB_TIMEOUT, check=False, text=True,
        )
    except Exception as e:
        logger.warning('[fc-player] trigger_channel adb call failed: %s', e)
        return False

    ok = result.returncode == 0 and 'Error' not in (result.stdout or '') and 'Exception' not in (result.stdout or '')
    if not ok:
        logger.warning('[fc-player] trigger_channel am start failed: rc=%s stdout=%s stderr=%s',
                        result.returncode, (result.stdout or '').strip(), (result.stderr or '').strip())
    else:
        # An acknowledged launch says nothing about the device reaching us for the stream.
        from .stick_network import note_tune
        note_tune(address, manifest_url, name, started_at)
    return ok


PLAYER_PACKAGE = 'com.fastchannels.player'


class PlayerPrepareError(RuntimeError):
    """No playable manifest/license pair for this channel. The message is safe to
    log: it never carries a resolved URL."""


def prepare_player_extras(channel, base_url: str) -> dict:
    """The PlaybackActivity intent extras for one channel, without touching a device.

    Shared by our adb trigger (play_fc_player_bridge) and external tuners
    (/api/external-player/v1/prepare), so both always hand the Player the same
    manifest and license pairing. base_url is the address the Player reaches us
    at; relative proxy routes are made absolute against it. Needs a request
    context (_get_playback_info reads request.host_url for some sources).

    The keys match trigger_channel's am start extras; license_url is present only
    for DRM channels.
    """
    from urllib.parse import quote, urljoin
    from .routes.api_playback import _get_playback_info
    from .scrapers.amazon_prime_free import AMAZON_DRM_SOURCES

    base = base_url.rstrip('/') + '/'
    source_name = channel.source.name
    if source_name in AMAZON_DRM_SOURCES:
        # The HD DASH route and its license have to be used together.
        encoded_id = quote(channel.source_channel_id, safe='')
        manifest_url = f'/play/{source_name}/{encoded_id}/dash.mpd?hd=1'
        license_url = f'/play/{source_name}/license?channel_id={encoded_id}&hd=1'
    else:
        info = _get_playback_info(channel, fast_mode=False)
        manifest_url = info.get('preview_url') or info.get('play_url') or ''
        license_url = info.get('license_url') or None
        if source_name == 'hulu_live' and manifest_url:
            # The Player's hardware CDM gets Hulu's 1080p (L1) manifest.
            manifest_url += '?hd=1'
    if not manifest_url:
        raise PlayerPrepareError('no manifest URL resolved')
    manifest_url = urljoin(base, manifest_url.lstrip('/')) if manifest_url.startswith('/') else manifest_url
    if license_url and license_url.startswith('/'):
        license_url = urljoin(base, license_url.lstrip('/'))

    extras = {
        'stream_url': manifest_url,
        'title': channel.name or 'FastChannels',
        'channel_key': f'{source_name}:{channel.source_channel_id}',
        'drm': bool(license_url),
        'captions': captions_enabled(),
        'audio_mode': audio_mode(),
    }
    if license_url:
        extras['license_url'] = license_url
    return extras
