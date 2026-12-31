"""Built-in capture add-on (beta): Google Chrome inside the FastChannels container
plays our own /watch/<id>?capture=1 page, and FFmpeg captures the virtual display
and audio sink to HLS.

Opt-in. Nothing here runs or downloads until someone clicks Install on the Bridge
page. The add-on lives entirely under ADDON_DIR on the /data volume:

    config.json   what the user chose (enabled, tuner count, quality)
    status.json   install state, written only by the daemon's installer
    debs/         cached .deb files (Chrome from Google, PulseAudio/FFmpeg from
                  Debian), so a recreated container reinstalls without re-downloading
    profiles/     one persistent Chrome profile per tuner (keeps Widevine registered)

The daemon (python -m app.capture.daemon, started by entrypoint.sh) owns the
install, the tuner pool and the capture sessions. It listens on 127.0.0.1 only;
FastChannels talks to it through daemon_request() and serves the HLS segments
itself, straight from SESSION_ROOT, so long-running streams never pin a gunicorn
worker (workers recycle every 250 requests).

Loading /watch from http://127.0.0.1 is what makes this work without HTTPS:
loopback is a secure context, so Widevine/EME is allowed. Google ships Chrome for
Linux on amd64 and arm64, so the add-on is unavailable on other architectures
(arm64 is experimental).
"""
from __future__ import annotations

import json
import os
import platform
import re
import subprocess
import tempfile
import time

ADDON_DIR = os.environ.get('FC_CAPTURE_DIR', '/data/addons/capture')
CONFIG_PATH = os.path.join(ADDON_DIR, 'config.json')
STATUS_PATH = os.path.join(ADDON_DIR, 'status.json')
RESTRICTED_PATH = os.path.join(ADDON_DIR, 'restricted.json')
DEBS_DIR = os.path.join(ADDON_DIR, 'debs')
PROFILES_DIR = os.path.join(ADDON_DIR, 'profiles')
HOME_DIR = os.path.join(ADDON_DIR, 'home')

# Live HLS output; tmpfs-backed /tmp is fine, it's a few seconds of video per tuner.
SESSION_ROOT = os.environ.get('FC_CAPTURE_SESSION_ROOT', '/tmp/fc-capture')

DAEMON_HOST = '127.0.0.1'
DAEMON_PORT = int(os.environ.get('FC_CAPTURE_PORT', '5591'))

# FastChannels as the tuners' Chrome sees it: loopback, so EME needs no HTTPS.
WATCH_BASE = os.environ.get('FC_CAPTURE_WATCH_BASE', 'http://127.0.0.1:5523')

CHROME_BIN = '/usr/bin/google-chrome-stable'

# Sources whose license servers refuse Linux Chrome.
#   peacock — HTTP 400 OVP_00114 "Unsupported browser/client" on every license request.
#             Verified 2026-12-12 against Peacock's own web player (signed as NBCU-WEB-v8)
#             in Linux Chrome: playout and certificate succeed, acquirelicense gets the
#             same refusal, so no request of ours can pass. Chrome on Windows is licensed
#             through our license proxy with the same Android-signed request, as are
#             Android CDMs (FastChannels Player): the refusal is of the CDM's own
#             platform_name=Linux. Linux ARM64 Chrome is untested.
# The three that the 2026-11-19/20 spike found were our request, not Linux Chrome:
#   dazn_tve — HTTP 403 code 10802 "Device not allowed to receive a license". The license
#              server checks that the request's user agent platform matches the CDM's own
#              (client_info platform_name); we always presented a Mac. dazn_tve.py now sends
#              the browser's platform, and capture plays at 720p.
# hbomax was excluded here until 2026-11-21. Its license server refuses any request that
# lists key ids above a software (L3) CDM's tier (the manifest's PSSH names six; HBO's own
# player asks for the two SD/audio ones on Linux Chrome), answering HTTP 400
# vmp_platform_not_verified. fc_player.js now trims the key list on desktop Linux, so capture
# works, at SD (576p): that is all a software CDM is allowed. cnn_tve (same Warner license
# stack, same six key ids) had the identical failure and the identical fix, verified 2026-11-21.
# discovery_tve joined that stack in 6.5.5 and needed it too (verified 2026-12-30).
# Also verified working that day: philo, roku, versant_tve, vix, tennis_tve.
INCOMPATIBLE_SOURCES = frozenset({'peacock'})

# Sources with no stream of their own to hand a player: the provider's website has to
# run in a real browser, signed in (app/capture/sites.py). Built-in Capture plays
# them; the device bridges (FastChannels Player, ah4c) cannot. PrismCast might, with
# its own YouTube TV tuning and sign-in: not wired up or tested yet, so its playlists
# leave them out.
SITE_SOURCES = frozenset({'youtubetv'})

# Most captures of one such source at once, by default. YouTube TV: the base plan's 3
# simultaneous streams; 4K Plus is unlimited at home, so the user may raise it on the
# source's card (config 'site_streams', see site_stream_limit()). One sign-in serves
# every tuner: each gets a copy of the signed-in tuner's profile (daemon._clone_signin).
SITE_STREAM_LIMITS = {'youtubetv': 3}

# Which tuners are signed in to which site, and the watch links seen for its
# channels. Written only by the daemon.
SITES_PATH = os.path.join(ADDON_DIR, 'sites.json')

# Single channels whose license keys come back 'output-restricted' (the content owner
# requires a hardware-protected player), within an otherwise working source. Fubo was
# first excluded wholesale on one such channel (ABC News Live); 18 of 18 random Fubo
# channels then played (2026-11-20). The daemon records these as it meets them
# (mark_restricted) and capture playlists skip them; entries expire so a policy change
# is picked up again.
RESTRICTED_TTL_SECONDS = 30 * 24 * 3600

QUALITY_PRESETS = {
    # name: (width, height, fps, video kbps). fps is captured as NTSC (x1000/1001)
    # to match broadcast sources; a 59.94 source grabbed at exactly 60 repeats a frame
    # every ~17 s.
    '720p30': (1280, 720, 30, 4000),
    '720p60': (1280, 720, 60, 6000),
    '1080p30': (1920, 1080, 30, 7000),
    '1080p60': (1920, 1080, 60, 10000),
}

# How many 1 s segments a session starts with before the usual 2 s ones. A tune waits
# for three segments and players start about three from the live edge, so 'fast' is
# ready ~3 s sooner and leaves the player ~3 s behind instead of ~6. (Longer segments
# for more buffer made a channel change take 19.7 s, past Channels DVR's limit.)
STARTUP_PRESETS = {
    'fast': 8,
    'standard': 0,
}

DEFAULT_CONFIG = {
    'enabled': True,
    'max_tuners': 2,
    'quality': '720p60',
    'encoder': 'auto',      # 'auto' = GPU (VA-API/NVENC) when it works, else x264; 'cpu' = x264 only
    # Warm: each tuner's Chrome stays open between tunes (~0.6 GB each, ~2 s to
    # playing). Cold: Chrome closes after COLD_IDLE_SECONDS without a tune and the
    # next tune starts it first.
    'keep_warm': True,
    'startup': 'standard',  # a STARTUP_PRESETS name; applies from the next tune
    # What the bridge-only capture playlists point to: 'hls', or 'ts' (experimental,
    # /play/capture/<id>.ts: one MPEG-TS stream that can wait out a slow tune).
    'stream_format': 'hls',
    # Experimental (issue #123): read the page's caption track and add it to the
    # output as CEA-608 closed captions. Applies from the next tune.
    'captions': False,
    # Experimental (issue #144): grab each picture when Chrome paints it
    # (paintgrab.py), not on a timer. 60 fps only. Applies from the next tune.
    'smooth_motion': False,
    # {site: most streams at once}, overriding SITE_STREAM_LIMITS. Not a pool setting:
    # changing it restarts nothing.
    'site_streams': {},
}
# Settings whose default may change: saved only once someone has changed them.
FOLLOW_DEFAULT = ('smooth_motion',)
COLD_IDLE_SECONDS = int(os.environ.get('FC_CAPTURE_COLD_IDLE_SECONDS', '300'))  # env: testing only
ENCODERS = ('auto', 'cpu')

# VA-API H.264 needs ~1.5x x264-veryfast's bitrate for the same quality (2026-11-19
# A/B on Intel N95 Quick Sync vs a lossless reference: 6M 41.8 dB, 9M ~44 dB, x264 6M 42.8 dB).
GPU_BITRATE_FACTOR = 1.5


def docker_desktop_vm() -> bool:
    """Docker Desktop's own Linux VM (macOS, Linux, Windows with Hyper-V). Windows
    on WSL2, the one Docker Desktop that can pass a GPU, runs Microsoft's kernel."""
    return 'linuxkit' in os.uname().release


def no_gpu_reason() -> str:
    """Why GPU encoding can't be used here whatever the compose file passes in,
    or '' when it can. Such servers get no GPU drivers and no GPU setup advice."""
    if deb_arch() == 'arm64':
        # Not just untested: Debian has no Intel driver for ARM, so asking apt for
        # the usual driver set fails the whole install.
        return "GPU encoding isn't supported on ARM"
    if docker_desktop_vm():
        return "Docker Desktop can't pass a GPU to containers here"
    return ''


def render_node() -> str | None:
    """The first DRM render node passed into the container, if any. Docker only
    exposes one when the compose file maps /dev/dri, so this is the user's opt-in."""
    if no_gpu_reason():
        return None
    try:
        nodes = sorted(n for n in os.listdir('/dev/dri') if n.startswith('renderD'))
    except OSError:
        return None
    return f'/dev/dri/{nodes[0]}' if nodes else None

# Docker on Windows (WSL2) has no real /dev/dri GPU: the render node there is
# vgem, and the GPU is reached through /dev/dxg plus Microsoft's D3D12 libraries
# in /usr/lib/wsl/lib, using Mesa's d3d12 VA-API driver. Verified 2026-11-21 on a
# Ryzen 5 PRO 5650U with Docker Desktop: needs GALLIUM_DRIVER=d3d12 to initialise
# and Mesa 26 (trixie-backports) to encode; Mesa 25.0.7 segfaults on the first
# frame. Low-power mode isn't offered.
WSL_LIB_DIR = '/usr/lib/wsl/lib'
WSL_VAAPI_ENV = {'GALLIUM_DRIVER': 'd3d12', 'LIBVA_DRIVER_NAME': 'd3d12', 'LD_LIBRARY_PATH': WSL_LIB_DIR}
WSL_MESA_MIN_MAJOR = 26
# /dev/dxg hands the container every GPU Windows has, and Mesa's d3d12 driver uses
# the first one Windows lists. Mesa picks a different one when this variable names
# it (a substring of the adapter name, e.g. "Intel" or "AMD"). FFmpeg runs with a
# fixed environment, so a value set in compose is passed through here on purpose.
WSL_ADAPTER_VAR = 'MESA_D3D12_DEFAULT_ADAPTER_NAME'


def wsl_gpu() -> bool:
    """The container was given the Windows GPU bridge (/dev/dxg)."""
    return os.path.exists('/dev/dxg')


def wsl_vaapi_env() -> dict:
    """WSL_VAAPI_ENV plus the user's GPU choice, if compose sets one."""
    adapter = (os.environ.get(WSL_ADAPTER_VAR) or '').strip()
    return {**WSL_VAAPI_ENV, WSL_ADAPTER_VAR: adapter} if adapter else dict(WSL_VAAPI_ENV)


def wsl_libs_present() -> bool:
    return os.path.exists(os.path.join(WSL_LIB_DIR, 'libd3d12.so'))

MAX_TUNERS_LIMIT = 8


def nvidia_libs() -> list[str]:
    """NVIDIA driver libraries the container runtime put into the container (the
    image ships none): 'libnvidia-encode.so.1' needs the video capability,
    'libnvidia-ml.so.1' comes with utility."""
    try:
        out = subprocess.run(['/sbin/ldconfig', '-p'], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    return sorted(set(re.findall(r'\b(libnvidia-(?:encode|ml)\.so\.1)\b', out or '')))


def nvidia_cuda_registered() -> bool:
    """libcuda.so.1 registered with ldconfig. NVENC loads it next to libnvidia-encode
    (it comes with the compute capability). Report-only: detection doesn't use it."""
    try:
        out = subprocess.run(['/sbin/ldconfig', '-p'], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return False
    return bool(re.search(r'\blibcuda\.so\.1\b', out or ''))


def nvidia_driver_version() -> str:
    """The host's NVIDIA driver version ('580.95.05'), or ''. For reports where
    nvidia-smi is missing from the container: the kernel module's /proc file when
    the runtime mounted it, else the versioned file name behind libnvidia-ml.so.1."""
    try:
        with open('/proc/driver/nvidia/version') as f:
            m = re.search(r'Kernel Module.*?\s(\d{3,}\.\d+(?:\.\d+)?)\s', f.readline())
        if m:
            return m.group(1)
    except OSError:
        pass
    import glob
    for g in ('/usr/lib/*-linux-gnu/libnvidia-ml.so.*', '/usr/lib64/libnvidia-ml.so.*',
              '/usr/local/nvidia/lib*/libnvidia-ml.so.*'):
        for p in sorted(glob.glob(g)):
            m = re.search(r'\.so\.(\d{3,}\.\d+(?:\.\d+)?)$', os.path.realpath(p))
            if m:
                return m.group(1)
    return ''


# Where a container runtime may put NVIDIA's encode library without registering it
# with ldconfig: Docker on Windows mounts the Windows driver store under /usr/lib/wsl.
_NVIDIA_LIB_GLOBS = ('/usr/lib/wsl/lib/libnvidia-encode.so*', '/usr/lib/wsl/drivers/*/libnvidia-encode.so*',
                     '/usr/local/nvidia/lib*/libnvidia-encode.so*', '/usr/lib/*-linux-gnu/libnvidia-encode.so*')


def nvidia_lib_paths() -> list[str]:
    """Every libnvidia-encode found on disk, registered with ldconfig or not. For
    detection on Windows and for nvidia_env(), which points FFmpeg at unregistered ones."""
    import glob
    return sorted({p for g in _NVIDIA_LIB_GLOBS for p in glob.glob(g)})


def nvidia_env() -> dict:
    """Extra environment FFmpeg needs to load NVENC: {} normally. Docker Desktop
    4.102 (NVIDIA Container Toolkit 1.20) mounts the Windows driver store under
    /usr/lib/wsl/drivers without registering it with ldconfig (forum #4288), so
    FFmpeg's dlopen of libnvidia-encode.so.1 / libcuda.so.1 fails. Point the
    loader at the folders the libraries are in, WSL's own lib dir first (libcuda
    there forwards to the driver store and needs libdxcore beside it)."""
    if 'libnvidia-encode.so.1' in nvidia_libs():
        return {}
    dirs = [os.path.dirname(p) for p in nvidia_lib_paths()]
    if not dirs:
        return {}
    if os.path.isdir(WSL_LIB_DIR):
        dirs.insert(0, WSL_LIB_DIR)
    return {'LD_LIBRARY_PATH': ':'.join(dict.fromkeys(dirs))}


def gpu_signs() -> list[str]:
    """What suggests a GPU was passed into the container, read without trusting
    no_gpu_reason(), so a wrong "no GPU possible" call can be seen in the report."""
    signs = [p for p in ('/dev/dxg', '/dev/nvidiactl') if os.path.exists(p)]
    try:
        signs += [f'/dev/dri/{n}' for n in sorted(os.listdir('/dev/dri')) if n.startswith('renderD')]
    except OSError:
        pass
    if nvidia_visible_devices():
        signs.append(f'NVIDIA_VISIBLE_DEVICES={nvidia_visible_devices()}')
    signs += nvidia_libs()
    return signs


# The last setup GPU encoding passed its test on, so a report after an upgrade can say
# what changed since (Docker Desktop updates bring a new kernel and driver mounts).
GPU_LAST_GOOD_PATH = os.path.join(ADDON_DIR, 'gpu_last_good.json')


def read_gpu_last_good() -> dict:
    return _read_json(GPU_LAST_GOOD_PATH)


def write_gpu_last_good(data: dict) -> None:
    _write_json(GPU_LAST_GOOD_PATH, data)


def nvidia_visible_devices() -> str:
    """NVIDIA_VISIBLE_DEVICES when it names a GPU, else ''."""
    value = os.environ.get('NVIDIA_VISIBLE_DEVICES') or ''
    return '' if value in ('void', 'none') else value


def nvidia_present() -> bool:
    """An NVIDIA GPU handed to the container (runtime: nvidia, --gpus or a compose
    device reservation). Linux creates /dev/nvidiactl. Docker Desktop on Windows
    doesn't (the GPU comes through /dev/dxg) and may leave NVIDIA_VISIBLE_DEVICES
    unset or 'void', so there the injected driver libraries are the sign, registered
    with ldconfig or not (nvidia_env() covers the unregistered case)."""
    if os.path.exists('/dev/nvidiactl') or nvidia_visible_devices():
        return True
    return os.path.exists('/dev/dxg') and bool(nvidia_libs() or nvidia_lib_paths())


_PCI_VENDORS = {'0x8086': 'Intel', '0x1002': 'AMD', '0x10de': 'NVIDIA'}


def gpu_info() -> dict:
    """Which GPU the container can see, before anything is installed or tested:
    {'vendor': 'Intel'|'AMD'|'NVIDIA'|'', 'via': 'dri'|'wsl'|'nvidia'|''}. Only a
    hint for the Bridge panel; the daemon's test encode decides what's actually used.
    'unavailable' is no_gpu_reason()."""
    reason = no_gpu_reason()
    if reason:
        return {'vendor': '', 'via': '', 'unavailable': reason}
    node = render_node()
    if node and wsl_gpu():
        # Windows hides the vendor behind D3D12 (the node's sysfs device is vgem).
        return {'vendor': 'GPU', 'via': 'wsl'}
    if node:
        try:
            with open(f'/sys/class/drm/{os.path.basename(node)}/device/vendor') as fp:
                vendor = _PCI_VENDORS.get(fp.read().strip().lower(), '')
        except OSError:
            vendor = ''
        if vendor != 'NVIDIA':
            return {'vendor': vendor or 'GPU', 'via': 'dri'}
    if nvidia_present():
        return {'vendor': 'NVIDIA', 'via': 'nvidia'}
    return {'vendor': '', 'via': ''}


def gpu_choices() -> list[dict]:
    """The GPUs the container could encode on, {'vendor', 'node'}: each real
    /dev/dri render node, plus NVIDIA handed over by the toolkit without one
    (node None). NVIDIA appears at most once. Virtual display adapters (VMs) aren't GPUs and are left out.
    Empty on Windows, where the vendor is hidden behind D3D12."""
    if no_gpu_reason() or wsl_gpu():
        return []
    try:
        nodes = sorted(n for n in os.listdir('/dev/dri') if n.startswith('renderD'))
    except OSError:
        nodes = []
    out = []
    for name in nodes:
        try:
            with open(f'/sys/class/drm/{name}/device/vendor') as fp:
                vendor = _PCI_VENDORS.get(fp.read().strip().lower())
        except OSError:
            vendor = None
        # NVENC can't be pointed at one of several NVIDIA cards, so they count once.
        if vendor and not (vendor == 'NVIDIA' and any(g['vendor'] == 'NVIDIA' for g in out)):
            out.append({'vendor': vendor, 'node': f'/dev/dri/{name}'})
    # The device, not NVIDIA_VISIBLE_DEVICES: that can be set with no card behind it.
    if os.path.exists('/dev/nvidiactl') and not any(g['vendor'] == 'NVIDIA' for g in out):
        out.append({'vendor': 'NVIDIA', 'node': None})
    return out


def deb_arch() -> str:
    machine = platform.machine().lower()
    return 'arm64' if machine in ('aarch64', 'arm64') else 'amd64'


def supported_platform() -> bool:
    return platform.machine().lower() in ('x86_64', 'amd64', 'aarch64', 'arm64')


def experimental_notice() -> str:
    """What the install step warns about on setups capture hasn't been proven on,
    or ''. A Mac can't be identified for certain from inside a container: ARM in
    Docker Desktop's VM is the closest there is."""
    arm = deb_arch() == 'arm64'
    if arm and docker_desktop_vm():
        what = 'This looks like an Apple Silicon Mac.'
    elif arm:
        what = 'This is an ARM machine (an Apple Silicon Mac, Raspberry Pi or ARM NAS, for example).'
    elif docker_desktop_vm():
        what = 'This is Docker Desktop without Windows WSL2 (an Intel Mac, for example).'
    else:
        return ''
    cores = os.cpu_count() or 0
    few = f' It has {cores} CPU core{"" if cores == 1 else "s"} available: expect stuttering.' if 0 < cores < 4 else ''
    return (f'{what} Built-in Capture is experimental here and encodes on the CPU only. '
            f'Plan on at least 4 CPU cores for one 720p 60 fps channel.{few}')


def _read_json(path: str) -> dict:
    try:
        with open(path, encoding='utf-8') as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_json(path: str, data: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix='.tmp-')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fp:
            json.dump(data, fp, indent=2, sort_keys=True)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    cfg.update({k: v for k, v in _read_json(CONFIG_PATH).items() if k in DEFAULT_CONFIG})
    return normalize_config(cfg)


def normalize_config(cfg: dict) -> dict:
    out = dict(DEFAULT_CONFIG)
    out['enabled'] = bool(cfg.get('enabled', out['enabled']))
    try:
        tuners = int(cfg.get('max_tuners', out['max_tuners']))
    except (TypeError, ValueError):
        tuners = out['max_tuners']
    out['max_tuners'] = max(1, min(MAX_TUNERS_LIMIT, tuners))
    quality = cfg.get('quality')
    out['quality'] = quality if quality in QUALITY_PRESETS else out['quality']
    encoder = cfg.get('encoder')
    out['encoder'] = encoder if encoder in ENCODERS else out['encoder']
    out['keep_warm'] = bool(cfg.get('keep_warm', out['keep_warm']))
    startup = cfg.get('startup')
    out['startup'] = startup if startup in STARTUP_PRESETS else out['startup']
    out['stream_format'] = 'ts' if cfg.get('stream_format') == 'ts' else 'hls'
    out['captions'] = bool(cfg.get('captions', out['captions']))
    out['smooth_motion'] = bool(cfg.get('smooth_motion', out['smooth_motion']))
    streams = cfg.get('site_streams') if isinstance(cfg.get('site_streams'), dict) else {}
    out['site_streams'] = {}
    for site, n in streams.items():
        try:
            n = int(n)
        except (TypeError, ValueError):
            continue
        if site in SITE_SOURCES:
            out['site_streams'][site] = max(1, min(MAX_TUNERS_LIMIT, n))
    return out


def site_stream_limit(site: str, cfg: dict | None = None) -> int:
    """Most captures of this site at once: the user's setting, else the default."""
    cfg = cfg or read_config()
    return cfg['site_streams'].get(site) or SITE_STREAM_LIMITS.get(site, 1)


def write_config(cfg: dict) -> dict:
    cfg = normalize_config(cfg)
    saved = dict(cfg)
    # The Bridge page sends every setting on each save. Keep one nobody has changed
    # out of the file, so that install follows the default if it changes later.
    for key in FOLLOW_DEFAULT:
        if key not in _read_json(CONFIG_PATH) and cfg[key] == DEFAULT_CONFIG[key]:
            del saved[key]
    _write_json(CONFIG_PATH, saved)
    return cfg


def read_status() -> dict:
    status = _read_json(STATUS_PATH)
    status.setdefault('state', 'not_installed')
    return status


def write_status(state: str, message: str = '', **extra) -> dict:
    status = {'state': state, 'message': message, 'updated_at': int(time.time())}
    status.update(extra)
    _write_json(STATUS_PATH, status)
    return status


def restricted_channels() -> dict[int, dict]:
    """{channel_id: {reason, at}} for channels recorded as output-restricted within
    RESTRICTED_TTL_SECONDS."""
    now = time.time()
    out = {}
    for key, entry in _read_json(RESTRICTED_PATH).items():
        try:
            if isinstance(entry, dict) and now - float(entry.get('at', 0)) < RESTRICTED_TTL_SECONDS:
                out[int(key)] = entry
        except (TypeError, ValueError):
            continue
    return out


def restricted_channel_ids() -> frozenset:
    return frozenset(restricted_channels())


def mark_restricted(channel_id: int, reason: str) -> None:
    """Record a channel whose keys the license server restricts to hardware players.
    Written only by the capture daemon (one process), so no lock is needed."""
    entries = {str(k): v for k, v in restricted_channels().items()}
    entries[str(int(channel_id))] = {'reason': reason[:200], 'at': int(time.time())}
    _write_json(RESTRICTED_PATH, entries)


def is_restricted_error(message: str) -> bool:
    """A page error meaning this channel's keys are restricted for software Widevine
    (Shaka 4012 with output-restricted key status), as opposed to a transient failure."""
    return 'output-restricted' in (message or '')


def is_installed() -> bool:
    return read_status().get('state') == 'installed'


def is_active() -> bool:
    """Switched on and installed, or being (re)installed: the capture playlists and
    /play/capture routes serve, and DRM channels count it as a bridge.

    'installing' counts so an Update Chrome or the reinstall after a container
    update doesn't read as the add-on going away: that would re-run DRM bridge
    eligibility and, where Built-in Capture is the only method, disable every DRM
    channel for a minute. Tunes during it get "tuners are starting".
    """
    return (read_status().get('state') in ('installed', 'installing')
            and read_config().get('enabled', False))


def daemon_request(method: str, path: str, *, timeout: float = 5.0, **kwargs):
    """JSON call to the local capture daemon. Returns (status_code, dict); (0, {...})
    when the daemon isn't reachable (old image without the entrypoint hook, or it's
    restarting)."""
    import requests
    url = f'http://{DAEMON_HOST}:{DAEMON_PORT}{path}'
    try:
        r = requests.request(method, url, timeout=timeout, **kwargs)
    except requests.RequestException as e:
        return 0, {'error': f'capture service unreachable ({type(e).__name__})'}
    try:
        body = r.json()
    except ValueError:
        body = {'error': r.text[:300]}
    return r.status_code, body if isinstance(body, dict) else {'data': body}
