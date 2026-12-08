"""Capture add-on daemon: python -m app.capture.daemon (started by entrypoint.sh).

Always running, mostly idle. When the add-on is installed and enabled it keeps a
pool of warm tuners; each is one Xvfb display, one PulseAudio null sink and one
Google Chrome (persistent profile, so Widevine is registered before the first
tune). A capture session drives a tuner's Chrome to /watch/<id>?capture=1 over
the DevTools protocol, waits for the page to report that video is playing, then
runs FFmpeg (x11grab + pulse -> H.264/AAC HLS) into SESSION_ROOT/<session>/.

FastChannels serves that HLS itself (app/routes/capture.py), so this process
only answers short control calls on 127.0.0.1:
    GET  /health             install state, config, tuners, sessions
    POST /sessions           {"channel_id": N[, "site", "key"]} -> start or keep alive a session
    POST /sessions/release   {"channel_id": N} -> a browser viewer left: free its tuner now
    POST /sites/<site>/signin, .../signin/input, .../signin/stop, .../signout
    GET  /sites/<site>/signin, .../signin/shot
    POST /sites/<site>/guide channel list and guide from a signed-in tuner
    POST /install            install / reinstall the packages
    POST /update-chrome      re-download Chrome and reinstall
    POST /uninstall          stop everything and remove the add-on

A session ends when nothing has polled it for SESSION_IDLE_SECONDS (Channels DVR
re-fetches the playlist every couple of seconds while a client is watching).
Tuners, Chrome and FFmpeg all run as the unprivileged 'fccapture' user at lower
CPU priority than FastChannels itself.
"""
from __future__ import annotations

import base64
import glob
import json
import logging
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import requests

from . import (CHROME_BIN, DAEMON_HOST, DAEMON_PORT, PROFILES_DIR, HOME_DIR,
               INCOMPATIBLE_SOURCES, QUALITY_PRESETS, SESSION_ROOT, WATCH_BASE,
               GPU_BITRATE_FACTOR, is_restricted_error, mark_restricted, read_config, read_status,
               render_node, gpu_choices, supported_platform, COLD_IDLE_SECONDS,
               deb_arch, docker_desktop_vm, no_gpu_reason,
               STARTUP_PRESETS, SITE_SOURCES, SITE_STREAM_LIMITS, site_stream_limit,
               WSL_MESA_MIN_MAJOR, WSL_VAAPI_ENV, wsl_gpu, wsl_libs_present,
               nvidia_libs, nvidia_present, nvidia_lib_paths, nvidia_env, gpu_signs,
               read_gpu_last_good, write_gpu_last_good)
from . import installer, pageurl, sites

logger = logging.getLogger('app.capture')

RUN_DIR = '/tmp/fc-capture-run'
PULSE_SOCKET = os.path.join(RUN_DIR, 'pulse.sock')
DISPLAY_BASE = 70          # tuner n uses X display :70+n (Camoufox sign-ins use xvfb-run's own)
CDP_PORT_BASE = 9470       # tuner n's DevTools port, bound to 127.0.0.1
WIDEVINE_SETTLE_SECONDS = 6
# A page channel that draws with WebGL (Mapbox maps, for one). The container has no
# GPU, and Chrome blocks the only renderer it finds (Mesa llvmpipe, software), so
# WebGL is off on every tuner. These turn it on with llvmpipe while keeping the
# window compositing on software as usual. Only the tuner running such a channel
# gets them, and only for that session: the rest of capture never runs this way.
WEBGL_CHROME_FLAGS = ['--ignore-gpu-blocklist', '--disable-gpu-compositing']
TUNE_TIMEOUT_SECONDS = 40
NAVIGATE_RETRY_SECONDS = 20   # second try at a page load Chrome was slow to answer (_navigate)
SESSION_IDLE_SECONDS = 45
TUNER_RETRY_SECONDS = 30
PULSE_START_SECONDS = 30   # generous: a 2-core NAS is slow right after an install
POOL_RETRY_SECONDS = 60    # after a failed pool start, doubling up to 10 minutes
PREEMPT_IDLE_SECONDS = 6   # unpolled this long + another channel wants the tuner = client is gone
# A released session (its preview was closed) stops once unpolled this much longer than
# PREEMPT_IDLE_SECONDS: time for any other viewer of it (polling every ~2 s) to re-touch it.
RELEASE_GRACE_SECONDS = 4
STALL_RELOAD_SECONDS = 20
_STALL_STATE_KEYS = ('current_time', 'decoded', 'dropped', 'ready_state', 'paused', 'muted', 'buffer_s',
                     'video_size', 'keys')
GPU_STALL_SECONDS = 15      # GPU ffmpeg alive but no frame out this long = driver hang
FAILED_SESSION_TTL = 60
NICE_CHROME = 5
NICE_FFMPEG = 10
SIGNIN_TIMEOUT_SECONDS = 600
GUIDE_TIMEOUT_SECONDS = 90
SITE_SWITCH_SECONDS = 6       # an in-page channel change slower than this: load the page
SITE_PARK_SECONDS = 60        # a paused site page is closed after this, giving up its stream
# Site sign-in copies (_clone_signin): a copy older than this is renewed when its tuner
# is idle, so it never drifts far from the master's (Google rotates sign-in cookies).
CLONE_REFRESH_SECONDS = 6 * 3600
CLONE_RETRY_SECONDS = 300     # after a copy failed, before trying that tuner again
# A copy this new that finds itself signed out means the sign-in itself is gone.
CLONE_FRESH_SECONDS = 600
_CLONE_SKIP_DIRS = frozenset({'Cache', 'Code Cache', 'GPUCache', 'DawnGraphiteCache', 'DawnWebGPUCache',
                              'GrShaderCache', 'ShaderCache'})


# ── DevTools protocol (just enough: navigate + evaluate) ──────────────────────

def _cdp_page_ws(port: int) -> str:
    targets = requests.get(f'http://127.0.0.1:{port}/json/list', timeout=3).json()
    pages = [t for t in targets if t.get('type') == 'page' and t.get('webSocketDebuggerUrl')]
    if not pages:
        # Kiosk window lost its tab somehow: open a fresh one.
        t = requests.put(f'http://127.0.0.1:{port}/json/new?about:blank', timeout=3).json()
        return t['webSocketDebuggerUrl']
    return pages[0]['webSocketDebuggerUrl']


def _cdp_call(port: int, method: str, params: dict | None = None, timeout: float = 10.0):
    from websockets.sync.client import connect
    ws_url = _cdp_page_ws(port)
    with connect(ws_url, max_size=None, open_timeout=timeout, close_timeout=2) as ws:
        ws.send(json.dumps({'id': 1, 'method': method, 'params': params or {}}))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = json.loads(ws.recv(timeout=max(0.1, deadline - time.monotonic())))
            if msg.get('id') == 1:
                if 'error' in msg:
                    raise RuntimeError(f"CDP {method}: {msg['error'].get('message')}")
                return msg.get('result') or {}
    raise TimeoutError(f'CDP {method} timed out')


def _navigate(port: int, url: str, retry: bool = True) -> None:
    """Load a URL in the tuner's tab. Leaving a YouTube TV page right after its capture
    was stopped sometimes took Chrome past 10 s to answer (2 of 7 takeovers on test,
    2026-12-07), which failed the tune. Dismiss any "leave site?" dialog and ask again
    with longer to answer, still inside TUNE_TIMEOUT_SECONDS."""
    try:
        _cdp_call(port, 'Page.navigate', {'url': url})
        return
    except TimeoutError:
        if not retry:
            raise
    logger.info('[capture] browser slow to leave its page for %s; trying again', url.split('?', 1)[0][:120])
    try:
        _cdp_call(port, 'Page.handleJavaScriptDialog', {'accept': True}, timeout=3)
    except Exception:
        pass        # no dialog open: the usual case
    _cdp_call(port, 'Page.navigate', {'url': url}, timeout=NAVIGATE_RETRY_SECONDS)


def _page_state(port: int) -> dict | None:
    res = _cdp_call(port, 'Runtime.evaluate', {
        'expression': 'JSON.stringify(window.__fcCapture || null)',
        'returnByValue': True,
    }, timeout=5)
    value = (res.get('result') or {}).get('value')
    try:
        return json.loads(value) if value else None
    except ValueError:
        return None


def _evaluate(port: int, expression: str, timeout: float = 5):
    res = _cdp_call(port, 'Runtime.evaluate', {
        'expression': expression, 'returnByValue': True, 'awaitPromise': True}, timeout=timeout)
    if res.get('exceptionDetails'):
        why = (res['exceptionDetails'].get('exception') or {}).get('description') or 'script failed'
        raise RuntimeError(why.splitlines()[0][:200])
    return (res.get('result') or {}).get('value')


# Finds a visible button, link or role=button whose aria-label or text is the label
# (case and spacing ignored), scrolls it into view and returns its centre.
_FIND_LABELLED_JS = r"""
(() => {
  const want = %s.replace(/\s+/g, ' ').trim().toLowerCase();
  const norm = s => (s || '').replace(/\s+/g, ' ').trim().toLowerCase();
  for (const el of document.querySelectorAll('button, a, [role="button"], input[type="button"], input[type="submit"]')) {
    if (norm(el.getAttribute('aria-label')) !== want && norm(el.innerText || el.value) !== want) continue;
    if (el.disabled) continue;
    el.scrollIntoView({block: 'center', inline: 'center'});
    const r = el.getBoundingClientRect();
    if (r.width < 1 || r.height < 1) continue;
    return {x: r.left + r.width / 2, y: r.top + r.height / 2};
  }
  return null;
})()
"""
PAGE_CLICK_SECONDS = 15        # for the first button to appear
PAGE_CLICK_NEXT_SECONDS = 3    # for each one after a press
PAGE_CLICK_TRIES = 6           # presses of one button that is still showing
PAGE_CLICK_RECHECK_SECONDS = 0.8

_WIDEVINE_READY_JS = r"""
(async () => {
  try {
    await navigator.requestMediaKeySystemAccess('com.widevine.alpha', [{
      initDataTypes: ['cenc'],
      videoCapabilities: [{contentType: 'video/mp4; codecs="avc1.42E01E"'}],
    }]);
    return 'ok';
  } catch (e) {
    return 'no';
  }
})()
"""


def _find_labelled(port: int, label: str) -> dict | None:
    """Centre of the visible button with this text or aria-label, or None."""
    try:
        at = _evaluate(port, _FIND_LABELLED_JS % json.dumps(label))
    except Exception:
        return None
    return {'x': float(at['x']), 'y': float(at['y'])} if at else None


def _press_at(port: int, at: dict) -> None:
    """Press there the way a person would: real mouse input through DevTools, so
    the page also takes it as the gesture that lets it play sound."""
    _cdp_call(port, 'Input.dispatchMouseEvent', {'type': 'mouseMoved', **at})
    for step in ('mousePressed', 'mouseReleased'):
        _cdp_call(port, 'Input.dispatchMouseEvent', {'type': step, **at, 'button': 'left', 'clickCount': 1})


def _click_labelled(port: int, label: str) -> bool:
    """Press the button with this label if it is showing. False = it is not."""
    at = _find_labelled(port, label)
    if at:
        _press_at(port, at)
    return bool(at)


def _fetch_guide(site: str, port: int) -> list[dict]:
    """Run the site's guide call in the tuner's page, which must be on the site."""
    deadline = time.monotonic() + 30
    ready = ''
    while time.monotonic() < deadline:
        try:
            ready = _evaluate(port, sites.READY_JS[site])
        except Exception:
            ready = ''      # mid-navigation
        if ready in ('ready', sites.SIGNED_OUT):
            break
        time.sleep(1)
    if ready == sites.SIGNED_OUT:
        raise RuntimeError(sites.SIGNED_OUT)
    if ready != 'ready':
        raise RuntimeError(f'{sites.SITE_NAMES[site]} did not load')
    result = _evaluate(port, sites.GUIDE_JS[site], timeout=GUIDE_TIMEOUT_SECONDS) or {}
    if result.get('error'):
        raise RuntimeError(result['error'])
    stations = result.get('stations') or []
    if not stations:
        raise RuntimeError('the guide came back with no channels')
    sites.remember_guide(site, stations)
    return stations


# ── process helpers ───────────────────────────────────────────────────────────

def _spawn(cmd: list[str], *, uid: int, gid: int, env: dict, nice: int = 0,
           stdout=subprocess.DEVNULL, log_name: str = '', groups=()) -> subprocess.Popen:
    def _preexec():
        os.setsid()
        if nice:
            os.nice(nice)
    stderr = subprocess.DEVNULL
    if log_name:
        stderr = open(os.path.join(RUN_DIR, f'{log_name}.log'), 'ab')
    proc = subprocess.Popen(cmd, env=env, user=uid, group=gid, extra_groups=list(groups),
                            stdout=stdout, stderr=stderr, preexec_fn=_preexec, close_fds=True)
    if log_name:
        stderr.close()
    return proc


def _kill(proc: subprocess.Popen | None, grace: float = 3.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except OSError:
        pass
    try:
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass


def _base_env(uid_home: str) -> dict:
    return {
        'PATH': '/usr/local/bin:/usr/bin:/bin',
        'HOME': uid_home,
        'XDG_RUNTIME_DIR': RUN_DIR,
        'XDG_CONFIG_HOME': os.path.join(uid_home, '.config'),
        'PULSE_SERVER': f'unix:{PULSE_SOCKET}',
        'LANG': 'C.UTF-8',
    }


# ── encoder ───────────────────────────────────────────────────────────────────

# What FFmpeg encodes with; decided when the pool starts (detect_encoder) and read
# by every session. 'vaapi' = GPU H.264 through the render node, else 'x264'.
ENCODER: dict = {'kind': 'x264', 'reason': 'not checked yet'}


def _nvidia_gids() -> list[int]:
    # /dev/nvidia* are normally world-writable; pass their group in case a host isn't.
    gids = set()
    for dev in ('/dev/nvidiactl', '/dev/nvidia0', '/dev/nvidia-uvm'):
        try:
            gids.add(os.stat(dev).st_gid)
        except OSError:
            pass
    return sorted(gids)


def _nvenc_only(node: str | None) -> bool:
    """A render node on NVIDIA's own driver, with the container toolkit set up:
    it encodes through NVENC and has no VA-API driver, so testing VA-API on it
    only produces failures that look like a broken GPU."""
    if not node or not nvidia_present():
        return False
    link = f'/sys/class/drm/{os.path.basename(node)}/device/driver'
    return os.path.basename(os.path.realpath(link)) == 'nvidia'


# The GPU diagnostics modal reruns detect_encoder with this set, so every test
# encode's raw FFmpeg output is kept for the report. None outside a diagnosis.
_trace: list | None = None
_trace_lock = threading.Lock()


def _pulse_log(limit: int) -> list[str]:
    return [l.strip()[:300] for l in _read(os.path.join(RUN_DIR, 'pulse.log')).splitlines() if l.strip()][-limit:]


def _trace_add(video_args: list[str], ok: bool, stderr: str, env: dict | None = None) -> None:
    if _trace is None:
        return
    lines = [l for l in (stderr or '').splitlines() if l.strip()]
    # The driver override goes last: callers match tests by how they start.
    driver = (env or {}).get('LIBVA_DRIVER_NAME')
    libs = (env or {}).get('LD_LIBRARY_PATH') if not driver else None
    _trace.append({'test': ' '.join(video_args) + (f'  [LIBVA_DRIVER_NAME={driver}]' if driver else '')
                   + (f'  [LD_LIBRARY_PATH={libs}]' if libs else ''), 'ok': ok, 'output': '\n'.join(lines[-25:])[-3000:]})


def _try_encoder(uid: int, gid: int, groups: list[int], video_args: list[str],
                 extra_env: dict | None = None, *, frames: int = 10, rate: int = 30,
                 record: bool = True) -> tuple[bool, str]:
    """Test-encode a few frames as the capture user. (ok, ffmpeg's stderr)."""
    cmd = ['ffmpeg', '-hide_banner', '-loglevel', 'verbose' if record else 'info', '-nostdin',
           '-f', 'lavfi', '-i', f'testsrc2=size=1280x720:rate={rate}', '-frames:v', str(frames),
           *video_args, '-f', 'null', '-']
    try:
        proc = subprocess.run(cmd, env={**_base_env(HOME_DIR), **(extra_env or {})},
                              user=uid, group=gid, extra_groups=groups,
                              capture_output=True, text=True, timeout=30)
    except Exception as e:
        if record:
            _trace_add(video_args, False, str(e), extra_env)
        return False, str(e)
    if record:
        _trace_add(video_args, proc.returncode == 0, proc.stderr, extra_env)
    return proc.returncode == 0, proc.stderr


def _last_line(stderr: str) -> str:
    return ((stderr or '').strip().splitlines() or ['unknown error'])[-1][:200]


def _nvenc_reason(stderr: str) -> str:
    """Why the NVENC test failed, in words a user can act on. FFmpeg's last line is
    a generic "Conversion failed!"; the cause is earlier."""
    lines = (stderr or '').splitlines()
    if any('Cannot load lib' in l for l in lines):
        return ("NVIDIA driver libraries aren't available in the container (is the NVIDIA "
                "Container Toolkit set up, with NVIDIA_DRIVER_CAPABILITIES including compute,video?)")
    for key in ('No capable devices', 'OpenEncodeSessionEx', 'not supported', 'out of memory', 'Error'):
        hit = next((l.strip() for l in lines if key in l), None)
        if hit:
            return hit[:200]
    return _last_line(stderr)


def _driver_name(stderr: str) -> str:
    """The VA-API driver FFmpeg reports, tidied: "Intel iHD driver for Intel(R) Gen
    Graphics - 25.2.3 ()" -> "Intel iHD 25.2.3"."""
    raw = next((l.split('driver:', 1)[1].strip() for l in (stderr or '').splitlines()
                if 'VAAPI driver:' in l or 'VA-API driver:' in l), '')
    m = re.match(r'(Intel iHD) driver.*? - ([\d.]+)', raw)
    if m:
        return f'{m.group(1)} {m.group(2)}'
    return re.sub(r'\s*\(\s*\)\s*$', '', raw)


def _vaapi_reason(stderr: str) -> str:
    """Why a VA-API test failed. FFmpeg's last line is a generic "Conversion failed!";
    the cause (driver init, unsupported profile/entrypoint, no device) is earlier."""
    # libva also logs "va_openDriver() returns 0" when the driver loaded fine: not a cause.
    lines = [l.strip() for l in (stderr or '').splitlines() if 'va_openDriver() returns 0' not in l]
    for key in ('va_openDriver', 'vaInitialize', 'Failed to initialise VAAPI', 'No VA display',
                'Failed to open', 'Permission denied', 'driver init failed',
                'does not support any RC mode', 'No usable encoding', 'Assertion', 'Error',
                'Failed to create', 'not supported', 'No usable encoding'):
        hit = next((l for l in lines if key in l), None)
        if hit:
            return hit[:200]
    return _last_line(stderr)


def _vaapi_rate_args(kbps: int) -> list[str]:
    return ['-b:v', f'{kbps}k', '-maxrate', f'{kbps}k', '-bufsize', f'{kbps * 2}k']


def _session_test_args(enc: dict) -> list[str]:
    """_try_encoder arguments that ask an encoder for exactly what a real 720p60
    capture does: same filters, bitrate caps, GOP and colour tags. Simpler tests
    passed drivers that then failed seconds into a capture, which skips the
    automatic non-free driver (forum #4042, i5-6500, ffmpeg exit 251)."""
    _, height, fps, kbps = QUALITY_PRESETS['720p60']
    before, video = _video_encoder_args(SimpleNamespace(height=height, fps=fps, kbps=kbps), enc)
    # A capture's input is x11grab's bgr0; the test pattern has to be made into it.
    if enc.get('kind') == 'vaapi':
        i = video.index('-vf') + 1
        video[i] = f'format=bgr0,{video[i]}'
    elif enc.get('kind') == 'nvenc':
        video = ['-pix_fmt', 'bgr0', *video]
    else:
        video = ['-vf', 'format=bgr0', *video]   # so the CPU speed test compares fairly
    return before + video


def _vaapi_test_args(device: str, low_power: bool) -> list[str]:
    return _session_test_args({'kind': 'vaapi', 'device': device, 'low_power': low_power})


def detect_encoder(uid: int, gid: int, setting: str) -> dict:
    """_detect_encoder(), remembering the setup a GPU encode last passed on."""
    enc = _detect_encoder(uid, gid, setting)
    if enc.get('kind') in ('vaapi', 'nvenc'):
        _record_gpu_success(enc)
    return enc


def _detect_encoder(uid: int, gid: int, setting: str) -> dict:
    """GPU encoding when a GPU was passed into the container and it really works for
    the capture user, else x264 with the reason shown on the Bridge page:

      1. Intel/AMD through VA-API (/dev/dri): the low-power fixed-function encoder
         (Intel VDEnc) first, then the standard entrypoint (AMD, older Intel).
         On Docker for Windows (/dev/dxg) it's Mesa's d3d12 VA-API driver instead
         (_detect_wsl_vaapi).
      2. NVIDIA through NVENC (NVIDIA Container Toolkit). EXPERIMENTAL: written
         without NVIDIA hardware to test on, so it's only trusted after the same
         test encode, and an early failure in a real session falls back to x264.
    """
    if setting == 'cpu':
        return {'kind': 'x264', 'reason': 'CPU only (set on the Bridge page)'}
    if no_gpu_reason():
        return {'kind': 'x264', 'reason': no_gpu_reason()}
    reasons = []
    device = render_node()
    if _nvenc_only(device):
        device = None
    if device and not installer.gpu_drivers_present():
        reasons.append('GPU drivers not installed yet (Reinstall the add-on)')
    elif device and wsl_gpu():
        enc, why = _detect_wsl_vaapi(uid, gid, device)
        if enc:
            return enc
        reasons.append(why)
    elif device:
        dgid = os.stat(device).st_gid
        # Default driver (iHD / Mesa) first; then the legacy i965 driver, which still
        # encodes on Kaby Lake and older Intel where iHD's encoder fails or is absent.
        drivers = [{}]
        if glob.glob('/usr/lib/*/dri/i965_drv_video.so'):
            drivers.append({'LIBVA_DRIVER_NAME': 'i965'})
        first_err = ''
        for env in drivers:
            for low_power in ((True, False) if not env else (False,)):
                ok, err = _try_encoder(uid, gid, [dgid], _vaapi_test_args(device, low_power), extra_env=env)
                if ok:
                    driver = _driver_name(err)
                    enc = {'kind': 'vaapi', 'device': device, 'gid': dgid, 'low_power': low_power,
                           'driver': driver or 'VA-API', 'reason': '', 'env': dict(env)}
                    if installer.intel_state().get('nonfree') and installer.nonfree_intel_installed():
                        enc['nonfree'] = True
                    if installer.intel_state().get('newer') and installer.newer_intel_installed():
                        enc['newer'] = True
                    logger.info('[capture] GPU encoding on %s (%s%s)', device, enc['driver'],
                                ', low-power' if low_power else '')
                    return enc
                first_err = first_err or err
        # Report the default driver's failure; the i965 retry's is usually just "no such chip".
        err = first_err or err
        reasons.append(f'GPU encode test failed: {_vaapi_reason(err)}')
        logger.warning('[capture] VA-API encode test failed on %s: %s', device, _vaapi_reason(err))
        logger.debug('[capture] VA-API encode test ffmpeg output:\n%s', err)
    if nvidia_present():
        groups = _nvidia_gids()
        nv_env = nvidia_env()
        ok, err = _try_encoder(uid, gid, groups, _session_test_args({'kind': 'nvenc'}), extra_env=nv_env)
        if ok:
            logger.info('[capture] GPU encoding on NVIDIA (NVENC, experimental%s)',
                        f', libraries from {nv_env["LD_LIBRARY_PATH"]}' if nv_env else '')
            return {'kind': 'nvenc', 'driver': 'NVIDIA NVENC', 'groups': groups, 'reason': '', 'env': nv_env}
        reasons.append(f'NVIDIA encode test failed: {_nvenc_reason(err)}')
        logger.warning('[capture] NVENC encode test failed, using CPU: %s', _nvenc_reason(err))
    if not reasons:
        reasons.append(
            'Windows GPU bridge (/dev/dxg) found, but this Docker VM has no /dev/dri render node, '
            'which GPU encoding needs' if wsl_gpu() else 'no GPU passed to the container')
    return {'kind': 'x264', 'reason': '; '.join(reasons)}


def _intel_variant(device: str) -> str:
    """Which other driver to try on this chip: Panther Lake needs a newer one,
    anything else the non-free build."""
    pci = re.search(r'8086:[0-9A-F]{4}', _node_gpu(device).upper())
    if pci and pci.group(0) in installer.PANTHER_LAKE_IDS and installer.newer_intel_available():
        return 'newer'
    return 'nonfree'


def _intel_gpu_failed(uid: int, gid: int, setting: str, enc: dict) -> bool:
    """An Intel GPU the capture user can open, whose test encode failed with the
    standard driver."""
    device = render_node()
    return bool(setting != 'cpu' and enc.get('kind') == 'x264' and device and not wsl_gpu()
                and installer.gpu_drivers_present() and not installer.nonfree_intel_installed()
                and not installer.newer_intel_installed()
                and _node_gpu(device).startswith('Intel')
                and _can_open(uid, gid, [os.stat(device).st_gid], device))


def _wants_intel_nonfree(uid: int, gid: int, setting: str, enc: dict) -> bool:
    """Try the non-free driver automatically: it's from the image's own Debian
    release. Once per FastChannels version if it doesn't help."""
    from ..config import VERSION
    return (_intel_gpu_failed(uid, gid, setting, enc) and _intel_variant(render_node()) == 'nonfree'
            and installer.intel_state().get('failed_on') != VERSION)


def _offers_newer_intel(uid: int, gid: int, setting: str, enc: dict) -> bool:
    """Offer the newer driver on the Bridge page. It comes from Debian testing, so
    it's only installed when the user asks."""
    return _intel_gpu_failed(uid, gid, setting, enc) and _intel_variant(render_node()) == 'newer'


# x11grab delivers bgr0; this is how sessions upload it and convert on the GPU.
_VAAPI_GPU_CONVERT = 'hwupload,scale_vaapi=format=nv12:out_color_matrix=bt709:out_range=tv'


def _detect_wsl_vaapi(uid: int, gid: int, device: str) -> tuple[dict | None, str]:
    """(encoder, '') when the Windows GPU encodes through Mesa's d3d12 driver, else
    (None, reason). The test is the session's own command (bgr0 upload + GPU
    colour conversion); if d3d12 can't do that, it retries with the conversion on
    the CPU (format=nv12 before the upload), which costs more CPU but still beats x264."""
    if not wsl_libs_present():
        return None, ('Windows GPU found, but /usr/lib/wsl isn\'t mounted into the container '
                      '(add "- /usr/lib/wsl:/usr/lib/wsl:ro" under volumes)')
    if installer.mesa_va_major() < WSL_MESA_MIN_MAJOR:
        return None, (f'Windows GPU needs Mesa {WSL_MESA_MIN_MAJOR} or newer, found '
                      f'{installer.mesa_va_major() or "none"} (Reinstall the add-on)')
    # Docker Desktop creates the passed-in DRM nodes as root:root 0600 (no render
    # group like Linux hosts have), so the capture user can't open them: "No VA
    # display found". /dev/dxg is already 0666. The node is the container's own
    # copy on its /dev tmpfs, so handing it to the capture user's group changes
    # nothing on the host. The daemon runs as root.
    try:
        st = os.stat(device)
        if not st.st_mode & 0o060:
            os.chown(device, -1, gid)
            os.chmod(device, (st.st_mode & 0o7777) | 0o060)
            logger.info('[capture] gave the capture user access to %s (was %o, root only)',
                        device, st.st_mode & 0o777)
    except OSError as e:
        logger.warning('[capture] could not open up %s for the capture user: %s', device, e)
    gids = sorted({os.stat(p).st_gid for p in (device, '/dev/dxg')})
    err = ''
    for upload in ('gpu', 'cpu'):
        args = _session_test_args({'kind': 'vaapi', 'device': device, 'upload': upload})
        ok, err = _try_encoder(uid, gid, gids, args, extra_env=WSL_VAAPI_ENV)
        if ok:
            driver = _driver_name(err)
            logger.info('[capture] GPU encoding on Windows GPU via D3D12 (%s, %s colour conversion)',
                        driver or 'Mesa d3d12', upload.upper())
            return {'kind': 'vaapi', 'device': device, 'gid': gids[0], 'gids': gids,
                    'low_power': False, 'upload': upload, 'env': dict(WSL_VAAPI_ENV),
                    'driver': driver or 'Mesa D3D12', 'reason': ''}, ''
    logger.warning('[capture] D3D12 VA-API encode test failed on %s: %s', device, _last_line(err))
    return None, f'Windows GPU encode test failed: {_last_line(err)}'


def _fact(label: str, status: str, detail: str) -> dict:
    return {'label': label, 'status': status, 'detail': detail}   # status: ok | warn | fail | info


def _node_info(path: str) -> str:
    try:
        st = os.stat(path)
    except OSError:
        return 'missing'
    return f'mode {st.st_mode & 0o777:o}, uid {st.st_uid}, gid {st.st_gid}'


def _first_line(cmd: list[str]) -> str:
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout
        return (out.strip().splitlines() or [''])[0][:160]
    except Exception:
        return ''


def _read(path: str) -> str:
    try:
        with open(path) as fp:
            return fp.read().strip()
    except OSError:
        return ''


def _can_open(uid: int, gid: int, groups: list[int], path: str) -> bool:
    """Whether the capture user (not root) can really open this device node read/write.
    An actual open(), not a permission-bit check: a container runtime's device rules
    (an LXC without access, SELinux) refuse an open that the mode bits allow."""
    try:
        return subprocess.run([sys.executable, '-I', '-c', 'import os,sys; os.close(os.open(sys.argv[1], os.O_RDWR))', path],
                              user=uid, group=gid, extra_groups=groups, timeout=5,
                              capture_output=True).returncode == 0
    except Exception:
        return False


def _render_nodes() -> list[str]:
    try:
        return [f'/dev/dri/{n}' for n in sorted(os.listdir('/dev/dri')) if n.startswith('renderD')]
    except OSError:
        return []


_VENDOR_IDS = {'0x8086': 'Intel', '0x1002': 'AMD', '0x10de': 'NVIDIA'}


def _node_gpu(node: str) -> str:
    """"Intel 8086:46D2, kernel driver i915" for a render node (vgem on Windows)."""
    base = f'/sys/class/drm/{os.path.basename(node)}/device'
    uevent = dict(l.split('=', 1) for l in _read(f'{base}/uevent').splitlines() if '=' in l)
    vendor = _read(f'{base}/vendor').lower()
    pci = uevent.get('PCI_ID', '')
    name = _VENDOR_IDS.get(vendor, '')
    parts = [f'{name} {pci}'.strip() if (name or pci) else 'unknown GPU']
    if uevent.get('DRIVER'):
        parts.append(f"kernel driver {uevent['DRIVER']}")
    return ', '.join(parts)


_DRIVER_PACKAGES = ('intel-media-va-driver', 'intel-media-va-driver-non-free', 'i965-va-driver',
                    'i965-va-driver-shaders', 'mesa-va-drivers')
# apt source files the image and the add-on put there themselves.
_OWN_APT_SOURCES = ('debian.sources', 'google-chrome.', 'fastchannels-capture-')


def _setup_facts(cfg: dict, node: str | None) -> list[dict]:
    """The things otherwise asked for by hand: settings, driver packages, Intel
    firmware loading, and apt sources someone added."""
    facts = [_fact('Capture settings', 'info', f"{cfg.get('quality')} · {cfg.get('max_tuners')} tuner(s) · "
                   + ('Chrome kept ready' if cfg.get('keep_warm', True) else 'Chrome closed when idle'))]
    found = []
    for pkg in _DRIVER_PACKAGES:
        version = installer._deb_version(pkg)
        if version:
            found.append(f'{pkg} {version}')
    facts.append(_fact('Driver packages', 'info', ', '.join(found) or 'none installed'))
    if node and _node_gpu(node).startswith('Intel'):
        guc = _read('/sys/module/i915/parameters/enable_guc').strip()
        if guc:
            facts.append(_fact('Intel firmware', 'info', f'i915 enable_guc={guc} '
                               '(2 or 3 loads HuC, which some older chips need to encode)'))
    extra = []
    for path in sorted(glob.glob('/etc/apt/sources.list.d/*')) + ['/etc/apt/sources.list']:
        name = os.path.basename(path)
        if name.startswith(_OWN_APT_SOURCES):
            continue
        lines = [l.strip() for l in _read(path).splitlines() if l.strip().startswith(('deb ', 'URIs:', 'Suites:'))]
        if lines:
            extra.append(f'{name}: {lines[0]}')
    if extra:
        facts.append(_fact('Extra apt sources', 'warn', '; '.join(extra)[:300]
                           + ' (added by hand? Packages from them can replace the ones FastChannels expects; '
                           'recreating the container removes them)'))
    return facts


def _drm_kernel_facts() -> list[dict]:
    """Why a Docker Desktop VM has no render node: on WSL it's normally vgem, so say
    whether this VM's kernel has it. Best effort: each source may be unreadable."""
    import gzip
    facts = []
    try:
        drm = sorted(os.listdir('/sys/class/drm'))
    except OSError:
        drm = []
    facts.append(_fact('DRM devices', 'info', ', '.join(drm) if drm else 'none in /sys/class/drm'))
    vgem = ''
    try:
        with gzip.open('/proc/config.gz', 'rt') as f:
            for l in f:
                if l.startswith(('CONFIG_DRM_VGEM=', '# CONFIG_DRM_VGEM ', 'CONFIG_DRM=', '# CONFIG_DRM ')):
                    vgem += l.strip() + '; '
    except OSError:
        pass
    modules = _read('/proc/modules')
    if 'vgem' in modules:
        vgem += 'vgem module loaded; '
    facts.append(_fact('Kernel DRM/vgem', 'info', vgem.rstrip('; ') or 'kernel config not readable here'))
    return facts


def _memory_facts(tuners: int) -> list[dict]:
    """RAM is the usual limit: about 1 GB for FastChannels plus 0.8 GB per tuner."""
    total = 0
    for l in _read('/proc/meminfo').splitlines():
        if l.startswith('MemTotal:'):
            total = int(l.split()[1]) * 1024
    limit = _read('/sys/fs/cgroup/memory.max') or _read('/sys/fs/cgroup/memory/memory.limit_in_bytes')
    cap = total
    if limit.isdigit() and 0 < int(limit) < (1 << 60):
        cap = min(total or int(limit), int(limit))
    gb = lambda b: f'{b / 2**30:.1f} GB'
    need = 2**30 + int(0.8 * 2**30) * tuners
    if not cap:
        return [_fact('Memory', 'info', 'unknown')]
    detail = (f'{gb(cap)} available to the container' + (f' (host has {gb(total)})' if total and cap < total * 0.98 else '')
              + f'; {tuners} tuner{"s need" if tuners != 1 else " needs"} about {gb(need)}')
    return [_fact('Memory', 'ok' if cap >= need else 'warn', detail)]


def _speed(stderr: str) -> float:
    m = re.findall(r'speed=\s*([\d.]+)x', stderr or '')
    return float(m[-1]) if m else 0.0


def _bench_gpu_args(enc: dict) -> tuple[list[str], dict, list[int]] | None:
    if enc.get('kind') not in ('vaapi', 'nvenc'):
        return None
    return _session_test_args(enc), dict(enc.get('env') or {}), _encoder_groups(enc)


def _environment_facts(kernel: str) -> list[dict]:
    """Setup traps that look like "GPU doesn't work" but aren't about the GPU itself."""
    from ..config import VERSION
    facts = [_fact('Versions', 'info', f'FastChannels {VERSION} · kernel {os.uname().release} · '
                   + (installer.chrome_version() or 'Chrome not installed'))]
    env = ''
    try:
        env = open('/proc/1/environ', 'rb').read().decode('utf-8', 'replace')
    except OSError:
        pass
    if 'container=lxc' in env:
        facts.append(_fact('Container type', 'warn', 'LXC (Proxmox?): the GPU must be passed to the LXC first, then to Docker'))
    elif 'microsoft' in kernel.lower():
        pass
    elif ' hypervisor' in _read('/proc/cpuinfo'):
        facts.append(_fact('Container type', 'info', 'inside a virtual machine: the VM needs the GPU passed through to it'))
    if _read('/sys/fs/selinux/enforce') == '1':
        facts.append(_fact('SELinux', 'warn', 'enforcing: it can block /dev/dri even when permissions look right. '
                           'If the open test fails, add "security_opt: [label=disable]" to the service'))
    uid_map = _read('/proc/self/uid_map').split()
    if len(uid_map) == 3 and uid_map[:2] != ['0', '0']:
        facts.append(_fact('User namespace', 'warn', 'rootless Docker or user-namespace remapping: devices '
                           'passed in are often unreadable, so the GPU may not work'))
    for path, label in (('/data', 'Disk /data'), (RUN_DIR, 'Disk capture')):
        try:
            st = os.statvfs(path)
        except OSError:
            continue
        free = st.f_bavail * st.f_frsize / 2**30
        facts.append(_fact(label, 'ok' if free >= 2 else 'warn', f'{free:.1f} GB free'
                           + ('' if free >= 2 else ': low, installs and recordings may fail')))
    return facts


_INTEL_NO_H264 = ('the installed driver offers no H.264 encoder for this GPU. It may be the driver '
                  'and not the hardware')


_VARIANT_NAMES = {'nonfree': "Intel's non-free driver", 'newer': 'the newer driver from Debian testing'}


def _intel_driver_fact(uid: int, gid: int, node: str, setting: str) -> dict:
    """Which Intel driver is installed, what the last attempt at another one did,
    and if there was none, why: the question otherwise answered from the logs."""
    if installer.nonfree_intel_installed():
        using = "non-free build"
    elif installer.newer_intel_installed():
        using = "newer build from Debian testing"
    else:
        using = "standard build"
    last = installer.intel_last_attempt()
    if last:
        what = _VARIANT_NAMES.get(last.get('variant'), last.get('variant'))
        tail = (f"last tried {what} on {last.get('at')} (FastChannels {last.get('version')}): {last.get('result')}"
                + (f" ({last['detail']})" if last.get('detail') else ''))
    elif setting == 'cpu':
        tail = 'no other driver tried: Encoder is set to CPU only'
    elif not installer.gpu_drivers_present():
        tail = 'no other driver tried: GPU drivers are not installed'
    elif not _can_open(uid, gid, [os.stat(node).st_gid], node):
        tail = "no other driver tried: the capture user can't open the GPU"
    elif ENCODER.get('kind') == 'vaapi':
        tail = 'no other driver needed'
    elif _intel_variant(node) == 'newer':
        tail = 'the newer driver is offered on the Bridge page but has not been tried'
    else:
        tail = ('no other driver tried yet: that happens when the tuners start and the GPU test fails '
                '(turn Built-in Capture off and on)')
    return _fact('Intel driver', 'info', f'{using} · {tail}')


# The last time a running capture dropped from GPU to CPU, kept for GPU diagnostics
# until the capture service restarts. Saved at the time: ffmpeg's log is appended
# to by later runs, CPU ones included.
_LAST_GPU_FAILURE: dict = {}
_FFMPEG_ERROR = re.compile(r'error|fail|cannot|no capable|not supported|denied|assert', re.I)


def _add_gpu_failure(facts: list[dict], trace: list[dict]) -> None:
    if not _LAST_GPU_FAILURE:
        return
    f = dict(_LAST_GPU_FAILURE)
    # FFmpeg closes with a generic "Conversion failed!"; the cause is the first
    # error before it, and unrelated warnings can come before that.
    lines = [l for l in f['lines'] if 'Conversion failed' not in l]
    cause = next((l for l in lines if _FFMPEG_ERROR.search(l)),
                 lines[-1] if lines else 'no ffmpeg output')
    facts.append(_fact('Last GPU failure', 'warn', f"{f['when']} · {f['why']} · {cause}"))
    trace.append({'test': 'Last GPU capture failure (ffmpeg)', 'ok': False, 'show': True,
                  'output': '\n'.join(f['lines']) or '(ffmpeg wrote nothing)'})


def _recent_gpu_log(limit: int = 15) -> list[str]:
    """The latest capture log lines about drivers and encoding, so a pasted report
    carries them. A message repeated in a row shows once, with a count."""
    from ..logfile import LOG_PATH
    words = ('driver', 'gpu', 'encod', 'va-api', 'nvenc', 'apt-get', 'capture-install] failed',
             'audio', 'could not start', 'failed to start')
    found = deque(maxlen=limit)     # [message without its timestamp, latest line, count]
    try:
        with open(LOG_PATH, encoding='utf-8', errors='replace') as fp:
            for line in fp:
                low = line.lower()
                if '[capture' in low and '] $ ' not in low and any(w in low for w in words):
                    line = line.rstrip()[:300]
                    message = line[line.find('[capture'):]
                    if found and found[-1][0] == message:
                        found[-1][1:] = [line, found[-1][2] + 1]
                    else:
                        found.append([message, line, 1])
    except OSError:
        pass
    return [line + (f'  (x{n} in a row, latest shown)' if n > 1 else '') for _, line, n in found]


def _vainfo_report(uid: int, gid: int, node: str | None, on_wsl: bool) -> tuple[dict, dict] | None:
    """What the VA-API driver says the GPU can encode, as a fact plus the raw output.
    The H.264 encode entrypoints are the answer to "can this GPU do it at all"."""
    if not node or not shutil.which('vainfo'):
        return None
    try:
        proc = subprocess.run(['vainfo', '--display', 'drm', '--device', node],
                              env={**_base_env(HOME_DIR), **(WSL_VAAPI_ENV if on_wsl else {})},
                              user=uid, group=gid, extra_groups=sorted({os.stat(node).st_gid}),
                              capture_output=True, text=True, timeout=20)
    except Exception as e:
        return (_fact('vainfo', 'warn', f'failed to run: {e}'),
                {'test': f'vainfo --display drm --device {node}', 'ok': False, 'output': str(e), 'show': True})
    out = (proc.stdout or '') + (proc.stderr or '')
    entry = {'test': f'vainfo --display drm --device {node}', 'ok': proc.returncode == 0,
             'output': '\n'.join(l for l in out.splitlines() if l.strip())[-3000:], 'show': True}
    enc = sorted({m.group(1) for l in out.splitlines()
                  for m in [re.search(r'VAProfileH264\w*\s*:\s*VAEntrypoint(EncSlice\w*|EncPicture)', l)] if m})
    if proc.returncode != 0:
        return _fact('vainfo', 'fail', 'could not open the GPU (see the output below)'), entry
    if enc:
        return _fact('vainfo', 'ok', 'H.264 encode: ' + ', '.join(enc)
                     + (' (EncSliceLP is the low-power engine)' if 'EncSliceLP' in enc else '')), entry
    if _node_gpu(node).startswith('Intel'):
        # Newer Intel chips can list none with the driver we install, so don't blame the GPU.
        return _fact('vainfo', 'fail', _INTEL_NO_H264), entry
    return _fact('vainfo', 'fail', 'this GPU/driver lists NO H.264 encoder, so GPU encoding can\'t work on it'), entry


def _host_fact(kernel: str) -> dict:
    # ARM kernels give no "model name", so name the architecture instead.
    cpu = next((l.split(':', 1)[1].strip() for l in _read('/proc/cpuinfo').splitlines()
                if l.startswith('model name')), '')
    if deb_arch() == 'arm64':
        cpu = f'ARM64 {cpu}'.strip()
    cpu_max = _read('/sys/fs/cgroup/cpu.max').split()
    cpu_cap = ''
    if len(cpu_max) == 2 and cpu_max[0].isdigit():
        cpu_cap = f', limited to {int(cpu_max[0]) / int(cpu_max[1]):.1f} cores'
    system = ('Windows (Docker Desktop / WSL2)' if 'microsoft' in kernel.lower()
              else 'Docker Desktop VM' if docker_desktop_vm() else 'Linux')
    return _fact('Host', 'info', f'{system} · {cpu or "unknown CPU"} · {os.cpu_count() or "?"} cores{cpu_cap}')


def _diagnose_cpu_only(uid: int, gid: int, reason: str) -> dict:
    """diagnose_gpu() where no GPU can be used (no_gpu_reason): the setup facts and
    the CPU speed test, with no GPU checks to fail and no GPU lines to suggest."""
    from . import read_config
    cfg = read_config()
    kernel = _read('/proc/version')
    facts = [_host_fact(kernel), *_memory_facts(int(cfg.get('max_tuners') or 1)),
             *_environment_facts(kernel), *_setup_facts(cfg, None)]
    # A virtual machine's "pass the GPU through" advice doesn't apply here.
    facts = [f for f in facts if f['label'] not in ('Container type', 'Driver packages')]
    facts.append(_fact('GPU', 'info', f'not used: {reason}'))
    # The "no GPU possible here" call is a guess from the kernel name. If a GPU was
    # passed in anyway (a Docker Desktop update can change the VM), say so and show
    # the NVIDIA checks, rather than a report with nothing in it to go on.
    # ARM is out on its own terms (Pi boards always have a render node), so only here.
    signs = gpu_signs() if docker_desktop_vm() else []
    if signs:
        facts.append(_fact('GPU passed in?', 'warn',
                           f'{", ".join(signs[:4])} found, but this host was classed as "{reason}" '
                           f'(kernel {os.uname().release}). If GPU encoding used to work here, '
                           'copy this report when asking for help.'))
        facts += _nvidia_facts(nvidia_present(), wsl_gpu())
    last_good = _last_good_fact({'kind': 'x264'}, cfg.get('encoder', 'auto'))
    if last_good:
        facts.append(last_good)
    facts.append(_fact('FFmpeg', 'info', _first_line(['ffmpeg', '-version']) or 'not found'))
    with SERVICE.lock:
        pool_error, tuner_states = SERVICE.pool_error, [t.state for t in SERVICE.tuners]
        playing = sum(1 for x in SERVICE.sessions.values() if x.state in ('tuning', 'live'))
    trace = []
    if pool_error:
        facts.append(_fact('Tuners', 'fail', f"couldn't start: {pool_error}"))
        trace.append({'test': 'PulseAudio log', 'ok': False, 'show': True,
                      'output': '\n'.join(_pulse_log(20)) or '(PulseAudio wrote nothing)'})
    else:
        facts.append(_fact('Tuners', 'ok' if tuner_states else 'info',
                           ', '.join(tuner_states) or 'none running (Built-in Capture is off or still starting)'))
    ok, err = _try_encoder(uid, gid, [], _session_test_args({'kind': 'x264'}),
                           frames=180, rate=60, record=False)
    if ok and _speed(err):
        note = f' (measured with {playing} playing, so it reads low)' if playing else ''
        facts.append(_fact('Speed: CPU', 'info', f'{_speed(err):.1f}x real time at 720p60 (x264){note}'))
    result = {'kind': 'x264', 'reason': reason}
    hint = (f"The tuners couldn't start: {pool_error}. Copy this report when asking for help." if pool_error
            else f'{reason}, so video is encoded on the CPU, but a GPU appears to be passed in '
                 'and FastChannels may have misjudged this host. Copy this report when asking for help.'
            if signs or last_good
            else f'{reason}, so video is encoded on the CPU. There is nothing to fix. '
                 'If your compose file passes in a GPU, you can remove those lines.')
    return {'facts': facts, 'tests': trace, 'tuners_running': bool(tuner_states) and not pool_error,
            'result': result, 'in_use': result, 'hint': hint, 'log': _recent_gpu_log(),
            'choose': [], 'choose_intro': '', 'help': [], 'gpu_unavailable': reason}


def diagnose_gpu(uid: int, gid: int) -> dict:
    """Everything needed to answer "why isn't my GPU used": what reached the container,
    what's installed, every test encode with FFmpeg's own output, and a speed test.
    Reruns the same detection a pool start does, but never changes the encoder in use."""
    global _trace
    from . import gpu_info, read_config
    if no_gpu_reason():
        return _diagnose_cpu_only(uid, gid, no_gpu_reason())
    cfg = read_config()
    setting = cfg.get('encoder', 'auto')
    facts = []
    kernel = _read('/proc/version')
    on_wsl = wsl_gpu()
    facts.append(_host_fact(kernel))
    facts += _memory_facts(int(cfg.get('max_tuners') or 1))
    facts += _environment_facts(kernel)
    facts += _setup_facts(cfg, render_node())

    nodes = _render_nodes()
    node = render_node()
    try:
        dri = sorted(os.listdir('/dev/dri'))
    except OSError:
        dri = []
    nv = nvidia_present()
    facts.append(_fact('/dev/dri', 'ok' if node else 'info' if nv else ('fail' if not on_wsl else 'warn'),
                       (', '.join(dri) if node else
                        ('not present: the container has no GPU render node' if not dri else
                         f'{", ".join(dri)}, but no render node'))))
    for n in nodes:
        used = n == node
        groups = sorted({os.stat(n).st_gid}) if os.path.exists(n) else []
        access = _can_open(uid, gid, groups, n)
        old = 'kernel driver radeon' in _node_gpu(n)
        facts.append(_fact(f'  {os.path.basename(n)}' + (' (used)' if used else ' (not used)'),
                           'ok' if access and not old else ('warn' if access else 'fail'),
                           f'{_node_gpu(n)} · {_node_info(n)} · capture user '
                           + ('can open it' if access else "can't open it (permissions, SELinux or the container's device rules)")
                           + (' · the old "radeon" kernel driver has no VA-API encoder; amdgpu is needed' if old else '')))
    # NVIDIA on Windows needs no render node, D3D12 libraries or Mesa: their
    # absence isn't a problem and mustn't read as one.
    nvidia_only = nv and not node
    if on_wsl and not node and not nv:
        facts += _drm_kernel_facts()
    if on_wsl and nvidia_only:
        facts.append(_fact('/dev/dxg', 'ok', _node_info('/dev/dxg')))
    elif on_wsl or os.path.exists('/usr/lib/wsl'):
        facts.append(_fact('/dev/dxg', 'ok' if on_wsl else 'fail', _node_info('/dev/dxg')))
        facts.append(_fact('/usr/lib/wsl', 'ok' if wsl_libs_present() else 'fail',
                           'D3D12 libraries mounted' if wsl_libs_present() else 'libd3d12.so not found: mount /usr/lib/wsl:/usr/lib/wsl:ro'))
    info = gpu_info()
    facts += _nvidia_facts(nv, on_wsl)
    facts.append(_fact('GPU seen', 'ok' if info.get('vendor') else 'info',
                       f"{info.get('vendor') or 'none'}" + (f" via {info['via']}" if info.get('via') else '')))
    mesa = installer.mesa_va_major()
    drivers = installer.gpu_drivers_present()
    if nvidia_only:
        facts.append(_fact('GPU drivers', 'info', 'not needed: NVIDIA brings its own'))
    elif on_wsl and not node:
        # Without a render node the drivers are never installed, so Reinstall can't help:
        # don't present these as problems that bury the real cause.
        facts.append(_fact('GPU drivers', 'info', 'skipped: they are only installed once a /dev/dri render node exists'))
        facts.append(_fact('Mesa', 'info', 'skipped: needs a /dev/dri render node'))
    else:
        facts.append(_fact('GPU drivers', 'ok' if drivers else 'warn',
                           'installed' if drivers else 'not installed yet (use Reinstall on this page)'))
        facts.append(_fact('Mesa', 'ok' if (mesa and (not on_wsl or mesa >= WSL_MESA_MIN_MAJOR)) else ('warn' if on_wsl else 'info'),
                           f'{mesa or "not installed"}' + (f' (Windows needs {WSL_MESA_MIN_MAJOR}+)' if on_wsl else '')))
    if not on_wsl and node and _node_gpu(node).startswith('Intel'):
        facts.append(_intel_driver_fact(uid, gid, node, setting))
    stray = {k: os.environ[k] for k in ('LIBVA_DRIVER_NAME', 'LIBVA_DRIVERS_PATH', 'GALLIUM_DRIVER',
                                        'MESA_LOADER_DRIVER_OVERRIDE') if os.environ.get(k)}
    if stray and not on_wsl:
        facts.append(_fact('Driver overrides', 'warn',
                           ', '.join(f'{k}={v}' for k, v in stray.items())
                           + ': remove these from your compose file unless you set them on purpose'))
    facts.append(_fact('FFmpeg', 'info', _first_line(['ffmpeg', '-version']) or 'not found'))
    facts.append(_fact('Encoder setting', 'ok' if setting == 'auto' else 'warn',
                       'Auto' if setting == 'auto' else 'CPU only (set on this page); GPU is never tried'))

    with _trace_lock:
        _trace = trace = []
        try:
            enc = detect_encoder(uid, gid, setting)
            # A second GPU (say an iGPU plus a graphics card): only the first render node
            # is used, so say whether the others would have worked.
            if setting != 'cpu' and not on_wsl and len(nodes) > 1 and installer.gpu_drivers_present():
                for other in nodes:
                    if other == node or _nvenc_only(other):
                        continue
                    for low_power in (True, False):
                        ok, _ = _try_encoder(uid, gid, sorted({os.stat(other).st_gid}),
                                             _vaapi_test_args(other, low_power))
                        if ok:
                            break
        finally:
            _trace = None
    # A failed attempt that a later one made up for (AMD has no low-power engine,
    # so its low-power test always fails and the standard one passes) isn't a problem:
    # say so, so it doesn't read as the GPU failing.
    # Only the encoder actually in use counts, and only attempts on its device.
    dev_flag = f"-vaapi_device {enc.get('device')} "
    ok_at = [i for i, t in enumerate(trace) if t['ok'] and t['test'].startswith(dev_flag)]
    for i, t in enumerate(trace):
        if enc.get('kind') == 'vaapi' and not t['ok'] and t['test'].startswith(dev_flag) \
                and any(j > i for j in ok_at):
            t['superseded'] = True
            t['note'] = ("This GPU doesn't offer the low-power encoder, so FastChannels uses "
                         'the standard one (the next passing test). Nothing to fix.'
                         if '-low_power' in t['test'] else
                         'Did not work, but a later test passed and is used instead. Nothing to fix.')

    # One line per failed encode, for the top of the report: forum pastes get cut.
    for t in trace:
        if not t['ok']:
            t['why'] = _vaapi_reason(t.get('output') or '')

    _add_gpu_failure(facts, trace)
    last_good = _last_good_fact(enc, setting)
    if last_good:
        facts.append(last_good)
    vainfo = None if _nvenc_only(node) else _vainfo_report(uid, gid, node, on_wsl)
    with SERVICE.lock:
        pool_error, tuner_states = SERVICE.pool_error, [t.state for t in SERVICE.tuners]
    if pool_error:
        facts.append(_fact('Tuners', 'fail', f"couldn't start: {pool_error}"))
        trace.append({'test': 'PulseAudio log', 'ok': False, 'show': True,
                      'output': '\n'.join(_pulse_log(20)) or '(PulseAudio wrote nothing)'})
    else:
        facts.append(_fact('Tuners', 'ok' if tuner_states else 'info',
                           ', '.join(tuner_states) or 'none running (Built-in Capture is off or still starting)'))
    if vainfo:
        facts.append(vainfo[0])
        trace.append(vainfo[1])
    elif _nvenc_only(node):
        facts.append(_fact('VA-API', 'info', 'not tested: it is for Intel and AMD; NVIDIA encodes through NVENC'))
    elif node:
        facts.append(_fact('vainfo', 'info', 'not installed (Reinstall the add-on to add it); '
                           'it lists what encoders the GPU offers'))

    choices = gpu_choices()
    if len(choices) > 1:
        facts.append(_gpu_list_fact(enc, choices))

    # Speed test: how many times faster than real time each encoder runs 720p60.
    with SERVICE.lock:
        playing = sum(1 for x in SERVICE.sessions.values() if x.state in ('tuning', 'live'))
    note = f' (measured with {playing} channel{"s" if playing != 1 else ""} playing, so it reads low)' if playing else ''
    speeds = []
    ok, err = _try_encoder(uid, gid, [], _session_test_args({'kind': 'x264'}),
                           frames=180, rate=60, record=False)
    if ok and _speed(err):
        speeds.append(_fact('Speed: CPU', 'info', f'{_speed(err):.1f}x real time at 720p60 (x264){note}'))
    gpu_args = _bench_gpu_args(enc)
    if gpu_args:
        args, env, groups = gpu_args
        ok, err = _try_encoder(uid, gid, groups, args, env, frames=180, rate=60, record=False)
        if ok and _speed(err):
            speeds.append(_fact('Speed: GPU', 'info', f'{_speed(err):.1f}x real time at 720p60 ({enc.get("driver") or enc["kind"]}){note}'))
    facts += speeds

    in_use = {k: v for k, v in ENCODER.items() if k not in ('gid', 'gids', 'groups', 'env')}
    hint = _gpu_hint(enc, in_use, setting, on_wsl, node, nv)
    vi = next((f for f in facts if f['label'] == 'vainfo' and f['status'] == 'fail'), None)
    if vi and enc.get('kind') not in ('vaapi', 'nvenc'):
        hint = vi['detail'][0].upper() + vi['detail'][1:] + '. Copy this report when asking for help.'
    if last_good and enc.get('kind') not in ('vaapi', 'nvenc'):
        hint = f"GPU encoding worked here before ({last_good['detail']}) " + hint
    if pool_error:
        # Nothing about the GPU matters until the tuners run.
        hint = f"The tuners couldn't start: {pool_error}. Copy this report when asking for help."
    return {'facts': facts, 'tests': trace,
            'tuners_running': bool(tuner_states) and not pool_error,
            'result': {k: v for k, v in enc.items() if k not in ('gid', 'gids', 'groups', 'env')},
            'in_use': in_use,
            'hint': hint,
            'log': _recent_gpu_log(),
            'choose': _gpu_choice_help(enc, choices),
            'choose_intro': _gpu_choice_intro(enc, choices),
            'help': (_self_help(facts, enc, setting, on_wsl, node, nv, nodes)
                     + _rate_control_help(enc, trace, node))}


def _nvidia_facts(nv: bool, on_wsl: bool) -> list[dict]:
    """What shows an NVIDIA GPU reached the container. Also reported on Windows
    when none was detected, so a missed one can be seen from the report."""
    on_disk = nvidia_lib_paths()
    if not nv and not on_wsl and not on_disk:
        return []
    libs = nvidia_libs()
    env = os.environ.get
    out = [_fact('NVIDIA', 'ok' if nv else 'info',
                 ('detected' if nv else 'not detected')
                 + f' · /dev/nvidiactl {"present" if os.path.exists("/dev/nvidiactl") else "missing"}'
                 + f' · libraries: {", ".join(libs) or "none"}'
                 + f' · NVIDIA_VISIBLE_DEVICES={env("NVIDIA_VISIBLE_DEVICES") or "unset"}'
                 + f' · capabilities={env("NVIDIA_DRIVER_CAPABILITIES") or "unset"}')]
    # The encode library present on disk but not registered (Docker Desktop 4.102's
    # driver-store mount): FFmpeg only finds it through nvidia_env()'s LD_LIBRARY_PATH.
    if on_disk and 'libnvidia-encode.so.1' not in libs:
        out.append(_fact('NVIDIA libraries on disk', 'info',
                         f'{", ".join(on_disk[:3])}: not registered with ldconfig (Docker Desktop 4.102+), '
                         f'so FFmpeg is pointed at them with LD_LIBRARY_PATH={nvidia_env().get("LD_LIBRARY_PATH", "")}'))
    elif on_disk:
        out.append(_fact('NVIDIA libraries on disk', 'info', ', '.join(on_disk[:3])))
    if nv or on_disk:
        name = _nvidia_smi()
        if name:
            out.append(_fact('NVIDIA card', 'info', name))
    return out


def _nvidia_smi() -> str:
    """'name, driver version' of the NVIDIA card, or ''. Docker on Windows puts
    nvidia-smi in /usr/lib/wsl/lib, which isn't on PATH."""
    for exe in ('nvidia-smi', '/usr/lib/wsl/lib/nvidia-smi'):
        line = _first_line([exe, '--query-gpu=name,driver_version', '--format=csv,noheader'])
        if line:
            return line
    return ''


def _gpu_setup_now() -> dict:
    """What a GPU encode depends on outside FastChannels, to compare across upgrades."""
    from ..config import VERSION
    return {'kernel': os.uname().release, 'nvidia': _nvidia_smi() if nvidia_present() else '',
            'fastchannels': VERSION}


def _record_gpu_success(enc: dict) -> None:
    try:
        write_gpu_last_good({'when': time.strftime('%Y-%m-%d %H:%M %Z'), 'kind': enc.get('kind'),
                             'driver': enc.get('driver') or '', **_gpu_setup_now()})
    except Exception as e:   # a diagnostics nicety: never let it break encoder detection
        logger.debug('[capture] could not record GPU last-good: %s', e)


def _gpu_changes_since(good: dict) -> list[str]:
    """What differs now from the last setup GPU encoding worked on."""
    now = _gpu_setup_now()
    names = {'kernel': 'kernel', 'nvidia': 'NVIDIA card/driver', 'fastchannels': 'FastChannels'}
    return [f'{names[k]} {good.get(k) or "none"} → {now[k] or "none"}'
            for k in names if (good.get(k) or '') != (now[k] or '') and (good.get(k) or now[k])]


def _last_good_fact(enc: dict, setting: str) -> dict | None:
    """When the GPU isn't used now but was once: when, on what, and what changed since."""
    good = read_gpu_last_good()
    if not good.get('when') or setting == 'cpu' or enc.get('kind') in ('vaapi', 'nvenc'):
        return None
    changes = _gpu_changes_since(good)
    return _fact('GPU last worked', 'warn',
                 f"{good['when']} with {good.get('driver') or good.get('kind')}, kernel {good.get('kernel')}"
                 + (f", card {good['nvidia']}" if good.get('nvidia') else '')
                 + f", FastChannels {good.get('fastchannels')}. "
                 + ('Changed since: ' + '; '.join(changes) if changes
                    else 'Nothing FastChannels can see has changed since (the host driver or Docker settings may have).'))


def _huc_may_help(enc: dict, trace: list[dict], node: str | None) -> bool:
    """An Intel GPU on the i915 driver that failed its encode test with the host
    not asked to load HuC. Not Panther Lake, which needs a newer driver instead."""
    if not node or enc.get('kind') in ('vaapi', 'nvenc') or not _node_gpu(node).startswith('Intel'):
        return False
    if not any(not t['ok'] and t['test'].startswith(f'-vaapi_device {node} ') for t in trace):
        return False
    driver = os.path.realpath(f'/sys/class/drm/{os.path.basename(node)}/device/driver')
    guc = _read('/sys/module/i915/parameters/enable_guc').strip()
    return os.path.basename(driver) == 'i915' and guc not in ('', '2', '3') and _intel_variant(node) != 'newer'


def _rate_control_help(enc: dict, trace: list[dict], node: str | None) -> list[dict]:
    """The HuC firmware tip: certain when a low-power encoder only offers constant
    quality, otherwise only a maybe."""
    if enc.get('kind') in ('vaapi', 'nvenc'):
        return []
    if any('supported modes: CQP' in (t.get('output') or '') for t in trace):
        title = 'Intel low-power encoder needs HuC firmware'
        why = "This chip's low-power encoder can't encode at a set bitrate until the host loads Intel's HuC firmware."
    elif _huc_may_help(enc, trace, node):
        title = 'Intel HuC firmware might help'
        why = ("Some older Intel chips can't encode until the host loads Intel's HuC firmware. "
               "It isn't certain that's the problem here.")
    else:
        return []
    return [{'title': title,
             'steps': [why + ' On a Debian or Ubuntu host (not Synology and similar), run these and reboot:'],
             'snippet': 'echo "options i915 enable_guc=2" | sudo tee /etc/modprobe.d/i915-guc.conf\n'
                        'sudo update-initramfs -u'}]


_NVIDIA_COMPOSE_WSL = '''    deploy:
      resources:
        reservations:
          devices:
            - driver: nvidia
              count: all
              capabilities: [gpu]
    environment:
      - NVIDIA_DRIVER_CAPABILITIES=compute,video,utility'''

_NVIDIA_COMPOSE_LINUX = '''    runtime: nvidia
    environment:
      - NVIDIA_VISIBLE_DEVICES=all
      - NVIDIA_DRIVER_CAPABILITIES=compute,video,utility'''


def _self_help(facts: list[dict], enc: dict, setting: str, on_wsl: bool, node: str | None,
               nvidia: bool, nodes: list[str]) -> list[dict]:
    """Things to try for whatever failed, each {title, steps[, snippet]}. Mirrors the
    cases that otherwise end up as forum questions; empty when the GPU works."""
    if enc.get('kind') in ('vaapi', 'nvenc'):
        return []
    by = {f['label']: f for f in facts}
    status = lambda label: (by.get(label) or {}).get('status')
    out = []
    add = lambda title, steps, snippet=None: out.append(
        {'title': title, 'steps': steps, **({'snippet': snippet} if snippet else {})})
    if setting == 'cpu':
        add('Encoder is set to CPU only', ['Use the encoder setting on this page and choose Auto, then run this again.'])
        return out
    if status('Memory') == 'warn':
        add('Not enough memory for this many tuners',
            ['Lower the number of tuners on this page, or give the container more RAM.'
             + (' On Docker Desktop: Settings → Resources (or .wslconfig: memory=).' if on_wsl else '')])
    if on_wsl and not node and not nvidia:
        add('Intel or AMD card? Update WSL first',
            ['In PowerShell run: wsl --update , then restart Docker Desktop. An old WSL is a known reason for the GPU not showing up.',
             'Then run: docker run --rm --privileged alpine ls /dev/dri',
             'If it lists renderD128, recreate the container with /dev/dxg, /dev/dri and the /usr/lib/wsl mount.',
             'If it says "No such file or directory", also check for a Docker Desktop update. Until then Intel/AMD GPU '
             'encoding is not possible there, and FastChannels keeps working on the CPU.',
             'If the container refuses to start with a /dev/dri error, remove that line from your compose file.'])
        add('NVIDIA card? Use its own setup',
            ['NVIDIA GPUs do not need /dev/dxg or /dev/dri. Remove those lines, add this to the FastChannels service '
             'and recreate the container:'], _NVIDIA_COMPOSE_WSL)
    elif on_wsl and not wsl_libs_present() and not (nvidia and not node):
        add('Mount the Windows GPU libraries', ['Add this under volumes: for the FastChannels service and recreate the container:'],
            '      - /usr/lib/wsl:/usr/lib/wsl:ro')
    elif not on_wsl and not node and not nvidia:
        add('No GPU reached the container',
            ['On the host run: ls /dev/dri . If it does not exist, the host has no GPU driver loaded (or no GPU).',
             'NVIDIA card: install the NVIDIA Container Toolkit and use the NVIDIA setup below.',
             'Intel/AMD card: add the device to the FastChannels service and recreate the container:'],
            '    devices:\n      - /dev/dri:/dev/dri')
        add('NVIDIA setup', ['Add this to the FastChannels service and recreate the container:'], _NVIDIA_COMPOSE_LINUX)
        if status('Container type') == 'warn':
            add('Proxmox / LXC', ['Give the LXC the GPU first (Resources → Add → Device Passthrough: /dev/dri/renderD128), '
                                  'restart it, check ls /dev/dri inside it, then pass /dev/dri to Docker.'])
    if node and any(f['label'].strip().startswith('renderD') and f['status'] == 'fail' for f in facts):
        add('The capture user cannot open the GPU',
            ['Check the SELinux and user-namespace lines above. On SELinux hosts add this to the service:'],
            '    security_opt:\n      - label=disable')
        add('LXC or restricted container', ['If this is a Proxmox LXC or rootless Docker, the device must be readable inside it: '
                                            'check ls -l /dev/dri in the container.'])
    if any('kernel driver radeon' in (f.get('detail') or '') for f in facts):
        add('Old AMD driver', ['The "radeon" kernel driver cannot encode. Older AMD cards need the amdgpu driver on the host; '
                               'otherwise FastChannels uses the CPU.'])
    if nvidia:
        caps = os.environ.get('NVIDIA_DRIVER_CAPABILITIES') or ''
        if 'video' not in caps and 'all' not in caps:
            add('NVIDIA: the video capability is missing',
                ['The encoder is only available inside the container when NVIDIA_DRIVER_CAPABILITIES includes video. '
                 'Set it and recreate the container:'], '    environment:\n      - NVIDIA_DRIVER_CAPABILITIES=compute,video,utility')
        elif not os.path.exists('/dev/nvidiactl') and not nvidia_libs() and not nvidia_lib_paths():
            add('NVIDIA: the GPU was not passed in',
                ['Install the NVIDIA Container Toolkit (Linux) or a current NVIDIA driver (Windows) and add the NVIDIA settings '
                 'to the service.'], _NVIDIA_COMPOSE_WSL if on_wsl else _NVIDIA_COMPOSE_LINUX)
    if node and not installer.gpu_drivers_present():
        add('GPU drivers are not installed', ['Use Reinstall on this page, wait for it to finish, then run this again.'])
    if ENCODER.get('offer_newer'):      # the same test as the button itself
        add('Panther Lake: a newer Intel driver is available (experimental)',
            ['Close this window and use "Try a newer Intel driver" under Encoder on the Bridge page.'])
    elif (by.get('vainfo') or {}).get('detail') == _INTEL_NO_H264:
        add('The driver offers no H.264 encoder for this GPU',
            ['It may be the driver and not the hardware. Use Copy report and post it so it can be looked into. '
             'The CPU is used meanwhile.'])
    elif status('vainfo') == 'fail' and 'NO H.264' in by['vainfo']['detail']:
        add('The GPU has no H.264 encoder', ['vainfo lists no H.264 encode for this GPU or driver, so GPU encoding cannot work on it. '
                                             'Nothing to fix; the CPU is used.'])
    if not out and node:
        add('The test encode failed',
            ['Open the failed test below and read the FFmpeg output. Copy the report if you ask for help.'])
    return out


def _gpu_choice_help(enc: dict, choices: list[dict]) -> list[dict]:
    """With two or more GPUs: for each one not in use, the compose lines that make
    FastChannels use it. There is no setting; it's whichever GPU is passed in."""
    if len(choices) < 2:
        return []
    out = []
    for gpu in choices:
        if _gpu_in_use(enc, gpu):
            continue
        if gpu['vendor'] == 'NVIDIA':
            out.append({'title': 'To use the NVIDIA GPU',
                        'steps': ['Remove the /dev/dri lines from the FastChannels service, add these (they need the '
                                  'NVIDIA Container Toolkit on the host) and recreate the container:'],
                        'snippet': _NVIDIA_COMPOSE_LINUX})
        else:
            name = os.path.basename(gpu['node'])
            nvidia_too = any(g['vendor'] == 'NVIDIA' for g in choices)
            out.append({'title': f"To use the {gpu['vendor']} GPU ({name})",
                        'steps': ['In the FastChannels service, pass in only this device instead of all of /dev/dri'
                                  + (', remove the NVIDIA settings' if nvidia_too else '')
                                  + ' and recreate the container:'],
                        'snippet': f"    devices:\n      - {gpu['node']}:{gpu['node']}"})
    return out


def _gpu_choice_intro(enc: dict, choices: list[dict]) -> str:
    """Says first that switching is optional, so it doesn't read as a fix."""
    if len(choices) < 2:
        return ''
    used = next((g for g in choices if _gpu_in_use(enc, g)), None)
    if not used:
        return 'No GPU is being used right now. You can try passing in just one of them:'
    node = f" ({os.path.basename(used['node'])})" if used['node'] else ''
    other = 'the other one' if len(choices) == 2 else 'another one'
    return f"Your {used['vendor']} GPU{node} is in use and nothing needs changing. To use {other} instead:"


def _gpu_in_use(enc: dict, gpu: dict) -> bool:
    if enc.get('kind') == 'nvenc':
        return gpu['vendor'] == 'NVIDIA'
    return enc.get('kind') == 'vaapi' and gpu['node'] == enc.get('device')


def _gpu_list_fact(enc: dict, choices: list[dict]) -> dict:
    names = [gpu['vendor'] + (f" ({os.path.basename(gpu['node'])})" if gpu['node'] else '')
             + (' in use' if _gpu_in_use(enc, gpu) else '') for gpu in choices]
    return _fact('GPUs found', 'info', ', '.join(names))


def _gpu_hint(enc: dict, in_use: dict, setting: str, on_wsl: bool, node: str | None,
              nvidia: bool) -> str:
    """What to do next, in plain words, for the most common ways this goes wrong."""
    if enc.get('kind') in ('vaapi', 'nvenc'):
        if in_use.get('kind') not in ('vaapi', 'nvenc'):
            return ('GPU encoding works now, but the running tuners are on the CPU. Turn Built-in Capture off and on '
                    'to pick it up.')
        return 'GPU encoding works.'
    if setting == 'cpu':
        return 'Encoder is set to CPU only. Set it to Auto to try the GPU.'
    if on_wsl and not node and not nvidia and os.environ.get('NVIDIA_DRIVER_CAPABILITIES') is None \
            and 'nvidia' in _read('/proc/modules').lower():
        return ('An NVIDIA driver is in the Docker VM but the container did not get the GPU. Use the NVIDIA steps '
                '(deploy reservation with driver nvidia, plus NVIDIA_DRIVER_CAPABILITIES=compute,video,utility).')
    if nvidia and not node:
        return 'The NVIDIA GPU reached the container but the test encode failed. Copy this report when asking for help; the FFmpeg output below shows why.'
    if on_wsl and not node:
        return ('Docker Desktop\'s VM has no /dev/dri render node. For Intel/AMD, first run "wsl --update" and restart '
                'Docker Desktop. If it is still missing: remove the "/dev/dri" line (Docker refuses to start with it) and use the CPU. NVIDIA cards work on '
                'Windows without /dev/dxg or /dev/dri: see the NVIDIA steps.')
    if not node and not nvidia and not on_wsl:
        return 'No GPU reached the container. Add the GPU lines for your setup (see "How?" on this page), then recreate the container.'
    if on_wsl and not wsl_libs_present():
        return 'Mount /usr/lib/wsl into the container: add "- /usr/lib/wsl:/usr/lib/wsl:ro" under volumes.'
    if not installer.gpu_drivers_present():
        return 'GPU drivers aren\'t installed yet. Use Reinstall on this page, then run this again.'
    return 'The GPU reached the container but the test encode failed. Copy this report when asking for help; the FFmpeg output below shows why.'


def _encoder_groups(enc: dict) -> list[int]:
    """Supplementary groups the capture user needs for this encoder's device nodes."""
    if enc.get('kind') == 'vaapi':
        return list(enc.get('gids') or [enc['gid']])
    if enc.get('kind') == 'nvenc':
        return list(enc.get('groups') or [])
    return []


def _video_encoder_args(t: 'Tuner', enc: dict) -> tuple[list[str], list[str]]:
    """(global args before the inputs, video output args) for this tuner's preset."""
    gop = t.fps * 2
    gop_args = ['-g', str(gop), '-keyint_min', str(gop)]
    # x11grab tags its frames as RGB, and the GPU encoders carry that into the
    # H.264 VUI (matrix "gbr"). Channels DVR copies that value into a
    # `-colorspace gbr` transcode option, which FFmpeg's parser rejects, so every
    # remote/transcoded play failed. Tag what we actually emit: BT.709 limited.
    color_args = ['-colorspace', 'bt709', '-color_primaries', 'bt709',
                  '-color_trc', 'bt709', '-color_range', 'tv']
    if enc.get('kind') == 'nvenc':
        # x11grab's bgr0 goes straight in: NVENC converts on the GPU. Same bitrate
        # headroom as VA-API until someone measures NVENC against x264 (experimental).
        kbps = int(t.kbps * GPU_BITRATE_FACTOR)
        return ([], ['-c:v', 'h264_nvenc', '-preset', 'p5', '-tune', 'hq', '-profile:v', 'high',
                     '-rc', 'vbr', '-spatial-aq', '1',
                     '-b:v', f'{kbps}k', '-maxrate', f'{kbps}k', '-bufsize', f'{kbps * 2}k',
                     '-forced-idr', '1', *gop_args, *color_args])
    if enc.get('kind') == 'vaapi':
        kbps = int(t.kbps * GPU_BITRATE_FACTOR)
        vf = _VAAPI_GPU_CONVERT
        if enc.get('upload') == 'cpu':
            # D3D12 that can't upload/convert bgr0 itself (see _detect_wsl_vaapi).
            vf = 'scale=out_color_matrix=bt709:out_range=tv,format=nv12,hwupload'
        if t.height >= 1080 and t.fps == 60:
            # radeonsi (Mesa 25.0, Radeon 680M) hangs on the first frame at 1080p59.94
            # whenever the SPS carries a colour description: any primaries/trc/matrix,
            # BT.709 or BT.601. 1080p30, 1080p at exactly 60 and 900p are fine. Tag the
            # range only, and strip x11grab's RGB matrix so "gbr" can't come back;
            # players treat an untagged HD stream as BT.709, which is what we emit.
            vf += ',setparams=colorspace=unknown:color_primaries=unknown:color_trc=unknown:range=tv'
            color_args = ['-color_range', 'tv']
        return (['-vaapi_device', enc['device']],
                # Colour conversion on the GPU too: CPU-side format=nv12 cost ~2x the CPU.
                ['-vf', vf,
                 '-c:v', 'h264_vaapi', *(['-low_power', '1'] if enc.get('low_power') else []),
                 *_vaapi_rate_args(kbps), *gop_args, *color_args])
    # No -tune zerolatency: it drops B-frames and lookahead (~0.6 dB at the same
    # bitrate in the 2026-11-19 A/B) and buys nothing with 2 s HLS segments.
    return ([], ['-c:v', 'libx264', '-preset', 'veryfast', '-pix_fmt', 'yuv420p',
                 '-b:v', f'{t.kbps}k', '-maxrate', f'{t.kbps}k', '-bufsize', f'{t.kbps * 2}k',
                 *gop_args, '-sc_threshold', '0', *color_args])


# ── tuners ────────────────────────────────────────────────────────────────────

class _TunerRetired(Exception):
    """The pool was stopped while this tuner was still starting."""


def _leftover_pids(uid: int, display: int, profile: str) -> list[int]:
    """The capture user's Xvfb on this display and Chrome on this profile."""
    # Chrome rewrites its command line into one space-separated string.
    on_profile = re.compile(rf'--user-data-dir={re.escape(profile)}(?=[\0 ]|$)')
    pids = []
    for proc in glob.glob('/proc/[0-9]*'):
        try:
            if os.stat(proc).st_uid != uid:
                continue
            with open(f'{proc}/cmdline', 'rb') as f:
                cmdline = f.read().decode('utf-8', 'replace')
        except OSError:
            continue
        args = cmdline.split('\0')
        is_xvfb = os.path.basename(args[0]) == 'Xvfb' and f':{display}' in args[1:]
        if is_xvfb or on_profile.search(cmdline):
            pids.append(int(os.path.basename(proc)))
    return pids


def _leftover_av_pids(uid: int) -> list[int]:
    """The capture user's PulseAudio and screen-grabbing FFmpeg."""
    pids = []
    for proc in glob.glob('/proc/[0-9]*'):
        try:
            if os.stat(proc).st_uid != uid:
                continue
            with open(f'{proc}/cmdline', 'rb') as f:
                args = f.read().decode('utf-8', 'replace').split('\0')
        except OSError:
            continue
        name = os.path.basename(args[0])
        if name == 'pulseaudio' or (name == 'ffmpeg' and 'x11grab' in args):
            pids.append(int(os.path.basename(proc)))
    return pids


def _kill_found(find) -> None:
    """SIGTERM, then SIGKILL, whatever find() keeps returning."""
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for pid in find():
            try:
                os.kill(pid, sig)
            except OSError:
                pass
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if not find():
                return
            time.sleep(0.1)


def _clone_skip(name: str) -> bool:
    return (name.startswith(('Singleton', 'LOCK', 'LOG')) or name.endswith('-journal')
            or name.endswith('-wal') or name.endswith('-shm'))


def _copy_tree(src: str, dst: str) -> None:
    """Copy a profile directory that a running Chrome may be writing: files that
    vanish mid-copy (temp files) are skipped, not an error."""
    for root, dirs, files in os.walk(src):
        dirs[:] = [d for d in dirs if d not in _CLONE_SKIP_DIRS]
        out = os.path.join(dst, os.path.relpath(root, src))
        os.makedirs(out, exist_ok=True)
        for name in files:
            if _clone_skip(name):
                continue
            try:
                shutil.copy2(os.path.join(root, name), os.path.join(out, name))
            except (FileNotFoundError, IsADirectoryError):
                pass


def _copy_sqlite(src: str, dst: str) -> None:
    """A consistent copy of a SQLite file the master's Chrome may be writing (the
    plain copy can catch it mid-transaction). Keeps the plain copy if Chrome holds
    the file locked."""
    import sqlite3
    if not os.path.exists(src):
        return
    tmp = dst + '.bak'
    try:
        with sqlite3.connect(f'file:{src}?mode=ro', uri=True, timeout=2) as a, sqlite3.connect(tmp) as b:
            a.backup(b)
        os.replace(tmp, dst)
    except sqlite3.Error as e:
        logger.debug('[capture] consistent copy of %s failed (%s); keeping the plain copy', src, e)
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _clone_signin(t: 'Tuner') -> int | None:
    """Before this tuner's Chrome starts: give it a copy of the master tuner's whole
    profile (its site sign-in), and count it signed in. Returns the master's index,
    or None when there is nothing to copy.

    The way Charon shares one sign-in across its tuners. Only a whole profile, and
    only into a stopped Chrome: copying just the cookies into a running tuner got
    the sign-in revoked when tested (2026-12-07). One site at a time: every
    SITE_SOURCES site would share the one profile, and YouTube TV is the only one."""
    for site in sorted(SITE_SOURCES):
        m = sites.master(site)
        if m is None or m == t.index or m not in sites.signed_in_tuners(site):
            continue
        src = os.path.join(PROFILES_DIR, f't{m}')
        if not os.path.isdir(os.path.join(src, 'Default')):
            continue
        default = os.path.join(t.profile, 'Default')
        fresh = default + '.clone'
        shutil.rmtree(fresh, ignore_errors=True)
        _copy_tree(os.path.join(src, 'Default'), fresh)
        for cookies in ('Cookies', os.path.join('Network', 'Cookies')):
            if os.path.exists(os.path.join(fresh, cookies)):
                _copy_sqlite(os.path.join(src, 'Default', cookies), os.path.join(fresh, cookies))
        shutil.rmtree(default, ignore_errors=True)
        os.replace(fresh, default)
        if os.path.exists(os.path.join(src, 'Local State')):
            shutil.copy2(os.path.join(src, 'Local State'), os.path.join(t.profile, 'Local State'))
        for root, dirs, files in os.walk(t.profile):
            for name in dirs + files:
                os.lchown(os.path.join(root, name), t.uid, t.gid)
        sites.set_signed_in(site, t.index, True)
        return m
    return None


def _note_signed_out(site: str, t: 'Tuner') -> str:
    """A tuner found itself signed out of a site. The master (or a copy just made
    from it) means the sign-in itself is gone: every tuner is out. An older copy has
    only gone stale: it drops out, and _reclone() gives it a fresh one."""
    name = sites.SITE_NAMES[site]
    fresh_copy = t.clone_of is not None and time.monotonic() - t.cloned_at < CLONE_FRESH_SECONDS
    if t.index == sites.master(site) or fresh_copy:
        sites.sign_out_all(site)
        logger.warning('[capture] %s signed out (found on tuner %d): sign in again on its card',
                       name, t.index)
        return f'{name} signed out. Sign in again on its card on the Sources page.'
    sites.set_signed_in(site, t.index, False)
    logger.info('[capture] tuner %d: its copy of the %s sign-in went stale; renewing it', t.index, name)
    return (f"{name}: this tuner's copy of the sign-in went stale and is being renewed. "
            'Try again in a few seconds.')


class Tuner:
    def __init__(self, index: int, quality: str, uid: int, gid: int):
        self.index = index
        self.quality = quality
        self.width, self.height, self.fps, self.kbps = QUALITY_PRESETS[quality]
        self.uid, self.gid = uid, gid
        self.display = DISPLAY_BASE + index
        self.cdp_port = CDP_PORT_BASE + index
        self.sink = f'fct{index}'
        self.profile = os.path.join(PROFILES_DIR, f't{index}')
        self.xvfb: subprocess.Popen | None = None
        self.chrome: subprocess.Popen | None = None
        self.state = 'stopped'      # stopped | starting | idle | busy | signin | guide | error | asleep
        self.error = ''
        self.idle_since = time.monotonic()   # for cold mode (keep_warm off)
        self.parked_at = 0.0                 # a site page left loaded since
        self.session: 'Session | None' = None
        self.retired = threading.Event()
        self.in_pool_start = False   # the pool logs one summary for these
        self._spawn_lock = threading.Lock()   # orders a spawn against retire()
        self.clone_of: int | None = None      # master tuner whose sign-in this has a copy of
        self.cloned_at = 0.0
        self.clone_tried_at = -CLONE_RETRY_SECONDS
        self.webgl = False      # Chrome running with WEBGL_CHROME_FLAGS (one page session)
        self.swapping = False   # Chrome restarting for that: not dead, leave it be

    @property
    def env(self) -> dict:
        env = _base_env(HOME_DIR)
        env.update(DISPLAY=f':{self.display}', PULSE_SINK=self.sink)
        return env

    def start(self) -> None:
        self.state, self.error = 'starting', ''
        # Under the lock: a retired tuner must not kill its replacement's processes.
        with self._spawn_lock:
            if self.retired.is_set():
                raise _TunerRetired
            self._kill_leftovers()
        os.makedirs(self.profile, exist_ok=True)
        os.chown(self.profile, self.uid, self.gid)
        self.clone_of = None
        try:
            self.clone_of = _clone_signin(self)
        except Exception as e:
            self.clone_tried_at = time.monotonic()      # _reclone() waits before trying again
            logger.warning('[capture] tuner %d: could not copy the site sign-in (%s)', self.index, e)
        if self.clone_of is not None:
            self.cloned_at = time.monotonic()
            logger.info('[capture] tuner %d: copied the sign-in from tuner %d', self.index, self.clone_of)
        # Drop the HTTP/code caches: the profile persists for Widevine, and a cached
        # copy of fc_player.js from an older FastChannels must never drive a capture.
        for cache in ('Cache', 'Code Cache', 'GPUCache'):
            shutil.rmtree(os.path.join(self.profile, 'Default', cache), ignore_errors=True)
        # Chrome refuses to start if a previous run's lock survived a hard kill.
        for name in ('SingletonLock', 'SingletonSocket', 'SingletonCookie'):
            try:
                os.unlink(os.path.join(self.profile, name))
            except OSError:
                pass
        sock = f'/tmp/.X11-unix/X{self.display}'
        # A hard-killed Xvfb leaves its socket and lock behind; /tmp survives a
        # container restart, and Xvfb refuses a display whose lock file exists.
        for stale in (sock, f'/tmp/.X{self.display}-lock'):
            try:
                os.unlink(stale)
            except OSError:
                pass
        # One pixel larger than the capture: with no window manager, Chrome shrinks a
        # window that exactly fills the screen to (w-1)x(h-1), so every frame would be
        # resampled (soft picture, 1 px black edge). A w x h window on a (w+1)x(h+1)
        # screen gets an exact w x h viewport at 0,0, which is all x11grab reads.
        log = os.path.join(RUN_DIR, f'xvfb{self.index}.log')
        try:
            os.unlink(log)    # only this attempt's output
        except OSError:
            pass
        xvfb = self._spawn_part('xvfb', ['Xvfb', f':{self.display}', '-screen', '0',
                                         f'{self.width + 1}x{self.height + 1}x24', '-nolisten', 'tcp', '-ac'],
                                log_name=f'xvfb{self.index}')
        for _ in range(50):
            if os.path.exists(sock) or xvfb.poll() is not None:
                break
            self._pause(0.1)
        if not os.path.exists(sock):
            raise RuntimeError(self._xvfb_failure(xvfb, log))
        self._start_chrome()
        self.idle_since = time.monotonic()
        self.state = 'idle'
        logger.log(logging.DEBUG if self.in_pool_start else logging.INFO,
                   '[capture] tuner %d ready (:%d, %s)', self.index, self.display, self.quality)
        self.in_pool_start = False

    def _start_chrome(self, widevine: bool = True) -> None:
        chrome = self._spawn_part('chrome', [
            CHROME_BIN,
            '--no-sandbox',                     # no user namespaces inside Docker
            '--disable-dev-shm-usage',          # Docker's default /dev/shm is 64 MB
            '--no-first-run', '--no-default-browser-check', '--password-store=basic',
            f'--user-data-dir={self.profile}',
            '--autoplay-policy=no-user-gesture-required',
            '--kiosk', '--window-position=0,0', f'--window-size={self.width},{self.height}',
            '--disable-background-media-suspend', '--disable-renderer-backgrounding',
            '--disable-backgrounding-occluded-windows', '--disable-background-timer-throttling',
            '--disable-features=Translate,MediaRouter,GlobalMediaControls',
            '--hide-scrollbars', '--disable-notifications',
            f'--remote-debugging-port={self.cdp_port}', '--remote-debugging-address=127.0.0.1',
            *(WEBGL_CHROME_FLAGS if self.webgl else []),
            'about:blank',
        ], nice=NICE_CHROME, log_name=f'chrome{self.index}')
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if chrome.poll() is not None:
                raise RuntimeError(f'Chrome exited during startup (code {chrome.returncode}); '
                                   f'see {RUN_DIR}/chrome{self.index}.log')
            try:
                requests.get(f'http://127.0.0.1:{self.cdp_port}/json/version', timeout=1)
                break
            except requests.RequestException:
                self._pause(0.3)
        else:
            raise RuntimeError('Chrome DevTools endpoint did not come up')
        if widevine:
            self._wait_widevine()

    def _wait_widevine(self) -> None:
        """Widevine registers asynchronously after launch; a /watch load before that
        fails Shaka's support check ("browser-unsupported"). Ask Chrome until it says
        yes, at most WIDEVINE_SETTLE_SECONDS (the fixed wait this replaced). With the
        Widevine bundled with Chrome it answers yes about 0.2 s after DevTools is up
        (2026-12-07). The question needs a secure context, which about:blank is not:
        Chrome's own DevTools endpoint on 127.0.0.1 is, and is always there."""
        started = time.monotonic()
        deadline = started + WIDEVINE_SETTLE_SECONDS
        try:
            _navigate(self.cdp_port, f'http://127.0.0.1:{self.cdp_port}/json/version', retry=False)
            while time.monotonic() < deadline:
                try:
                    if _evaluate(self.cdp_port, _WIDEVINE_READY_JS) == 'ok':
                        logger.debug('[capture] tuner %d: Widevine ready after %.1fs',
                                     self.index, time.monotonic() - started)
                        return
                except Exception:
                    pass        # page still loading
                self._pause(0.2)
            logger.warning('[capture] tuner %d: Widevine not ready after %ds; going on',
                           self.index, WIDEVINE_SETTLE_SECONDS)
        except _TunerRetired:
            raise
        except Exception as e:
            logger.info('[capture] tuner %d: could not ask for Widevine (%s); waiting it out', self.index, e)
            self._pause(max(0.0, deadline - time.monotonic()))
        finally:
            if not self.retired.is_set():
                self.blank()

    def set_webgl(self, on: bool) -> None:
        """Restart this tuner's Chrome with or without WebGL (same screen, profile and
        sign-ins). Called by its session, which holds the tuner busy meanwhile."""
        if on == self.webgl and self.alive():
            return
        self.swapping = True
        try:
            _kill(self.chrome)
            self.chrome = None
            for name in ('SingletonLock', 'SingletonSocket', 'SingletonCookie'):
                try:
                    os.unlink(os.path.join(self.profile, name))
                except OSError:
                    pass
            self.webgl = on
            # A WebGL Chrome only ever shows a web page, which needs no Widevine:
            # skipping its settle keeps the tune inside Channels DVR's patience.
            # Going back waits it out, since the next channel may be DRM.
            self._start_chrome(widevine=not on)
        finally:
            self.swapping = False
        logger.info('[capture] tuner %d: Chrome restarted %s WebGL', self.index, 'with' if on else 'without')

    def _spawn_part(self, name: str, cmd: list[str], **kwargs) -> subprocess.Popen:
        """Start Xvfb or Chrome and record it as self.<name>, unless retired."""
        with self._spawn_lock:
            if self.retired.is_set():
                raise _TunerRetired
            proc = _spawn(cmd, uid=self.uid, gid=self.gid, env=self.env, **kwargs)
            setattr(self, name, proc)
        return proc

    def _pause(self, seconds: float) -> None:
        if self.retired.wait(seconds):
            raise _TunerRetired

    def _kill_leftovers(self) -> None:
        """An Xvfb or Chrome that outlived its tuner (a crashed capture service,
        say) holds the display or the profile, so every later start fails."""
        pids = _leftover_pids(self.uid, self.display, self.profile)
        if not pids:
            return
        logger.warning('[capture] tuner %d: stopping %d leftover process(es) from an earlier run',
                       self.index, len(pids))
        _kill_found(lambda: _leftover_pids(self.uid, self.display, self.profile))

    def _xvfb_failure(self, xvfb: subprocess.Popen, log: str) -> str:
        code = xvfb.poll()
        how = f'exited with code {code}' if code is not None else 'not ready after 5 s'
        try:
            with open(log, errors='replace') as f:
                lines = [ln.replace('(EE)', '').strip() for ln in f]
        except OSError:
            lines = []
        tail = [ln for ln in lines if ln][-6:]
        for line in tail:
            logger.error('[capture] Xvfb :%d: %s', self.display, line)
        return (f'Xvfb :{self.display} did not start ({how})'
                + (f': {tail[-1]}' if tail else ', with no output'))

    def retire(self) -> None:
        """Stop for good (the pool is going away). A start still running in another
        thread gives up and cannot spawn anything after this."""
        with self._spawn_lock:
            self.retired.set()
        self.stop()

    def alive(self) -> bool:
        return (self.xvfb is not None and self.xvfb.poll() is None
                and self.chrome is not None and self.chrome.poll() is None)

    def stop(self) -> None:
        _kill(self.chrome)
        _kill(self.xvfb)
        self.chrome = self.xvfb = None
        self.webgl = False
        self.state = 'stopped'

    def sleep(self) -> None:
        """Cold mode: close Chrome and the screen; the next tune starts them."""
        _kill(self.chrome)
        _kill(self.xvfb)
        self.chrome = self.xvfb = None
        self.webgl = False
        self.state = 'asleep'

    def blank(self) -> None:
        try:
            # No retry: reap() blanks parked tuners while holding the pool lock.
            _navigate(self.cdp_port, 'about:blank', retry=False)
        except Exception as e:
            logger.warning('[capture] tuner %d: could not blank page (%s)', self.index, e)

    def describe(self) -> dict:
        s = self.session
        return {'index': self.index, 'state': self.state, 'error': self.error,
                'signed_in': sorted(x for x in SITE_SOURCES if self.index in sites.signed_in_tuners(x)),
                'signin_copy_of': self.clone_of,
                'channel_id': s.channel_id if s else None, 'session': s.id if s else None}


# ── sessions ──────────────────────────────────────────────────────────────────

class Session:
    def __init__(self, channel_id: int, tuner: Tuner, site: str = '', key: str = '',
                 page_url: str = '', page_wait: int = 0, page_clicks: list | None = None, page_tz: str = '',
                 page_webgl: bool = False):
        self.id = secrets.token_hex(8)
        self.page_url = page_url      # a custom "web page" channel: record this page
        self.page_wait = page_wait    # seconds to let it settle once loaded
        self.page_clicks = list(page_clicks or [])   # buttons to press once settled
        self.page_tz = page_tz        # Settings time zone for the page's clock ('' = container's)
        self.page_webgl = page_webgl  # run on a Chrome with WebGL (restarts the tuner's Chrome)
        self._page_checked = ''       # last address the browser was at that passed the URL policy
        self._page_misses = 0
        self.channel_id = channel_id
        self.site = site              # '' = our /watch page
        self.key = key                # the site's own id for the channel
        self.tuner = tuner
        self.dir = os.path.join(SESSION_ROOT, self.id)
        self.state = 'tuning'          # tuning | live | failed | ended
        self.error = ''
        self.created = time.time()
        self.live_at: float | None = None
        self.last_touch = time.monotonic()
        self.released = False          # a viewer said it left; cleared by the next poll
        self.ended_at: float | None = None
        self.ffmpeg: subprocess.Popen | None = None
        self.reloads = 0
        self.video_size = ''
        self.encoder: dict = {}
        self.short_segments = STARTUP_PRESETS[read_config()['startup']]
        self.ffmpeg_started = 0.0
        self._stop = threading.Event()
        # Health samples for the Bridge page: ffmpeg -progress blocks (every 2 s)
        # and the page's frame counters (every _watch poll, 5 s).
        self._ff_samples: deque = deque(maxlen=8)
        self._page_samples: deque = deque(maxlen=4)
        self._page_last: dict = {}
        self._last_reload_at = 0.0
        self._encoder_proven = False

    def touch(self) -> None:
        self.last_touch = time.monotonic()
        self.released = False

    @property
    def watch_url(self) -> str:
        if self.page_url:
            return self.page_url
        if self.site:
            return sites.watch_url(self.site, self.key) or sites.GUIDE_URLS[self.site]
        # h= caps the variant the page picks at what the capture keeps (see watch.html).
        return f'{WATCH_BASE}/watch/{self.channel_id}?capture=1&h={self.tuner.height}&_v=3'

    def describe(self) -> dict:
        return {'session': self.id, 'channel_id': self.channel_id, 'state': self.state, 'site': self.site,
                'error': self.error, 'tuner': self.tuner.index, 'dir': self.dir,
                'video_size': self.video_size, 'reloads': self.reloads,
                'encoder': self.encoder.get('kind', ''),
                'age_s': int(time.time() - self.created),
                'live_s': int(time.time() - self.live_at) if self.live_at else 0,
                'idle_s': int(time.monotonic() - self.last_touch),
                'stats': self.stats()}

    def stats(self) -> dict:
        """Is the picture smooth? Two independent views, each a rate over the last
        ~15 s: what the page decodes (upstream / Chrome) and how many real frames
        ffmpeg grabs (the capture itself; duplicates mean the grab fell behind)."""
        target = self.tuner.fps * 1000 / 1001
        out = {'target_fps': round(target, 2), 'health': 'starting', 'why': ''}
        page = self._page_last
        out['source'] = page.get('source')
        out['buffer_s'] = page.get('buffer_s')
        ff = list(self._ff_samples)
        if len(ff) >= 2 and ff[-1]['t'] > ff[0]['t']:
            a, b = ff[0], ff[-1]
            dt = b['t'] - a['t']
            out['capture_fps'] = round(((b['frame'] - b['dup']) - (a['frame'] - a['dup'])) / dt, 1)
            out['dup_pct'] = round(100 * (b['dup'] - a['dup']) / max(1, b['frame'] - a['frame']), 1)
            out['out_kbps'] = b.get('kbps') or self._segment_kbps()
            out['speed'] = b.get('speed')
        pg = list(self._page_samples)
        if len(pg) >= 2 and pg[-1]['t'] > pg[0]['t']:
            a, b = pg[0], pg[-1]
            dt = b['t'] - a['t']
            if a['decoded'] is not None and b['decoded'] is not None and b['decoded'] >= a['decoded']:
                out['decoded_fps'] = round((b['decoded'] - a['decoded']) / dt, 1)
                out['dropped_per_min'] = round(60 * max(0, (b['dropped'] or 0) - (a['dropped'] or 0)) / dt, 1)
            prev = pg[-2]['ct']
            out['advancing'] = b['ct'] is not None and prev is not None and b['ct'] > prev
        out['reloads'] = self.reloads
        if self.state != 'live' or 'capture_fps' not in out or 'decoded_fps' not in out:
            return out
        src_fps = (out['source'] or {}).get('fps') or 0
        expect_decode = min(src_fps or target, target)
        if not out['advancing'] or time.monotonic() - self._last_reload_at < 30:
            out['health'], out['why'] = 'buffering', 'video paused or reloading'
        elif out['capture_fps'] < 0.9 * target:
            out['health'], out['why'] = 'choppy', 'capture is missing frames'
        elif out['decoded_fps'] < 0.9 * expect_decode or out['dropped_per_min'] > 60:
            out['health'], out['why'] = 'choppy', 'Chrome is not keeping up with the video'
        else:
            out['health'] = 'smooth'
        return out

    def _segment_kbps(self) -> int | None:
        """Output bitrate from the newest HLS segments (the hls muxer reports N/A)."""
        try:
            with open(os.path.join(self.dir, 'index.m3u8')) as fp:
                lines = fp.read().splitlines()
            secs = size = 0.0
            pairs = [(lines[i], lines[i + 1]) for i in range(len(lines) - 1) if lines[i].startswith('#EXTINF:')]
            for inf, name in pairs[-4:]:
                size += os.path.getsize(os.path.join(self.dir, name.strip()))
                secs += float(inf[8:].split(',')[0])
            return round(size * 8 / secs / 1000) if secs else None
        except (OSError, ValueError):
            return None

    def _read_progress(self, proc: subprocess.Popen) -> None:
        """Drain ffmpeg -progress key=value blocks from stdout into samples."""
        block: dict = {}
        try:
            for raw in proc.stdout:
                line = raw.decode('utf-8', 'replace').strip()
                if '=' not in line:
                    continue
                k, v = line.split('=', 1)
                if k != 'progress':
                    block[k] = v
                    continue
                try:
                    kbps = block.get('bitrate', '').replace('kbits/s', '').strip()
                    self._ff_samples.append({
                        't': time.monotonic(),
                        'frame': int(block.get('frame') or 0),
                        'dup': int(block.get('dup_frames') or 0),
                        'drop': int(block.get('drop_frames') or 0),
                        'kbps': round(float(kbps)) if kbps and kbps != 'N/A' else None,
                        'speed': (block.get('speed') or '').strip().rstrip('x') or None,
                    })
                except ValueError:
                    pass
                block = {}
        except (OSError, ValueError):
            pass
        finally:
            try:
                proc.stdout.close()
            except OSError:
                pass

    def _note_page(self, st: dict) -> None:
        if not st:
            return
        self._page_last = st
        self._page_samples.append({'t': time.monotonic(), 'decoded': st.get('decoded'),
                                   'dropped': st.get('dropped'), 'ct': st.get('current_time')})

    # run in its own thread
    def run(self) -> None:
        t = self.tuner
        try:
            os.makedirs(self.dir, exist_ok=True)
            os.chown(self.dir, t.uid, t.gid)
            if self.site and not sites.watch_url(self.site, self.key):
                # Nothing was on this channel last time we looked: look again.
                _navigate(t.cdp_port, sites.GUIDE_URLS[self.site])
                _fetch_guide(self.site, t.cdp_port)
                if not sites.watch_url(self.site, self.key):
                    raise RuntimeError('nothing is on this channel right now')
            t.parked_at = 0.0
            state = self._load_page() if self.page_url else self._switch_in_page()
            if state is None:
                _navigate(t.cdp_port, self.watch_url)
                state = self._wait_playing()
            self.video_size = state.get('video_size') or ''
            self._start_ffmpeg()
            self.state, self.live_at = 'live', time.time()
            logger.info('[capture] session %s channel id %s live on tuner %d (source video %s)',
                        self.id, self.channel_id, t.index, self.video_size)
            self._watch()
        except Exception as e:
            if not self._stop.is_set():
                self.state, self.error = 'failed', str(e)[:300]
                if self.site and sites.SIGNED_OUT in str(e):
                    self.error = _note_signed_out(self.site, t)
                elif self.site and re.search(r'too many|devices|concurrent|simultaneous|streams? limit',
                                             str(e), re.I):
                    # The site's own refusal of one more stream (its wording, not
                    # verified here: the test account allowed 4 at once).
                    self.error = (f'{sites.SITE_NAMES[self.site]} refused another stream ({str(e)[:160]}). '
                                  f'Lower "Channels at once" on its Sources card to what your plan allows.')
                logger.warning('[capture] session %s channel id %s failed: %s', self.id, self.channel_id, self.error)
                if is_restricted_error(str(e)):
                    # Deterministic: the license server only lets hardware players show
                    # this channel. Remember it so the capture playlists skip it.
                    try:
                        mark_restricted(self.channel_id, 'license keys restricted to hardware players')
                        logger.info('[capture] channel id %s marked restricted (hardware players only)',
                                    self.channel_id)
                    except Exception:
                        logger.exception('[capture] could not record restricted channel id %s', self.channel_id)
        finally:
            self._teardown()

    def _load_page_check(self) -> None:
        """Fail unless the page the browser is on now may be shown. Blanks the tuner
        first, so nothing of a disallowed page stays up."""
        href = str(_evaluate(self.tuner.cdp_port, 'location.href') or '')
        if href == self._page_checked or href.startswith('about:'):
            return
        why = pageurl.check_page_url(href)
        if why:
            self.tuner.blank()
            raise RuntimeError(f'page not allowed ({why})')
        self._page_checked = href

    def _load_page(self) -> dict:
        """A web-page channel: load it, let it settle, show whatever it is. There is
        no video element to wait for."""
        why = pageurl.check_page_url(self.page_url)
        if why:
            raise RuntimeError(f'page not allowed ({why})')
        if self.page_webgl:
            self.tuner.set_webgl(True)
        self._hold_timezone()
        _navigate(self.tuner.cdp_port, self.page_url)
        self._settle_page()
        self._load_page_check()      # after redirects and scripts
        return {'state': 'playing', 'video_size': f'{self.tuner.width}x{self.tuner.height}'}

    def _hold_timezone(self) -> None:
        """Show the page's clock in the Settings time zone, not the container's (UTC
        unless TZ is set). Chrome drops a DevTools emulation when the connection that
        set it closes, so one connection stays open for the life of the session."""
        if not self.page_tz:
            return
        ready = threading.Event()

        def hold():
            from websockets.sync.client import connect
            try:
                with connect(_cdp_page_ws(self.tuner.cdp_port), max_size=None, open_timeout=10,
                             close_timeout=2) as ws:
                    ws.send(json.dumps({'id': 1, 'method': 'Emulation.setTimezoneOverride',
                                        'params': {'timezoneId': self.page_tz}}))
                    while not self._stop.is_set():
                        try:
                            msg = json.loads(ws.recv(timeout=1))
                        except TimeoutError:
                            continue
                        if msg.get('id') == 1:
                            if 'error' in msg:
                                logger.warning('[capture] session %s: time zone %s refused (%s)', self.id,
                                               self.page_tz, msg['error'].get('message'))
                            ready.set()
            except Exception as e:
                if not self._stop.is_set():
                    logger.warning('[capture] session %s: time zone hold ended (%s)', self.id, e)
            finally:
                ready.set()

        threading.Thread(target=hold, name=f'tz-{self.id}', daemon=True).start()
        ready.wait(10)      # set before the page loads, so its first paint is right

    def _settle_page(self) -> None:
        """Wait for the page to load and settle, then press its buttons."""
        deadline = time.monotonic() + TUNE_TIMEOUT_SECONDS
        while not self._stop.is_set():
            try:
                if _evaluate(self.tuner.cdp_port, 'document.readyState') == 'complete':
                    break
            except Exception:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f'page did not load within {TUNE_TIMEOUT_SECONDS}s')
            time.sleep(0.5)
        self._stop.wait(self.page_wait)
        # Press each button until it goes away. A press can do nothing: RetroCast's
        # page shows its buttons before its scripts answer them (server-rendered),
        # so a press right after load was lost and the countdown stayed up until the
        # health check pressed again 6 s later (2026-12-07). All the buttons are
        # looked for at once, since a page can skip a step (RetroCast joins a
        # broadcast in progress with no countdown, so no Start button): one showing
        # means those before it are past. The first gets PAGE_CLICK_SECONDS to
        # appear; after a press the rest get PAGE_CLICK_NEXT_SECONDS ("Unmute audio"
        # only exists while muted). Use buttons that go away when pressed: a toggle
        # that stays would be pressed PAGE_CLICK_TRIES times.
        port = self.tuner.cdp_port
        pending = list(self.page_clicks)
        presses: dict[str, int] = {}
        deadline = time.monotonic() + PAGE_CLICK_SECONDS
        while pending and not self._stop.is_set():
            self._load_page_check()  # never click on a page we may not show
            found = None
            for i, label in enumerate(pending):
                at = _find_labelled(port, label)
                if at:
                    found = (i, label, at)
                    break
            if found is None:
                pending = [x for x in pending if x not in presses]   # pressed and gone: done
                if not pending:
                    break
                if time.monotonic() >= deadline:
                    logger.info('[capture] session %s: no %s button on the page; going on', self.id,
                                ', '.join(f'"{x}"' for x in pending))
                    break
                self._stop.wait(0.3)
                continue
            i, label, at = found
            past = [x for x in pending[:i] if x not in presses]
            if past:
                logger.info('[capture] session %s: page already past %s', self.id,
                            ', '.join(f'"{x}"' for x in past))
            pending = pending[i:]
            if presses.get(label, 0) >= PAGE_CLICK_TRIES:
                logger.info('[capture] session %s: "%s" still showing after %d presses; going on',
                            self.id, label, PAGE_CLICK_TRIES)
                pending.remove(label)
                continue
            _press_at(port, at)
            presses[label] = presses.get(label, 0) + 1
            logger.info('[capture] session %s pressed "%s"%s', self.id, label,
                        f' (try {presses[label]})' if presses[label] > 1 else '')
            deadline = time.monotonic() + PAGE_CLICK_NEXT_SECONDS
            self._stop.wait(PAGE_CLICK_RECHECK_SECONDS)   # give it time to go away
        if self._stop.is_set():
            raise RuntimeError('stopped')

    def _watch_page(self) -> None:
        """Health of a page session. No video to count: the tab must answer, and stay
        on an allowed address. Reload only when it stops answering."""
        try:
            self._load_page_check()
            self._page_misses = 0
        except RuntimeError:
            raise
        except Exception:
            self._page_misses += 1
        if not self._page_misses:
            # A page can return to its start screen on its own (RetroCast's
            # countdown between broadcasts), or come back muted after a reload:
            # press any of its buttons that is showing again.
            for label in self.page_clicks:
                try:
                    if _click_labelled(self.tuner.cdp_port, label):
                        logger.info('[capture] session %s pressed "%s" again', self.id, label)
                except Exception:
                    break
        if self._page_misses >= 3:
            self._page_misses = 0
            self.reloads += 1
            self._last_reload_at = time.monotonic()
            logger.warning('[capture] session %s channel id %s page stopped answering — reloading '
                           '(reload #%d)', self.id, self.channel_id, self.reloads)
            try:
                _navigate(self.tuner.cdp_port, self.page_url)
                self._page_checked = ''
                if self.page_clicks:
                    self._settle_page()      # a reload shows its start screen again
            except RuntimeError:
                if self._stop.is_set():
                    raise
                logger.warning('[capture] reload did not settle')
            except Exception as e:
                logger.warning('[capture] reload failed: %s', e)

    def _switch_in_page(self) -> dict | None:
        """A site tuner already on the site changes channel without a page load.
        None = could not (nothing loaded, or an old watch link): load the page."""
        if not self.site:
            return None
        video = sites.video_id(self.watch_url)
        try:
            if not video or not _evaluate(self.tuner.cdp_port, sites.switch_js(self.site, video)):
                return None
            # Only this video's picture counts: the last channel's is still up at first.
            return self._wait_playing(SITE_SWITCH_SECONDS, video)
        except Exception as e:
            if self._stop.is_set():
                raise
            logger.info('[capture] session %s: in-page channel change did not work (%s); loading the page',
                        self.id, e)
            return None

    def _wait_playing(self, timeout: float = TUNE_TIMEOUT_SECONDS, video: str = '') -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline and not self._stop.is_set():
            try:
                st = self._page_state()
            except Exception:
                st = None
            if st:
                last = st
                if st.get('state') == 'error':
                    raise RuntimeError(f"page error: {st.get('error') or 'unknown'}")
                if (st.get('state') == 'playing' and (st.get('decoded') or 0) > 0
                        and (not video or st.get('video_id') == video)):
                    return st
            time.sleep(0.5)
        if self._stop.is_set():
            raise RuntimeError('stopped')
        raise RuntimeError(f'video did not start within {timeout}s '
                           f'(last page state: {(last or {}).get("state", "none")})')

    def _page_state(self) -> dict | None:
        if not self.site:
            return _page_state(self.tuner.cdp_port)
        return sites.parse_state(_evaluate(self.tuner.cdp_port,
                                           sites.player_state_js(self.site, self.tuner.height)))

    def _start_ffmpeg(self, enc: dict | None = None) -> None:
        t = self.tuner
        self.encoder = enc = dict(enc or ENCODER)
        pre, video = _video_encoder_args(t, enc)
        short_keys, short_hls = [], []
        if self.short_segments:
            # Segments can only be cut on keyframes: force one a second while short.
            short_keys = ['-force_key_frames', f'expr:lt(n_forced,{self.short_segments + 1})*gte(t,n_forced)']
            short_hls = ['-hls_init_time', '1']
        cmd = [
            'ffmpeg', '-hide_banner', '-loglevel', 'warning', '-nostdin', *pre,
            '-thread_queue_size', '1024', '-f', 'x11grab', '-draw_mouse', '0',
            '-framerate', f'{t.fps * 1000}/1001', '-video_size', f'{t.width}x{t.height}', '-i', f':{t.display}',
            # -isync 0: ffmpeg zeroes each input's timestamps separately, and x11grab
            # takes its first frame while probing, before pulse is even opened. If
            # pulse opens >~100 ms later (busy box mid-tune), the offset sticks and
            # ffmpeg 7's scheduler starves x11grab for the whole session (4-12 fps
            # grabbed, the rest duplicated). Both inputs are wallclock-stamped, so
            # isync lines audio up with video and the offset can't happen.
            '-thread_queue_size', '1024', '-isync', '0', '-f', 'pulse', '-i', f'{t.sink}.monitor',
            '-map', '0:v', '-map', '1:a', *video, *short_keys,
            '-c:a', 'aac', '-b:a', '160k', '-ar', '48000', '-ac', '2',
            '-progress', 'pipe:1', '-stats_period', '2',
            '-f', 'hls', *short_hls, '-hls_time', '2', '-hls_list_size', '8',
            '-hls_flags', 'delete_segments+independent_segments+omit_endlist',
            '-hls_segment_filename', os.path.join(self.dir, 'seg_%06d.ts'),
            os.path.join(self.dir, 'index.m3u8'),
        ]
        self.ffmpeg_started = time.monotonic()
        log = os.path.join(RUN_DIR, f'ffmpeg{t.index}.log')
        self._ff_log_start = os.path.getsize(log) if os.path.exists(log) else 0
        self._ff_samples.clear()
        self._encoder_proven = False
        # enc['env']: Docker on Windows needs Mesa's d3d12 driver selected for ffmpeg.
        self.ffmpeg = _spawn(cmd, uid=t.uid, gid=t.gid, env={**t.env, **(enc.get('env') or {})},
                             nice=NICE_FFMPEG,
                             log_name=f'ffmpeg{t.index}', stdout=subprocess.PIPE,
                             groups=_encoder_groups(enc))
        threading.Thread(target=self._read_progress, args=(self.ffmpeg,), daemon=True).start()

    def _watch(self) -> None:
        """Keep the session healthy until it's stopped or goes idle."""
        last_time, last_progress, last_reload = None, time.monotonic(), 0.0
        last_decoded, last_frame_at = None, time.monotonic()
        while not self._stop.wait(5):
            on_gpu = self.encoder.get('kind') in ('vaapi', 'nvenc')
            if self.ffmpeg and self.ffmpeg.poll() is not None:
                if on_gpu and time.monotonic() - self.ffmpeg_started < 30:
                    # The pool's test encode passed but the real one died at once:
                    # stop using the GPU until the next pool start, keep this session.
                    self._fall_back_to_cpu(f'GPU encoder failed during capture (exit {self.ffmpeg.returncode})')
                    continue
                raise RuntimeError(f'ffmpeg exited (code {self.ffmpeg.returncode}); '
                                   f'see {RUN_DIR}/ffmpeg{self.tuner.index}.log')
            if (on_gpu and not self._encoder_proven
                    and time.monotonic() - self.ffmpeg_started > GPU_STALL_SECONDS):
                if any(x['frame'] > 0 for x in self._ff_samples):
                    self._encoder_proven = True
                else:
                    # Alive but no frame out: a GPU driver hang (radeonsi at 1080p59.94
                    # with a colour description sat at 100% CPU forever, 2026-11-21).
                    self._fall_back_to_cpu(f'GPU encoder produced no video in {GPU_STALL_SECONDS}s')
                    continue
            if not self.tuner.alive():
                raise RuntimeError('tuner browser exited')
            if self.page_url:
                self._watch_page()
                continue
            try:
                st = self._page_state() or {}
            except Exception:
                st = {}
            if self.site and st.get('error') == sites.SIGNED_OUT:
                raise RuntimeError(sites.SIGNED_OUT)      # reloading cannot fix this
            self._note_page(st)
            ct = st.get('current_time')
            now = time.monotonic()
            if ct is not None and ct != last_time:
                last_time, last_progress = ct, now
            # Experimental: the clock can keep running while no new video is decoded
            # (an Amazon channel sat on one silent frame for 41 min, 2026-11-28; not
            # yet known whether its frame count stopped too).
            decoded = st.get('decoded')
            if decoded is None or decoded != last_decoded:
                last_decoded, last_frame_at = decoded, now
            if st.get('state') == 'error':
                problem = 'page error: ' + str(st.get('error'))
            elif now - last_progress > STALL_RELOAD_SECONDS:
                problem = 'video stalled'
            elif now - last_frame_at > STALL_RELOAD_SECONDS:
                problem = 'video frames stopped while the clock kept running'
            else:
                problem = None
            if problem and now - last_reload > 60:
                self.reloads += 1
                last_reload = last_progress = last_frame_at = self._last_reload_at = now
                self._page_samples.clear()
                logger.warning('[capture] session %s channel id %s %s — reloading page (reload #%d)',
                               self.id, self.channel_id, problem, self.reloads)
                logger.warning('[capture] session %s page state before reload: %s', self.id,
                               ' '.join(f'{k}={st.get(k)}' for k in _STALL_STATE_KEYS) if st else 'no answer')
                try:
                    _navigate(self.tuner.cdp_port, self.watch_url)
                except Exception as e:
                    logger.warning('[capture] reload failed: %s', e)

    def _ffmpeg_errors(self, limit: int = 15) -> list[str]:
        """The last lines the current ffmpeg wrote to its log."""
        try:
            with open(os.path.join(RUN_DIR, f'ffmpeg{self.tuner.index}.log'), 'rb') as fp:
                size = fp.seek(0, os.SEEK_END)
                start = max(self._ff_log_start, size - 4096)
                fp.seek(start)
                lines = fp.read().decode('utf-8', 'replace').splitlines()
        except OSError:
            return []
        if start > self._ff_log_start:
            lines = lines[1:]   # the window can open mid-line
        return [l.strip()[:200] for l in lines if l.strip()][-limit:]

    def _fall_back_to_cpu(self, why: str) -> None:
        """Switch every new capture to x264 until the next pool start and restart
        this session's ffmpeg on it, keeping the session (and its tuner) alive."""
        _kill(self.ffmpeg)
        errors = self._ffmpeg_errors()
        _LAST_GPU_FAILURE.update(when=time.strftime('%Y-%m-%d %H:%M:%S'), why=why, lines=errors)
        logger.warning('[capture] %s on session %s — switching to CPU encoding. ffmpeg: %s',
                       why, self.id, ' | '.join(errors[-5:]) or 'no output')
        ENCODER.clear()
        ENCODER.update(kind='x264', reason=f'{why}; see {RUN_DIR}/ffmpeg{self.tuner.index}.log')
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir, exist_ok=True)
        os.chown(self.dir, self.tuner.uid, self.tuner.gid)
        self._start_ffmpeg(dict(ENCODER))

    def stop(self) -> None:
        self._stop.set()

    def _leave_page(self) -> None:
        """Blank the tuner, except a working site page: that is paused and kept, so
        the next channel on the site is quick."""
        if self.site and self.state != 'failed':
            try:
                _evaluate(self.tuner.cdp_port, sites.PAUSE_JS[self.site])
                self.tuner.parked_at = time.monotonic()
                return
            except Exception:
                pass
        self.tuner.blank()

    def _teardown(self) -> None:
        _kill(self.ffmpeg)
        self.ffmpeg = None
        self._leave_page()
        if self.tuner.webgl:
            # Back to the usual Chrome before the tuner is free for anything else.
            try:
                self.tuner.set_webgl(False)
            except Exception as e:
                logger.warning('[capture] tuner %d: could not restart Chrome without WebGL (%s)',
                               self.tuner.index, e)
        if self.state != 'failed':
            self.state = 'ended'
        self.ended_at = time.monotonic()
        shutil.rmtree(self.dir, ignore_errors=True)


# ── pool / daemon state ───────────────────────────────────────────────────────

class CaptureService:
    def __init__(self):
        self.lock = threading.RLock()
        self.pool_lock = threading.Lock()   # one thread stops/starts the pool at a time
        self.tuners: list[Tuner] = []
        self.sessions: dict[str, Session] = {}
        self.pulse: subprocess.Popen | None = None
        self.pool_key: tuple | None = None
        self.pool_error = ''
        self.pool_fails = 0
        self.pool_retry_at = 0.0
        self.busy_action = ''          # 'install' | 'uninstall' | 'update-chrome' | 'reinstall'
        self.uid = self.gid = None
        self.signin: dict | None = None   # the sign-in view, one at a time

    # ---- install actions ----
    def start_action(self, action: str) -> tuple[bool, str]:
        with self.lock:
            if self.busy_action:
                return False, f'{self.busy_action} already running'
            if action == 'intel-newer' and not ENCODER.get('offer_newer'):
                return False, "The newer Intel driver isn't offered on this server."
            if action == 'intel-standard' and not installer.intel_state().get('newer'):
                return False, 'The standard driver is already in use.'
            if action in ('install', 'update-chrome') and not supported_platform():
                return False, 'Google Chrome for Linux is only available on 64-bit Intel, AMD and ARM.'
            self.busy_action = action
        threading.Thread(target=self._run_action, args=(action,), daemon=True).start()
        return True, 'started'

    def _run_action(self, action: str) -> None:
        try:
            if action in ('uninstall', 'update-chrome', 'install', 'intel-newer', 'intel-standard'):
                with self.pool_lock:      # waits out a start already running
                    self.stop_pool()
            if action == 'install':
                installer.install()
            elif action == 'update-chrome':
                installer.install(refresh_chrome=True)
            elif action == 'reinstall':
                installer.reinstall()
            elif action == 'uninstall':
                installer.uninstall()
            elif action == 'intel-newer':
                uid, gid = installer.ensure_capture_user()
                self.uid, self.gid = uid, gid
                self._swap_intel_driver('newer', read_config()['encoder'],
                                        {'kind': 'x264', 'reason': 'GPU encode test failed'})
            elif action == 'intel-standard':
                installer.restore_free_intel(failed=False)
        finally:
            with self.lock:
                self.busy_action = ''
            self.uid = self.gid = None

    # ---- pool ----
    def _desired_pool(self) -> tuple | None:
        if read_status().get('state') != 'installed':
            return None
        cfg = read_config()
        if not cfg['enabled']:
            return None
        return (cfg['max_tuners'], cfg['quality'], cfg['encoder'])

    def reconcile(self) -> None:
        # The loop and POST /reconcile both call this. Starting the pool takes a while,
        # so a second caller leaves it to the first; the loop comes round again.
        if not self.pool_lock.acquire(blocking=False):
            return
        try:
            self._reconcile()
        finally:
            self.pool_lock.release()

    def _reconcile(self) -> None:
        if self.busy_action:
            return
        status = read_status()
        if status.get('state') == 'installed' and not installer.packages_present():
            self.start_action('reinstall')
            return
        desired = self._desired_pool()
        with self.lock:
            if desired == self.pool_key and all(t.alive() or t.swapping or t.state in ('starting', 'error', 'asleep')
                                                for t in self.tuners):
                if not (desired and self.pool_error and time.monotonic() >= self.pool_retry_at):
                    self._restart_dead_tuners()
                    self._apply_warmth()
                    self._reclone()
                    return
                # The last start failed: try again.
                logger.info('[capture] retrying after: %s', self.pool_error)
            elif desired != self.pool_key:
                self.pool_fails = 0
            if self.sessions and desired is not None and self.pool_key is not None:
                # Settings changed while someone is watching: apply when the pool is idle.
                if any(s.state in ('tuning', 'live') for s in self.sessions.values()):
                    return
        self.stop_pool()
        if desired is not None:
            self.start_pool(desired)

    def _restart_dead_tuners(self) -> None:
        now = time.monotonic()
        for t in self.tuners:
            if t.state == 'error' and now - getattr(t, 'failed_at', 0) > TUNER_RETRY_SECONDS:
                logger.info('[capture] retrying tuner %d after error: %s', t.index, t.error)
                t.state = 'starting'
                threading.Thread(target=self._start_tuner, args=(t,), daemon=True).start()
                continue
            if t.state in ('idle', 'busy') and not t.alive() and not t.swapping:
                logger.warning('[capture] tuner %d died — restarting', t.index)
                if t.session:
                    t.session.stop()
                t.stop()
                threading.Thread(target=self._start_tuner, args=(t,), daemon=True).start()

    def _reclone(self) -> None:
        """Idle tuners without a current copy of the site sign-in (just signed in on
        another tuner, a copy gone stale, or one older than CLONE_REFRESH_SECONDS)
        restart: the copy is made while Chrome is stopped. Called under self.lock."""
        now = time.monotonic()
        for site in SITE_SOURCES:
            m = sites.master(site)
            signed = sites.signed_in_tuners(site)
            if m is None or m not in signed:
                continue
            for t in self.tuners:
                if (t.index == m or t.state != 'idle' or t.session is not None or t.parked_at
                        or t.retired.is_set() or now - t.clone_tried_at < CLONE_RETRY_SECONDS):
                    continue
                missing = t.index not in signed
                old = t.clone_of is not None and now - t.cloned_at > CLONE_REFRESH_SECONDS
                if not (missing or old):
                    continue
                logger.info('[capture] tuner %d: restarting to copy the %s sign-in from tuner %d',
                            t.index, sites.SITE_NAMES[site], m)
                t.state = 'starting'
                threading.Thread(target=self._restart_tuner, args=(t,), daemon=True).start()

    def _restart_tuner(self, t: Tuner) -> None:
        _kill(t.chrome)
        _kill(t.xvfb)
        t.chrome = t.xvfb = None
        self._start_tuner(t)

    def _apply_warmth(self) -> None:
        """keep_warm off: close tuners idle for COLD_IDLE_SECONDS. On: start any that
        cold mode closed (the setting was switched back)."""
        keep_warm = read_config().get('keep_warm', True)
        now = time.monotonic()
        for t in self.tuners:
            if keep_warm and t.state == 'asleep':
                logger.info('[capture] keeping tuners warm again: starting tuner %d', t.index)
                t.state = 'starting'
                threading.Thread(target=self._start_tuner, args=(t,), daemon=True).start()
            elif (not keep_warm and t.state == 'idle' and t.session is None
                  and now - t.idle_since > COLD_IDLE_SECONDS):
                logger.info('[capture] tuner %d idle %d min — closing Chrome until the next tune',
                            t.index, int((now - t.idle_since) // 60))
                t.sleep()

    def _start_tuner(self, t: Tuner) -> None:
        try:
            t.start()
        except Exception as e:
            if t.retired.is_set():
                t.stop()
                return
            t.state, t.error = 'error', str(e)[:300]
            t.in_pool_start = False   # so a later successful retry is logged
            logger.error('[capture] tuner %d failed to start: %s', t.index, e)
            t.stop()
            t.state = 'error'
            t.failed_at = time.monotonic()

    def start_pool(self, key: tuple) -> None:
        tuners, quality, encoder_setting = key
        try:
            self.uid, self.gid = installer.ensure_capture_user()
            os.makedirs(RUN_DIR, exist_ok=True)
            os.chown(RUN_DIR, self.uid, self.gid)
            os.chmod(RUN_DIR, 0o700)
            os.makedirs('/tmp/.X11-unix', exist_ok=True)
            os.chmod('/tmp/.X11-unix', 0o1777)
            os.makedirs(SESSION_ROOT, exist_ok=True)
            self._start_pulse(tuners)
            if installer.intel_state().get('restore'):
                installer.restore_free_intel()
            self._reinstall_newer_intel(encoder_setting)
            enc = detect_encoder(self.uid, self.gid, encoder_setting)
            if _wants_intel_nonfree(self.uid, self.gid, encoder_setting, enc):
                enc = self._try_intel_nonfree(encoder_setting, enc)
            elif _offers_newer_intel(self.uid, self.gid, encoder_setting, enc):
                enc = {**enc, 'offer_newer': True}
            ENCODER.clear()
            ENCODER.update(enc)
        except Exception as e:
            what = 'could not start audio' if 'pulseaudio' in str(e) else 'could not start'
            self.pool_error = f'{what}: {e}'
            self.pool_fails += 1
            delay = min(POOL_RETRY_SECONDS * 2 ** (self.pool_fails - 1), 600)
            self.pool_retry_at = time.monotonic() + delay
            logger.error('[capture] %s (trying again in %d s)', self.pool_error, delay)
            self.pool_key = key
            return
        keep_warm = read_config().get('keep_warm', True)
        with self.lock:
            self.pool_error = ''
            self.pool_fails = 0
            self.tuners = [Tuner(i, quality, self.uid, self.gid) for i in range(tuners)]
            self.pool_key = key
        if not keep_warm:
            # Cold: nothing runs until the first tune.
            for t in self.tuners:
                t.state = 'asleep'
            logger.info('[capture] %d tuner(s) at %s, started on demand (keep warm is off)', tuners, quality)
            return
        pool = list(self.tuners)
        threads = []
        for t in pool:
            t.in_pool_start = True
            threads.append(threading.Thread(target=self._start_tuner, args=(t,), daemon=True))
            threads[-1].start()
        logger.info('[capture] starting %d tuner(s) at %s', tuners, quality)
        threading.Thread(target=self._log_pool_ready, args=(pool, threads, quality), daemon=True).start()

    def _log_pool_ready(self, pool: list, threads: list, quality: str) -> None:
        started = time.monotonic()
        for thread in threads:
            thread.join()
        if any(t.retired.is_set() for t in pool):
            return   # replaced while starting; the new pool reports itself
        ready = sum(t.state in ('idle', 'busy') for t in pool)
        logger.info('[capture] %d/%d tuner(s) ready at %s after %.0fs',
                    ready, len(pool), quality, time.monotonic() - started)

    def _reinstall_newer_intel(self, setting: str) -> None:
        """The user chose the newer driver but it is gone: a container update, with
        the install from Debian testing failing then. Try again; the choice is kept
        either way."""
        if (setting == 'cpu' or not installer.intel_state().get('newer')
                or installer.newer_intel_installed() or not installer.newer_intel_available()
                or not render_node() or wsl_gpu() or not installer.gpu_drivers_present()):
            return
        with self.lock:
            if self.busy_action:
                return
            self.busy_action = 'gpu-driver-newer'
        try:
            logger.info('[capture] installing the newer Intel driver again')
            installer.switch_to_newer_intel()
        except Exception as e:
            logger.warning('[capture] could not install the newer Intel driver yet: %s', e)
        finally:
            with self.lock:
                self.busy_action = ''

    def _try_intel_nonfree(self, setting: str, enc: dict) -> dict:
        """The automatic fallback at pool start. Holds busy_action so no
        install/uninstall runs apt meanwhile."""
        with self.lock:
            if self.busy_action:
                return enc
            self.busy_action = 'gpu-driver'
        try:
            return self._swap_intel_driver('nonfree', setting, enc)
        finally:
            with self.lock:
                self.busy_action = ''

    def _swap_intel_driver(self, variant: str, setting: str, enc: dict) -> dict:
        """Install the other Intel driver ('nonfree' or 'newer') and test again; keep
        it only if the GPU then encodes. The caller holds busy_action."""
        try:
            what = "a newer Intel driver" if variant == 'newer' else "Intel's non-free driver"
            logger.info("[capture] the Intel GPU test failed; trying %s", what)
            ENCODER.clear()
            ENCODER.update(kind='x264', reason=f'trying {what}')
            tested = False
            try:
                installer.record_intel_attempt(variant, 'started')
                installer.begin_intel_nonfree()
                if variant == 'newer':
                    installer.switch_to_newer_intel()
                else:
                    installer.switch_intel_drivers(True)
                new = detect_encoder(self.uid, self.gid, setting)
                tested = True
                if new.get('kind') == 'vaapi':
                    installer.keep_intel_driver(variant)
                    installer.record_intel_attempt(variant, 'works', new.get('driver') or '')
                    logger.info('[capture] %s works (%s); keeping it', what, new.get('driver'))
                    return {**new, variant: True}
                logger.warning("[capture] %s didn't encode either; restoring the standard one", what)
                installer.record_intel_attempt(variant, 'did not encode', new.get('reason') or '')
            except Exception as e:
                # Usually no network: not remembered as failed, so a later start tries again.
                logger.warning('[capture] could not set up %s: %s', what, e)
                installer.record_intel_attempt(variant, 'could not be tested' if tested else 'could not be installed',
                                               str(e))
            installer.restore_free_intel(failed=tested)
            return enc
        except Exception as e:
            logger.warning("[capture] Intel driver fallback failed: %s", e)
            return enc

    def _start_pulse(self, tuners: int) -> None:
        _kill(self.pulse)
        # No pool is running here, so any of these outlived a crashed service.
        leftover = _leftover_av_pids(self.uid)
        if leftover:
            logger.warning('[capture] stopping %d leftover audio/encoder process(es) from an earlier run',
                           len(leftover))
            _kill_found(lambda: _leftover_av_pids(self.uid))
        try:
            os.unlink(PULSE_SOCKET)
        except OSError:
            pass
        cmd = ['pulseaudio', '--daemonize=no', '--exit-idle-time=-1', '--disallow-exit=yes',
               '--use-pid-file=no', '--system=no', '-n', '--log-target=stderr',
               '-L', f'module-native-protocol-unix socket={PULSE_SOCKET} auth-anonymous=1']
        for i in range(tuners):
            cmd += ['-L', f'module-null-sink sink_name=fct{i} rate=48000 channels=2']
        try:
            os.unlink(os.path.join(RUN_DIR, 'pulse.log'))    # only this attempt's output
        except OSError:
            pass
        self.pulse = _spawn(cmd, uid=self.uid, gid=self.gid, env=_base_env(HOME_DIR), log_name='pulse')
        for _ in range(PULSE_START_SECONDS * 10):
            if os.path.exists(PULSE_SOCKET):
                return
            if self.pulse.poll() is not None:
                break
            time.sleep(0.1)
        code = self.pulse.poll()
        how = f'exited with code {code}' if code is not None else f'not ready after {PULSE_START_SECONDS} s'
        tail = _pulse_log(6)
        for line in tail:
            logger.error('[capture] pulseaudio: %s', line)
        raise RuntimeError(f'pulseaudio did not start ({how})' + (f': {tail[-1]}' if tail else ', with no output'))

    def stop_pool(self) -> None:
        with self.lock:
            sessions = list(self.sessions.values())
            tuners = list(self.tuners)
        for s in sessions:
            s.stop()
        for t in tuners:
            t.retire()
        _kill(self.pulse)
        with self.lock:
            self.pulse = None
            self.tuners = []
            self.sessions = {}
            self.pool_key = None

    # ---- sessions ----
    def open_session(self, channel_id: int, site: str = '', key: str = '',
                     page_url: str = '', page_wait: int = 0,
                     page_clicks: list | None = None, page_tz: str = '',
                     page_webgl: bool = False) -> tuple[int, dict]:
        """Start or keep alive this channel's session. With every tuner busy, a
        session nobody has polled for PREEMPT_IDLE_SECONDS gives up its tuner:
        that's a client that changed channel or stopped, and making the next tune
        wait out the full idle timeout would make channel surfing on one tuner
        impossible."""
        code, body, victim = self._open_session_once(channel_id, site, key, page_url=page_url, page_wait=page_wait,
                                                     page_clicks=page_clicks, page_tz=page_tz,
                                                     page_webgl=page_webgl)
        if victim is None:
            return code, body
        logger.info('[capture] channel id %s takes tuner %d from abandoned session %s (channel id %s, idle %ds)',
                    channel_id, victim.tuner.index, victim.id, victim.channel_id,
                    int(time.monotonic() - victim.last_touch))
        victim.stop()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and victim.tuner.state != 'idle':
            time.sleep(0.2)
        code, body, _ = self._open_session_once(channel_id, site, key, allow_preempt=False,
                                                page_url=page_url, page_wait=page_wait,
                                                page_clicks=page_clicks, page_tz=page_tz,
                                                page_webgl=page_webgl)
        return code, body

    def _eligible(self, site: str) -> list:
        """Tuners that can play this. A site channel needs one signed in to it;
        everything else takes signed-in tuners last, leaving them free."""
        if site:
            signed_in = sites.signed_in_tuners(site)
            return [t for t in self.tuners if t.index in signed_in]
        reserved = set().union(*(sites.signed_in_tuners(x) for x in SITE_SOURCES))
        return sorted(self.tuners, key=lambda t: t.index in reserved)

    def _open_session_once(self, channel_id: int, site: str = '', key: str = '',
                           allow_preempt: bool = True, page_url: str = '', page_wait: int = 0,
                           page_clicks: list | None = None, page_tz: str = '',
                           page_webgl: bool = False):
        with self.lock:
            for s in self.sessions.values():
                if s.channel_id == channel_id and s.state in ('tuning', 'live'):
                    s.touch()
                    return 200, s.describe(), None
            # A failed tune stays visible briefly so the caller polling it sees why.
            for s in self.sessions.values():
                if s.channel_id == channel_id and s.state == 'failed' and s.ended_at \
                        and time.monotonic() - s.ended_at < 5:
                    return 200, s.describe(), None
            if not self.tuners:
                why = self.pool_error or ('add-on is not installed or not enabled'
                                          if self._desired_pool() is None else 'tuners are starting')
                return 503, {'error': f'capture unavailable: {why}'}, None
            eligible = self._eligible(site)
            if not eligible:
                return 503, {'error': f'not signed in to {sites.SITE_NAMES[site]}: sign in on its card on '
                                      'the Sources page'}, None
            now = time.monotonic()
            same_site = [x for x in self.sessions.values() if site and x.site == site
                         and x.state in ('tuning', 'live')]
            if site and len(same_site) >= site_stream_limit(site):
                abandoned = [x for x in same_site if now - x.last_touch > PREEMPT_IDLE_SECONDS]
                if allow_preempt and abandoned:
                    return 0, {}, max(abandoned, key=lambda x: now - x.last_touch)
                n = len(same_site)
                return 503, {'error': (f'{sites.SITE_NAMES[site]} is already playing on another stream' if n == 1
                                       else f'{sites.SITE_NAMES[site]} is already playing {n} channels, '
                                            'the most set on its Sources card'),
                             'retry_after': 10, 'reason': 'busy'}, None
            idle = next((t for t in eligible if t.state == 'idle'), None)
            if idle is None:
                asleep = next((t for t in eligible if t.state == 'asleep'), None)
                if asleep is not None and not any(t.state == 'starting' for t in eligible):
                    logger.info('[capture] waking tuner %d for channel id %s', asleep.index, channel_id)
                    asleep.state = 'starting'
                    threading.Thread(target=self._start_tuner, args=(asleep,), daemon=True).start()
                if any(t.state == 'starting' for t in eligible):
                    return 503, {'error': 'capture tuners are still starting', 'retry_after': 5, 'reason': 'starting'}, None
                if all(t.state == 'error' for t in eligible):
                    return 503, {'error': 'capture tuner failed to start: ' + eligible[0].error}, None
                abandoned = [x for x in self.sessions.values()
                             if x.state in ('tuning', 'live') and now - x.last_touch > PREEMPT_IDLE_SECONDS
                             and x.tuner in eligible]
                if allow_preempt and abandoned:
                    return 0, {}, max(abandoned, key=lambda x: now - x.last_touch)
                if site:
                    # Only tuners signed in to the site count: "all 4 busy" misleads
                    # when 3 of them are idle but signed out.
                    why = (f'the only tuner signed in to {sites.SITE_NAMES[site]} is busy' if len(eligible) == 1
                           else f'all {len(eligible)} tuners signed in to {sites.SITE_NAMES[site]} are busy')
                else:
                    why = f'all {len(self.tuners)} capture tuner(s) are busy'
                return 503, {'error': why, 'retry_after': 10, 'reason': 'busy'}, None
            s = Session(channel_id, idle, site, key, page_url, page_wait, page_clicks, page_tz, page_webgl)
            idle.state, idle.session = 'busy', s
            self.sessions[s.id] = s
        threading.Thread(target=self._run_session, args=(s,), daemon=True).start()
        return 200, s.describe(), None

    def _run_session(self, s: Session) -> None:
        try:
            s.run()
        finally:
            with self.lock:
                if s.tuner.session is s:
                    s.tuner.session = None
                    if s.tuner.state == 'busy':
                        s.tuner.state = 'idle'
                        s.tuner.idle_since = time.monotonic()

    def release_channel(self, channel_id: int) -> int:
        """A browser preview of this channel closed. Its session counts as abandoned
        at once (the next tune may take the tuner without waiting out
        PREEMPT_IDLE_SECONDS), and reap() stops it unless some other viewer polls it
        within RELEASE_GRACE_SECONDS. Not a hard stop: Channels DVR may be watching
        the same session."""
        backdated = time.monotonic() - PREEMPT_IDLE_SECONDS - 1
        n = 0
        with self.lock:
            for s in self.sessions.values():
                if s.channel_id == channel_id and s.state in ('tuning', 'live'):
                    s.released = True
                    s.last_touch = min(s.last_touch, backdated)
                    n += 1
        if n:
            logger.info('[capture] channel id %s released by its viewer', channel_id)
        return n

    def stop_session(self, session_id: str) -> bool:
        with self.lock:
            s = self.sessions.get(session_id)
        if not s or s.state not in ('tuning', 'live'):
            return False
        logger.info('[capture] session %s channel id %s stopped from the Bridge page', s.id, s.channel_id)
        s.stop()
        return True

    # ---- sites: sign-in view and guide ----
    def _claim_tuner(self, candidates: list, state: str, wait: float = 60):
        """Take an idle tuner (waking a sleeping one) out of the pool, or None."""
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            with self.lock:
                for t in candidates:
                    if t.state == 'idle' and not t.retired.is_set():
                        t.state = state
                        return t
                if not any(t.state in ('starting', 'asleep') for t in candidates):
                    return None
                if not any(t.state == 'starting' for t in candidates):
                    t = next(x for x in candidates if x.state == 'asleep')
                    t.state = 'starting'
                    threading.Thread(target=self._start_tuner, args=(t,), daemon=True).start()
            time.sleep(1)
        return None

    def _release_tuner(self, t, state: str) -> None:
        if not t.retired.is_set():
            t.blank()
        with self.lock:
            if t.state == state:
                t.state, t.idle_since = 'idle', time.monotonic()

    def signin_start(self, site: str) -> tuple[int, dict]:
        with self.lock:
            if self.signin and self.signin['state'] == 'open':
                self.signin['seen'] = time.monotonic()
                return 200, self.signin_status(site)
            signed_in = sites.signed_in_tuners(site)
            # A tuner not signed in yet, so signing in again adds one.
            candidates = sorted(self.tuners, key=lambda t: t.index in signed_in)
        if not candidates:
            return 503, {'error': 'Install and turn on Built-in Capture on the Bridge page first.'}
        t = self._claim_tuner(candidates, 'signin')
        if t is None:
            return 503, {'error': 'No capture tuner is free. Stop what is playing and try again.'}
        try:
            _navigate(t.cdp_port, sites.HOME_URLS[site])
        except Exception as e:
            self._release_tuner(t, 'signin')
            return 502, {'error': f'Could not open the sign-in page: {e}'}
        view = {'site': site, 'tuner': t, 'state': 'open', 'error': '', 'stop': threading.Event(),
                'started': time.monotonic(), 'seen': time.monotonic()}
        with self.lock:
            self.signin = view
        threading.Thread(target=self._signin_watch, args=(view,), daemon=True).start()
        logger.info('[capture] %s sign-in opened on tuner %d', sites.SITE_NAMES[site], t.index)
        return 200, self.signin_status(site)

    def _signin_watch(self, view: dict) -> None:
        site, t = view['site'], view['tuner']
        name = sites.SITE_NAMES[site]
        try:
            while not view['stop'].wait(3):
                if t.retired.is_set() or not t.alive():
                    view['error'] = 'The capture browser stopped.'
                    return
                if time.monotonic() - view['started'] > SIGNIN_TIMEOUT_SECONDS:
                    view['error'] = 'Sign-in timed out. Start it again.'
                    return
                if time.monotonic() - view['seen'] > 60:
                    return      # the page showing the view was closed
                try:
                    done = _evaluate(t.cdp_port, sites.SIGNED_IN_JS[site])
                except Exception:
                    continue    # mid-navigation
                if done:
                    sites.set_master(site, t.index)     # the other tuners get copies of it
                    view['state'] = 'signed_in'
                    logger.info('[capture] signed in to %s on tuner %d', name, t.index)
                    try:        # learn the watch links while we are on the site
                        _navigate(t.cdp_port, sites.GUIDE_URLS[site])
                        _fetch_guide(site, t.cdp_port)
                    except Exception as e:
                        logger.warning('[capture] %s guide after sign-in failed: %s', name, e)
                    return
        finally:
            if view['state'] == 'open':
                view['state'] = 'closed'
            self._release_tuner(t, 'signin')

    def signin_status(self, site: str) -> dict:
        view = self.signin if self.signin and self.signin['site'] == site else None
        return {'view': view['state'] if view else '', 'error': view['error'] if view else '',
                'signed_in': len(sites.signed_in_tuners(site) & {t.index for t in self.tuners}),
                'tuners': len(self.tuners), 'limit': site_stream_limit(site),
                'default_limit': SITE_STREAM_LIMITS.get(site, 1)}

    def _open_view(self, site: str) -> dict | None:
        view = self.signin
        if view and view['site'] == site and view['state'] == 'open':
            view['seen'] = time.monotonic()
            return view
        return None

    def signin_shot(self, site: str) -> bytes | None:
        view = self._open_view(site)
        if not view:
            return None
        res = _cdp_call(view['tuner'].cdp_port, 'Page.captureScreenshot', {'format': 'jpeg', 'quality': 70})
        return base64.b64decode(res.get('data') or '')

    def signin_input(self, site: str, event: dict) -> bool:
        """One click, scroll, key or paste from the sign-in view. Never logged:
        this is where passwords pass through."""
        view = self._open_view(site)
        if not view:
            return False
        port = view['tuner'].cdp_port
        kind = event.get('t')
        if kind in ('click', 'wheel'):
            at = {'x': float(event['x']), 'y': float(event['y'])}
            if kind == 'wheel':
                _cdp_call(port, 'Input.dispatchMouseEvent',
                          {'type': 'mouseWheel', **at, 'deltaX': 0, 'deltaY': float(event['dy'])})
            else:
                _cdp_call(port, 'Input.dispatchMouseEvent', {'type': 'mouseMoved', **at})
                for step in ('mousePressed', 'mouseReleased'):
                    _cdp_call(port, 'Input.dispatchMouseEvent',
                              {'type': step, **at, 'button': 'left', 'clickCount': 1})
        elif kind == 'paste':
            _cdp_call(port, 'Input.insertText', {'text': str(event['text'])[:500]})
        elif kind == 'key':
            name, mod = str(event['key'])[:20], int(event['mod'])
            key = {'key': name, 'code': str(event['code'])[:30], 'modifiers': mod,
                   'windowsVirtualKeyCode': int(event['vk'])}
            text = '\r' if name == 'Enter' else (name if len(name) == 1 and not mod & 6 else '')
            down = {**key, 'type': 'keyDown', 'text': text} if text else {**key, 'type': 'rawKeyDown'}
            if mod & 6 and name.lower() == 'a':
                down['commands'] = ['selectAll']
            _cdp_call(port, 'Input.dispatchKeyEvent', down)
            _cdp_call(port, 'Input.dispatchKeyEvent', {**key, 'type': 'keyUp'})
        else:
            return False
        return True

    def signin_stop(self, site: str) -> None:
        view = self._open_view(site)
        if view:
            view['stop'].set()

    def signout(self, site: str) -> tuple[int, dict]:
        self.signin_stop(site)
        signed_in = sites.signed_in_tuners(site)
        for s in list(self.sessions.values()):
            if s.site == site:
                s.stop()
        for t in [x for x in self.tuners if x.index in signed_in]:
            claimed = self._claim_tuner([t], 'guide')
            if claimed is None:
                return 503, {'error': 'The signed-in tuner is busy. Try again in a moment.'}
            try:
                _cdp_call(claimed.cdp_port, 'Network.clearBrowserCookies')
            finally:
                self._release_tuner(claimed, 'guide')
            sites.set_signed_in(site, t.index, False)
        sites.sign_out_all(site)
        logger.info('[capture] signed out of %s', sites.SITE_NAMES[site])
        return 200, {'ok': True}

    def site_guide(self, site: str) -> tuple[int, dict]:
        signed_in = sites.signed_in_tuners(site)
        with self.lock:
            candidates = [t for t in self.tuners if t.index in signed_in]
            watching = next((s.tuner for s in self.sessions.values()
                             if s.site == site and s.state == 'live'), None)
        if not candidates:
            starting = self._desired_pool() is not None and not self.tuners
            return 503, {'error': 'capture tuners are starting' if starting else 'not signed in'}
        claimed = None
        if watching is None:      # a tuner already playing the site is on it, use that
            claimed = self._claim_tuner(candidates, 'guide')
            if claimed is None:
                return 503, {'error': 'the signed-in tuner is busy'}
        tuner = watching or claimed
        try:
            if claimed:
                _navigate(tuner.cdp_port, sites.GUIDE_URLS[site])
                time.sleep(2)
            return 200, {'stations': _fetch_guide(site, tuner.cdp_port)}
        except Exception as e:
            if sites.SIGNED_OUT in str(e):
                _note_signed_out(site, tuner)
                return 503, {'error': 'not signed in'}
            return 502, {'error': str(e)[:300]}
        finally:
            if claimed:
                self._release_tuner(claimed, 'guide')

    def reap(self) -> None:
        now = time.monotonic()
        with self.lock:
            for t in self.tuners:
                if t.state == 'idle' and t.parked_at and now - t.parked_at > SITE_PARK_SECONDS:
                    t.parked_at = 0.0
                    t.blank()
            for sid, s in list(self.sessions.items()):
                if s.state in ('tuning', 'live') and now - s.last_touch > SESSION_IDLE_SECONDS:
                    logger.info('[capture] session %s channel id %s idle %ds — stopping',
                                s.id, s.channel_id, int(now - s.last_touch))
                    s.stop()
                elif s.state in ('tuning', 'live') and s.released \
                        and now - s.last_touch > PREEMPT_IDLE_SECONDS + RELEASE_GRACE_SECONDS:
                    logger.info('[capture] session %s channel id %s released and not polled since — stopping',
                                s.id, s.channel_id)
                    s.stop()
                elif s.state in ('ended', 'failed') and s.ended_at and now - s.ended_at > FAILED_SESSION_TTL:
                    del self.sessions[sid]

    def health(self) -> dict:
        status = read_status()
        intel = installer.intel_state()
        last = installer.intel_last_attempt()
        from ..config import VERSION
        newer_error = (last.get('detail') or last.get('result') if
                       last.get('variant') == 'newer' and last.get('version') == VERSION
                       and last.get('result') in ('could not be installed', 'could not be tested') else '')
        # Slow parts first: tunes and channel changes wait on the lock, and the
        # memory measurement is a subprocess allowed up to 10 s.
        platform_supported, config, gpus = supported_platform(), read_config(), len(gpu_choices())
        memory = capture_memory(self.uid, self.gid) if self.tuners else None
        with self.lock:
            return {
                'platform_supported': platform_supported,
                'install': status,
                'action': self.busy_action,
                'intel_newer': {'chosen': bool(intel.get('newer')),
                                'failed': intel.get('failed_on') == VERSION,
                                'error': newer_error},
                'config': config,
                'pool_error': self.pool_error,
                'encoder': {k: v for k, v in ENCODER.items() if k not in ('gid', 'gids', 'groups', 'env')},
                'gpus': gpus,
                'tuners': [t.describe() for t in self.tuners],
                'sessions': [s.describe() for s in self.sessions.values()],
                'incompatible_sources': sorted(INCOMPATIBLE_SOURCES),
                'memory': memory,
            }


# Real memory (PSS: shared pages split between processes; RSS would count Chrome's
# shared memory once per process, ~2x too high). Only the processes' own user may
# read their smaps here (Docker drops CAP_SYS_PTRACE), so it runs as fccapture.
_MEM_READER = r'''
import os
tot = n = 0
uid = os.getuid()
for pid in os.listdir('/proc'):
    if not pid.isdigit():
        continue
    try:
        if os.stat('/proc/' + pid).st_uid != uid:
            continue
        with open('/proc/%s/smaps_rollup' % pid) as fp:
            for line in fp:
                if line.startswith('Pss:'):
                    tot += int(line.split()[1]) * 1024
                    n += 1
                    break
    except OSError:
        pass
print(tot, n)
'''
_mem_cache = {'at': 0.0, 'value': None}


def capture_memory(uid: int | None, gid: int | None) -> dict | None:
    """{'bytes', 'processes'} for everything running as the capture user, cached 30 s."""
    if uid is None:
        return None
    now = time.monotonic()
    if now - _mem_cache['at'] < 30:
        return _mem_cache['value']
    value = None
    try:
        out = subprocess.run([sys.executable, '-I', '-c', _MEM_READER], user=uid, group=gid,
                             capture_output=True, text=True, timeout=10).stdout.split()
        value = {'bytes': int(out[0]), 'processes': int(out[1])}
    except Exception as e:
        logger.debug('[capture] memory read failed: %s', e)
    _mem_cache.update(at=now, value=value)
    return value


SERVICE = CaptureService()


class Handler(BaseHTTPRequestHandler):
    server_version = 'fc-capture/1'

    def log_message(self, fmt, *args):  # quiet: FastChannels logs the user-facing side
        pass

    def _json(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        try:
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass    # the caller gave up waiting; nothing to tell it

    def _body(self) -> dict:
        try:
            n = int(self.headers.get('Content-Length') or 0)
            return json.loads(self.rfile.read(n) or b'{}') if n else {}
        except (ValueError, OSError):
            return {}

    def do_GET(self):
        if self.path == '/health':
            return self._json(200, SERVICE.health())
        site, action = self._site()
        if site and action == 'signin':
            return self._json(200, SERVICE.signin_status(site))
        if site and action == 'signin/shot':
            try:
                shot = SERVICE.signin_shot(site)
            except Exception:
                shot = None
            if not shot:
                return self._json(404, {'error': 'no sign-in view'})
            try:
                self.send_response(200)
                self.send_header('Content-Type', 'image/jpeg')
                self.send_header('Content-Length', str(len(shot)))
                self.end_headers()
                self.wfile.write(shot)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return None
        return self._json(404, {'error': 'not found'})

    def _site(self) -> tuple[str, str]:
        """('youtubetv', 'signin/shot') for /sites/youtubetv/signin/shot, else ('', '')."""
        parts = self.path.split('/', 3)
        if len(parts) == 4 and parts[1] == 'sites' and parts[2] in SITE_SOURCES:
            return parts[2], parts[3]
        return '', ''

    def do_POST(self):
        if self.path == '/sessions':
            data = self._body()
            try:
                channel_id = int(data.get('channel_id'))
            except (TypeError, ValueError):
                return self._json(400, {'error': 'channel_id required'})
            site = data.get('site') or ''
            if site and (site not in SITE_SOURCES or not data.get('key')):
                return self._json(400, {'error': 'unknown site or channel'})
            page_url = str(data.get('page_url') or '')
            if page_url:
                urls = data.get('self_urls')
                pageurl.note_self_urls(urls if isinstance(urls, list) else [])
                why = 'a page channel is not a site channel' if site else pageurl.check_page_url(page_url)
                if why:
                    return self._json(400, {'error': f'page not allowed ({why})'})
            code, body = SERVICE.open_session(channel_id, site, str(data.get('key') or ''),
                                              page_url, pageurl.clean_wait(data.get('wait')),
                                              pageurl.clean_clicks(data.get('clicks')),
                                              pageurl.clean_timezone(data.get('tz')),
                                              bool(data.get('webgl')) and bool(page_url))
            return self._json(code, body)
        if self.path == '/sessions/release':
            try:
                channel_id = int(self._body().get('channel_id'))
            except (TypeError, ValueError):
                return self._json(400, {'error': 'channel_id required'})
            return self._json(200, {'released': SERVICE.release_channel(channel_id)})
        site, action = self._site()
        if site:
            if action == 'signin':
                return self._json(*SERVICE.signin_start(site))
            if action == 'signin/input':
                try:
                    ok = SERVICE.signin_input(site, self._body())
                except Exception:
                    ok = False      # nothing to log: the event may hold a password
                return self._json(200 if ok else 409, {'ok': ok})
            if action == 'signin/stop':
                SERVICE.signin_stop(site)
                return self._json(200, {'ok': True})
            if action == 'signout':
                return self._json(*SERVICE.signout(site))
            if action == 'guide':
                return self._json(*SERVICE.site_guide(site))
        if self.path.startswith('/sessions/') and self.path.endswith('/stop'):
            sid = self.path[len('/sessions/'):-len('/stop')]
            ok = SERVICE.stop_session(sid)
            return self._json(200 if ok else 404, {'ok': ok})
        if self.path in ('/install', '/uninstall', '/update-chrome', '/intel-newer', '/intel-standard'):
            ok, msg = SERVICE.start_action(self.path.strip('/'))
            return self._json(202 if ok else 409, {'ok': ok, 'message': msg})
        if self.path == '/gpu-diagnose':
            uid, gid = SERVICE.uid, SERVICE.gid
            if uid is None:
                try:
                    uid, gid = installer.ensure_capture_user()
                except Exception as e:
                    return self._json(409, {'error': f'Built-in Capture isn\'t installed yet ({e})'})
            return self._json(200, diagnose_gpu(uid, gid))
        if self.path == '/reconcile':
            threading.Thread(target=SERVICE.reconcile, daemon=True).start()
            return self._json(202, {'ok': True})
        return self._json(404, {'error': 'not found'})


def _loop() -> None:
    while True:
        try:
            SERVICE.reconcile()
            SERVICE.reap()
        except Exception:
            logger.exception('[capture] reconcile loop error')
        time.sleep(5)


def main() -> None:
    # Same handlers/format as gunicorn and the RQ workers: local-time timestamps,
    # and the shared log file, so capture lines show on the Logs page.
    from ..logfile import setup as _setup_logfile
    _setup_logfile()
    shutil.rmtree(SESSION_ROOT, ignore_errors=True)
    threading.Thread(target=_loop, daemon=True).start()
    server = ThreadingHTTPServer((DAEMON_HOST, DAEMON_PORT), Handler)
    server.daemon_threads = True

    def _shutdown(*_):
        SERVICE.stop_pool()
        os._exit(0)
    signal.signal(signal.SIGTERM, _shutdown)
    logger.info('[capture] service listening on %s:%d', DAEMON_HOST, DAEMON_PORT)
    server.serve_forever()


if __name__ == '__main__':
    main()
