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
import fcntl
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

import requests

from . import (CHROME_BIN, DAEMON_HOST, DAEMON_PORT, PROFILES_DIR, HOME_DIR,
               INCOMPATIBLE_SOURCES, QUALITY_PRESETS, SESSION_ROOT, WATCH_BASE,
               is_restricted_error, mark_restricted, read_config, read_status,
               render_node, gpu_choices, supported_platform, COLD_IDLE_SECONDS,
               STARTUP_PRESETS, SITE_SOURCES, SITE_STREAM_LIMITS, site_stream_limit, wsl_gpu)
from . import captions, installer, pageurl, sites
from .encoder import (ENCODER, _LAST_GPU_FAILURE, _encoder_groups, _offers_newer_intel, _pulse_log,
                      _video_encoder_args, _wants_intel_nonfree, detect_encoder, diagnose_gpu)
from .proc import PULSE_SOCKET, RUN_DIR, _base_env, _kill, _spawn

logger = logging.getLogger('app.capture')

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
PAINT_STALL_SECONDS = 15    # Smoother motion: no word from the paint grabber for this long
GPU_STALL_SECONDS = 15      # GPU ffmpeg alive but no frame out this long = driver hang
FAILED_SESSION_TTL = 60
NICE_CHROME = 5
NICE_FFMPEG = 10
PAINTGRAB = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'paintgrab.py')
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
# (case and spacing ignored), scrolls it into view and returns its centre. A label
# written "text:<words>" matches any visible element with exactly that text, for a
# page whose start screen is a plain element that starts on any click (BackWhenTV's
# "click or press any key to tune in"); the innermost such element is pressed.
_FIND_LABELLED_JS = r"""
(() => {
  let want = %s.replace(/\s+/g, ' ').trim().toLowerCase();
  const norm = s => (s || '').replace(/\s+/g, ' ').trim().toLowerCase();
  const anyText = want.startsWith('text:');
  if (anyText) want = want.slice(5).trim();
  const els = anyText ? [...document.querySelectorAll('body *')].reverse()
    : document.querySelectorAll('button, a, [role="button"], input[type="button"], input[type="submit"]');
  for (const el of els) {
    if (anyText ? norm(el.innerText) !== want
        : norm(el.getAttribute('aria-label')) !== want && norm(el.innerText || el.value) !== want) continue;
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
        if name == 'pulseaudio' or (name == 'ffmpeg' and ('x11grab' in args or 'matroska' in args))\
                or PAINTGRAB in args:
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
        self.widevine_wait: float | None = None   # seconds, folded into the "ready" line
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
        wv = f', Widevine {self.widevine_wait:.1f}s' if self.widevine_wait is not None else ''
        logger.log(logging.DEBUG if self.in_pool_start else logging.INFO,
                   '[capture] tuner %d ready (:%d, %s%s)', self.index, self.display, self.quality, wv)
        self.widevine_wait = None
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
                        self.widevine_wait = time.monotonic() - started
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
        self.hls_ffmpeg: subprocess.Popen | None = None    # captions: the HLS writer after the injector
        # Captions (experimental, issue #123): not for web-page channels.
        self.captions = (captions.CaptionPipeline(self.id, lambda js: _evaluate(tuner.cdp_port, js), tuner.fps)
                         if read_config().get('captions') and not page_url else None)
        self.reloads = 0
        self.video_size = ''
        self.encoder: dict = {}
        self.short_segments = STARTUP_PRESETS[read_config()['startup']]
        # Smoother motion (issue #144): paintgrab.py feeds FFmpeg instead of x11grab.
        # Not at 30 fps output, which takes every other paint whatever the timing.
        self.smooth = read_config()['smooth_motion'] and tuner.fps == 60
        self.grabber: subprocess.Popen | None = None
        self._paint_samples: deque = deque(maxlen=8)
        self._paint_heard = 0.0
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
                'captions': self.captions.stats() if self.captions else None,
                'age_s': int(time.time() - self.created),
                'live_s': int(time.time() - self.live_at) if self.live_at else 0,
                'idle_s': int(time.monotonic() - self.last_touch),
                'stats': self.stats()}

    def stats(self) -> dict:
        """Is the picture smooth? Two independent views, each a rate over the last
        ~15 s: what the page decodes (upstream / Chrome) and how many real frames
        ffmpeg grabs (the capture itself; duplicates mean the grab fell behind)."""
        target = self.tuner.fps * 1000 / 1001
        out = {'target_fps': round(target, 2), 'health': 'starting', 'why': '', 'smooth_motion': self.smooth}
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
        paints = list(self._paint_samples) if self.smooth else []
        if len(paints) >= 2:
            a, b = paints[0], paints[-1]
            dt = b['t'] - a['t']
            out['painted_fps'] = round((b['painted'] - a['painted']) / dt, 1)
            out['lost_per_min'] = round(60 * (b['lost'] - a['lost']) / dt, 1)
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
        # A source frame rate the page can't see (a master with no FRAME-RATE, like
        # Pluto's) is not the capture rate: a 30 fps stream would read as choppy at
        # 60. Then only dropped frames say Chrome is falling behind.
        src_fps = (out['source'] or {}).get('fps') or 0
        expect_decode = min(src_fps, target) if src_fps else 0
        if not out['advancing'] or time.monotonic() - self._last_reload_at < 30:
            out['health'], out['why'] = 'buffering', 'video paused or reloading'
        elif out['capture_fps'] < 0.9 * target:
            out['health'], out['why'] = 'choppy', 'capture is missing frames'
        # Only the paint grabber can tell these: pictures Chrome decoded but never put
        # on screen, and pictures the encoder was too busy to take.
        elif out.get('painted_fps') is not None and out['painted_fps'] < 0.9 * expect_decode:
            out['health'], out['why'] = 'choppy', 'Chrome is not showing every frame'
        elif out.get('lost_per_min', 0) > 60:
            out['health'], out['why'] = 'choppy', 'the encoder is not keeping up'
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
            if self.captions:
                self.captions.start_poller()
            elif self.site == 'youtubetv':
                # A captions session that didn't end cleanly can leave YouTube's
                # remembered CC on, which would burn captions into this one.
                try:
                    if _evaluate(t.cdp_port, captions.YT_CC_OFF_JS) == 'off':
                        logger.info('[capture] session %s: turned YouTube CC back off', self.id)
                except Exception:
                    pass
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
        cc = self.captions is not None
        rate = f'{t.fps * 1000}/1001'
        grab = ['-f', 'x11grab', '-draw_mouse', '0', '-framerate', rate,
                '-video_size', f'{t.width}x{t.height}', '-i', f':{t.display}']
        if self.smooth:
            grab = ['-f', 'matroska', '-i', 'pipe:0']
            # The fps filter fills the slots nothing was painted for. Not -fps_mode cfr:
            # after a gap at the start it put every later picture one frame early
            # (FFmpeg 7.1), and it can't be used with -copyts.
            if '-vf' in video:
                at = video.index('-vf') + 1
                video = [*video[:at], f'fps={rate},{video[at]}', *video[at + 1:]]
            else:
                video = ['-vf', f'fps={rate}', *video]
        short_keys, short_hls = [], []
        if self.short_segments:
            # Segments can only be cut on keyframes: force one a second while short.
            # With captions the encoder keeps x11grab's wall-clock timestamps
            # (-copyts), so t is the time of day: count from the last forced frame.
            n = self.short_segments + 1
            expr = (f'lt(n_forced,{n})*(isnan(prev_forced_t)+gte(t-prev_forced_t,1))' if cc
                    else f'lt(n_forced,{n})*gte(t,n_forced)')
            short_keys = ['-force_key_frames', f'expr:{expr}']
            short_hls = ['-hls_init_time', '1']
        encode = [
            'ffmpeg', '-hide_banner', '-loglevel', 'warning', '-nostdin', *pre,
            '-thread_queue_size', '1024', *grab,
            # -isync 0: ffmpeg zeroes each input's timestamps separately, and x11grab
            # takes its first frame while probing, before pulse is even opened. If
            # pulse opens >~100 ms later (busy box mid-tune), the offset sticks and
            # ffmpeg 7's scheduler starves x11grab for the whole session (4-12 fps
            # grabbed, the rest duplicated). Both inputs are wallclock-stamped, so
            # isync lines audio up with video and the offset can't happen. With
            # captions (-copyts) nothing is zeroed and FFmpeg refuses -isync: the two
            # inputs' wall-clock stamps line up as they are.
            '-thread_queue_size', '1024', *([] if cc else ['-isync', '0']),
            '-f', 'pulse', '-i', f'{t.sink}.monitor',
            '-map', '0:v', '-map', '1:a', *video, *short_keys,
            '-c:a', 'aac', '-b:a', '160k', '-ar', '48000', '-ac', '2',
            '-progress', 'pipe:1', '-stats_period', '2',
        ]
        hls = [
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
        enc_env = {**t.env, **(enc.get('env') or {})}
        source = self._start_grabber() if self.smooth else None
        try:
            self._spawn_encoder(encode, hls, enc, enc_env, source)
        finally:
            if source:
                source.close()      # FFmpeg holds it now
        threading.Thread(target=self._read_progress, args=(self.ffmpeg,), daemon=True).start()

    def _start_grabber(self):
        """Start paintgrab.py on this tuner's display; returns the pipe FFmpeg reads."""
        t = self.tuner
        r, w = os.pipe()
        try:
            self.grabber = _spawn(
                [sys.executable, '-I', PAINTGRAB, f':{t.display}', str(t.width), str(t.height),
                 str(t.fps * 1000), '1001', str(w)],
                uid=t.uid, gid=t.gid, env=t.env, nice=NICE_FFMPEG, log_name=f'paintgrab{t.index}',
                stdout=subprocess.PIPE, pass_fds=(w,))
        except Exception:
            os.close(r)
            raise
        finally:
            os.close(w)
        self._paint_samples.clear()
        self._paint_heard = time.monotonic()
        threading.Thread(target=self._read_paints, args=(r, self.grabber), daemon=True).start()
        return self.grabber.stdout

    def _read_paints(self, fd: int, proc: subprocess.Popen) -> None:
        with os.fdopen(fd) as fp:
            for line in fp:
                if proc is not self.grabber:
                    return
                try:
                    self._paint_samples.append({'t': time.monotonic(), **json.loads(line)})
                    self._paint_heard = time.monotonic()
                except ValueError:
                    pass

    def _grabber_problem(self) -> str:
        if not self.smooth or not self.grabber:
            return ''
        if self.grabber.poll() is not None:
            # It exits cleanly when FFmpeg goes away: then FFmpeg is the problem.
            if self.grabber.returncode == 0 and self.ffmpeg and self.ffmpeg.poll() is not None:
                return ''
            return f'exited (code {self.grabber.returncode})'
        if time.monotonic() - self._paint_heard > PAINT_STALL_SECONDS:
            return f'silent for {PAINT_STALL_SECONDS}s'
        return ''

    def _fall_back_to_timer(self, why: str) -> None:
        """Finish this session on x11grab: a stutter beats no picture."""
        logger.warning('[capture] session %s: Smoother motion grabber %s; using the timer grab instead '
                       '(see %s/paintgrab%d.log)', self.id, why, RUN_DIR, self.tuner.index)
        self._kill_ffmpeg()
        self.smooth = False
        self._clear_dir()
        self._start_ffmpeg(self.encoder)

    def _clear_dir(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir, exist_ok=True)
        os.chown(self.dir, self.tuner.uid, self.tuner.gid)

    def _spawn_encoder(self, encode: list[str], hls: list[str], enc: dict, enc_env: dict, source) -> None:
        """FFmpeg itself, with the captions stages when they're on. source: its stdin."""
        t = self.tuner
        cc = self.captions is not None
        if not cc:
            self.ffmpeg = _spawn([*encode, *hls], uid=t.uid, gid=t.gid, env=enc_env, nice=NICE_FFMPEG,
                                 log_name=f'ffmpeg{t.index}', stdout=subprocess.PIPE, stdin=source,
                                 groups=_encoder_groups(enc))
        else:
            # Encoder -> MPEG-TS pipe -> caption injector (this process) -> a second
            # FFmpeg that only copies into HLS. The encoder keeps the wall-clock
            # timestamps with no mux delay, so a frame's PTS says when it was
            # grabbed (cc608.wall_clock); the HLS writer rebases them as before.
            self.hls_ffmpeg = _spawn(
                ['ffmpeg', '-hide_banner', '-loglevel', 'warning', '-probesize', '262144',
                 '-analyzeduration', '1000000', '-f', 'mpegts', '-i', 'pipe:0', '-map', '0', '-c', 'copy', *hls],
                uid=t.uid, gid=t.gid, env=t.env, nice=NICE_FFMPEG, log_name=f'ffmpeg{t.index}',
                stdin=subprocess.PIPE)
            r, w = os.pipe()
            try:
                # 64 KB is ~55 ms of video: room for the injector thread to lose the
                # GIL for a moment without the encoder ever waiting on it.
                fcntl.fcntl(w, fcntl.F_SETPIPE_SZ, 1 << 20)
            except OSError:
                pass
            try:
                # Variable frame rate (MPEG-TS's default): a missed grab leaves a gap
                # where the HLS path repeats a frame. -fps_mode cfr can't be used with
                # -copyts: it fills from timestamp 0 up to the time of day.
                self.ffmpeg = _spawn([*encode, '-copyts', '-muxdelay', '0', '-muxpreload', '0',
                                      '-f', 'mpegts', f'pipe:{w}'],
                                     uid=t.uid, gid=t.gid, env=enc_env, nice=NICE_FFMPEG,
                                     log_name=f'ffmpeg{t.index}', stdout=subprocess.PIPE, stdin=source,
                                     groups=_encoder_groups(enc), pass_fds=(w,))
            except Exception:
                os.close(r)
                _kill(self.hls_ffmpeg)
                raise
            finally:
                os.close(w)
            self.captions.pump(r, self.hls_ffmpeg.stdin)

    def _kill_ffmpeg(self) -> None:
        _kill(self.ffmpeg)
        _kill(self.grabber)
        self.grabber = None
        _kill(self.hls_ffmpeg)      # captions only; gets EOF from the pump anyway

    def _watch(self) -> None:
        """Keep the session healthy until it's stopped or goes idle."""
        last_time, last_progress, last_reload = None, time.monotonic(), 0.0
        last_decoded, last_frame_at = None, time.monotonic()
        while not self._stop.wait(5):
            on_gpu = self.encoder.get('kind') in ('vaapi', 'nvenc')
            # First: a grabber that dies at once also ends FFmpeg, which is not the GPU's fault.
            why = self._grabber_problem()
            if why:
                self._fall_back_to_timer(why)
                continue
            if self.ffmpeg and self.ffmpeg.poll() is not None:
                if on_gpu and time.monotonic() - self.ffmpeg_started < 30:
                    # The pool's test encode passed but the real one died at once:
                    # stop using the GPU until the next pool start, keep this session.
                    self._fall_back_to_cpu(f'GPU encoder failed during capture (exit {self.ffmpeg.returncode})')
                    continue
                raise RuntimeError(f'ffmpeg exited (code {self.ffmpeg.returncode}); '
                                   f'see {RUN_DIR}/ffmpeg{self.tuner.index}.log')
            if self.hls_ffmpeg and self.hls_ffmpeg.poll() is not None:
                raise RuntimeError(f'ffmpeg (HLS writer) exited (code {self.hls_ffmpeg.returncode}); '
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
        self._kill_ffmpeg()
        errors = self._ffmpeg_errors()
        _LAST_GPU_FAILURE.update(when=time.strftime('%Y-%m-%d %H:%M:%S'), why=why, lines=errors)
        logger.warning('[capture] %s on session %s — switching to CPU encoding. ffmpeg: %s',
                       why, self.id, ' | '.join(errors[-5:]) or 'no output')
        ENCODER.clear()
        ENCODER.update(kind='x264', reason=f'{why}; see {RUN_DIR}/ffmpeg{self.tuner.index}.log')
        self._clear_dir()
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
        if self.captions:
            self.captions.stop()
        self._kill_ffmpeg()
        self.ffmpeg = self.hls_ffmpeg = None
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
        # ffprobe install for the HDMI capture check: kept in memory, so a restart
        # mid-install reads as 'idle' and the next check simply starts over.
        self.ffprobe: dict = {'state': 'idle'}

    # ---- install actions ----
    def start_action(self, action: str) -> tuple[bool, str]:
        with self.lock:
            if self.busy_action:
                if self.busy_action == 'ffprobe':
                    return False, 'FFmpeg is being installed for the capture check. Try again in a minute or two.'
                if action == 'ffprobe':
                    return False, 'Built-in Capture is installing or updating packages. Try again when it finishes.'
                return False, f'{self.busy_action} already running'
            if action == 'intel-newer' and not ENCODER.get('offer_newer'):
                return False, "The newer Intel driver isn't offered on this server."
            if action == 'intel-standard' and not installer.intel_state().get('newer'):
                return False, 'The standard driver is already in use.'
            if action == 'ffprobe' and installer.ffprobe_present():
                return False, 'ffprobe is already installed.'
            if action in ('install', 'update-chrome') and not supported_platform():
                return False, 'Google Chrome for Linux is only available on 64-bit Intel, AMD and ARM.'
            self.busy_action = action
            if action == 'ffprobe':
                self.ffprobe = {'state': 'installing', 'message': 'Starting', 'step': 'start',
                                'started': time.time()}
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
            elif action == 'ffprobe':
                self._install_ffprobe()
        finally:
            with self.lock:
                self.busy_action = ''
            self.uid = self.gid = None

    def _install_ffprobe(self) -> None:
        started = self.ffprobe.get('started') or time.time()

        def progress(message, step):
            logger.info('[ffprobe-install] %s', message)
            self.ffprobe = {'state': 'installing', 'message': message, 'step': step, 'started': started}
        try:
            installer.install_ffprobe(progress)
            self.ffprobe = {'state': 'installed', 'message': 'Installed', 'started': started}
            logger.info('[ffprobe-install] done in %ds', time.time() - started)
        except Exception as e:
            logger.exception('[ffprobe-install] failed')
            self.ffprobe = {'state': 'failed', 'message': str(e) or type(e).__name__, 'started': started}

    def ffprobe_status(self) -> dict:
        status = dict(self.ffprobe)
        status['present'] = status['state'] != 'installing' and installer.ffprobe_present()
        return status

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
        if self.path == '/tools/ffprobe':
            return self._json(200, SERVICE.ffprobe_status())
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
        if self.path == '/tools/ffprobe':
            ok, msg = SERVICE.start_action('ffprobe')
            return self._json(202 if ok else 409, {'ok': ok, 'message': msg, **SERVICE.ffprobe_status()})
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
            return self._json(200, diagnose_gpu(uid, gid, SERVICE))
        if self.path == '/reconcile':
            threading.Thread(target=SERVICE.reconcile, daemon=True).start()
            return self._json(202, {'ok': True})
        return self._json(404, {'error': 'not found'})


def _resume_interrupted() -> None:
    """A restart killed an install, reinstall or uninstall partway through, leaving
    status.json at 'installing'/'uninstalling'. Nothing else picks that up (reconcile
    only reinstalls from 'installed'), so the panel would spin forever. Finish it."""
    from . import write_status
    status = read_status()
    state = status.get('state')
    if state == 'installing':
        if status.get('reinstall') or (status.get('message') or '').startswith('Reinstalling'):
            # Back to 'installed': reconcile sees the packages missing and reinstalls.
            logger.info('[capture] the reinstall was interrupted by a restart; starting it again')
            write_status('installed', 'Installed', installed_at=status.get('installed_at'))
        else:
            logger.info('[capture] the install was interrupted by a restart; starting it again')
            SERVICE.start_action('install')
    elif state == 'uninstalling':
        logger.info('[capture] the removal was interrupted by a restart; finishing it')
        SERVICE.start_action('uninstall')


def _loop() -> None:
    try:
        _resume_interrupted()
    except Exception:
        logger.exception('[capture] could not resume an interrupted install')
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
