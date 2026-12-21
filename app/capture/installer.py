"""Install, re-install and remove the capture add-on's system packages.

Run by the capture daemon (root) in a background thread, never by gunicorn.

Google Chrome is downloaded straight from Google at the user's request, so
FastChannels never redistributes it. PulseAudio and FFmpeg come from the image's
own Debian repositories. Every .deb apt fetches is kept in DEBS_DIR on /data:
after an image update recreates the container, reinstall() puts the same
packages back from that cache, re-downloading only what the new base needs.
"""
from __future__ import annotations

import glob
import json
import logging
import os
import shutil
import subprocess
import time

import requests

from . import (ADDON_DIR, CHROME_BIN, DEBS_DIR, HOME_DIR, PROFILES_DIR, WSL_MESA_MIN_MAJOR,
               deb_arch, read_status, render_node, supported_platform, write_status, wsl_gpu)

logger = logging.getLogger(__name__)

CHROME_DEB_URL = f'https://dl.google.com/linux/direct/google-chrome-stable_current_{deb_arch()}.deb'
CHROME_DEB = os.path.join(DEBS_DIR, f'google-chrome-stable_current_{deb_arch()}.deb')
APT_PACKAGES = ('pulseaudio', 'ffmpeg')
# VA-API drivers for hardware encoding, installed only when a GPU is passed in:
# Intel (iHD, Broadwell and newer) and AMD (Mesa radeonsi; tiny, since Chrome's
# dependencies already bring Mesa's gallium libraries). NVIDIA has no VA-API encoder.
GPU_PACKAGES = ('intel-media-va-driver', 'mesa-va-drivers')
# Docker on Windows: Mesa's d3d12 VA-API driver (in mesa-va-drivers), new enough
# to encode (see WSL_MESA_MIN_MAJOR); taken from <codename>-backports when the
# base image's Mesa is older.
WSL_GPU_PACKAGES = ('mesa-va-drivers', 'libva2')
# vainfo is only for the GPU diagnostics report (lists the encoders the GPU offers);
# i965-va-driver is the fallback encoder for Intel chips iHD can't encode on
# (Kaby Lake and older; detect_encoder tries it second). Never
# required: installed best-effort alongside the drivers, and not part of
# gpu_drivers_present(), so existing installs don't get pushed into a reinstall.
GPU_TOOLS = ('vainfo', 'i965-va-driver')
# Intel's non-free builds of the two drivers above, from Debian's non-free
# component. Some Intel chips can't encode with the free ones (Kaby Lake: the free
# iHD only offers constant-quality low-power encoding and the free i965 lacks the
# encode shaders). Installed only after the free driver's test encode fails on an
# Intel GPU, and kept only if the encode then works (intel_driver.json).
NONFREE_FOR = {'intel-media-va-driver': 'intel-media-va-driver-non-free',
               'i965-va-driver': 'i965-va-driver-shaders'}
INTEL_STATE_PATH = os.path.join(ADDON_DIR, 'intel_driver.json')
# Panther Lake (PCI ids from the kernel's INTEL_PTL_IDS) needs a newer iHD than
# trixie's 25.2.3, which predates its H.264 encoder (upstream added PTL encoding
# in 25.2.6). Only these chips get the driver, and the libraries it requires, from
# Debian testing, and only when the standard driver's test encode fails.
PANTHER_LAKE_IDS = frozenset(f'8086:{d}' for d in (
    'B080', 'B081', 'B082', 'B083', 'B084', 'B085', 'B086', 'B087', 'B08F', 'B090', 'B0A0', 'B0A1', 'B0B0'))
NEWER_FROM = {'trixie': 'forky'}       # image's Debian release -> where the newer driver is
NEWER_PACKAGES = ('intel-media-va-driver', 'libva2', 'libigdgmm12')
# The libva front ends must all match libva2's version exactly: leave one behind
# (FFmpeg uses libva-x11-2) and apt removes FFmpeg to upgrade libva2. Whichever
# of these are installed move with it.
LIBVA_FRONTENDS = ('libva-drm2', 'libva-x11-2', 'libva-wayland2', 'libva-glx2')
NEWER_MIN_MAJOR = 26
NEWER_LIST = '/etc/apt/sources.list.d/fastchannels-capture-newer.list'
NEWER_PIN = '/etc/apt/preferences.d/fastchannels-capture-newer'
NONFREE_LIST = '/etc/apt/sources.list.d/fastchannels-capture-nonfree.list'
BACKPORTS_LIST = '/etc/apt/sources.list.d/fastchannels-capture-backports.list'
CAPTURE_USER = 'fccapture'

_APT_ENV = dict(os.environ, DEBIAN_FRONTEND='noninteractive')


def _run(cmd: list[str], timeout: int) -> subprocess.CompletedProcess:
    logger.info('[capture-install] $ %s', ' '.join(cmd))
    # apt-get install can run for many minutes (Chrome plus, with a GPU passed in, the
    # VA-API drivers from Debian's mirrors). Log a heartbeat so it doesn't look hung.
    started = time.monotonic()
    child = subprocess.Popen(cmd, env=_APT_ENV, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True)
    while True:
        remaining = timeout - (time.monotonic() - started)
        try:
            out, err = child.communicate(timeout=max(1, min(60, remaining)))
            break
        except subprocess.TimeoutExpired:
            elapsed = int(time.monotonic() - started)
            if elapsed >= timeout:
                child.kill()
                child.communicate()
                raise
            logger.info('[capture-install] %s still running (%ds)', os.path.basename(cmd[0]), elapsed)
    proc = subprocess.CompletedProcess(cmd, child.returncode, out, err)
    if proc.returncode != 0:
        tail = (proc.stderr or proc.stdout or '').strip().splitlines()[-6:]
        raise RuntimeError(f'{os.path.basename(cmd[0])} exited {proc.returncode}: ' + ' | '.join(tail))
    return proc


def _debian_version() -> str:
    try:
        with open('/etc/debian_version', encoding='utf-8') as fp:
            return fp.read().strip()
    except OSError:
        return ''


def chrome_version() -> str:
    if not os.path.exists(CHROME_BIN):
        return ''
    try:
        out = subprocess.run([CHROME_BIN, '--version'], capture_output=True, text=True, timeout=20)
        return out.stdout.strip()
    except Exception:
        return ''


def widevine_present() -> bool:
    return os.path.exists('/opt/google/chrome/WidevineCdm/manifest.json')


def _deb_installed(pkg: str) -> bool:
    out = subprocess.run(['dpkg-query', '-W', '-f=${Status}', pkg], capture_output=True, text=True).stdout
    return 'install ok installed' in out


def _deb_version(pkg: str) -> str:
    out = subprocess.run(['dpkg-query', '-W', '-f=${Status} ${Version}', pkg],
                         capture_output=True, text=True).stdout
    return out.rsplit(' ', 1)[-1] if out.startswith('install ok installed') else ''


def mesa_va_major() -> int:
    """Major version of the installed mesa-va-drivers ('26.1.6-1~bpo13+1' -> 26), 0 if none."""
    version = _deb_version('mesa-va-drivers').split(':')[-1]
    try:
        return int(version.split('.', 1)[0])
    except ValueError:
        return 0


def gpu_drivers_present() -> bool:
    # On Windows only presence counts here: a backports failure must not fail the
    # whole install. The daemon checks the version before trusting the GPU.
    if wsl_gpu():
        return _deb_installed('mesa-va-drivers')
    return all(_deb_installed(p) or (p in NONFREE_FOR and _deb_installed(NONFREE_FOR[p]))
               for p in GPU_PACKAGES)


def intel_state() -> dict:
    """{'nonfree': True} when this server needs Intel's non-free drivers,
    {'newer': True} when it needs the newer driver (Panther Lake),
    {'failed_on': <FastChannels version>} when the other driver didn't help either, else {}.
    'restore': True means an attempt didn't finish: put the free drivers back."""
    try:
        with open(INTEL_STATE_PATH, encoding='utf-8') as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_intel_state(state: dict) -> None:
    os.makedirs(ADDON_DIR, exist_ok=True)
    with open(INTEL_STATE_PATH + '.tmp', 'w', encoding='utf-8') as fp:
        json.dump(state, fp)
    os.replace(INTEL_STATE_PATH + '.tmp', INTEL_STATE_PATH)


def nonfree_intel_installed() -> bool:
    return _deb_installed(NONFREE_FOR['intel-media-va-driver'])


INTEL_LAST_PATH = os.path.join(ADDON_DIR, 'intel_last.json')


def record_intel_attempt(variant: str, result: str, detail: str = '') -> None:
    """What the last try of another Intel driver did, for GPU diagnostics."""
    from ..config import VERSION
    try:
        os.makedirs(ADDON_DIR, exist_ok=True)
        with open(INTEL_LAST_PATH, 'w', encoding='utf-8') as fp:
            json.dump({'at': time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime()), 'version': VERSION,
                       'variant': variant, 'result': result, 'detail': detail[:300]}, fp)
    except OSError as e:
        logger.warning('[capture] could not record the Intel driver attempt: %s', e)


def intel_last_attempt() -> dict:
    try:
        with open(INTEL_LAST_PATH, encoding='utf-8') as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def newer_intel_installed() -> bool:
    try:
        return int(_deb_version('intel-media-va-driver').split(':')[-1].split('.', 1)[0]) >= NEWER_MIN_MAJOR
    except ValueError:
        return False


def newer_intel_available() -> bool:
    return _debian_codename() in NEWER_FROM


def _driver_names(packages: tuple, nonfree: bool) -> tuple:
    return tuple(NONFREE_FOR.get(p, p) if nonfree else p for p in packages)


def _add_nonfree_source() -> None:
    codename = _debian_codename()
    if not codename:
        raise RuntimeError('unknown Debian release')
    with open(NONFREE_LIST, 'w') as fp:
        fp.write(f'deb http://deb.debian.org/debian {codename} non-free\n')


def _remove_nonfree_source() -> None:
    try:
        os.unlink(NONFREE_LIST)
    except OSError:
        pass


def _drop_apt_lists() -> None:
    shutil.rmtree('/var/lib/apt/lists', ignore_errors=True)
    os.makedirs('/var/lib/apt/lists/partial', exist_ok=True)


def _newer_set() -> tuple:
    return NEWER_PACKAGES + tuple(p for p in LIBVA_FRONTENDS if _deb_installed(p))


def _remove_newer_source() -> None:
    for path in (NEWER_LIST, NEWER_PIN):
        try:
            os.unlink(path)
        except OSError:
            pass


def _install_newer_intel(cache: str) -> None:
    """The newer iHD from Debian testing. The pin keeps everything else on the
    image's release; the source only exists while apt runs."""
    suite = NEWER_FROM.get(_debian_codename())
    if not suite:
        raise RuntimeError('no newer Intel driver for this Debian release')
    try:
        with open(NEWER_LIST, 'w') as fp:
            fp.write(f'deb http://deb.debian.org/debian {suite} main\n')
        with open(NEWER_PIN, 'w') as fp:
            fp.write(f'Package: *\nPin: release n={suite}\nPin-Priority: 100\n')
        _run(['apt-get', 'update', '-q'], timeout=300)
        # --no-remove: fail (and stay on the CPU) rather than take FFmpeg or Chrome out.
        _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', '--no-remove', '-o', cache,
              *(f'{p}/{suite}' for p in _newer_set())], timeout=900)
    finally:
        _remove_newer_source()


def switch_to_newer_intel() -> None:
    os.makedirs(os.path.join(DEBS_DIR, 'partial'), exist_ok=True)
    try:
        _install_newer_intel(f'Dir::Cache::archives={DEBS_DIR}')
    finally:
        _drop_apt_lists()


def switch_intel_drivers(nonfree: bool) -> None:
    """Swap between the free and non-free Intel drivers (each replaces the other).
    nonfree=False also puts the image's own release back after the newer driver.
    Raises if apt can't. The non-free source only exists while apt runs."""
    os.makedirs(os.path.join(DEBS_DIR, 'partial'), exist_ok=True)
    try:
        if nonfree:
            _add_nonfree_source()
        _run(['apt-get', 'update', '-q'], timeout=300)
        packages = _driver_names(('intel-media-va-driver', 'i965-va-driver'), nonfree)
        extra = []
        if not nonfree and newer_intel_installed():
            codename = _debian_codename()
            packages = tuple(f'{p}/{codename}' for p in _newer_set())
            extra = ['--allow-downgrades', '--no-remove']
        _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', *extra,
              '-o', f'Dir::Cache::archives={DEBS_DIR}', *packages], timeout=900)
    finally:
        _remove_nonfree_source()
        _drop_apt_lists()


def begin_intel_nonfree() -> None:
    """Recorded before the swap, so a crash or restart mid-attempt still gets undone."""
    _save_intel_state({'restore': True})


def keep_intel_driver(variant: str) -> None:
    """variant: 'nonfree' or 'newer'."""
    _save_intel_state({variant: True})


def restore_free_intel(failed: bool | None = None) -> bool:
    """Undo an attempt that didn't prove the other driver. failed=True records
    that they were tested and didn't encode; None keeps what an earlier attempt
    recorded. False if apt couldn't do it yet (the 'restore' flag stays set)."""
    from ..config import VERSION
    state = intel_state()
    if failed is not None:
        state = {'failed_on': VERSION} if failed else {}
    state.pop('restore', None)
    if nonfree_intel_installed() or _deb_installed(NONFREE_FOR['i965-va-driver']) or newer_intel_installed():
        try:
            switch_intel_drivers(False)
        except Exception as e:
            logger.warning('[capture] could not restore the free Intel driver yet: %s', e)
            _save_intel_state({**state, 'restore': True})
            return False
    _save_intel_state(state)
    return True


def _debian_codename() -> str:
    try:
        with open('/etc/os-release') as fp:
            for line in fp:
                if line.startswith('VERSION_CODENAME='):
                    return line.split('=', 1)[1].strip().strip('"')
    except OSError:
        pass
    return ''


def _install_wsl_mesa(cache: str) -> None:
    """Mesa's d3d12 video driver for Docker on Windows. The base image's Mesa
    (25.0.7 on trixie) initialises but segfaults on the first encoded frame, so
    take mesa-va-drivers from backports when it's older than WSL_MESA_MIN_MAJOR.
    A failure here only means CPU encoding: the daemon's test encode decides."""
    if mesa_va_major() >= WSL_MESA_MIN_MAJOR:
        return
    codename = _debian_codename()
    if not codename:
        logger.warning('[capture-install] unknown Debian release; no newer Mesa for the Windows GPU')
        return
    try:
        with open(BACKPORTS_LIST, 'w') as fp:
            fp.write(f'deb http://deb.debian.org/debian {codename}-backports main\n')
        _run(['apt-get', 'update', '-q'], timeout=300)
        _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', '-o', cache,
              '-t', f'{codename}-backports', *WSL_GPU_PACKAGES], timeout=1200)
    except Exception as e:
        logger.warning('[capture-install] newer Mesa for the Windows GPU failed (%s); GPU encoding '
                       'will likely fall back to the CPU', e)


def packages_present() -> bool:
    """Everything the add-on needs in this container layer. With a GPU passed in,
    that includes the VA-API drivers, so adding /dev/dri to an existing install
    gets them on the next boot through the same reinstall path."""
    base = (os.path.exists(CHROME_BIN) and shutil.which('pulseaudio') is not None
            and shutil.which('ffmpeg') is not None and shutil.which('Xvfb') is not None)
    return base and (render_node() is None or gpu_drivers_present())


def ensure_capture_user() -> tuple[int, int]:
    """The unprivileged account the tuners run as. Recreated after every container
    recreate (it lives in the container layer); its home is on /data."""
    import pwd
    try:
        pw = pwd.getpwnam(CAPTURE_USER)
    except KeyError:
        _run(['useradd', '--system', '--no-create-home', '--home-dir', HOME_DIR,
              '--shell', '/usr/sbin/nologin', CAPTURE_USER], timeout=30)
        pw = pwd.getpwnam(CAPTURE_USER)
    for d in (HOME_DIR, PROFILES_DIR):
        os.makedirs(d, exist_ok=True)
        _chown_tree(d, pw.pw_uid, pw.pw_gid)
    return pw.pw_uid, pw.pw_gid


def _chown_tree(root: str, uid: int, gid: int) -> None:
    try:
        st = os.stat(root)
        if st.st_uid == uid and st.st_gid == gid:
            return  # already ours; skip walking a large profile tree on every boot
    except OSError:
        return
    for dirpath, dirnames, filenames in os.walk(root):
        for name in [dirpath] + [os.path.join(dirpath, n) for n in dirnames + filenames]:
            try:
                os.lchown(name, uid, gid)
            except OSError:
                pass


def _download_chrome(progress) -> None:
    os.makedirs(DEBS_DIR, exist_ok=True)
    tmp = CHROME_DEB + '.part'
    with requests.get(CHROME_DEB_URL, stream=True, timeout=(10, 60)) as r:
        r.raise_for_status()
        total = int(r.headers.get('Content-Length') or 0)
        done = 0
        last = 0.0
        with open(tmp, 'wb') as fp:
            for chunk in r.iter_content(1024 * 1024):
                fp.write(chunk)
                done += len(chunk)
                if total and time.monotonic() - last > 1:
                    last = time.monotonic()
                    pct = done * 100 // total
                    progress(f'Downloading Google Chrome ({pct}%)', 'download', pct)
    os.replace(tmp, CHROME_DEB)


def _apt_install(progress) -> None:
    os.makedirs(os.path.join(DEBS_DIR, 'partial'), exist_ok=True)
    try:
        _apt_install_packages(progress)
    finally:
        # Keep the cache (that's the point of DEBS_DIR) but drop the package lists from
        # the container layer, like the Dockerfile does.
        _remove_nonfree_source()
        _remove_newer_source()
        _drop_apt_lists()


def _apt_install_packages(progress) -> None:
    cache = f'Dir::Cache::archives={DEBS_DIR}'
    nonfree = bool(intel_state().get('nonfree'))
    progress('Updating package lists', 'packages')
    if nonfree:
        _add_nonfree_source()
    else:
        _remove_nonfree_source()
    _run(['apt-get', 'update', '-q'], timeout=300)
    progress('Installing Chrome, PulseAudio and FFmpeg', 'packages')
    wsl = bool(render_node()) and wsl_gpu()
    gpu = WSL_GPU_PACKAGES if wsl else _driver_names(GPU_PACKAGES, nonfree) if render_node() else ()
    _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', '-o', cache,
          *APT_PACKAGES, *gpu, CHROME_DEB], timeout=1800)
    if gpu:
        try:
            _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', '-o', cache,
                  *_driver_names(GPU_TOOLS, nonfree and not wsl)], timeout=300)
        except Exception as e:
            logger.warning('[capture-install] optional GPU tools (%s) not installed: %s', ', '.join(GPU_TOOLS), e)
    if wsl:
        progress('Installing GPU drivers for Docker on Windows', 'packages')
        _install_wsl_mesa(cache)
    elif gpu and intel_state().get('newer'):
        progress('Installing the newer Intel GPU driver', 'packages')
        try:
            _install_newer_intel(cache)
        except Exception as e:
            # CPU for now; the next tuner start tries again.
            logger.warning('[capture-install] newer Intel driver failed: %s', e)


def install(*, refresh_chrome: bool = False) -> None:
    """Full install (or Chrome update with refresh_chrome). Writes status.json as it
    goes; never raises."""
    def progress(msg, step='download', pct=None):
        # step + pct drive the Bridge panel's progress steps; msg is the plain text.
        if pct is None:
            logger.info('[capture-install] %s', msg)
        write_status('installing', msg, step=step, pct=pct)

    if not supported_platform():
        write_status('failed', 'Google Chrome for Linux is only available on 64-bit Intel, AMD and ARM.')
        return
    try:
        os.makedirs(ADDON_DIR, exist_ok=True)
        if 'failed_on' in intel_state():
            _save_intel_state({})   # Install/Reinstall clicked: try the Intel fallback again
        if refresh_chrome or not os.path.exists(CHROME_DEB):
            progress('Downloading Google Chrome', 'download', 0)
            _download_chrome(progress)
        _apt_install(progress)
        if not packages_present():
            raise RuntimeError('packages installed but chrome, pulseaudio or ffmpeg is missing')
        ensure_capture_user()
        write_status('installed', 'Installed', chrome_version=chrome_version(),
                     widevine=widevine_present(), debian_version=_debian_version(),
                     cache_mb=_cache_mb())
        logger.info('[capture-install] done: %s', chrome_version())
    except Exception as e:
        logger.exception('[capture-install] failed')
        write_status('failed', f'Install failed: {e}')


def reinstall() -> bool:
    """Boot path: the add-on is installed per status.json but this container's layer
    lacks the packages (image update / container recreate). Reinstall from the cache;
    apt only downloads what the cache can't satisfy. Returns success."""
    if packages_present():
        return True
    logger.info('[capture-install] packages missing after container recreate — reinstalling from cache')
    prev = read_status()
    # reinstall=True marks this as a reinstall of a working install, so a restart in
    # the middle can resume it (resume_interrupted).
    write_status('installing', 'Reinstalling after a container update', reinstall=True,
                 installed_at=prev.get('installed_at'))
    try:
        try:
            _apt_install(lambda m, step='packages', pct=None:
                         write_status('installing', f'Reinstalling: {m}', step=step, pct=pct,
                                      reinstall=True, installed_at=prev.get('installed_at')))
        except Exception as e:
            # No network at boot: fall back to dpkg over the cached .debs whose
            # package isn't installed at all (never downgrade a base-image package).
            logger.warning('[capture-install] apt reinstall failed (%s); trying offline dpkg', e)
            _offline_dpkg()
        if not packages_present():
            raise RuntimeError('chrome, pulseaudio or ffmpeg still missing')
        ensure_capture_user()
        write_status('installed', 'Installed', chrome_version=chrome_version(),
                     widevine=widevine_present(), debian_version=_debian_version(),
                     cache_mb=_cache_mb(), installed_at=prev.get('installed_at'))
        return True
    except Exception as e:
        logger.exception('[capture-install] reinstall failed')
        write_status('failed', f'Reinstall after container update failed: {e}. Click Reinstall.')
        return False


# First version of each package that came from testing, not trixie.
_TESTING_VERSIONS = {'intel-media-va-driver': '26', 'libigdgmm12': '22.8',
                     **{p: '2.23' for p in ('libva2', *LIBVA_FRONTENDS)}}


def _is_testing_version(pkg: str, version: str) -> bool:
    return subprocess.run(['dpkg', '--compare-versions', version, 'ge', _TESTING_VERSIONS[pkg]]).returncode == 0


def _offline_dpkg() -> None:
    debs = []
    # The cache can hold both builds of the Intel drivers; they conflict.
    skip = set(NONFREE_FOR) if intel_state().get('nonfree') else set(NONFREE_FOR.values())
    for path in sorted(glob.glob(os.path.join(DEBS_DIR, '*.deb'))):
        try:
            pkg = subprocess.run(['dpkg-deb', '-f', path, 'Package'], capture_output=True,
                                 text=True, timeout=30).stdout.strip()
            # The newer Intel driver and its libraries are cached beside the image's
            # own versions and need each other: offline, stick to the image's release.
            if pkg in _TESTING_VERSIONS:
                version = subprocess.run(['dpkg-deb', '-f', path, 'Version'], capture_output=True,
                                         text=True, timeout=30).stdout.strip()
                if _is_testing_version(pkg, version):
                    continue
        except Exception:
            continue
        installed = subprocess.run(['dpkg-query', '-W', '-f=${Status}', pkg],
                                   capture_output=True, text=True).stdout
        if 'install ok installed' not in installed and pkg not in skip:
            debs.append(path)
    if debs:
        _run(['dpkg', '-i', *debs], timeout=1200)


def uninstall() -> None:
    """Remove the packages from the container and the add-on folder from /data."""
    write_status('uninstalling', 'Removing')
    try:
        subprocess.run(['apt-get', 'purge', '-y', '-q', 'google-chrome-stable'],
                       env=_APT_ENV, capture_output=True, timeout=600)
        # PulseAudio/FFmpeg are left in the container layer (removing them could take
        # shared libraries other tools use); the next container recreate drops them.
    except Exception:
        logger.exception('[capture-install] purge failed (continuing)')
    shutil.rmtree(ADDON_DIR, ignore_errors=True)
    logger.info('[capture-install] add-on removed')


def _cache_mb() -> int:
    total = 0
    for path in glob.glob(os.path.join(DEBS_DIR, '*.deb')):
        try:
            total += os.path.getsize(path)
        except OSError:
            pass
    return total // (1024 * 1024)


# ── ffprobe for the Single-port HDMI Capture quality check ────────────────────
# The base image has no FFmpeg (image size). The check installs Debian's ffmpeg
# package (ffprobe ships inside it) the first time someone runs it. Its .debs live
# in their own folder, not DEBS_DIR, so removing Built-in Capture doesn't take
# them; after a container recreate the next check reinstalls from that cache.
FFPROBE_DEBS_DIR = os.path.join(os.path.dirname(ADDON_DIR), 'ffprobe', 'debs')
_FFPROBE_MIN_FREE_MB = 600     # ~100 MB of .debs plus ~350 MB unpacked, with room to spare
# Wait out another apt run instead of failing on its lock; give up on an unreachable
# mirror in seconds rather than apt's default of minutes per package.
_APT_LOCK = ('-o', 'DPkg::Lock::Timeout=300', '-o', 'Acquire::Retries=2',
             '-o', 'Acquire::http::Timeout=30', '-o', 'Acquire::https::Timeout=30')


def _apt_update_ffprobe() -> None:
    """apt-get update exits 0 even when every index failed to download (it just
    warns), and the install then grinds through every package URL. Treat that as
    the failure it is."""
    proc = _run(['apt-get', 'update', '-q', *_APT_LOCK], timeout=300)
    out = f'{proc.stdout}\n{proc.stderr}'
    # One mirror failing (security, say) is fine as long as something came down.
    failed = 'Some index files failed' in out or 'Failed to fetch' in out
    if failed and not any(l.startswith(('Hit:', 'Get:')) for l in out.splitlines()):
        tail = [l for l in out.splitlines() if l.startswith(('W:', 'E:'))][:3]
        raise RuntimeError('apt-get update could not download the package lists: ' + ' | '.join(tail))


def ffprobe_present() -> bool:
    """ffprobe runs, not just exists: mid-install the binary is unpacked before the
    libraries it loads are."""
    if shutil.which('ffprobe') is None:
        return False
    try:
        return subprocess.run(['ffprobe', '-version'], capture_output=True, timeout=15).returncode == 0
    except Exception:
        return False


def _plain_apt_error(e: Exception) -> str:
    """The most likely reason an apt run failed, in plain words, then apt's own last lines."""
    text = str(e)
    low = text.lower()
    if isinstance(e, subprocess.TimeoutExpired):
        why = 'The download took too long and was stopped.'
    elif 'no space left' in low:
        why = 'The disk is full.'
    elif any(s in low for s in ('could not resolve', 'temporary failure resolving', 'failed to fetch',
                                'connection timed out', 'network is unreachable', 'connection failed')):
        why = "FastChannels couldn't reach Debian's package servers. Check the container's internet access."
    elif 'could not get lock' in low or 'is locked' in low or 'unable to acquire' in low:
        why = 'Another package install was still running.'
    elif 'unmet dependencies' in low or 'held broken packages' in low or 'remove is disabled' in low:
        why = "The packages conflict with something already installed, so nothing was changed."
    else:
        why = 'The package install failed.'
    return f'{why} ({text[:300]})'


def _free_mb(path: str) -> int:
    try:
        return shutil.disk_usage(path).free // (1024 * 1024)
    except OSError:
        return 1 << 30


def _offline_ffprobe() -> None:
    """No network: dpkg the cached .debs whose package isn't installed yet."""
    debs = []
    for path in sorted(glob.glob(os.path.join(FFPROBE_DEBS_DIR, '*.deb'))):
        try:
            pkg = subprocess.run(['dpkg-deb', '-f', path, 'Package'], capture_output=True,
                                 text=True, timeout=30).stdout.strip()
        except Exception:
            continue
        if pkg and not _deb_installed(pkg):
            debs.append(path)
    if not debs:
        raise RuntimeError('no cached packages to install from')
    _run(['dpkg', '-i', *debs], timeout=900)


def install_ffprobe(progress) -> None:
    """Install ffmpeg (for ffprobe). progress(message, step) reports each stage.
    Raises RuntimeError with a plain-language message; never removes a package."""
    if ffprobe_present():
        return
    for path, label in (('/', 'the container'), (os.path.dirname(ADDON_DIR), 'the /data volume')):
        free = _free_mb(path)
        if free < _FFPROBE_MIN_FREE_MB:
            raise RuntimeError(f'Not enough free space on {label} ({free} MB free, '
                               f'about {_FFPROBE_MIN_FREE_MB} MB needed).')
    os.makedirs(os.path.join(FFPROBE_DEBS_DIR, 'partial'), exist_ok=True)
    cache = f'Dir::Cache::archives={FFPROBE_DEBS_DIR}'
    try:
        # A restart in the middle of an earlier apt run leaves dpkg half-configured,
        # and every apt-get install refuses until this runs.
        progress('Checking installed packages', 'check')
        try:
            _run(['dpkg', '--configure', '-a'], timeout=600)
        except Exception as e:
            logger.warning('[ffprobe-install] dpkg --configure -a: %s', e)
        progress('Updating package lists', 'lists')
        online = True
        try:
            try:
                _apt_update_ffprobe()
            except Exception as e:
                logger.warning('[ffprobe-install] apt-get update failed (%s); retrying once', e)
                time.sleep(10)
                _apt_update_ffprobe()
        except Exception as e:
            if not glob.glob(os.path.join(FFPROBE_DEBS_DIR, '*.deb')):
                raise RuntimeError(_plain_apt_error(e)) from e
            online = False
            logger.warning('[ffprobe-install] no package lists (%s); installing from the cache', e)
        progress('Downloading and installing FFmpeg', 'install')
        try:
            if online:
                # --no-remove: fail rather than take out anything already installed.
                _run(['apt-get', 'install', '-y', '-q', '--no-install-recommends', '--no-remove',
                      *_APT_LOCK, '-o', cache, 'ffmpeg'], timeout=1200)
            else:
                _offline_ffprobe()
        except Exception as e:
            raise RuntimeError(_plain_apt_error(e)) from e
    finally:
        _drop_apt_lists()
        shutil.rmtree(os.path.join(FFPROBE_DEBS_DIR, 'partial'), ignore_errors=True)
    if not ffprobe_present():
        raise RuntimeError('FFmpeg installed, but ffprobe is still missing.')
