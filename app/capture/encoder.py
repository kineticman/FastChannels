"""Which H.264 encoder capture uses (VA-API, NVENC or x264) and the GPU diagnostics
report behind the Bridge page's GPU check. Split out of daemon.py, which imports
from here; this module must not import daemon (it runs as __main__, so that would
load a second copy). Functions that report on the running pool take it as `pool`.
"""
from __future__ import annotations

import glob
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import deque
from types import SimpleNamespace

from . import (GPU_BITRATE_FACTOR, HOME_DIR, QUALITY_PRESETS, WSL_ADAPTER_VAR, WSL_MESA_MIN_MAJOR,
               deb_arch, docker_desktop_vm, gpu_choices, gpu_signs, no_gpu_reason, nvidia_env,
               nvidia_cuda_registered, nvidia_driver_version, nvidia_lib_paths, nvidia_libs,
               nvidia_present, read_gpu_last_good,
               render_node, write_gpu_last_good, wsl_gpu, wsl_libs_present,
               wsl_vaapi_env)
from . import installer
from .proc import RUN_DIR, _base_env

logger = logging.getLogger('app.capture')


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
                 record: bool = True, bench: bool = False, timeout: int = 30) -> tuple[bool, str]:
    """Test-encode a few frames as the capture user. (ok, ffmpeg's stderr).
    bench: have FFmpeg print its own CPU time (see _cpu_seconds)."""
    cmd = ['ffmpeg', '-hide_banner', '-loglevel', 'verbose' if record else 'info', '-nostdin',
           *(['-benchmark'] if bench else []),
           '-f', 'lavfi', '-i', f'testsrc2=size=1280x720:rate={rate}', '-frames:v', str(frames),
           *video_args, '-f', 'null', '-']
    try:
        proc = subprocess.run(cmd, env={**_base_env(HOME_DIR), **(extra_env or {})},
                              user=uid, group=gid, extra_groups=groups,
                              capture_output=True, text=True, timeout=timeout)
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
        ok, err = _try_encoder(uid, gid, gids, args, extra_env=wsl_vaapi_env())
        if ok:
            driver = _driver_name(err)
            logger.info('[capture] GPU encoding on Windows GPU via D3D12 (%s, %s colour conversion)',
                        driver or 'Mesa d3d12', upload.upper())
            return {'kind': 'vaapi', 'device': device, 'gid': gids[0], 'gids': gids,
                    'low_power': False, 'upload': upload, 'env': wsl_vaapi_env(),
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


# Speed test length: 180 frames (3 s) let a fixed startup cost (CUDA through WSL,
# say) show as a slow encoder; 600 frames was within 2% of the steady rate on an N95.
BENCH_FRAMES = 600


def _cpu_seconds(stderr: str) -> float | None:
    """CPU time FFmpeg reports for itself with -benchmark (user + system). Per process,
    so tuners playing at the same time don't count against it."""
    m = re.search(r'bench: utime=([\d.]+)s stime=([\d.]+)s', stderr or '')
    return float(m[1]) + float(m[2]) if m else None


def _bench(uid: int, gid: int, groups: list[int], args: list[str],
           env: dict | None = None) -> tuple[float, float | None]:
    """(x real time, CPU seconds used) for BENCH_FRAMES of 720p60 through this encoder."""
    ok, err = _try_encoder(uid, gid, groups, args, env, frames=BENCH_FRAMES, rate=60,
                           record=False, bench=True, timeout=90)
    return (_speed(err), _cpu_seconds(err)) if ok else (0.0, None)


def _cores() -> float:
    """Cores this container may use: the cgroup limit if there is one."""
    cpu_max = _read('/sys/fs/cgroup/cpu.max').split()
    n = float(os.cpu_count() or 1)
    if len(cpu_max) == 2 and cpu_max[0].isdigit():
        n = min(n, int(cpu_max[0]) / int(cpu_max[1]))
    return n


def _cpu_per_tuner_fact(uid: int, gid: int, used: list[tuple[str, float | None]]) -> dict | None:
    """'CPU per tuner': cores each encoder keeps busy while one tuner plays 720p60,
    which is the GPU's real benefit; a fast CPU can beat it on raw speed. The test
    pattern's own cost is taken off (it is about a third of the GPU figure), since
    a real capture's x11grab input is the same whichever encoder runs."""
    used = [(name, cpu) for name, cpu in used if cpu is not None]
    if not used:
        return None
    _, pattern = _bench(uid, gid, [], ['-vf', 'format=bgr0'])
    seconds = BENCH_FRAMES / 60
    cores = _cores()
    parts = []
    for name, cpu in used:
        per = max(0.0, cpu - (pattern or 0.0)) / seconds
        parts.append(f'{name} {per:.2f} cores ({per * 100 / cores:.0f}%)')
    return _fact('CPU per tuner', 'info', ' · '.join(parts) + ' — at 720p60, encoding only')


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
    # Page channels' button presses name the button ("Unmute audio"): not GPU news.
    skip = (' pressed "', 'page already past', 'button on the page', 'still showing after')
    found = deque(maxlen=limit)     # [message without its timestamp, latest line, count]
    try:
        with open(LOG_PATH, encoding='utf-8', errors='replace') as fp:
            for line in fp:
                low = line.lower()
                if ('[capture' in low and '] $ ' not in low and any(w in low for w in words)
                        and not any(x in low for x in skip)):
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
                              env={**_base_env(HOME_DIR), **(wsl_vaapi_env() if on_wsl else {})},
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


def _diagnose_cpu_only(uid: int, gid: int, reason: str, pool) -> dict:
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
    with pool.lock:
        pool_error, tuner_states = pool.pool_error, [t.state for t in pool.tuners]
        playing = sum(1 for x in pool.sessions.values() if x.state in ('tuning', 'live'))
    trace = []
    if pool_error:
        facts.append(_fact('Tuners', 'fail', f"couldn't start: {pool_error}"))
        trace.append({'test': 'PulseAudio log', 'ok': False, 'show': True,
                      'output': '\n'.join(_pulse_log(20)) or '(PulseAudio wrote nothing)'})
    else:
        facts.append(_fact('Tuners', 'ok' if tuner_states else 'info',
                           ', '.join(tuner_states) or 'none running (Built-in Capture is off or still starting)'))
    speed, cpu = _bench(uid, gid, [], _session_test_args({'kind': 'x264'}))
    if speed:
        note = f' (measured with {playing} playing, so it reads low)' if playing else ''
        facts.append(_fact('Speed: CPU', 'info', f'{speed:.1f}x real time at 720p60 (x264){note}'))
    per_tuner = _cpu_per_tuner_fact(uid, gid, [('x264', cpu)])
    if per_tuner:
        facts.append(per_tuner)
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


def diagnose_gpu(uid: int, gid: int, pool) -> dict:
    """Everything needed to answer "why isn't my GPU used": what reached the container,
    what's installed, every test encode with FFmpeg's own output, and a speed test.
    Reruns the same detection a pool start does, but never changes the encoder in use."""
    global _trace
    from . import gpu_info, read_config
    if no_gpu_reason():
        return _diagnose_cpu_only(uid, gid, no_gpu_reason(), pool)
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
        if on_wsl:
            adapter = wsl_vaapi_env().get(WSL_ADAPTER_VAR)
            facts.append(_fact('GPU choice', 'info',
                               f'{WSL_ADAPTER_VAR}={adapter} (the vainfo line shows the GPU it matched)' if adapter
                               else 'the first GPU Windows lists (see the vainfo line); '
                                    f'set {WSL_ADAPTER_VAR} to pick another'))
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
    with pool.lock:
        pool_error, tuner_states = pool.pool_error, [t.state for t in pool.tuners]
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
    with pool.lock:
        playing = sum(1 for x in pool.sessions.values() if x.state in ('tuning', 'live'))
    note = f' (measured with {playing} channel{"s" if playing != 1 else ""} playing, so it reads low)' if playing else ''
    speeds, used = [], []
    speed, cpu = _bench(uid, gid, [], _session_test_args({'kind': 'x264'}))
    if speed:
        speeds.append(_fact('Speed: CPU', 'info', f'{speed:.1f}x real time at 720p60 (x264){note}'))
        used.append(('x264', cpu))
    gpu_args = _bench_gpu_args(enc)
    if gpu_args:
        args, env, groups = gpu_args
        speed, cpu = _bench(uid, gid, groups, args, env)
        if speed:
            gpu_name = enc.get('driver') or enc['kind']
            speeds.append(_fact('Speed: GPU', 'info', f'{speed:.1f}x real time at 720p60 ({gpu_name}){note}'))
            used.append(('GPU', cpu))
    per_tuner = _cpu_per_tuner_fact(uid, gid, used)
    if per_tuner:
        speeds.append(per_tuner)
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
    libs = nvidia_libs() + (['libcuda.so.1'] if nvidia_cuda_registered() else [])
    env = os.environ.get
    visible = env('NVIDIA_VISIBLE_DEVICES') or 'unset'
    # Docker's CDI path and Docker Desktop set 'void' after passing the GPU in
    # themselves (forum #4288, #4490): say so, or it reads as the cause.
    if visible == 'void' and nv:
        visible += ' (normal: set by the NVIDIA runtime once it has passed the GPU in)'
    out = [_fact('NVIDIA', 'ok' if nv else 'info',
                 ('detected' if nv else 'not detected')
                 + f' · /dev/nvidiactl {"present" if os.path.exists("/dev/nvidiactl") else "missing"}'
                 + f' · libraries: {", ".join(libs) or "none"}'
                 + f' · NVIDIA_VISIBLE_DEVICES={visible}'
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
        else:
            # nvidia-smi isn't always passed in (forum #4490); the driver version is
            # what installing a missing encode library on the host has to match.
            version = nvidia_driver_version()
            if version:
                out.append(_fact('NVIDIA driver', 'info', f'{version} (nvidia-smi not available in the container)'))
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
        elif (not on_wsl and os.path.exists('/dev/nvidiactl')
              and 'libnvidia-encode.so.1' not in nvidia_libs() and not nvidia_lib_paths()):
            # Forum #4490: the runtime passed the GPU in but had no encode library to
            # mount, because the host driver install left it out (Ubuntu server/headless).
            version = nvidia_driver_version()
            add('NVIDIA: the host has no encode library',
                ['The GPU reached the container, but the NVIDIA runtime can only pass in libraries that are installed '
                 'on the host, and libnvidia-encode is not'
                 + (f' (driver {version})' if version else '') + '. Ubuntu server and headless driver installs '
                 'often leave it out.',
                 'On an Ubuntu host, this installs the one matching your driver (if apt offers to remove any '
                 'nvidia package, answer no and post the output). Other systems: install the NVIDIA encode '
                 'library (NVENC) for your driver version.',
                 'Then reboot the host and recreate the FastChannels container.'],
                'B=$(nvidia-smi --query-gpu=driver_version --format=csv,noheader | cut -d. -f1); '
                'S=$(dpkg -l | grep -q "nvidia-.*-$B-server" && echo -server); '
                'sudo apt install libnvidia-encode-$B$S libnvidia-compute-$B$S')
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


def _video_encoder_args(t, enc: dict) -> tuple[list[str], list[str]]:
    """(global args before the inputs, video output args) for this tuner's preset
    (t: a daemon Tuner; only its fps, kbps and height are read)."""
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
