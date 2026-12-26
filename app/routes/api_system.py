import logging
import os as _os
import time as _time

logger = logging.getLogger(__name__)

_APP_START = _time.time()
from flask import Blueprint, jsonify, request
from ..extensions import db
from ..models import Source, Channel, Program
from ..channel_tags import event_filter_clause, event_sport_clause
from .. import folded_sources
try:
    from croniter import croniter as _croniter
except ImportError:
    _croniter = None
from .tasks import (
    trigger_tvtv_cache_refresh,
)
from .. import logfile

system_bp = Blueprint('api_system', __name__)

_localnow_city_scraper: dict = {}  # {'scraper': LocalNowScraper, 'expires': float}


def _read_int(path: str) -> int | None:
    try:
        with open(path, 'r', encoding='utf-8') as fp:
            raw = fp.read().strip()
    except OSError:
        return None
    if not raw or raw == 'max':
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _memory_stats() -> dict:
    # Container/cgroup memory (works for Docker and most modern runtimes).
    cgroup_current = (
        _read_int('/sys/fs/cgroup/memory.current')
        or _read_int('/sys/fs/cgroup/memory/memory.usage_in_bytes')
    )
    cgroup_limit = (
        _read_int('/sys/fs/cgroup/memory.max')
        or _read_int('/sys/fs/cgroup/memory/memory.limit_in_bytes')
    )

    rss_bytes = None
    vm_size_bytes = None
    swap_bytes = None
    try:
        with open('/proc/self/status', 'r', encoding='utf-8') as fp:
            for line in fp:
                if line.startswith('VmRSS:'):
                    rss_bytes = int(line.split()[1]) * 1024
                elif line.startswith('VmSize:'):
                    vm_size_bytes = int(line.split()[1]) * 1024
                elif line.startswith('VmSwap:'):
                    swap_bytes = int(line.split()[1]) * 1024
    except OSError:
        pass

    mem_available = None
    mem_total = None
    anon_bytes = None
    file_bytes = None
    try:
        with open('/proc/meminfo', 'r', encoding='utf-8') as fp:
            for line in fp:
                if line.startswith('MemAvailable:'):
                    mem_available = int(line.split()[1]) * 1024
                elif line.startswith('MemTotal:'):
                    mem_total = int(line.split()[1]) * 1024
    except OSError:
        pass

    for stat_path in ('/sys/fs/cgroup/memory.stat', '/sys/fs/cgroup/memory/memory.stat'):
        try:
            with open(stat_path, 'r', encoding='utf-8') as fp:
                for line in fp:
                    if line.startswith('anon '):
                        anon_bytes = int(line.split()[1])
                    elif line.startswith('file '):
                        file_bytes = int(line.split()[1])
            break
        except OSError:
            continue

    percent = None
    if cgroup_current and cgroup_limit and cgroup_limit > 0:
        percent = round((cgroup_current / cgroup_limit) * 100, 1)

    return {
        'container_bytes': cgroup_current,
        'container_limit_bytes': cgroup_limit,
        'container_percent': percent,
        'container_anon_bytes': anon_bytes,
        'container_file_cache_bytes': file_bytes,
        'process_rss_bytes': rss_bytes,
        'process_vmsize_bytes': vm_size_bytes,
        'process_swap_bytes': swap_bytes,
        'host_mem_available_bytes': mem_available,
        'host_mem_total_bytes': mem_total,
    }


def _cpu_stats() -> dict:
    loadavg = None
    try:
        with open('/proc/loadavg', 'r', encoding='utf-8') as fp:
            parts = fp.read().strip().split()
        if len(parts) >= 3:
            loadavg = [float(parts[0]), float(parts[1]), float(parts[2])]
    except (OSError, ValueError):
        pass

    cpu_count = _os.cpu_count()

    proc_cpu_seconds = None
    try:
        clk_tck = _os.sysconf(_os.sysconf_names['SC_CLK_TCK'])
        with open('/proc/self/stat', 'r', encoding='utf-8') as fp:
            parts = fp.read().split()
        if len(parts) >= 15:
            utime = int(parts[13])
            stime = int(parts[14])
            proc_cpu_seconds = round((utime + stime) / clk_tck, 2)
    except (OSError, ValueError, KeyError):
        pass

    return {
        'loadavg': loadavg,
        'cpu_count': cpu_count,
        'process_cpu_seconds': proc_cpu_seconds,
    }


def _process_stats() -> dict:
    def _proc_fields(pid: int) -> dict | None:
        status_path = f'/proc/{pid}/status'
        try:
            fields = {}
            with open(status_path, 'r', encoding='utf-8') as fp:
                for line in fp:
                    if line.startswith('PPid:'):
                        fields['ppid'] = int(line.split()[1])
                    elif line.startswith('VmRSS:'):
                        fields['rss_bytes'] = int(line.split()[1]) * 1024
            return fields
        except (OSError, ValueError):
            return None

    master_pid = _os.getppid()
    web_worker_rss = []
    bg_worker_rss = []

    for entry in _os.listdir('/proc'):
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            with open(f'/proc/{pid}/cmdline', 'rb') as fp:
                cmdline = fp.read().replace(b'\x00', b' ').decode('utf-8', errors='ignore').strip()
        except OSError:
            continue
        if not cmdline:
            continue

        fields = _proc_fields(pid)
        if not fields or fields.get('rss_bytes') is None:
            continue

        # Web workers are the gunicorn master's children (this request runs in one,
        # so getppid() is the master). Don't match the app spec: it changed from
        # app:create_app() to wsgi:app once and silently zeroed this count.
        if 'gunicorn' in cmdline and fields.get('ppid') == master_pid:
            web_worker_rss.append(fields['rss_bytes'])
        elif 'python -m app.worker' in cmdline:
            bg_worker_rss.append(fields['rss_bytes'])

    web_avg = int(sum(web_worker_rss) / len(web_worker_rss)) if web_worker_rss else None
    bg_avg = int(sum(bg_worker_rss) / len(bg_worker_rss)) if bg_worker_rss else None

    return {
        'web_worker_count': len(web_worker_rss),
        'web_worker_rss_avg_bytes': web_avg,
        'background_worker_count': len(bg_worker_rss),
        'background_worker_rss_avg_bytes': bg_avg,
    }


@system_bp.route('/stations/<station_id>/now-playing', methods=['GET'])
def station_now_playing(station_id):
    """
    Return now/next program for a Gracenote/TMS stationId from the guide cache
    (app/guide_cache.py), fetched live when the cache does not cover it.
    Used by the Gracenote Suggestions helper to let users verify that a
    suggested stationId actually matches what their channel is broadcasting.
    """
    from ..tvtv_lookup import lookup_now_playing
    # ?channel=<id>: also compare the station's coming airings with that
    # channel's own (the guide picker's "same schedule" check).
    channel = None
    if channel_id := request.args.get('channel', type=int):
        channel = db.session.get(Channel, channel_id)
    result = lookup_now_playing(str(station_id).strip(), channel)
    if not result.get('found') and result.get('error') == 'not_in_index':
        return jsonify(result), 404
    return jsonify(result)


@system_bp.route('/tvtv/cache/refresh', methods=['POST'])
def tvtv_cache_refresh():
    """Queue an immediate refresh of the Gracenote guide cache (historical route name)."""
    status = trigger_tvtv_cache_refresh()
    messages = {
        'queued':   'Refresh queued.',
        'active':   'Refresh is already queued or running.',
        'deferred': 'Refresh deferred: a scraper job is active. Try again once it finishes.',
    }
    return jsonify({
        'status': status,
        'job_id': 'tvtv-cache-refresh',
        'message': messages.get(status, ''),
    }), 202


@system_bp.route('/logs')
def get_logs():
    n = request.args.get('n', 2500, type=int)
    lines = logfile.tail(n)
    return jsonify({'lines': lines})


@system_bp.route('/stats')
def stats():
    q = Channel.query.join(Source).filter(
        Channel.is_active == True,
        Channel.is_enabled == True,
        Source.is_enabled == True,
    )
    if sources := request.args.getlist('source'):
        q = q.filter(folded_sources.source_clause(sources))
    if excluded_sources := request.args.getlist('exclude_source'):
        q = q.filter(folded_sources.exclude_clause(excluded_sources))
    if categories := request.args.getlist('category'):
        q = q.filter(Channel.category.in_(categories))
    if excluded_categories := request.args.getlist('exclude_category'):
        q = q.filter(db.or_(Channel.category == None,
                            Channel.category.notin_(excluded_categories)))
    if languages := request.args.getlist('language'):
        q = q.filter(Channel.language.in_(languages))
    if countries := request.args.getlist('country'):
        q = q.filter(Channel.country.in_(countries))
    if (sport_clause := event_sport_clause(request.args.getlist('sport'))) is not None:
        q = q.filter(sport_clause)
    if gracenote := request.args.get('gracenote'):
        if gracenote == 'has':
            q = q.filter(Channel.gracenote_id != None, Channel.gracenote_id != '')
        elif gracenote == 'missing':
            q = q.filter((Channel.gracenote_id == None) | (Channel.gracenote_id == ''))
    if (event_clause := event_filter_clause(request.args.get('event'))) is not None:
        q = q.filter(event_clause)
    from ..generators.m3u import channel_type_clause
    if (type_clause := channel_type_clause(request.args.get('channel_type'))) is not None:
        q = q.filter(type_clause)
    cat_rows = db.session.query(Channel.category, db.func.count(Channel.id))\
        .filter(Channel.is_active == True).group_by(Channel.category)\
        .order_by(db.func.count(Channel.id).desc()).all()
    return jsonify({
        'total_channels': q.count(),
        'total_sources':  Source.query.filter_by(is_enabled=True).count(),
        'categories':     [{'name': c or 'Uncategorized', 'count': n} for c, n in cat_rows],
    })


_disk_stats_cache: dict = {}


def _du_bytes(path: str, one_filesystem: bool = False) -> int | None:
    """Apparent size of a tree via du (~1s for the whole container), or None."""
    import subprocess
    if not _os.path.exists(path):
        return None
    cmd = ['du', '-sb'] + (['-x'] if one_filesystem else []) + [path]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=60).stdout
        return int(out.split()[0])
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return None


def _container_uptime_seconds() -> int:
    """Seconds since PID 1 (the container's gunicorn master) started. _APP_START is
    per web worker, and workers are recycled every 250 requests."""
    try:
        clk_tck = _os.sysconf(_os.sysconf_names['SC_CLK_TCK'])
        with open('/proc/uptime', 'r', encoding='utf-8') as fp:
            host_uptime = float(fp.read().split()[0])
        with open('/proc/1/stat', 'r', encoding='utf-8') as fp:
            # comm (field 2) may contain spaces; fields after ')' start at state (3).
            after_comm = fp.read().rsplit(')', 1)[1].split()
        started = int(after_comm[19]) / clk_tck   # field 22: starttime
        return max(0, int(host_uptime - started))
    except (OSError, ValueError, IndexError, KeyError):
        return int(_time.time() - _APP_START)


def _disk_stats() -> dict:
    """Container filesystem vs the /data volume. Cached 10 min: the image doesn't
    change while running and du walks ~100k files."""
    now = _time.time()
    if _disk_stats_cache.get('expires', 0) > now:
        return _disk_stats_cache['data']
    import shutil
    import sysconfig
    data = {
        # -x keeps du on the container's own (overlay) filesystem, so /data and
        # any other mounts are left out: image files plus the writable layer.
        'container_bytes': _du_bytes('/', one_filesystem=True),
        'camoufox_bytes':  _du_bytes('/root/.cache/camoufox'),
        'chromium_bytes':  _du_bytes('/root/.cache/ms-playwright'),
        'python_bytes':    _du_bytes(sysconfig.get_paths()['purelib']),
        'data_bytes':      _du_bytes('/data'),
        # Built-in Capture add-on: Chrome lives in the container layer, its
        # profiles and download cache on /data. None when not installed.
        'capture_chrome_bytes': _du_bytes('/opt/google/chrome'),
        'capture_data_bytes':   _du_bytes('/data/addons/capture'),
    }
    try:
        usage = shutil.disk_usage('/data')
        data['data_disk_free_bytes'] = usage.free
        data['data_disk_total_bytes'] = usage.total
    except OSError:
        pass
    _disk_stats_cache.update(data=data, expires=now + 600)
    return data


@system_bp.route('/system-stats')
def system_stats():
    # ── Database ──────────────────────────────────────────────────────────
    _DB_FILES = [
        '/data/fastchannels.db',
        '/data/fastchannels.db-shm',
        '/data/fastchannels.db-wal',
    ]
    db_size = sum(_os.path.getsize(f) for f in _DB_FILES if _os.path.exists(f))

    channels_total   = Channel.query.count()
    channels_active  = Channel.query.filter_by(is_active=True, is_enabled=True).count()
    channels_drm     = Channel.query.filter(Channel.disable_reason.like('DRM%')).count()
    channels_bridge  = Channel.query.filter(Channel.requires_drm_bridge.is_(True)).count()
    channels_dead    = Channel.query.filter_by(disable_reason='Dead').count()
    channels_vod     = Channel.query.filter_by(disable_reason='VOD').count()
    sources_enabled  = Source.query.filter_by(is_enabled=True).count()
    sources_total    = Source.query.count()
    programs_total   = Program.query.count()

    # ── Image cache ───────────────────────────────────────────────────────
    def _dir_stats(d):
        if not _os.path.exists(d):
            return 0, 0
        files = [f for f in _os.listdir(d) if not f.endswith('.ct') and not f.endswith('.url')]
        size  = sum(_os.path.getsize(_os.path.join(d, f)) for f in files)
        return len(files), size

    logo_count,   logo_bytes   = _dir_stats('/data/logo_cache/logos')
    poster_count, poster_bytes = _dir_stats('/data/logo_cache/posters')

    # ── Uptime ────────────────────────────────────────────────────────────
    uptime_seconds = _container_uptime_seconds()

    from ..lite import ui_context
    return jsonify({
        'uptime_seconds': uptime_seconds,
        'show_drm': ui_context()['show_drm'],
        'db': {
            'size_bytes':       db_size,
            'channels_total':   channels_total,
            'channels_active':  channels_active,
            'channels_drm':     channels_drm,
            'channels_bridge_only': channels_bridge,
            'channels_dead':    channels_dead,
            'channels_vod':     channels_vod,
            'sources_enabled':  sources_enabled,
            'sources_total':    sources_total,
            'programs_total':   programs_total,
        },
        'image_cache': {
            'logos_count':    logo_count,
            'logos_bytes':    logo_bytes,
            'posters_count':  poster_count,
            'posters_bytes':  poster_bytes,
            'logo_expiry':    'url-change',
            'poster_ttl_days': 4,
        },
        'processes': _process_stats(),
        'disk': _disk_stats(),
        'cpu': _cpu_stats(),
        'memory': _memory_stats(),
        'capture': _capture_stats(),
    })


def _capture_stats() -> dict | None:
    """Built-in Capture add-on, when installed: tuner states, real memory (PSS of
    everything running as the capture user), and settings that change both."""
    from .. import capture
    if capture.read_status().get('state') != 'installed':
        return None
    code, health = capture.daemon_request('GET', '/health', timeout=3)
    if code != 200:
        return {'running': False}
    states = {}
    for t in health.get('tuners') or []:
        states[t.get('state')] = states.get(t.get('state'), 0) + 1
    cfg = health.get('config') or {}
    enc = health.get('encoder') or {}
    driver = enc.get('driver') or ''
    vendor = next((v for k, v in (('intel', 'Intel'), ('amd', 'AMD'), ('radeon', 'AMD'), ('nvidia', 'NVIDIA'))
                   if k in driver.lower()), '')
    return {
        'running': True,
        'enabled': bool(cfg.get('enabled')),
        'tuners': states,
        'max_tuners': cfg.get('max_tuners'),
        'quality': cfg.get('quality'),
        'keep_warm': cfg.get('keep_warm', True),
        'encoder': (f'GPU ({vendor})' if vendor else 'GPU') if enc.get('kind') in ('vaapi', 'nvenc') else 'CPU',
        'memory_bytes': (health.get('memory') or {}).get('bytes'),
    }


@system_bp.route('/localnow/cities')
def localnow_cities():
    """Search Local Now cities/markets by name. Returns [{label, dma, market}]."""
    q = request.args.get('q', '').strip()
    if len(q) < 2:
        return jsonify([])
    try:
        from ..scrapers.localnow import LocalNowScraper
        now = _time.time()
        cached = _localnow_city_scraper.get('scraper')
        if not cached or _localnow_city_scraper.get('expires', 0) < now:
            s = LocalNowScraper()
            s._ensure_runtime_bootstrapped()
            _localnow_city_scraper['scraper'] = s
            _localnow_city_scraper['expires'] = now + 3600
        else:
            s = cached
        return jsonify(s.search_cities(q))
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500
