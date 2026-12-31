from __future__ import annotations

import hashlib
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Callable, TextIO


_CACHE_ROOT = Path(os.environ.get('FASTCHANNELS_XML_CACHE_DIR', '/data/cache/xml'))
_GLOBAL_XML_STALE = _CACHE_ROOT / '.xml-stale'
_LOCK_STALE_SECONDS = 600
# An artifact nobody has requested for this long is left out of the refresh
# pass and rebuilt on its next request instead (see artifact_usage).
ARTIFACT_IDLE_SECONDS = 7 * 86400
# ...and after this long it is deleted, usage marker included, so passes stop
# tracking it until a client requests it again (built on that request).
ARTIFACT_PURGE_SECONDS = 30 * 86400

# The /gracenote playlists were retired in 6.6.0 (#122): see
# gracenote_playlist_answer. _CLIENTS_DIR holds one empty file per client and
# playlist, whose mtime is when that client last fetched it.
_CLIENTS_DIR = _CACHE_ROOT / 'clients'
_SINGLE_PLAYLIST_MARKER = _CACHE_ROOT / '.single-playlist-since'
CLIENT_FETCH_SECONDS = 7 * 86400
GRACENOTE_CHANGEOVER_SECONDS = 3 * 86400

log = logging.getLogger(__name__)


def _ensure_cache_dir() -> None:
    _CACHE_ROOT.mkdir(parents=True, exist_ok=True)


def _cache_path(cache_key: str, ext: str = 'xml') -> Path:
    safe_key = ''.join(ch if ch.isalnum() or ch in ('-', '_') else '_' for ch in cache_key)
    return _CACHE_ROOT / f'{safe_key}.{ext}'


def _xml_stale_path(cache_key: str) -> Path:
    return _cache_path(cache_key, ext='xml.stale')


def _xml_lock_path(cache_key: str) -> Path:
    return _cache_path(cache_key, ext='xml.lock')


def _used_path(cache_key: str) -> Path:
    return _cache_path(cache_key, ext='used')


def _requested_path(cache_key: str) -> Path:
    return _cache_path(cache_key, ext='requested')


def _xml_tmp_glob(cache_key: str) -> list[Path]:
    """Return all orphaned temp files for this cache key."""
    path = _cache_path(cache_key, ext='xml')
    return list(path.parent.glob(path.name + '.*.tmp'))


def _touch(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


def get_or_build(cache_key: str, builder: Callable[[], str], ext: str = 'xml') -> str:
    """Return cached content, building and persisting it if missing.

    Multiple workers may build simultaneously on a cold cache — that's fine.
    The atomic tmp→rename write ensures clients never see a partial file.
    """
    _ensure_cache_dir()
    path = _cache_path(cache_key, ext)
    if path.exists():
        return path.read_text(encoding='utf-8')
    content = builder()
    fd, tmp_str = tempfile.mkstemp(dir=path.parent, prefix=path.name + '.', suffix='.tmp')
    tmp = Path(tmp_str)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fp:
            fp.write(content)
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return content


def get_or_build_xml(cache_key: str, builder: Callable[[], str]) -> str:
    return get_or_build(cache_key, builder, ext='xml')


def _xml_is_stale(cache_key: str, path: Path) -> bool:
    if not path.exists():
        return True
    file_mtime = path.stat().st_mtime
    key_stale = _xml_stale_path(cache_key)
    if key_stale.exists() and key_stale.stat().st_mtime >= file_mtime:
        return True
    return _GLOBAL_XML_STALE.exists() and _GLOBAL_XML_STALE.stat().st_mtime >= file_mtime


def _clear_xml_stale(cache_key: str) -> None:
    _xml_stale_path(cache_key).unlink(missing_ok=True)


def xml_artifact_path(cache_key: str) -> Path:
    return _cache_path(cache_key, ext='xml')


def artifact_path(cache_key: str, *, ext: str) -> Path:
    return _cache_path(cache_key, ext=ext)


def get_xml_artifact(cache_key: str) -> tuple[Path | None, bool]:
    """Return `(path, stale)` for the current XML artifact without rebuilding it."""
    _ensure_cache_dir()
    path = xml_artifact_path(cache_key)
    if not path.exists():
        return None, True
    return path, _xml_is_stale(cache_key, path)


def get_artifact(cache_key: str, *, ext: str) -> Path | None:
    _ensure_cache_dir()
    path = artifact_path(cache_key, ext=ext)
    if not path.exists():
        return None
    return path


def mark_xml_stale(cache_key: str | None = None) -> None:
    _ensure_cache_dir()
    if cache_key is None:
        _touch(_GLOBAL_XML_STALE)
    else:
        _touch(_xml_stale_path(cache_key))


def write_xml_artifact(cache_key: str, writer: Callable[[TextIO], None]) -> Path:
    _ensure_cache_dir()
    path = _cache_path(cache_key, ext='xml')
    fd, tmp_str = tempfile.mkstemp(dir=path.parent, prefix=path.name + '.', suffix='.tmp')
    tmp = Path(tmp_str)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fp:
            writer(fp)
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    _clear_xml_stale(cache_key)
    return path


def write_artifact(cache_key: str, writer: Callable[[TextIO], None], *, ext: str) -> Path:
    _ensure_cache_dir()
    path = _cache_path(cache_key, ext=ext)
    fd, tmp_str = tempfile.mkstemp(dir=path.parent, prefix=path.name + '.', suffix='.tmp')
    tmp = Path(tmp_str)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fp:
            writer(fp)
        tmp.replace(path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return path


def delete_xml_artifact(cache_key: str) -> int:
    removed = 0
    for path in (
        _cache_path(cache_key, ext='xml'),
        _cache_path(cache_key, ext='m3u'),
        _xml_stale_path(cache_key),
        _xml_lock_path(cache_key),
        _used_path(cache_key),
        _requested_path(cache_key),
    ):
        if path.exists():
            path.unlink(missing_ok=True)
            removed += 1
    return removed


def sweep_unused_artifacts(live_keys: set[str], *, min_age_seconds: int = 600,
                           since: float | None = None) -> tuple[int, int]:
    """Delete cached artifacts that no longer belong to any live output.

    `live_keys` is every cache key the artifact refresh just produced — anything
    else named `master*`/`feed-*` is left over from a deleted or disabled feed or
    a bridge method that's switched off, and its route no longer serves it.
    Files modified within `min_age_seconds` are kept so an on-demand write that
    races the refresh (e.g. a DVR import for a just-created feed) survives.
    `since` is when the caller read the feed list behind `live_keys`; the
    window counts back from then, so a feed created during a long refresh
    pass isn't swept before the next pass knows about it.
    Orphaned `.tmp` files from crashed writes are removed once past the lock
    staleness window. Returns `(files_removed, bytes_freed)`.
    """
    if not _CACHE_ROOT.is_dir():
        return 0, 0
    live_names: set[str] = set()
    for key in live_keys:
        for ext in ('xml', 'm3u', 'xml.stale', 'xml.lock', 'used'):
            live_names.add(_cache_path(key, ext=ext).name)
    now = time.time() if since is None else min(time.time(), since)
    _sweep_client_fetches(now)
    removed = freed = 0
    for path in _CACHE_ROOT.iterdir():
        name = path.name
        # Who still reads the retired /gracenote playlists.
        if name.endswith('.requested'):
            continue
        if not name.startswith(('master', 'feed-')) or name in live_names:
            continue
        try:
            st = path.stat()
        except OSError:
            continue
        if not path.is_file():
            continue
        max_age = _LOCK_STALE_SECONDS if name.endswith('.tmp') else min_age_seconds
        if now - st.st_mtime < max_age:
            continue
        try:
            path.unlink()
        except OSError:
            continue
        removed += 1
        freed += st.st_size
    return removed, freed


_gracenote_fetch_logged: dict[str, float] = {}


def note_gracenote_request(variant: str, slug: str | None, filtered: bool = False) -> None:
    """Record a client fetch of a retired /gracenote playlist, for the notice on
    the dashboard and the list in Settings. All filters of one main playlist
    share a marker. Never fails the request it is recording."""
    owner = f'feed-{slug}' if slug else 'master'
    key = '-'.join(p for p in (owner, variant, 'filtered' if filtered else '', 'gracenote-m3u') if p)
    now = time.time()
    try:
        _ensure_cache_dir()
        requested = _requested_path(key)
        try:
            last_request = requested.stat().st_mtime
        except OSError:
            last_request = 0
        if now - last_request > 60:
            _touch(requested)
    except OSError:
        return
    # About once a day per playlist (per worker process), for the Logs page.
    if now - _gracenote_fetch_logged.get(key, 0) > 86400:
        _gracenote_fetch_logged[key] = now
        log.info('[gracenote] retired Gracenote playlist fetched: %s (its channels are in the '
                 'main playlist; remove this source from the DVR)', gracenote_playlist_path(key) or key)


def _client_fetch_path(client: str, playlist: str) -> Path:
    digest = hashlib.sha256(f'{client}\n{playlist}'.encode('utf-8', 'replace')).hexdigest()[:32]
    return _CLIENTS_DIR / digest


def note_playlist_fetch(client: str, playlist: str) -> None:
    """Record that a client was served a playlist. Best effort."""
    path = _client_fetch_path(client, playlist)
    try:
        try:
            if time.time() - path.stat().st_mtime < 60:
                return
        except OSError:
            pass
        _touch(path)
    except OSError:
        pass


def gracenote_playlist_answer(client: str, playlists) -> str:
    """What a retired /gracenote URL serves this client. `playlists` are the
    ones that now carry its channels.

    'empty'  the client also reads one of those, so the DVR drops the old
             source's channels instead of showing each one twice. (An error
             would make it keep them.)
    'full'   it reads only this URL: serve the whole playlist, so nothing it
             has is lost.
    'wait'   too soon after the upgrade to tell: a DVR reads its sources once a
             day, and emptying this one before it has re-read the other would
             lose the channels until then. Answered with a 503, which leaves
             the DVR's channel list as it is.
    """
    now = time.time()
    for playlist in playlists:
        try:
            if now - _client_fetch_path(client, playlist).stat().st_mtime < CLIENT_FETCH_SECONDS:
                return 'empty'
        except OSError:
            continue
    try:
        since = _SINGLE_PLAYLIST_MARKER.stat().st_mtime
    except OSError:
        return 'full'
    return 'wait' if now - since < GRACENOTE_CHANGEOVER_SECONDS else 'full'


def _sweep_client_fetches(now: float) -> None:
    if not _CLIENTS_DIR.is_dir():
        return
    for path in _CLIENTS_DIR.iterdir():
        try:
            if now - path.stat().st_mtime > CLIENT_FETCH_SECONDS:
                path.unlink()
        except OSError:
            continue


def migrate_to_single_playlists(feed_slugs) -> bool:
    """Once, at the first boot of 6.6.0: make the cache fit one playlist per output.

    Until then '<output>-m3u' held only the channels without a Gracenote ID,
    '<output>-gracenote-m3u' the rest and '<output>-mixed-m3u' both. The old
    '-m3u' files must not be served under the new meaning: a DVR on the mixed
    URL would drop every Gracenote channel until its next daily read. So the
    mixed file takes the '-m3u' name, and a '-m3u' with no mixed file goes
    (the next request builds it). Usage markers go too, so the first request
    for each output builds it fresh rather than being served the old file.

    Leftover split files mean 6.5.x ran again (a downgrade), so they trigger it
    as well as the missing marker. Returns whether it did anything.
    """
    # Also with no cache folder yet (a new install): unmarked, its second boot
    # would take the playlists built meanwhile for 6.5.x ones.
    _ensure_cache_dir()
    # A feed can be called "sports-mixed": its own '-m3u' is not a mixed file.
    own = {f'feed-{slug}-m3u' for slug in feed_slugs}

    def split_file(path):
        return path.stem not in own and path.stem.endswith(('-mixed-m3u', '-gracenote-m3u'))

    playlists = [p for p in _CACHE_ROOT.glob('*-m3u.m3u') if p.name.startswith(('master', 'feed-'))]
    if _SINGLE_PLAYLIST_MARKER.exists() and not any(split_file(p) for p in playlists):
        return False

    mixed = {p.stem[:-len('-mixed-m3u')] + '-m3u': p for p in playlists
             if split_file(p) and p.stem.endswith('-mixed-m3u')}
    for path in playlists:
        # Single-source (combined), native and ADBTuner source playlists
        # already held every channel.
        whole = '-combined-' in path.stem or path.stem.endswith(('-native-m3u', '-adbtuner-source-m3u'))
        if not split_file(path) and not whole and path.stem not in mixed:
            path.unlink(missing_ok=True)
    for key, path in mixed.items():
        path.replace(_cache_path(key, 'm3u'))
    for path in _CACHE_ROOT.glob('*-gracenote-m3u.m3u'):
        if split_file(path):
            path.unlink(missing_ok=True)
    for path in _CACHE_ROOT.glob('*.used'):
        path.unlink(missing_ok=True)
    for path in _CACHE_ROOT.glob('feed-*-native*.requested'):
        path.unlink(missing_ok=True)
    mark_xml_stale()     # the guides lack the Gracenote channels' programmes
    _touch(_SINGLE_PLAYLIST_MARKER)
    if not playlists:    # a new install: nothing is moving over
        os.utime(_SINGLE_PLAYLIST_MARKER, (0, 0))
    return True


def note_artifact_request(cache_key: str) -> bool:
    """Record that a client just requested this artifact.

    The `.used` marker's mtime is the last request time. Returns True when the
    artifact had gone idle (not requested within ARTIFACT_IDLE_SECONDS) or had
    never been requested, so refresh passes have been skipping it and its file
    may be missing or out of date.
    """
    _ensure_cache_dir()
    marker = _used_path(cache_key)
    now = time.time()
    try:
        age = now - marker.stat().st_mtime
    except FileNotFoundError:
        # First request of a new output, or of one purged after
        # ARTIFACT_PURGE_SECONDS: refresh passes haven't been building it.
        _touch(marker)
        return True
    except OSError:
        return False
    # DVRs poll hourly; skip the write when the marker is already this fresh.
    if age > 60:
        try:
            os.utime(marker, (now, now))
        except OSError:
            pass
    return age > ARTIFACT_IDLE_SECONDS


# A retired Gracenote playlist: the part of its key between the master/feed
# prefix and '-gracenote-m3u', mapped to its URL below /m3u.
_GRACENOTE_PLAYLIST_SUFFIXES = {
    '': '/gracenote',
    'prismcast': '/prismcast/gracenote',
    'fc-player': '/fc-player/gracenote',
    'fc-player-ah4c': '/fc-player/ah4c/gracenote',
    'fc-player-adbtuner': '/fc-player/adbtuner/gracenote',
    'capture': '/capture/gracenote',
    'charon': '/charon/gracenote',
}


def gracenote_playlist_path(cache_key: str) -> str | None:
    """The URL path of a retired Gracenote playlist, or None.
    master-prismcast-gracenote-m3u → /m3u/prismcast/gracenote,
    feed-sports-gracenote-m3u → /feeds/sports/m3u/gracenote."""
    if not cache_key.endswith('-gracenote-m3u'):
        return None
    stem = cache_key[:-len('-gracenote-m3u')]
    if stem == 'master' or stem.startswith('master-'):
        part = stem[len('master-'):] if stem != 'master' else ''
        # See note_gracenote_request.
        filtered = part == 'filtered' or part.endswith('-filtered')
        if filtered:
            part = part[:-len('filtered')].rstrip('-')
        suffix = _GRACENOTE_PLAYLIST_SUFFIXES.get(part)
        return f'/m3u{suffix}{"?..." if filtered else ""}' if suffix else None
    if not stem.startswith('feed-'):
        return None
    stem = stem[len('feed-'):]
    # A slug can hold hyphens, so try the longest variant first.
    for part, suffix in sorted(_GRACENOTE_PLAYLIST_SUFFIXES.items(), key=lambda kv: -len(kv[0])):
        if part and stem.endswith('-' + part):
            return f'/feeds/{stem[:-len(part) - 1]}/m3u{suffix}'
    return f'/feeds/{stem}/m3u/gracenote'


def gracenote_playlist_requests(within: float = 30 * 86400) -> list[dict]:
    """The retired Gracenote playlists a client fetched in the last `within`
    seconds, newest first: [{'path', 'last_requested_at'}]. Only real client
    fetches count (the .requested marker)."""
    if not _CACHE_ROOT.is_dir():
        return []
    cutoff = time.time() - within
    rows = []
    for path in _CACHE_ROOT.glob('*-gracenote-m3u.requested'):
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime < cutoff:
            continue
        key = path.name[:-len('.requested')]
        rows.append({'path': gracenote_playlist_path(key) or key, 'last_requested_at': mtime})
    rows.sort(key=lambda r: -r['last_requested_at'])
    return rows


def artifact_usage(cache_key: str, *, now: float | None = None) -> str:
    """How a refresh pass should treat this artifact: 'active' (requested in
    ARTIFACT_IDLE_SECONDS: rebuild it), 'idle' (skip it), or 'unrequested'
    (no usage marker: a new output nobody has fetched yet, or one purged after
    ARTIFACT_PURGE_SECONDS; it is built on its first request instead).
    """
    marker = _used_path(cache_key)
    now = time.time() if now is None else now
    try:
        age = now - marker.stat().st_mtime
    except FileNotFoundError:
        return 'unrequested'
    except OSError:
        return 'active'
    return 'active' if age <= ARTIFACT_IDLE_SECONDS else 'idle'


def purge_idle_artifacts(cache_keys, *, now: float | None = None) -> tuple[int, int]:
    """Delete idle artifacts not requested in ARTIFACT_PURGE_SECONDS: the files
    and the usage markers. With no marker, refresh passes leave the output out
    (and out of their skip count) until a client requests it again, which
    builds it on request. Returns `(outputs_removed, bytes_freed)`.
    """
    now = time.time() if now is None else now
    removed = freed = 0
    for key in cache_keys:
        try:
            if now - _used_path(key).stat().st_mtime <= ARTIFACT_PURGE_SECONDS:
                continue
        except OSError:
            continue
        for ext in ('xml', 'm3u', 'xml.stale'):
            path = _cache_path(key, ext=ext)
            try:
                size = path.stat().st_size
                path.unlink()
            except OSError:
                continue
            freed += size
        _requested_path(key).unlink(missing_ok=True)
        _used_path(key).unlink(missing_ok=True)
        removed += 1
    return removed, freed


def ensure_xml_artifact(cache_key: str, writer: Callable[[TextIO], None], *, wait_if_locked: bool = True) -> Path:
    """Return the XML artifact path, rebuilding if missing or stale.

    Stale files remain serveable while another process refreshes the artifact.
    """
    _ensure_cache_dir()
    path = _cache_path(cache_key, ext='xml')
    if not _xml_is_stale(cache_key, path):
        return path

    lock = _xml_lock_path(cache_key)
    lock_fd = None

    def _clear_stale_lock_if_needed() -> None:
        if not lock.exists():
            return
        try:
            age = time.time() - lock.stat().st_mtime
        except OSError:
            return
        if age < _LOCK_STALE_SECONDS:
            return
        lock.unlink(missing_ok=True)
        for _stale_tmp in _xml_tmp_glob(cache_key):
            _stale_tmp.unlink(missing_ok=True)

    _clear_stale_lock_if_needed()
    try:
        lock_fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        _clear_stale_lock_if_needed()
        try:
            lock_fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            pass
    if lock_fd is None:
        if path.exists():
            return path
        if not wait_if_locked:
            raise
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if path.exists() and not _xml_is_stale(cache_key, path):
                return path
            time.sleep(0.05)
        if path.exists():
            return path
        raise TimeoutError(f'timed out waiting for XML artifact {cache_key}')

    try:
        return write_xml_artifact(cache_key, writer)
    finally:
        if lock_fd is not None:
            os.close(lock_fd)
        lock.unlink(missing_ok=True)


def invalidate_xml_cache(cache_key: str | None = None) -> int:
    # M3U files are intentionally NOT deleted here.  Deleting them causes a
    # gap between invalidation and the async refresh job completing, during
    # which every request returns a 503 "warming up".  Instead the old M3U
    # stays on disk and keeps being served until the refresh job atomically
    # overwrites it — the same stale-but-available behaviour XML uses.
    if cache_key is not None:
        mark_xml_stale(cache_key)
    else:
        mark_xml_stale()
    return 0
