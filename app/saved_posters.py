"""
Saved posters — our own lasting copies of program images whose upstream links
don't last.

FreeCast re-imports some channels' guides every few hours. Each import uploads
the same artwork under new random filenames and the old ones 404, so the links
from a scrape are dead long before the next one. Copies are taken during the
scrape, while the links still work, and the program's poster_url becomes
/posters/saved/<sha256>.<ext>.

Unlike the proxy cache in routes/images.py, files outlive the program: Channels
DVR keeps the image link with each recording and loads it for as long as the
recording exists. Naming by content stores an unchanged image once, under one
link, however often upstream renames it.

Only for hosts that need it. Every other source's link goes out as it is.
"""
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import requests
from PIL import Image

logger = logging.getLogger(__name__)

SAVED_DIR = '/data/saved_posters'
URL_PREFIX = '/posters/saved/'
FILENAME_RE = re.compile(r'^[0-9a-f]{64}\.(jpg|png|gif|webp)$')

# source name -> link prefixes to save
_PREFIXES = {
    'freecast': ('https://d3e3bui7xn67l.cloudfront.net/cms_media/uploaded_files/epgs/thumbnails/',),
}

_INDEX = 'index.json'            # upstream link -> [filename, last seen]
_INDEX_KEEP = 14 * 24 * 3600
_FILE_KEEP = 365 * 24 * 3600     # since a scrape last used the image
_MAX_TOTAL = 500 * 1024 * 1024    # all saved images together
_IN_USE = 2 * 24 * 3600          # never evicted for space: the guide may still use it
_WORKERS = 6
_TIMEOUT = 10
_BUDGET = 90                     # seconds of downloading per scrape
_MAX_BYTES = 5 * 1024 * 1024
_EXT = {'JPEG': 'jpg', 'PNG': 'png', 'GIF': 'gif', 'WEBP': 'webp'}


def _write_atomic(path: str, data: bytes) -> None:
    fd, tmp = tempfile.mkstemp(dir=SAVED_DIR, prefix='.tmp-')
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(data)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _load_index() -> dict:
    try:
        with open(os.path.join(SAVED_DIR, _INDEX)) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _download(url: str, deadline: float) -> str | None:
    """Save the image at *url*; returns its filename, or None."""
    if time.monotonic() > deadline:
        return None
    try:
        r = requests.get(url, timeout=_TIMEOUT, headers={'User-Agent': 'FastChannels/1.0'})
        if not r.ok or len(r.content) > _MAX_BYTES:
            return None
        img = Image.open(io.BytesIO(r.content))
        ext = _EXT.get(img.format or '')
        img.verify()
        if not ext:
            return None
        name = f'{hashlib.sha256(r.content).hexdigest()}.{ext}'
        path = os.path.join(SAVED_DIR, name)
        if not os.path.exists(path):
            _write_atomic(path, r.content)
        return name
    except Exception as exc:
        logger.debug('[saved_posters] could not save %s: %s', url, exc)
        return None


def save_posters(source_name: str, programs: list) -> None:
    """Point *programs*' short-lived poster links at saved copies, in place.
    A link that can't be saved is left as it is. Never raises."""
    prefixes = _PREFIXES.get(source_name)
    if not prefixes:
        return
    try:
        urls = {p.poster_url for p in programs
                if p.poster_url and p.poster_url.startswith(prefixes)}
        if not urls:
            return
        os.makedirs(SAVED_DIR, exist_ok=True)
        now = time.time()
        index = _load_index()
        saved = {u: index[u][0] for u in urls
                 if u in index and os.path.exists(os.path.join(SAVED_DIR, index[u][0]))}
        todo = sorted(urls - saved.keys())
        deadline = time.monotonic() + _BUDGET
        with ThreadPoolExecutor(max_workers=_WORKERS) as pool:
            for url, name in zip(todo, pool.map(lambda u: _download(u, deadline), todo)):
                if name:
                    saved[url] = name

        for name in set(saved.values()):
            try:
                os.utime(os.path.join(SAVED_DIR, name))
            except OSError:
                pass
        index = {u: v for u, v in index.items() if now - v[1] < _INDEX_KEEP}
        index.update({u: [name, now] for u, name in saved.items()})
        _write_atomic(os.path.join(SAVED_DIR, _INDEX), json.dumps(index).encode())

        for p in programs:
            if p.poster_url in saved:
                p.poster_url = URL_PREFIX + saved[p.poster_url]
        logger.info('[%s] saved posters: %d links, %d downloaded, %d unavailable',
                    source_name, len(urls), sum(u in saved for u in todo), len(urls) - len(saved))
    except Exception:
        logger.exception('[%s] saving posters failed; upstream links kept', source_name)


def cleanup_saved_posters() -> int:
    """Delete images no scrape has used for a year, then the longest-unused ones
    until the rest fit in _MAX_TOTAL. Returns count removed."""
    now = time.time()
    files = []
    try:
        with os.scandir(SAVED_DIR) as entries:
            for e in entries:
                if e.name != _INDEX:
                    st = e.stat()
                    files.append((st.st_mtime, st.st_size, e.path))
    except OSError:
        return 0
    total = sum(size for _, size, _ in files)
    removed = 0
    for mtime, size, path in sorted(files):
        age = now - mtime
        if age < _FILE_KEEP and (total <= _MAX_TOTAL or age < _IN_USE):
            break
        try:
            os.unlink(path)
        except OSError:
            continue
        total -= size
        removed += 1
    if total > _MAX_TOTAL:
        logger.warning('[saved_posters] %d MB in use, over the %d MB limit; all of it used in the last %d days',
                       total >> 20, _MAX_TOTAL >> 20, _IN_USE // 86400)
    return removed
