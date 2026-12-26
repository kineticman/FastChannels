"""Hold a live session's manifest URL while a player is still asking for it.

A DASH player re-reads its manifest every few seconds. If it is handed another
session's manifest mid-play it rebuffers, or fails on a stale one. A pin keeps
the URL for as long as it is being asked for. It lives in Redis, so every web
worker sees it, it expires by itself and nothing is written to the database.
Without Redis there is simply no pin, and the scraper's own cache rules apply.
"""
from __future__ import annotations

import hashlib
import logging
import re
import time
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

# Idle this long and the pin is gone: playback has stopped.
PIN_SECONDS = 180
# A live manifest is republished every few seconds.
STALE_SECONDS = 30

_clients: dict = {}


def _redis():
    import redis
    from flask import current_app
    url = current_app.config['REDIS_URL']
    if url not in _clients:
        _clients[url] = redis.from_url(url, decode_responses=True,
                                       socket_timeout=1, socket_connect_timeout=1)
    return _clients[url]


def _key(source_name: str, cache_key: str) -> str:
    return f'fc:streampin:{source_name}:{cache_key}'


def _short(url: str) -> str:
    """Host and fingerprint, for telling sessions apart in a log. The full URL
    can carry session tokens."""
    return f'{urlsplit(url).netloc}#{hashlib.sha256(url.encode()).hexdigest()[:8]}'


def get(source_name: str, cache_key: str) -> str | None:
    """The pinned URL, if any. Asking for it keeps it pinned."""
    try:
        return _redis().getex(_key(source_name, cache_key), ex=PIN_SECONDS)
    except Exception as exc:  # noqa: BLE001
        logger.debug('[stream-pin] read failed: %s', exc)
        return None


def hold(source_name: str, cache_key: str, url: str) -> str:
    """Pin `url` and return the URL to serve. If another worker pinned one
    first, that one wins, so a player never sees two sessions."""
    try:
        r, key = _redis(), _key(source_name, cache_key)
        if not r.set(key, url, nx=True, ex=PIN_SECONDS):
            return r.get(key) or url
        logger.debug('[stream-pin] %s %s pinned %s', source_name, cache_key, _short(url))
    except Exception as exc:  # noqa: BLE001
        logger.debug('[stream-pin] write failed: %s', exc)
    return url


def drop(source_name: str, cache_key: str, url: str) -> None:
    """Unpin a URL that stopped loading, unless it was already replaced."""
    try:
        r, key = _redis(), _key(source_name, cache_key)
        if r.get(key) == url:
            r.delete(key)
            logger.debug('[stream-pin] %s %s dropped %s', source_name, cache_key, _short(url))
    except Exception as exc:  # noqa: BLE001
        logger.debug('[stream-pin] delete failed: %s', exc)


def once(name: str, seconds: int) -> bool:
    """True for the first caller in any `seconds`, across web workers. False
    without Redis, so a player's polling can't repeat the work unchecked."""
    try:
        return bool(_redis().set(f'fc:once:{name}', '1', nx=True, ex=seconds))
    except Exception as exc:  # noqa: BLE001
        logger.debug('[stream-pin] once failed: %s', exc)
        return False


def note_manifest(source_name: str, cache_key: str, url: str, mpd: str) -> None:
    """Debug log for a live manifest that still loads but has stopped being
    updated, which freezes a player without any request failing. At most one
    line a minute. Compares publishTime with the last one seen, so the host's
    clock doesn't matter."""
    head = mpd.partition('<Period')[0]
    published = re.search(r'\bpublishTime="([^"]+)"', head)
    if not published or 'type="dynamic"' not in head:
        return
    try:
        r, key = _redis(), f'fc:manifest:{source_name}:{cache_key}'
        stamp = f'{published.group(1)} {_short(url)}'
        seen, _, since = (r.get(key) or '').rpartition('|')
        if seen != stamp:
            r.set(key, f'{stamp}|{time.time()}', ex=PIN_SECONDS)
            return
        r.expire(key, PIN_SECONDS)
        age = time.time() - float(since)
        if age >= STALE_SECONDS and r.set(f'{key}:logged', '1', nx=True, ex=60):
            logger.debug('[stream-pin] %s %s manifest not updated for %ds (publishTime %s) %s',
                         source_name, cache_key, age, published.group(1), _short(url))
    except Exception as exc:  # noqa: BLE001
        logger.debug('[stream-pin] manifest check failed: %s', exc)


def clear(source_name: str) -> None:
    """Unpin everything for a source, e.g. when its sign-in is cleared."""
    try:
        r = _redis()
        for key in r.scan_iter(_key(source_name, '*')):
            r.delete(key)
    except Exception as exc:  # noqa: BLE001
        logger.warning('[stream-pin] could not clear %s pins: %s', source_name, exc)
