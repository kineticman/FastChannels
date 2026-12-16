"""Who is watching what, coarsely: a per-source "someone is watching" flag.

A playback path that knows a stream is live (Plex's playlist proxy sees a reload
every few seconds) calls note_watching(); the scheduler asks is_watching() before
starting a source's scheduled scrape, for scrapers that set
hold_scrape_while_watching_minutes. One Redis key per source, expiring that many
minutes after the last sign of playback, so a stream that stops simply lets the
flag lapse.
"""
import logging
import os

logger = logging.getLogger(__name__)

_KEY = 'fastchannels:watching:{}'
_redis_client = None


def _redis():
    global _redis_client
    if _redis_client is None:
        try:
            import redis
            _redis_client = redis.from_url(os.environ.get('REDIS_URL', 'redis://localhost:6379/0'),
                                           socket_timeout=2, socket_connect_timeout=2)
        except Exception:
            return None
    return _redis_client


def note_watching(source_name: str, minutes: int) -> None:
    """Mark source_name as being watched for the next `minutes` minutes."""
    if minutes <= 0:
        return
    r = _redis()
    if r is None:
        return
    try:
        r.set(_KEY.format(source_name), '1', ex=int(minutes * 60))
    except Exception:
        pass


def is_watching(source_name: str) -> bool:
    r = _redis()
    if r is None:
        return False
    try:
        return bool(r.exists(_KEY.format(source_name)))
    except Exception:
        return False
