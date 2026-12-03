"""
Is an ah4c tuner free for the next bridge tune? (play_auto's fallover to
Built-in Capture, issue #115.)

ah4c answers a tune it has no tuner for with a 500 straight to the DVR, so the
choice has to be made before redirecting there. Its GET /api/status lists each
tuner's Active flag, with one catch: ah4c holds its tuner lock for the whole of a
tune (pre script included) and /api/status takes the same lock, so the call hangs
while any tune is in progress. For that case this keeps the last answer plus a
"claim" per tune recently sent to ah4c, in Redis so all web workers agree.

A claim is retired as soon as its tune shows up in the status reply's Readers
(by channel key), so it is never counted on top of the Active flag it caused.
"""
from __future__ import annotations

import json
import logging
import time
import uuid
from collections import Counter

import redis
import requests
from flask import current_app

logger = logging.getLogger(__name__)

_SNAPSHOT_KEY = 'fc:ah4c-routing:snapshot'
_CLAIMS_KEY = 'fc:ah4c-routing:claims'
_LOCK_KEY = 'fc:ah4c-routing:lock'

_STATUS_TIMEOUT = 1.5
# A claim this old whose tune never showed up in Readers is dropped once status
# answers again: no tune is holding the lock by then, so it failed or never came.
_CLAIM_SETTLE_SECONDS = 3
# How long a claim, and the last status answer, are trusted while status hangs.
_CLAIM_MAX_SECONDS = 60
_SNAPSHOT_MAX_SECONDS = 120


def claim_tuner(base: str, channel_key: str) -> bool:
    """True to send this tune to ah4c, claiming a tuner; False when every tuner
    is taken. Anything unknown (ah4c unreachable, no tuner list, Redis trouble)
    is True, which is what happens without the fallover."""
    try:
        r = redis.from_url(current_app.config['REDIS_URL'])
        with r.lock(_LOCK_KEY, timeout=10, blocking_timeout=5):
            return _claim(r, base, channel_key)
    except Exception:
        logger.warning('[ah4c-routing] tuner check failed; sending the tune to ah4c', exc_info=True)
        return True


def _claim(r, base: str, channel_key: str) -> bool:
    now = time.time()
    try:
        resp = requests.get(f'{base}/api/status', timeout=_STATUS_TIMEOUT)
        resp.raise_for_status()
        status = resp.json()
        tuners = status['Tuners']
        total, active = len(tuners), sum(1 for t in tuners if t['Active'])
        readers = Counter(x['Channel'] for x in status.get('Readers') or [])
        r.set(_SNAPSHOT_KEY,
              json.dumps({'base': base, 'total': total, 'active': active, 'readers': readers}),
              ex=_SNAPSHOT_MAX_SECONDS)
        r.zremrangebyscore(_CLAIMS_KEY, '-inf', now - _CLAIM_SETTLE_SECONDS)
        arrived = [m for m in r.zrange(_CLAIMS_KEY, 0, -1) if _arrived(m, readers)]
        if arrived:
            r.zrem(_CLAIMS_KEY, *arrived)
    except requests.ReadTimeout:
        # Connected but no answer: ah4c is in the middle of a tune.
        snapshot = json.loads(r.get(_SNAPSHOT_KEY) or '{}')
        if snapshot.get('base') != base:
            return True
        total, active = snapshot['total'], snapshot['active']
        readers = Counter(snapshot['readers'])
        r.zremrangebyscore(_CLAIMS_KEY, '-inf', now - _CLAIM_MAX_SECONDS)
    except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
        logger.debug('[ah4c-routing] no tuner status from ah4c: %s', exc)
        return True

    if not total:
        return True
    claims = [_parse(m) for m in r.zrange(_CLAIMS_KEY, 0, -1)]
    claimed = len(claims)
    logger.debug('[ah4c-routing] tuners=%d active=%d claimed=%d', total, active, claimed)
    if active + claimed >= total:
        return False
    # How many readers this channel must have before this claim's tune is in.
    need = readers[channel_key] + sum(1 for key, _ in claims if key == channel_key) + 1
    r.zadd(_CLAIMS_KEY, {f'{uuid.uuid4().hex}|{need}|{channel_key}': now})
    r.expire(_CLAIMS_KEY, _CLAIM_MAX_SECONDS)
    return True


def _parse(member: bytes) -> tuple[str, int]:
    _, need, channel_key = member.decode().split('|', 2)
    return channel_key, int(need)


def _arrived(member: bytes, readers: Counter) -> bool:
    channel_key, need = _parse(member)
    return readers[channel_key] >= need
