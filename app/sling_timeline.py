"""Joins Sling's consecutive DASH blocks into one continuous live stream.

Sling cuts a channel into blocks (one per show, 24 minutes to a few hours) and each block's
manifest starts its timeline again at zero, up to 15 s before that block has any video. A player
can't refresh across that, so every block change used to be a full restart: seconds of stopped
picture, then playback right at the live edge, rebuffering (11 h soak, 2026-12-26).

The video itself is not cut. Compared on 8 channels 2026-12-26, a new block has the same segment
folder, the same key, and numbering and media time that carry on exactly where the last block
stopped. So keep the timeline of the first block served: write its start time, segment number and
media time into each later block that provably continues it. A player then sees nothing happen.

A block that doesn't line up (the encoder restarted, a different ladder or key) starts a new
timeline, and the block-boundary swap/retune in fc_player_bridge handles it as before.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

_STATE_KEY = 'sling:timeline:'
# Refreshed by every manifest poll (~2 s), so it lasts as long as somebody is playing.
_STATE_TTL_S = 300
_MAX_DRIFT_S = 0.05
# After an encoder restart Sling starts the new period's media time at zero, but the encoder's
# clock is about 4 s behind the manifest's, and the next block's media time shows it (4.02 s on
# HGTV 2026-12-27). Same folder, key and segment numbers, so it is still one stream.
_MAX_RESTART_DRIFT_S = 6

_PERIOD_RE = re.compile(r'<Period\b[^>]*>.*?</Period>', re.DOTALL)
_TEMPLATE_RE = re.compile(r'<SegmentTemplate\b[^>]*>')
_AST_RE = re.compile(r'(<MPD\b[^>]*\bavailabilityStartTime=")([^"]+)(")')


def _attr(tag: str, name: str) -> str | None:
    m = re.search(rf'\s{name}="([^"]*)"', tag)
    return m.group(1) if m else None


def _set_attr(tag: str, name: str, value) -> str:
    return re.sub(rf'(\s{name}=")[^"]*(")', lambda m: f'{m.group(1)}{value}{m.group(2)}', tag, count=1)


def _seconds(value: str | None) -> float:
    m = re.fullmatch(r'PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?', value or '')
    if not m:
        raise ValueError(f'unexpected duration {value!r}')
    return int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + float(m.group(3) or 0)


def _iso(seconds: float) -> str:
    return f'PT{seconds:.6f}S'


def _epoch(value: str) -> float:
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def _describe(period: str) -> dict:
    """What identifies a period's media, and where its timeline starts."""
    head = period[:period.index('>') + 1]
    return {
        'id': _attr(head, 'id'),
        'start': _seconds(_attr(head, 'start')),
        'base': re.search(r'<BaseURL[^>]*>([^<]+)</BaseURL>', period).group(1).split('/', 3)[3].strip('/'),
        'kids': sorted(set(k.lower() for k in re.findall(r'default_KID="([^"]+)"', period))),
        'reps': re.findall(r'<Representation\b[^>]*?\sid="([^"]+)"', period),
        'templates': [{
            'same': [_attr(t, n) for n in ('timescale', 'duration', 'media', 'initialization')],
            'timescale': int(_attr(t, 'timescale') or 1),
            'pto': int(_attr(t, 'presentationTimeOffset') or 0),
            'sn': int(_attr(t, 'startNumber')),
        } for t in _TEMPLATE_RE.findall(period)],
    }


def _continues(tail: dict, tail_ast: float, first: dict, first_ast: float) -> bool:
    """True when `first` is the same media as `tail`, further along."""
    if any(tail[k] != first[k] for k in ('base', 'kids', 'reps')) or not first['templates'] \
            or len(tail['templates']) != len(first['templates']):
        return False
    elapsed = (first_ast + first['start']) - (tail_ast + tail['start'])
    if elapsed <= 0:
        return False
    for old, new in zip(tail['templates'], first['templates']):
        if old['same'] != new['same']:
            return False
        restarted = old['pto'] == 0 and old['sn'] <= 1
        drift = (new['pto'] - old['pto']) / new['timescale'] - elapsed
        if abs(drift) > (_MAX_RESTART_DRIFT_S if restarted else _MAX_DRIFT_S):
            return False
        segment_s = int(new['same'][1]) / new['timescale']
        if abs(old['sn'] + elapsed / segment_s - new['sn']) > 1:
            return False
    return True


def _rewrite(mpd: str, state: dict) -> tuple[str, list[dict]]:
    """Puts a block on the shared timeline. Returns it and its periods as now described."""
    ast = state['block_ast']
    delta = ast - state['ast']
    join = state['join']
    out, pos, periods = [], 0, []
    for i, m in enumerate(_PERIOD_RE.finditer(mpd)):
        period = m.group(0)
        head = period[:period.index('>') + 1]
        body = period[len(head):]
        start = _seconds(_attr(head, 'start'))
        new_start = start + delta
        if i == 0 and join:
            if _attr(head, 'duration'):
                head = _set_attr(head, 'duration', _iso(_seconds(_attr(head, 'duration')) + new_start - join['start']))
            head = _set_attr(_set_attr(head, 'id', join['id']), 'start', _iso(join['start']))
            templates = iter(join['templates'])

            def continue_template(t):
                old = next(templates)
                return _set_attr(_set_attr(t.group(0), 'presentationTimeOffset', old['pto']), 'startNumber', old['sn'])
            body = _TEMPLATE_RE.sub(continue_template, body)
        elif delta:
            head = _set_attr(_set_attr(head, 'id', f'{int(ast)}-{_attr(head, "id")}'), 'start', _iso(new_start))
        period = head + body
        periods.append(_describe(period))
        out += [mpd[pos:m.start()], period]
        pos = m.end()
    out.append(mpd[pos:])
    text = ''.join(out)
    if delta:
        text = _AST_RE.sub(lambda m: m.group(1) + state['ast_text'] + m.group(3), text, count=1)
        total = _attr(text[text.index('<MPD'):text.index('>', text.index('<MPD'))], 'mediaPresentationDuration')
        if total:
            text = text.replace(f'mediaPresentationDuration="{total}"',
                                f'mediaPresentationDuration="{_iso(_seconds(total) + delta)}"', 1)
    return text, periods


def _advance(mpd: str, state: dict | None) -> tuple[dict | None, bool]:
    """The state to serve this manifest with, and whether it is on an earlier block's timeline.
    None when the manifest isn't usable live content (a block already over turns static)."""
    ast_m = _AST_RE.search(mpd)
    if not ast_m or not re.search(r'<MPD\b[^>]*\btype="dynamic"', mpd):
        return None, False
    ast = _epoch(ast_m.group(2))
    if state and ast == state['block_ast']:
        return state, bool(state['join'])
    if state and ast < state['block_ast']:
        return None, False
    if state:
        first = _describe(_PERIOD_RE.search(mpd).group(0))
        if _continues(state['tail'], state['ast'], first, ast):
            return {**state, 'block_ast': ast, 'join': state['tail']}, True
    return {'ast': ast, 'ast_text': ast_m.group(2), 'block_ast': ast, 'join': None}, False


def _load(rdb, channel_id: str) -> dict | None:
    raw = rdb.get(_STATE_KEY + channel_id)
    return json.loads(raw) if raw else None


def join_block(rdb, channel_id: str, mpd: str) -> str:
    """The manifest to serve. Any surprise serves Sling's own manifest, as before."""
    if not rdb:
        return mpd
    try:
        state = _load(rdb, channel_id)
        new, joined = _advance(mpd, state)
        if new is None:
            # The old block, already over, for the seconds until Sling hands out the next one.
            return state['last'] if state and state.get('last') else mpd
        text, periods = _rewrite(mpd, new)
        if state and new['block_ast'] != state['block_ast']:
            logger.info('[sling-dash] new block for %s: %s', channel_id,
                        'continues the last one, joined' if joined else 'does not continue the last one')
        new['tail'] = periods[-1]
        new['last'] = text
        rdb.setex(_STATE_KEY + channel_id, _STATE_TTL_S, json.dumps(new))
        return text
    except Exception as e:
        logger.warning('[sling-dash] could not join blocks for %s: %s', channel_id, e)
        return mpd


def is_active(rdb, channel_id: str) -> bool:
    """Whether somebody has been playing this channel on a timeline kept here."""
    try:
        return bool(rdb.exists(_STATE_KEY + channel_id))
    except Exception:
        return False


def continues_current(rdb, channel_id: str, mpd: str) -> bool:
    """Whether a player on this channel gets this block without needing a restart."""
    try:
        state = _load(rdb, channel_id)
        return bool(state) and _advance(mpd, state)[1]
    except Exception as e:
        logger.warning('[sling-dash] could not compare blocks for %s: %s', channel_id, e)
        return False
