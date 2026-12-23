"""Matching playlist channels to channels of their playlist's additional XMLTV
guides (see app/scrapers/playlist.py), for the guide picker in the admin.

The guides' channel lists come from the last import (source_cache
EXTRA_GUIDES_CACHE_KEY), so nothing here downloads anything. Ranking is by
name: a whole-country guide calls "NZ Sky Sport 4" just "Sky Sport 4", and its
ids ("54") never resemble the playlist's tvg-ids.
"""
from __future__ import annotations

import re
from difflib import SequenceMatcher
from functools import lru_cache
from urllib.parse import urlsplit

from .config_store import load_source_cache_key
from .gracenote_suggest import _normalize_name
from .scrapers.playlist import EXTRA_GUIDES_CACHE_KEY

# Words that name a region or a feed variant rather than the channel: a
# country's own guide leaves them out ("NZ Sky Sport 4" is "Sky Sport 4").
_REGION_WORDS = {
    'nz', 'au', 'aus', 'uk', 'gb', 'us', 'usa', 'ca', 'can', 'ie', 'za', 'in', 'mx', 'de', 'fr',
    'es', 'it', 'nl', 'east', 'west', 'sd', 'hd', 'fhd', 'uhd', '4k', 'hevc', 'h265', 'backup',
}
# A West feed runs 3 hours behind, so these must agree, also in brackets
# ("HBO (West)"). East needn't: a feed that names neither is the East one.
_WEST_WORDS = {'west', 'pacific'}
_BRACKET_RE = re.compile(r'\[[^\]]*\]|\([^)]*\)')

STRONG, LIKELY, WEAK = 'strong', 'likely', 'weak'


def guide_label(url: str) -> str:
    """A short name for a guide: its host, e.g. nzxmltv.com."""
    host = (urlsplit(url).hostname or url or '').lower()
    return host[4:] if host.startswith('www.') else host


def extra_guides(source, cached: dict | None = None) -> list[dict]:
    """The playlist's additional guides, in order, each with what its last
    import listed: {'index', 'url', 'label', 'main', 'checked_at', 'channels'}.
    'channels' is None for a guide not imported since it was added."""
    urls = (source.config or {}).get('extra_epg_urls') or []
    if cached is None:
        cached = load_source_cache_key(source.id, EXTRA_GUIDES_CACHE_KEY) or {}
    by_url = {g.get('url'): g for g in cached.get('guides') or []}
    out = []
    for index, url in enumerate(urls, 1):
        guide = by_url.get(url)
        out.append({
            'index': index,
            'url': url,
            'label': guide_label(url),
            'main': False,
            'checked_at': cached.get('checked_at') if guide else None,
            'channels': guide.get('channels') if guide else None,
        })
    return out


def playlist_guides(source) -> list[dict]:
    """Every guide a playlist channel can take its listings from: the main
    guide first (index 0, when the playlist has one), then the additional
    guides. Picking a main-guide channel corrects a wrong or missing tvg-id."""
    out = []
    cached = load_source_cache_key(source.id, EXTRA_GUIDES_CACHE_KEY) or {}
    epg_url = ((source.config or {}).get('epg_url') or '').strip()
    if epg_url:
        main = cached.get('main') or {}
        ok = main.get('url') == epg_url
        out.append({
            'index': 0,
            'url': epg_url,
            'label': guide_label(epg_url),
            'main': True,
            'checked_at': cached.get('checked_at') if ok else None,
            'channels': main.get('channels') if ok else None,
        })
    return out + extra_guides(source, cached)


@lru_cache(maxsize=65536)
def _name_parts(value: str | None) -> tuple[tuple[str, ...], frozenset, frozenset, bool]:
    """(tokens, their set, the numbers among them, is a West feed). Cached:
    matching a playlist compares each name with thousands of others."""
    tokens = tuple(_tokens(value))
    west = not _WEST_WORDS.isdisjoint(_normalize_name(value).split())
    return tokens, frozenset(tokens), frozenset(t for t in tokens if t.isdigit()), west


def _tokens(value: str | None) -> list[str]:
    text = _BRACKET_RE.sub(' ', value or '')
    return [t for t in _normalize_name(text, strip_generic_words=True).split() if t not in _REGION_WORDS]


def _compact(value: str | None) -> str:
    return ''.join(_tokens(value))


def _guide_key_words(guide_key: str | None) -> str:
    # "SkySport4.nz" → "SkySport4 nz", so the region suffix drops like a word.
    return (guide_key or '').replace('.', ' ').replace('_', ' ')


def score_match(name: str, guide_key: str | None, candidate_name: str,
                min_score: float = 0.0) -> tuple[float, list[str]]:
    """How well a guide channel's name matches a playlist channel, 0–1, and
    why. Numbers must agree: Sky Sport 4 is never Sky Sport 5; nor is a West
    feed its East one. A match that can't reach min_score may score 0."""
    cand, cand_set, cand_numbers, cand_west = _name_parts(candidate_name)
    mine, mine_set, my_numbers, my_west = _name_parts(name)
    if not cand or not mine:
        return 0.0, []
    if my_west == cand_west and mine != cand and ''.join(mine) == ''.join(cand):
        return 0.97, ['Same name, spaced differently']
    if my_numbers != cand_numbers or my_west != cand_west:
        # Different channel numbers, or one has a number and the other doesn't.
        if min_score > 0.45:
            return 0.0, []
        same_words = SequenceMatcher(None, ' '.join(mine), ' '.join(cand)).ratio()
        return min(0.45, same_words * 0.5), []
    if mine == cand:
        dropped = [w for w in _normalize_name(name).split() if w not in mine and w not in _WEST_WORDS]
        return 1.0, ['Same name' + (f' once "{" ".join(dropped).upper()}" is dropped' if dropped else '')]
    if guide_key and _compact(_guide_key_words(guide_key)) == ''.join(cand):
        return 0.95, ["Matches the playlist's tvg-id"]
    if mine_set == cand_set:
        return 0.93, ['Same words in a different order']
    common = mine_set & cand_set
    if not common and min_score > 0.6:
        return 0.0, []   # capped below; skip the slow comparison
    ratio = SequenceMatcher(None, ' '.join(mine), ' '.join(cand)).ratio()
    overlap = len(common) / len(mine_set | cand_set)
    score = max(ratio, overlap) * 0.9
    reasons = []
    smaller = min(mine_set, cand_set, key=len)
    if (cand_set < mine_set or mine_set < cand_set) and any(not w.isdigit() for w in smaller):
        reasons.append('One name contains the other')
        score = max(score, 0.78)
    elif common:
        reasons.append(f'{len(common)} of {len(mine_set | cand_set)} words in common')
    else:
        # Only spelled alike ("CBC" / "CNBC"): never more than a guess.
        score = min(score, 0.6)
    return round(score, 3), reasons


def confidence(score: float) -> str:
    return STRONG if score >= 0.9 else LIKELY if score >= 0.72 else WEAK


def rank(name: str, guide_key: str | None, guides: list[dict], *, query: str | None = None,
         limit: int = 6, min_score: float = 0.35) -> list[dict]:
    """Guide channels best matching a playlist channel (or a typed search),
    best first, across all the given guides."""
    out = []
    q = (query or '').strip()
    q_cf = q.casefold()
    for guide in guides:
        for ch in guide.get('channels') or []:
            if not ch.get('id'):
                continue   # a channel without an id can't be pointed at
            if q:
                cname = (ch.get('name') or '').casefold()
                text = f"{cname} {ch.get('id') or ''}".casefold()
                if q_cf in text:
                    # Closer to what was typed first: "ESPN" before
                    # "[ESPN] Patriots at Chiefs - NFL" for "espn".
                    exact = q_cf in (cname, (ch.get('id') or '').casefold())
                    score = 0.99 if exact else 0.9 + 0.08 * len(q_cf) / max(len(cname), len(q_cf))
                    reasons = []
                else:
                    score, reasons = score_match(q, None, ch.get('name') or '')
            else:
                score, reasons = score_match(name, guide_key, ch.get('name') or '', min_score)
            if score < min_score:
                continue
            out.append({
                'guide': guide['index'],
                'guide_label': guide['label'],
                'main': bool(guide.get('main')),
                'id': ch.get('id'),
                'name': ch.get('name') or ch.get('id'),
                'has_programmes': bool(ch.get('programmes')),
                'upcoming': real_programmes(ch.get('upcoming')),
                'score': score,
                'confidence': confidence(score),
                'reasons': reasons,
            })
    out.sort(key=lambda m: (-m['score'], not m['has_programmes'], m['guide'], m['name'].casefold()))
    return out[:limit]


def real_programmes(upcoming) -> list[dict]:
    """A guide channel's preview without upstream padding ("This event has
    not started"), which says nothing about what the channel shows."""
    from .generators.xmltv import _UPSTREAM_FILLER_RE
    return [p for p in upcoming or [] if not _UPSTREAM_FILLER_RE.match(p.get('title') or '')]


def find_channel(guides: list[dict], guide_index: int | None, xmltv_id: str | None) -> dict | None:
    """The cached entry for a guide channel, matched case-insensitively."""
    if guide_index is None or not xmltv_id:
        return None
    for guide in guides:
        if guide['index'] != guide_index:
            continue
        for ch in guide.get('channels') or []:
            if (ch.get('id') or '').casefold() == xmltv_id.casefold():
                return ch
    return None


def set_override(channel, guide_index: int | None, xmltv_id: str | None) -> bool:
    """Point a playlist channel at an additional guide's channel, or back at
    the main guide (None, None). Its stored listings are dropped so it never
    shows a mix of both guides; the caller commits and re-imports. Returns
    whether anything changed."""
    from .models import Program
    if guide_index == 0 and xmltv_id and xmltv_id.casefold() == (channel.guide_key or '').casefold():
        guide_index = None   # its own tvg-id: that's just the main guide
    if guide_index is None:
        xmltv_id = None
    if (channel.guide_extra, channel.guide_extra_id) == (guide_index, xmltv_id):
        return False
    channel.guide_extra, channel.guide_extra_id = guide_index, xmltv_id
    Program.query.filter_by(channel_id=channel.id).delete(synchronize_session=False)
    return True


# Words that say nothing about which programme it is.
_FILLER_WORDS = {'at', 'vs', 'v', 'the', 'of', 'and', 'in', 'on', 'live', 'new'}


def _title_words(*parts: str | None) -> set[str]:
    return {w for w in _normalize_name(' '.join(p for p in parts if p)).split()
            if len(w) > 1 and w not in _FILLER_WORDS}


def _when(value):
    """An ISO timestamp (or naive UTC datetime) as an aware UTC datetime."""
    from datetime import datetime, timezone
    if not value:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def now_airing(upcoming: list[dict], now) -> dict | None:
    """The programme on now in a schedule list, if any."""
    for p in upcoming or []:
        start, stop = _when(p.get('start')), _when(p.get('stop'))
        if start and stop and start <= now < stop:
            return p
    return None


def channel_schedules(channel_ids, now, *, hours: int = 48, limit: int = 6) -> dict[int, list[dict]]:
    """{channel id: its next few stored programmes (the one on now first)},
    each {'title', 'subtitle', 'start', 'stop'} with ISO UTC times. An upstream
    guide's "This event has not started/has ended" padding is left out, as the
    XMLTV output leaves it out: it isn't a programme."""
    from datetime import timedelta
    from .extensions import db
    from .generators.xmltv import _UPSTREAM_FILLER_RE
    from .models import Program
    ids = list(channel_ids)
    if not ids:
        return {}
    naive_now = now.replace(tzinfo=None)
    rows = (db.session.query(Program.channel_id, Program.title, Program.episode_title,
                             Program.start_time, Program.end_time, Program.episode_id)
            .filter(Program.channel_id.in_(ids), Program.end_time > naive_now,
                    Program.start_time < naive_now + timedelta(hours=hours))
            .order_by(Program.channel_id, Program.start_time).all())
    out: dict[int, list[dict]] = {}
    for cid, title, sub, start, stop, episode_id in rows:
        if not title or _UPSTREAM_FILLER_RE.match(title):
            continue
        items = out.setdefault(cid, [])
        if len(items) < limit:
            items.append({'title': title, 'subtitle': sub or None, 'program_id': episode_id or None,
                          'start': _when(start).isoformat(), 'stop': _when(stop).isoformat()})
    return out


def same_show(a_title, a_sub, b_title, b_sub, hint_words=frozenset()) -> str | None:
    """Whether two listings are the same programme: 'same', 'similar' (only
    the kind of programme agrees, e.g. a game's sport), 'different', or None
    when either says too little to tell."""
    mine, theirs = _title_words(a_title, a_sub), _title_words(b_title, b_sub)
    if not mine or not theirs:
        return None
    a, b = _normalize_name(a_title), _normalize_name(b_title)
    if a and b and (a == b or a in _normalize_name(f'{b_title} {b_sub or ""}')
                    or b in _normalize_name(f'{a_title} {a_sub or ""}')):
        return 'same'
    if len(mine & theirs) / min(len(mine), len(theirs)) >= 0.6:
        return 'same'
    # A word shared by every sport of a level ("college") isn't enough on its
    # own: College Basketball isn't like a college football game.
    if hint_words and (theirs & hint_words) - _LEVEL_HINT_WORDS:
        return 'similar'
    return 'different'


def schedule_check(mine: list[dict], theirs: list[dict], now, *, hint_words=frozenset(),
                   limit: int = 4) -> dict | None:
    """Compare a channel's coming programmes with a guide channel's, slot by
    slot (whichever of theirs is on at the middle of each of mine). Returns
    None when no slot can be compared, else
    {'verdict': 'same'|'mixed'|'similar'|'different', 'matched', 'compared',
     'example': {'at', 'mine', 'theirs'}} -- example is the first slot that
    agrees for 'same'/'similar', else the first that doesn't."""
    slots = [(_when(p.get('start')), _when(p.get('stop')), p) for p in theirs or []]
    slots = [(s, e, p) for s, e, p in slots if s and e and e > now]
    if not slots or not mine:
        return None
    matched = similar = compared = 0
    agree = disagree = None
    for p in mine:
        start, stop = _when(p.get('start')), _when(p.get('stop'))
        if not start or not stop or stop <= now:
            continue
        mid = max(start, now) + (stop - max(start, now)) / 2
        cand = next((q for s, e, q in slots if s <= mid < e), None)
        if cand is None:
            continue
        verdict = same_show(p.get('title'), p.get('subtitle'), cand.get('title'), cand.get('subtitle'), hint_words)
        if verdict is None:
            continue
        compared += 1
        example = {'at': max(start, now).isoformat(), 'mine': p.get('title'), 'theirs': cand.get('title'),
                   'theirs_sub': cand.get('subtitle'), 'on_now': start <= now}
        if verdict == 'same':
            matched += 1
            agree = agree or example
        elif verdict == 'similar':
            similar += 1
            agree = agree or example
        else:
            disagree = disagree or example
        if compared >= limit:
            break
    if not compared:
        return None
    # Two like-named feeds can share the odd programme (a simulcast game), so
    # "same" takes at least two thirds of the slots compared.
    if matched and matched * 3 >= compared * 2:
        verdict = 'same'
    elif matched:
        verdict = 'mixed'
    elif similar:
        verdict = 'similar'
    else:
        verdict = 'different'
    return {'verdict': verdict, 'matched': matched, 'compared': compared,
            'example': agree if verdict in ('same', 'similar') else (disagree or agree)}


_LEVEL_HINT_WORDS = frozenset({'college'})


def hint_words_for(channel) -> frozenset:
    """For an event: words of its sport and league, so a guide slot that only
    says "College Football" counts as like the game rather than unlike it."""
    words = _title_words(getattr(channel, 'sport', None), getattr(channel, 'league', None))
    if (getattr(channel, 'league', None) or '').upper() in ('NCAAF', 'NCAAB', 'NCAAM', 'NCAAW'):
        words |= {'college'}
    return frozenset(words)


def airing_verdict(check: dict | None) -> str | None:
    """The yes/no form of a schedule check, for pre-ticking and the tab pill."""
    if not check:
        return None
    return {'same': 'same', 'different': 'different'}.get(check['verdict'])
