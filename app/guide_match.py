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
from urllib.parse import urlsplit

from .config_store import load_source_cache
from .gracenote_suggest import _normalize_name
from .scrapers.playlist import EXTRA_GUIDES_CACHE_KEY

# Words that name a region or a feed variant rather than the channel: a
# country's own guide leaves them out ("NZ Sky Sport 4" is "Sky Sport 4").
_REGION_WORDS = {
    'nz', 'au', 'aus', 'uk', 'gb', 'us', 'usa', 'ca', 'can', 'ie', 'za', 'in', 'mx', 'de', 'fr',
    'es', 'it', 'nl', 'east', 'west', 'sd', 'hd', 'fhd', 'uhd', '4k', 'hevc', 'h265', 'backup',
}
_BRACKET_RE = re.compile(r'\[[^\]]*\]|\([^)]*\)')

STRONG, LIKELY, WEAK = 'strong', 'likely', 'weak'


def guide_label(url: str) -> str:
    """A short name for a guide: its host, e.g. nzxmltv.com."""
    host = (urlsplit(url).hostname or url or '').lower()
    return host[4:] if host.startswith('www.') else host


def extra_guides(source) -> list[dict]:
    """The playlist's additional guides, in order, each with what its last
    import listed: {'index', 'url', 'label', 'checked_at', 'channels'}.
    'channels' is None for a guide not imported since it was added."""
    urls = (source.config or {}).get('extra_epg_urls') or []
    cached = load_source_cache(source.id).get(EXTRA_GUIDES_CACHE_KEY) or {}
    by_url = {g.get('url'): g for g in cached.get('guides') or []}
    out = []
    for index, url in enumerate(urls, 1):
        guide = by_url.get(url)
        out.append({
            'index': index,
            'url': url,
            'label': guide_label(url),
            'checked_at': cached.get('checked_at') if guide else None,
            'channels': guide.get('channels') if guide else None,
        })
    return out


def _tokens(value: str | None) -> list[str]:
    text = _BRACKET_RE.sub(' ', value or '')
    return [t for t in _normalize_name(text, strip_generic_words=True).split() if t not in _REGION_WORDS]


def _compact(value: str | None) -> str:
    return ''.join(_tokens(value))


def _guide_key_words(guide_key: str | None) -> str:
    # "SkySport4.nz" → "SkySport4 nz", so the region suffix drops like a word.
    return (guide_key or '').replace('.', ' ').replace('_', ' ')


def score_match(name: str, guide_key: str | None, candidate_name: str) -> tuple[float, list[str]]:
    """How well a guide channel's name matches a playlist channel, 0–1, and
    why. Numbers must agree: Sky Sport 4 is never Sky Sport 5."""
    cand = _tokens(candidate_name)
    mine = _tokens(name)
    if not cand or not mine:
        return 0.0, []
    if mine != cand and ''.join(mine) == ''.join(cand):
        return 0.97, ['Same name, spaced differently']
    if {w for w in mine if w.isdigit()} != {w for w in cand if w.isdigit()}:
        # Different channel numbers, or one has a number and the other doesn't.
        same_words = SequenceMatcher(None, ' '.join(mine), ' '.join(cand)).ratio()
        return min(0.45, same_words * 0.5), []
    if mine == cand:
        dropped = [w for w in _normalize_name(name).split() if w not in mine]
        return 1.0, ['Same name' + (f' once "{" ".join(dropped).upper()}" is dropped' if dropped else '')]
    if guide_key and _compact(_guide_key_words(guide_key)) == ''.join(cand):
        return 0.95, ["Matches the playlist's tvg-id"]
    if set(mine) == set(cand):
        return 0.93, ['Same words in a different order']
    ratio = SequenceMatcher(None, ' '.join(mine), ' '.join(cand)).ratio()
    common = set(mine) & set(cand)
    overlap = len(common) / len(set(mine) | set(cand))
    score = max(ratio, overlap) * 0.9
    reasons = []
    smaller = min(set(mine), set(cand), key=len)
    if (set(cand) < set(mine) or set(mine) < set(cand)) and any(not w.isdigit() for w in smaller):
        reasons.append('One name contains the other')
        score = max(score, 0.78)
    elif common:
        reasons.append(f'{len(common)} of {len(set(mine) | set(cand))} words in common')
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
            if q:
                text = f"{ch.get('name') or ''} {ch.get('id') or ''}".casefold()
                if q_cf in text:
                    score, reasons = 0.99 if q_cf == (ch.get('id') or '').casefold() else 0.9, []
                else:
                    score, reasons = score_match(q, None, ch.get('name') or '')
            else:
                score, reasons = score_match(name, guide_key, ch.get('name') or '')
            if score < min_score:
                continue
            out.append({
                'guide': guide['index'],
                'guide_label': guide['label'],
                'id': ch.get('id'),
                'name': ch.get('name') or ch.get('id'),
                'has_programmes': bool(ch.get('programmes')),
                'upcoming': ch.get('upcoming') or [],
                'score': score,
                'confidence': confidence(score),
                'reasons': reasons,
            })
    out.sort(key=lambda m: (-m['score'], not m['has_programmes'], m['guide'], m['name'].casefold()))
    return out[:limit]


def find_channel(guides: list[dict], guide_index: int | None, xmltv_id: str | None) -> dict | None:
    """The cached entry for a guide channel, matched case-insensitively."""
    if not guide_index or not xmltv_id:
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
    if guide_index is None:
        xmltv_id = None
    if (channel.guide_extra, channel.guide_extra_id) == (guide_index, xmltv_id):
        return False
    channel.guide_extra, channel.guide_extra_id = guide_index, xmltv_id
    Program.query.filter_by(channel_id=channel.id).delete(synchronize_session=False)
    return True


def _title_words(*parts: str | None) -> set[str]:
    return {w for w in _normalize_name(' '.join(p for p in parts if p)).split() if len(w) > 1}


def now_airing(upcoming: list[dict], now) -> dict | None:
    """The programme on now in a cached preview list, if any."""
    stamp = now.isoformat()
    for p in upcoming or []:
        if p.get('start', '') <= stamp and (p.get('stop') or '') > stamp:
            return p
    return None


def airing_check(channel_title: str | None, channel_subtitle: str | None, guide_now: dict | None) -> str | None:
    """Whether a channel and a guide channel are showing the same thing now:
    'same', 'different', or None when either has nothing on to compare. The
    best evidence that two like-named channels (US ESPN, NZ ESPN) are the
    same feed."""
    if not channel_title or not guide_now:
        return None
    mine = _title_words(channel_title, channel_subtitle)
    theirs = _title_words(guide_now.get('title'), guide_now.get('subtitle'))
    if not mine or not theirs:
        return None
    a, b = _normalize_name(channel_title), _normalize_name(guide_now.get('title'))
    if a and b and (a == b or a in _normalize_name(f"{guide_now.get('title')} {guide_now.get('subtitle') or ''}")
                    or b in _normalize_name(f'{channel_title} {channel_subtitle or ""}')):
        return 'same'
    shared = len(mine & theirs) / min(len(mine), len(theirs))
    return 'same' if shared >= 0.6 else 'different'
