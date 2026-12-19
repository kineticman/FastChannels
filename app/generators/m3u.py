import json
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from urllib.parse import quote as _url_quote
from sqlalchemy import func
from sqlalchemy.orm import contains_eager
from ..extensions import db
from ..models import Channel, Source, Feed, AppSettings
from ..channel_tags import (event_filter_clause, event_sport_clause, event_channel_clause,
                            EVENT_RETIRED_REASON, EVENT_MISSING_REASON,
                            EVENT_SCHEDULE_MISSING_REASON)
from ..url import proxy_logo_url
from ..scrapers import registry as _scraper_registry
from ..drm_bridge import DRM_BRIDGE_TRUSTED_SOURCES, source_uses_bridge
from .. import folded_sources

log = logging.getLogger(__name__)

# How long the XMLTV keeps listing an event channel after the app hid it.
ENDED_EVENT_GUIDE_HOLD = timedelta(hours=24)

# Windows-1252 codepoints that arrived as Unicode scalars (sources that decoded
# bytes as Latin-1 instead of UTF-8).  Map them to the proper Unicode characters
# they were always meant to be; undefined C1 slots are stripped (None).
_WIN1252_REMAP = str.maketrans({
    0x80: '€',  # €
    0x81: None,      # undefined
    0x82: '‚',  # ‚
    0x83: 'ƒ',  # ƒ
    0x84: '„',  # „
    0x85: '…',  # …
    0x86: '†',  # †
    0x87: '‡',  # ‡
    0x88: 'ˆ',  # ˆ
    0x89: '‰',  # ‰
    0x8A: 'Š',  # Š
    0x8B: '‹',  # ‹
    0x8C: 'Œ',  # Œ
    0x8D: None,      # undefined
    0x8E: 'Ž',  # Ž
    0x8F: None,      # undefined
    0x90: None,      # undefined
    0x91: '‘',  # '
    0x92: '’',  # '
    0x93: '“',  # "
    0x94: '”',  # "
    0x95: '•',  # •
    0x96: '–',  # –
    0x97: '—',  # —
    0x98: '˜',  # ˜
    0x99: '™',  # ™
    0x9A: 'š',  # š
    0x9B: '›',  # ›
    0x9C: 'œ',  # œ
    0x9D: None,      # undefined
    0x9E: 'ž',  # ž
    0x9F: 'Ÿ',  # Ÿ
    0x00A0: ' ',     # NO-BREAK SPACE → regular space
    0x00AD: None,    # SOFT HYPHEN (invisible)
    0x200B: None,    # ZERO WIDTH SPACE
    0x2060: None,    # WORD JOINER (invisible)
    0xFEFF: None,    # ZERO WIDTH NO-BREAK SPACE / BOM
    0xFFFD: None,    # REPLACEMENT CHARACTER
})

_CHNUM_NAMESPACE_BLOCK = 10000
# Passed as namespace_start (without a feed) to number a playlist from the
# master Gracenote numbers; any value does, this one is the historical start.
_MASTER_GRACENOTE_START = 100000
_FEED_NAMESPACE_BASE = 200000
_REGION_LABEL_SOURCES = {"pluto", "samsung", "tcl"}

# Gracenote ID prefixes recognised by Channels DVR
_GRACENOTE_PREFIX_RE = re.compile(r'^(\d+|(EP|SH|MV|SP|TR)\d+)$')

@dataclass(slots=True)
class _MiniSource:
    name: str
    display_name: str | None
    chnum_start: int | None


@dataclass(slots=True)
class _MiniChannel:
    id: int
    name: str | None
    number: int | None
    number_pinned: bool
    source_channel_id: str | None
    gracenote_id: str | None
    gracenote_mode: str | None
    slug: str | None
    source: _MiniSource
    provider_number: str | None = None
    pinned_chno: str | None = None
    category: str | None = None


def _parse_gracenote_id(ch) -> str | None:
    """
    Returns the Gracenote station ID for a channel, or None.

    Resolution order:
      1. channel.gracenote_id  — explicitly stored (set by scraper or user via admin UI)
      2. slug fallback          — Roku scrapers encode "{play_id}|{gracenote_id}" in the
                                  slug before the dedicated column existed; still honoured
                                  so existing data keeps working without a re-scrape.
    """
    # Respect gracenote_mode — 'off' means never route to Gracenote M3U
    if getattr(ch, 'gracenote_mode', None) == 'off':
        return None

    # 1. Dedicated column (preferred)
    gid = (ch.gracenote_id or '').strip()
    if gid and _GRACENOTE_PREFIX_RE.match(gid):
        return gid

    # 2. Slug fallback for Roku-style "{play_id}|{gracenote_id}"
    slug = ch.slug or ''
    if '|' in slug:
        candidate = slug.split('|', 1)[1].strip()
        if candidate and _GRACENOTE_PREFIX_RE.match(candidate):
            return candidate

    return None


def _has_gracenote_claim(ch) -> bool:
    """
    True if a channel should be excluded from the standard M3U partition.

    Broader than _parse_gracenote_id only for the dedicated gracenote_id
    column: any non-empty value there (even one that fails the format regex)
    counts as a claim, so a malformed-but-deliberately-set gracenote_id
    doesn't bleed into the standard M3U while it waits to be corrected.

    The slug-based fallback must stay as strict as _parse_gracenote_id's own
    check, though — a bare '|' in the slug isn't a reliable signal on its
    own, since ordinary channel names containing a literal pipe (e.g. "FOX
    LOCAL Dallas | Fort Worth") slugify to the same shape as the legacy Roku
    "{play_id}|{gracenote_id}" encoding this fallback exists for. Without
    requiring the part after '|' to actually look like a gracenote ID, such
    a channel claims Gracenote here but fails to parse in
    _parse_gracenote_id, falling through both partitions — dropped from the
    M3U entirely, not just blank in the admin Ch# column.
    """
    if getattr(ch, 'gracenote_mode', None) == 'off':
        return False
    if (getattr(ch, 'gracenote_id', None) or '').strip():
        return True
    slug = (getattr(ch, 'slug', None) or '')
    if '|' in slug:
        candidate = slug.split('|', 1)[1].strip()
        return bool(candidate and _GRACENOTE_PREFIX_RE.match(candidate))
    return False


def _format_region_label(country: str | None) -> str:
    raw = (country or '').strip()
    if not raw:
        return ''
    parts = [p for p in re.split(r'[-_\s]+', raw) if p]
    if not parts:
        return raw
    return ' '.join(p.upper() if len(p) <= 3 else p.capitalize() for p in parts)


def _source_multi_country_map(channels) -> dict[str, set[str]]:
    by_source: dict[str, set[str]] = {}
    for ch in channels:
        source_name = getattr(ch.source, 'name', None)
        country = (getattr(ch, 'country', None) or '').strip()
        if not source_name or source_name not in _REGION_LABEL_SOURCES or not country:
            continue
        by_source.setdefault(source_name, set()).add(country)
    return {
        source_name: countries
        for source_name, countries in by_source.items()
        if len(countries) > 1
    }


def _channel_display_name(ch, multi_country_map: dict[str, set[str]] | None = None) -> str:
    name = ch.name or ''
    multi_country_map = multi_country_map or {}
    source_name = getattr(ch.source, 'name', None)
    country = (getattr(ch, 'country', None) or '').strip()
    if source_name and country and source_name in multi_country_map:
        region = _format_region_label(country)
        if region:
            return f'{name} ({region})'
    return name


def _drm_bridge_query_filters(filters: dict) -> dict:
    """Widen a feed's `channel_ids` whitelist to also cover any `pinned_channel_ids`
    before running an `activity='drm_bridge'` query.

    `_build_channel_query`'s `channel_ids` whitelist branch (used by feeds built from
    an explicit channel selection) bypasses the pin-vs-filter union that the 'active'
    branch does — a bridge-only channel pinned into such a feed but absent from that
    whitelist would otherwise never surface in the bridge union (confirmed live
    2026-08-21: two pinned Roku channels missing from a channel_ids-based feed's
    kodi-bridge M3U). Every 'drm_bridge' call site needs this same widening, so it's
    shared here rather than duplicated. Returns filters unchanged when there's no
    whitelist or no pins to widen it with."""
    channel_ids = filters.get('channel_ids')
    pinned_ids = filters.get('pinned_channel_ids')
    if channel_ids and pinned_ids:
        merged = dict(filters)
        merged['channel_ids'] = list(set(channel_ids) | set(pinned_ids))
        return merged
    return filters


def bridge_only_clause():
    """SQL for "plays only through a bridge": flagged by the audit
    (requires_drm_bridge), a DASH stream from a DRM-capable source, or any
    channel of a source whose channels are all DRM. The query must join Source."""
    clause = db.func.coalesce(Channel.requires_drm_bridge, False) == True
    if capable := _drm_bridge_capable_source_names():
        clause = db.or_(clause, db.and_(
            db.func.lower(db.func.coalesce(Channel.stream_type, '')) == 'dash',
            Source.name.in_(capable),
        ))
    if all_drm := _all_channels_drm_source_names():
        clause = db.or_(clause, Source.name.in_(all_drm))
    return clause


def channel_type_clause(value):
    """Feed "Channel type" limit: 'bridge' keeps only bridge channels,
    'standard' only channels that play directly. None for no limit."""
    if value == 'bridge':
        return bridge_only_clause()
    if value == 'standard':
        return db.not_(bridge_only_clause())
    return None


def _apply_event_filter(query, filters: dict):
    """Include (events only / no events) and Channel type (bridge / standard)
    limit the matched channels; a pin joins regardless, as it does past the
    other filters."""
    for clause in (event_filter_clause(filters.get('event')),
                   channel_type_clause(filters.get('channel_type'))):
        if clause is None:
            continue
        if pinned_ids := filters.get('pinned_channel_ids'):
            clause = db.or_(clause, Channel.id.in_(pinned_ids))
        query = query.filter(clause)
    return query


def filter_match_clauses(filters: dict) -> list:
    """The SQL clauses for a query-format filter dict's include/exclude rules
    (sources, categories, languages, regions, sports, Gracenote, search).
    Callers AND them together and let pinned channels join past them.

    Exclusions keep channels with no value: `category NOT IN (...)` is NULL,
    not true, for an uncategorized channel, so leaving out News must not also
    drop every channel without a category."""
    match = []
    # Source names as feeds know them: a source folded into Free Networks
    # keeps its old name (app/folded_sources.py).
    if sources := filters.get('source'):
        match.append(folded_sources.source_clause(sources))
    if excluded_sources := filters.get('exclude_source'):
        match.append(folded_sources.exclude_clause(excluded_sources))
    if categories := filters.get('category'):
        match.append(Channel.category.in_(categories))
    if excluded_categories := filters.get('exclude_category'):
        match.append(db.or_(Channel.category == None,
                            Channel.category.notin_(excluded_categories)))
    if languages := filters.get('languages'):
        match.append(Channel.language.in_(languages))
    elif language := filters.get('language'):
        match.append(Channel.language == language)
    if countries := filters.get('countries'):
        match.append(Channel.country.in_(countries))
    if (sport_clause := event_sport_clause(filters.get('sports'))) is not None:
        match.append(sport_clause)
    if gracenote := filters.get('gracenote'):
        if gracenote == 'has':
            match.append(db.and_(Channel.gracenote_id != None, Channel.gracenote_id != ''))
        elif gracenote == 'missing':
            match.append(db.and_(
                db.or_(Channel.gracenote_id == None, Channel.gracenote_id == ''),
                ~Channel.slug.like('%|%'),
            ))
    if search := filters.get('search'):
        match.append(Channel.name.ilike(f'%{search}%'))
    return match


def _build_channel_query(filters: dict, *, activity: str = 'active'):
    """Shared filtered query for channels.

    A channel is "bridge-only" — kept out of standard output, carried only by the
    PrismCast feed — when EITHER the audit flagged it (requires_drm_bridge) OR it's a
    DASH stream from a DRM-capable source (e.g. Amazon, Sling). The latter is
    intrinsically un-playable on a normal client, so we don't need an audit to know it.

    activity='active'      -> the standard set: active + enabled, EXCLUDING bridge-only.
    activity='drm_bridge'  -> active + enabled, ONLY the bridge-only channels. The
                              PrismCast feed and shared EPG union these back in.
    activity='ended_events' -> recently hidden event channels, for the XMLTV only.
    activity='any'         -> active + enabled, WITHOUT the bridge split (standard +
                              bridge-only together). Use for membership/count checks
                              that ask "does this feed carry the channel at all?".
    """
    _capable = _drm_bridge_capable_source_names()
    _all_drm = _all_channels_drm_source_names()
    _intrinsic_dash = db.and_(
        db.func.lower(db.func.coalesce(Channel.stream_type, '')) == 'dash',
        Source.name.in_(_capable),
    ) if _capable else None
    _intrinsic_all_drm = Source.name.in_(_all_drm) if _all_drm else None

    if activity == 'ended_events':
        # Events the app itself hid in the last day. A client that has not
        # reloaded its playlist still lists them, so the XMLTV keeps them.
        activity_predicates = (
            Channel.is_active  == False,
            Channel.disable_reason.in_((EVENT_RETIRED_REASON, EVENT_MISSING_REASON,
                                        EVENT_SCHEDULE_MISSING_REASON)),
            Channel.went_inactive_at > datetime.utcnow() - ENDED_EVENT_GUIDE_HOLD,
            event_channel_clause(),
        )
    elif activity == 'any':
        activity_predicates = (
            Channel.is_active  == True,
            Channel.is_enabled == True,
        )
    elif activity == 'drm_bridge':
        _bridge_only = Channel.requires_drm_bridge == True
        if _intrinsic_dash is not None:
            _bridge_only = db.or_(_bridge_only, _intrinsic_dash)
        if _intrinsic_all_drm is not None:
            _bridge_only = db.or_(_bridge_only, _intrinsic_all_drm)
        activity_predicates = (
            Channel.is_active  == True,
            Channel.is_enabled == True,
            _bridge_only,
        )
    else:
        _preds = [
            Channel.is_active  == True,
            Channel.is_enabled == True,
            db.or_(Channel.requires_drm_bridge == False,
                   Channel.requires_drm_bridge == None),
        ]
        if _intrinsic_dash is not None:
            _preds.append(db.not_(_intrinsic_dash))
        if _intrinsic_all_drm is not None:
            _preds.append(db.not_(_intrinsic_all_drm))
        activity_predicates = tuple(_preds)
    query = Channel.query.join(Source).options(
        contains_eager(Channel.source).load_only(
            Source.id,
            Source.name,
            Source.display_name,
            Source.chnum_start,
            Source.bridge_method,
        ),
    ).filter(
        *activity_predicates,
        Source.is_enabled  == True,
        Source.epg_only    == False,
        Channel.stream_url != None,
    )
    query = _apply_event_filter(query, filters)
    if channel_ids := filters.get('channel_ids'):
        query = query.filter(Channel.id.in_(channel_ids))
    else:
        _match = filter_match_clauses(filters)
        _match_expr = db.and_(*_match) if _match else None
        # Pinned channels join the feed regardless of the source/category filters above
        # (still subject to the active/enabled/bridge predicates), so the counts and the
        # actual M3U/PrismCast output agree on what a pin adds.
        if pinned_ids := filters.get('pinned_channel_ids'):
            _pin = Channel.id.in_(pinned_ids)
            query = query.filter(db.or_(_match_expr, _pin) if _match_expr is not None else _pin)
        elif _match_expr is not None:
            query = query.filter(_match_expr)
        if excluded_ids := filters.get('excluded_channel_ids'):
            query = query.filter(Channel.id.notin_(excluded_ids))
    return query.order_by(Channel.number.asc().nullslast(), Channel.name.asc())


def _build_channel_stub_query(filters: dict):
    """Lightweight variant of _build_channel_query for validation-only paths."""
    query = db.session.query(
        Channel.id,
        Channel.name,
        Channel.number,
        Channel.number_pinned,
        Channel.source_channel_id,
        Channel.gracenote_id,
        Channel.gracenote_mode,
        Channel.slug,
        Channel.provider_number,
        Channel.pinned_chno,
        Channel.category,
        Source.name.label('source_name'),
        Source.display_name.label('source_display_name'),
        Source.chnum_start.label('source_chnum_start'),
    ).join(Source).filter(
        Channel.is_active == True,
        Channel.is_enabled == True,
        Source.is_enabled == True,
        Source.epg_only == False,
        Channel.stream_url != None,
    )
    query = _apply_event_filter(query, filters)
    if channel_ids := filters.get('channel_ids'):
        query = query.filter(Channel.id.in_(channel_ids))
    else:
        _match = filter_match_clauses(filters)
        _match_expr = db.and_(*_match) if _match else None
        # Pinned channels join the feed regardless of the source/category filters above
        # (still subject to the active/enabled/bridge predicates), so the counts and the
        # actual M3U/PrismCast output agree on what a pin adds.
        if pinned_ids := filters.get('pinned_channel_ids'):
            _pin = Channel.id.in_(pinned_ids)
            query = query.filter(db.or_(_match_expr, _pin) if _match_expr is not None else _pin)
        elif _match_expr is not None:
            query = query.filter(_match_expr)
        if excluded_ids := filters.get('excluded_channel_ids'):
            query = query.filter(Channel.id.notin_(excluded_ids))
    return query.order_by(Channel.number.asc().nullslast(), Channel.name.asc())


def _apply_guide_partition(channels, gracenote, max_ch):
    """Guide-partition + max_channels tail shared by _selected_channels and
    _selected_channel_stubs.

    gracenote='mixed' is the union of the standard and Gracenote playlists, each
    capped the way it is on its own, in the original order. Unlike gracenote=None
    it leaves out a channel neither split playlist carries (a gracenote_id that
    is set but malformed): the mixed playlist would give it a tvg-id our XMLTV
    has no programmes for.
    """
    cap = int(max_ch) if max_ch else None
    if gracenote == 'mixed':
        std = [ch for ch in channels if not _has_gracenote_claim(ch)]
        gn = [ch for ch in channels if _parse_gracenote_id(ch)]
        keep = {ch.id for ch in std[:cap]} | {ch.id for ch in gn[:cap]}
        return [ch for ch in channels if ch.id in keep]
    if gracenote is True:
        channels = [ch for ch in channels if _parse_gracenote_id(ch)]
    elif gracenote is False:
        channels = [ch for ch in channels if not _has_gracenote_claim(ch)]
    return channels[:cap] if cap else channels


def _selected_channel_stubs(filters: dict | None = None, *, gracenote: bool | None = False):
    """Return lightweight channel rows for overlap validation paths."""
    filters = filters or {}
    rows = _build_channel_stub_query(filters).all()
    channels = [
        _MiniChannel(
            id=row.id,
            name=row.name,
            number=row.number,
            number_pinned=bool(row.number_pinned),
            source_channel_id=row.source_channel_id,
            gracenote_id=row.gracenote_id,
            gracenote_mode=row.gracenote_mode,
            slug=row.slug,
            source=_MiniSource(
                name=row.source_name,
                display_name=row.source_display_name,
                chnum_start=row.source_chnum_start,
            ),
            provider_number=row.provider_number,
            pinned_chno=row.pinned_chno,
            category=row.category,
        )
        for row in rows
    ]

    return _apply_guide_partition(channels, gracenote, filters.get('max_channels'))


def _selected_channels(filters: dict | None = None, *, gracenote: bool | None = False):
    """
    Return the concrete channel list for playlist/XMLTV generation.

    gracenote=False  -> channels for the standard XMLTV-backed M3U
    gracenote=True   -> channels for the Gracenote-backed M3U
    gracenote=None   -> all filtered channels without Gracenote partitioning
    gracenote='mixed' -> the standard and Gracenote sets together (mixed M3U)
    """
    filters = filters or {}
    channels = _build_channel_query(filters).all()

    pinned_ids = filters.get('pinned_channel_ids')
    if pinned_ids:
        existing_ids = {ch.id for ch in channels}
        extra_ids = [i for i in pinned_ids if i not in existing_ids]
        if extra_ids:
            channels = list(channels) + _build_channel_query({'channel_ids': extra_ids}).all()

    return _apply_guide_partition(channels, gracenote, filters.get('max_channels'))


def available_feed_start(feed: Feed) -> int:
    """Find an unused number block for a new feed: the first 20000-wide
    block from 200000 that no other feed owns.

    Every other feed owns the block its chnum_start begins, whether it is
    enabled or not, has channels yet or not, or shows the same channels as
    this one. A disabled feed is enabled later, an empty one fills up, and
    two feeds sharing a block drift apart as each numbers its new channels
    in its own scope, so any of those sharing a block ends in an overlap
    refusal later. Numbers a feed already holds (its rows, feed locks
    included) are owned too, wherever they sit.
    """
    from ..chnum import feed_scope
    from ..models import ChannelNumber

    block = _CHNUM_NAMESPACE_BLOCK * 2
    filters = feed_to_query_filters(feed.filters or {})
    span = max(1, len({ch.id for gracenote in (False, True)
                       for ch in _selected_channel_stubs(filters, gracenote=gracenote)}))

    owned_blocks: list[tuple[int, int]] = []
    other_scopes: set[int] = set()
    for other in Feed.query.filter(Feed.id != feed.id).all():
        if other.chnum_start:
            owned_blocks.append((other.chnum_start, other.chnum_start + block))
        other_scopes.add(feed_scope(other))
    own_scope = feed_scope(feed) if feed.id is not None else None
    other_scopes.discard(own_scope)
    held = sorted(n for (n,) in db.session.query(ChannelNumber.number)
                  .filter(ChannelNumber.scope_id.in_(other_scopes),
                          ChannelNumber.number >= _FEED_NAMESPACE_BASE).all()) if other_scopes else []

    candidate = _FEED_NAMESPACE_BASE
    while True:
        lo, hi = candidate, candidate + max(block, span)
        clash = (any(start < hi and lo < end for start, end in owned_blocks)
                 or any(lo <= n < candidate + span for n in held))
        if not clash:
            return candidate
        candidate += block


def feed_to_query_filters(feed_filters: dict) -> dict:
    """Translate Feed.filters (plural keys) to _build_channel_query format."""
    f = {}
    if feed_filters.get('event') in ('0', '1'):
        f['event'] = feed_filters['event']
    if feed_filters.get('channel_type') in ('bridge', 'standard'):
        f['channel_type'] = feed_filters['channel_type']
    if channel_ids := feed_filters.get('channel_ids'):
        # Explicit channel list overrides source/category/language filters.
        f['channel_ids'] = channel_ids
        if max_ch := feed_filters.get('max_channels'):
            f['max_channels'] = max_ch
        # Still need to survive here — otherwise a channel pinned into a channel_ids-
        # whitelist feed but absent from that list silently vanishes from every output
        # (M3U, EPG, admin bridged-count) instead of joining the feed the way a pin
        # is supposed to. Confirmed live 2026-08-21: two pinned Roku channels missing
        # from this feed's kodi-bridge M3U traced back to this early return.
        if pinned_ids := feed_filters.get('pinned_channel_ids'):
            f['pinned_channel_ids'] = pinned_ids
        return f
    if sources := feed_filters.get('sources'):
        f['source'] = sources
    if excluded_sources := feed_filters.get('exclude_sources'):
        f['exclude_source'] = excluded_sources
    if categories := feed_filters.get('categories'):
        f['category'] = categories
    if excluded_categories := feed_filters.get('exclude_categories'):
        f['exclude_category'] = excluded_categories
    if languages := feed_filters.get('languages'):
        f['languages'] = languages
    if countries := feed_filters.get('countries'):
        f['countries'] = countries
    if sports := feed_filters.get('sports'):
        f['sports'] = sports
    if gracenote := feed_filters.get('gracenote'):
        f['gracenote'] = gracenote
    if excluded_ids := feed_filters.get('excluded_channel_ids'):
        f['excluded_channel_ids'] = excluded_ids
    if pinned_ids := feed_filters.get('pinned_channel_ids'):
        f['pinned_channel_ids'] = pinned_ids
    if max_ch := feed_filters.get('max_channels'):
        f['max_channels'] = max_ch
    return f


# ── Provider-native channel numbers ─────────────────────────────────────────
#
# A source can opt in (BaseScraper.uses_provider_numbers, e.g. DirecTV's "Use
# DirecTV channel numbers" toggle) to have each channel's stored
# Channel.provider_number ("213", "305.1") emitted as its tvg-chno instead of
# the app-assigned number. Two rules keep that from producing duplicates:
#   * the integer provider numbers are reserved by the allocator (app.chnum), so
#     no other channel is ever auto-assigned one of them (a pinned number is
#     still honoured -- any clash then shows up in get_global_chnum_overlaps);
#   * the override itself is applied in _resolve_chnum_map, i.e. only to output,
#     never to the stored numbers (channel_numbers).

def _provider_number_sources() -> set[str]:
    """Names of enabled sources that opted into provider numbering. One small
    query over the sources table -- never joined per channel row, since
    Source.config can be large."""
    names: set[str] = set()
    try:
        rows = db.session.query(Source.name, Source.config).filter(Source.is_enabled == True).all()
    except Exception:
        return names
    for name, config in rows:
        scraper_cls = _scraper_registry.get(name or '')
        if not scraper_cls:
            continue
        try:
            if scraper_cls.uses_provider_numbers(config or {}):
                names.add(name)
        except Exception:
            continue
    return names


def _reserved_provider_numbers(main: bool = True) -> set[int]:
    """Integer provider numbers of every active, enabled channel in an opted-in
    source that prints its provider number in this kind of scope. Allocators
    treat these as taken. Sub-channels ("305.1") can't collide with an integer
    tvg-chno, so only whole numbers are reserved. `main`: the main numbers,
    where a Channels-page lock replaces the provider number; in a feed that
    lock doesn't apply (chnum rule 1), so the channel shows its provider
    number there and the number stays reserved."""
    sources = _provider_number_sources()
    if not sources:
        return set()
    filters = [
        Source.name.in_(sources),
        Channel.is_active == True,
        Channel.is_enabled == True,
        Channel.provider_number.isnot(None),
        Channel.pinned_chno.is_(None),
    ]
    if main:
        filters.append(db.or_(Channel.number_pinned == False, Channel.number_pinned == None))
    rows = (
        db.session.query(Channel.provider_number)
        .join(Source)
        .filter(*filters)
        .all()
    )
    return {int(pn) for (pn,) in rows if pn and pn.strip().isdigit()}


def shown_numbers(channels, chnum_map: dict, scope: int | None = None) -> dict:
    """The tvg-chno a playlist in `scope` prints for these channels, from
    their app numbers in that scope: the scope's feed locks, then the output
    overlays (apply_provider_numbers). `scope` is a feed's scope
    (chnum.feed_scope), MASTER_SCOPE, or None for an unsaved feed.

    The one place feed locks meet the overlays: playlists, the feed editor
    preview, the Channels page and the transfer report all come through
    here, so what a page shows can't drift from what a playlist prints."""
    from ..chnum import MASTER_SCOPE, scope_locks
    fixed = frozenset()
    if scope is not None and scope != MASTER_SCOPE:
        fixed = frozenset(scope_locks(scope))
    return apply_provider_numbers(channels, chnum_map, fixed=fixed,
                                  main=(scope == MASTER_SCOPE))


def apply_provider_numbers(channels, chnum_map: dict, sources: set[str] | None = None,
                           fixed=frozenset(), main: bool = True) -> dict:
    """Overlay text channel numbers onto a resolved chnum map (output only).
    Call shown_numbers() instead when rendering a scope; it supplies `fixed`.

    * a feed lock (`fixed`: channel ids locked in the feed being rendered)
      keeps its number, and no overlay may take that number;
    * then a decimal lock (Channel.pinned_chno, e.g. "700.1");
    * then, for opted-in sources, the stored provider_number ("305.1"),
      unless the channel has a whole-number lock and `main` is set (a
      Channels-page lock is the main numbers' only, chnum rule 1);
    * everything else keeps its app-assigned number.
    """
    fixed = {cid for cid in fixed if chnum_map.get(cid) is not None}
    pinned = {ch.id: (getattr(ch, 'pinned_chno', None) or '').strip() for ch in channels
              if ch.id not in fixed}
    pinned = {cid: pc for cid, pc in pinned.items() if pc}
    if sources is None:
        sources = _provider_number_sources()
    if not sources and not pinned:
        return chnum_map
    claimed: dict[str, int] = {str(chnum_map[cid]): cid for cid in fixed}
    overrides: dict[int, str] = {}
    for cid, pc in pinned.items():
        # A decimal lock repeating a feed lock's number loses it in that feed
        # (two decimal locks on one number stay as they are: the Channels page
        # flags those).
        if pc in claimed:
            log.warning('channel number %s claimed by channels %d and %d; keeping %d',
                        pc, claimed[pc], cid, claimed[pc])
            continue
        overrides[cid] = pc
    claimed.update({pc: cid for cid, pc in overrides.items()})
    for ch in channels:
        if ch.id in overrides or ch.id in fixed:
            continue
        src = getattr(ch, 'source', None)
        if src is None or getattr(src, 'name', None) not in sources:
            continue
        if main and getattr(ch, 'number_pinned', False) and getattr(ch, 'number', None) is not None:
            continue
        pn = (getattr(ch, 'provider_number', None) or '').strip()
        if not pn:
            continue
        # Two channels claiming one number (e.g. an SD twin still in the DB until
        # the refresh after turning the toggle on collapses it, or a decimal lock
        # on a provider's number): the first keeps it, the other keeps its
        # app-assigned number.
        if pn in claimed:
            log.warning('channel number %s claimed by channels %d and %d; keeping %d',
                        pn, claimed[pn], ch.id, claimed[pn])
            continue
        claimed[pn] = ch.id
        overrides[ch.id] = pn
    if not overrides:
        return chnum_map
    return {**chnum_map, **overrides}


def chnum_sort_key(value):
    """Sort key for a resolved tvg-chno that may be an int (app-assigned) or a
    provider string like "305.1" -- numeric order, unnumbered last."""
    if value is None or value == '':
        return (1, 0.0)
    try:
        return (0, float(value))
    except (TypeError, ValueError):
        return (0, float('inf'))


def build_manual_order_map(channels, order_ids: list[int], start: int,
                           reserved: set[int] = frozenset(),
                           fixed: dict[int, int] | None = None,
                           main: bool = False) -> dict[int, int]:
    """
    Number `channels` sequentially from `start` following an explicit
    user-chosen `order_ids` sequence (drag-drop ordering from the feed modal).

    With `main` (numbering the main numbers), Channels-page locks keep their
    Channel.number and the cursor skips those numbers; a feed ignores them,
    as app.chnum does (rule 1).  Channels in the feed but
    absent from `order_ids` (e.g. newly matched by the filters since the order
    was captured) are appended after the ordered block in master-number order.
    Ids in `order_ids` that are no longer feed members are ignored.
    `reserved` numbers are skipped too (numbers held for channels out of the
    feed, see app.chnum). `fixed` are the feed's locks, {channel_id: number}:
    those channels keep them.
    """
    by_id = {ch.id: ch for ch in channels}
    ordered = [by_id[cid] for cid in order_ids if cid in by_id]
    seen = {ch.id for ch in ordered}
    ordered += sorted(
        (ch for ch in channels if ch.id not in seen),
        key=lambda c: (c.number is None, c.number or 0, (c.name or '').lower()),
    )

    result: dict[int, int] = {}
    used: set[int] = set()
    for cid, n in (fixed or {}).items():
        if cid in by_id:
            result[cid] = n
        used.add(n)
    for ch in ordered:
        if ch.id in result:
            continue
        if main and getattr(ch, 'number_pinned', False) and ch.number is not None and ch.number not in used:
            result[ch.id] = ch.number
            used.add(ch.number)
    used |= _reserved_provider_numbers(main=main) | set(reserved)
    cursor = start
    for ch in ordered:
        if ch.id in result:
            continue
        while cursor in used:
            cursor += 1
        result[ch.id] = cursor
        used.add(cursor)
        cursor += 1
    return result


def _sort_by_assigned_chnum(channels, chnum_map: dict) -> None:
    """
    Sort a channel list in place by its resolved tvg-chno so playlist line
    order matches the numbers we emit.  Only used for feed-pool numbering
    (feed_chnum_start / namespace_start), where a manual reorder can make the
    assigned numbers diverge from master Channel.number order.
    """
    channels.sort(key=lambda c: chnum_sort_key(chnum_map.get(c.id)) + ((c.name or '').lower(),))


def _resolve_chnum_map(channels, *, feed_chnum_start: int = None,
                       namespace_start: int = None, feed_id: int = None,
                       bridge: bool = False):
    """Resolved tvg-chno for output, including provider-native numbers."""
    chnum_map, warnings = _resolve_app_chnum_map(
        channels, feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start, feed_id=feed_id, bridge=bridge,
    )
    from ..chnum import MASTER_SCOPE, feed_scope
    scope = feed_scope(feed_id) if feed_id is not None else (
        None if feed_chnum_start is not None else MASTER_SCOPE)
    return shown_numbers(channels, chnum_map, scope), warnings


def feed_number_kwargs(feed: Feed) -> dict:
    """The generator keyword arguments that number a playlist from a feed's rows."""
    return {'feed_chnum_start': feed.chnum_start, 'feed_id': feed.id}


def _resolve_app_chnum_map(channels, *, feed_chnum_start: int = None,
                           namespace_start: int = None, feed_id: int = None,
                           bridge: bool = False):
    """App-assigned numbers for a playlist's channels, read from channel_numbers
    (app.chnum): feed_id selects that feed's rows (the main numbers for the
    Default feed), otherwise the main numbers, which every master playlist
    (standard, Gracenote, mixed, bridge) reads. namespace_start and bridge no
    longer change anything. A channel without a row (turned on since the last
    settle) goes unnumbered until the rebuild's settle step. feed_chnum_start
    without feed_id numbers an unsaved feed for a preview, storing nothing."""
    from ..chnum import MASTER_SCOPE, feed_scope, plan_numbers, read_scope
    if feed_id is None and feed_chnum_start is not None:
        return plan_numbers(channels, feed_chnum_start), []
    scope = feed_scope(feed_id) if feed_id is not None else MASTER_SCOPE
    stored = read_scope(scope)
    return {ch.id: stored[ch.id] for ch in channels if ch.id in stored}, []


def get_global_chnum_overlaps() -> list[str]:
    """
    Return warnings for duplicate tvg-chno values.

    Master outputs are checked against themselves only — overlap between a
    master M3U and a feed M3U is expected (users subscribe to one OR the other,
    not both).  Feed outputs are checked against each other so that a user who
    subscribes to multiple feeds doesn't see duplicate channel numbers.
    """
    master_outputs: list[tuple[str, list, dict[int, int]]] = []
    std_feed_outputs: list[tuple[str, list, dict[int, int]]] = []
    gn_feed_outputs:  list[tuple[str, list, dict[int, int]]] = []
    # std/gn output pairs for unified-pool (chnum_start) feeds, which DO share a
    # single number range and so must be cross-checked against each other.
    unified_pairs:  list[tuple[tuple, tuple]] = []

    # Bridge-only channels are in the bridge playlists, not /m3u.
    bridge_ids = {cid for (cid,) in _build_channel_query({}, activity='drm_bridge')
                  .with_entities(Channel.id).all()}
    master_standard = [ch for ch in _selected_channel_stubs({}, gracenote=False)
                       if ch.id not in bridge_ids]
    master_standard_map, _ = _resolve_chnum_map(master_standard)
    master_outputs.append(('master /m3u', master_standard, master_standard_map))

    # The bridge playlists are added alongside these in split guide mode.
    master_bridge = [ch for ch in _selected_channel_stubs({}, gracenote=False)
                     if ch.id in bridge_ids]
    master_bridge_map, _ = _resolve_chnum_map(master_bridge)
    master_outputs.append(('master bridge playlists', master_bridge, master_bridge_map))
    master_bridge_gn = [ch for ch in _selected_channel_stubs({}, gracenote=True)
                        if ch.id in bridge_ids]
    master_bridge_gn_map, _ = _resolve_chnum_map(
        master_bridge_gn, namespace_start=_MASTER_GRACENOTE_START, bridge=True)
    master_outputs.append(('master Gracenote bridge playlists', master_bridge_gn, master_bridge_gn_map))

    master_gracenote = [ch for ch in _selected_channel_stubs({}, gracenote=True)
                        if ch.id not in bridge_ids]
    master_gracenote_map, _ = _resolve_chnum_map(
        master_gracenote,
        namespace_start=_MASTER_GRACENOTE_START,
    )
    master_outputs.append(('master /m3u/gracenote', master_gracenote, master_gracenote_map))

    feeds = Feed.query.filter_by(is_enabled=True).order_by(Feed.slug).all()
    for feed in feeds:
        filters = feed_to_query_filters(feed.filters or {})

        std_channels = _selected_channel_stubs(filters, gracenote=False)
        std_map, _ = _resolve_chnum_map(std_channels, **feed_number_kwargs(feed))
        std_out = (f'feed {feed.slug} /m3u', std_channels, std_map)

        gn_channels = _selected_channel_stubs(filters, gracenote=True)
        gn_map, _ = _resolve_chnum_map(gn_channels, **feed_number_kwargs(feed))
        gn_out = (f'feed {feed.slug} /m3u/gracenote', gn_channels, gn_map)
        if getattr(feed, 'guide_mode', None) == 'mixed':
            # One playlist carries both halves, so each half has to stay clear
            # of every other feed's standard AND Gracenote numbers.
            mixed_out = (f'feed {feed.slug} /m3u/mixed',
                         std_channels + gn_channels, {**std_map, **gn_map})
            std_feed_outputs.append(mixed_out)
            gn_feed_outputs.append(mixed_out)
        else:
            std_feed_outputs.append(std_out)
            gn_feed_outputs.append(gn_out)

        unified_pairs.append((std_out, gn_out))

    warnings: list[str] = []

    def _check(outputs):
        # seen maps chnum -> (output_name, ch.name, ch.id)
        # Same channel ID appearing in multiple feeds with the same pinned number
        # is not a real conflict — it's the same channel, just in multiple feeds.
        # Only warn when a genuinely different channel claims the same number.
        seen: dict[str, tuple[str, str, int]] = {}
        for output_name, channels, chnum_map in outputs:
            for ch in channels:
                chnum = chnum_map.get(ch.id)
                if not chnum:
                    continue
                # Provider numbers are strings ("206", "305.1"); compare as text
                # so a provider "206" and an app-assigned 206 are one number.
                chnum = str(chnum)
                previous = seen.get(chnum)
                if previous and previous[2] != ch.id:
                    warnings.append(
                        f"ch {chnum} is duplicated: {previous[1]} in {previous[0]} and "
                        f"{ch.name} in {output_name}"
                    )
                elif not previous:
                    seen[chnum] = (output_name, ch.name, ch.id)

    _check(master_outputs)
    # Across different feeds, check std feeds against each other and gracenote
    # feeds against each other.  Don't compare a std feed against an unrelated
    # gracenote feed — for namespace-numbered feeds the two live in separate
    # 10k blocks and a user adds both halves of a feed, not halves of two feeds.
    _check(std_feed_outputs)
    _check(gn_feed_outputs)
    # Within a feed, std and gracenote channels DO share one
    # unified pool, so a number used on both sides is a real collision.
    for std_out, gn_out in unified_pairs:
        _check([std_out, gn_out])

    # Two channels locked (number_pinned) to the same number never show up as
    # a literal duplicate above — the allocator (app.chnum)
    # silently bump the losing channel to a fresh number in every output, so the
    # per-output duplicate check above never sees the collision. Check the raw
    # pin state directly so a locked conflict doesn't stay invisible outside the
    # Channels admin page's red-number indicator.
    dupe_numbers = [
        row[0] for row in
        db.session.query(Channel.number)
        .filter(Channel.number_pinned == True, Channel.number.isnot(None))
        .group_by(Channel.number)
        .having(func.count(Channel.id) > 1)
        .all()
    ]
    dupe_decimal = [
        row[0] for row in
        db.session.query(Channel.pinned_chno)
        .filter(Channel.pinned_chno.isnot(None))
        .group_by(Channel.pinned_chno)
        .having(func.count(Channel.id) > 1)
        .all()
    ]
    for number in dupe_decimal:
        names = [ch.name for ch in Channel.query.filter_by(pinned_chno=number).order_by(Channel.name).all()]
        warnings.append(
            f"ch {number} is locked (🔒) by {len(names)} channels: {', '.join(names)}"
        )

    for number in dupe_numbers:
        names = [
            ch.name for ch in
            Channel.query.filter_by(number_pinned=True, number=number).order_by(Channel.name).all()
        ]
        warnings.append(
            f"ch {number} is locked (🔒) by {len(names)} channels: {', '.join(names)} "
            "— only one keeps that number, the rest are silently renumbered"
        )

    return warnings


def _channel_play_url(ch, base_url: str) -> str:
    source_name = ch.source.name
    channel_id = _url_quote(ch.source_channel_id, safe="")
    if source_name == 'cspan':
        return f'{base_url}/play/cspan/{channel_id}/proxy.m3u8'
    return f'{base_url}/play/{source_name}/{channel_id}.m3u8'


def _fc_player_play_url(ch, base_url: str) -> str:
    # Every channel, bridge-eligible or not, uses this one URL shape — the branch
    # (device trigger vs. normal resolve+302) happens entirely inside
    # play_fc_player_bridge (app/routes/play.py), invisible to whatever requests it.
    source_name = ch.source.name
    channel_id = _url_quote(ch.source_channel_id, safe="")
    return f'{base_url}/play/fc-player/{source_name}/{channel_id}.m3u8'

def _auto_play_url(ch, base_url: str) -> str:
    # /play/auto/... decides at tune time whether this channel goes straight to
    # its stream or through ah4c (play_auto in app/routes/play.py). C-SPAN's
    # proxied playlist lives at its own path and never needs the bridge, so it
    # keeps the URL every other playlist gives it.
    source_name = ch.source.name
    if source_name == 'cspan':
        return _channel_play_url(ch, base_url)
    channel_id = _url_quote(ch.source_channel_id, safe="")
    return f'{base_url}/play/auto/{source_name}/{channel_id}.m3u8'

def _auto_capture_play_url(ch, base_url: str) -> str:
    # /play/auto-capture/... is _auto_play_url's twin for the built-in capture
    # add-on: decided at tune time, a DRM channel goes to /play/capture/<id>.m3u8
    # and anything else straight to its stream (play_auto_capture in play.py).
    source_name = ch.source.name
    if source_name == 'cspan':
        return _channel_play_url(ch, base_url)
    channel_id = _url_quote(ch.source_channel_id, safe="")
    return f'{base_url}/play/auto-capture/{source_name}/{channel_id}.m3u8'


def row_birth(ch) -> str:
    """The row's created_at as digits: set once at insert, so it tells the same
    row apart from a later channel that reused its id."""
    created = getattr(ch, 'created_at', None)
    return created.strftime('%Y%m%d%H%M%S%f') if created else ''


def _channel_key_query(ch) -> str:
    """?src=&scid=&r= for a playlist URL that names a channel by its row id, or ''
    when the channel has no key. Row ids are reused (no AUTOINCREMENT: a deleted
    top row's id goes to the next new channel), so a DVR holding an older playlist
    could reach another channel by id alone. The id routes check this key
    (play.channel_for_keyed_id); r tells them a row whose source_channel_id was
    changed in place is still the same channel."""
    if not ch.source or not ch.source_channel_id:
        return ''
    query = (f'?src={_url_quote(ch.source.name, safe="")}'
             f'&scid={_url_quote(ch.source_channel_id, safe="")}')
    birth = row_birth(ch)
    return f'{query}&r={birth}' if birth else query


def _capture_play_url(ch, base_url: str, ext: str = 'm3u8') -> str:
    return f'{base_url}/play/capture/{ch.id}.{ext}{_channel_key_query(ch)}'


def _auto_charon_play_url(ch, base_url: str) -> str:
    # Charon's twin of _auto_capture_play_url: decided at tune time, a DRM channel
    # goes to /play/charon/<id>.ts and anything else straight to its stream
    # (play_auto_charon in play.py).
    source_name = ch.source.name
    if source_name == 'cspan':
        return _channel_play_url(ch, base_url)
    channel_id = _url_quote(ch.source_channel_id, safe="")
    return f'{base_url}/play/auto-charon/{source_name}/{channel_id}.m3u8'


def _charon_play_url(ch, base_url: str) -> str:
    # Resolved by /play/charon/<id>.ts (app/routes/charon.py), which 302s to the
    # Charon server's /stream/url for this channel's /watch page. Charon answers
    # MPEG-TS, and 503 itself when all of its tuners are busy.
    return f'{base_url}/play/charon/{ch.id}.ts{_channel_key_query(ch)}'


def _ah4c_play_url(ch, ah4c_base_url: str) -> str:
    # ah4c's own /play/tuner/<channel> — <channel> is the same "source:channel_id"
    # key fc_player_bridge already uses (trigger_channel's channel_key), which the
    # exported bmitune.sh splits apart and calls our /play/fc-player/... route with.
    # ':' is a valid unescaped path-segment character (RFC 3986 pchar), so only the
    # channel id half needs quoting.
    source_name = ch.source.name
    channel_id = _url_quote(ch.source_channel_id, safe="")
    return f'{ah4c_base_url}/play/tuner/{source_name}:{channel_id}'

def generate_m3u(filters: dict = None, base_url: str = None,
                 feed_chnum_start: int = None, namespace_start: int = None,
                 feed_id: int = None) -> str:
    """
    Standard XMLTV-backed playlist.
    Excludes channels with a valid Gracenote ID — those belong in /m3u/gracenote
    so Channels DVR doesn't mix EPG sources within a single M3U source.

    Channel numbering (tvg-chno): read from channel_numbers (app.chnum), the
    feed's rows with feed_id, else the main numbers (see _resolve_app_chnum_map).
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    channels = _selected_channels(filters, gracenote=False)

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap: %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    _kodi_props_cache: dict[str, dict] = {}
    lines = ['#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        attrs = [
            f'channel-id="{tvg_id}"',
            f'tvg-id="{tvg_id}"',
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        src_name = ch.source.name
        scraper_cls = _scraper_registry.get(src_name)
        per_ch_props = None
        if scraper_cls and ch.source_channel_id:
            per_ch_props = scraper_cls.get_kodi_props_for_channel(base_url, ch.source_channel_id)
        if per_ch_props is not None:
            for prop_key, prop_val in per_ch_props.items():
                lines.append(f'#KODIPROP:{prop_key}={prop_val}')
        else:
            if src_name not in _kodi_props_cache:
                if scraper_cls and hasattr(scraper_cls, 'get_kodi_props'):
                    try:
                        _kodi_props_cache[src_name] = scraper_cls.get_kodi_props(base_url, ch.source.config or {})
                    except TypeError:
                        _kodi_props_cache[src_name] = scraper_cls.get_kodi_props(base_url)
                else:
                    _kodi_props_cache[src_name] = getattr(scraper_cls, 'kodi_props', {}) if scraper_cls else {}
            for prop_key, prop_val in _kodi_props_cache[src_name].items():
                lines.append(f'#KODIPROP:{prop_key}={prop_val}')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(_channel_play_url(ch, base_url))

    return '\n'.join(lines)


def generate_fc_player_m3u(filters: dict = None, base_url: str = None,
                            feed_chnum_start: int = None, namespace_start: int = None,
                            feed_id: int = None, gracenote: bool | None = False,
                            ah4c_base_url: str = None, adbtuner_base_url: str = None,
                            adbtuner_list_id: int = None, with_drm_matches: bool = False,
                            bridge_method: str | None = None) -> str:
    """
    FastChannels Player (app/fc_player/) DRM-bridge playlist.

    Bridge-only: exactly the requires_drm_bridge channels from DRM_BRIDGE_TRUSTED_SOURCES,
    not the whole trusted source. Meant to be imported alongside the regular feed M3U,
    not instead of it — the regular output already excludes anything requires_drm_bridge
    (_build_channel_query's default 'active' selection — see its docstring), so the two
    are complementary sets with no overlap. An earlier version pulled in every channel
    from a trusted source whether it needed the bridge or not, which meant duplicates for
    anyone importing both; see git history if that wider behavior is ever wanted back.

    No #KODIPROP lines — that's inputstream.adaptive-specific and irrelevant here;
    Channels DVR doesn't need them and never sees the raw manifest/license URLs.

    gracenote=False — excludes channels with a Gracenote ID; emits tvg-id so the guide
                       pairs with our XMLTV /epg.xml.
    gracenote=True  — only channels with a Gracenote ID; emits tvc-guide-stationid so
                       Channels DVR routes guide data through Gracenote.
    gracenote=None  — both sets in one playlist (a feed in mixed guide mode);
                       tvc-guide-stationid where there is a Gracenote ID, else tvg-id.

    ah4c_base_url — when set, every entry points at ah4c's own /play/tuner/<channel>
                    (see _ah4c_play_url) instead of our /play/fc-player/... route, so
                    playback routes through ah4c's HDMI capture instead of the single
                    fixed encoder_url. Channel selection/guide data is unaffected.
    adbtuner_base_url + adbtuner_list_id — the same, through ADBTuner's
                    /stream/passthrough/<list_id>/<channel-id> (app/adbtuner.py).
                    ADBTuner keys its passthrough channels on the channel-id
                    attribute of the playlist it polls, which this writes.
    with_drm_matches — also list every Paramount+ match (ADBTuner's source list
                    only). A match's format is only known at tune time, so it
                    stays in the regular playlists; a Widevine one is redirected
                    to ADBTuner then (_drm_event_handoff), which can only play
                    keys it has polled.
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')
    ah4c_base_url = (ah4c_base_url or '').rstrip('/') or None
    adbtuner_base_url = (adbtuner_base_url or '').rstrip('/') or None
    if adbtuner_base_url and not adbtuner_list_id:
        raise ValueError('adbtuner_base_url needs adbtuner_list_id')
    if bridge_method is None:
        bridge_method = 'adbtuner' if adbtuner_base_url else ('ah4c' if ah4c_base_url else 'hdmi')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    # requires_drm_bridge channels only — NOT the whole trusted source. The normal
    # feed M3U already excludes these (_build_channel_query's default 'active'
    # selection drops anything requires_drm_bridge — see its docstring), so this
    # and that are complementary sets with zero overlap: import both and every
    # channel from a trusted source appears exactly once. An earlier version of
    # this pulled in every channel from a trusted source, bridge-eligible or not,
    # which meant duplicates for anyone importing both — the non-bridge channels
    # already have a home in the regular feed output.
    channels = []
    _seen = set()
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id in _seen or (ch.source.name if ch.source else None) not in DRM_BRIDGE_TRUSTED_SOURCES:
            continue
        if not source_uses_bridge(ch.source, bridge_method):
            continue
        if gracenote and not _parse_gracenote_id(ch):
            continue
        if gracenote is False and _has_gracenote_claim(ch):
            continue
        if gracenote is None and _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        channels.append(ch)
        _seen.add(ch.id)
    if with_drm_matches:
        channels.extend(ch for ch in _paramount_match_channels()
                        if ch.id not in _seen and source_uses_bridge(ch.source, bridge_method))

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
        bridge=True,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (fc-player): %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = ['#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        gracenote_id = _parse_gracenote_id(ch) if gracenote is not False else None
        guide_attr = (f'tvc-guide-stationid="{gracenote_id}"'
                      if gracenote_id else f'tvg-id="{tvg_id}"')
        attrs = [
            f'channel-id="{tvg_id}"',
            guide_attr,
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        if adbtuner_base_url:
            from ..adbtuner import stream_url as _adbtuner_stream_url
            lines.append(_adbtuner_stream_url(adbtuner_base_url, adbtuner_list_id, tvg_id))
        elif ah4c_base_url:
            lines.append(_ah4c_play_url(ch, ah4c_base_url))
        else:
            lines.append(_fc_player_play_url(ch, base_url))

    return '\n'.join(lines)


def _paramount_match_channels() -> list:
    """Enabled Paramount+ match channels, any format."""
    from ..scrapers.paramount import EVENT_CHANNEL_PREFIX
    return (Channel.query.join(Source)
            .filter(Source.name == 'paramount', Source.is_enabled.is_(True),
                    Channel.is_active.is_(True), Channel.is_enabled.is_(True),
                    Channel.source_channel_id.like(f'{EVENT_CHANNEL_PREFIX}%'))
            .all())


def _fc_player_bridge_channels(filters: dict, bridge_method: str = 'ah4c') -> list:
    """A feed's FastChannels Player bridge channels, both guide types: the
    requires_drm_bridge channels from DRM_BRIDGE_TRUSTED_SOURCES, minus any
    with a gracenote_id that is set but malformed (same rule as the mixed
    playlist — see _apply_guide_partition)."""
    channels, seen = [], set()
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id in seen or (ch.source.name if ch.source else None) not in DRM_BRIDGE_TRUSTED_SOURCES:
            continue
        if not source_uses_bridge(ch.source, bridge_method):
            continue
        if _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        channels.append(ch)
        seen.add(ch.id)
    return channels


def _capture_bridge_channels(filters: dict) -> list:
    """A feed's channels for the built-in capture add-on, both guide types: the
    bridge-only channels Chrome can play (_prismcast_capturable), minus sources
    whose license servers refuse Linux Chrome (capture.INCOMPATIBLE_SOURCES) and
    any malformed gracenote_id (same rule as _fc_player_bridge_channels)."""
    from .. import capture
    restricted = capture.restricted_channel_ids()
    channels, seen = [], set()
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id in seen or not _prismcast_capturable(ch) or ch.id in restricted:
            continue
        if not source_uses_bridge(ch.source, 'capture'):
            continue
        if ch.source and ch.source.name in capture.INCOMPATIBLE_SOURCES:
            continue
        if _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        channels.append(ch)
        seen.add(ch.id)
    return channels


def generate_capture_m3u(filters: dict = None, base_url: str = None, *,
                         gracenote: bool | None = False, **number_kwargs) -> str:
    """Bridge-only playlist for the built-in capture add-on (app/capture): the
    PrismCast playlist's channels and guide partition, with each DRM entry at
    /play/capture/<id>.m3u8 and the sources Linux Chrome can't play left out.
    gracenote False/True/None as in generate_prismcast_m3u."""
    from .. import capture
    base = (base_url or '').rstrip('/')
    # Bridge-only playlists follow the Bridge page's Stream format. The combined
    # playlist (_auto_capture_play_url) stays HLS: it shares a Channels DVR source
    # with standard HLS channels.
    ext = 'ts' if capture.read_config()['stream_format'] == 'ts' else 'm3u8'
    return generate_prismcast_m3u(
        filters, base_url=base_url, prismcast_url='', gracenote=gracenote,
        bridge_url_for=lambda ch: _capture_play_url(ch, base, ext),
        exclude_sources=capture.INCOMPATIBLE_SOURCES,
        exclude_channel_ids=capture.restricted_channel_ids(),
        bridge_method='capture', **number_kwargs)


def _charon_bridge_channels(filters: dict) -> list:
    """A feed's channels for a Charon server, both guide types: the PrismCast
    playlist's channels (a real Chrome on Windows plays what PrismCast's does, the
    sources Linux Chrome can't included), minus the sites only Built-in Capture
    signs in to, and any malformed gracenote_id."""
    from ..capture import SITE_SOURCES
    channels, seen = [], set()
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id in seen or not _prismcast_capturable(ch):
            continue
        if not source_uses_bridge(ch.source, 'charon'):
            continue
        if ch.source and ch.source.name in SITE_SOURCES:
            continue
        if _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        channels.append(ch)
        seen.add(ch.id)
    return channels


def generate_charon_m3u(filters: dict = None, base_url: str = None, *,
                        gracenote: bool | None = False, **number_kwargs) -> str:
    """Bridge-only playlist for a Charon server: the PrismCast playlist's channels
    and guide partition, each DRM entry at /play/charon/<id>.ts. MPEG-TS, so its
    Channels DVR source must be MPEG-TS. gracenote False/True/None as in
    generate_prismcast_m3u."""
    from ..capture import SITE_SOURCES
    base = (base_url or '').rstrip('/')
    return generate_prismcast_m3u(
        filters, base_url=base_url, prismcast_url='', gracenote=gracenote,
        bridge_url_for=lambda ch: _charon_play_url(ch, base),
        exclude_sources=SITE_SOURCES, bridge_method='charon', **number_kwargs)


_COMBINED_BRIDGES = {
    # via: (bridge channel selector, per-channel play URL)
    'ah4c': (lambda f: _fc_player_bridge_channels(f, bridge_method='ah4c'), _auto_play_url),
    'capture': (_capture_bridge_channels, _auto_capture_play_url),
    'charon': (_charon_bridge_channels, _auto_charon_play_url),
}


def combined_channel_count(filters: dict, via: str = 'ah4c') -> int:
    """How many channels generate_combined_m3u emits for these filters."""
    filters = filters or {}
    select, _url = _COMBINED_BRIDGES[via]
    bridge_ids = {ch.id for ch in select(filters)}
    standard = [ch for ch in _selected_channels(filters, gracenote='mixed') if ch.id not in bridge_ids]
    return len(standard) + len(bridge_ids)


def combined_ah4c_channel_count(filters: dict) -> int:
    """How many channels generate_combined_ah4c_m3u emits for these filters."""
    return combined_channel_count(filters, 'ah4c')


def generate_combined_ah4c_m3u(filters: dict = None, base_url: str = None, *,
                               feed_chnum_start: int = None, namespace_start: int = None,
                               feed_id: int = None) -> str:
    """The whole feed in one playlist with its bridge channels through ah4c; see
    generate_combined_m3u."""
    return generate_combined_m3u(filters, base_url, via='ah4c', feed_chnum_start=feed_chnum_start,
                                 namespace_start=namespace_start, feed_id=feed_id)


def generate_combined_m3u(filters: dict = None, base_url: str = None, *, via: str = 'ah4c',
                          feed_chnum_start: int = None, namespace_start: int = None,
                          feed_id: int = None) -> str:
    """
    One playlist for a whole feed: the mixed-guide standard channels plus the
    bridge channels, so Channels DVR needs a single Custom Source. Every entry is
    an "auto" URL decided when the DVR tunes — a bridge channel goes through the
    bridge, anything else straight to its stream — so a channel keeps its URL if
    it starts or stops needing the bridge.

      via='ah4c'    — FastChannels Player bridge channels, /play/auto/... (_auto_play_url)
      via='capture' — built-in capture add-on channels, /play/auto-capture/...
                      (_auto_capture_play_url)
      via='charon'  — Charon server channels, /play/auto-charon/...
                      (_auto_charon_play_url)

    Only a bridge that refuses tunes when full makes this safe. A source has one
    stream limit, so it can't cap the bridge channels without capping the free
    ones too. ah4c tracks its own tuners and answers HTTP 500 when they are all
    busy; the capture route answers 503 once its tuners are all in use. The
    fixed-encoder path would switch its one device out from under a recording.

    The source has to be registered as MPEG-TS: Channels DVR rejects ah4c's
    transport stream in an HLS-type source ("Detected MPEG-TS instead of HLS
    playlist") but plays HLS channels fine in an MPEG-TS-type one.

    Guide and numbering follow generate_mixed_m3u — tvc-guide-stationid where
    there is a Gracenote ID, else tvg-id, one number pool — so it pairs with
    the feed's regular /epg.xml. No #KODIPROP lines, as in the bridge playlists.
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    select_bridge, play_url = _COMBINED_BRIDGES[via]
    bridge_channels = select_bridge(filters)
    bridge_ids = {ch.id for ch in bridge_channels}
    channels = [ch for ch in _selected_channels(filters, gracenote='mixed') if ch.id not in bridge_ids]
    channels += bridge_channels

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (combined %s): %s', via, w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = ['#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        gracenote_id = _parse_gracenote_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        guide_attr = (f'tvc-guide-stationid="{gracenote_id}"'
                      if gracenote_id else f'tvg-id="{tvg_id}"')
        attrs = [
            f'channel-id="{tvg_id}"',
            guide_attr,
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(play_url(ch, base_url))

    return '\n'.join(lines)


def generate_native_m3u(filters: dict = None, base_url: str = None,
                        feed_chnum_start: int = None, namespace_start: int = None,
                        feed_id: int = None, include_description: bool = True,
                        epg_url: str = None) -> str:
    """
    Native (scraped-only) playlist — all feed channels, standard play URLs.

    Includes channels regardless of Gracenote status; uses scraped EPG data.
    Intended to be paired with the native XMLTV endpoint, not the Gracenote
    or standard split variants.

    include_description=False omits the tvg-description/tvc-guide-description
    attributes entirely (the blurb is channel-level only; program data rides in
    the EPG XML). Threadfin/Plex bridges bleed that long comma-bearing value into
    the channel name, so the native artifact is generated without it — cleaner than
    emitting-then-stripping the rendered text.

    epg_url, when given, is advertised in the header (url-tvg / x-tvg-url) so
    generic IPTV players load the guide without a separate EPG URL (#79). Only
    the native pair gets this: every native line carries a tvg-id the native
    XMLTV covers, while the split and mixed variants rely on Gracenote ids.
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    channels = _selected_channels(filters, gracenote=None)

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (native): %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = [f'#EXTM3U url-tvg="{_esc(epg_url)}" x-tvg-url="{_esc(epg_url)}"' if epg_url else '#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        attrs = [
            f'channel-id="{tvg_id}"',
            f'tvg-id="{tvg_id}"',
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description and include_description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(_channel_play_url(ch, base_url))

    return '\n'.join(lines)


def generate_gracenote_m3u(filters: dict = None, base_url: str = None,
                            feed_chnum_start: int = None, namespace_start: int = None,
                            feed_id: int = None) -> str:
    """
    Gracenote-backed playlist for Channels DVR.

    Only includes channels with a valid Gracenote ID (from channel.gracenote_id
    or the legacy "{play_id}|{gracenote_id}" slug encoding).
    Uses tvc-guide-stationid so Channels DVR routes guide data through Gracenote
    rather than our XMLTV — the two cannot be mixed per source.

    Channel numbering follows the same rules as generate_m3u.
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    channels = _selected_channels(filters, gracenote=True)

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (gracenote): %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = ['#EXTM3U']
    for ch in channels:
        gracenote_id = _parse_gracenote_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        attrs = [
            f'channel-id="{_tvg_id(ch)}"',
            f'tvc-guide-stationid="{gracenote_id}"',
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(_channel_play_url(ch, base_url))

    return '\n'.join(lines)


def generate_mixed_m3u(filters: dict = None, base_url: str = None,
                       feed_chnum_start: int = None, namespace_start: int = None,
                       feed_id: int = None) -> str:
    """
    EXPERIMENTAL: single-source playlist mixing Gracenote and XMLTV guide
    mappings, per Channels DVR's beta "mixed mappings" Custom Source support
    (community.getchannels.com/t/46907). Older Channels DVR builds treat a
    Custom Source's guide data as all-Gracenote or all-XMLTV, which is why
    generate_m3u / generate_gracenote_m3u exist as a hard split; on a server
    with the beta enabled, this single playlist can replace both.

    Includes exactly the channels generate_m3u and generate_gracenote_m3u carry
    between them (see _apply_guide_partition).
    Per channel: tvc-guide-stationid when a Gracenote ID is present (mode !=
    'off'), else tvg-id — so it pairs with the same /epg.xml the standard
    M3U uses; that XMLTV output already omits program data for Gracenote-
    claimed channels, which is exactly what a mixed source needs.

    Channel numbering is a single pool (no std/gracenote namespace split) —
    there's only one playlist now, so there's nothing to keep separate.
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    channels = _selected_channels(filters, gracenote='mixed')

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (mixed): %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = ['#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        gracenote_id = _parse_gracenote_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        guide_attr = (f'tvc-guide-stationid="{gracenote_id}"'
                      if gracenote_id else f'tvg-id="{tvg_id}"')
        attrs = [
            f'channel-id="{tvg_id}"',
            guide_attr,
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(_channel_play_url(ch, base_url))

    return '\n'.join(lines)


# Sources FastChannels forces to native-HLS playback (AES-128; see
# api.py _get_playback_info ~ "playback_mode = 'native'"). Chrome has no native
# HLS, so PrismCast's headless Chrome can't play them — exclude from the bridge.
_PRISMCAST_INCAPABLE_SOURCES = {'pluto', 'fubo', 'roku', 'discovery_tve'}
# Stream types with no browser playback path: snapshot feeds, and muxed MPEG-TS
# (e.g. HDHomeRun OTA — MPEG-2/AC-3, which Chrome can't decode).
_PRISMCAST_UNSUPPORTED_TYPES = {'mjpeg', 'jpeg_snapshot', 'mpegts', 'ts'}
# PrismCast site profile for the /watch page: presses 'f' to trigger fullscreen so
# the captured video fills the frame (otherwise the tab stays windowed and the
# picture is letterboxed inside the output). See /play?url=...&profile=<name>.
_PRISMCAST_PROFILE = 'keyboardFullscreen'


def _source_is_drm_capable(source_name: str | None) -> bool:
    from ..scrapers import registry as _reg
    return _reg.source_is_drm_capable(source_name)


def _drm_bridge_capable_source_names() -> list[str]:
    from ..scrapers import registry as _reg
    return _reg.drm_capable_source_names()


def _all_channels_drm_source_names() -> list[str]:
    from ..scrapers import registry as _reg
    return [
        name for name, cls in _reg.get_all().items()
        if getattr(cls, 'license_url', None)
        and getattr(cls, 'all_channels_require_drm_bridge', False)
    ]


def _prismcast_capturable(ch) -> bool:
    """True if PrismCast's headless Chrome can render+capture this channel's
    /watch page.

    DRM / DASH channels are served to the watch page as DASH+Widevine (EME), which
    Chrome renders regardless of the native-HLS source exclusion — but only when the
    source actually has license handling, else EME can't complete and capture is black.
    Plain channels fall back to the source rule: AES-128 native-HLS sources can't play
    in Chrome, and non-browser stream types (snapshot/MPEG-TS) never can."""
    stype = (ch.stream_type or '').strip().lower()
    if stype in _PRISMCAST_UNSUPPORTED_TYPES:
        return False
    drm = bool(getattr(ch, 'requires_drm_bridge', False)) \
        or (getattr(ch, 'disable_reason', None) or '').startswith('DRM')
    if drm or stype == 'dash':
        return _source_is_drm_capable(ch.source.name if ch.source else None)
    if ch.source and ch.source.name in _PRISMCAST_INCAPABLE_SOURCES:
        return False
    return True


def _needs_prismcast_bridge(ch) -> bool:
    """True only for channels a normal IPTV client can't play directly — i.e. DRM,
    which needs a browser (EME) to decrypt. Everything else (plain/AES-128 HLS,
    MP4, MPEG-TS) plays fine straight from the /play proxy, so it skips PrismCast
    entirely — no capture slot, no transcode, full quality."""
    if (ch.stream_type or '').strip().lower() == 'dash':
        return True
    if getattr(ch, 'requires_drm_bridge', False):
        return True
    if (getattr(ch, 'disable_reason', None) or '').startswith('DRM'):
        return True
    return False


def _prismcast_bridge_url(ch, prismcast_url: str, inner_base_url: str) -> str:
    # DRM -> route through PrismCast's headless Chrome (EME decrypt + capture).
    # profile=keyboardFullscreen makes PrismCast press 'f', which the /watch
    # page turns into a real fullscreen; without it, capture may stay windowed.
    watch_url = f'{inner_base_url}/watch/{ch.id}{_channel_key_query(ch)}'
    return f'{prismcast_url}/play?url={_url_quote(watch_url, safe="")}&profile={_PRISMCAST_PROFILE}'


def _prismcast_bridge_ts_url(ch, base_url: str) -> str:
    # MPEG-TS variant: resolved server-side by /play/prismcast/<id>.ts (app/routes/play.py),
    # which triggers the same PrismCast capture and 302s to its raw-TS sibling path
    # instead of the HLS one — for fallback chains that need a consistent TS container.
    return f'{base_url}/play/prismcast/{ch.id}.ts{_channel_key_query(ch)}'


def _apituner_channel_id(ch) -> str:
    """Match APITuner 0.1.36's merge_catalog in apituner/fastchannels.py.

    Both M3U IDs use this UUID, even when the user renames or renumbers the
    channel. The default JSON spacing and escaping are part of the UUID input.
    """
    key = json.dumps((ch.source.name, ch.source_channel_id))
    return uuid.uuid5(uuid.NAMESPACE_URL, 'apituner:fastchannels:' + key).hex


def _unique_raw_streams(channels, external_entries: dict | None) -> dict[str, str]:
    """A bare channel-id must identify one stream and one local bridge channel."""
    raw = (external_entries or {}).get('raw_channel_id') or {}
    if not raw or not any(ch.source_channel_id in raw for ch in channels):
        return {}
    # Check the full catalog even for a ?source= request. Otherwise filtering
    # out one provider could send its stream to another with the same ID.
    ids = (_build_channel_query({}, activity='drm_bridge')
           .with_entities(Channel.source_channel_id).order_by(None)
           .group_by(Channel.source_channel_id).having(func.count() == 1))
    unique = {}
    for (channel_id,) in ids:
        streams = set(raw.get(channel_id, ()))
        if len(streams) == 1:
            unique[channel_id] = streams.pop()
    return unique


def _external_playlist_url(ch, external_entries: dict | None, raw_streams: dict[str, str]) -> str:
    """The external tuner playlist's stream URL for this channel, or ''."""
    if not external_entries:
        return ''
    by_num_name = external_entries.get('by_num_name') or {}
    by_tvg_id = external_entries.get('by_tvg_id') or {}
    by_channel_id = external_entries.get('by_channel_id') or {}
    num = str(ch.number) if getattr(ch, 'number', None) is not None else ''
    name = ch.name or ''
    url = by_tvg_id.get(_tvg_id(ch)) or ''
    if not url and ch.source and ch.source_channel_id:
        url = (by_channel_id.get(f'{ch.source.name}:{ch.source_channel_id}')
               or by_channel_id.get(f'{ch.source.name}.{ch.source_channel_id}')
               or by_channel_id.get(_apituner_channel_id(ch))
               or raw_streams.get(ch.source_channel_id))
    if not url:
        url = by_num_name.get((num, name)) or ''
    return url


def generate_bridge_m3u(filters: dict = None, base_url: str = None,
                        external_entries: dict | None = None,
                        feed_chnum_start: int = None, namespace_start: int = None,
                        feed_id: int = None) -> str:
    """One bridge playlist for every bridge method.

    Each DRM channel's entry follows its source's bridge_method choice: Auto uses
    an external tuner entry when one exists, else the first enabled native method
    that can play the channel; an explicit method sends the channel only to that
    method's URL. This is the playlist a consumer like coax can read instead of
    caring which bridge each source uses.
    """
    from .. import capture as _capture
    from .. import fc_player_bridge as _fcpb
    from ..drm_bridge import PLAYER_METHODS, method_serves_source, source_bridge_method

    filters = filters or {}
    base = (base_url or '').rstrip('/')
    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True
    ah4c_url = (_s.effective_fc_player_bridge_ah4c_url() or '').strip().rstrip('/')
    adbtuner_url = (_s.effective_adbtuner_url() or '').strip().rstrip('/')
    adbtuner_list_id = _s.adbtuner_list_id
    capture_ext = 'ts' if _capture.read_config().get('stream_format') == 'ts' else 'm3u8'
    methods_ready = {
        'charon': bool(_s.charon_capture_configured()),
        'external': bool(_fcpb.external_player_configured(_s)),
        'prismcast': bool(_s.prismcast_capture_configured()),
        'capture': bool(_capture.is_active()),
        'hdmi': bool(_fcpb.hdmi_bridge_active(_s)),
        'ah4c': bool(_fcpb.ah4c_bridge_active(_s)),
        'adbtuner': bool(_fcpb.adbtuner_bridge_active(_s)),
    }
    restricted_ids = _capture.restricted_channel_ids()
    candidates = _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all()
    raw_streams = _unique_raw_streams(candidates, external_entries)

    def _eligible(ch, method: str) -> bool:
        source = ch.source
        source_name = source.name if source else ''
        if not methods_ready.get(method) or not method_serves_source(method, source_name):
            return False
        if method in ('charon', 'prismcast'):
            return _prismcast_capturable(ch)
        if method == 'capture':
            return _prismcast_capturable(ch) and ch.id not in restricted_ids
        return method == 'external' or method in PLAYER_METHODS

    def _url_for(ch) -> str:
        chosen = source_bridge_method(ch.source)
        order = ([chosen] if chosen else
                 ['external', 'ah4c', 'adbtuner', 'hdmi', 'capture', 'prismcast', 'charon'])
        for method in order:
            if not _eligible(ch, method):
                continue
            if method == 'external':
                if url := _external_playlist_url(ch, external_entries, raw_streams):
                    return url
                continue
            if method == 'charon':
                return _charon_play_url(ch, base)
            if method == 'capture':
                return _capture_play_url(ch, base, capture_ext)
            if method == 'prismcast':
                return _prismcast_bridge_ts_url(ch, base)
            if method == 'ah4c':
                return _ah4c_play_url(ch, ah4c_url)
            if method == 'adbtuner':
                from ..adbtuner import stream_url as _adbtuner_stream_url
                return _adbtuner_stream_url(adbtuner_url, adbtuner_list_id, _tvg_id(ch))
            if method == 'hdmi':
                return _fc_player_play_url(ch, base)
        return ''

    channels = []
    seen = set()
    for ch in candidates:
        if ch.id in seen:
            continue
        if not _needs_prismcast_bridge(ch) and not (ch.source and ch.source.name in DRM_BRIDGE_TRUSTED_SOURCES):
            continue
        if _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        url = _url_for(ch)
        if not url:
            continue
        channels.append((ch, url))
        seen.add(ch.id)

    chnum_map, warnings = _resolve_chnum_map(
        [ch for ch, _url in channels],
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
        bridge=True,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (bridge): %s', w)
    else:
        channels.sort(key=lambda item: (chnum_sort_key(chnum_map.get(item[0].id)),
                                        (item[0].name or '').lower()))

    multi_country_map = _source_multi_country_map([ch for ch, _url in channels])
    lines = ['#EXTM3U']
    for ch, url in channels:
        tvg_id = _tvg_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        gracenote_id = _parse_gracenote_id(ch)
        guide_attr = (f'tvc-guide-stationid="{gracenote_id}"'
                      if gracenote_id else f'tvg-id="{tvg_id}"')
        attrs = [
            f'channel-id="{tvg_id}"',
            guide_attr,
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
            attrs.append(f'channel-number="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        if ch.stream_info:
            vcodec, acodec = _tvc_stream_codecs(ch.stream_info)
            if vcodec:
                attrs.append(f'tvc-stream-vcodec="{vcodec}"')
            if acodec:
                attrs.append(f'tvc-stream-acodec="{acodec}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        lines.append(url)
    return '\n'.join(lines)


def generate_prismcast_m3u(filters: dict = None, base_url: str = None, *,
                           prismcast_url: str, inner_base_url: str = None,
                           feed_chnum_start: int = None, namespace_start: int = None,
                           feed_id: int = None, gracenote: bool | None = False, ts: bool = False,
                           bridge_url_for=None, exclude_sources: frozenset = frozenset(),
                           exclude_channel_ids: frozenset = frozenset(),
                           bridge_method: str | None = 'prismcast') -> str:
    """
    Bridge-only PrismCast playlist: exactly the DRM channels a normal client can't
    play (browser/EME required), wrapped through PrismCast's `/play?url=` endpoint
    with a fullscreen profile, so its headless Chrome renders the /watch/<id> page
    fullscreen (decrypting via EME) and re-streams clean, full-frame HLS.

    Not the whole catalog — meant to be imported alongside the regular feed M3U,
    not instead of it. The regular output already excludes anything
    requires_drm_bridge (_build_channel_query's 'active' selection — see its
    docstring), so the two are complementary sets with no overlap. An earlier
    version included every channel (DRM ones bridged, everything else at its
    normal direct URL), which meant duplicates for anyone importing both.

    Guide routing partitions the same way as generate_m3u / generate_gracenote_m3u:

      * gracenote=False — excludes channels with a Gracenote ID; emits tvg-id so
        the guide pairs with our XMLTV /epg.xml.
      * gracenote=True  — only channels with a Gracenote ID; emits
        tvc-guide-stationid so Channels DVR routes guide data through Gracenote.
      * gracenote=None  — both sets in one playlist (a feed in mixed guide
        mode); tvc-guide-stationid where there is a Gracenote ID, else tvg-id.

    prismcast_url   — PrismCast base, e.g. http://192.168.1.x:5589
    inner_base_url  — base URL PrismCast's Chrome uses to reach this server's
                      /watch pages; should be a secure context for DRM (loopback
                      or HTTPS). Falls back to base_url.
    ts              — if True, DRM-bridged entries point at our own
                      /play/prismcast/<id>.ts resolver (which 302s to PrismCast's
                      raw MPEG-TS capture output) instead of PrismCast's HLS
                      `/play?url=` trigger directly. Non-bridged entries are
                      unaffected — they're already whatever container the direct
                      /play proxy serves.
    bridge_url_for  — callable(ch) -> URL for DRM-bridged entries, replacing the
                      PrismCast URL; the built-in capture add-on uses this
                      (app/routes/capture.py). prismcast_url is then unused.
    exclude_sources — source names to leave out entirely (sources whose license
                      servers refuse that capture method).
    exclude_channel_ids — single channels to leave out (capture's output-restricted
                      channels, capture.restricted_channel_ids()).
    """
    filters  = filters or {}
    base_url = (base_url or '').rstrip('/')
    prismcast_url  = (prismcast_url or '').rstrip('/')
    inner_base_url = (inner_base_url or base_url).rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True

    # Bridge-only: channels the audit disabled purely for DRM but which a browser can
    # decrypt (DRM-capable source), NOT the whole catalog. They're absent from the
    # standard feed by construction (_build_channel_query's 'active' selection excludes
    # requires_drm_bridge — see its docstring), so this and that are complementary sets
    # with no overlap — meant to be imported alongside the regular feed M3U, not instead
    # of it. An earlier version unioned this in on top of the full standard selection,
    # which duplicated every non-DRM channel for anyone importing both.
    if bridge_url_for is None:      # PrismCast itself, not a caller with its own URLs
        from ..capture import SITE_SOURCES
        exclude_sources = exclude_sources | SITE_SOURCES
    channels = []
    _seen = set()
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id in _seen or not _prismcast_capturable(ch):
            continue
        if not source_uses_bridge(ch.source, bridge_method):
            continue
        if exclude_sources and ch.source and ch.source.name in exclude_sources:
            continue
        if exclude_channel_ids and ch.id in exclude_channel_ids:
            continue
        if gracenote and not _parse_gracenote_id(ch):
            continue
        if gracenote is False and _has_gracenote_claim(ch):
            continue
        if gracenote is None and _has_gracenote_claim(ch) and not _parse_gracenote_id(ch):
            continue
        channels.append(ch)
        _seen.add(ch.id)

    chnum_map, warnings = _resolve_chnum_map(
        channels,
        feed_chnum_start=feed_chnum_start,
        namespace_start=namespace_start,
        feed_id=feed_id if feed_chnum_start is not None else None,
        bridge=True,
    )
    if feed_chnum_start is None and namespace_start is None:
        for w in warnings:
            log.warning('chnum overlap (prismcast): %s', w)
    else:
        _sort_by_assigned_chnum(channels, chnum_map)

    multi_country_map = _source_multi_country_map(channels)
    lines = ['#EXTM3U']
    for ch in channels:
        tvg_id = _tvg_id(ch)
        display_name = _channel_display_name(ch, multi_country_map)
        # Guide routing: tvc-guide-stationid → Gracenote, tvg-id → our XMLTV.
        gracenote_id = _parse_gracenote_id(ch) if gracenote is not False else None
        guide_attr = (f'tvc-guide-stationid="{gracenote_id}"'
                      if gracenote_id else f'tvg-id="{tvg_id}"')
        attrs = [
            f'channel-id="{tvg_id}"',
            guide_attr,
            f'tvg-name="{_esc(display_name)}"',
            f'group-title="{_esc(ch.category or ch.source.display_name)}"',
        ]
        if ch.logo_url:
            attrs.append(f'tvg-logo="{proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url}"')
        chnum = chnum_map.get(ch.id)
        if chnum:
            attrs.append(f'tvg-chno="{chnum}"')
        if ch.description:
            attrs.append(f'tvg-description="{_esc(ch.description)}"')
            attrs.append(f'tvc-guide-description="{_esc(ch.description)}"')
        guide_cat = _tvc_guide_category(ch)
        if guide_cat:
            attrs.append(f'tvc-guide-categories="{guide_cat}"')
        _append_experimental_stream_attrs(attrs, _s)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{_sanitize(display_name)}')
        if _needs_prismcast_bridge(ch) and _prismcast_capturable(ch):
            if bridge_url_for is not None:
                lines.append(bridge_url_for(ch))
            else:
                lines.append(_prismcast_bridge_ts_url(ch, base_url) if ts
                             else _prismcast_bridge_url(ch, prismcast_url, inner_base_url))
        else:
            # Non-DRM → direct play proxy, same URL the standard M3U emits.
            lines.append(_channel_play_url(ch, base_url))

    return '\n'.join(lines)


def _tvg_id(ch) -> str:
    # '<source>.<id>'; a channel of a source folded into Free Networks keeps
    # its old '<old source>.<id>' (app/folded_sources.py).
    return folded_sources.tvg_id(ch)


def _try_fix_mojibake(s: str) -> str:
    """Fix UTF-8 bytes that were decoded as Latin-1 (up to two rounds)."""
    for _ in range(2):
        try:
            fixed = s.encode('latin-1').decode('utf-8')
            if fixed == s:
                break
            s = fixed
        except (UnicodeEncodeError, UnicodeDecodeError):
            break
    return s


def _sanitize(s: str | None) -> str:
    """Strip control characters from text (safe for both M3U attributes and XML text nodes)."""
    if not s:
        return ''
    # Most guide text is already clean ASCII.  In that case none of the
    # mojibake repair, character remapping, whitespace cleanup or control
    # stripping below can change it; skipping those steps matters when the
    # XML generator calls this hundreds of thousands of times per artifact.
    if s.isascii() and s.isprintable() and '  ' not in s and s == s.strip():
        return s
    s = _try_fix_mojibake(s)
    s = s.translate(_WIN1252_REMAP)
    s = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]+', '', s)  # strip remaining C0 controls
    s = re.sub(r'[\r\n\t]+', ' ', s)
    s = re.sub(r'  +', ' ', s).strip()
    return s


def _esc(s):
    """Sanitize and replace double quotes for use inside M3U attribute values."""
    return _sanitize(s).replace('"', "'")


# Channels DVR tvc-guide-categories accepted values: Movie, Sports event, Series
_GUIDE_CATEGORY_MAP = {
    'movie':      'Movie',
    'movies':     'Movie',
    'sports':     'Sports event',
    'sport':      'Sports event',
    'series':     'Series',
    'tv shows':   'Series',
    'television': 'Series',
}


def _tvc_guide_category(ch) -> str | None:
    return _GUIDE_CATEGORY_MAP.get((ch.category or '').lower())


_VALID_VCODECS = {'h264', 'mpeg2', 'hevc'}


def _append_experimental_stream_attrs(attrs: list[str], settings: AppSettings) -> None:
    if bool(getattr(settings, 'm3u_rewrite_timestamps', False)):
        attrs.append('tvc-stream-timestamps="rewrite"')


def _tvc_stream_codecs(stream_info: dict) -> tuple[str | None, str | None]:
    """Return (vcodec, acodec) strings for tvc-stream-vcodec/acodec, or None if unknown.
    Only emits values Channels DVR recognises; 'unknown' and unrecognised codecs are suppressed.
    """
    raw = (stream_info.get('video_codec') or '').lower()
    vcodec = raw if raw in _VALID_VCODECS else None
    acodec = None
    variants = stream_info.get('variants') or []
    if variants:
        codecs_str = (variants[0].get('codecs') or '').upper()
        if 'AAC' in codecs_str:
            acodec = 'aac'
        elif 'AC3' in codecs_str or 'AC-3' in codecs_str:
            acodec = 'ac3'
    return vcodec, acodec
