from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import csv
import io
import os
import math
import re
import unicodedata
from urllib.parse import urlsplit
from types import SimpleNamespace
from flask import Blueprint, Response, abort, current_app, jsonify, render_template, request
from sqlalchemy import select, case, func, or_
from sqlalchemy.orm import load_only, defer
from ..extensions import db
from .. import folded_sources
from .. import admin_auth
from ..models import Source, Channel, Feed, AppSettings, Program, SourceCache
from ..chnum import MASTER_SCOPE
from ..generators.m3u import (
    _apply_event_filter,
    _build_channel_query,
    shown_numbers,
    _drm_bridge_query_filters,
    _has_gracenote_claim,
    feed_to_query_filters,
    filter_match_clauses,
)
from ..scrapers import registry as _scraper_registry
from ..lite import channels_for_ui, source_visible, ui_context
from ..channel_tags import event_channel_clause, event_filter_clause, sport_filter_clause
from ..sports import KNOWN_SPORTS, UNKNOWN_SPORT
from ..drm_bridge import DRM_BRIDGE_TRUSTED_SOURCES
from .. import fc_player_bridge as _fc_player_bridge
from ..source_config import (
    build_setup_checklist,
    has_meaningful_source_config,
    is_source_config_complete,
    public_base_url_config,
)
from ..timezone_utils import format_datetime, timezone_choices, timezone_health
from ..url import public_base_url, detected_base_url
from ..tve.accounts import shared_tve_account
from ..tve.mvpd.hulu import shared_status as hulu_shared_status
from ..tve.providers import saved_providers, tve_provider_choices as provider_choices

admin_bp = Blueprint('admin', __name__, template_folder='../templates')


def _fc_player_ip_display(adb_address: str | None) -> str:
    """Render the stored "host:5555" adb address back to a bare IP for the admin field
    — the port is always :5555 (not user-overridable), so there's never a port suffix
    to preserve."""
    if not adb_address:
        return ''
    return urlsplit(f'http://{adb_address}').hostname or ''


def _base_duplicate_name(name: str) -> str:
    s = unicodedata.normalize('NFKD', name or '')
    s = ''.join(ch for ch in s if not unicodedata.combining(ch))
    s = s.casefold()
    s = s.replace('&', ' and ')
    s = s.replace('’', "'")
    s = re.sub(r'\s+presented\s+by\s+.+$', '', s).strip()
    s = re.sub(r'\s+by\s+.+$', '', s).strip()
    s = re.sub(r'[^a-z0-9]+', ' ', s)
    s = re.sub(r'\s+', ' ', s).strip()
    return s


def _canonical_duplicate_name(name: str) -> str:
    s = _base_duplicate_name(name)
    return s


def _soft_duplicate_name(name: str) -> str:
    s = _base_duplicate_name(name)
    s = re.sub(r'\b(channel|tv|network)\s*$', '', s).strip()
    s = re.sub(r'\s+', ' ', s).strip()
    return s


def _source_on_clause():
    """Channels whose source is switched on. Playlists and Custom Channels keep
    their channels while off, so the admin lists leave those out unless that
    source is asked for by name."""
    return Channel.source_id.in_(select(Source.id).where(Source.is_enabled == True))


def _duplicate_name_sets() -> tuple[set[str], set[str], set[int]]:
    name_rows = (
        db.session.query(Channel.name, Channel.source_id, Channel.country)
        .filter(Channel.name != None, Channel.name != '', _source_on_clause())
        .all()
    )
    # strict_by_key → list of (name, source_id, country) tuples
    strict_by_key: dict[str, list] = defaultdict(list)
    soft_by_key: dict[str, set[str]] = defaultdict(set)

    for name, source_id, country in name_rows:
        clean = (name or '').strip()
        if not clean:
            continue
        strict_key = _canonical_duplicate_name(clean)
        if strict_key:
            strict_by_key[strict_key].append((clean, source_id, country))
        soft_key = _soft_duplicate_name(clean)
        if soft_key:
            soft_by_key[soft_key].add(clean)

    duplicate_names: set[str] = set()
    cross_region_names: set[str] = set()

    for key, entries in strict_by_key.items():
        if len(entries) <= 1:
            continue
        source_ids = {e[1] for e in entries}
        if len(source_ids) > 1:
            # Multiple sources → real duplicate regardless of region
            duplicate_names.update(e[0] for e in entries)
        else:
            # Single source — check if it's just the same channel in multiple regions
            countries = {e[2] for e in entries}
            if len(countries) > 1:
                # Same source, different regions → softer flag (DUP?)
                cross_region_names.update(e[0] for e in entries)
            else:
                # Same source, same region → real duplicate
                duplicate_names.update(e[0] for e in entries)

    possible_names: set[str] = set()
    for names in soft_by_key.values():
        if len(names) > 1:
            possible_names.update(names)
    possible_names.update(cross_region_names)
    possible_names.difference_update(duplicate_names)

    # Gracenote-based duplicate detection: channels sharing a GN ID across
    # multiple sources but with different names (missed by name normalizers).
    gn_rows = (
        db.session.query(Channel.id, Channel.name, Channel.gracenote_id, Channel.source_id)
        .filter(Channel.gracenote_id != None, Channel.gracenote_id != '', _source_on_clause())
        .all()
    )
    gn_by_id: dict[str, list] = defaultdict(list)
    for cid, cname, gn, sid in gn_rows:
        gn_by_id[gn].append((cid, (cname or '').strip(), sid))

    gn_duplicate_ids: set[int] = set()
    for gn, entries in gn_by_id.items():
        if len({e[2] for e in entries}) < 2:
            continue  # all from same source — not cross-source
        canonical_keys = {_canonical_duplicate_name(e[1]) for e in entries if e[1]}
        if len(canonical_keys) <= 1:
            continue  # names already identical — caught by name matching
        for cid, cname, _ in entries:
            if cname not in duplicate_names:
                gn_duplicate_ids.add(cid)

    return duplicate_names, possible_names, gn_duplicate_ids


def _default_feed_chnum_map_full() -> dict[int, int]:
    """The numbers the Default feed shows, by channel id (the master numbers
    when the Default feed is off). Channels the Default feed leaves out have
    no entry here and show a dash."""
    from ..chnum import MASTER_SCOPE, feed_scope, read_scope
    default_feed = Feed.query.filter_by(slug='default', is_enabled=True).first()
    return read_scope(feed_scope(default_feed) if default_feed else MASTER_SCOPE)


def _chnum_titles(page_items, main_map: dict) -> dict[int, str]:
    """Hover text for the Channels page number: the channel's number in the
    Default feed and /m3u, then in each feed that numbers it on its own."""
    from ..models import ChannelNumber
    from ..generators.m3u import shown_numbers
    if not page_items:
        return {}
    feeds = dict(Feed.query.filter(Feed.is_enabled == True, Feed.slug != 'default')
                 .order_by(Feed.name).with_entities(Feed.id, Feed.name).all())
    by_id = {ch.id: ch for ch in page_items}
    per_feed: dict[int, dict[int, int]] = {}
    feed_locked: dict[int, set[int]] = {}
    if feeds:
        rows = (db.session.query(ChannelNumber.scope_id, ChannelNumber.channel_id,
                                 ChannelNumber.number, ChannelNumber.locked)
                .filter(ChannelNumber.channel_id.in_(list(by_id)),
                        ChannelNumber.scope_id.in_(list(feeds)),
                        ChannelNumber.released_at.is_(None))
                .all())
        for scope_id, cid, n, locked in rows:
            per_feed.setdefault(scope_id, {})[cid] = n
            if locked:
                feed_locked.setdefault(scope_id, set()).add(cid)
    shown = {fid: shown_numbers([by_id[c] for c in nums], nums, fid)
             for fid, nums in per_feed.items()}
    titles = {}
    for cid in by_id:
        lines = [f'Default feed and /m3u: {main_map.get(cid) or "not numbered"}']
        lines += [f'{name}: {shown[fid][cid]}'
                  + (' (locked in this feed)' if cid in feed_locked.get(fid, ()) else '')
                  for fid, name in feeds.items() if cid in shown.get(fid, {})]
        if len(lines) == 1:
            lines.append('In no other feed.')
        titles[cid] = '\n'.join(lines)
    return titles


def _provider_numbered_ids(items) -> set[int]:
    """Channels in `items` whose number comes from their provider (e.g. DirecTV
    channel numbers on) rather than a lock of the user's own -- shown as locked."""
    from ..generators.m3u import _provider_number_sources
    sources = _provider_number_sources()
    if not sources:
        return set()
    return {
        ch.id for ch in items
        if ch.source is not None and ch.source.name in sources
        and (ch.provider_number or '').strip()
        and not ch.number_pinned and not ch.pinned_chno
    }


def _decimal_lock_conflict_ids(items) -> set[int]:
    """Channels in `items` whose decimal lock (pinned_chno) another channel shares."""
    from sqlalchemy import func as _func
    shared = {
        row[0]
        for row in db.session.query(Channel.pinned_chno)
        .filter(Channel.pinned_chno.isnot(None))
        .group_by(Channel.pinned_chno)
        .having(_func.count(Channel.id) > 1)
        .all()
    }
    return {ch.id for ch in items if ch.pinned_chno and ch.pinned_chno in shared}


def _sort_ids_by_shown_number(q, full_map: dict, *, descending: bool) -> list[int]:
    """Channel ids matched by `q`, ordered by the number the Channels page
    shows (see _page_default_feed_chnum_map), name as tiebreak, unnumbered last."""
    from types import SimpleNamespace
    from ..generators.m3u import chnum_sort_key
    rows = q.with_entities(
        Channel.id, Channel.name, Channel.number, Channel.number_pinned,
        Channel.pinned_chno, Channel.provider_number, Source.name.label('source_name'),
    ).all()
    stubs = [
        SimpleNamespace(id=r.id, name=r.name, number=r.number, number_pinned=r.number_pinned,
                        pinned_chno=r.pinned_chno, provider_number=r.provider_number,
                        source=SimpleNamespace(name=r.source_name))
        for r in rows
    ]
    shown = shown_numbers(stubs, full_map, MASTER_SCOPE)

    def name_key(name):
        n = (name or '').lower()
        for article in ('the ', 'an ', 'a '):
            if n.startswith(article):
                return n[len(article):]
        return n

    numbered = [st for st in stubs if shown.get(st.id) not in (None, '')]
    unnumbered = [st for st in stubs if shown.get(st.id) in (None, '')]
    numbered.sort(key=lambda st: (chnum_sort_key(shown.get(st.id)), name_key(st.name)), reverse=descending)
    unnumbered.sort(key=lambda st: name_key(st.name))
    return [st.id for st in numbered + unnumbered]


class _IdListPagination:
    """Minimal stand-in for Flask-SQLAlchemy's Pagination over a pre-ordered id list."""
    def __init__(self, ids: list[int], *, page: int, per_page: int):
        self.total = len(ids)
        self.per_page = per_page
        self.pages = max(1, math.ceil(self.total / per_page)) if self.total else 0
        self.page = page
        page_ids = ids[(page - 1) * per_page: page * per_page] if page >= 1 else []
        by_id = {ch.id: ch for ch in Channel.query.filter(Channel.id.in_(page_ids)).all()} if page_ids else {}
        self.items = [by_id[cid] for cid in page_ids if cid in by_id]
        self.has_prev = page > 1
        self.has_next = page < self.pages
        self.prev_num = page - 1 if self.has_prev else None
        self.next_num = page + 1 if self.has_next else None


def _page_default_feed_chnum_map(page_items, full_map: dict | None = None) -> dict[int, int | str]:
    """Display numbers for one admin page -- includes provider-native numbers
    (DirecTV "305.1"), unlike _default_feed_chnum_map_full(), which callers
    persist or compare as integers."""
    if not page_items:
        return {}
    full_map = shown_numbers(page_items, full_map if full_map is not None else _default_feed_chnum_map_full(),
                             MASTER_SCOPE)
    page_ids = {ch.id for ch in page_items}
    return {channel_id: chnum for channel_id, chnum in full_map.items() if channel_id in page_ids}


def _language_clause(value):
    """SQLAlchemy filter for the channels language filter, or None for 'all'.

    Owns the '__en'/'__non_en' English / Non-English grouping sentinels so a
    future language-grouping option only has to be added in one place (the
    admin route, the bulk API, and the bulk worker all route through here).
    '!= en' excludes NULL in SQL, matching the non-English facet count.
    """
    if not value:
        return None
    if value == '__en':
        return Channel.language == 'en'
    if value == '__non_en':
        return Channel.language != 'en'
    return Channel.language == value


def _category_clause(values):
    """SQLAlchemy filter for the channels category multi-filter, or None for 'all'.

    `values` is a list of category names (a bare string is also accepted for
    backward compatibility). The '__none__' sentinel matches channels with no
    category. Owning the multi-select semantics here keeps the admin route, the
    bulk API, and the guide route in sync.
    """
    if not values:
        return None
    if isinstance(values, str):
        values = [values]
    # Drop empty/blank entries: a stray `?category=` would otherwise become
    # `IN ('')` and match zero rows instead of meaning "no category filter".
    values = [v for v in values if v and v.strip()]
    if not values:
        return None
    named = [v for v in values if v != '__none__']
    clauses = []
    if named:
        clauses.append(Channel.category.in_(named))
    if '__none__' in values:
        clauses.append(Channel.category == None)
    if not clauses:
        return None
    return db.or_(*clauses) if len(clauses) > 1 else clauses[0]


def _network_clause(source_name, network):
    """SQLAlchemy filter for one network of Free Networks or Free Events, or None.

    Both bundle many networks under one source; their channel IDs are
    "<network>.<id>", so a network is a prefix match on source_channel_id.
    Ignored for any other source, so a leftover ?network= never empties a view.
    Shared by the Channels and Guide pages and the bulk API.
    """
    if source_name not in folded_sources.NETWORK_HOSTS or not network:
        return None
    return Channel.source_channel_id.startswith(f'{network}.', autoescape=True)


def _network_facets(source_name, source_channel_ids):
    """(key, name, count) per network of a Free Networks / Free Events source
    present in the given source_channel_ids, sorted by name."""
    if source_name not in folded_sources.NETWORK_HOSTS:
        return []
    names = folded_sources.network_display_names(source_name)
    counts = {}
    for scid in source_channel_ids:
        key = (scid or '').split('.', 1)[0]
        counts[key] = counts.get(key, 0) + 1
    return sorted(
        ((key, names[key], n) for key, n in counts.items() if key in names),
        key=lambda n: n[1].lower(),
    )


def _apply_admin_feed_membership_filters(query, feed: Feed):
    """Apply a feed's membership rules without forcing enabled/active output constraints."""
    filters = feed_to_query_filters(feed.filters or {})
    query = _apply_event_filter(query, filters)
    if channel_ids := filters.get('channel_ids'):
        # A channel pinned into the feed but absent from its explicit whitelist should
        # still count as a member here — same gap as the M3U/EPG generators had (see
        # _drm_bridge_query_filters), just for plain membership instead of drm_bridge
        # activity specifically. Confirmed live 2026-08-21.
        if pinned_ids := filters.get('pinned_channel_ids'):
            channel_ids = list(set(channel_ids) | set(pinned_ids))
        query = query.filter(Channel.id.in_(channel_ids))
        return query
    match = filter_match_clauses(filters)
    # Pins join past the match filters, as in the feed's own playlists.
    if match:
        match_expr = db.and_(*match)
        if pinned_ids := filters.get('pinned_channel_ids'):
            match_expr = db.or_(match_expr, Channel.id.in_(pinned_ids))
        query = query.filter(match_expr)
    if excluded_ids := filters.get('excluded_channel_ids'):
        query = query.filter(Channel.id.notin_(excluded_ids))
    return query


def _site_source(ch) -> bool:
    """A channel only a signed-in provider website can play (not in PrismCast playlists)."""
    from ..capture import SITE_SOURCES
    return bool(ch.source and ch.source.name in SITE_SOURCES)


def _feed_split_counts(feed: Feed) -> dict[str, int]:
    """Per-feed channel counts for the admin feeds page, split standard/Gracenote/
    bridged/trusted the same way the real M3U generators do.

    Partitions via _has_gracenote_claim() — the exact function generate_m3u/
    generate_prismcast_m3u/generate_fc_player_m3u use — rather than a separate SQL
    reimplementation. An earlier SQL-side approximation (`slug LIKE '%|%'`, no format
    validation) diverged from the real Python check for any channel name that happens
    to contain a literal pipe without being the legacy Roku gracenote-encoded slug
    format (confirmed live 2026-08-25: "Hell's Kitchen | Kitchen Nightmares", "FOX
    LOCAL Dallas | Fort Worth") — those got miscounted here while the actual M3U
    output was always correct, since the generators never used the SQL version.
    """
    filters = feed_to_query_filters(feed.filters or {})

    active_channels = _build_channel_query(_drm_bridge_query_filters(filters)).all()
    bridged_channels = _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all()

    gn_count = sum(1 for ch in active_channels if _has_gracenote_claim(ch))
    total = len(active_channels)
    std_count = total - gn_count

    bridged_count = len(bridged_channels)
    bridged_gn = sum(1 for ch in bridged_channels if _has_gracenote_claim(ch))

    # PrismCast and the FastChannels Player device bridge (standard + ah4c) are both
    # bridge-only now — exactly the DRM channels a normal client can't play, not the
    # whole catalog/source. They're meant to be imported alongside the regular feed
    # M3U, not instead of it: the standard query above already excludes anything
    # requires_drm_bridge, so these and that are complementary counts with no overlap.
    # The FastChannels Player bridge is narrower than PrismCast in one more way: only
    # sources confirmed to actually decrypt through it (see app/drm_bridge.py).
    bridge_trusted = [ch for ch in bridged_channels if ch.source and ch.source.name in DRM_BRIDGE_TRUSTED_SOURCES]
    bridge_trusted_count = len(bridge_trusted)
    bridge_trusted_gn = sum(1 for ch in bridge_trusted if _has_gracenote_claim(ch))

    # Built-in capture: what generate_capture_m3u carries (Chrome-playable bridge
    # channels, minus the sources that refuse Linux Chrome).
    from .. import capture as _capture
    from ..generators.m3u import _prismcast_capturable
    restricted = _capture.restricted_channel_ids()
    capture_channels = [ch for ch in bridged_channels
                        if _prismcast_capturable(ch) and ch.id not in restricted
                        and not (ch.source and ch.source.name in _capture.INCOMPATIBLE_SOURCES)]
    capture_gn = sum(1 for ch in capture_channels if _has_gracenote_claim(ch))

    # Charon: what generate_charon_m3u carries (PrismCast's channels).
    from ..generators.m3u import _charon_bridge_channels
    charon_channels = _charon_bridge_channels(filters)
    charon_gn = sum(1 for ch in charon_channels if _has_gracenote_claim(ch))

    return {
        'standard_count': std_count,
        'gracenote_count': gn_count,
        'total_count': total,
        'bridged_count': bridged_count,
        'prismcast_count': sum(1 for ch in bridged_channels if not _site_source(ch) and not _has_gracenote_claim(ch)),
        'prismcast_gracenote_count': sum(1 for ch in bridged_channels if not _site_source(ch) and _has_gracenote_claim(ch)),
        'drm_bridge_count': bridge_trusted_count - bridge_trusted_gn,
        'drm_bridge_gracenote_count': bridge_trusted_gn,
        'capture_count': len(capture_channels) - capture_gn,
        'capture_gracenote_count': capture_gn,
        'charon_count': len(charon_channels) - charon_gn,
        'charon_gracenote_count': charon_gn,
    }


def _epg_freshness_meta(sources, now=None):
    """Per-source EPG freshness keyed by source id.

    'pending' = EPG has never succeeded under the last_epg_success_at clock
    (NULL on fresh installs; heals on the next successful EPG run). 'stale' =
    the last successful EPG refresh is older than 2× the scrape interval, i.e.
    channels may keep refreshing while the EPG phase silently fails or hangs.
    Only meaningful for interval-scheduled sources (cron / never-scraped skipped).
    """
    now = now or datetime.now(timezone.utc)
    meta = {}
    for s in sources:
        # Staleness only matters for sources actively expected to scrape on an
        # interval — skip disabled sources (won't scrape) and cron/never-scraped.
        if not s.is_enabled or not s.scrape_interval or s.scrape_cron:
            continue
        last = s.last_epg_success_at
        if last is not None and last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        age_min = (now - last).total_seconds() / 60 if last else None
        meta[s.id] = {
            'pending': last is None,
            'stale': age_min is not None and age_min > 2 * s.scrape_interval,
        }
    return meta


# Priority-ordered signal states for a source, worst first. Drives the
# dashboard status board: ('state', 'label') where state is the colour key.
def _source_health(s, epg_stale, now):
    if s.name == 'custom':
        return ('custom', 'Custom') if s.is_enabled else ('off', 'Off')
    if not s.is_enabled:
        return ('off', 'Off')
    if s.last_error:
        return ('error', 'Error')
    if epg_stale:
        return ('warn', 'Guide stale')
    if s.last_scraped_at is None:
        return ('pending', 'Pending')
    nxt = s.next_scrape_at()
    if nxt is not None:
        if nxt.tzinfo is None:
            nxt = nxt.replace(tzinfo=timezone.utc)
        # >10m past due means it isn't merely queued behind another scrape.
        if (now - nxt).total_seconds() > 600:
            return ('warn', 'Overdue')
    return ('live', 'Active')


def _humanize_age(dt, now):
    """Short relative time for the dashboard snapshot: 'just now', '7m', '3h', '5d'."""
    if dt is None:
        return 'never'
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    secs = max(0, (now - dt).total_seconds())
    if secs < 90:
        return 'just now'
    if secs < 3600:
        return f'{int(secs // 60)}m ago'
    if secs < 86400:
        return f'{int(secs // 3600)}h ago'
    if secs < 604800:
        return f'{int(secs // 86400)}d ago'
    return dt.strftime('%b %-d')


# Grouped by what it takes to get a source's channels. Whether they play in
# any player or only through FastChannels Player is a separate per-source
# badge (_source_channel_mix), since every group has both kinds.
_SOURCE_CATEGORY_ORDER = ('fast', 'network', 'account', 'premium', 'tve', 'local', 'custom', 'retired')
_SOURCE_CATEGORY_LABELS = {
    'fast': 'Free Sources', 'network': 'Direct from Networks', 'account': 'Free with an Account',
    'premium': 'Subscription Sources', 'tve': 'TV Provider Sources', 'local': 'Local Antenna',
    'custom': 'Custom Sources', 'retired': 'Retired Sources',
}
# A short line beside a group header, where the label alone doesn't say what's in it.
_SOURCE_CATEGORY_HINTS = {
    'fast': 'Apps that bundle many channels',
    'network': "Streams from the networks' own websites",
}


def _source_channel_mix(sources, scrapers):
    """Per source id, what its active channels are: `play` (enabled, plays in
    any player), `drm` (enabled, FastChannels Player only), `off` (disabled,
    with `off_reasons` by disable_reason, '' = switched off by hand), plus a
    playback `kind` for the badge: 'clear', 'drm' or 'some'. Read from the
    scraper's DRM flags and the channels themselves, so it can't drift from
    what plays. Audits mark dead and not-authorized channels inactive; they
    still count here (as off), since the source still lists them."""
    mix = {}
    for source_id, enabled, bridge, reason, n in db.session.query(
        Channel.source_id, Channel.is_enabled, Channel.requires_drm_bridge, Channel.disable_reason,
        func.count(Channel.id),
    ).filter(or_(Channel.is_active.is_(True), Channel.disable_reason.in_(('Dead', 'NotAuthorized')))).group_by(
        Channel.source_id, Channel.is_enabled, Channel.requires_drm_bridge, Channel.disable_reason,
    ):
        m = mix.setdefault(source_id, {'play': 0, 'drm': 0, 'off': 0, 'off_reasons': {}, 'bridge': 0})
        if bridge or (reason or '').startswith('DRM'):
            m['restricted'] = m.get('restricted', 0) + n
        if bridge:
            m['bridge'] += n
        if not enabled:
            m['off'] += n
            m['off_reasons'][reason or ''] = m['off_reasons'].get(reason or '', 0) + n
        elif bridge:
            m['drm'] += n
        else:
            m['play'] += n
    out = {}
    for s in sources:
        cls = scrapers.get(s.name)
        m = mix.get(s.id) or {'play': 0, 'drm': 0, 'off': 0, 'off_reasons': {}, 'bridge': 0}
        m['total'] = m['play'] + m['drm'] + m['off']
        # Decided from what the scraper declares, so it shows before the first
        # scrape or audit, and without a DRM bridge set up (requires_drm_bridge
        # is only ever set when one is): a scraper that fetches DRM licenses
        # (license_url) carries DRM channels.
        if s.name == 'custom' or cls is None:
            m['kind'] = 'clear'
        elif getattr(cls, 'all_channels_require_drm_bridge', False) or (m['total'] and m['bridge'] == m['total']):
            m['kind'] = 'drm'
            # Without a bridge their flags are cleared, but none of them plays anywhere.
            m['drm'] += m['play']
            m['play'] = 0
        elif getattr(cls, 'license_url', None) or m['bridge']:
            m['kind'] = 'some'
        else:
            m['kind'] = 'clear'
        # Whether DRM is one question (license_url, above); whether FastChannels
        # Player can play it is another: only sources tested decrypting through
        # it are on DRM_BRIDGE_TRUSTED_SOURCES. The rest are PrismCast only.
        m['fc_player'] = s.name in DRM_BRIDGE_TRUSTED_SOURCES
        # Played on the provider's own website: neither of the above applies.
        from ..capture import SITE_SOURCES
        m['capture_only'] = s.name in SITE_SOURCES
        out[s.id] = m
    return out


_OFF_REASON_LABELS = {'': 'switched off', 'Dead': 'off (dead stream)', 'NotAuthorized': 'off (not in your plan)',
                      'DRM': 'off (DRM)'}


def _mix_title(m):
    """The channel bar's hover text."""
    parts = []
    if m['play']:
        parts.append(f"{m['play']} play{'s' if m['play'] == 1 else ''} in any player")
    if m['drm']:
        parts.append(f"{m['drm']} need{'s' if m['drm'] == 1 else ''} FastChannels Player (DRM)")
    for reason, n in sorted(m['off_reasons'].items(), key=lambda kv: -kv[1]):
        parts.append(f"{n} {_OFF_REASON_LABELS.get(reason, 'off (' + reason.lower() + ')')}")
    return ' · '.join(parts) or 'No channels yet'


def _humanize_until(dt, now):
    """Short time until `dt`: 'now', 'in 7m', 'in 3h', 'in 2d'."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    secs = (dt - now).total_seconds()
    if secs < 60:
        return 'now'
    if secs < 3600:
        return f'in {int(secs // 60)}m'
    if secs < 86400:
        return f'in {int(secs // 3600)}h'
    return f'in {int(secs // 86400)}d'


def _source_status_line(s, *, cfg_status, epg, cfm, retired, mix, now, tz_name, bridge_ready=True, fill=None,
                        signed_in=None, capture_refused=False):
    """The one line under a source: the most important thing about it right
    now, worst first, and a hover title with the detail. state is the dot's
    colour: ok | warn | error | setup | pending | info."""
    def local(dt):
        return format_datetime(dt, timezone_name=tz_name) if dt else 'never'

    if retired:
        days = retired['days_left']
        return {'state': 'info', 'text': f"Shut down upstream · removed from this list in {days} day{'' if days == 1 else 's'}",
                'title': 'This service no longer exists and its scraper was removed.'}
    if s.last_error:
        first = s.last_error.strip().splitlines()[0] if s.last_error.strip() else 'Last scrape failed'
        return {'state': 'error', 'text': first if len(first) <= 110 else first[:107] + '…', 'title': s.last_error}
    if cfg_status == 'required':
        return {'state': 'setup', 'text': 'Needs setup — open Configure to sign in or add details',
                'title': 'This source needs settings before it can scrape.'}
    if mix['total'] and mix['off'] == mix['total'] and set(mix['off_reasons']) == {'NotAuthorized'}:
        if signed_in is False:
            # Nobody has signed in: the channels aren't missing from a plan, they need a sign-in.
            return {'state': 'warn', 'text': 'Not signed in — sign in to play these channels',
                    'title': 'Every channel here needs a TV provider sign-in and none has been made yet. '
                             'Sign in from Configure or under Settings → TV Everywhere; the channels switch back on after.',
                    'link': ('/admin/settings#settings-section-tve', 'Sign in →')}
        return {'state': 'warn', 'text': 'Not included in your TV plan — no channel here can play',
                'title': 'Every channel answered "not authorized" for the signed-in account.'}
    if mix['kind'] == 'drm' and not bridge_ready and capture_refused:
        return {'state': 'warn',
                'text': f"Can't play yet: {s.ui_name} refuses Built-in Capture, and no other DRM bridge is set up",
                'title': f"{s.ui_name}'s license server refuses Linux Chrome, which Built-in Capture runs. "
                         'Its channels play through FastChannels Player, PrismCast or Charon.',
                'link': ('/admin/bridge', 'Set up the Bridge →')}
    if mix['kind'] == 'drm' and not bridge_ready:
        return {'state': 'warn', 'text': 'Can\'t play yet: every channel here is DRM and no DRM bridge is set up',
                'title': 'DRM channels play only through a DRM bridge (FastChannels Player or PrismCast).',
                'link': ('/admin/bridge', 'Set up the Bridge →')}
    if s.last_scraped_at is None:
        return {'state': 'pending', 'text': 'Waiting for its first scrape', 'title': ''}

    detail = [f'Scraped {local(s.last_scraped_at)}']
    if s.last_epg_success_at:
        detail.append(f'guide {local(s.last_epg_success_at)}')
    if s.last_channel_fetch_at:
        detail.append(f'channel list {local(s.last_channel_fetch_at)}')
    detail.append('clock-aligned schedule' if s.scrape_cron
                  else (f'every {s.scrape_interval} min' if s.scrape_interval else 'manual only'))
    title = ' · '.join(detail)
    if epg and epg.get('stale'):
        return {'state': 'warn', 'text': f'Guide hasn\'t updated in {_humanize_age(s.last_epg_success_at, now).removesuffix(" ago")}',
                'title': 'The channel list keeps refreshing but the guide step is failing. ' + title}
    if cfm and cfm.get('stale'):
        return {'state': 'warn', 'text': f'Channel list hasn\'t refreshed in {_humanize_age(s.last_channel_fetch_at, now).removesuffix(" ago")}',
                'title': title}
    nxt = s.next_scrape_at()
    if nxt is not None:
        if nxt.tzinfo is None:
            nxt = nxt.replace(tzinfo=timezone.utc)
        if (now - nxt).total_seconds() > 600:
            return {'state': 'warn', 'text': f'Scrape overdue — was due {_humanize_age(nxt, now)}', 'title': title}
    when = f'next {_humanize_until(nxt, now)}' if nxt else ('clock-aligned' if s.scrape_cron else 'manual only')
    pending = ' · guide arrives with the next scrape' if epg and epg.get('pending') else ''
    if not pending and fill and fill.get('waiting') and fill.get('total'):
        # Staged first fill (Roku): a capped number of stations per scrape.
        waiting, total = fill['waiting'], fill['total']
        runs = -(-waiting // max(1, fill.get('per_run') or waiting))
        pending = f' · guide still filling ({total - waiting} of {total} channels)'
        title = (f'{waiting} channel{"" if waiting == 1 else "s"} still {"has" if waiting == 1 else "have"} no guide yet. '
                 f'To avoid being rate-limited, the guide is fetched for a limited number of channels per scrape; '
                 f'the rest arrive over the next {runs} scrape{"" if runs == 1 else "s"}. ' + title)
    return {'state': 'pending' if pending else 'ok', 'text': f'Updated {_humanize_age(s.last_scraped_at, now)} · {when}{pending}',
            'title': title, 'ts': s.last_scraped_at}


def _source_category(source, scrapers):
    if source.name == 'custom':
        return 'custom'
    if source.name not in scrapers and source.scraper_missing_since is not None:
        return 'retired'
    return getattr(scrapers[source.name], 'source_category', 'fast') if source.name in scrapers else 'fast'


def _group_sources(sources, scrapers):
    groups = {}
    for source in sources:
        category = _source_category(source, scrapers)
        groups.setdefault(category, []).append(source)
    order = {category: index for index, category in enumerate(_SOURCE_CATEGORY_ORDER)}
    return [
        {'category': category, 'label': _SOURCE_CATEGORY_LABELS.get(category, category.title()),
         'sources': sorted(items, key=lambda source: source.display_name.lower())}
        for category, items in sorted(groups.items(), key=lambda item: (order.get(item[0], 99), item[0]))
    ]


@admin_bp.route('/')
def dashboard():
    sources        = Source.query.order_by(func.lower(Source.display_name)).all()
    total_channels = Channel.query.filter_by(is_active=True, is_enabled=True).count()
    base_url       = public_base_url()
    feeds          = Feed.query.filter_by(is_enabled=True).order_by(Feed.name).all()
    app_settings   = AppSettings.get()
    all_scrapers   = _scraper_registry.get_all_including(s.name for s in sources)
    sources = [s for s in sources if source_visible(s, all_scrapers.get(s.name))]
    under_development = {
        name: getattr(cls, 'under_development', False)
        for name, cls in all_scrapers.items()
    }
    setup_checklist = build_setup_checklist(
        app_settings,
        {source.name: source for source in sources},
        all_scrapers,
    )
    count_rows = (
        db.session.query(Source.id, db.func.count(Channel.id))
        .join(Channel)
        .filter(
            Channel.is_active == True,
            Channel.is_enabled == True,
            Source.is_enabled == True,
            Source.epg_only == False,
            Channel.stream_url != None,
        )
        .group_by(Source.id)
        .all()
    )
    count_map = {source_id: count for source_id, count in count_rows}

    # Count channels in any non-default feed per source
    non_default_feeds = [f for f in feeds if f.slug != 'default']
    feed_member_map: dict[int, int] = {}
    if non_default_feeds:
        all_feed_channel_ids: set[int] = set()
        for feed in non_default_feeds:
            ids = (
                _build_channel_query(feed_to_query_filters(feed.filters or {}))
                .with_entities(Channel.id)
                .all()
            )
            all_feed_channel_ids.update(row[0] for row in ids)
        if all_feed_channel_ids:
            feed_count_rows = (
                db.session.query(Channel.source_id, db.func.count(Channel.id))
                .filter(Channel.id.in_(all_feed_channel_ids))
                .group_by(Channel.source_id)
                .all()
            )
            feed_member_map = {sid: cnt for sid, cnt in feed_count_rows}

    source_output_meta = {
        source.id: {
            'channel_count': count_map.get(source.id, 0),
            'feed_channel_count': feed_member_map.get(source.id, 0),
        }
        for source in sources
    }
    _now = datetime.now(timezone.utc)
    epg_meta = _epg_freshness_meta(sources, _now)
    source_health = {}
    source_updated = {}
    attention = live = 0
    for source in sources:
        state, label = _source_health(source, bool(epg_meta.get(source.id, {}).get('stale')), _now)
        source_health[source.id] = {'state': state, 'label': label}
        nxt = source.next_scrape_at()
        if nxt is not None and nxt.tzinfo is None:
            nxt = nxt.replace(tzinfo=timezone.utc)
        source_updated[source.id] = {
            'rel': _humanize_age(source.last_scraped_at, _now),
            'due': bool(source.is_enabled and nxt and nxt < _now),
        }
        if state in ('error', 'warn'):
            attention += 1
        elif state in ('live', 'pending', 'custom'):
            live += 1
    health_summary = {'attention': attention, 'live': live}
    enabled_sources = [s for s in sources if s.is_enabled]
    disabled_sources = [s for s in sources if not s.is_enabled]
    enabled_source_groups = _group_sources(enabled_sources, all_scrapers)
    disabled_source_groups = _group_sources(disabled_sources, all_scrapers)

    # Scheduler liveness: the scheduler runs in its own supervised process, so the
    # only way the web app knows it's alive is the heartbeat it stamps each tick.
    # Alarm if the heartbeat went stale, or never appeared while scrapes are
    # expected (enabled sources exist) — i.e. a crash loop that never ticked.
    from app.scheduler_health import read_heartbeat, STALE_AFTER_SECONDS
    _hb = read_heartbeat(current_app.config['REDIS_URL'])
    scheduler_health = {'ok': True, 'minutes': None}
    if _hb['stale']:
        scheduler_health = {'ok': False, 'minutes': int(_hb['age_seconds'] // 60)}
    elif not _hb['present'] and enabled_sources:
        scheduler_health = {'ok': False, 'minutes': None}
    # Nearly every source is US-only; from outside the US they fail in confusing
    # ways (GH #64). Non-blocking — first load kicks off the lookup in background.
    from app.geo_check import get_server_country
    server_country = get_server_country()
    # TV-provider sign-ins that lapsed and need a person to redo them (see
    # app/tve/signin_notice.py). Never let this break the dashboard.
    # "Since you last looked" card (app/whats_new.py). Never let it break the dashboard.
    try:
        from app.whats_new import build_whats_new
        whats_new = build_whats_new(all_scrapers, lite=bool(ui_context()['lite']))
    except Exception:  # noqa: BLE001
        current_app.logger.exception('[dashboard] could not build the whats-new card')
        whats_new = None
    try:
        from app.tve.signin_notice import pending_signins
        signins_needed = pending_signins()
    except Exception:  # noqa: BLE001
        current_app.logger.exception('[dashboard] could not read pending sign-ins')
        signins_needed = []
    # Split guide mode is being retired (GH #122): name the feeds still on it,
    # and catch a DVR still fetching the main Gracenote playlists by hand.
    split_feeds = [f for f in feeds if (f.guide_mode or 'split') != 'mixed']
    try:
        from app.xml_cache import main_gracenote_playlists_requested
        main_gracenote_in_use = main_gracenote_playlists_requested()
    except Exception:  # noqa: BLE001
        current_app.logger.exception('[dashboard] could not read Gracenote playlist use')
        main_gracenote_in_use = False
    return render_template('admin/dashboard.html', sources=sources,
                           whats_new=whats_new,
                           split_feeds=split_feeds,
                           main_gracenote_in_use=main_gracenote_in_use,
                           enabled_sources=enabled_sources, disabled_sources=disabled_sources,
                           enabled_source_groups=enabled_source_groups,
                           disabled_source_groups=disabled_source_groups,
                           total_channels=total_channels, base_url=base_url,
                           feeds=feeds, source_output_meta=source_output_meta,
                           epg_meta=epg_meta, source_health=source_health,
                           source_updated=source_updated,
                           under_development=under_development,
                           health_summary=health_summary,
                           setup_checklist=setup_checklist,
                           setup_complete_count=5 - len(setup_checklist),
                           setup_total_count=5,
                           tz_health=timezone_health(app_settings.timezone_name),
                           scheduler_health=scheduler_health,
                           server_country=server_country,
                           signins_needed=signins_needed,
                           now=_now)


@admin_bp.route('/sources')
def sources():
    all_scrapers   = _scraper_registry.get_all_including(
        name for (name,) in db.session.query(Source.name).all()
    )
    audit_enabled  = {
        name: getattr(cls, 'stream_audit_enabled', False)
        for name, cls in all_scrapers.items()
    }
    config_required = {
        name: getattr(cls, 'config_required', False)
        for name, cls in all_scrapers.items()
    }
    under_development = {
        name: getattr(cls, 'under_development', False)
        for name, cls in all_scrapers.items()
    }
    beta_sources = {
        name: getattr(cls, 'is_beta', False)
        for name, cls in all_scrapers.items()
    }
    # A short "what channels is this?" line for sources whose name alone doesn't
    # say (e.g. Versant → USA, E!, CNBC, …). Shown muted under the source name.
    network_hints = {
        name: (getattr(cls, 'ui_networks_hint', '') or '')
        for name, cls in all_scrapers.items()
    }
    source_categories = {
        name: getattr(cls, 'source_category', 'fast')
        for name, cls in all_scrapers.items()
    }
    source_interval_meta = {
        name: {
            'recommended': getattr(cls, 'scrape_interval', 360),
            'min': getattr(cls, 'min_scrape_interval', 30),
            'max': getattr(cls, 'max_scrape_interval', 10080),
        }
        for name, cls in all_scrapers.items()
    }

    def _config_status(source, cls):
        schema = getattr(cls, 'config_schema', [])
        if not schema:
            return 'none'
        if getattr(cls, 'config_required', False):
            return 'configured' if is_source_config_complete(source.name, cls, source.config or {}) else 'required'
        return 'configured' if has_meaningful_source_config(cls, source.config or {}) else 'optional'

    sources_list = Source.query.order_by(func.lower(Source.display_name)).all()
    visible_sources = [s for s in sources_list if source_visible(s, all_scrapers.get(s.name))]
    hidden_source_count = len(sources_list) - len(visible_sources)
    sources_list = visible_sources
    source_config_status = {
        s.id: _config_status(s, all_scrapers[s.name])
        for s in sources_list
        if s.name in all_scrapers
    }

    # Sources whose scraper module was deleted (e.g. an upstream FAST service
    # shut down) sit here for a grace period before auto-purge — see
    # purge_orphaned_sources() in worker.py. Surface the countdown directly on
    # the row so it doesn't need a click into Configure to be noticed.
    source_retired = {}
    _retired_sources = [s for s in sources_list if s.name not in all_scrapers and s.scraper_missing_since is not None]
    if _retired_sources:
        from ..worker import _SCRAPER_MISSING_GRACE_DAYS
        _now = datetime.now(timezone.utc)
        for s in _retired_sources:
            missing_since = s.scraper_missing_since
            if missing_since.tzinfo is None:
                missing_since = missing_since.replace(tzinfo=timezone.utc)
            purge_at = missing_since + timedelta(days=_SCRAPER_MISSING_GRACE_DAYS)
            source_retired[s.id] = {
                'purge_at': purge_at.isoformat(),
                # ceil, not floor: timedelta.days truncates, so a source with
                # 22 hours left (still short of the actual purge) would floor
                # to "0 days" — reading as "due today" a full day early.
                'days_left': max(0, math.ceil((purge_at - _now).total_seconds() / 86400)),
            }
            # No scraper class left to read source_category from, so group all
            # retired sources together at the bottom instead of falling into FAST.
            source_categories[s.name] = 'retired'

    # Channel-fetch freshness: only meaningful for sources that fetch the channel
    # list on a slower cadence than EPG (channel_refresh_hours > 0). NULL means
    # "not yet fetched under the new clock — heals on next scrape"; stale means
    # the full fetch hasn't run in over 2× the refresh window (the canary for the
    # EPG-only-runs-bump-the-clock bug).
    _now = datetime.now(timezone.utc)
    channel_fetch_meta = {}
    for s in sources_list:
        cls = all_scrapers.get(s.name)
        refresh_hours = getattr(cls, 'channel_refresh_hours', 0) if cls else 0
        if not refresh_hours or not s.scrape_interval:
            continue
        last = s.last_channel_fetch_at
        if last is not None and last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        age_hours = (_now - last).total_seconds() / 3600 if last else None
        channel_fetch_meta[s.id] = {
            'refresh_hours': refresh_hours,
            'pending': last is None,
            'stale': age_hours is not None and age_hours > 2 * refresh_hours,
        }
    needs_config = [
        s for s in sources_list
        if source_config_status.get(s.id) == 'required' and s.is_enabled
    ]

    _CAT_ORDER = {category: index for index, category in enumerate(_SOURCE_CATEGORY_ORDER)}

    def _cat_for(s):
        return _source_category(s, all_scrapers)

    # Within a group, sources that are on come first, then the ones that are off.
    sources_list.sort(key=lambda s: (_CAT_ORDER.get(_cat_for(s), 99), not s.is_enabled, s.display_name.lower()))

    category_counts = {}
    category_on_counts = {}
    for s in sources_list:
        cat = _cat_for(s)
        category_counts[cat] = category_counts.get(cat, 0) + 1
        if s.is_enabled:
            category_on_counts[cat] = category_on_counts.get(cat, 0) + 1

    source_mix = _source_channel_mix(sources_list, all_scrapers)
    # Whether a DRM channel on each DRM-carrying source can play right now.
    from ..drm_bridge import capture_refused_only, drm_bridge_mode_for
    bridge_ready = {s.id: drm_bridge_mode_for(s.name) for s in sources_list
                    if source_mix[s.id]['kind'] != 'clear'}
    # DRM sources with no bridge only because Built-in Capture is refused (Peacock).
    capture_refused = {s.id for s in sources_list
                       if bridge_ready.get(s.id) is False and capture_refused_only(s.name)}
    _tz_name = AppSettings.get().effective_timezone_name()
    _epg_meta = _epg_freshness_meta(sources_list, _now)
    _epg_fill = dict(
        db.session.query(SourceCache.source_id, SourceCache.value)
        .filter(SourceCache.cache_key == 'epg_fill',
                SourceCache.source_id.in_([s.id for s in sources_list]))
        .all()
    )
    # TVE sources with no sign-in made (None = not a TVE source or unknown).
    _tve_signed_in = {}
    try:
        from ..tve.accounts import shared_tve_account
        from ..tve.status import tve_network_status
        for _row in tve_network_status(shared_tve_account()):
            _name = _row.get('source')
            _ok = bool(_row.get('last_signed_in_at')) and not _row.get('needs_signin')
            _tve_signed_in[_name] = _tve_signed_in.get(_name, False) or _ok
    except Exception:  # noqa: BLE001 — a status line must never break the page
        _tve_signed_in = {}
    source_status = {
        s.id: _source_status_line(
            s, cfg_status=source_config_status.get(s.id), epg=_epg_meta.get(s.id),
            cfm=channel_fetch_meta.get(s.id), retired=source_retired.get(s.id),
            mix=source_mix[s.id], now=_now, tz_name=_tz_name, bridge_ready=bridge_ready.get(s.id, True),
            fill=_epg_fill.get(s.id), signed_in=_tve_signed_in.get(s.name),
            capture_refused=s.id in capture_refused)
        for s in sources_list if s.is_enabled and s.name != 'custom'
    }

    from ..scrapers.category_utils import CANONICAL_CATEGORIES
    _app_settings = AppSettings.get()
    from ..network_choices import SOURCES as _NETWORK_SOURCES, network_keys, new_networks
    new_network_counts = {}
    for s in sources_list:
        if s.name in _NETWORK_SOURCES and s.name in all_scrapers:
            new_network_counts[s.id] = len(new_networks(s.config, network_keys(all_scrapers[s.name])))
    playlist_cards = {s.id: _playlist_card(s) for s in sources_list if s.name.startswith('m3u_')}
    return render_template('admin/sources.html',
                           playlist_cards=playlist_cards,
                           new_network_counts=new_network_counts,
                           sources=sources_list,
                           hidden_source_count=hidden_source_count,
                           advanced_sources={name: cls.is_advanced() for name, cls in all_scrapers.items()},
                           auto_allow_new_channels=_app_settings.auto_allow_new_channels if _app_settings.auto_allow_new_channels is not None else True,
                           event_channels_skip_review=getattr(_app_settings, 'event_channels_skip_review', True) is not False,
                           chnum_warnings=[],
                           audit_enabled=audit_enabled,
                           config_required=config_required,
                           under_development=under_development,
                           beta_sources=beta_sources,
                           network_hints=network_hints,
                           source_categories=source_categories,
                           source_mix=source_mix,
                           bridge_ready=bridge_ready,
                           capture_refused=capture_refused,
                           source_status=source_status,
                           issue_count=sum(1 for st in source_status.values() if st['state'] in ('error', 'warn', 'setup')),
                           source_category_labels=_SOURCE_CATEGORY_LABELS,
                           source_category_hints=_SOURCE_CATEGORY_HINTS,
                           source_category_order=_SOURCE_CATEGORY_ORDER,
                           source_interval_meta=source_interval_meta,
                           source_config_status=source_config_status,
                           source_retired=source_retired,
                           channel_fetch_meta=channel_fetch_meta,
                           epg_meta=_epg_meta,
                           mix_title=_mix_title,
                           needs_config=needs_config,
                           canonical_categories=CANONICAL_CATEGORIES,
                           category_counts=category_counts,
                           category_on_counts=category_on_counts)


def _playlist_card(source) -> dict:
    """What a custom playlist's panel on the Sources page says about it, from
    its config and its last import: hosts only, never a URL (playlist URLs
    carry keys)."""
    from ..config_store import load_source_cache_key
    from ..guide_match import guide_label
    from ..scrapers.playlist import SNAPSHOT_CACHE_KEY
    cfg = source.config or {}
    try:
        snap = load_source_cache_key(source.id, SNAPSHOT_CACHE_KEY) or {}
    except Exception:  # noqa: BLE001 — a summary must never break the page
        snap = {}
    groups = [g.get('name') for g in snap.get('groups') or [] if isinstance(g, dict)]
    include = [g for g in cfg.get('groups_include') or [] if isinstance(g, str)]
    lifecycle = cfg.get('group_lifecycle') if isinstance(cfg.get('group_lifecycle'), dict) else {}
    events = {name.casefold(): p for name, p in lifecycle.items()
              if isinstance(name, str) and isinstance(p, dict) and p.get('type') == 'event'}
    limits = sorted({p.get('delete_after_misses') for p in events.values()
                     if isinstance(p.get('delete_after_misses'), int)})
    # Event groups come and go with their fixtures: how many are in the
    # playlist now, and how many have a rule saved for when they're back.
    events_now = sum(1 for g in groups if isinstance(g, str) and g.casefold() in events)
    return {
        'playlist': guide_label(cfg.get('m3u_url') or '') or None,
        'guide': guide_label(cfg.get('epg_url') or '') or None,
        'extras': [guide_label(u) for u in cfg.get('extra_epg_urls') or [] if isinstance(u, str) and u.strip()],
        'channels': snap.get('channel_count'),
        'groups': len(groups),
        'groups_on': len(include) if include else len(groups),
        'event_groups': len(events),
        'events_now': events_now if groups else None,
        'event_limits': limits,
        'placeholders': bool(cfg.get('fill_missing_epg', True)),
        'language': (cfg.get('default_language') or 'en'),
        'country': (cfg.get('default_country') or 'US'),
    }


def _no_epg_ids(page_channels) -> set:
    """Enabled, active channels on this page with nothing in the guide from
    now on: the same rule as the EPG Coverage filter's "No EPG"."""
    ids = [ch.id for ch in page_channels if ch.is_enabled and ch.is_active]
    if not ids:
        return set()
    now = datetime.now(timezone.utc)
    listed = {cid for (cid,) in db.session.query(Program.channel_id)
              .filter(Program.channel_id.in_(ids), Program.end_time > now).distinct()}
    return set(ids) - listed


def _guide_chips(page_channels) -> dict:
    """{channel id: chip} for channels on this page that take their listings
    from one of their playlist's additional guides (app/guide_match.py)."""
    from ..guide_match import find_channel, playlist_guides
    chips, guides_by_source = {}, {}
    for ch in page_channels:
        if ch.guide_extra is None:
            continue
        if ch.source_id not in guides_by_source:
            guides_by_source[ch.source_id] = playlist_guides(ch.source)
        guides = guides_by_source[ch.source_id]
        guide = next((g for g in guides if g['index'] == ch.guide_extra), None)
        entry = find_channel(guides, ch.guide_extra, ch.guide_extra_id)
        chips[ch.id] = {
            'main': ch.guide_extra == 0,
            'own_id': ch.guide_key or '',
            'label': guide['label'] if guide else ('playlist guide' if ch.guide_extra == 0
                                                   else f'guide {ch.guide_extra}'),
            'name': (entry or {}).get('name') or ch.guide_extra_id,
            'id': ch.guide_extra_id,
            'missing': bool(guide and guide['channels'] is not None and not (entry and entry.get('programmes'))),
        }
    return chips


@admin_bp.route('/channels')
def channels():
    page             = request.args.get('page', 1, type=int)
    feed_filter      = request.args.get('feed', '')
    source_filter    = request.args.get('source', '')
    network_filter   = request.args.get('network', '').strip()
    search           = request.args.get('search', '')
    enabled_filter   = request.args.get('enabled', '')
    review_filter    = request.args.get('review', '')
    presence_filter  = request.args.get('presence', '')
    chnum_filter     = request.args.get('chnum', '')
    drm_filter       = request.args.get('drm', '')
    if not ui_context()['show_drm'] and drm_filter in ('1', 'bridge'):
        drm_filter = ''
    gracenote_filter = request.args.get('gracenote', '')
    gracenote_mode_filter = request.args.get('gracenote_mode', '')
    guide_filter     = request.args.get('guide', '')
    language_filter  = request.args.get('language', '')
    country_filter   = request.args.get('country', '')
    sport_filter     = request.args.get('sport', '')
    category_filter  = [c for c in request.args.getlist('category') if c.strip()]
    duplicates_filter = request.args.get('duplicates', '')
    new_filter       = request.args.get('new', '')
    epg_filter       = request.args.get('epg', '')
    resolution_filter = request.args.get('resolution', '')
    featured_filter  = request.args.get('featured', '')
    event_filter     = request.args.get('event', '')
    sort_by          = request.args.get('sort', 'name')
    sort_dir         = request.args.get('dir', 'asc')

    exact_duplicate_names, possible_duplicate_names, gn_duplicate_ids = _duplicate_name_sets()
    all_duplicate_names = exact_duplicate_names | possible_duplicate_names

    q = channels_for_ui(Channel.query.join(Source))
    # Same rule in _apply_channel_filters, for the bulk actions.
    if not source_filter:
        q = q.filter(_source_on_clause())

    selected_feed = None
    if feed_filter == '__none__':
        _in_any: set[int] = set()
        for _f in Feed.query.filter_by(is_enabled=True).filter(Feed.slug != 'default').all():
            _ids = _apply_admin_feed_membership_filters(
                db.session.query(Channel.id).join(Source), _f
            ).all()
            _in_any.update(r[0] for r in _ids)
        if _in_any:
            _id_list = list(_in_any)
            for _i in range(0, len(_id_list), 900):
                q = q.filter(Channel.id.notin_(_id_list[_i:_i + 900]))
    elif feed_filter:
        selected_feed = Feed.query.filter_by(slug=feed_filter).first()
        if selected_feed:
            q = _apply_admin_feed_membership_filters(q, selected_feed)

    # Status filter — admin always shows all channels regardless of is_active
    if drm_filter == '1':
        q = q.filter(db.or_(Channel.disable_reason.like('DRM%'),
                            Channel.requires_drm_bridge == True))
    elif drm_filter == 'bridge':
        q = q.filter(Channel.requires_drm_bridge == True)
    elif drm_filter == 'dead':
        q = q.filter(Channel.disable_reason == 'Dead')
    elif drm_filter == 'vod':
        q = q.filter(Channel.disable_reason == 'VOD')
    elif drm_filter == '0':
        q = q.filter(Channel.disable_reason == None,
                     db.or_(Channel.requires_drm_bridge == False,
                            Channel.requires_drm_bridge == None))

    if enabled_filter == '1':
        q = q.filter(Channel.is_enabled == True)
    elif enabled_filter == '0':
        q = q.filter(Channel.is_enabled == False)

    if review_filter == 'pending':
        q = q.filter(Channel.review_state == 'pending')

    if presence_filter == 'inactive':
        q = q.filter(Channel.is_active == False)
    elif presence_filter == 'enabled_inactive':
        q = q.filter(Channel.is_enabled == True, Channel.is_active == False)
    elif presence_filter == 'missed':
        q = q.filter(Channel.missed_scrapes >= 1)
    elif presence_filter == 'pinned':
        q = q.filter(Channel.scrape_pinned == True)
    elif presence_filter == 'active':
        q = q.filter(Channel.is_active == True)

    if chnum_filter == 'locked':
        q = q.filter(db.or_(Channel.number_pinned == True, Channel.pinned_chno.isnot(None)))

    if gracenote_filter == '1':
        q = q.filter(Channel.gracenote_id != None, Channel.gracenote_id != '')
    elif gracenote_filter == '0':
        q = q.filter((Channel.gracenote_id == None) | (Channel.gracenote_id == ''))
    if gracenote_mode_filter == 'manual':
        q = q.filter(db.or_(
            Channel.gracenote_mode == 'manual',
            db.and_(
                Channel.gracenote_mode == None,
                Channel.gracenote_locked == True,
                Channel.gracenote_id != None,
                Channel.gracenote_id != '',
            ),
        ))
    elif gracenote_mode_filter == 'off':
        q = q.filter(Channel.gracenote_mode == 'off')
    elif gracenote_mode_filter == 'auto':
        q = q.filter(db.not_(db.or_(
            Channel.gracenote_mode == 'off',
            Channel.gracenote_mode == 'manual',
            db.and_(
                Channel.gracenote_mode == None,
                Channel.gracenote_locked == True,
                Channel.gracenote_id != None,
                Channel.gracenote_id != '',
            ),
        )))

    if guide_filter == 'extra':
        q = q.filter(Channel.guide_extra != None)

    if source_filter:
        q = q.filter(Source.name == source_filter)
    q_before_network = q  # snapshot for network facet (exclude own filter)
    if (net_clause := _network_clause(source_filter, network_filter)) is not None:
        q = q.filter(net_clause)
    else:
        network_filter = ''
    q_before_language = q  # snapshot for language facet (exclude own filter)
    if (lang_clause := _language_clause(language_filter)) is not None:
        q = q.filter(lang_clause)
    q_before_country = q  # snapshot for country facet (exclude own filter)
    if country_filter:
        q = q.filter(Channel.country == country_filter)
    q_before_sport = q  # snapshot for sport facet (exclude own filter)
    if sport_filter:
        q = q.filter(sport_filter_clause(sport_filter))
    q_before_category = q  # snapshot for category facet (exclude own filter)
    if (cat_clause := _category_clause(category_filter)) is not None:
        q = q.filter(cat_clause)
    if search:
        q = q.filter(Channel.name.ilike(f'%{search}%'))

    if featured_filter == '1':
        q = q.filter(db.or_(
            Channel.tags.ilike('%featured%'),
            Channel.content_swap_count > 0,
        ))
    if (event_clause := event_filter_clause(event_filter)) is not None:
        q = q.filter(event_clause)

    if duplicates_filter == '1':
        q = q.filter(db.or_(
            Channel.name.in_(sorted(all_duplicate_names)),
            Channel.id.in_(gn_duplicate_ids),
            Channel.is_duplicate == True,
        ))
    elif duplicates_filter == 'unique':
        q = q.filter(
            Channel.name.notin_(sorted(all_duplicate_names)),
            Channel.id.notin_(gn_duplicate_ids),
            Channel.is_duplicate == False,
        )

    if new_filter in ('1', '3', '7', '14'):
        cutoff = datetime.now(timezone.utc) - timedelta(days=int(new_filter))
        q = q.filter(Channel.created_at >= cutoff)

    if epg_filter in ('0', '1'):
        now = datetime.now(timezone.utc)
        has_epg = db.session.query(Program.channel_id).filter(
            Program.channel_id == Channel.id,
            Program.end_time > now,
        ).exists()
        if epg_filter == '1':
            q = q.filter(has_epg)
        else:
            q = q.filter(~has_epg)

    if resolution_filter == '4k':
        q = q.filter(db.func.json_extract(Channel.stream_info, '$.has_4k') == True)
    elif resolution_filter == 'fhd':
        # Full HD: 1080p up to (but not including) 4K — includes 1440p/QHD
        q = q.filter(
            db.func.json_extract(Channel.stream_info, '$.max_height') >= 1080,
            db.func.json_extract(Channel.stream_info, '$.has_4k') != True,
        )
    elif resolution_filter == 'hd':
        # HD only: 720p up to (but not including) 1080p
        q = q.filter(
            db.func.json_extract(Channel.stream_info, '$.has_hd') == True,
            db.func.json_extract(Channel.stream_info, '$.max_height') < 1080,
        )
    elif resolution_filter == 'sd':
        q = q.filter(
            Channel.stream_info.isnot(None),
            db.func.json_extract(Channel.stream_info, '$.has_hd') != True,
        )
    elif resolution_filter == 'hevc':
        q = q.filter(db.func.json_extract(Channel.stream_info, '$.video_codec') == 'hevc')
    elif resolution_filter == 'known':
        q = q.filter(Channel.stream_info.isnot(None))

    sort_name = case(
        (db.func.lower(Channel.name).like('the %'), db.func.lower(db.func.substr(Channel.name, 5))),
        (db.func.lower(Channel.name).like('an %'),  db.func.lower(db.func.substr(Channel.name, 4))),
        (db.func.lower(Channel.name).like('a %'),   db.func.lower(db.func.substr(Channel.name, 3))),
        else_=db.func.lower(Channel.name),
    )

    _sort_cols = {
        'name':     [sort_name, Channel.name],
        'source':   [func.lower(Source.display_name), Channel.name],
        'category': [Channel.category, Channel.name],
        # SQL fallback only; sort=number is done below on the number the page
        # actually shows (see _sort_ids_by_shown_number).
        'number':   [db.func.coalesce(Channel.number, 999999), func.lower(Source.display_name), sort_name, Channel.name],
    }
    _cols = _sort_cols.get(sort_by, [Channel.name])
    if sort_dir == 'desc':
        _order = [c.desc() for c in _cols]
    else:
        _order = [c.asc() for c in _cols]

    ordered_q = q.order_by(*_order)
    full_chnum_map = None
    if sort_by == 'number':
        # The column shows the default feed's resolved number (plus provider /
        # decimal numbers), which follows a different scheme than the stored
        # Channel.number -- so sort by exactly what's shown.
        full_chnum_map = _default_feed_chnum_map_full()
        all_channel_ids = _sort_ids_by_shown_number(q, full_chnum_map, descending=(sort_dir == 'desc'))
        channels = _IdListPagination(all_channel_ids, page=page, per_page=50)
    else:
        all_channel_ids = [r[0] for r in ordered_q.with_entities(Channel.id).all()]
        channels = ordered_q.paginate(page=page, per_page=50, error_out=False)
    feeds_q = Feed.query.filter(Feed.is_enabled == True)
    if feed_filter:
        feeds_q = feeds_q.union(Feed.query.filter(Feed.slug == feed_filter))
    feeds = feeds_q.order_by(Feed.name).all()
    sources_q = Source.query.filter(Source.is_enabled == True)
    if source_filter:
        sources_q = sources_q.union(
            Source.query.filter(Source.name == source_filter)
        )
    sources = sources_q.order_by(func.lower(Source.display_name)).all()

    # Drive facet counts from the current filtered set so counts reflect active filters.
    filtered_ids = q.with_entities(Channel.id).scalar_subquery()

    lang_facet_ids = q_before_language.with_entities(Channel.id).scalar_subquery()
    lang_rows = db.session.query(Channel.language, db.func.count(Channel.id))\
        .filter(Channel.id.in_(lang_facet_ids), Channel.language != None)\
        .group_by(Channel.language)\
        .order_by(Channel.language).all()
    languages = [(lang, count) for lang, count in lang_rows]
    # English / Non-English grouping for the language filter (sums of the facet).
    en_count = sum(c for l, c in lang_rows if l == 'en')
    non_en_count = sum(c for l, c in lang_rows if l != 'en')

    cat_facet_ids = q_before_category.with_entities(Channel.id).scalar_subquery()
    cat_rows = db.session.query(Channel.category, db.func.count(Channel.id))\
        .filter(Channel.id.in_(cat_facet_ids), Channel.category != None)\
        .group_by(Channel.category)\
        .order_by(Channel.category).all()
    categories = [(cat, count) for cat, count in cat_rows]
    missing_category_count = db.session.query(db.func.count(Channel.id))\
        .filter(Channel.id.in_(cat_facet_ids), Channel.category == None)\
        .scalar() or 0

    country_facet_ids = q_before_country.with_entities(Channel.id).scalar_subquery()
    country_rows = db.session.query(Channel.country, db.func.count(Channel.id))\
        .filter(Channel.id.in_(country_facet_ids), Channel.country != None, Channel.country != '')\
        .group_by(Channel.country)\
        .order_by(Channel.country).all()
    countries = [(c, cnt) for c, cnt in country_rows]

    sport_facet_ids = q_before_sport.with_entities(Channel.id).scalar_subquery()
    sport_rows = db.session.query(Channel.sport, db.func.count(Channel.id))\
        .filter(Channel.id.in_(sport_facet_ids), Channel.sport != None, Channel.sport != '')\
        .group_by(Channel.sport)\
        .order_by(Channel.sport).all()
    sports = [(sp, cnt) for sp, cnt in sport_rows]
    unknown_events = db.session.query(db.func.count(Channel.id)).filter(
        Channel.id.in_(sport_facet_ids), sport_filter_clause(UNKNOWN_SPORT)).scalar()
    if unknown_events:
        sports.append((UNKNOWN_SPORT, unknown_events))

    networks = []
    if source_filter in folded_sources.NETWORK_HOSTS:
        networks = _network_facets(
            source_filter,
            (scid for (scid,) in q_before_network.with_entities(Channel.source_channel_id)),
        )

    page_names = {(ch.name or '').strip() for ch in channels.items if (ch.name or '').strip()}
    page_ids   = {ch.id for ch in channels.items}
    duplicate_names = exact_duplicate_names & page_names
    possible_duplicate_names = possible_duplicate_names & page_names
    gn_duplicate_page_ids = gn_duplicate_ids & page_ids
    duplicate_group_keys = {ch.id: _canonical_duplicate_name(ch.name or '') for ch in channels.items}
    chnum_map = _page_default_feed_chnum_map(channels.items, full_map=full_chnum_map)

    # Pinned-number conflict detection for the current page.
    from sqlalchemy import func as _func
    _conflict_numbers = {
        row[0]
        for row in db.session.query(Channel.number)
        .filter(Channel.number_pinned == True, Channel.number.isnot(None))
        .group_by(Channel.number)
        .having(_func.count(Channel.id) > 1)
        .all()
    }
    chnum_conflicts = {
        ch.id for ch in channels.items
        if ch.number_pinned and ch.number in _conflict_numbers
    } | _decimal_lock_conflict_ids(channels.items)

    # Compute which page channels appear in at least one non-default feed.
    in_any_feed_ids: set[int] = set()
    for feed in feeds:
        if feed.slug == 'default':
            continue
        f_filters = feed.filters or {}
        pinned = set(f_filters.get('pinned_channel_ids') or [])
        in_any_feed_ids.update(pinned & page_ids)
        q_filters = feed_to_query_filters(f_filters)
        matched = (
            _build_channel_query(q_filters)
            .filter(Channel.id.in_(page_ids))
            .with_entities(Channel.id)
            .all()
        )
        in_any_feed_ids.update(r[0] for r in matched)

    from urllib.parse import urlencode
    filter_qs = urlencode({k: v for k, v in {
        'feed': feed_filter, 'source': source_filter, 'network': network_filter, 'search': search,
        'enabled': enabled_filter, 'review': review_filter, 'presence': presence_filter, 'chnum': chnum_filter, 'drm': drm_filter,
        'language': language_filter, 'country': country_filter, 'sport': sport_filter,
        'gracenote': gracenote_filter, 'gracenote_mode': gracenote_mode_filter,
        'guide': guide_filter,
        'category': category_filter, 'duplicates': duplicates_filter,
        'new': new_filter,
        'epg': epg_filter,
        'resolution': resolution_filter,
        'featured': featured_filter,
        'event': event_filter,
        'sort': sort_by, 'dir': sort_dir,
    }.items() if v}, doseq=True)

    return render_template('admin/channels.html',
                           channels=channels, all_channel_ids=all_channel_ids,
                           sources=sources, feeds=feeds,
                           feed_filter=feed_filter, selected_feed=selected_feed,
                           source_filter=source_filter, search=search,
                           network_filter=network_filter, networks=networks,
                           enabled_filter=enabled_filter, drm_filter=drm_filter,
                           review_filter=review_filter,
                           presence_filter=presence_filter,
                           gracenote_filter=gracenote_filter,
                           gracenote_mode_filter=gracenote_mode_filter,
                           guide_filter=guide_filter,
                           guide_chips=_guide_chips(channels.items),
                           no_epg_ids=_no_epg_ids(channels.items),
                           language_filter=language_filter, languages=languages,
                           en_count=en_count, non_en_count=non_en_count,
                           country_filter=country_filter, countries=countries,
                           sport_filter=sport_filter, sports=sports,
                           category_filter=category_filter, categories=categories,
                           missing_category_count=missing_category_count,
                           duplicates_filter=duplicates_filter,
                           new_filter=new_filter,
                           epg_filter=epg_filter,
                           resolution_filter=resolution_filter,
                           featured_filter=featured_filter,
                           event_filter=event_filter,
                           duplicate_names=duplicate_names,
                           possible_duplicate_names=possible_duplicate_names,
                           gn_duplicate_ids=gn_duplicate_page_ids,
                           duplicate_group_keys=duplicate_group_keys,
                           sort_by=sort_by, sort_dir=sort_dir,
                           chnum_map=chnum_map,
                           chnum_titles=_chnum_titles(channels.items, chnum_map),
                           chnum_filter=chnum_filter,
                           chnum_conflicts=chnum_conflicts,
                           provider_numbered=_provider_numbered_ids(channels.items),
                           in_any_feed_ids=in_any_feed_ids,
                           filter_qs=filter_qs)


def _guide_sort_letter(name):
    """First letter a channel sorts under in the alphabetical guide view.

    Mirrors the SQL ``guide_sort_name`` ordering: lowercase and strip a leading
    ``the ``/``an ``/``a `` article so the rail's jump targets match the actual
    row order. Non-alphabetic leading characters bucket under ``#``.
    """
    s = (name or '').strip().lower()
    for article in ('the ', 'an ', 'a '):
        if s.startswith(article):
            s = s[len(article):].lstrip()
            break
    if not s:
        return '#'
    return s[0].upper() if s[0].isalpha() else '#'


@admin_bp.route('/guide')
def guide():
    from zoneinfo import ZoneInfo

    now_utc = datetime.now(timezone.utc)
    app_settings = AppSettings.get()
    tz = ZoneInfo(app_settings.effective_timezone_name())

    offset_hours     = max(-48, min(48, request.args.get('offset', type=int, default=0)))
    offset           = timedelta(hours=offset_hours)
    # Start the window on the previous half-hour boundary (local time) so the
    # guide's natural left edge lands on a clean :00/:30. Program titles begin
    # on those boundaries, so this keeps them visible with no client-side
    # scroll snapping — which never worked reliably on iOS.
    anchor_local     = (now_utc + offset).astimezone(tz).replace(second=0, microsecond=0)
    anchor_local    -= timedelta(minutes=anchor_local.minute % 30)
    window_start_utc = anchor_local.astimezone(timezone.utc)
    window_end_utc   = window_start_utc + timedelta(hours=5)
    window_seconds   = (window_end_utc - window_start_utc).total_seconds()

    window_start_local = window_start_utc.astimezone(tz)
    window_end_local   = window_end_utc.astimezone(tz)
    now_local          = now_utc.astimezone(tz)

    source_id = request.args.get('source_id', type=int)
    feed_id   = request.args.get('feed_id',   type=int)
    event_filter = request.args.get('event', '')
    if event_filter not in ('0', '1'):
        event_filter = ''
    category  = [c.strip() for c in request.args.getlist('category') if c.strip()]
    search    = request.args.get('search',    type=str, default='').strip()
    # Channel-state filter (mirrors the Channels tab). Default 'enabled'
    # preserves the historical guide behavior of showing only the M3U set.
    # 'is_active' stays pinned True regardless — upstream-gone channels carry
    # stale EPG and are never shown here.
    state     = request.args.get('state', type=str, default='enabled').strip()
    if state not in ('enabled', 'disabled', 'both'):
        state = 'enabled'

    sources    = Source.query.filter_by(is_enabled=True).order_by(func.lower(Source.display_name)).all()
    feeds      = Feed.query.filter_by(is_enabled=True).order_by(Feed.name).all()
    # (category, count) for the filter dropdown — counts honor the current
    # channel-state toggle so they match the rows actually shown, mirroring the
    # facet counts on the Channels tab.
    cat_count_q = (
        db.session.query(Channel.category, db.func.count(Channel.id))
        .filter(Channel.is_active == True, Channel.category != None)
    )
    cat_count_q = channels_for_ui(cat_count_q)
    if not source_id:
        cat_count_q = cat_count_q.filter(_source_on_clause())
    if state == 'enabled':
        cat_count_q = cat_count_q.filter(Channel.is_enabled == True)
    elif state == 'disabled':
        cat_count_q = cat_count_q.filter(Channel.is_enabled == False)
    if (event_clause := event_filter_clause(event_filter)) is not None:
        cat_count_q = cat_count_q.filter(event_clause)
    categories = cat_count_q.group_by(Channel.category).order_by(Channel.category).all()

    # Free Networks / Free Events: a second dropdown narrows the guide to one network.
    network  = request.args.get('network', type=str, default='').strip()
    networks = []
    selected_source = next((s for s in sources if s.id == source_id), None) if source_id else None
    source_name = selected_source.name if selected_source else None
    if source_name in folded_sources.NETWORK_HOSTS:
        net_q = (
            db.session.query(Channel.source_channel_id)
            .filter(Channel.source_id == source_id, Channel.is_active == True)
        )
        if state == 'enabled':
            net_q = net_q.filter(Channel.is_enabled == True)
        elif state == 'disabled':
            net_q = net_q.filter(Channel.is_enabled == False)
        networks = _network_facets(source_name, (scid for (scid,) in net_q))
    else:
        network = ''

    q = Channel.query.options(load_only(
        Channel.id, Channel.name, Channel.logo_url, Channel.number, Channel.source_id,
        Channel.is_enabled, Channel.tags,  # tags: is_event_channel() in the template
    )).filter(Channel.is_active == True)
    q = channels_for_ui(q)
    if not source_id:
        q = q.filter(_source_on_clause())
    if state == 'enabled':
        q = q.filter(Channel.is_enabled == True)
    elif state == 'disabled':
        q = q.filter(Channel.is_enabled == False)
    if source_id:
        q = q.filter(Channel.source_id == source_id)
    if (net_clause := _network_clause(source_name, network)) is not None:
        q = q.filter(net_clause)
    if feed_id:
        selected_feed = Feed.query.filter_by(id=feed_id, is_enabled=True).first()
        if selected_feed:
            q = q.join(Source, Channel.source_id == Source.id)
            q = _apply_admin_feed_membership_filters(q, selected_feed)
    if (event_clause := event_filter_clause(event_filter)) is not None:
        q = q.filter(event_clause)
    if (cat_clause := _category_clause(category)) is not None:
        q = q.filter(cat_clause)
    if search:
        # Match channels whose own name matches, OR that air a program whose
        # title matches within the visible guide window. This way searching
        # "Star Trek" surfaces dedicated channels even when none of their
        # currently-airing programs happen to mention the term.
        matching_ch_ids = (
            db.session.query(Program.channel_id)
            .filter(
                Program.title.ilike(f'%{search}%'),
                Program.end_time   > window_start_utc,
                Program.start_time < window_end_utc,
            )
            .distinct()
            .scalar_subquery()
        )
        q = q.filter(db.or_(
            Channel.name.ilike(f'%{search}%'),
            Channel.id.in_(matching_ch_ids),
        ))
    guide_sort_name = case(
        (db.func.lower(Channel.name).like('the %'), db.func.lower(db.func.substr(Channel.name, 5))),
        (db.func.lower(Channel.name).like('an %'),  db.func.lower(db.func.substr(Channel.name, 4))),
        (db.func.lower(Channel.name).like('a %'),   db.func.lower(db.func.substr(Channel.name, 3))),
        else_=db.func.lower(Channel.name),
    )
    channels = q.order_by(guide_sort_name).all()

    channel_ids = [c.id for c in channels]

    program_count = (
        Program.query.filter(
            Program.channel_id.in_(channel_ids),
            Program.end_time   > window_start_utc,
            Program.start_time < window_end_utc,
        ).count()
        if channel_ids else 0
    )

    guide_rows = [
        {'channel': c, 'sort_letter': _guide_sort_letter(c.name),
         'is_enabled': c.is_enabled}
        for c in channels
    ]

    def time_pct(dt_local):
        return (dt_local - window_start_local).total_seconds() / window_seconds * 100

    # 30-minute tick marks aligned to clock boundaries
    ticks = []
    t = window_start_local.replace(second=0, microsecond=0)
    remainder = t.minute % 30
    if remainder:
        t += timedelta(minutes=30 - remainder)
    while t <= window_end_local:
        ticks.append({'label': t.strftime('%-I:%M %p'), 'left': round(time_pct(t), 4)})
        t += timedelta(minutes=30)

    now_pct = round(time_pct(now_local), 4)

    # The window now begins exactly on the half-hour boundary, so the guide's
    # natural left edge already sits there (snap offset 0). The AJAX program
    # fetch is pinned to this same anchor so its bar positions stay aligned.
    snap_pct = 0.0
    window_anchor_epoch = int(window_start_utc.timestamp())

    return render_template(
        'admin/guide.html',
        guide_rows=guide_rows,
        ticks=ticks,
        now_pct=now_pct,
        snap_pct=snap_pct,
        window_anchor_epoch=window_anchor_epoch,
        sources=sources,
        feeds=feeds,
        categories=categories,
        source_id=source_id,
        networks=networks,
        network=network,
        feed_id=feed_id,
        event_filter=event_filter,
        category=category,
        search=search,
        state=state,
        offset_hours=offset_hours,
        channel_count=len(channels),
        program_count=program_count,
        app_timezone_name=app_settings.effective_timezone_name(),
    )


@admin_bp.route('/guide/programs')
def guide_programs():
    from zoneinfo import ZoneInfo
    raw_ids = (request.args.get('channel_ids') or '').strip()
    if not raw_ids:
        return jsonify({})
    try:
        channel_ids = [int(x) for x in raw_ids.split(',') if x.strip()]
    except ValueError:
        return jsonify({}), 400
    if not channel_ids:
        return jsonify({})

    offset_hours     = max(-48, min(48, request.args.get('offset', type=int, default=0)))
    now_utc          = datetime.now(timezone.utc)
    offset           = timedelta(hours=offset_hours)

    app_settings        = AppSettings.get()
    tz                  = ZoneInfo(app_settings.effective_timezone_name())

    # Prefer the anchor the page computed so program bars line up exactly with
    # the ticks/now-line; fall back to flooring locally (matches the page route)
    # if it's missing or malformed.
    anchor = request.args.get('anchor', type=int)
    if anchor:
        window_start_utc = datetime.fromtimestamp(anchor, tz=timezone.utc)
    else:
        anchor_local     = (now_utc + offset).astimezone(tz).replace(second=0, microsecond=0)
        anchor_local    -= timedelta(minutes=anchor_local.minute % 30)
        window_start_utc = anchor_local.astimezone(timezone.utc)
    window_end_utc   = window_start_utc + timedelta(hours=5)
    window_seconds   = (window_end_utc - window_start_utc).total_seconds()

    window_start_local  = window_start_utc.astimezone(tz)
    window_end_local    = window_end_utc.astimezone(tz)

    programs = (
        Program.query
        .options(load_only(
            Program.channel_id, Program.start_time, Program.end_time,
            Program.title, Program.description, Program.category,
            Program.rating, Program.poster_url, Program.episode_title,
            Program.season, Program.episode, Program.program_type,
            Program.original_air_date,
        ))
        .filter(
            Program.channel_id.in_(channel_ids),
            Program.end_time   > window_start_utc,
            Program.start_time < window_end_utc,
        )
        .order_by(Program.channel_id, Program.start_time)
        .all()
    )

    # Movies show their release year. Most scrapers don't give one, so for a
    # channel mapped to a Gracenote station borrow it from the guide cache.
    from ..guide_cache import movie_years as movie_year_lookup, MovieYearLookup
    guide_channels = (
        Channel.query
        .options(load_only(Channel.id, Channel.category, Channel.gracenote_id, Channel.slug))
        .filter(Channel.id.in_(channel_ids))
        .all()
    )
    ch_cat = {ch.id: (ch.category or '') for ch in guide_channels}
    # Any stored station ID will do, whatever the channel's gracenote_mode: the
    # lookup also has to match the title.
    gn_station = {}
    for ch in guide_channels:
        gid = (ch.gracenote_id or '').strip()
        if not gid and '|' in (ch.slug or ''):
            gid = ch.slug.split('|', 1)[1].strip()
        if gid:
            gn_station[ch.id] = gid
    try:
        movie_years = movie_year_lookup(gn_station.values(), window_start_utc, window_end_utc)
    except Exception:
        current_app.logger.warning('[guide] guide-cache movie-year lookup failed', exc_info=True)
        movie_years = MovieYearLookup([])

    def _movie_year(p):
        cats = f'{p.category or ""};{ch_cat.get(p.channel_id, "")}'.casefold().split(';')
        is_movie = p.program_type == 'movie' or (p.program_type != 'episode' and any(c.strip() in ('movie', 'movies') for c in cats))
        if is_movie and p.original_air_date:
            return p.original_air_date.year
        # A Gracenote MV match is a movie even when the scraper didn't tag it.
        return movie_years.year_for(gn_station.get(p.channel_id), p.title, p.start_time) if movie_years else None

    def _as_utc(dt):
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

    def time_pct(dt_local):
        return (dt_local - window_start_local).total_seconds() / window_seconds * 100

    result = {cid: [] for cid in channel_ids}
    for p in programs:
        start_utc_p   = _as_utc(p.start_time)
        end_utc_p     = _as_utc(p.end_time)
        start_local   = start_utc_p.astimezone(tz)
        end_local     = end_utc_p.astimezone(tz)
        clamped_start = max(start_local, window_start_local)
        clamped_end   = min(end_local,   window_end_local)
        left  = time_pct(clamped_start)
        width = (clamped_end - clamped_start).total_seconds() / window_seconds * 100
        result[p.channel_id].append({
            'title':   p.title,
            'desc':    (p.description or '')[:300],
            'cat':     p.category or '',
            'start':   start_local.strftime('%-I:%M %p'),
            'end':     end_local.strftime('%-I:%M %p'),
            'left':    round(left, 4),
            'width':   round(width, 4),
            'current': start_utc_p <= now_utc < end_utc_p,
            'rating':  p.rating or '',
            'poster':  p.poster_url or '',
            'episode_title': p.episode_title or '',
            'season': p.season,
            'episode': p.episode,
            'program_type': p.program_type or '',
            'year': _movie_year(p),
        })
    return jsonify(result)


@admin_bp.route('/channels/chnum-map')
def channels_chnum_map():
    raw_ids = (request.args.get('ids') or '').strip()
    if not raw_ids:
        return jsonify({'chnum_map': {}})
    ids: list[int] = []
    for part in raw_ids.split(','):
        part = part.strip()
        if not part:
            continue
        try:
            ids.append(int(part))
        except ValueError:
            continue
    if not ids:
        return jsonify({'chnum_map': {}})
    page_items = (
        Channel.query
        .join(Source)
        .filter(Channel.id.in_(ids))
        .all()
    )
    chnum_map = _page_default_feed_chnum_map(page_items)

    # Pin state for each requested channel.
    pinned = {ch.id: bool(ch.number_pinned or ch.pinned_chno) for ch in page_items}

    # Conflict detection: find pinned numbers used by more than one channel.
    from sqlalchemy import func as _func
    conflict_numbers = {
        row[0]
        for row in db.session.query(Channel.number)
        .filter(Channel.number_pinned == True, Channel.number.isnot(None))
        .group_by(Channel.number)
        .having(_func.count(Channel.id) > 1)
        .all()
    }
    conflict_ids = {
        ch.id for ch in page_items
        if ch.number_pinned and ch.number in conflict_numbers
    } | _decimal_lock_conflict_ids(page_items)

    return jsonify({
        'chnum_map':    chnum_map,
        'titles':       _chnum_titles(page_items, chnum_map),
        'pinned':       pinned,
        'conflict_ids': list(conflict_ids),
        'provider_ids': list(_provider_numbered_ids(page_items)),
    })


@admin_bp.route('/feeds')
def feeds():
    app_settings = AppSettings.get()
    sources    = Source.query.filter_by(is_enabled=True).order_by(func.lower(Source.display_name)).all()
    # Free Networks' and Free Events' networks are picked in their own panels
    # (net_panels), by feed name "<host>:<key>"; a folded source's old name still means
    # its network (app/folded_sources.py). The source order keeps the folded
    # names it always offered.
    order_sources = sources
    if any(s.name == folded_sources.HOST for s in sources):
        order_sources = sorted(
            [*sources, *(SimpleNamespace(name=k, display_name=v)
                         for k, v in folded_sources.FOLDED.items())],
            key=lambda s: (s.display_name or s.name).casefold())
    feeds      = Feed.query.order_by(Feed.name).all()
    # Per-source channel tallies for the feed modal: how many channels each
    # source can actually contribute to a feed (mirrors the feed_eligible
    # predicate), plus why the rest can't, so checking a dead source in the
    # modal explains itself instead of silently adding nothing. Networks get
    # one too, and Free Networks counts all of them: ticking it in the editor
    # ticks every network.
    def _tally(display, epg_only=False):
        return {'display': display, 'epg_only': bool(epg_only), 'eligible': 0, 'disabled': 0, 'total': 0}
    source_counts = {s.name: _tally(s.display_name or s.name, s.epg_only) for s in sources}
    # host source -> {network key: display name}, for enabled hosts only.
    net_names = {host: folded_sources.network_display_names(host)
                 for host in folded_sources.NETWORK_HOSTS if host in source_counts}
    _cnt_rows = db.session.query(
        Source.name, Channel.source_channel_id, Channel.is_active, Channel.is_enabled, Channel.stream_url != None,
        Channel.requires_drm_bridge,
    ).select_from(Channel).join(Source, Channel.source_id == Source.id)\
     .filter(Source.is_enabled == True).all()
    show_drm = ui_context()['show_drm']
    for name, scid, active, enabled, has_url, bridge in _cnt_rows:
        entries = []
        net = folded_sources.network_of(name, scid) if name in net_names else None
        if net:
            key = folded_sources.network_feed_name(net, name)
            if key not in source_counts:
                source_counts[key] = _tally(net_names[name].get(net, net))
            entries.append(source_counts[key])
        if name in source_counts:
            entries.append(source_counts[name])
        for entry in entries:
            entry['total'] += 1
            if active and has_url and not entry['epg_only'] and (show_drm or not bridge):
                if enabled:
                    entry['eligible'] += 1
                else:
                    entry['disabled'] += 1
    # Each host's networks panel lists networks with channels here, plus any a
    # saved feed names (under either spelling), so that selection stays visible.
    # Free Networks' folded networks are always listed: "free_networks" doesn't
    # cover them, so a feed holds each by name, and one with no channels today
    # must still be saved as ticked or left out for when its channels return.
    saved_picks = {folded_sources.feed_pick(n) for f in feeds
                   for key in ('sources', 'exclude_sources')
                   for n in ((f.filters or {}).get(key) or [])} - {None}
    net_panels = {}
    for host, names in net_names.items():
        keys = {k for h, k in (folded_sources.feed_pick(name) or (None, None)
                               for name, v in source_counts.items() if v['total']) if h == host}
        keys |= {k for h, k in saved_picks if h == host}
        if host == folded_sources.HOST:
            keys |= set(folded_sources.FOLDED)
        panel = []
        for net in keys:
            key = folded_sources.network_feed_name(net, host)
            source_counts.setdefault(key, _tally(names.get(net, net)))
            panel.append({'key': key, 'net': net, 'display': source_counts[key]['display'],
                          'eligible': source_counts[key]['eligible']})
        panel.sort(key=lambda n: n['display'].casefold())
        if panel:
            net_panels[host] = panel
    # Feed cards show a network pick by its name, under either spelling.
    _short = {folded_sources.HOST: 'FN', 'free_events': 'FE'}
    source_labels = {k: f"{_short[pick[0]]} · {v['display']}" for k, v in source_counts.items()
                     if (pick := folded_sources.feed_pick(k))}
    source_labels.update({k: source_labels.get(folded_sources.network_feed_name(k), k)
                          for k in folded_sources.FOLDED})
    cats = db.session.query(Channel.category)\
        .filter(Channel.is_active == True, Channel.category != None)\
        .distinct().order_by(Channel.category).all()
    categories = [c[0] for c in cats]
    langs = db.session.query(Channel.language)\
        .filter(Channel.is_active == True, Channel.language != None)\
        .distinct().order_by(Channel.language).all()
    languages  = [{'code': r[0], 'label': r[0]} for r in langs]
    country_rows = db.session.query(Channel.country)\
        .filter(Channel.is_active == True, Channel.country != None, Channel.country != '')\
        .distinct().order_by(Channel.country).all()
    countries = [r[0] for r in country_rows]
    # Every sport app.sports knows, plus any a source reports or a feed saved,
    # each with how many events are listed now: a feed can be set up for a
    # sport before its next game is scheduled.
    sport_counts = dict(db.session.query(Channel.sport, db.func.count(Channel.id)).join(Source)
                        .filter(Channel.is_active == True, Channel.is_enabled == True,
                                Source.is_enabled == True, Channel.sport != None, Channel.sport != '')
                        .group_by(Channel.sport).all())
    sport_names = set(KNOWN_SPORTS) | set(sport_counts) | {
        s for f in feeds for s in (f.filters or {}).get('sports', [])}
    sport_names.discard(UNKNOWN_SPORT)
    sports = [(name, sport_counts.get(name, 0)) for name in sorted(sport_names, key=str.casefold)]
    # Last: the events no sport could be worked out for.
    unknown_count = Channel.query.join(Source).filter(
        Channel.is_active == True, Channel.is_enabled == True, Source.is_enabled == True,
        event_channel_clause(), db.func.coalesce(Channel.sport, '') == '').count()
    sports.append((UNKNOWN_SPORT, unknown_count))
    base_url   = public_base_url()
    default_feed = next((f for f in feeds if f.slug == 'default'), None)
    # Every feed has a chnum_start (app.chnum), so there is no placeholder to show.
    feed_chnum_placeholder = {}
    feed_split_counts = {
        feed.id: _feed_split_counts(feed)
        for feed in feeds
    }
    default_split = feed_split_counts.get(default_feed.id, {}) if default_feed else {}
    default_standard = default_split.get('total_count', default_feed.channel_count() if default_feed else 0)
    default_bridged = default_split.get('bridged_count', 0)
    feed_summary = {
        'total_feeds':   len(feeds),
        'enabled_feeds': sum(1 for f in feeds if f.is_enabled),
        'custom_feeds':  sum(1 for f in feeds if f.slug != 'default'),
        'all_channels':  default_standard + default_bridged,
        'standard':      default_standard,
        'bridged':       default_bridged,
        'gracenote':     default_split.get('gracenote_count', 0),
        'sources':       len(sources),
    }
    return render_template('admin/feeds.html',
                           feeds=feeds, sources=sources, order_sources=order_sources,
                           net_panels=net_panels, source_labels=source_labels,
                           folded_networks=sorted(folded_sources.FOLDED),
                           net_hosts=list(folded_sources.NETWORK_HOSTS),
                           categories=categories, languages=languages, countries=countries,
                           sports=sports,
                           base_url=base_url,
                           prismcast_enabled=app_settings.prismcast_capture_configured(),
                           fc_player_enabled=_fc_player_bridge.hdmi_bridge_active(app_settings),
                           fc_player_ah4c_configured=_fc_player_bridge.ah4c_bridge_active(app_settings),
                           adbtuner_configured=_fc_player_bridge.adbtuner_bridge_active(app_settings),
                           capture_enabled=bool(app_settings.bridge_enabled) and _capture_is_active(),
                           charon_enabled=app_settings.charon_capture_configured(),
                           native_output_enabled=bool(app_settings.native_output_enabled),
                           feed_summary=feed_summary,
                           feed_split_counts=feed_split_counts,
                           feed_chnum_placeholder=feed_chnum_placeholder,
                           source_counts=source_counts,
                           default_chnum_from_env=default_feed and default_feed.chnum_start is None and app_settings.env_global_chnum_start() is not None)


def _capture_is_active() -> bool:
    from .. import capture
    return capture.is_active()


def _drm_bridge_recoverable_count() -> int:
    """How many disabled-DRM channels (on DRM-capable sources) turning on bridge mode
    would recover. Drives the Settings nudge."""
    from ..scrapers.registry import drm_capable_source_names
    capable = drm_capable_source_names()
    if not capable:
        return 0
    return (Channel.query.join(Source)
            .filter(Source.name.in_(capable),
                    Channel.disable_reason.like('DRM%'),
                    Channel.is_active == False)
            .count())


def _bridge_methods(settings) -> list[dict]:
    """The bridge methods and where each stands, for the Bridge page tiles.

    `state` walks the setup chain: 'off' (untouched) → 'setup' (started, still
    missing something) → 'ready' (usable, but global Bridge mode is off) → 'live'.
    `enabled` is the method's own on/off switch (the tile toggle); a method that is
    switched off has its settings card collapsed. `paused` marks a Player method
    switched on while the shared hardware-capture flag is off (a state the old
    page's master toggle could leave behind).
    """
    player_on = bool(settings.fc_player_bridge_enabled)
    adb = settings.effective_fc_player_bridge_adb_address()

    def _state(started: bool, configured: bool) -> str:
        if configured:
            return 'live' if settings.bridge_enabled else 'ready'
        return 'setup' if started else 'off'

    prismcast_url = settings.effective_prismcast_url()
    # Raw values: the effective_ getters return None while their toggle is off.
    encoder_url = settings.saved_fc_player_bridge_encoder_url()
    ah4c_url = (settings.fc_player_bridge_ah4c_url or '').strip()
    adbtuner_url = (settings.adbtuner_url or '').strip()

    def _missing(pairs) -> str:
        return ', '.join(label for label, ok in pairs if not ok)

    return [
        {
            'key': 'ah4c',
            'label': 'ah4c Capture',
            'state': _state(bool(settings.fc_player_bridge_ah4c_enabled or ah4c_url),
                            _fc_player_bridge.ah4c_capture_configured(settings)),
            'missing': _missing([('ah4c server URL', ah4c_url)]),
            'enabled': bool(settings.fc_player_bridge_ah4c_enabled),
            'paused': bool(settings.fc_player_bridge_ah4c_enabled) and not player_on,
        },
        {
            'key': 'hdmi',
            'label': 'Single-port HDMI Capture',
            'state': _state(bool(settings.fc_player_bridge_hdmi_enabled or encoder_url),
                            _fc_player_bridge.hdmi_capture_configured(settings)),
            'missing': _missing([('device IP', adb),
                                 ('capture stream URL', encoder_url)]),
            'enabled': bool(settings.fc_player_bridge_hdmi_enabled),
            'paused': bool(settings.fc_player_bridge_hdmi_enabled) and not player_on,
        },
        {
            'key': 'adbtuner',
            'label': 'ADBTuner',
            'state': _state(bool(settings.adbtuner_enabled or adbtuner_url),
                            _fc_player_bridge.adbtuner_capture_configured(settings)),
            'missing': _missing([('ADBTuner URL', adbtuner_url),
                                 ('Set up (button below)', settings.adbtuner_list_id)]),
            'enabled': bool(settings.adbtuner_enabled),
            'paused': bool(settings.adbtuner_enabled) and not player_on,
        },
        {
            'key': 'external',
            'label': 'External tuners',
            # The token is generated the moment the toggle goes on, so there's no
            # half-configured state to report.
            'state': _state(_fc_player_bridge.external_player_configured(settings),
                            _fc_player_bridge.external_player_configured(settings)),
            'missing': '',
            'enabled': _fc_player_bridge.external_player_configured(settings),
            'locked': bool(_fc_player_bridge.external_player_token_from_env()),
        },
        {
            'key': 'prismcast',
            'label': 'PrismCast Capture',
            'state': _state(bool(settings.prismcast_enabled or prismcast_url),
                            bool(settings.prismcast_enabled and prismcast_url)),
            'missing': _missing([('server URL', prismcast_url)]),
            'enabled': bool(settings.prismcast_enabled),
        },
        {
            'key': 'charon',
            'label': 'Charon',
            'state': _state(bool(settings.charon_enabled or settings.charon_url),
                            bool(settings.charon_enabled and settings.effective_charon_url())),
            'missing': _missing([('Charon server address', settings.effective_charon_url())]),
            'enabled': bool(settings.charon_enabled),
        },
        _builtin_capture_method(_state),
    ]


def _builtin_capture_method(_state) -> dict:
    """Tile for the built-in capture add-on (app/capture). Its install state lives in
    /data/addons/capture, not AppSettings: not installed = off; installing, failed or
    switched off = needs setup; installed and on = ready/live like the others."""
    from .. import capture
    install = capture.read_status().get('state', 'not_installed')
    enabled = capture.read_config().get('enabled', False)
    missing = []
    if install == 'installing':
        missing.append('the download to finish')
    elif install == 'failed':
        missing.append('a successful install (Reinstall below)')
    return {
        'key': 'capture',
        'label': 'Built-in Capture',
        'state': _state(install != 'not_installed', install == 'installed' and enabled),
        'missing': ', '.join(missing),
        # On = installed (or installing/failed) and switched on. Switching it on the
        # first time is what starts the download.
        'enabled': install != 'not_installed' and bool(enabled),
        'installed': install == 'installed',
        # Google Chrome for Linux is 64-bit only: elsewhere the switch is shown disabled
        # with the reason instead of offering a download the daemon would refuse.
        'unsupported': not capture.supported_platform(),
    }


def _bridge_coverage(methods: list[dict]) -> dict:
    """Source × method coverage for the Bridge page.

    One table answers both "what does the project support" and "what is working
    here": every DRM-capable source gets a row, split into the ones enabled on this
    server (with channel counts) and the rest. PrismCast covers every scraper with a
    `license_url` (registry.drm_capable_source_names), since browser/EME capture only
    needs license handling to exist; the FastChannels Player methods cover the
    narrower DRM_BRIDGE_TRUSTED_SOURCES, re-tested one source at a time against the
    native adb bridge.

    `requires_drm_bridge` is populated by scrape/audit work, so a source with
    channels but no candidates still needs its first Stream Audit.
    """
    scrapers = _scraper_registry.get_all()
    capable = _scraper_registry.drm_capable_source_names()
    live = {m['key'] for m in methods if m['state'] == 'live'}

    def _label(name: str) -> str:
        cls = scrapers.get(name)
        return (getattr(cls, 'display_name', None) or name) if cls else name

    from .. import capture as _capture

    def _cells(name: str, enabled: bool) -> dict:
        cells = {}
        for key in ('prismcast', 'charon', 'capture', 'hdmi', 'ah4c', 'adbtuner', 'external'):
            # Built-in capture is PrismCast's approach inside FC, minus the sources
            # whose license servers refuse Linux Chrome; the Player methods need the
            # per-source verified list.
            if (key == 'capture' and name in _capture.INCOMPATIBLE_SOURCES) or (
                    key != 'capture' and name in _capture.SITE_SOURCES):
                cells[key] = 'na'
            elif key in ('hdmi', 'ah4c', 'adbtuner', 'external') and name not in DRM_BRIDGE_TRUSTED_SOURCES:
                cells[key] = 'na'
            elif not enabled:
                cells[key] = 'supported'
            else:
                cells[key] = 'live' if key in live else 'idle'
        return cells

    enabled_rows = []
    enabled_names = set()
    if capable:
        sources = (Source.query
                   .options(defer(Source.config))
                   .filter(Source.name.in_(capable), Source.is_enabled.is_(True))
                   .order_by(func.lower(Source.display_name), Source.name)
                   .all())
        for source in sources:
            enabled_names.add(source.name)
            if source.epg_only:
                continue
            base = Channel.query.filter_by(source_id=source.id, is_active=True, is_enabled=True)
            enabled_rows.append({
                'name': source.name,
                'display_name': source.display_name or _label(source.name),
                'cells': _cells(source.name, True),
                'channel_count': base.count(),
                'candidate_count': base.filter_by(requires_drm_bridge=True).count(),
            })
    other_rows = [
        {'name': n, 'display_name': _label(n), 'cells': _cells(n, False)}
        for n in sorted(set(capable) - enabled_names, key=lambda n: _label(n).lower())
    ]
    return {
        'enabled': enabled_rows,
        'other': other_rows,
        'ready_channels': sum(r['candidate_count'] for r in enabled_rows),
        'ready_sources': sum(1 for r in enabled_rows if r['candidate_count']),
    }


@admin_bp.route('/settings')
def settings():
    app_settings = AppSettings.get()
    from ..xml_cache import gracenote_playlist_requests, native_output_activity
    request_base_url = request.host_url.rstrip('/')
    settings_needs_config = []
    _eff_url, _url_source, _url_needs_config = public_base_url_config(app_settings)
    if _url_needs_config:
        settings_needs_config.append({
            'key': 'public_base_url',
            'label': 'FastChannels Server URL',
            'anchor': 'settings-card-public-base-url',
        })
    if not (app_settings.channels_dvr_url or '').strip() and app_settings.env_channels_dvr_url() is None:
        settings_needs_config.append({
            'key': 'channels_dvr_url',
            'label': 'Channels DVR',
            'anchor': 'settings-card-channels-dvr',
        })
    if not (app_settings.timezone_name or '').strip():
        settings_needs_config.append({
            'key': 'timezone_name',
            'label': 'Time Zone',
            'anchor': 'settings-card-timezone',
        })
    tz_health = timezone_health(app_settings.timezone_name)
    tve_account = shared_tve_account()
    tve_provider_choices = provider_choices(keep=saved_providers(tve_account))
    _url_from_env = _url_source in {'FASTCHANNELS_SERVER_URL', 'PUBLIC_BASE_URL'}
    _no_port_warning = False
    if _eff_url and not _url_from_env:
        from urllib.parse import urlsplit as _urlsplit
        try:
            _p = _urlsplit(_eff_url if '://' in _eff_url else f'http://{_eff_url}')
            _no_port_warning = not bool(_p.port)
        except Exception:
            pass
    return render_template('admin/settings.html',
                           channels_dvr_url=app_settings.effective_channels_dvr_url() or '',
                           public_base_url=_eff_url,
                           timezone_name=app_settings.effective_timezone_name(),
                           timezone_name_from_db=(app_settings.timezone_name or '').strip(),
                           timezone_choices=timezone_choices(),
                           tz_health=tz_health,
                           channels_dvr_url_from_env=(not (app_settings.channels_dvr_url or '').strip()) and app_settings.env_channels_dvr_url() is not None,
                           public_base_url_from_env=_url_from_env,
                           public_base_url_env_name=_url_source if _url_from_env else None,
                           public_base_url_needs_config=_url_needs_config,
                           public_base_url_no_port_warning=_no_port_warning,
                           settings_needs_config=settings_needs_config,
                           request_base_url=request_base_url,
                           detected_base_url=detected_base_url(),
                           auto_allow_new_channels=app_settings.auto_allow_new_channels if app_settings.auto_allow_new_channels is not None else True,
                           event_channels_skip_review=getattr(app_settings, 'event_channels_skip_review', True) is not False,
                           gracenote_auto_fill=app_settings.gracenote_auto_fill if app_settings.gracenote_auto_fill is not None else True,
                           dvr_epg_auto_refresh=app_settings.dvr_epg_auto_refresh if app_settings.dvr_epg_auto_refresh is not None else True,
                           native_output_enabled=bool(app_settings.native_output_enabled),
                           gracenote_playlist_requests=gracenote_playlist_requests(),
                           native_output_activity=native_output_activity(
                               f.slug for f in Feed.query.filter_by(is_enabled=True).all()),
                           image_proxy_enabled=app_settings.image_proxy_enabled if app_settings.image_proxy_enabled is not None else True,
                           epg_program_posters=app_settings.epg_program_posters if app_settings.epg_program_posters is not None else True,
                           event_guide_filler=app_settings.event_guide_filler if app_settings.event_guide_filler is not None else True,
                           m3u_rewrite_timestamps=bool(app_settings.m3u_rewrite_timestamps),
                           debug_logging_enabled=bool(app_settings.debug_logging_enabled),
                           admin_login_enabled=bool((app_settings.admin_password_hash or '').strip()),
                           admin_login_username=(app_settings.admin_username or '').strip(),
                           admin_auth_env_disabled=admin_auth.env_disabled(),
                           prismcast_url=app_settings.effective_prismcast_url() or '',
                           prismcast_inner_url=app_settings.prismcast_inner_url or '',
                           prismcast_max_height=int(app_settings.prismcast_max_height or 0),
                           bridge_enabled=bool(app_settings.bridge_enabled),
                           prismcast_enabled=bool(app_settings.prismcast_enabled),
                           fc_player_enabled=bool(app_settings.fc_player_bridge_enabled),
                           fc_player_ip=_fc_player_ip_display(app_settings.effective_fc_player_bridge_adb_address()),
                           fc_player_encoder_url=app_settings.saved_fc_player_bridge_encoder_url() or '',
                           fc_player_idle_stop_enabled=bool(app_settings.fc_player_bridge_idle_stop_enabled),
                           fc_player_captions_enabled=bool(app_settings.fc_player_bridge_captions_enabled),
                           fc_player_audio_mode=app_settings.fc_player_bridge_audio_mode or 'auto',
                           fc_player_ah4c_enabled=bool(app_settings.fc_player_bridge_ah4c_enabled),
                           fc_player_ah4c_url=app_settings.fc_player_bridge_ah4c_url or '',
                           ah4c_capture_fallover=bool(app_settings.ah4c_capture_fallover),
                           capture_available=_capture_is_active(),
                           fc_player_configured=bool(
                               app_settings.fc_player_bridge_enabled
                               and app_settings.effective_fc_player_bridge_adb_address()
                               and app_settings.effective_fc_player_bridge_encoder_url()
                           ),
                           fc_player_ah4c_configured=_fc_player_bridge.ah4c_capture_configured(app_settings),
                           tve_provider_choices=tve_provider_choices,
                           hulu_status=hulu_shared_status(),
                           tve_account=tve_account.to_safe_dict() if tve_account else {
                               'provider_id': 'mvpd',
                               'display_name': 'TV Provider',
                               'username': '',
                               'password_configured': False,
                               'is_enabled': False,
                               'signin_method': 'phone',
                               'last_auth_status': None,
                               'last_auth_message': None,
                               'last_auth_at': None,
                               'configured': False,
                               'auth_backend': 'native',
                               'adobe_mso_id': 'Cox',
                               'yt_dlp_mso_id': 'Cox',
                               'selected_mso_id': 'Cox',
                               'selected_mso_name': 'Cox',
                               'home_zip_code': '',
                               'xfinity_cookie_jar_captured_at': None,
                           },
                           drm_bridge_recoverable_count=_drm_bridge_recoverable_count())


def _charon_origin_of(url: str) -> str:
    from .charon import origin_of
    return origin_of(url)


@admin_bp.route('/bridge')
def bridge():
    """Dedicated configuration surface for DRM playback/capture bridge methods."""
    app_settings = AppSettings.get()
    bridge_methods = _bridge_methods(app_settings)
    return render_template(
        'admin/bridge.html',
        request_base_url=request.host_url.rstrip('/'),
        # The LAN address M3Us use; the ah4c modal pre-fills it because ah4c runs
        # elsewhere, where this browser's own origin (often localhost) is wrong.
        ah4c_scripts_default_url=public_base_url(),
        prismcast_url=app_settings.effective_prismcast_url() or '',
        prismcast_inner_url=app_settings.prismcast_inner_url or '',
        prismcast_max_height=int(app_settings.prismcast_max_height or 0),
        bridge_enabled=bool(app_settings.bridge_enabled),
        prismcast_enabled=bool(app_settings.prismcast_enabled),
        charon_url=app_settings.effective_charon_url() or '',
        # What the user adds to Charon's Trusted Origins: this server's LAN origin.
        charon_origin=_charon_origin_of(public_base_url()),
        drm_bridge_recoverable_count=_drm_bridge_recoverable_count(),
        bridge_methods=bridge_methods,
        bridge_coverage=_bridge_coverage(bridge_methods),
        fc_player_enabled=bool(app_settings.fc_player_bridge_enabled),
        fc_player_ip=_fc_player_ip_display(app_settings.effective_fc_player_bridge_adb_address()),
        fc_player_encoder_url=app_settings.saved_fc_player_bridge_encoder_url() or '',
        fc_player_hdmi_enabled=bool(app_settings.fc_player_bridge_hdmi_enabled),
        fc_player_idle_stop_enabled=bool(app_settings.fc_player_bridge_idle_stop_enabled),
        fc_player_captions_enabled=bool(app_settings.fc_player_bridge_captions_enabled),
        fc_player_audio_mode=app_settings.fc_player_bridge_audio_mode or 'auto',
        fc_player_ah4c_enabled=bool(app_settings.fc_player_bridge_ah4c_enabled),
        fc_player_ah4c_url=app_settings.fc_player_bridge_ah4c_url or '',
        ah4c_capture_fallover=bool(app_settings.ah4c_capture_fallover),
        adbtuner_url=app_settings.adbtuner_url or '',
        adbtuner_enabled=bool(app_settings.adbtuner_enabled),
        adbtuner_api_key_set=bool((app_settings.adbtuner_api_key or '').strip()),
        adbtuner_list_id=app_settings.adbtuner_list_id,
        capture_available=_capture_is_active(),
        external_player_enabled=_fc_player_bridge.external_player_configured(app_settings),
        external_player_token=_fc_player_bridge.external_player_token(app_settings),
        external_player_feed_slug=app_settings.external_player_feed_slug,
        external_player_feeds=Feed.query.filter_by(is_enabled=True).order_by(Feed.name).all(),
        external_player_token_from_env=bool(_fc_player_bridge.external_player_token_from_env()),
        external_player_env_name=_fc_player_bridge.EXTERNAL_PLAYER_TOKEN_ENV,
        fc_player_configured=bool(
            app_settings.fc_player_bridge_enabled
            and app_settings.effective_fc_player_bridge_adb_address()
            and app_settings.effective_fc_player_bridge_encoder_url()
        ),
        fc_player_ah4c_configured=_fc_player_bridge.ah4c_capture_configured(app_settings),
        capture_cpu_count=os.cpu_count() or 1,
    )


@admin_bp.route('/logs')
def logs():
    return render_template('admin/logs.html')


@admin_bp.route('/whats-new/seen', methods=['POST'])
def whats_new_seen():
    from app.whats_new import mark_seen
    return jsonify({'seen_at': mark_seen().isoformat() + 'Z'})


_STATION_REPORT_PER_PAGE = 100


def _station_cell_status(row, show_drm: bool) -> tuple[str, str]:
    """(label, tone) from what is stored. Nothing records a last successful
    check, so a healthy row is "Active", never "Live"."""
    reason = row.disable_reason or ''
    if reason.startswith('DRM'):
        return ('DRM' if show_drm else 'Unavailable'), 'bad'
    if reason:
        return reason, 'bad'
    if not row.is_active:
        return ('Scraper lost' if row.missed_scrapes else 'Inactive'), 'bad'
    if row.review_state == 'pending':
        return 'Pending review', 'warn'
    if row.requires_drm_bridge:
        return ('Bridge only' if show_drm else 'Unavailable'), 'info'
    if row.missed_scrapes:
        return 'At risk', 'warn'
    return 'Active', 'ok'


def _station_square(row, show_drm: bool, source_label: str) -> dict:
    """One source's copy of a station, as a square on the report's map."""
    label, tone = _station_cell_status(row, show_drm)
    si = row.stream_info or {}
    height = si.get('max_height') or 0
    resolution = ''
    if height:
        resolution = f'{height}p'
        if si.get('resolution_estimated'):
            resolution = '~' + resolution
        if si.get('video_codec') == 'hevc':
            resolution += ' HEVC'
    return {
        'source': row.source_name, 'source_label': source_label, 'name': row.name,
        'country': row.country, 'enabled': row.is_enabled, 'tone': tone, 'status': label,
        'resolution': resolution, 'height': height,
        'mark': ('4K' if height >= 2160 else str(height)) if height else '',
        'working': bool(row.is_active and not row.disable_reason),
    }


def _station_filter_ids(args) -> set[int] | None:
    """Ids of the channels matching the report's channel filters, or None when
    no filter is set. A station shows when any one of its copies matches."""
    q = channels_for_ui(db.session.query(Channel.id).join(Source))
    clauses = []
    if search := args.get('search', '').strip():
        clauses.append(Channel.name.ilike(f'%{search}%'))
    if (clause := _category_clause([c for c in args.getlist('category') if c.strip()])) is not None:
        clauses.append(clause)
    if (clause := _language_clause(args.get('language', ''))) is not None:
        clauses.append(clause)
    if country := args.get('country', ''):
        clauses.append(Channel.country == country)
    if sport := args.get('sport', ''):
        clauses.append(sport_filter_clause(sport))
    enabled = args.get('enabled', '')
    if enabled in ('0', '1'):
        clauses.append(Channel.is_enabled == (enabled == '1'))
    gracenote = args.get('gracenote', '')
    if gracenote == '1':
        clauses.append(db.and_(Channel.gracenote_id != None, Channel.gracenote_id != ''))
    elif gracenote == '0':
        clauses.append(db.or_(Channel.gracenote_id == None, Channel.gracenote_id == ''))
    height = db.func.json_extract(Channel.stream_info, '$.max_height')
    resolution = args.get('resolution', '')
    if resolution == '4k':
        clauses.append(height >= 2160)
    elif resolution == 'fhd':
        clauses.append(db.and_(height >= 1080, height < 2160))
    elif resolution == 'hd':
        clauses.append(db.and_(height >= 720, height < 1080))
    elif resolution == 'sd':
        clauses.append(height < 720)

    feed = None
    if slug := args.get('feed', ''):
        feed = Feed.query.filter_by(slug=slug).first()
    if not clauses and feed is None:
        return None
    if feed is not None:
        q = _apply_admin_feed_membership_filters(q, feed)
    return {r[0] for r in q.filter(*clauses).all()}


def _csv_text(value: str) -> str:
    """Channel names come from upstream: don't let a spreadsheet run one as a formula."""
    return "'" + value if value[:1] in ('=', '+', '-', '@', '\t', '\r') else value


def _station_report_csv(grid, columns, source_labels) -> Response:
    """The whole report, one row per station and one column per source."""
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(['Station', 'Also named', 'Working sources']
                    + [_csv_text(source_labels[c]) for c in columns])
    for row in grid:
        line = [_csv_text(row['name']), _csv_text(', '.join(row['other_names'])), row['working']]
        for c in columns:
            copies = row['cells'].get(c)
            if not copies:
                line.append('')
                continue
            top = copies[0]
            text = ', '.join(filter(None, (top['status'], top['resolution'],
                                           '' if top['enabled'] else 'disabled')))
            line.append(_csv_text(text + (f' (+{len(copies) - 1} more)' if len(copies) > 1 else '')))
        writer.writerow(line)
    # The BOM is what makes Excel read the file as UTF-8.
    return Response('\ufeff' + out.getvalue(), mimetype='text/csv', headers={
        'Content-Disposition': 'attachment; filename="station-availability.csv"',
        'Cache-Control': 'no-store',
    })


@admin_bp.route('/reports/station-availability')
def station_availability_report():
    from ..channel_tags import event_channel_clause
    from ..station_groups import group_stations, station_name

    args = request.args
    scope = args.get('scope', 'shared')
    if scope not in ('shared', 'unique', 'all'):
        scope = 'shared'
    kind = args.get('kind', 'linear')
    if kind not in ('linear', 'events', 'all'):
        kind = 'linear'
    show_drm = ui_context()['show_drm']

    # Column query, not ORM rows: Source.config can be megabytes per source.
    q = channels_for_ui(db.session.query(
        Channel.id, Channel.name, Channel.country, Channel.category,
        Channel.gracenote_id, Channel.gracenote_mode, Channel.stream_info,
        Channel.is_active, Channel.is_enabled, Channel.disable_reason,
        Channel.requires_drm_bridge, Channel.review_state, Channel.missed_scrapes,
        Source.name.label('source_name'), Source.display_name.label('source_label'),
    ).join(Source)).filter(
        Source.is_enabled == True, Source.epg_only == False,
        Channel.name != None, Channel.name != '',
    )
    if kind == 'linear':
        q = q.filter(~event_channel_clause())
    elif kind == 'events':
        q = q.filter(event_channel_clause())
    rows = q.all()

    source_labels = {r.source_name: r.source_label for r in rows}
    matching = _station_filter_ids(args)
    stations = []
    for members in group_stations(rows, _canonical_duplicate_name):
        if matching is not None and not any(m.id in matching for m in members):
            continue
        # Only working copies count as carrying a station; dead ones still get a cell.
        working = {m.source_name for m in members if m.is_active and not m.disable_reason}
        stations.append((station_name(members), members, working))
    stations.sort(key=lambda s: s[0].casefold())

    # Counted before the scope and column choices, so it answers "what would I
    # lose without this source" whatever the grid is showing.
    summary = {name: {'name': name, 'label': label, 'stations': 0, 'unique': 0, 'unique_on': 0}
               for name, label in source_labels.items()}
    for _name, members, sources in stations:
        for source in sources:
            summary[source]['stations'] += 1
        if len(sources) == 1:
            entry = summary[next(iter(sources))]
            entry['unique'] += 1
            if any(m.is_enabled and m.is_active and not m.disable_reason for m in members):
                entry['unique_on'] += 1
    summary_rows = sorted((e for e in summary.values() if e['stations']),
                          key=lambda e: e['label'].casefold())

    if scope == 'shared':
        stations = [s for s in stations if len(s[2]) > 1]
    elif scope == 'unique':
        stations = [s for s in stations if len(s[2]) == 1]
    picked = {c for c in args.getlist('cols') if c in source_labels}
    if picked:
        stations = [s for s in stations if any(m.source_name in picked for m in s[1])]
    # Columns come from every matching station, so they hold still across pages.
    # Busiest first, so the left of the map is the full part.
    carried = Counter(source for s in stations for source in {m.source_name for m in s[1]})
    # One chosen source keeps every column, itself first, to show what else
    # carries its stations; two or more are a side-by-side comparison.
    columns = sorted((n for n in carried if len(picked) < 2 or n in picked),
                     key=lambda n: (n not in picked, -carried[n], source_labels[n].casefold()))

    total = len(stations)
    # The CSV and the print view hold every matching station, not one page.
    view = args.get('view', '')
    per_page = max(total, 1) if view in ('csv', 'print') else _STATION_REPORT_PER_PAGE
    pages = max(1, math.ceil(total / per_page))
    page = min(max(args.get('page', 1, type=int), 1), pages)
    start = (page - 1) * per_page
    grid = []
    for name, members, working in stations[start:start + per_page]:
        squares = [_station_square(m, show_drm, source_labels[m.source_name]) for m in members]
        # A source's square shows its best copy: working, enabled, then resolution.
        squares.sort(key=lambda c: (not c['working'], not c['enabled'], -c['height'], c['name'].casefold()))
        best = max((c['height'] for c in squares if c['working']), default=0)
        cells = defaultdict(list)
        for c in squares:
            c['best'] = bool(best and c['working'] and c['height'] == best)
            cells[c['source']].append(c)
        grid.append({'name': name, 'cells': cells, 'working': len(working),
                     'other_names': sorted({m.name.strip() for m in members
                                            if m.name.strip().casefold() != name.casefold()},
                                           key=str.casefold),
                     'hidden': sorted((source_labels[n] for n in set(cells) - set(columns)),
                                      key=str.casefold)})
    if view == 'csv':
        return _station_report_csv(grid, columns, source_labels)

    from urllib.parse import urlencode
    base_qs = urlencode([(k, v) for k, v in args.items(multi=True)
                         if k not in ('page', 'view') and v])
    unpicked_qs = urlencode([(k, v) for k, v in args.items(multi=True)
                             if k not in ('page', 'cols', 'view') and v])

    def _facet(column):
        facet = channels_for_ui(db.session.query(column).join(Source)).filter(
            Source.is_enabled == True, column != None, column != '')
        return sorted(r[0] for r in facet.distinct().all())

    return render_template(
        'admin/station_availability_report.html',
        grid=grid, columns=columns, source_labels=source_labels, print_view=view == 'print',
        summary_rows=summary_rows, total=total, page=page, pages=pages,
        scope=scope, kind=kind, picked=picked, base_qs=base_qs, unpicked_qs=unpicked_qs,
        f=args, selected_categories=args.getlist('category'),
        categories=_facet(Channel.category), languages=_facet(Channel.language),
        countries=_facet(Channel.country), sports=_facet(Channel.sport),
        feeds=Feed.query.filter(Feed.is_enabled == True, Feed.slug != 'default').order_by(Feed.name).all(),
    )


@admin_bp.route('/reports/channel-changes')
def channel_changes_report():
    from ..timezone_utils import current_zoneinfo
    settings = AppSettings.get()
    local_tz = current_zoneinfo(settings.effective_timezone_name())
    now = datetime.now(local_tz)
    window_options = {
        '1d': 1,
        '3d': 3,
        '7d': 7,
        '30d': 30,
    }
    selected_window = (request.args.get('window') or '1d').strip().lower()
    seen_at = settings.whats_new_seen_at  # naive UTC, the dashboard card's marker
    if selected_window == 'since' and seen_at is None:
        selected_window = '1d'
    if selected_window not in window_options and selected_window != 'since':
        selected_window = '1d'
    # Channel kind: event channels (games, one-off events) churn daily and bury
    # the lineup changes, so the report defaults to regular linear channels.
    from ..channel_tags import event_channel_clause
    selected_kind = (request.args.get('kind') or 'linear').strip().lower()
    if selected_kind not in ('linear', 'events', 'all'):
        selected_kind = 'linear'
    kind_filters = {
        'linear': [~event_channel_clause()],
        'events': [event_channel_clause()],
        'all': [],
    }[selected_kind]
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if selected_window == 'since':
        window_days = None
        window_start = seen_at.replace(tzinfo=timezone.utc).astimezone(local_tz)
        filter_start = seen_at  # stored timestamps are UTC wall time
        window_heading = ' Since You Last Looked'
        window_stat = ' Since Last Looked'
    else:
        window_days = window_options[selected_window]
        window_start = today_start - timedelta(days=window_days - 1)
        filter_start = window_start
        window_heading = ' Today' if window_days == 1 else f' in Last {window_days} Days'
        window_stat = ' Today' if window_days == 1 else ' in Window'

    # NOTE: defer(Source.config) is load-bearing. Source.config is JSON and the
    # Roku source's is ~1.2MB; without deferring it, this (Channel, Source) join
    # carries+deserializes that blob on every joined row (hundreds of Roku rows
    # in a wide window), spiking the worker to >2GB. The report only reads
    # source.display_name / scrape_interval, so config is never needed here.
    new_rows = (
        db.session.query(Channel, Source)
        .join(Source, Source.id == Channel.source_id)
        .options(defer(Source.config))
        .filter(*kind_filters)
        .filter(Channel.created_at >= filter_start)
        .order_by(Channel.created_at.desc(), func.lower(Source.display_name).asc(), Channel.name.asc())
        .all()
    )

    inferred_lost_rows = (
        db.session.query(Channel, Source)
        .join(Source, Source.id == Channel.source_id)
        .options(defer(Source.config))
        .filter(*kind_filters)
        .filter(
            Channel.is_active == False,
            Channel.went_inactive_at >= filter_start,
        )
        .order_by(Channel.went_inactive_at.desc(), func.lower(Source.display_name).asc(), Channel.name.asc())
        .all()
    )

    at_risk_rows = (
        db.session.query(Channel, Source)
        .join(Source, Source.id == Channel.source_id)
        .options(defer(Source.config))
        .filter(*kind_filters)
        .filter(
            Channel.is_active == True,
            Channel.missed_scrapes > 0,
        )
        .order_by(Channel.missed_scrapes.desc(), Channel.last_seen_at.asc(), func.lower(Source.display_name).asc(), Channel.name.asc())
        .all()
    )

    returned_rows = (
        db.session.query(Channel, Source)
        .join(Source, Source.id == Channel.source_id)
        .options(defer(Source.config))
        .filter(*kind_filters)
        .filter(
            Channel.is_active == True,
            Channel.returned_at >= filter_start,
        )
        .order_by(Channel.returned_at.desc(), func.lower(Source.display_name).asc(), Channel.name.asc())
        .all()
    )

    # Pending-review queue: enabled slots whose upstream content swapped (e.g. a
    # Vizio FEATURED slot rotating to a different show under the same channelId).
    # identity_changed_at is cleared the moment the user edits Gracenote, so this
    # naturally drains as swaps are reviewed — it's a "needs attention" list, not
    # a complete history.
    content_swap_rows = (
        db.session.query(Channel, Source)
        .join(Source, Source.id == Channel.source_id)
        .options(defer(Source.config))
        .filter(*kind_filters)
        .filter(Channel.identity_changed_at >= filter_start)
        .order_by(Channel.identity_changed_at.desc(), func.lower(Source.display_name).asc(), Channel.name.asc())
        .all()
    )

    # The cards show the first few rows; their Show all dialog fetches the rest.
    section = request.args.get('section')
    if section:
        section_rows = {
            'new': new_rows,
            'inactive': inferred_lost_rows,
            'at_risk': at_risk_rows,
            'returned': returned_rows,
            'swapped': content_swap_rows,
        }.get(section)
        if section_rows is None:
            abort(404)
        return render_template('admin/_channel_change_rows.html', section=section, rows=section_rows)

    def _group_counts(rows):
        counts: dict[str, int] = defaultdict(int)
        for _channel, source in rows:
            counts[source.display_name] += 1
        return sorted(counts.items(), key=lambda item: (-item[1], item[0].casefold()))

    def _daily_counts(rows, attr_name: str):
        counts: dict[str, int] = defaultdict(int)
        for channel, _source in rows:
            dt = getattr(channel, attr_name, None)
            if not dt:
                continue
            counts[dt.date().isoformat()] += 1
        return sorted(counts.items(), key=lambda item: item[0], reverse=True)

    def _next_scrape_estimate(src, now_utc):
        # Shares its due-check math with app/worker.py's _is_source_due via
        # _scrape_due_calc, so the two never drift on cron/interval semantics.
        from ..worker import _scrape_due_calc
        last = src.last_scraped_at
        if last is not None and last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        _is_due, next_run = _scrape_due_calc(src, now_utc, last)
        return next_run

    # Per-source health summary
    now_utc = datetime.now(timezone.utc)
    all_sources = Source.query.filter(Source.is_enabled == True).order_by(func.lower(Source.display_name)).all()
    report_scrapers = _scraper_registry.get_all()  # built-in scrapers only, not user playlists
    source_health = []
    for src in all_sources:
        active = Channel.query.filter_by(source_id=src.id, is_active=True).count()
        if not active:
            continue
        at_risk = Channel.query.filter_by(source_id=src.id, is_active=True).filter(Channel.missed_scrapes > 0).count()
        source_health.append({
            'display_name': src.display_name,
            # FastChannels release that first shipped it; '' for user playlists
            # and custom channels, None for a registered but unreleased scraper.
            'added_in': (getattr(report_scrapers.get(src.name), 'added_in', None)
                         if src.name in report_scrapers else ''),
            'arrived_at': src.created_at,  # when it reached this install (None = predates tracking)
            'active': active,
            'at_risk': at_risk,
            'last_scraped_at': src.last_scraped_at,
            'scrape_interval': src.scrape_interval,
            'scrape_cron': src.scrape_cron,
            'next_scrape_at': _next_scrape_estimate(src, now_utc),
        })

    net_change = len(new_rows) - len(inferred_lost_rows)

    return render_template(
        'admin/channel_changes_report.html',
        now=now,
        today_start=today_start,
        window_start=window_start,
        selected_window=selected_window,
        window_days=window_days,
        window_options=window_options,
        window_heading=window_heading,
        selected_kind=selected_kind,
        window_stat=window_stat,
        has_seen_marker=seen_at is not None,
        new_rows=new_rows,
        new_counts=_group_counts(new_rows),
        new_daily_counts=_daily_counts(new_rows, 'created_at'),
        inferred_lost_rows=inferred_lost_rows,
        inferred_lost_counts=_group_counts(inferred_lost_rows),
        inferred_lost_daily_counts=_daily_counts(inferred_lost_rows, 'went_inactive_at'),
        at_risk_rows=at_risk_rows,
        at_risk_counts=_group_counts(at_risk_rows),
        returned_rows=returned_rows,
        returned_counts=_group_counts(returned_rows),
        content_swap_rows=content_swap_rows,
        content_swap_counts=_group_counts(content_swap_rows),
        content_swap_daily_counts=_daily_counts(content_swap_rows, 'identity_changed_at'),
        source_health=source_health,
        net_change=net_change,
        card_limit=12,
    )


@admin_bp.route('/help')
def help():
    return render_template('admin/help.html')
