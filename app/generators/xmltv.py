"""
XMLTV / EPG generator.

Performance design:
  - One query per channel (channel_id equality) so SQLite drives
    idx_programs_channel_end_start — each artifact's cost scales with its
    own channels, not the whole programs table.
  - Streaming generator — yields chunks so Flask/gunicorn never blocks
    waiting for the full multi-hundred-MB document to build in memory.
"""
from __future__ import annotations

import gzip
import io
import logging
from datetime import datetime, timedelta, timezone
from xml.etree.ElementTree import Element, SubElement, tostring

from ..channel_tags import is_event_channel
from ..extensions import db
from ..models import Program, AppSettings
from ..scrapers.playlist import is_playlist_source
from ..timezone_utils import current_zoneinfo
from ..url import proxy_logo_url
from .m3u import (_selected_channels, _tvg_id, _channel_display_name, _source_multi_country_map,
                  _sanitize, _build_channel_query, _prismcast_capturable, _drm_bridge_query_filters,
                  feed_to_query_filters, _apply_guide_partition, ENDED_EVENT_GUIDE_HOLD)

log = logging.getLogger(__name__)


def feed_xml_artifact_key(feed) -> str:
    """The unfiltered built-in Default feed serves the master XML file."""
    if feed.slug == 'default' and not feed_to_query_filters(feed.filters or {}):
        return 'master'
    return f'feed-{feed.slug}'

# Maps common scraped category variants to the canonical values Channels DVR
# recognises for guide filtering (Movie, Children, News, Sports, Drama).
_XMLTV_CAT_NORM = {
    'movies': 'Movie',
    'movie': 'Movie',
    'kids': 'Children',
    'children': 'Children',
    'kids & family': 'Children',
    'family': 'Children',
    'news': 'News',
    'news & politics': 'News',
    'sports': 'Sports',
    'sport': 'Sports',
    'drama': 'Drama',
}


def _xmltv_lang(value: str | None) -> str:
    return (value or '').strip() or 'en'


def _append_category(el, value: str, seen: set[str], lang: str = 'en') -> None:
    """Emit a <category> child, normalized and de-duplicated.

    `seen` holds the casefolded normalized labels already emitted on this
    programme so the same category isn't repeated (e.g. a "Plex" source name
    alongside a feed also named "Plex").
    """
    normalized = _XMLTV_CAT_NORM.get(value.casefold(), value)
    norm_key = normalized.casefold()
    if norm_key in seen:
        return
    seen.add(norm_key)
    SubElement(el, 'category', lang=lang).text = normalized


def generate_xmltv(filters: dict = None, base_url: str = None, feed_name: str = None) -> str:
    """Compatibility wrapper — full XML as a string. Use streaming for HTTP."""
    return ''.join(generate_xmltv_stream(filters, base_url, feed_name=feed_name))


def write_xmltv(fp, filters: dict = None, base_url: str = None, feed_name: str = None,
                native: bool = False) -> None:
    """Write XMLTV directly to a text file-like object."""
    for chunk in generate_xmltv_stream(filters, base_url, feed_name=feed_name, native=native):
        fp.write(chunk)


def generate_xmltv_gz(filters: dict = None, base_url: str = None, feed_name: str = None) -> bytes:
    """Return the full XML gzip-compressed as bytes."""
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode='wb', compresslevel=6) as gz:
        for chunk in generate_xmltv_stream(filters, base_url, feed_name=feed_name):
            gz.write(chunk.encode('utf-8'))
    return buf.getvalue()


def generate_xmltv_stream(filters: dict = None, base_url: str = None, feed_name: str = None,
                          native: bool = False):
    """
    Generator — yields UTF-8 text chunks of the XMLTV document.

    Programs are fetched one channel at a time (channel_id equality uses the
    composite (channel_id, end_time, start_time) index), bounded to the same
    non-gracenote channel set as tvg_map.  Programmes are therefore emitted
    grouped by channel — XMLTV does not require any particular order.
    """
    filters  = filters or {}
    base_url = (base_url or 'http://localhost:5523').rstrip('/')

    _s = AppSettings.get()
    _image_proxy = _s.image_proxy_enabled if _s.image_proxy_enabled is not None else True
    _program_posters = _s.epg_program_posters if _s.epg_program_posters is not None else True
    _event_filler_on = _s.event_guide_filler if _s.event_guide_filler is not None else True

    # Standard XMLTV excludes Gracenote-backed channels (those belong to the
    # Gracenote M3U source and must not be mixed with XMLTV-backed channels).
    # Native mode includes all channels and uses scraped EPG for everything.
    gracenote_filter = None if native else False
    channels = _selected_channels(filters, gracenote=gracenote_filter)

    # Include DRM channels the audit disabled but which the PrismCast feed bridges —
    # they share this XMLTV, so emit their guide too (a superset is harmless for the
    # standard feed, which simply doesn't reference them).
    _seen = {ch.id for ch in channels}
    for ch in _build_channel_query(_drm_bridge_query_filters(filters), activity='drm_bridge').all():
        if ch.id not in _seen and _prismcast_capturable(ch):
            channels.append(ch)
            _seen.add(ch.id)

    # Recently ended events: gone from the playlist, but a client that has not
    # reloaded it would otherwise show an empty row or invent its own airings.
    ended = []
    if _event_filler_on:
        ended_query = _build_channel_query(filters, activity='ended_events')
        ended = _apply_guide_partition(
            [ch for ch in ended_query.all() if ch.id not in _seen], gracenote_filter, None)
        channels.extend(ended)
    ended_ids = {ch.id for ch in ended}

    multi_country_map = _source_multi_country_map(channels)

    tvg_map      = {ch.id: _tvg_id(ch) for ch in channels}
    # Channel category map — used as fallback when prog.category is None
    ch_cat_map   = {ch.id: ch.category for ch in channels if ch.category}
    # Channel language map — used for XMLTV programme text metadata.
    ch_lang_map  = {ch.id: _xmltv_lang(ch.language) for ch in channels}
    # Source display name map — added as a final <category> tag on every programme
    ch_src_map      = {ch.id: ch.source.display_name for ch in channels}
    # Source internal name map — used to decide poster proxy policy per source
    ch_src_name_map = {ch.id: ch.source.name for ch in channels}
    # Event channels from custom playlists. Their guides say little about the
    # game, so its programme gets what the import inferred (app/sports.py):
    # "Sports event", the sport and league as categories, <live/> and <new/>,
    # and the channel logo (often matchup art) when it has no poster.
    # An event the user pointed at an additional XMLTV guide takes that guide's
    # schedule as is: none of the game treatment below applies to it.
    playlist_events = {ch.id: ch for ch in channels
                       if is_playlist_source(ch.source.name) and is_event_channel(ch)
                       and ch.guide_extra is None}
    channel_ids = set(tvg_map.keys())
    # Pre-sorted list for use in SQL IN() — matches exactly the non-gracenote
    # channel set so program fetching is bounded to XMLTV-visible channels only.
    # Ended events get filler only, never whatever programmes they still hold.
    channel_id_list = sorted(channel_ids - ended_ids)

    # Rolling 5-day window: include currently-airing programs (up to 2h ago)
    # through 5 days from now. Naive UTC matches how SQLite stores the values.
    epg_start = datetime.utcnow() - timedelta(hours=2)
    epg_end   = datetime.utcnow() + timedelta(days=5)

    # ── Header ────────────────────────────────────────────────────────────
    now_utc = datetime.now(tz=timezone.utc)
    yield '<?xml version="1.0" encoding="UTF-8"?>\n'
    yield (
        f'<tv generator-info-name="FastChannels"'
        f' generator-info-url="{_esc_attr(base_url)}"'
        f' date="{now_utc.strftime("%Y%m%d%H%M%S %z")}">\n'
    )

    # ── Channel elements ──────────────────────────────────────────────────
    for ch in channels:
        el = Element('channel', id=tvg_map[ch.id])
        display_name = _channel_display_name(ch, multi_country_map)
        SubElement(el, 'display-name').text = display_name
        if display_name != (ch.name or ''):
            SubElement(el, 'display-name').text = ch.name
        if ch.logo_url:
            SubElement(el, 'icon', src=proxy_logo_url(ch.logo_url, base_url, image_proxy_enabled=_image_proxy) or ch.logo_url)
        yield tostring(el, encoding='unicode') + '\n'

    # ── Programme elements — one indexed query per channel ───────────────
    # channel_id equality lets SQLite drive idx_programs_channel_end_start
    # (channel_id=?, end_time>?), so each artifact's cost is proportional to
    # its own channels.  The previous global id-keyset walked the entire
    # programs id range for every artifact regardless of feed size, re-binding
    # the full channel-id IN list on every page.  A channel's 5-day window is
    # a few hundred rows, so memory stays bounded per query.
    with_programs: set[int] = set()
    event_ids = {ch.id for ch in channels if is_event_channel(ch) and ch.guide_extra is None}
    filler_start = epg_start.replace(minute=0, second=0, microsecond=0)
    for ch_id in channel_id_list:
        programs = (
            db.session.query(Program)
            .filter(
                Program.channel_id == ch_id,
                Program.end_time   > epg_start,
                Program.start_time < epg_end,
            )
            .order_by(Program.id.asc())
            .all()
        )
        if programs:
            with_programs.add(ch_id)

        # An event channel is listed hours before its one programme, so fill
        # the lead-in and the hours after with blocks that say so; otherwise
        # clients show an empty row, or invent their own airings named after
        # the channel, which read as the game being on.
        is_event = ch_id in event_ids and programs
        if is_event:
            # Some upstream guides (custom playlists) pad an event with their own
            # "This event has not started/has ended" programmes. Those are
            # filler, not the event: drop them so our filler is named after the
            # real programme and the padding doesn't carry its categories.
            real = [p for p in programs if not _UPSTREAM_FILLER_RE.match(p.title or '')]
            if real:
                programs = real
        fill_event = is_event and _event_filler_on
        if fill_event:
            first = min(programs, key=lambda p: p.start_time)
            yield from _event_filler(
                tvg_map[ch_id], ch_lang_map.get(ch_id, 'en'), filler_start, first.start_time,
                'Event Not Started', f'{first.title} starts {_local_short(first.start_time)}.')

        for prog in programs:
            tvg_id = tvg_map.get(prog.channel_id)
            if not tvg_id:
                continue

            lang = ch_lang_map.get(prog.channel_id, 'en')
            channel_cat = ch_cat_map.get(prog.channel_id) or ''
            program_cat = prog.category or ''
            combined_cats = [c.strip() for c in f'{program_cat};{channel_cat}'.split(';') if c.strip()]
            cats = [c.casefold() for c in combined_cats]
            prog_type = getattr(prog, 'program_type', None)
            # A scraper-typed episode stays an episode on a "Movies" channel.
            is_movie = prog_type == 'movie' or (prog_type != 'episode' and ('movie' in cats or 'movies' in cats))
            episode_nums: list[tuple[str, str]] = []
            if prog.season and prog.episode and not is_movie:
                episode_nums.append(('xmltv_ns', f'{prog.season - 1}.{prog.episode - 1}.'))
                if prog.season >= 1 and prog.episode >= 1:
                    episode_nums.append(('onscreen', f'S{prog.season:02d}E{prog.episode:02d}'))

            # Channels DVR displays these ids as "<system>/<id>" — use the
            # channel's own source slug (e.g. "pluto") instead of the generic
            # "fastchannels" so users can tell providers apart at a glance.
            provider_system = ch_src_name_map.get(prog.channel_id) or 'fastchannels'

            series_id  = getattr(prog, 'series_id',  None)
            episode_id = getattr(prog, 'episode_id', None)
            if episode_id:
                system = 'dd_progid' if _is_tms_id(episode_id) else provider_system
                episode_nums.append((system, episode_id))

            el = Element('programme', attrib={
                'start':   _dt(prog.start_time),
                'stop':    _dt(prog.end_time),
                'channel': tvg_id,
            })
            SubElement(el, 'title', lang=lang).text = _sanitize(prog.title)
            if prog.episode_title and not is_movie:
                SubElement(el, 'sub-title', lang=lang).text = _sanitize(prog.episode_title)
            if prog.description:
                SubElement(el, 'desc', lang=lang).text = _sanitize(prog.description)
            if prog.original_air_date:
                SubElement(el, 'date').text = prog.original_air_date.strftime('%Y%m%d')
            # Track every category emitted (normalized, casefolded) so the source
            # name, feed name and synthetic Movie tag below don't duplicate one
            # already present — e.g. a feed named "Plex" on the Plex source.
            seen_categories: set[str] = set()
            # Use prog.category if set, fall back to channel category.
            # Split semicolon-joined strings into multiple <category> tags —
            # XMLTV allows multiple per programme and clients filter by them.
            for cat in combined_cats:
                # An episode on a "Movies" channel must not inherit a Movie
                # tag, or DVR clients file the recording as a film.
                if prog_type == 'episode' and cat.casefold() in ('movie', 'movies'):
                    continue
                _append_category(el, cat, seen_categories, lang=lang)
            pl_event = playlist_events.get(prog.channel_id)
            if pl_event is not None and _UPSTREAM_FILLER_RE.match(prog.title or ''):
                pl_event = None   # only placeholders on this channel: not the game
            if pl_event is not None:
                if pl_event.sport or pl_event.league or 'sports' in cats:
                    _append_category(el, 'Sports event', seen_categories, lang=lang)
                for extra in (pl_event.sport, pl_event.league):
                    if extra:
                        _append_category(el, extra, seen_categories, lang=lang)
            # Always add source name as a category so clients can filter by provider
            src_name = ch_src_map.get(prog.channel_id)
            if src_name:
                _append_category(el, src_name, seen_categories, lang=lang)
            # Add feed name as a category when generating a feed-specific EPG
            if feed_name:
                _append_category(el, feed_name, seen_categories, lang=lang)
            # Ensure <category>Movie</category> is emitted when program_type
            # signals a movie but the scraped category doesn't already say so.
            if prog_type == 'movie' and 'movie' not in cats and 'movies' not in cats:
                _append_category(el, 'Movie', seen_categories, lang=lang)
            if prog.poster_url and _program_posters:
                # Always the upstream URL, never our poster proxy: Channels DVR
                # saves this URL with each recording and loads it for as long as
                # the recording exists, long after our poster cache has dropped it.
                # (Roku used to go through the proxy because its CDN 403'd clients;
                # it no longer does.) The exception is a poster we saved because
                # its link doesn't last (app/saved_posters.py): that is a path
                # here, kept long after the program, and only needs the base URL.
                SubElement(el, 'icon', src=proxy_logo_url(prog.poster_url, base_url,
                                                          image_proxy_enabled=False))
            elif pl_event is not None and pl_event.logo_url and _program_posters:
                SubElement(el, 'icon', src=pl_event.logo_url)
            # <series-id> isn't part of the XMLTV DTD, but Channels DVR's own
            # docs document it as the way to give a recording pass a stable
            # series identity (getchannels.com/docs/.../custom-channels) — an
            # earlier DTD-compliance pass replaced this with an episode-num
            # entry, which Channels DVR doesn't read for series grouping, so
            # bring it back even though it fails strict --dtdvalid checks.
            if series_id:
                SubElement(el, 'series-id', system=provider_system).text = series_id
            for system, value in episode_nums:
                SubElement(el, 'episode-num', system=system).text = value
            if pl_event is not None:
                # Channels DVR: "new only" recording passes pick the game up.
                SubElement(el, 'new')
            if prog.rating:
                r = SubElement(el, 'rating', system='MPAA')
                SubElement(r, 'value').text = prog.rating
            if is_event and (prog.is_live or pl_event is not None):
                SubElement(el, 'live')
            yield tostring(el, encoding='unicode') + '\n'

        if fill_event:
            last = max(programs, key=lambda p: p.end_time)
            yield from _event_filler(
                tvg_map[ch_id], ch_lang_map.get(ch_id, 'en'), last.end_time,
                min(last.end_time + timedelta(hours=24), epg_end),
                'Event Ended', f'{last.title} ended {_local_short(last.end_time)}.')

    for ch in ended:
        hidden_at = ch.went_inactive_at.replace(second=0, microsecond=0, tzinfo=None)
        yield from _event_filler(
            tvg_map[ch.id], ch_lang_map.get(ch.id, 'en'), max(hidden_at, filler_start),
            min(hidden_at + ENDED_EVENT_GUIDE_HOLD, epg_end),
            'Event Ended', 'This event has ended.')

    # ── Synthetic hourly blocks for custom channels ───────────────────────
    # Custom channels have no scraped Program rows.  Emit repeating 1-hour
    # slots so EPG clients show the channel name instead of a blank grid.
    # Same for a playlist channel its guide doesn't cover (no guide URL, or no
    # matching tvg-id) — but only then, never alongside real programmes.
    custom_channels = [
        ch for ch in channels
        if ch.source.name == 'custom'
        or (is_playlist_source(ch.source.name)
            and (ch.source.config or {}).get('fill_missing_epg', True)
            and ch.id not in with_programs)
    ]
    if custom_channels:
        block_start = epg_start.replace(minute=0, second=0, microsecond=0)
        for ch in custom_channels:
            tvg_id = tvg_map.get(ch.id)
            if not tvg_id:
                continue
            block_delta = timedelta(minutes=ch.guide_block_minutes or 60)
            t = block_start
            while t < epg_end:
                slot_end = t + block_delta
                el = Element('programme', attrib={
                    'start':   _dt(t),
                    'stop':    _dt(slot_end),
                    'channel': tvg_id,
                })
                lang = ch_lang_map.get(ch.id, 'en')
                SubElement(el, 'title', lang=lang).text = _sanitize(ch.guide_title or ch.name)
                if ch.description:
                    SubElement(el, 'desc', lang=lang).text = _sanitize(ch.description)
                seen_categories = set()
                channel_cat = ch_cat_map.get(ch.id) or ''
                if channel_cat:
                    _append_category(el, channel_cat, seen_categories, lang=lang)
                src_name = ch_src_map.get(ch.id)
                if src_name:
                    _append_category(el, src_name, seen_categories, lang=lang)
                if feed_name:
                    _append_category(el, feed_name, seen_categories, lang=lang)
                art = ch.guide_art or ch.logo_url
                if art:
                    SubElement(el, 'icon', src=proxy_logo_url(art, base_url, image_proxy_enabled=_image_proxy) or art)
                yield tostring(el, encoding='unicode') + '\n'
                t = slot_end

    yield '</tv>\n'


import re as _re
_TMS_ID_RE = _re.compile(r'^(?:SH|EP|MV|SP|NO)\d{10,12}$')


# ── Helpers ───────────────────────────────────────────────────────────────

# Placeholder titles an upstream guide uses around an event, including our own
# filler's wording, so a guide re-imported from another FastChannels is caught.
_UPSTREAM_FILLER_RE = _re.compile(
    r'^\s*(?:this\s+)?event\s+(?:has\s+)?(?:not\s+(?:yet\s+)?started|ended|is\s+over|over)\b',
    _re.I,
)


def _event_filler(tvg_id: str, lang: str, start, stop, title: str, desc: str):
    """Hourly uncategorized blocks, so they stay out of clients' genre filters."""
    t = start
    while (stop - t).total_seconds() >= 60:
        slot_end = min(t + timedelta(hours=1), stop)
        el = Element('programme', attrib={'start': _dt(t), 'stop': _dt(slot_end), 'channel': tvg_id})
        SubElement(el, 'title', lang=lang).text = title
        SubElement(el, 'desc', lang=lang).text = _sanitize(desc)
        yield tostring(el, encoding='unicode') + '\n'
        t = slot_end


def _local_short(dt) -> str:
    """e.g. 'Sat 3:00 PM EDT' in the configured timezone."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    local = dt.astimezone(current_zoneinfo())
    return local.strftime('%a ') + local.strftime('%I:%M %p').lstrip('0') + local.strftime(' %Z')


def _is_tms_id(value: str) -> bool:
    return bool(_TMS_ID_RE.match(value or ''))


def _dt(dt) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.strftime('%Y%m%d%H%M%S %z')


def _esc_attr(s: str) -> str:
    return (s or '').replace('&', '&amp;').replace('"', '&quot;')
