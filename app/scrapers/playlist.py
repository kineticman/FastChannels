# app/scrapers/playlist.py
"""
User-supplied playlists: an M3U URL, optionally paired with an XMLTV guide.

Each playlist a user adds is its own Source row named `m3u_<slug>`, so it gets
its own schedule, enable toggle, channel-number range and feed filter like any
built-in source. There is one scraper class for all of them — the registry
resolves any `m3u_*` name to a per-source subclass of PlaylistScraper (see
registry.get), and the playlist's URLs live in that source's config.

Streams are passed through untouched (plain 302 at play time). Guide data is
imported into Program rows and re-emitted by our own XMLTV generator, so feeds,
numbering and enable/disable apply to these channels the same as scraped ones.
"""
from __future__ import annotations

import logging
import os
import re
import tempfile
import time
from collections import Counter
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import requests

from ..sports import infer_league, infer_sport
from .base import (
    BaseScraper, ChannelData, ConfigField, ProgramData, ScrapeSkipError,
    infer_language_from_metadata, EVENT_CHANNEL_TAG,
)
from .m3u_import import (
    M3UEntry, M3UPlaylist, assign_channel_ids, decode_m3u, parse_m3u, slugify,
)
from .xmltv_import import (
    XMLTVTooLargeError, close_open_ends, iter_xmltv, parse_xmltv_time, program_from_xmltv,
)

logger = logging.getLogger(__name__)

# Source.name prefix for playlist sources. Permanent: it is part of every
# tvg-id and play URL these channels are published under.
SOURCE_PREFIX = 'm3u_'
MAX_SLUG_LEN = 40

DEFAULT_MAX_CHANNELS = 2000
MAX_M3U_BYTES = 50 * 1024 * 1024
MAX_XMLTV_DOWNLOAD_BYTES = 400 * 1024 * 1024   # as served (usually gzipped)

# The XMLTV we publish covers a rolling 5 days; a little past that is plenty.
# Up to this many channels, the guide is imported for all of them, enabled or
# not. A playlist's channels usually arrive in the review queue; without this
# they would have no guide when approved, until the next scheduled refresh.
# Bigger playlists import the guide for enabled channels only, to bound rows.
GUIDE_ALL_CHANNELS_MAX = 500

# Playlist hosts often rate-limit per account. A 429 gets one retry after the
# host's Retry-After, capped so a scrape never stalls for long.
RATE_LIMIT_DEFAULT_WAIT = 10
RATE_LIMIT_MAX_WAIT = 30

# source_cache key: what the last scrape saw in the playlist, so the edit
# dialog can open without fetching it again.
SNAPSHOT_CACHE_KEY = 'playlist_snapshot'

# source_cache key: the channels each additional guide listed at the last
# import, for choosing which one a channel takes its listings from.
EXTRA_GUIDES_CACHE_KEY = 'extra_guide_channels'
EXTRA_GUIDE_CHANNELS_MAX = 5000
# Each listed channel keeps its next few programmes, so a channel's guide can
# be previewed when choosing it.
EXTRA_GUIDE_PREVIEW_PROGRAMMES = 10
EXTRA_GUIDE_PREVIEW_HOURS = 48

EPG_PAST_HOURS = 2
EPG_FUTURE_DAYS = 7

_LANGUAGE_NAMES = {
    'english': 'en', 'spanish': 'es', 'espanol': 'es', 'español': 'es',
    'french': 'fr', 'german': 'de', 'italian': 'it', 'portuguese': 'pt',
    'dutch': 'nl', 'russian': 'ru', 'arabic': 'ar', 'hindi': 'hi',
    'chinese': 'zh', 'japanese': 'ja', 'korean': 'ko', 'turkish': 'tr',
    'polish': 'pl', 'greek': 'el', 'maori': 'mi',
}


class PlaylistError(ScrapeSkipError):
    """A playlist or its guide couldn't be fetched or parsed. A skip, not a
    crash: the worker records the message and leaves existing channels alone."""


def is_playlist_source(name: str | None) -> bool:
    return bool(name) and name.startswith(SOURCE_PREFIX)


def group_miss_limit(config: dict, group: str | None, kind: str) -> int:
    """Return a group's configured miss limit, or zero when it has none."""
    policies = (config or {}).get('group_lifecycle') or {}
    if not isinstance(policies, dict) or group is None:
        return 0
    policy = next((value for name, value in policies.items()
                   if isinstance(name, str) and name.casefold() == group.casefold()), None)
    if not isinstance(policy, dict) or policy.get('type') != kind:
        return 0
    try:
        key = 'delete_after_misses' if kind == 'event' else 'disable_after_misses'
        limit = int(policy.get(key))
    except (TypeError, ValueError):
        return 0
    return limit if 1 <= limit <= 30 else 0


def event_group_miss_limit(config: dict, group: str | None) -> int:
    return group_miss_limit(config, group, 'event')


def linear_group_miss_limit(config: dict, group: str | None) -> int:
    return group_miss_limit(config, group, 'linear')


def redact_url(url: str | None) -> str:
    """URL safe to log or show in last_error: scheme and host only. Playlist
    URLs carry credentials in the query (username/password) or the path
    (a per-user key, e.g. https://host/w/<key>), so both are elided."""
    try:
        parts = urlsplit(url or '')
    except ValueError:
        return '(invalid URL)'
    host = parts.hostname or ''
    if not parts.scheme or not host:
        return '(invalid URL)'
    if parts.port:
        host = f'{host}:{parts.port}'
    elided = '/…' if parts.path.strip('/') or parts.query else ''
    return f'{parts.scheme}://{host}{elided}'


def validate_url(url: str | None, label: str) -> str:
    url = (url or '').strip()
    try:
        parts = urlsplit(url)
    except ValueError:
        parts = None
    if not parts or parts.scheme not in ('http', 'https') or not parts.hostname:
        raise PlaylistError(f'{label} must be an http:// or https:// URL')
    return url


def _retry_after_seconds(value: str | None) -> int | None:
    """Seconds to wait per a Retry-After header (delta-seconds form only), or
    None when the host asks for longer than RATE_LIMIT_MAX_WAIT: retrying
    sooner than asked only earns another 429 and holds the scraper worker."""
    try:
        wait = int((value or '').strip())
    except ValueError:
        wait = RATE_LIMIT_DEFAULT_WAIT
    if wait > RATE_LIMIT_MAX_WAIT:
        return None
    return max(1, wait)


def _download(session: requests.Session, url: str, label: str, limit: int,
              user_agent: str | None = None, dest=None, retry_rate_limit: bool = True) -> bytes | None:
    """GET `url` with a hard size cap. Returns the body, or writes it to `dest`
    (a binary file object) and returns None. Errors never include the full URL.
    retry_rate_limit=False fails a 429 at once, for callers a person is waiting on."""
    headers = {'User-Agent': user_agent} if user_agent else {}
    try:
        for attempt in range(2):
            r = session.get(url, headers=headers, stream=True, timeout=(15, 120))
            if r.status_code != 429 or attempt or not retry_rate_limit:
                break
            wait = _retry_after_seconds(r.headers.get('Retry-After'))
            if wait is None:
                break
            r.close()
            logger.info('%s rate-limited (HTTP 429) by %s; retrying in %ds', label, redact_url(url), wait)
            time.sleep(wait)
        with r:
            if r.status_code == 429:
                raise PlaylistError(f'{label} request failed: {urlsplit(url).hostname} is rate-limiting requests '
                                    '(HTTP 429). Try again in a minute.')
            if r.status_code >= 400:
                raise PlaylistError(f'{label} request failed: HTTP {r.status_code} from {redact_url(url)}')
            # raw + decode_content: honour Content-Encoding, but count the
            # bytes we actually keep.
            r.raw.decode_content = True
            chunks, total = [], 0
            while True:
                chunk = r.raw.read(256 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > limit:
                    raise PlaylistError(f'{label} is larger than {limit // (1024 * 1024)} MB; refusing to import it')
                if dest is not None:
                    dest.write(chunk)
                else:
                    chunks.append(chunk)
            return None if dest is not None else b''.join(chunks)
    except PlaylistError:
        raise
    except Exception as exc:
        # Deliberately not chained: requests' messages embed the full URL, and
        # a user's unreachable playlist host is not a network outage for the
        # worker to back off every other source over.
        raise PlaylistError(
            f'{label} could not be fetched from {redact_url(url)}: {type(exc).__name__}'
        ) from None


def fetch_playlist(session: requests.Session, url: str, user_agent: str | None = None,
                   retry_rate_limit: bool = True) -> M3UPlaylist:
    url = validate_url(url, 'Playlist URL')
    body = _download(session, url, 'Playlist', MAX_M3U_BYTES, user_agent, retry_rate_limit=retry_rate_limit)
    text = decode_m3u(body)
    if '#EXTINF' not in text.upper():
        raise PlaylistError('That URL did not return an M3U playlist (no #EXTINF entries found)')
    playlist = parse_m3u(text)
    if not playlist.entries:
        raise PlaylistError('The playlist has no entries with a usable http(s) stream URL')
    return playlist


def playlist_summary(playlist: M3UPlaylist) -> dict:
    """What the playlist dialog shows about a playlist: its groups with
    channel counts, and how many entries carry ids, headers or DRM."""
    entries = playlist.entries
    groups = Counter(e.group for e in entries)
    return {
        'channel_count':  len(entries),
        'skipped':        playlist.skipped,
        'groups':         [{'name': name, 'count': count}
                           for name, count in sorted(groups.items(), key=lambda kv: (kv[0] == '', kv[0].casefold()))],
        'with_tvg_id':    sum(1 for e in entries if e.attr('tvg-id')),
        'with_gracenote': sum(1 for e in entries if e.attr('tvc-guide-stationid')),
        'with_headers':   sum(1 for e in entries if e.headers),
        'with_drm':       sum(1 for e in entries if e.has_drm_props),
        'guide_url_detected': playlist.guide_url or '',
    }


def _as_list(value) -> list[str]:
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    return [part.strip() for part in str(value or '').split(',') if part.strip()]


def filter_entries(entries: list[M3UEntry], config: dict) -> list[M3UEntry]:
    raw_groups = config.get('groups_include')
    # Kept as-is, blanks included: '' selects entries with no group-title.
    groups = {str(g).strip().casefold() for g in raw_groups} if isinstance(raw_groups, (list, tuple)) else set()
    excludes = [x.casefold() for x in _as_list(config.get('name_exclude'))]
    out = []
    for entry in entries:
        if groups and entry.group.casefold() not in groups:
            continue
        name = entry.name.casefold()
        if any(x in name for x in excludes):
            continue
        out.append(entry)
    return out


def max_channels(config: dict) -> int:
    try:
        return max(1, int(config.get('max_channels') or DEFAULT_MAX_CHANNELS))
    except (TypeError, ValueError):
        return DEFAULT_MAX_CHANNELS


def _language(entry: M3UEntry, default: str) -> str:
    """An entry's own tvg-language wins. Without one, fall back to the same
    name-based Spanish detection the built-in scrapers use, then to the
    playlist's default."""
    raw = entry.attr('tvg-language').split(';')[0].split(',')[0].strip().casefold()
    if raw in _LANGUAGE_NAMES:
        return _LANGUAGE_NAMES[raw]
    if 2 <= len(raw) <= 3 and raw.isalpha():
        return raw
    return infer_language_from_metadata(entry.name, entry.group, default=default)


def _country(entry: M3UEntry, default: str) -> str:
    raw = entry.attr('tvg-country').split(';')[0].split(',')[0].strip().upper()
    return raw if len(raw) == 2 and raw.isalpha() else default


def _stream_type(url: str) -> str:
    path = urlsplit(url).path.lower()
    if '.mpd' in path:
        return 'dash'
    if path.endswith('.ts'):
        return 'mpegts'
    return 'hls'


def _gracenote_id(entry: M3UEntry) -> str | None:
    from ..gracenote_map import normalize_gracenote_id
    raw = entry.attr('tvc-guide-stationid')
    return normalize_gracenote_id(raw) if raw else None


def _split_values(raw: str) -> list[str]:
    return [part.strip() for part in raw.replace(';', ',').split(',') if part.strip()]


_NETWORK_PREFIX_RE = re.compile(r'^\s*\[[^\]]*\]\s*')

_GROUP_SPLIT_RE = re.compile(r'\s*[;|:]\s*|\s+-\s+')


def _raw_category(group: str, genres: list[str]) -> str | None:
    """The raw category handed to category_for_channel().

    Group-titles often wrap a genre in other text: several genres
    ("Movies;Series"), a provider suffix ("NBA - SomeIPTV") or a region
    prefix ("UK: Sports"). The whole string then normalises to nothing, so
    prefer the first part that does. A group naming only a league or sport
    ("NBA", "Serie A") is Sports. Otherwise the group goes through as-is."""
    from .category_utils import normalize_category
    if group and not normalize_category(group):
        parts = [p for p in _GROUP_SPLIT_RE.split(group) if p]
        for part in parts if len(parts) > 1 else ():
            if normalize_category(part):
                return part
        if infer_sport([group]):
            return 'Sports'
    return group or (genres[0] if genres else None)


def _placeholder_minutes(entry: M3UEntry) -> int | None:
    """tvc-guide-placeholders is the placeholder block length in seconds."""
    raw = entry.attr('tvc-guide-placeholders')
    if not raw.isdigit():
        return None
    return min(max(int(raw) // 60, 5), 24 * 60)


def entries_to_channels(entries: list[M3UEntry], config: dict) -> list[ChannelData]:
    default_language = (config.get('default_language') or 'en').strip().lower() or 'en'
    default_country = (config.get('default_country') or 'US').strip().upper() or 'US'
    channels = []
    for channel_id, entry in assign_channel_ids(entries):
        group = entry.group
        # Channels DVR's per-channel guide hints. tvc-guide-genres/-tags are
        # free-form labels; kept with the group name as the channel's raw tags.
        genres = _split_values(entry.attr('tvc-guide-genres'))
        tags = ([group] if group and group != EVENT_CHANNEL_TAG else []) + [
            t for t in genres + _split_values(entry.attr('tvc-guide-tags'))
            if t != group and t != EVENT_CHANNEL_TAG
        ]
        if event_group_miss_limit(config, group) and EVENT_CHANNEL_TAG not in tags:
            tags.append(EVENT_CHANNEL_TAG)
        # Playlists name no sport; an event's is inferred from its name and labels.
        sport = infer_sport([entry.name, *tags]) if EVENT_CHANNEL_TAG in tags else None
        # Its league likewise, from the name first. A leading "[ESPN]"-style
        # network prefix is left out: "[NFL Network] College Football: …" is NCAAF.
        league = (infer_league([_NETWORK_PREFIX_RE.sub('', entry.name), *tags])
                  if EVENT_CHANNEL_TAG in tags else None)
        guide_title = entry.attr('tvc-guide-title')
        channels.append(ChannelData(
            source_channel_id=channel_id,
            name=entry.name,
            stream_url=entry.url,
            logo_url=entry.attr('tvg-logo') or None,
            slug=slugify(entry.name) or channel_id,
            # Raw group name in; the worker runs it through
            # category_for_channel() like every other source's category.
            category=_raw_category(group, genres),
            language=_language(entry, default_language),
            country=_country(entry, default_country),
            stream_type=_stream_type(entry.url),
            # The playlist's own number is kept as text only — the integer
            # allocator owns Channel.number.
            provider_number=entry.attr('tvg-chno', 'channel-number') or None,
            gracenote_id=_gracenote_id(entry),
            # The untouched tvg-id is what the XMLTV guide is keyed on.
            guide_key=entry.attr('tvg-id') or None,
            tags=tags,
            playlist_group=group,
            sport=sport,
            league=league,
            # Shown in the placeholder guide blocks of a channel the XMLTV
            # doesn't cover, and passed on in our own M3U.
            description=entry.attr('tvc-guide-description', 'tvg-description') or None,
            guide_title=guide_title if guide_title and guide_title != entry.name else None,
            guide_art=entry.attr('tvc-guide-art') or None,
            guide_block_minutes=_placeholder_minutes(entry),
        ))
    return channels


def _add_preview(upcoming: list, el, now: datetime, until: datetime) -> None:
    """Keep a channel's next few programmes (still on, or starting before
    `until`) in `upcoming`, in start order."""
    start = parse_xmltv_time(el.get('start'))
    stop = parse_xmltv_time(el.get('stop'))
    title = (el.findtext('title') or '').strip()
    if not title or start is None or start >= until or (stop is not None and stop <= now):
        return
    # UTC, so the ISO strings sort in time order whatever offset the guide uses.
    start = start.astimezone(timezone.utc)
    stop = stop.astimezone(timezone.utc) if stop else None
    if len(upcoming) >= EXTRA_GUIDE_PREVIEW_PROGRAMMES and start.isoformat() >= upcoming[-1]['start']:
        return
    upcoming.append({
        'title': title[:200],
        'subtitle': (el.findtext('sub-title') or '').strip()[:200] or None,
        'start': start.isoformat(),
        'stop': stop.isoformat() if stop else None,
    })
    upcoming.sort(key=lambda p: p['start'])
    del upcoming[EXTRA_GUIDE_PREVIEW_PROGRAMMES:]


class PlaylistScraper(BaseScraper):
    # No source_name: this class is never registered or seeded itself. The
    # registry hands out a subclass per `m3u_*` source with the name filled in.
    source_name = None
    display_name = 'Playlist'
    source_category = 'custom'
    scrape_interval = 720
    min_scrape_interval = 60
    stream_audit_enabled = False
    # Only the guide picker reads it; keep it off the play path.
    LAZY_CACHE_KEYS = frozenset({EXTRA_GUIDES_CACHE_KEY})
    epg_quality = 'full'

    phase_timeouts = {
        'init':      30,
        'bootstrap': 60,
        'channels':  300,
        'epg':       1800,
    }

    # The playlist and guide URLs, groups, language and country are edited in
    # the playlist dialog (which validates and previews them), not here.
    config_schema = [
        ConfigField(
            'name_exclude', 'Skip channels containing',
            placeholder='e.g. backup, 4K, [VOD]',
            help_text='Comma-separated. Any channel whose name contains one of these is left out of the import.',
        ),
        ConfigField(
            'max_channels', 'Channel limit', field_type='number',
            default=DEFAULT_MAX_CHANNELS,
            help_text='The import refuses to run if the playlist (after the group filter) has more channels than this.',
        ),
        ConfigField(
            'user_agent', 'User-Agent',
            placeholder='Leave blank unless the playlist host requires one',
            help_text='Sent when downloading the playlist and guide. Not sent to the streams themselves.',
        ),
    ]

    def _user_agent(self) -> str | None:
        return (self.config.get('user_agent') or '').strip() or None

    # ── channels ─────────────────────────────────────────────

    def fetch_channels(self) -> list[ChannelData]:
        # Any failure raises. Returning [] would read as "every channel is gone"
        # to the reconcile step.
        self.allow_suspicious_channel_collapse = False
        playlist = fetch_playlist(self.session, self.config.get('m3u_url'), self._user_agent())
        self._update_cache(SNAPSHOT_CACHE_KEY, {
            **playlist_summary(playlist),
            'm3u_url': self.config.get('m3u_url'),
            'checked_at': datetime.now(timezone.utc).isoformat(),
        })
        entries = filter_entries(playlist.entries, self.config)
        if not entries:
            selected = self.config.get('groups_include') or []
            # A valid playlist may temporarily omit every selected event group.
            # Count that as an accepted empty import so those events can retire.
            if selected and all(event_group_miss_limit(self.config, group) for group in selected):
                self.allow_suspicious_channel_collapse = True
                logger.info('[%s] selected event groups absent from playlist; accepting empty event import',
                            self.source_name)
                return []
            raise PlaylistError(
                f'The playlist has {len(playlist.entries)} channels but none match the selected groups'
            )
        limit = max_channels(self.config)
        if len(entries) > limit:
            raise PlaylistError(
                f'The playlist has {len(entries)} channels after filtering, over the limit of {limit}. '
                'Select fewer groups or raise the channel limit.'
            )
        channels = entries_to_channels(entries, self.config)
        with_headers = sum(1 for e in entries if e.headers)
        logger.info('[%s] %d channels from playlist (%d skipped without a stream URL, %d declare request headers)',
                    self.source_name, len(channels), playlist.skipped, with_headers)
        return channels

    # ── EPG ──────────────────────────────────────────────────

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        epg_url = (self.config.get('epg_url') or '').strip()
        extra_urls = [u for u in (self.config.get('extra_epg_urls') or []) if isinstance(u, str) and u.strip()]
        if not epg_url and not extra_urls:
            return []

        enabled_ids = kwargs.get('enabled_ids')
        if len(channels) <= GUIDE_ALL_CHANNELS_MAX:
            enabled_ids = None
        wanted = [ch for ch in channels if enabled_ids is None or ch.source_channel_id in enabled_ids]
        if not wanted:
            logger.info('[%s] guide: skipped, no enabled channels to import it for', self.source_name)
            return []

        # Channels the user pointed at an additional guide take their listings
        # from it alone; the main guide skips them. Guide 0 is the main guide
        # itself under another of its channel ids (the tvg-id is wrong).
        wanted_ids = {ch.source_channel_id for ch in wanted}
        all_overrides = self._guide_overrides(len(extra_urls), bool(epg_url))
        overrides = {sid: o for sid, o in all_overrides.items() if sid in wanted_ids}

        now = datetime.now(timezone.utc)
        window = (now - timedelta(hours=EPG_PAST_HOURS), now + timedelta(days=EPG_FUTURE_DAYS))
        programs: list[ProgramData] = []
        main_listing = None

        if epg_url:
            # XMLTV channel id → our channel ids. Several playlist entries can
            # share one guide channel (HD/SD variants).
            by_guide_id: dict[str, list[str]] = {}
            by_name: dict[str, list[str]] = {}
            for ch in wanted:
                if ch.source_channel_id in overrides:
                    guide, xmltv_id = overrides[ch.source_channel_id]
                    if guide == 0:
                        by_guide_id.setdefault(xmltv_id.casefold(), []).append(ch.source_channel_id)
                    continue
                if ch.guide_key:
                    by_guide_id.setdefault(ch.guide_key.casefold(), []).append(ch.source_channel_id)
                else:
                    # No tvg-id: fall back to matching the guide's display-name.
                    by_name.setdefault(ch.name.casefold(), []).append(ch.source_channel_id)
            # Its channel list is saved too, for pointing a channel at another
            # of its channels in the guide picker.
            seen: dict[str, dict] = {}
            programs += self._import_guide(validate_url(epg_url, 'Guide URL'), 'Guide',
                                           by_guide_id, by_name, window, channels_seen=seen)
            main_listing = {'url': epg_url, 'channels': list(seen.values())[:EXTRA_GUIDE_CHANNELS_MAX]}
            listed = {xid.casefold() for xid, info in seen.items() if info['programmes']}
            remapped = {o[1].casefold() for o in overrides.values() if o[0] == 0}
            for xmltv_id in sorted(remapped - listed):
                logger.warning('[%s] the guide has no programmes for channel id %r, which a channel '
                               'points at; it gets placeholder blocks', self.source_name, xmltv_id)

        # Every additional guide is read even when no channel uses it yet: its
        # channel list is saved for picking which channel to point at.
        # One that fails is skipped, keeping its last channel list and its
        # channels' stored listings: it must not cost the playlist the guides
        # that did load.
        listings = []
        failed: list[PlaylistError] = []
        for index, url in enumerate(extra_urls, 1):
            label = f'Additional guide {index}'
            by_guide_id = {}
            for sid, (guide, xmltv_id) in overrides.items():
                if guide == index:
                    by_guide_id.setdefault(xmltv_id.casefold(), []).append(sid)
            seen: dict[str, dict] = {}
            try:
                programs += self._import_guide(validate_url(url, label), label, by_guide_id, {}, window,
                                               channels_seen=seen)
            except PlaylistError as exc:
                logger.warning('[%s] %s skipped, keeping what its last import listed: %s',
                               self.source_name, label, exc)
                failed.append(exc)
                last = self.load_lazy_cache_key(EXTRA_GUIDES_CACHE_KEY) or {}
                listings += [g for g in last.get('guides') or [] if g.get('url') == url][:1]
                continue
            listings.append({'url': url, 'channels': list(seen.values())[:EXTRA_GUIDE_CHANNELS_MAX]})
            listed = {xid.casefold() for xid, info in seen.items() if info['programmes']}
            for xmltv_id, sids in by_guide_id.items():
                if xmltv_id not in listed:
                    logger.warning('[%s] %s has no programmes for channel id %r, which %d channel(s) '
                                   'point at; they get placeholder blocks', self.source_name, label,
                                   xmltv_id, len(sids))
        if failed and not epg_url and len(failed) == len(extra_urls):
            raise failed[0]   # nothing loaded at all: show it on the source
        self._update_cache(EXTRA_GUIDES_CACHE_KEY, {
            'checked_at': now.isoformat(),
            'main': main_listing,
            'guides': listings,
        })

        # A guide picked while this import ran: its channel's listings here are
        # from the old guide, and the import queued behind this one has the new.
        latest = self._guide_overrides(len(extra_urls), bool(epg_url))
        changed = {sid for sid in all_overrides.keys() | latest.keys()
                   if all_overrides.get(sid) != latest.get(sid)}
        if changed:
            programs = [p for p in programs if p.source_channel_id not in changed]

        programs = [p for p in close_open_ends(programs) if p.end_time >= window[0]]
        matched = len({p.source_channel_id for p in programs})
        logger.info('[%s] guide: %d programmes for %d of %d channels%s',
                    self.source_name, len(programs), matched, len(wanted),
                    f' ({len(overrides)} from additional guides)' if overrides else '')
        return programs

    def _guide_overrides(self, extra_count: int, has_main: bool = True) -> dict[str, tuple[int, str]]:
        """{source_channel_id: (guide number, its channel id)} for this
        playlist's channels pointed at one of its additional guides (1…n) or
        at another channel of its main guide (0)."""
        if not extra_count and not has_main:
            return {}
        from ..extensions import db
        from ..models import Channel, Source
        rows = (db.session.query(Channel.source_channel_id, Channel.guide_extra, Channel.guide_extra_id)
                .join(Source, Source.id == Channel.source_id)
                .filter(Source.name == self.source_name,
                        Channel.guide_extra != None, Channel.guide_extra_id != None)
                .all())
        return {sid: (guide, xmltv_id) for sid, guide, xmltv_id in rows
                if sid and xmltv_id and (1 if not has_main else 0) <= guide <= extra_count}

    def _import_guide(self, url: str, label: str, by_guide_id: dict[str, list[str]],
                      by_name: dict[str, list[str]], window, channels_seen: dict | None = None,
                      ) -> list[ProgramData]:
        """Download one XMLTV guide and return programmes for our channels it
        covers, matched by channel id (by_guide_id, casefolded) or display-name
        (by_name). channels_seen, if given, collects every channel the guide
        lists: {id: {'id', 'name', 'programmes', 'upcoming'}}, 'upcoming' being
        its next few programmes, for previewing it."""
        window_start, window_end = window
        now = datetime.now(timezone.utc)
        preview_end = now + timedelta(hours=EXTRA_GUIDE_PREVIEW_HOURS)
        fd, path = tempfile.mkstemp(prefix='fc-xmltv-', suffix='.tmp')
        programs: list[ProgramData] = []
        try:
            with os.fdopen(fd, 'wb') as fp:
                _download(self.session, url, label, MAX_XMLTV_DOWNLOAD_BYTES, self._user_agent(), dest=fp)

            targets: dict[str, list[str]] = {}
            try:
                for tag, el in iter_xmltv(path):
                    if tag == 'channel':
                        xmltv_id = el.get('id') or ''
                        if channels_seen is not None and xmltv_id not in channels_seen:
                            channels_seen[xmltv_id] = {
                                'id': xmltv_id,
                                'name': next((dn.text.strip() for dn in el.findall('display-name')
                                              if dn.text and dn.text.strip()), xmltv_id),
                                'programmes': False,
                                'upcoming': [],
                            }
                        sids = list(by_guide_id.get(xmltv_id.casefold(), ()))
                        if not sids and by_name:
                            for dn in el.findall('display-name'):
                                sids = by_name.get((dn.text or '').strip().casefold(), [])
                                if sids:
                                    break
                        if sids:
                            targets.setdefault(xmltv_id, []).extend(sids)
                        continue

                    xmltv_id = el.get('channel') or ''
                    if channels_seen is not None:
                        seen = channels_seen.setdefault(
                            xmltv_id, {'id': xmltv_id, 'name': xmltv_id, 'programmes': False, 'upcoming': []})
                        seen['programmes'] = True
                        _add_preview(seen['upcoming'], el, now, preview_end)
                    # A guide that lists <programme> before (or without) its
                    # <channel> elements still matches on tvg-id.
                    sids = targets.get(xmltv_id) or by_guide_id.get(xmltv_id.casefold())
                    if not sids:
                        continue
                    first = program_from_xmltv(sids[0], el, allow_open_end=True)
                    if first is None or first.start_time > window_end:
                        continue
                    if first.end_time is not None and first.end_time < window_start:
                        continue
                    programs.append(first)
                    for sid in sids[1:]:
                        programs.append(program_from_xmltv(sid, el, allow_open_end=True))
            except ET.ParseError as exc:
                raise PlaylistError(f'{label} is not valid XMLTV: {exc}') from None
            except (OSError, EOFError) as exc:
                raise PlaylistError(f'{label} could not be read (truncated or corrupt download): '
                                    f'{type(exc).__name__}') from None
            except XMLTVTooLargeError as exc:
                raise PlaylistError(str(exc)) from None
        finally:
            try:
                os.unlink(path)
            except OSError:
                pass
        return programs

    # ── resolve ──────────────────────────────────────────────

    def resolve(self, raw_url: str) -> str:
        return raw_url
