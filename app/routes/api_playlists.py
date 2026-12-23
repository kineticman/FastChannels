"""Admin API for user-created playlist sources (an M3U URL, optionally paired
with an XMLTV guide). Each playlist is its own Source row named `m3u_<slug>`;
see app/scrapers/playlist.py."""
import logging
import os
import re
import tempfile
import time
from datetime import datetime, timezone
from collections import Counter

import requests
from flask import Blueprint, abort, jsonify, request

from ..extensions import db
from ..event_lifecycle import delete_event
from ..config_store import load_source_cache_key
from ..models import Source, Channel, Feed, Program
from ..scrapers.m3u_import import slugify
from ..scrapers.playlist import (
    DEFAULT_MAX_CHANNELS, MAX_SLUG_LEN, SOURCE_PREFIX, PlaylistError, PlaylistScraper,
    SNAPSHOT_CACHE_KEY, _download, fetch_playlist, is_playlist_source, playlist_summary, validate_url,
)
from ..scrapers.xmltv_import import iter_xmltv
from .api_shared import _invalidate_and_refresh_xml
from .tasks import trigger_playlist_delete, trigger_scrape

logger = logging.getLogger(__name__)

playlists_bp = Blueprint('api_playlists', __name__)

# Below this many channels the dialog pre-selects "enable all now"; above it,
# "send to review". The user can pick either.
ENABLE_NOW_THRESHOLD = 100

# Extra XMLTV guides a playlist can take individual channels' listings from
# (a channel is pointed at one in its guide settings). A few is plenty; each
# is downloaded on every import that uses it.
MAX_EXTRA_GUIDES = 3

# The preview only samples a guide to report how many channels it covers, so it
# gives up on anything big rather than hold the request open.
_PREVIEW_GUIDE_BYTES = 64 * 1024 * 1024
# Extra guides are often a whole country's guide (Sky NZ's is ~70 MB), and the
# preview only reads their channel list, so it allows more.
_PREVIEW_EXTRA_GUIDE_BYTES = 192 * 1024 * 1024


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({'User-Agent': 'Mozilla/5.0 (compatible; FastChannels/1.0)'})
    return s


def _playlist_source_or_404(source_id: int) -> Source:
    source = Source.query.get_or_404(source_id)
    if not is_playlist_source(source.name):
        # Built-in sources and Custom Channels are never managed (or deleted)
        # through this API.
        abort(404)
    return source


def _clean_groups(value) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(g) for g in value]


def _clean_group_lifecycle(value) -> dict:
    if not isinstance(value, dict):
        raise PlaylistError('Group settings must be an object')
    cleaned = {}
    for group, policy in value.items():
        if not isinstance(group, str) or not isinstance(policy, dict):
            raise PlaylistError('Invalid group setting')
        if len(group) > 256 or policy.get('type') not in ('event', 'linear'):
            raise PlaylistError('Group type must be Event or Linear')
        if policy['type'] == 'event':
            limit = policy.get('delete_after_misses')
            if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 30:
                raise PlaylistError('Event deletion limit must be 1 to 30 missed imports')
            cleaned[group] = {'type': 'event', 'delete_after_misses': limit}
        else:
            limit = policy.get('disable_after_misses')
            if isinstance(limit, bool) or not isinstance(limit, int) or not 0 <= limit <= 30:
                raise PlaylistError('Linear disable limit must be 0 to 30 missed imports')
            if limit:
                cleaned[group] = {'type': 'linear', 'disable_after_misses': limit}
    return cleaned


def _clean_extra_guides(value, primary: str | None) -> list[str]:
    """Validated, de-duplicated extra guide URLs (blank entries dropped)."""
    if value in (None, ''):
        return []
    if not isinstance(value, list):
        raise PlaylistError('Additional guides must be a list of URLs')
    if sum(1 for raw in value if raw) > MAX_EXTRA_GUIDES:
        raise PlaylistError(f'At most {MAX_EXTRA_GUIDES} additional guides')
    urls: list[str] = []
    for i, raw in enumerate(value, 1):
        raw = (raw or '').strip() if isinstance(raw, str) else raw
        if not raw:
            continue
        if not isinstance(raw, str):
            raise PlaylistError('Additional guides must be a list of URLs')
        url = validate_url(raw, f'Additional guide {i}')
        if url == primary:
            raise PlaylistError(f'Additional guide {i} is the same as the Guide URL')
        if url not in urls:
            urls.append(url)
    return urls


def _guide_channel_ids(session: requests.Session, epg_url: str, user_agent: str | None):
    """The channel ids (and their display names) a guide has at least one
    programme for, or None if it is too big to read from a request. A
    <channel> entry with no programmes doesn't count — it gives no guide."""
    fd, path = tempfile.mkstemp(prefix='fc-xmltv-preview-', suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as fp:
            try:
                _download(session, epg_url, 'Guide', _PREVIEW_GUIDE_BYTES, user_agent, dest=fp,
                          retry_rate_limit=False)
            except PlaylistError as exc:
                if 'larger than' in str(exc):
                    return None
                raise
        display_names: dict[str, list[str]] = {}
        ids = set()
        for tag, el in iter_xmltv(path):
            if tag == 'channel':
                display_names[(el.get('id') or '').casefold()] = [
                    dn.text.strip().casefold() for dn in el.findall('display-name') if dn.text
                ]
            else:
                ids.add((el.get('channel') or '').casefold())
        names = {name for cid in ids for name in display_names.get(cid, ())}
        return ids, names
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def _imported_guide_stats(source: Source) -> dict:
    """Guide coverage from what the last import stored, instead of
    downloading the guide again."""
    active = db.session.query(Channel.id).filter(
        Channel.source_id == source.id, Channel.is_active == True)
    with_programs = (db.session.query(db.func.count(db.distinct(Program.channel_id)))
                     .filter(Program.channel_id.in_(active.scalar_subquery()),
                             Program.end_time > datetime.now(timezone.utc)).scalar())
    return {'checked': True, 'matched': with_programs or 0, 'total': active.count(),
            'from_import': True, 'error': None, 'url_detected': ''}


def _preview_response(summary: dict, guide: dict, saved_groups, checked_at: str | None = None,
                      extras: list[dict] | None = None):
    return jsonify({
        **{k: v for k, v in summary.items() if k not in ('guide_url_detected', 'm3u_url', 'checked_at')},
        'saved_groups':   saved_groups,
        'guide':          guide,
        'extra_guides':   extras or [],
        'checked_at':     checked_at,
        'max_channels':   DEFAULT_MAX_CHANNELS,
        'enable_now_threshold': ENABLE_NOW_THRESHOLD,
    })


@playlists_bp.route('/playlists/preview', methods=['POST'])
def preview_playlist():
    """Drives the add/edit dialog: group checkboxes, counts, and the guide
    match rate. Saves nothing.

    stored=true (edit mode) answers from what the last scrape recorded and
    contacts nothing; 404 when there is no record yet. A live check of a saved
    playlist reuses the imported guide coverage unless the guide URL changed,
    so it costs one playlist download rather than two."""
    data = request.get_json() or {}
    m3u_url = (data.get('m3u_url') or '').strip()
    epg_url = (data.get('epg_url') or '').strip()
    extra_urls = data.get('extra_epg_urls')
    user_agent = None
    saved_groups = None
    source = None

    # Edit mode: fall back to what's saved, so the dialog never has to be sent
    # (or re-send) the stored URLs.
    if data.get('source_id'):
        source = _playlist_source_or_404(int(data['source_id']))
        cfg = source.config or {}
        m3u_url = m3u_url or cfg.get('m3u_url') or ''
        if 'epg_url' not in data:
            epg_url = cfg.get('epg_url') or ''
        if extra_urls is None:
            extra_urls = cfg.get('extra_epg_urls') or []
        user_agent = (cfg.get('user_agent') or '').strip() or None
        saved_groups = cfg.get('groups_include') or []
        if data.get('stored'):
            snapshot = load_source_cache_key(source.id, SNAPSHOT_CACHE_KEY)
            if not snapshot or snapshot.get('m3u_url') != cfg.get('m3u_url'):
                return jsonify({'error': 'No stored playlist data yet'}), 404
            guide = (_imported_guide_stats(source) if cfg.get('epg_url')
                     else {'checked': False, 'matched': None, 'error': None})
            guide['url_detected'] = snapshot.get('guide_url_detected') or ''
            # Each additional guide's channel count as the last import read it.
            from ..guide_match import extra_guides
            read = {g['url']: g['channels'] for g in extra_guides(source)}
            extras = [{'url': url, 'checked': read.get(url) is not None,
                       'channels': len(read[url]) if read.get(url) is not None else None,
                       'error': None, 'from_import': True}
                      for url in cfg.get('extra_epg_urls') or []]
            return _preview_response(snapshot, guide, saved_groups, snapshot.get('checked_at'), extras)

    session = _session()
    try:
        playlist = fetch_playlist(session, m3u_url, user_agent, retry_rate_limit=False)
        entries = playlist.entries
        summary = playlist_summary(playlist)

        guide_url = epg_url or playlist.guide_url or ''
        guide = {'url_detected': playlist.guide_url or '', 'checked': False, 'matched': None, 'error': None}
        if source is not None and guide_url and guide_url == (source.config or {}).get('epg_url'):
            guide = {**_imported_guide_stats(source), 'url_detected': playlist.guide_url or ''}
        elif guide_url:
            try:
                declared = _guide_channel_ids(session, validate_url(guide_url, 'Guide URL'), user_agent)
                if declared is not None:
                    ids, names = declared
                    guide['checked'] = True
                    guide['matched'] = sum(
                        1 for e in entries
                        if (e.attr('tvg-id').casefold() in ids if e.attr('tvg-id')
                            else e.name.casefold() in names)
                    )
            except PlaylistError as exc:
                guide['error'] = str(exc)
            except Exception as exc:
                guide['error'] = f'Guide could not be read: {type(exc).__name__}'
        try:
            extra_urls = _clean_extra_guides(extra_urls, guide_url or None)
        except PlaylistError as exc:
            return jsonify({'error': str(exc)}), 422
        extras = [_extra_guide_stats(session, url, user_agent) for url in extra_urls]
    except PlaylistError as exc:
        return jsonify({'error': str(exc)}), 422

    return _preview_response(summary, guide, saved_groups, extras=extras)


def _extra_guide_stats(session: requests.Session, url: str, user_agent: str | None) -> dict:
    """How many channels an extra guide lists. It isn't matched to the
    playlist (channels are pointed at it one by one), so only its <channel>
    entries are read, up to the first programme."""
    stats = {'url': url, 'checked': False, 'channels': None, 'error': None}
    fd, path = tempfile.mkstemp(prefix='fc-xmltv-preview-', suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as fp:
            try:
                _download(session, url, 'Guide', _PREVIEW_EXTRA_GUIDE_BYTES, user_agent, dest=fp,
                          retry_rate_limit=False)
            except PlaylistError as exc:
                if 'larger than' in str(exc):
                    return stats
                raise
        count = 0
        for tag, _el in iter_xmltv(path):
            if tag != 'channel':
                break
            count += 1
        stats['checked'] = True
        stats['channels'] = count
    except PlaylistError as exc:
        stats['error'] = str(exc)
    except Exception as exc:
        stats['error'] = f'Guide could not be read: {type(exc).__name__}'
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass
    return stats


def _unique_source_name(display_name: str) -> str:
    slug = slugify(display_name, MAX_SLUG_LEN).replace('.', '-') or 'playlist'
    # '.' separates source from channel in a tvg-id, so it can't be in the name.
    candidate = SOURCE_PREFIX + slug
    n = 2
    while Source.query.filter_by(name=candidate).first():
        candidate = f'{SOURCE_PREFIX}{slug}-{n}'
        n += 1
    return candidate


def _apply_dialog_fields(config: dict, data: dict) -> dict:
    """Validate and copy the fields the playlist dialog owns into `config`."""
    config = dict(config)
    if 'm3u_url' in data:
        config['m3u_url'] = validate_url(data.get('m3u_url'), 'Playlist URL')
    if 'epg_url' in data:
        epg_url = (data.get('epg_url') or '').strip()
        if epg_url:
            config['epg_url'] = validate_url(epg_url, 'Guide URL')
        else:
            config.pop('epg_url', None)
    if 'extra_epg_urls' in data:
        extras = _clean_extra_guides(data.get('extra_epg_urls'), config.get('epg_url'))
        if extras:
            config['extra_epg_urls'] = extras
        else:
            config.pop('extra_epg_urls', None)
    if 'fill_missing_epg' in data:
        if not isinstance(data['fill_missing_epg'], bool):
            raise PlaylistError('Fill missing guide data must be true or false')
        config['fill_missing_epg'] = data['fill_missing_epg']
    if 'groups_include' in data:
        groups = _clean_groups(data.get('groups_include'))
        if groups:
            config['groups_include'] = groups
        else:
            config.pop('groups_include', None)
    if 'group_lifecycle' in data:
        policies = _clean_group_lifecycle(data['group_lifecycle'])
        if policies:
            config['group_lifecycle'] = policies
        else:
            config.pop('group_lifecycle', None)
    if 'default_language' in data:
        lang = (data.get('default_language') or 'en').strip().lower()
        if not (2 <= len(lang) <= 3 and lang.isalpha()):
            raise PlaylistError('Language must be a 2- or 3-letter code, e.g. en')
        config['default_language'] = lang
    if 'default_country' in data:
        country = (data.get('default_country') or 'US').strip().upper()
        if not (len(country) == 2 and country.isalpha()):
            raise PlaylistError('Country must be a 2-letter code, e.g. US')
        config['default_country'] = country
    return config


def _clear_main_guide_overrides(source: Source, old_url: str, new_url: str) -> int:
    """Channels pointed at another channel of the main guide (guide 0) hold
    an id from that guide, so a changed or removed main guide URL clears them:
    the old id means nothing in the new guide. Their stored listings go too;
    the re-import fills them by their own tvg-id. Returns the number cleared."""
    if (old_url or '').strip() == (new_url or '').strip():
        return 0
    cleared = 0
    for ch in Channel.query.filter(Channel.source_id == source.id, Channel.guide_extra == 0).all():
        ch.guide_extra = ch.guide_extra_id = None
        Program.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
        cleared += 1
    if cleared:
        logger.info('[%s] playlist guide changed: %d channel(s) back on their own tvg-id',
                    source.name, cleared)
    return cleared


def _remap_guide_overrides(source: Source, old_extras: list[str], new_extras: list[str], data: dict) -> int:
    """Keep channels pointed at the right additional guide after the list is
    edited. Overrides record a guide by position, so a guide that moved is
    renumbered and one that was removed clears its channels (their stored
    listings go too; the re-import fills them from the main guide). Returns
    the number of channels cleared.

    The dialog sends extra_epg_origins: for each row, its position when the
    dialog opened (None for a new row), so a URL edited in place keeps its
    channels. Without it a guide is followed by its URL."""
    if old_extras == new_extras:
        return 0
    mapping: dict[int, int] = {}
    raw = data.get('extra_epg_urls')
    origins = data.get('extra_epg_origins')
    if isinstance(raw, list) and isinstance(origins, list) and len(origins) == len(raw):
        for url, origin in zip(raw, origins):
            url = url.strip() if isinstance(url, str) else ''
            if (url in new_extras and isinstance(origin, int) and not isinstance(origin, bool)
                    and 1 <= origin <= len(old_extras) and origin not in mapping):
                mapping[origin] = new_extras.index(url) + 1
    else:
        for i, url in enumerate(old_extras, 1):
            if url in new_extras:
                mapping[i] = new_extras.index(url) + 1
    cleared = 0
    # Guide 0 (the main guide under another id) isn't on this list.
    for ch in Channel.query.filter(Channel.source_id == source.id, Channel.guide_extra > 0).all():
        new = mapping.get(ch.guide_extra)
        if new is None:
            ch.guide_extra = ch.guide_extra_id = None
            Program.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
            cleared += 1
        elif new != ch.guide_extra:
            ch.guide_extra = new
    if cleared:
        logger.info('[%s] additional guide removed: %d channel(s) back on the main guide',
                    source.name, cleared)
    return cleared


def _stored_groups(source: Source) -> list[dict]:
    """Groups this playlist's stored channels belong to, with channel counts.

    The dialog lists groups from a live check of the playlist, so a group that
    has dropped out upstream would vanish from it while its channels are still
    here. These let the dialog keep showing it, so a rule can still be set."""
    counts: Counter = Counter()
    active: Counter = Counter()
    rows = (db.session.query(Channel.playlist_group, Channel.tags, Channel.is_active)
            .filter(Channel.source_id == source.id).all())
    for group, tags, is_active in rows:
        if group is None:
            group = (tags or '').split(',', 1)[0]
        counts[group] += 1
        if is_active:
            active[group] += 1
    return [{'name': name, 'count': n, 'active': active[name]} for name, n in sorted(counts.items())]


def _playlist_dict(source: Source, include_stored_groups: bool = False) -> dict:
    cfg = source.config or {}
    d = source.to_dict()
    d.update({
        'm3u_url':          cfg.get('m3u_url') or '',
        'epg_url':          cfg.get('epg_url') or '',
        'extra_epg_urls':   cfg.get('extra_epg_urls') or [],
        'fill_missing_epg': cfg.get('fill_missing_epg', True),
        'groups_include':   cfg.get('groups_include') or [],
        'group_lifecycle':  cfg.get('group_lifecycle') or {},
        'default_language': cfg.get('default_language') or 'en',
        'default_country':  cfg.get('default_country') or 'US',
    })
    if include_stored_groups:
        d['stored_groups'] = _stored_groups(source)
        used = _guide_usage(source)
        d['extra_guide_usage'] = [used.get(i, 0) for i in range(1, len(d['extra_epg_urls']) + 1)]
    return d


@playlists_bp.route('/playlists', methods=['POST'])
def create_playlist():
    data = request.get_json() or {}
    display_name = (data.get('name') or '').strip()
    if not display_name:
        return jsonify({'error': 'name is required'}), 400
    if len(display_name) > 100:
        return jsonify({'error': 'name is too long'}), 400
    try:
        config = _apply_dialog_fields({}, {
            'm3u_url':          data.get('m3u_url'),
            'epg_url':          data.get('epg_url'),
            'extra_epg_urls':   data.get('extra_epg_urls'),
            'fill_missing_epg': data.get('fill_missing_epg', True),
            'groups_include':   data.get('groups_include'),
            'group_lifecycle':  data.get('group_lifecycle', {}),
            'default_language': data.get('default_language'),
            'default_country':  data.get('default_country'),
        })
    except PlaylistError as exc:
        return jsonify({'error': str(exc)}), 422

    enable_now = bool(data.get('enable_now'))
    if enable_now:
        # One-shot: the worker clears this and flips the source to 'review'
        # once the first import has committed channels.
        config['first_import_pending'] = True

    source = Source(
        name=_unique_source_name(display_name),
        display_name=display_name,
        scrape_interval=PlaylistScraper.scrape_interval,
        config=config,
        epg_only=False,
        is_enabled=True,
        new_channel_policy='enabled' if enable_now else 'review',
    )
    db.session.add(source)
    try:
        db.session.commit()
    except Exception as exc:
        db.session.rollback()
        if 'database is locked' in str(exc).lower():
            return jsonify({'error': 'Database busy — a scrape job is running. Try again in a moment.'}), 503
        raise
    logger.info('[playlists] created %s (%s)', source.name, display_name)
    trigger_scrape(source.name, force_full=True)
    return jsonify(_playlist_dict(source)), 201


@playlists_bp.route('/playlists/<int:source_id>', methods=['GET'])
def get_playlist(source_id):
    return jsonify(_playlist_dict(_playlist_source_or_404(source_id), include_stored_groups=True))


def _remove_groups(source: Source, config: dict, groups: list[str]) -> int:
    """Forget groups the user removed in the dialog: drop their selection and
    rule from `config` (in place) and delete their stored channels. Returns the
    number of channels deleted. A group that later reappears upstream imports
    as new channels."""
    gone = {g.casefold() for g in groups}
    if not gone:
        return 0
    if config.get('groups_include'):
        kept = [g for g in config['groups_include'] if g.casefold() not in gone]
        if kept:
            config['groups_include'] = kept
        else:
            config.pop('groups_include', None)
    if config.get('group_lifecycle'):
        kept = {g: p for g, p in config['group_lifecycle'].items() if g.casefold() not in gone}
        if kept:
            config['group_lifecycle'] = kept
        else:
            config.pop('group_lifecycle', None)

    deleted_ids = set()
    for ch in Channel.query.filter_by(source_id=source.id).all():
        group = ch.playlist_group
        if group is None:
            group = (ch.tags or '').split(',', 1)[0]
        if group.casefold() in gone:
            deleted_ids.add(ch.id)
            delete_event(ch)
    if deleted_ids:
        # Feeds can hold channel ids directly; SQLite may reuse a deleted id.
        for feed in Feed.query.all():
            filters = dict(feed.filters or {})
            changed = False
            for key in ('channel_ids', 'excluded_channel_ids', 'pinned_channel_ids'):
                ids = filters.get(key)
                if isinstance(ids, list) and deleted_ids.intersection(ids):
                    filters[key] = [cid for cid in ids if cid not in deleted_ids]
                    changed = True
            if changed:
                feed.filters = filters
        logger.info('[%s] removed groups %s: deleted %d channels',
                    source.name, sorted(groups), len(deleted_ids))
    return len(deleted_ids)


@playlists_bp.route('/playlists/<int:source_id>', methods=['PUT'])
def update_playlist(source_id):
    source = _playlist_source_or_404(source_id)
    data = request.get_json() or {}
    old = dict(source.config or {})
    try:
        config = _apply_dialog_fields(old, data)
    except PlaylistError as exc:
        return jsonify({'error': str(exc)}), 422

    if 'name' in data:
        display_name = (data.get('name') or '').strip()
        if not display_name or len(display_name) > 100:
            return jsonify({'error': 'name must be 1-100 characters'}), 400
        # display_name only. Source.name is permanent — it is in every tvg-id
        # and play URL already handed to clients.
        source.display_name = display_name

    # A changed group rule starts its own miss count. Otherwise an already
    # missing channel could hit a new disable or deletion limit immediately.
    old_policies = old.get('group_lifecycle') or {}
    new_policies = config.get('group_lifecycle') or {}
    changed_groups = {
        group.casefold() for group, policy in new_policies.items()
        if policy != old_policies.get(group)
    }
    if changed_groups:
        for ch in Channel.query.filter_by(source_id=source.id).all():
            group = ch.playlist_group
            if group is None:
                group = (ch.tags or '').split(',', 1)[0]
            if group.casefold() in changed_groups:
                ch.missed_scrapes = 0

    remove_groups = _clean_groups(data.get('remove_groups'))
    if remove_groups and old.get('groups_include') and not (
            [g for g in (config.get('groups_include') or [])
             if g.casefold() not in {r.casefold() for r in remove_groups}]):
        # No groups_include means every group, so removing the last selected
        # ones would import the whole playlist.
        return jsonify({'error': 'Removing these groups would leave no groups selected, which imports '
                                 'the whole playlist. Select at least one group, or delete the playlist.'}), 422
    removed = _remove_groups(source, config, remove_groups)
    guide_cleared = _remap_guide_overrides(source, old.get('extra_epg_urls') or [],
                                           config.get('extra_epg_urls') or [], data)
    guide_cleared += _clear_main_guide_overrides(source, old.get('epg_url') or '', config.get('epg_url') or '')

    source.config = config
    try:
        db.session.commit()
    except Exception as exc:
        db.session.rollback()
        if 'database is locked' in str(exc).lower():
            return jsonify({'error': 'Database busy — a scrape job is running. Try again in a moment.'}), 503
        raise

    rescrape = source.is_enabled and any(
        old.get(key) != config.get(key)
        for key in ('m3u_url', 'epg_url', 'extra_epg_urls', 'groups_include', 'group_lifecycle', 'default_language', 'default_country')
    )
    if rescrape:
        trigger_scrape(source.name, force_full=True)
    elif old.get('fill_missing_epg', True) != config.get('fill_missing_epg', True):
        _invalidate_and_refresh_xml()
    if removed or guide_cleared:
        _invalidate_and_refresh_xml()
    d = _playlist_dict(source)
    d['scrape_queued'] = rescrape
    d['removed_channels'] = removed
    return jsonify(d)


@playlists_bp.route('/playlists/<int:source_id>', methods=['DELETE'])
def delete_playlist(source_id):
    source = _playlist_source_or_404(source_id)
    trigger_playlist_delete(source.id)
    return jsonify({'status': 'queued'}), 202


# ── Additional guides: choosing which guide channel a channel uses ─────────────

def _guide_usage(source: Source) -> Counter:
    """How many of the playlist's channels use each additional guide."""
    return Counter(g for (g,) in db.session.query(Channel.guide_extra)
                   .filter(Channel.source_id == source.id, Channel.guide_extra != None).all())


def _guides_summary(source: Source, guides: list[dict]) -> list[dict]:
    used = _guide_usage(source)
    return [{
        'index': g['index'],
        'label': g['label'],
        'main': bool(g.get('main')),
        'imported': g['channels'] is not None,
        'checked_at': g['checked_at'],
        'channel_count': len(g['channels'] or []),
        'used_by': used.get(g['index'], 0),
    } for g in guides]


def _current_guide(ch: Channel, guides: list[dict]) -> dict | None:
    from ..guide_match import find_channel, real_programmes
    if ch.guide_extra is None:
        return None
    guide = next((g for g in guides if g['index'] == ch.guide_extra), None)
    entry = find_channel(guides, ch.guide_extra, ch.guide_extra_id)
    return {
        'guide': ch.guide_extra,
        'main': ch.guide_extra == 0,
        'guide_label': guide['label'] if guide else ('playlist guide' if ch.guide_extra == 0
                                                       else f'guide {ch.guide_extra}'),
        'id': ch.guide_extra_id,
        'name': (entry or {}).get('name') or ch.guide_extra_id,
        # Not listed (or listed without programmes) at the last import: the
        # channel gets placeholder blocks until it's pointed elsewhere.
        'found': bool(entry and entry.get('programmes')) if guide and guide['channels'] is not None else None,
        'upcoming': real_programmes((entry or {}).get('upcoming')),
    }


_EVENT_NETWORK_RE = re.compile(r'^\s*\[([^\]]+)\]')


@playlists_bp.route('/channels/<int:channel_id>/guide-suggestions', methods=['GET'])
def channel_guide_suggestions(channel_id):
    """Guide channels from the playlist's guides (its main guide and its
    additional ones) that best match this channel, or a typed search (?q=);
    ?guide=<index> keeps to one guide, 0 being the main one. For the guide
    picker."""
    from ..guide_match import (airing_verdict, channel_schedules, guide_label, hint_words_for,
                               now_airing, playlist_guides, rank, schedule_check)
    ch = Channel.query.get_or_404(channel_id)
    source = ch.source
    if not is_playlist_source(source.name):
        return jsonify({'available': False})
    from ..channel_tags import is_event_channel
    is_event = is_event_channel(ch)
    guides = playlist_guides(source)
    query = (request.args.get('q') or '').strip()[:100]
    limit = min(max(request.args.get('limit', 6, type=int), 1), 25)
    current = _current_guide(ch, guides)
    only = request.args.get('guide', type=int)
    searched = [g for g in guides if g['index'] == only] if only is not None else guides
    # An event is named after its game; the channel it airs on is the bracketed
    # network in front ("[ESPN] W Michigan at Texas St"), so match on that.
    match_name, match_key = ch.name, ch.guide_key
    network = _EVENT_NETWORK_RE.match(ch.name or '') if is_event else None
    if network:
        match_name, match_key = network.group(1), None
    suggestions = rank(match_name, match_key, searched, query=query or None, limit=limit,
                       min_score=0.5 if query else 0.35)
    # The channel's own coming programmes per its main guide, to check each
    # candidate's schedule against. A channel already on an additional guide
    # has that guide's listings stored, which would only agree with itself.
    now = datetime.now(timezone.utc)
    mine = [] if ch.guide_extra is not None else channel_schedules([ch.id], now).get(ch.id, [])
    hints = hint_words_for(ch) if is_event else frozenset()
    own_id = (ch.guide_key or '').casefold()
    for s in suggestions:
        sid = (s['id'] or '').casefold()
        if current:
            s['current'] = s['guide'] == current['guide'] and sid == (current['id'] or '').casefold()
        else:
            # On no override, the main guide's channel under its own tvg-id is in use.
            s['current'] = bool(s['guide'] == 0 and own_id and sid == own_id)
        s['own'] = bool(s['guide'] == 0 and own_id and sid == own_id)
        s['now'] = now_airing(s['upcoming'], now)
        # The channel in use would only agree with itself.
        s['schedule'] = None if s['current'] else schedule_check(mine, s['upcoming'], now, hint_words=hints)
        s['airing'] = airing_verdict(s['schedule'])
    epg_url = (source.config or {}).get('epg_url')
    return jsonify({
        'available': True,
        'channel': {'id': ch.id, 'name': ch.name, 'guide_key': ch.guide_key,
                    'is_event': is_event, 'network': network.group(1) if network else None,
                    'source_id': source.id, 'source_label': source.display_name or source.name,
                    'gracenote_id': ch.gracenote_id or None, 'schedule': mine},
        'main_guide': guide_label(epg_url) if epg_url else None,
        'guides': _guides_summary(source, guides),
        'current': current,
        'query': query,
        'guide': only,
        'suggestions': suggestions,
    })


@playlists_bp.route('/playlists/<int:source_id>/guide-matches', methods=['GET'])
def playlist_guide_matches(source_id):
    """Each channel of the playlist with its best match in the additional
    guides, for pointing many channels at once. Channels already pointed at a
    guide are listed with it; channels with no plausible match are left out."""
    from ..channel_tags import is_event_channel
    from ..guide_match import (LIKELY, STRONG, airing_verdict, channel_schedules, extra_guides,
                               now_airing, playlist_guides, rank, schedule_check)
    source = _playlist_source_or_404(source_id)
    all_guides = playlist_guides(source)
    # Matching by name is for the additional guides: in the main guide a
    # channel's best name match is normally the channel it already uses.
    guides = [g for g in all_guides if not g['main']]
    only = request.args.get('guide', type=int)
    if only:
        guides = [g for g in guides if g['index'] == only]
    rows = []
    # Event channels come and go with their game; they keep the main guide.
    channels = [ch for ch in (Channel.query.filter(Channel.source_id == source.id, Channel.is_active == True)
                              .order_by(Channel.name).all())
                if not is_event_channel(ch)]
    now = datetime.now(timezone.utc)
    schedules = channel_schedules((ch.id for ch in channels if ch.guide_extra is None), now)
    for ch in channels:
        time.sleep(0)   # name matching is all CPU: let this worker's streams run
        current = _current_guide(ch, all_guides) if ch.guide_extra is not None else None
        best = rank(ch.name, ch.guide_key, guides, limit=1, min_score=0.72)
        if not best and not current:
            continue
        match = best[0] if best else None
        if match:
            match['now'] = now_airing(match['upcoming'], now)
            match['schedule'] = schedule_check(schedules.get(ch.id, []), match['upcoming'], now)
            match['airing'] = airing_verdict(match['schedule'])
        rows.append({
            'channel_id': ch.id,
            'name': ch.name,
            'enabled': bool(ch.is_enabled),
            'group': ch.playlist_group,
            'gracenote_id': ch.gracenote_id or None,
            'now': now_airing(schedules.get(ch.id, []), now),
            'current': current,
            'match': match,
            # Pre-ticked: a strong name match whose schedule doesn't argue
            # against it, on a channel with no Gracenote guide to fall back on.
            'suggested': bool(match and not current and match['confidence'] == STRONG
                              and (match['schedule'] or {}).get('verdict') in (None, 'same', 'similar')
                              and not ch.gracenote_id),
        })
    rows.sort(key=lambda r: (r['current'] is not None, not r['suggested'],
                             {STRONG: 0, LIKELY: 1}.get((r['match'] or {}).get('confidence'), 2),
                             r['name'].casefold()))
    return jsonify({
        'source_label': source.display_name or source.name,
        'guides': _guides_summary(source, extra_guides(source)),
        'rows': rows,
    })


@playlists_bp.route('/playlists/<int:source_id>/guide-overrides', methods=['POST'])
def set_playlist_guide_overrides(source_id):
    """Point several of the playlist's channels at additional guide channels
    at once: {"items": [{"channel_id": 1, "guide": 1, "id": "54"}, ...]}, a
    null guide sending a channel back to the main guide. One re-import."""
    from ..guide_match import set_override
    source = _playlist_source_or_404(source_id)
    items = (request.get_json() or {}).get('items')
    if not isinstance(items, list) or not items or len(items) > 2000:
        return jsonify({'error': 'items must be a non-empty list'}), 400
    extras = (source.config or {}).get('extra_epg_urls') or []
    by_id = {ch.id: ch for ch in Channel.query.filter(
        Channel.source_id == source.id,
        Channel.id.in_([i.get('channel_id') for i in items if isinstance(i, dict)])).all()}
    changed = 0
    for item in items:
        if not isinstance(item, dict) or item.get('channel_id') not in by_id:
            return jsonify({'error': 'Every item needs a channel_id from this playlist'}), 400
        guide, xmltv_id = item.get('guide'), item.get('id')
        if guide is not None:
            lowest = 0 if ((source.config or {}).get('epg_url') or '').strip() else 1
            if isinstance(guide, bool) or not isinstance(guide, int) or not lowest <= guide <= len(extras):
                return jsonify({'error': f'guide must be {lowest} to {len(extras)}'}), 400
            if not isinstance(xmltv_id, str) or not xmltv_id.strip() or len(xmltv_id.strip()) > 256:
                return jsonify({'error': "id must be the guide's channel id"}), 400
            xmltv_id = xmltv_id.strip()
        changed += set_override(by_id[item['channel_id']], guide, xmltv_id)
    if changed:
        try:
            db.session.commit()
        except Exception as exc:
            db.session.rollback()
            if 'database is locked' in str(exc).lower():
                return jsonify({'error': 'Database busy — a scrape job is running. Try again in a moment.'}), 503
            raise
        logger.info('[%s] guide picker: %d channel(s) changed guide', source.name, changed)
        if source.is_enabled:
            # Forced, so a pick made during an import gets one of its own after it.
            trigger_scrape(source.name, force_full=True)
        _invalidate_and_refresh_xml()
    return jsonify({'changed': changed, 'scrape_queued': bool(changed and source.is_enabled)})
