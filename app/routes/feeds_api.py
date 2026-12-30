"""
Feed management API endpoints.
Mounted at /api/feeds by app/__init__.py.
"""
import re
from flask import Blueprint, jsonify, request
from sqlalchemy.exc import OperationalError
from ..extensions import db
from ..generators.m3u import get_global_chnum_overlaps, _selected_channel_stubs, feed_to_query_filters
from ..models import AppSettings, Channel, Feed, Source
from ..folded_sources import output_source_display
from ..url import public_base_url
from ..xml_cache import delete_xml_artifact, invalidate_xml_cache
from .tasks import trigger_xml_refresh

feeds_api_bp = Blueprint('feeds_api', __name__)
SYSTEM_FEED_SLUGS = {'default'}


def _invalidate_and_refresh_xml() -> None:
    invalidate_xml_cache()
    trigger_xml_refresh()


def _safe_commit():
    """Commit session, returning a 503 response tuple if SQLite is locked."""
    try:
        db.session.commit()
        return None
    except OperationalError as exc:
        if 'database is locked' in str(exc).lower():
            db.session.rollback()
            return jsonify({'error': 'Server is busy (a scrape is in progress). Please try again in a moment.'}), 503
        raise


def _safe_flush():
    """Flush session, returning a 503 response tuple if SQLite is locked."""
    try:
        db.session.flush()
        return None
    except OperationalError as exc:
        if 'database is locked' in str(exc).lower():
            db.session.rollback()
            return jsonify({'error': 'Server is busy (a scrape is in progress). Please try again in a moment.'}), 503
        raise


GUIDE_MODES = ('split', 'mixed')
# Split mode is being retired (#122): feeds already on it keep it, but no feed
# can be put on it.
_SPLIT_RETIRED_ERROR = 'Separate Gracenote playlists are being retired; use guide_mode "mixed".'


def _slugify(text: str) -> str:
    s = text.lower().strip()
    s = re.sub(r'[^a-z0-9]+', '-', s)
    return s.strip('-')[:64]


@feeds_api_bp.route('/channel-membership', methods=['GET'])
def channel_membership():
    """Return {channel_id: [feed_name, ...]} for all non-default enabled feeds."""
    from ..generators.m3u import _build_channel_query, feed_to_query_filters

    exclude_id = request.args.get('exclude_id', type=int)
    feeds = Feed.query.filter_by(is_enabled=True).order_by(Feed.name).all()
    result: dict[int, list[str]] = {}

    for feed in feeds:
        if feed.slug == 'default':
            continue
        if exclude_id and feed.id == exclude_id:
            continue

        f_filters = feed.filters or {}
        pinned = set(int(i) for i in (f_filters.get('pinned_channel_ids') or []))
        q_filters = feed_to_query_filters(f_filters)
        matched_ids = set(
            r[0] for r in _build_channel_query(q_filters)
            .with_entities(Channel.id)
            .all()
        )

        for ch_id in pinned | matched_ids:
            result.setdefault(ch_id, []).append(feed.name)

    return jsonify(result)


@feeds_api_bp.route('/chnum-ranges', methods=['GET'])
def chnum_ranges():
    """Return the occupied channel number ranges for the master M3U and every enabled feed."""
    ranges = []
    exclude_id = request.args.get('exclude_id', type=int)

    # Per-feed ranges — gracenote and standard share the same pool, so the
    # reported range covers both (start to start + std_count + gn_count - 1).
    feeds = Feed.query.filter_by(is_enabled=True).order_by(Feed.name).all()
    for feed in feeds:
        if exclude_id and feed.id == exclude_id:
            continue
        filters = feed_to_query_filters(feed.filters or {})
        std_count = len(_selected_channel_stubs(filters, gracenote=False))
        gn_count  = len(_selected_channel_stubs(filters, gracenote=True))
        total_count = std_count + gn_count
        if total_count == 0:
            continue
        start = feed.chnum_start or 0
        ranges.append({
            'feed_id':   feed.id,
            'feed_name': feed.name,
            'start':     start,
            'end':       start + total_count - 1,
            'count':     std_count,
            'gn_count':  gn_count,
            'explicit':  bool(feed.chnum_start),
        })
    return jsonify(ranges)


def _feed_member_stubs(q_filters: dict):
    """
    Load a feed's member channels (both M3U partitions) as lightweight stubs,
    sorted by master number — the same combined ordering the auto-numbering
    worker uses.  Returns (stubs, gracenote_id_set).
    """
    from ..generators.m3u import _selected_channel_stubs
    std = _selected_channel_stubs(q_filters, gracenote=False)
    gn  = _selected_channel_stubs(q_filters, gracenote=True)
    gn_ids = {ch.id for ch in gn}
    stubs = sorted(
        std + gn,
        key=lambda ch: (ch.number is None, ch.number or 0, (ch.name or '').lower()),
    )
    return stubs, gn_ids


@feeds_api_bp.route('/preview-order', methods=['POST'])
def preview_order():
    """
    Anticipated channel list + tvg-chno for a feed definition, computed by the
    same code paths the generator uses (read-only despite POST — the filters
    payload is too large for a query string).

    Body: {filters, chnum_start, feed_id, order}
      - order (optional): explicit channel-id sequence to overlay, so the UI can
        preview an unsaved drag-drop ordering merged with current membership.
    """
    from ..chnum import MASTER_SCOPE, feed_scope, plan_numbers, scope_locks, scope_rows
    from ..generators.m3u import (
        build_manual_order_map, chnum_sort_key, shown_numbers,
    )
    data = request.get_json() or {}
    filters = _clean_filters(data.get('filters') or {})
    q_filters = feed_to_query_filters(filters)

    feed = Feed.query.get(data['feed_id']) if data.get('feed_id') else None

    explicit_start = _parse_chnum_start(data.get('chnum_start'))
    start = explicit_start
    if start is None and feed is not None:
        start = feed.chnum_start
    if start is None:
        start = 1000

    stubs, gn_ids = _feed_member_stubs(q_filters)
    # The feed's rows: a saved feed previews what it shows, and an edit to
    # its filters or start previews what the next settle would make of them.
    scope = feed_scope(feed) if feed is not None else None
    rows = scope_rows(scope) if feed is not None else {}
    held = {n for n, released_at in rows.values() if released_at is not None}
    # The feed's own locks (numbers typed in this editor); the Default feed
    # has none, its lock is the Channels-page one.
    locks = scope_locks(scope) if scope not in (None, MASTER_SCOPE) else {}
    # Channels-page locks apply to the main numbers (the Default feed) only.
    main = scope == MASTER_SCOPE

    order_ids = data.get('order') or []
    if order_ids:
        try:
            order_ids = [int(i) for i in order_ids]
        except (TypeError, ValueError):
            return jsonify({'error': 'order must contain integer channel ids'}), 400
        num_map = build_manual_order_map(stubs, order_ids, start, reserved=held, fixed=locks,
                                         main=main)
        # Members the overlaid order doesn't cover get appended after it.
        placed_ids = set(order_ids)
    else:
        source_order = (_clean_source_order(data['source_order']) if 'source_order' in data
                        else (feed.source_order if feed is not None else None))
        if feed is not None and source_order != (feed.source_order or None):
            # An edited source order previews the renumber that saving offers.
            rows = {}
        num_map = plan_numbers(stubs, start, rows, source_order=source_order, scope_locks=locks,
                               main=main)
        # With saved numbers, members that have none are slotted into whatever
        # numbers are free (gaps first, then the end). No rows means everything
        # is numbered fresh, so nothing is "new".
        placed_ids = {cid for cid, (_, released_at) in rows.items() if released_at is None} or None
    member_ids = {ch.id for ch in stubs}
    num_map = {cid: n for cid, n in num_map.items() if cid in member_ids}
    app_map = num_map
    num_map = shown_numbers(stubs, num_map, scope)
    # Rows whose number is fixed outside this feed's ordering (a provider number
    # like DirecTV "305.1", or a decimal lock) -- the dialog treats them as pinned.
    fixed_ids = {cid for cid, num in num_map.items() if app_map.get(cid) != num}

    feed_pinned_ids = set(filters.get('pinned_channel_ids') or [])

    def whole_lock(ch):
        return bool(main and getattr(ch, 'number_pinned', False) and ch.number is not None)

    rows = [{
        'id':          ch.id,
        'name':        ch.name,
        'source':      output_source_display(ch),
        'category':    getattr(ch, 'category', None) or '',
        'number':      num_map.get(ch.id),
        'pinned':      bool(ch.id in locks or whole_lock(ch) or ch.id in fixed_ids),
        'number_source': ('feed_lock' if ch.id in locks
                          else ('lock' if getattr(ch, 'pinned_chno', None) else 'provider')
                          if ch.id in fixed_ids else None),
        # Locked in this feed (a number typed here); the dialog can unlock it.
        'feed_locked': ch.id in locks,
        # A Channels-page lock that applies here (a whole number in the Default
        # feed, a decimal one anywhere) the dialog can unlock; a feed lock
        # outranks it.
        'locked':      bool(ch.id not in locks
                            and (whole_lock(ch) or getattr(ch, 'pinned_chno', None))),
        'feed_pinned': ch.id in feed_pinned_ids,
        'gracenote':   ch.id in gn_ids,
        # Newly matched since the order was saved -- sits outside the sorted
        # order until the user re-sorts. Fixed-number rows never move, so skip.
        'new':         bool(placed_ids is not None and ch.id not in placed_ids
                            and ch.id not in fixed_ids and ch.id not in locks
                            and not whole_lock(ch)),
    } for ch in stubs]
    # Feed locks of channels out of the feed (off, gone upstream, no longer
    # matched): their numbers stay taken until unlocked, so list them.
    absent = [cid for cid in locks if cid not in member_ids]
    if absent:
        for ch in Channel.query.filter(Channel.id.in_(absent)).all():
            rows.append({
                'id': ch.id, 'name': ch.name, 'source': output_source_display(ch),
                'category': ch.category or '', 'number': locks[ch.id], 'pinned': True,
                'number_source': 'feed_lock', 'feed_locked': True, 'locked': False,
                'feed_pinned': False, 'gracenote': False, 'new': False, 'absent': True,
            })
    rows.sort(key=lambda r: chnum_sort_key(r['number']) + (r['name'].lower(),))
    return jsonify({'start': start, 'channels': rows})


@feeds_api_bp.route('/<int:feed_id>/channel-order', methods=['PUT'])
def set_channel_order(feed_id):
    """
    Persist a manual drag-drop ordering as this feed's channel numbers by
    rewriting its rows (app.chnum) sequentially from chnum_start. The settle
    step keeps them; channels that newly match the filters get the lowest
    free numbers.
    """
    from ..chnum import clear_rows, replace_rows, scope_locks, scope_rows
    from ..generators.m3u import available_feed_start, build_manual_order_map
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be reordered.'}), 403

    data = request.get_json() or {}
    order_ids = data.get('order')
    if not isinstance(order_ids, list) or not order_ids:
        return jsonify({'error': 'order (list of channel ids) is required'}), 400
    try:
        order_ids = [int(i) for i in order_ids]
    except (TypeError, ValueError):
        return jsonify({'error': 'order must contain integer channel ids'}), 400

    baseline_warnings = set(get_global_chnum_overlaps())

    if 'chnum_start' in data:
        explicit = _parse_chnum_start(data['chnum_start'])
        if explicit is not None:
            feed.chnum_start = explicit
    if feed.chnum_start is None:
        feed.chnum_start = available_feed_start(feed)

    q_filters = feed_to_query_filters(feed.filters or {})
    stubs, _ = _feed_member_stubs(q_filters)
    # Rows of channels out of the feed: held ones keep their numbers (the
    # order skips them); the rest go, as the next settle would drop them.
    member_ids = {ch.id for ch in stubs}
    rows = scope_rows(feed.id)
    clear_rows(feed.id, [cid for cid, (_, released_at) in rows.items()
                         if cid not in member_ids and released_at is None], keep_locked=True)
    held = {n for cid, (n, released_at) in rows.items()
            if cid not in member_ids and released_at is not None}
    # Feed locks keep their rows; the order numbers everyone else around them.
    locks = scope_locks(feed.id)
    num_map = build_manual_order_map(stubs, order_ids, feed.chnum_start, reserved=held, fixed=locks)
    replace_rows(feed.id, {cid: n for cid, n in num_map.items() if cid not in locks})

    err = _safe_flush()
    if err:
        return err
    new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
    if new_warnings:
        db.session.rollback()
        return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify(feed.to_dict(public_base_url()))


def _displayed_feed_chnum_map(feed: Feed) -> dict[int, int]:
    """Return the app numbers currently shown in a feed's playlists."""
    if feed.slug == 'default':
        from .admin import _default_feed_chnum_map_full
        return _default_feed_chnum_map_full()
    from ..chnum import feed_scope, read_scope
    return read_scope(feed_scope(feed))


@feeds_api_bp.route('', methods=['GET'])
def list_feeds():
    base_url = public_base_url()
    feeds = Feed.query.order_by(Feed.name).all()
    return jsonify([f.to_dict(base_url) for f in feeds])


@feeds_api_bp.route('', methods=['POST'])
def create_feed():
    data = request.get_json() or {}
    name = (data.get('name') or '').strip()
    if not name:
        return jsonify({'error': 'name is required'}), 400

    slug = data.get('slug') or _slugify(name)
    if Feed.query.filter_by(slug=slug).first():
        return jsonify({'error': f'slug "{slug}" already exists'}), 409
    guide_mode = data.get('guide_mode') or 'mixed'
    if guide_mode not in GUIDE_MODES:
        return jsonify({'error': 'guide_mode must be "split" or "mixed"'}), 400
    if guide_mode == 'split':
        return jsonify({'error': _SPLIT_RETIRED_ERROR}), 400

    # Capture baseline overlaps among existing feeds BEFORE adding the new feed,
    # so we can block only on overlaps that the new feed itself introduces.
    baseline_warnings = set(get_global_chnum_overlaps())

    feed = Feed(
        slug        = slug,
        name        = name,
        description = data.get('description', ''),
        filters     = _clean_filters(data.get('filters', {})),
        chnum_start = _parse_chnum_start(data.get('chnum_start')),
        guide_mode  = guide_mode,
        is_enabled  = data.get('is_enabled', True),
        source_order = _clean_source_order(data.get('source_order')),
    )
    db.session.add(feed)
    err = _safe_flush()  # make new feed visible to overlap check
    if err:
        return err
    if feed.chnum_start is None:
        # Save the first available block so later feeds cannot shift this one.
        # Both guide partitions draw from the same sticky number pool.
        from ..generators.m3u import available_feed_start
        feed.chnum_start = available_feed_start(feed)
    # Number the new feed before the overlap check / XML refresh: playlists
    # only read numbers, they never assign them.
    if feed.chnum_start is not None:
        from ..worker import _refresh_auto_channel_numbers
        _refresh_auto_channel_numbers()
        err = _safe_flush()
        if err:
            return err
    new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
    if new_warnings:
        db.session.rollback()
        return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    err = _safe_commit()
    if err:
        return err
    invalidate_xml_cache()
    trigger_xml_refresh()   # queues a catch-up itself if a refresh is in flight
    return jsonify(feed.to_dict(public_base_url())), 201


@feeds_api_bp.route('/<int:feed_id>', methods=['GET'])
def get_feed(feed_id):
    feed = Feed.query.get_or_404(feed_id)
    return jsonify(feed.to_dict(public_base_url()))


@feeds_api_bp.route('/<int:feed_id>', methods=['PATCH'])
def update_feed(feed_id):
    feed = Feed.query.get_or_404(feed_id)
    data = request.get_json() or {}

    # Snapshot baseline overlaps before applying changes so we only block on
    # overlaps that this edit introduces, not pre-existing ones.
    baseline_warnings = set(get_global_chnum_overlaps())

    if 'guide_mode' in data and data['guide_mode'] not in GUIDE_MODES:
        return jsonify({'error': 'guide_mode must be "split" or "mixed"'}), 400
    if data.get('guide_mode') == 'split' and (feed.guide_mode or 'split') != 'split':
        return jsonify({'error': _SPLIT_RETIRED_ERROR}), 400

    if feed.slug in SYSTEM_FEED_SLUGS:
        # System feeds only allow the numbering and guide mode to be changed.
        disallowed = set(data.keys()) - {'chnum_start', 'guide_mode', 'source_order'}
        if disallowed:
            return jsonify({'error': 'Built-in feeds cannot be edited.'}), 403
    else:
        if 'name' in data:
            feed.name = data['name'].strip()
        if 'description' in data:
            feed.description = data['description']
        if 'filters' in data:
            feed.filters = _clean_filters(data['filters'])
        if 'is_enabled' in data:
            feed.is_enabled = bool(data['is_enabled'])

    # Every feed numbers from a start (app.chnum); a blank one keeps the
    # current start. Numbers below a new start move up at the settle below.
    new_start = _parse_chnum_start(data['chnum_start']) if 'chnum_start' in data else None
    if new_start is not None:
        feed.chnum_start = new_start
        if feed.slug == 'default':
            # The master playlists start where the Default feed does.
            AppSettings.get().master_chnum_start = new_start
    if feed.chnum_start is None:
        from ..generators.m3u import available_feed_start
        feed.chnum_start = available_feed_start(feed)
    if 'guide_mode' in data:
        feed.guide_mode = data['guide_mode']
    # Numbers are sticky: a new source order numbers new channels by it, and
    # every channel once the feed is renumbered.
    if 'source_order' in data:
        feed.source_order = _clean_source_order(data['source_order'])

    err = _safe_flush()  # make changes visible to overlap check
    if err:
        return err
    # Changing chnum_start or filters alters which channels this feed numbers
    # and from where. Playlists only read numbers, so settle them BEFORE we
    # regenerate XML or check for overlaps.
    if any(k in data for k in ('chnum_start', 'filters', 'is_enabled', 'guide_mode')):
        from ..worker import _refresh_auto_channel_numbers
        _refresh_auto_channel_numbers()
        err = _safe_flush()
        if err:
            return err
    new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
    # Switching guide mode alone moves no numbers; it only widens what the
    # mixed playlist is compared against. Report that on the Feeds page rather
    # than refusing the switch.
    if new_warnings and set(data) != {'guide_mode'}:
        db.session.rollback()
        return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify(feed.to_dict(public_base_url()))


def _reset_default_channel_numbers() -> None:
    """Renumber the main numbers (the Default feed and the master playlists)
    afresh for unlocked channels in output; the next settle numbers them
    again from the Default feed's start. Held numbers stay held."""
    from ..chnum import MASTER_SCOPE, clear_rows
    channels = (
        db.session.query(Channel.id)
        .join(Source)
        .filter(
            Channel.is_active == True,
            Channel.is_enabled == True,
            Channel.number_pinned == False,
            Source.is_enabled == True,
            Source.epg_only == False,
            Channel.stream_url != None,
        )
        .all()
    )
    clear_rows(MASTER_SCOPE, [cid for (cid,) in channels])


@feeds_api_bp.route('/<int:feed_id>/reset-channel-numbers', methods=['POST'])
def reset_feed_channel_numbers(feed_id):
    from ..chnum import clear_rows
    feed = Feed.query.get_or_404(feed_id)

    if feed.slug == 'default':
        _reset_default_channel_numbers()
    else:
        # Numbers locked in this feed stay.
        clear_rows(feed.id, keep_locked=True)

    err = _safe_flush()
    if err:
        return err

    from ..worker import _refresh_auto_channel_numbers
    _refresh_auto_channel_numbers()

    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({
        'status': 'reset',
        'message': 'Channel numbers regenerated from the current start value.',
        'feed': feed.to_dict(public_base_url()),
    })


@feeds_api_bp.route('/<int:feed_id>/channel-number/<int:channel_id>', methods=['PUT'])
def lock_feed_channel_number(feed_id, channel_id):
    """Lock a channel to a number in this feed only. Body: {number}.

    The number is the channel's in this feed until unlocked: renumbering,
    reordering, a new start, a Channels-page lock or a provider number don't
    move it, and it is kept while the channel is out of the feed. An unlocked
    channel on that number in this feed moves to a free one; a number another
    channel has locked (here or on the Channels page), a provider's number, or
    one that would repeat another feed's number is refused."""
    from ..chnum import lock_row, scope_locks
    from ..generators.m3u import _reserved_provider_numbers
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'The Default feed uses the main numbers: lock them on the Channels page.'}), 403
    ch = Channel.query.get_or_404(channel_id)
    data = request.get_json() or {}
    raw = data.get('number')
    try:
        number = int(str(raw).strip())
    except (TypeError, ValueError):
        number = None
    if number is None or number < 1 or str(raw).strip() != str(number):
        return jsonify({'error': 'Enter a whole channel number (1 or more).'}), 400
    if feed.chnum_start is None:
        return jsonify({'error': 'Save the feed first.'}), 409

    stubs, _ = _feed_member_stubs(feed_to_query_filters(feed.filters or {}))
    by_id = {s.id: s for s in stubs}
    if ch.id not in by_id:
        return jsonify({'error': f'"{ch.name}" is not in this feed.'}), 409
    locks = scope_locks(feed.id)
    holder = next((cid for cid, n in locks.items() if n == number and cid != ch.id), None)
    if holder is not None:
        other = Channel.query.get(holder)
        return jsonify({'error': f'{number} is already locked to "{other.name if other else holder}" '
                                 'in this feed. Unlock it first or choose a different number.'}), 409
    if (str(number) != (ch.provider_number or '').strip()
            and number in _reserved_provider_numbers(main=False)):
        return jsonify({'error': f'{number} is used by a channel numbered by its provider '
                                 '(e.g. DirecTV channel numbers). Choose a different number.'}), 409

    baseline_warnings = set(get_global_chnum_overlaps())
    lock_row(feed.id, ch.id, number)
    err = _safe_flush()
    if err:
        return err
    from ..worker import _refresh_auto_channel_numbers
    _refresh_auto_channel_numbers()
    err = _safe_flush()
    if err:
        return err
    new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
    if new_warnings:
        db.session.rollback()
        return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'locked', 'feed_id': feed.id, 'channel_id': ch.id, 'number': number})


@feeds_api_bp.route('/<int:feed_id>/channel-number/<int:channel_id>', methods=['DELETE'])
def unlock_feed_channel_number(feed_id, channel_id):
    """Unlock a channel's number in this feed. It is numbered like any other
    channel again: a member keeps the number unless it is below the start."""
    from ..chnum import unlock_row
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'The Default feed has no feed locks.'}), 403
    unlock_row(feed.id, channel_id)
    err = _safe_flush()
    if err:
        return err
    from ..worker import _refresh_auto_channel_numbers
    _refresh_auto_channel_numbers()
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'unlocked', 'feed_id': feed.id, 'channel_id': channel_id})


@feeds_api_bp.route('/<int:feed_id>/use-main-numbers', methods=['POST'])
def use_main_numbers(feed_id):
    """Feed-lock every channel in this feed at its main number (what the
    Default feed and /m3u show), in one go: the bulk form of typing each
    number in. Existing feed locks stay as they are. A channel is skipped when
    its main number isn't a whole number (a decimal lock or a provider's
    "305.1", which feeds show anyway), when another channel holds that number
    as a feed lock here or shows it in another enabled feed, or when a
    provider's channel takes it in feeds. Unlocked channels on a number taken
    this way move to a free one at the settle."""
    from ..chnum import MASTER_SCOPE, feed_scope, lock_row, scope_locks, scope_rows
    from ..generators.m3u import _reserved_provider_numbers, shown_numbers
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'The Default feed already uses the main numbers.'}), 403
    if feed.chnum_start is None:
        return jsonify({'error': 'Save the feed first.'}), 409

    stubs, _ = _feed_member_stubs(feed_to_query_filters(feed.filters or {}))
    master = {cid: n for cid, (n, rel) in scope_rows(MASTER_SCOPE).items() if rel is None}
    main_shown = shown_numbers(stubs, master, MASTER_SCOPE)

    locks = scope_locks(feed.id)
    locked_numbers = {n: cid for cid, n in locks.items()}
    provider_taken = _reserved_provider_numbers(main=False)

    # Numbers other enabled feeds show, so a lock here can't repeat one on a
    # different channel (the overlap check would refuse the whole batch).
    elsewhere: dict[str, tuple[str, int]] = {}
    for other in Feed.query.filter(Feed.is_enabled == True, Feed.id != feed.id,
                                   Feed.slug != 'default').all():
        scope = feed_scope(other)
        o_stubs, _ = _feed_member_stubs(feed_to_query_filters(other.filters or {}))
        o_rows = {cid: n for cid, (n, rel) in scope_rows(scope).items() if rel is None}
        for cid, num in shown_numbers(o_stubs, o_rows, scope).items():
            if num is not None:
                elsewhere.setdefault(str(num), (other.name, cid))

    baseline_warnings = set(get_global_chnum_overlaps())
    locked, kept, skipped = 0, 0, []
    for ch in sorted(stubs, key=lambda s: s.id):
        num = main_shown.get(ch.id)
        if ch.id in locks:
            kept += 1
            continue
        if num is None:
            continue
        if not isinstance(num, int):
            if not str(num).strip().isdigit():
                continue    # decimal: feeds show the same overlay already
            num = int(str(num).strip())
        reason = None
        holder = locked_numbers.get(num)
        if holder is not None and holder != ch.id:
            reason = 'locked to another channel in this feed'
        elif (num in provider_taken
              and str(num) != (getattr(ch, 'provider_number', None) or '').strip()):
            reason = "a provider's channel number"
        else:
            other = elsewhere.get(str(num))
            if other is not None and other[1] != ch.id:
                reason = f'used in feed "{other[0]}"'
        if reason:
            skipped.append({'channel_id': ch.id, 'name': ch.name, 'number': num,
                            'reason': reason})
            continue
        lock_row(feed.id, ch.id, num)
        locked_numbers[num] = ch.id
        locked += 1

    if not locked:
        db.session.rollback()
        return jsonify({'status': 'unchanged', 'locked': 0, 'kept': kept,
                        'skipped': skipped})

    err = _safe_flush()
    if err:
        return err
    from ..worker import _refresh_auto_channel_numbers
    _refresh_auto_channel_numbers()
    err = _safe_flush()
    if err:
        return err
    new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
    if new_warnings:
        db.session.rollback()
        return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'locked', 'locked': locked, 'kept': kept, 'skipped': skipped})


@feeds_api_bp.route('/<int:feed_id>/feed-locks', methods=['DELETE'])
def unlock_all_feed_numbers(feed_id):
    """Unlock every feed lock in this feed. Each channel keeps its number
    (numbers are sticky) unless it is below the start; a channel out of the
    feed keeps it only while the usual hold would."""
    from ..chnum import scope_locks, unlock_row
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'The Default feed has no feed locks.'}), 403
    locks = scope_locks(feed.id)
    for cid in locks:
        unlock_row(feed.id, cid)
    err = _safe_flush()
    if err:
        return err
    from ..worker import _refresh_auto_channel_numbers
    _refresh_auto_channel_numbers()
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'unlocked', 'unlocked': len(locks)})


@feeds_api_bp.route('/<int:feed_id>', methods=['DELETE'])
def delete_feed(feed_id):
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be deleted.'}), 403
    if AppSettings.get().external_player_feed_slug == feed.slug:
        return jsonify({'error': 'Change the feed under Bridge > External tuners before deleting it.'}), 409
    slug = feed.slug
    from ..chnum import clear_rows
    clear_rows(feed.id)
    db.session.delete(feed)
    err = _safe_commit()
    if err:
        return err
    delete_xml_artifact(f'feed-{slug}')
    delete_xml_artifact(f'feed-{slug}-native')
    delete_xml_artifact(f'feed-{slug}-native-m3u')
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'deleted', 'slug': slug})


@feeds_api_bp.route('/<int:feed_id>/pin', methods=['POST'])
def pin_channel(feed_id):
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be modified.'}), 403
    data = request.get_json() or {}
    try:
        channel_id = int(data.get('channel_id', 0))
    except (TypeError, ValueError):
        channel_id = 0
    if not channel_id:
        return jsonify({'error': 'channel_id is required'}), 400
    filters = dict(feed.filters or {})
    pinned = list(filters.get('pinned_channel_ids', []))
    if channel_id not in pinned:
        pinned.append(channel_id)
        filters['pinned_channel_ids'] = pinned
        feed.filters = filters
        err = _safe_commit()
        if err:
            return err
        _invalidate_and_refresh_xml()
    return jsonify({'status': 'pinned', 'feed_id': feed_id, 'channel_id': channel_id})


@feeds_api_bp.route('/<int:feed_id>/pin/<int:channel_id>', methods=['DELETE'])
def unpin_channel(feed_id, channel_id):
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be modified.'}), 403
    filters = dict(feed.filters or {})
    pinned = [i for i in filters.get('pinned_channel_ids', []) if i != channel_id]
    if pinned:
        filters['pinned_channel_ids'] = pinned
    else:
        filters.pop('pinned_channel_ids', None)
    feed.filters = filters
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'unpinned', 'feed_id': feed_id, 'channel_id': channel_id})


@feeds_api_bp.route('/<int:feed_id>/exclude', methods=['POST'])
def exclude_channel(feed_id):
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be modified.'}), 403
    data = request.get_json() or {}
    try:
        channel_id = int(data.get('channel_id', 0))
    except (TypeError, ValueError):
        channel_id = 0
    if not channel_id:
        return jsonify({'error': 'channel_id is required'}), 400
    filters = dict(feed.filters or {})
    excluded = list(filters.get('excluded_channel_ids', []))
    if channel_id not in excluded:
        excluded.append(channel_id)
        filters['excluded_channel_ids'] = excluded
        feed.filters = filters
        err = _safe_commit()
        if err:
            return err
        _invalidate_and_refresh_xml()
    return jsonify({'status': 'excluded', 'feed_id': feed_id, 'channel_id': channel_id})


@feeds_api_bp.route('/<int:feed_id>/exclude/<int:channel_id>', methods=['DELETE'])
def unexclude_channel(feed_id, channel_id):
    feed = Feed.query.get_or_404(feed_id)
    if feed.slug in SYSTEM_FEED_SLUGS:
        return jsonify({'error': 'Built-in feeds cannot be modified.'}), 403
    filters = dict(feed.filters or {})
    excluded = [i for i in filters.get('excluded_channel_ids', []) if i != channel_id]
    if excluded:
        filters['excluded_channel_ids'] = excluded
    else:
        filters.pop('excluded_channel_ids', None)
    feed.filters = filters
    err = _safe_commit()
    if err:
        return err
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'unexcluded', 'feed_id': feed_id, 'channel_id': channel_id})


def _parse_chnum_start(val) -> int | None:
    """Coerce chnum_start to a positive int, or None to clear it."""
    if val is None or val == '':
        return None
    try:
        n = int(val)
        return n if n > 0 else None
    except (ValueError, TypeError):
        return None


def _clean_source_order(raw) -> list[str] | None:
    """A feed's source order: source names, no repeats; None when empty."""
    if not isinstance(raw, list):
        return None
    order = list(dict.fromkeys(str(s).strip() for s in raw if s and str(s).strip()))
    return order or None


def _clean_filters(raw: dict) -> dict:
    """
    Normalise and validate the filters dict.
    Only store keys that have actual values — omit nulls so the query
    builder treats them as 'no filter on this dimension'.
    """
    out = {}
    if raw.get('event') in ('0', '1'):
        out['event'] = raw['event']
    if raw.get('channel_type') in ('bridge', 'standard'):
        out['channel_type'] = raw['channel_type']
    if channel_ids := raw.get('channel_ids'):
        out['channel_ids'] = [int(i) for i in channel_ids if str(i).isdigit() or isinstance(i, int)]
        if max_ch := raw.get('max_channels'):
            try:
                out['max_channels'] = max(1, int(max_ch))
            except (ValueError, TypeError):
                pass
        return out  # channel_ids overrides other filters; event remains a hard limit
    if sources := raw.get('sources'):
        out['sources'] = [str(s) for s in sources if s]
    # Leave-out lists: a value also included is an include (the editor never
    # sends both); an emptied list is dropped like any other.
    if excluded := list(dict.fromkeys(str(s) for s in raw.get('exclude_sources') or [] if s)):
        excluded = [s for s in excluded if s not in out.get('sources', [])]
        if excluded:
            out['exclude_sources'] = excluded
    if categories := raw.get('categories'):
        out['categories'] = [str(c) for c in categories if c]
    if excluded := list(dict.fromkeys(str(c) for c in raw.get('exclude_categories') or [] if c)):
        excluded = [c for c in excluded if c not in out.get('categories', [])]
        if excluded:
            out['exclude_categories'] = excluded
    if languages := raw.get('languages'):
        out['languages'] = [str(l) for l in languages if l]
    elif language := raw.get('language'):
        # backward compat with old single-language saves
        out['languages'] = [str(language)]
    if countries := raw.get('countries'):
        out['countries'] = [str(c) for c in countries if c]
    if sports := raw.get('sports'):
        out['sports'] = [str(s) for s in sports if s]
    if gracenote := raw.get('gracenote'):
        if gracenote in ('has', 'missing'):
            out['gracenote'] = gracenote
    if excluded_ids := raw.get('excluded_channel_ids'):
        out['excluded_channel_ids'] = [int(i) for i in excluded_ids if str(i).isdigit() or isinstance(i, int)]
    if pinned_ids := raw.get('pinned_channel_ids'):
        out['pinned_channel_ids'] = [int(i) for i in pinned_ids if str(i).isdigit() or isinstance(i, int)]
    if max_ch := raw.get('max_channels'):
        try:
            out['max_channels'] = max(1, int(max_ch))
        except (ValueError, TypeError):
            pass
    return out
