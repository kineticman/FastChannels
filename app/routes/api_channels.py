import logging
import re
import time as _time

logger = logging.getLogger(__name__)
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request
from sqlalchemy.exc import OperationalError
from ..extensions import db
from ..models import Source, Channel, Feed
from ..channel_tags import AUTO_EVENT_REASONS, is_event_channel
from ..drm_bridge import drm_bridge_mode_for
from .tasks import (
    trigger_bulk_channel_update,
    trigger_bulk_channel_review,
)
from .admin import _default_feed_chnum_map_full
from .api_shared import _apply_channel_filters, _apply_gracenote_update, _invalidate_and_refresh_xml

channels_bp = Blueprint('api_channels', __name__)

# A decimal channel lock: "700.1". The minor part can't be all zeros ("305.0"
# reads as 305 to a player).
_DECIMAL_CHNO_RE = re.compile(r'\d{1,5}\.(?!0+$)\d{1,3}')


@channels_bp.route('/channels')
def list_channels():
    page     = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 50, type=int)
    q        = Channel.query.join(Source)
    # Explicit opt-in keeps external listing clients independent of UI mode.
    if request.args.get('ui') == '1':
        from ..lite import channels_for_ui
        q = channels_for_ui(q)
    if request.args.get('feed_eligible') in ('1', 'true', 'yes'):
        q = q.filter(
            Channel.is_active == True,
            Channel.is_enabled == True,
            Source.is_enabled == True,
            Source.epg_only == False,
            Channel.stream_url != None,
        )
    if s := request.args.get('source'):
        q = q.filter(Source.name == s)
    if c := request.args.get('category'):
        q = q.filter(Channel.category.ilike(f'%{c}%'))
    if search := request.args.get('search'):
        q = q.filter(Channel.name.ilike(f'%{search}%'))
    pag = q.order_by(Channel.name).paginate(page=page, per_page=per_page, error_out=False)
    if request.args.get('slim') in ('1', 'true'):
        # bridge_only: the channel goes to a feed's bridge playlists, not its
        # regular M3U. Taken from the playlists' own query so the feed editor
        # splits channels exactly the way the output does.
        from ..generators.m3u import _build_channel_query
        page_ids = [ch.id for ch in pag.items]
        bridge_ids = {cid for (cid,) in _build_channel_query(
            {'channel_ids': page_ids}, activity='drm_bridge',
        ).with_entities(Channel.id).all()} if page_ids else set()
        from ..folded_sources import network_of
        # network: the Free Networks network a channel is from, which the feed
        # editor matches network picks against (app/folded_sources.py).
        items = [{'id': ch.id, 'name': ch.name, 'source_name': ch.source.name,
                  'network': network_of(ch.source.name, ch.source_channel_id),
                  'category': ch.category, 'language': ch.language,
                  'country': ch.country, 'gracenote_id': ch.gracenote_id,
                  'sport': ch.sport, 'is_event': is_event_channel(ch),
                  'bridge_only': ch.id in bridge_ids}
                 for ch in pag.items]
    else:
        items = [ch.to_dict() for ch in pag.items]
    return jsonify({
        'channels': items,
        'total': pag.total, 'page': page, 'pages': pag.pages,
    })


@channels_bp.route('/channels/bulk', methods=['POST'])
def bulk_update_channels():
    data    = request.get_json() or {}
    action  = data.get('action')
    filters = data.get('filters') or {}

    if action not in ('enable', 'disable', 'mark_reviewed'):
        return jsonify({'error': 'action must be enable, disable, or mark_reviewed'}), 400

    q = _apply_channel_filters(Channel.query.join(Source), filters)
    matched = q.count()
    if matched:
        if action == 'mark_reviewed':
            trigger_bulk_channel_review(filters)
        else:
            trigger_bulk_channel_update(filters, action == 'enable')
    return jsonify({'status': 'queued' if matched else 'idle', 'updated': matched})


@channels_bp.route('/channels/unlock-numbers', methods=['POST'])
def bulk_unlock_channel_numbers():
    """Remove the number lock (whole or decimal) from the selected channels,
    by ids or by the Channels page filters. Each keeps the number it shows
    now; from here on every feed numbers it on its own again."""
    data = request.get_json(force=True) or {}
    ids = [int(v) for v in (data.get('ids') or []) if str(v).isdigit()]
    filters = data.get('filters') or {}
    q = Channel.query.join(Source) if not ids else Channel.query.filter(Channel.id.in_(ids))
    if not ids:
        q = _apply_channel_filters(q, filters)
    channels = q.filter(db.or_(Channel.number_pinned == True,
                               Channel.pinned_chno.isnot(None))).all()
    if not channels:
        return jsonify({'unlocked': 0})
    for ch in channels:
        ch.number_pinned = False
        ch.pinned_chno = None
    from ..worker import _refresh_auto_channel_numbers
    db.session.flush()
    _refresh_auto_channel_numbers()
    db.session.commit()
    _invalidate_and_refresh_xml()
    return jsonify({'unlocked': len(channels)})


@channels_bp.route('/channels/gracenote-bulk', methods=['POST'])
def bulk_update_channel_gracenote():
    data = request.get_json(force=True) or {}
    action = (data.get('action') or '').strip()
    ids = [int(v) for v in (data.get('ids') or []) if str(v).isdigit()]
    filters = data.get('filters') or {}

    if action not in ('set_auto', 'set_manual', 'set_off', 'clear_ids'):
        return jsonify({'error': 'Invalid action.'}), 400

    if ids:
        channels = Channel.query.filter(Channel.id.in_(ids)).all()
    else:
        channels = _apply_channel_filters(Channel.query.join(Source), filters).all()
    if not channels:
        return jsonify({'updated': 0})

    for ch in channels:
        current_id = (ch.gracenote_id or '').strip() or None
        current_mode = getattr(ch, 'gracenote_mode', None) or ('manual' if getattr(ch, 'gracenote_locked', False) and current_id else 'auto')
        if action == 'set_auto':
            _apply_gracenote_update(ch, current_id, 'auto')
        elif action == 'set_manual':
            # Lock whatever ID the channel already has; channels with no ID stay as-is (auto)
            if current_id:
                _apply_gracenote_update(ch, current_id, 'manual')
        elif action == 'set_off':
            _apply_gracenote_update(ch, None, 'off')
        elif action == 'clear_ids':
            # The only path that actually destroys a stored ID (mode 'off' now
            # preserves it). Keeps the prior mode-result behaviour: off stays
            # off, anything else resets to auto.
            ch.gracenote_id = None
            ch.gracenote_locked = False
            ch.gracenote_mode = 'off' if current_mode == 'off' else 'auto'

    db.session.commit()
    _invalidate_and_refresh_xml()
    return jsonify({'updated': len(channels)})


@channels_bp.route('/channels/<int:channel_id>', methods=['PATCH'])
def update_channel(channel_id):
    ch   = Channel.query.get_or_404(channel_id)
    data = request.get_json()

    # Channel.number is an INTEGER column, but SQLite's type affinity will
    # happily store 100.1 as REAL (or '100' as TEXT) — which then leaks into
    # the chnum allocator's integer cursor/collision sets. bool is excluded
    # explicitly since it's an int subclass.
    if 'number' in data and data['number'] is not None:
        n = data['number']
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            return jsonify({'error': 'number must be a positive integer or null'}), 422

    # Decimal locks ("700.1") live in their own text column, output-only, so the
    # integer allocator never sees them. Setting one replaces a whole-number lock.
    pinned_chno = None
    if 'pinned_chno' in data and data['pinned_chno'] is not None:
        pinned_chno = str(data['pinned_chno']).strip()
        if not _DECIMAL_CHNO_RE.fullmatch(pinned_chno):
            return jsonify({'error': 'Decimal channel number must look like 700.1'}), 422

    def _apply_changes():
        """Apply all field mutations to ch. Re-runnable after a rollback."""
        if pinned_chno is not None:
            holder = Channel.query.filter(Channel.id != ch.id, Channel.pinned_chno == pinned_chno).first()
            if holder is not None:
                raise ValueError(f'Channel number {pinned_chno} is already locked by "{holder.name}".')
            from ..generators.m3u import _provider_number_sources
            sources = _provider_number_sources()
            if sources:
                holder = (
                    Channel.query.join(Source)
                    .filter(Channel.id != ch.id, Source.name.in_(sources),
                            Channel.provider_number == pinned_chno,
                            Channel.is_active == True, Channel.is_enabled == True,
                            Channel.pinned_chno.is_(None))
                    .first()
                )
                if holder is not None:
                    raise ValueError(
                        f'Channel number {pinned_chno} is used by "{holder.name}" '
                        '(its provider channel number). Choose a different number.'
                    )
        # Resolve the requested lock target from CURRENT (pre-mutation) state,
        # and validate it before touching ch, so the check reflects true prior
        # DB state rather than an in-flight change the map-building algorithm
        # could itself silently resolve out from under us (it always assigns
        # unique numbers, bumping a "losing" contender to a fresh one instead
        # of ever producing a literal duplicate — so checking the resolved map
        # *after* mutating ch could miss a real collision that got auto-healed
        # away in the same computation).
        target_number = data['number'] if 'number' in data else ch.number
        target_pinned = data['number_pinned'] if 'number_pinned' in data else ch.number_pinned
        # Setting a number without explicitly managing the pin auto-pins it.
        if 'number' in data and data['number'] is not None and 'number_pinned' not in data:
            target_pinned = True
        if ('number' in data or 'number_pinned' in data) and target_pinned and target_number is not None:
            # Reject locking to a number another channel already has locked —
            # a direct contradiction between two explicit locks.
            conflict = Channel.query.filter(
                Channel.id != ch.id,
                Channel.number_pinned == True,
                Channel.number == target_number,
            ).first()
            if conflict:
                raise ValueError(
                    f'Channel number {target_number} is already locked by "{conflict.name}". '
                    'Unlock it first or choose a different number.'
                )
            # Also reject locking to a number that's simply someone else's
            # current auto-assigned slot in the Default feed — locking would
            # silently bump that channel to a different number with no
            # indication anywhere that it happened.
            holder_id = next(
                (cid for cid, num in _default_feed_chnum_map_full().items()
                 if num == target_number and cid != ch.id),
                None,
            )
            where = 'the Default feed'
            # A lock is channel-wide, so check every numbered feed too (each
            # numbers independently of Default). The master /m3u numbering is
            # not checked: when Default has its own start nobody sees it, and
            # the lock simply wins there, moving that playlist's holder.
            if holder_id is None:
                from .feeds_api import _displayed_feed_chnum_map
                for feed in Feed.query.filter(Feed.is_enabled == True, Feed.chnum_start != None,
                                              Feed.slug != 'default').all():
                    holder_id = next((cid for cid, num in _displayed_feed_chnum_map(feed).items()
                                      if num == target_number and cid != ch.id), None)
                    if holder_id is not None:
                        where = f'the {feed.name} feed'
                        break
            if holder_id is not None:
                holder = Channel.query.get(holder_id)
                raise ValueError(
                    f'Channel number {target_number} is currently in use by '
                    f'"{holder.name if holder else holder_id}" in {where}. '
                    'Choose a different number.'
                )
            # Or a number a source emits as its own provider number (e.g. DirecTV
            # with "Use DirecTV channel numbers" on) -- a pin there would clash.
            from ..generators.m3u import _reserved_provider_numbers
            if (str(target_number).strip() != (ch.provider_number or '').strip()
                    and str(target_number).strip().isdigit()
                    and int(str(target_number).strip()) in _reserved_provider_numbers()):
                raise ValueError(
                    f'Channel number {target_number} is used by a channel numbered by its '
                    'provider (e.g. DirecTV channel numbers). Choose a different number.'
                )

        for field in ('name', 'logo_url', 'logo_url_pinned', 'category', 'category_override', 'language', 'language_override', 'is_active', 'is_enabled', 'scrape_pinned', 'number', 'number_pinned', 'disable_reason', 'is_duplicate', 'user_note'):
            if field in data:
                setattr(ch, field, data[field])
        if target_pinned:
            ch.number_pinned = True
        # A whole-number lock or an unlock replaces any decimal lock; a decimal
        # lock replaces any whole-number lock.
        if pinned_chno is not None:
            ch.pinned_chno = pinned_chno
            ch.number_pinned = False
        elif ('number' in data and data['number'] is not None) or data.get('number_pinned') is False \
                or ('pinned_chno' in data and data['pinned_chno'] is None):
            ch.pinned_chno = None
        # Any explicit enable/disable counts as reviewing a new channel — clear the
        # 'pending' marker so it leaves the "Needs review" filter.
        if 'is_enabled' in data:
            ch.review_state = 'approved'
            ch.set_user_enabled(data['is_enabled'])
            if data['is_enabled'] is False and ch.disable_reason in AUTO_EVENT_REASONS:
                ch.disable_reason = None
        if data.get('review_action') == 'keep_disabled':
            ch.review_state = 'approved'
            if not ch.is_enabled:
                ch.user_disabled = True   # reviewed and kept off: no automatic re-enable
        if data.get('is_enabled') is True and 'is_active' not in data:
            was_drm_disabled = (ch.disable_reason or '').startswith('DRM')
            if was_drm_disabled:
                # This channel was disabled because no bridge (PrismCast or
                # FastChannels Player) could serve its DRM — see
                # _reconcile_drm_bridge_mode(), which is what re-enables these in
                # bulk the moment a bridge actually becomes available again.
                # Letting a manual toggle here silently clear that and reactivate
                # the channel regardless left it "on" with nowhere to actually
                # play — confirmed as a real gap 2026-09-12 while investigating a
                # community report of Cox channels needing manual re-enabling.
                source_name = ch.source.name if ch.source else None
                if not source_name or not drm_bridge_mode_for(source_name):
                    raise ValueError(
                        'This channel needs DRM bridging (PrismCast or FastChannels '
                        'Player) to play, and none is currently configured/enabled. '
                        'Enable a bridge in Settings first, then it will come back '
                        'automatically — no need to toggle it manually.'
                    )
            ch.is_active = True
            if ch.disable_reason in ('Dead', 'VOD', 'NotAuthorized', 'Missing from playlist', *AUTO_EVENT_REASONS) or was_drm_disabled:
                ch.disable_reason = None
            ch.last_seen_at = datetime.now(timezone.utc)
            ch.missed_scrapes = 0
        if data.get('scrape_pinned') is True and not ch.is_active:
            ch.is_active = True
            ch.last_seen_at = datetime.now(timezone.utc)
        if 'gracenote_id' in data or 'gracenote_mode' in data:
            _apply_gracenote_update(ch, data.get('gracenote_id'), data.get('gracenote_mode'))

    # Retry commit up to 3× (1s apart) if SQLite is briefly locked by a worker.
    # A failed flush poisons the session, so we must rollback and re-apply the
    # mutations on each attempt — a bare re-commit would raise PendingRollbackError.
    for _attempt in range(3):
        try:
            _apply_changes()
        except ValueError as exc:
            db.session.rollback()
            return jsonify({'error': str(exc)}), 422
        try:
            # A lock change can displace another channel's sticky number. Settle
            # the feed number pools now rather than at the next scrape: until
            # then a feed's standard and Gracenote playlists are numbered
            # independently and can both hand out the displaced number.
            if any(k in data for k in ('number', 'number_pinned', 'pinned_chno')):
                from ..worker import _refresh_auto_channel_numbers
                db.session.flush()
                _refresh_auto_channel_numbers()
            db.session.commit()
            break
        except OperationalError as _oe:
            db.session.rollback()
            if 'database is locked' not in str(_oe) or _attempt == 2:
                raise
            _time.sleep(1)
    _invalidate_and_refresh_xml()
    return jsonify(ch.to_dict())


@channels_bp.route('/channels/<int:channel_id>/guide-override', methods=['PUT'])
def set_guide_override(channel_id):
    """Point a playlist channel at one of its playlist's additional guides
    ({"guide": 1, "channel_id": "54"}), or back at the main guide
    ({"guide": null}). Its stored listings are dropped and the playlist
    re-imported, so it never shows a mix of both guides."""
    from ..scrapers.playlist import is_playlist_source
    from .tasks import trigger_scrape
    ch = Channel.query.get_or_404(channel_id)
    source = ch.source
    if not is_playlist_source(source.name):
        return jsonify({'error': 'Only channels from a custom playlist can use an additional guide'}), 400
    data = request.get_json() or {}
    guide = data.get('guide')
    xmltv_id = data.get('channel_id')
    if guide is None:
        guide, xmltv_id = None, None
    else:
        # 0: another channel of the playlist's own guide; 1…n: an additional guide.
        extras = (source.config or {}).get('extra_epg_urls') or []
        lowest = 0 if ((source.config or {}).get('epg_url') or '').strip() else 1
        if isinstance(guide, bool) or not isinstance(guide, int) or not lowest <= guide <= len(extras):
            return jsonify({'error': f'guide must be {lowest} to {len(extras)}'
                                     if extras or not lowest else 'This playlist has no guides'}), 400
        if not isinstance(xmltv_id, str) or not xmltv_id.strip() or len(xmltv_id.strip()) > 256:
            return jsonify({'error': 'channel_id must be the guide\'s channel id'}), 400
        xmltv_id = xmltv_id.strip()
    from ..guide_match import set_override
    if not set_override(ch, guide, xmltv_id):
        return jsonify(ch.to_dict())
    try:
        db.session.commit()
    except OperationalError:
        db.session.rollback()
        return jsonify({'error': 'Database busy — a scrape job is running. Try again in a moment.'}), 503
    logger.info('[%s] channel %s guide: %s', source.name, ch.name,
                'main guide' if guide is None else
                f'main guide channel {xmltv_id!r}' if guide == 0 else
                f'additional guide {guide}, channel {xmltv_id!r}')
    if source.is_enabled:
        # Forced, so a pick made during an import gets one of its own after it.
        trigger_scrape(source.name, force_full=True)
    _invalidate_and_refresh_xml()
    return jsonify(ch.to_dict())


@channels_bp.route('/channels/<int:channel_id>', methods=['DELETE'])
def delete_channel(channel_id):
    """Permanently delete a channel that has been marked inactive or pinned due to missed scrapes."""
    ch = Channel.query.get_or_404(channel_id)
    if ch.is_active and not ch.scrape_pinned:
        return jsonify({'error': 'Cannot delete an active channel'}), 409
    if (ch.missed_scrapes or 0) < 3:
        return jsonify({'error': 'Channel has not exceeded the missed-scrape threshold'}), 409
    db.session.delete(ch)
    db.session.commit()
    _invalidate_and_refresh_xml()
    return jsonify({'status': 'deleted', 'id': channel_id})


@channels_bp.route('/channels/<int:channel_id>/category-explain', methods=['GET'])
def channel_category_explain(channel_id):
    from ..scrapers.category_utils import explain_category, CANONICAL_CATEGORIES, category_for_channel
    ch = Channel.query.get_or_404(channel_id)
    if ch.category_override:
        explanation = {
            'source': 'user_override',
            'rule': 'user_override',
            'detail': f'Manually set to "{ch.category_override}" by a user — overrides all automatic logic.',
        }
    else:
        # explain_category works on the auto-resolved category (before override)
        _src_name = ch.source.name if ch.source else None
        auto_cat = category_for_channel(ch.name, ch.category, _src_name)
        explanation = explain_category(ch.name, auto_cat, _src_name)
    return jsonify({
        'channel_id': ch.id,
        'channel_name': ch.name,
        'category': ch.category,
        'category_override': ch.category_override,
        'canonical_categories': list(CANONICAL_CATEGORIES),
        **explanation,
    })


@channels_bp.route('/channels/<int:channel_id>/language-explain', methods=['GET'])
def channel_language_explain(channel_id):
    ch = Channel.query.get_or_404(channel_id)
    common_languages = [
        ('en', 'English'), ('es', 'Spanish'), ('fr', 'French'), ('de', 'German'),
        ('pt', 'Portuguese'), ('it', 'Italian'), ('zh', 'Chinese'), ('ja', 'Japanese'),
        ('ko', 'Korean'), ('ar', 'Arabic'), ('hi', 'Hindi'), ('ru', 'Russian'),
        ('pl', 'Polish'), ('nl', 'Dutch'), ('sv', 'Swedish'), ('tr', 'Turkish'),
    ]
    return jsonify({
        'channel_id': ch.id,
        'channel_name': ch.name,
        'language': ch.language or 'en',
        'language_override': ch.language_override,
        'common_languages': common_languages,
    })


