import json
import logging
import re
import time as _time

logger = logging.getLogger(__name__)
from datetime import datetime, timedelta, timezone

_APP_START = _time.time()
from flask import Blueprint, jsonify, request, current_app
from sqlalchemy import func
from sqlalchemy.orm import defer
from app.config_store import load_source_cache
from ..extensions import db
from ..models import Source, Channel, SourceCache
from ..scrapers import registry, stream_pin
from ..scrapers.amazon_prime_free import AMAZON_DRM_SOURCES
from ..source_config import is_source_config_complete
try:
    from croniter import croniter as _croniter
except ImportError:
    _croniter = None
from .tasks import (
    trigger_scrape,
    trigger_source_channel_purge,
    trigger_source_disable,
    get_source_disable_status,
    cancel_pending_source_disable,
    trigger_stream_audit,
    trigger_stream_audit_recheck,
)
from ..generators.m3u import (
    get_global_chnum_overlaps,
)

from .api_shared import _invalidate_and_refresh_xml

sources_bp = Blueprint('api_sources', __name__)


def _scrape_interval_limits(source_name: str) -> tuple[int, int, int]:
    scraper_cls = registry.get(source_name)
    recommended = getattr(scraper_cls, 'scrape_interval', 360) if scraper_cls else 360
    minimum = getattr(scraper_cls, 'min_scrape_interval', 30) if scraper_cls else 30
    maximum = getattr(scraper_cls, 'max_scrape_interval', 10080) if scraper_cls else 10080
    return int(recommended), int(minimum), int(maximum)


@sources_bp.route('/sources')
def list_sources():
    # defer(Source.config): this endpoint is polled on every UI cycle and to_dict()
    # never reads config, but config is effectively a cache blob (Roku's is ~1.2MB).
    # Loading it on every poll re-parses ~1.2MB of JSON for nothing and feeds
    # allocator fragmentation on the long-lived workers.
    return jsonify([
        s.to_dict()
        for s in Source.query.options(defer(Source.config)).order_by(func.lower(Source.display_name)).all()
    ])


@sources_bp.route('/sources/<int:source_id>/run', methods=['POST'])
def run_source(source_id):
    source = Source.query.get_or_404(source_id)
    if not source.is_enabled:
        return jsonify({'error': 'Source is disabled'}), 409
    trigger_scrape(source.name, force_full=True)
    return jsonify({'status': 'queued', 'source': source.name})


@sources_bp.route('/sources/force-refresh', methods=['POST'])
def force_refresh_sources():
    enabled_sources = Source.query.filter_by(is_enabled=True).order_by(func.lower(Source.display_name)).all()
    queued = []
    for source in enabled_sources:
        if not source.scrape_interval:  # 0 = never auto-scraped (e.g. custom channels)
            continue
        source.last_scraped_at = None
        source.last_error = None
        queued.append(source.name)
    db.session.commit()
    for source_name in queued:
        trigger_scrape(source_name)
    return jsonify({
        'status': 'queued',
        'count': len(queued),
        'sources': queued,
    })


@sources_bp.route('/sources/<int:source_id>/scrape-status')
def scrape_status(source_id):
    import redis as _redis
    from rq import Queue
    from rq.registry import StartedJobRegistry

    source = Source.query.get_or_404(source_id)
    try:
        r = _redis.from_url(current_app.config['REDIS_URL'])
        # Active progress written by the worker
        raw = r.get(f'scrape:progress:{source.name}')
        if raw:
            data = json.loads(raw)
            return jsonify({'status': 'running', **data})
        # Check if queued but not yet started
        q = Queue('scraper', connection=r)
        for job_id in q.get_job_ids():
            try:
                job = q.fetch_job(job_id)
                if job and job.args and job.args[0] == source.name \
                        and 'stream_audit' not in (job.func_name or ''):
                    return jsonify({'status': 'queued'})
            except Exception:
                pass
        # Check started registry (job may have just started before writing progress)
        registry = StartedJobRegistry('scraper', connection=r)
        for job_id in registry.get_job_ids():
            try:
                from rq.job import Job
                job = Job.fetch(job_id, connection=r)
                if job.args and job.args[0] == source.name \
                        and 'stream_audit' not in (job.func_name or ''):
                    return jsonify({'status': 'running', 'phase': 'starting'})
            except Exception:
                pass
    except Exception:
        pass
    last_scraped_ms = int(source.last_scraped_at.timestamp() * 1000) if source.last_scraped_at else 0
    return jsonify({'status': 'idle', 'last_scraped_ms': last_scraped_ms, 'last_error': source.last_error})


@sources_bp.route('/sources/<int:source_id>/stream-audit', methods=['POST'])
def stream_audit_source(source_id):
    source = Source.query.get_or_404(source_id)
    if not source.is_enabled:
        return jsonify({'error': 'Source is disabled'}), 409
    payload = request.get_json(silent=True)
    if payload is not None and not isinstance(payload, dict):
        return jsonify({'error': 'Invalid audit request'}), 400
    scope = (payload or {}).get('scope', 'linear')
    if scope not in ('linear', 'all'):
        return jsonify({'error': 'Invalid audit scope'}), 400
    trigger_stream_audit(source.name, scope)
    return jsonify({'status': 'queued', 'source': source.name, 'scope': scope})


@sources_bp.route('/sources/stream-audit-all', methods=['POST'])
def stream_audit_all():
    from ..scrapers import registry
    sources = Source.query.filter_by(is_enabled=True).all()
    queued = []
    for src in sources:
        cls = registry.get(src.name)
        if (cls and getattr(cls, 'stream_audit_enabled', False)
                and getattr(cls, 'stream_audit_in_audit_all', True)):
            trigger_stream_audit(src.name)
            queued.append({'id': src.id, 'name': src.name})
    return jsonify({'status': 'queued', 'sources': queued, 'count': len(queued)})


@sources_bp.route('/sources/<int:source_id>/stream-audit-recheck', methods=['POST'])
def stream_audit_recheck(source_id):
    source = Source.query.get_or_404(source_id)
    if not source.is_enabled:
        return jsonify({'error': 'Source is disabled'}), 409
    data = request.get_json() or {}
    channel_ids = [int(i) for i in (data.get('channel_ids') or []) if str(i).isdigit()]
    if not channel_ids:
        return jsonify({'error': 'No channel_ids provided'}), 400
    trigger_stream_audit_recheck(source.name, channel_ids)
    return jsonify({'status': 'queued', 'count': len(channel_ids)})


def _orphan_cutoff(days: int = 7):
    from datetime import datetime, timezone, timedelta
    return datetime.now(timezone.utc) - timedelta(days=days)


def _source_active_geos(source) -> set | None:
    """Return the configured geo codes for multi-region sources, or None."""
    scraper_cls = registry.get(source.name)
    if not scraper_cls or not hasattr(scraper_cls, '_geos'):
        return None
    scraper = scraper_cls(config=source.config or {})
    return {g.upper() for g in scraper._geos()}


def _orphan_query(source, days: int = 7):
    """
    Inactive channels eligible for deletion:
    - not DRM-disabled
    - either not seen in `days` days, OR their region is no longer configured
    """
    cutoff = _orphan_cutoff(days)
    base = Channel.query.filter(
        Channel.source_id == source.id,
        Channel.is_active == False,
        db.or_(Channel.disable_reason == None, ~Channel.disable_reason.like('DRM%')),
    )
    time_filter = db.or_(
        Channel.last_seen_at == None,
        Channel.last_seen_at < cutoff,
    )
    active_geos = _source_active_geos(source)
    if active_geos:
        # Also catch inactive channels from regions that are no longer configured,
        # even if last_seen_at is recent (e.g. user just unchecked that region).
        region_filter = ~Channel.country.in_(active_geos)
        return base.filter(db.or_(time_filter, region_filter))
    return base.filter(time_filter)


@sources_bp.route('/sources/<int:source_id>/inactive-count')
def inactive_channel_count(source_id):
    source = Source.query.get_or_404(source_id)
    days = int(request.args.get('days', 7))
    count = _orphan_query(source, days).count()
    return jsonify({'count': count, 'source': source.name, 'days': days})


_DELETE_BATCH = 200


def _delete_channels_in_batches(ids: list[int]) -> None:
    """Delete channels with their programs and numbers, committing per batch.

    Deleting through the ORM loaded every program row of every channel and
    deleted them one at a time, all in one transaction, holding SQLite's
    database-wide writer lock for as long as that took: long enough on a big
    purge to fail other writers' 30s busy_timeout (issue #86). Set-based
    deletes in short transactions let other writers in between batches."""
    from ..chnum import delete_channel_rows
    from ..db_batches import delete_in_batches, yield_writer_lock
    from ..models import FeedChannelNumber, Program
    for i in range(0, len(ids), _DELETE_BATCH):
        batch = ids[i:i + _DELETE_BATCH]
        delete_in_batches(Program, Program.channel_id.in_(batch))
        delete_channel_rows(batch)
        FeedChannelNumber.query.filter(FeedChannelNumber.channel_id.in_(batch)).delete(synchronize_session=False)
        Channel.query.filter(Channel.id.in_(batch)).delete(synchronize_session=False)
        db.session.commit()
        yield_writer_lock()


@sources_bp.route('/sources/<int:source_id>/delete-inactive', methods=['POST'])
def delete_inactive_channels(source_id):
    source = Source.query.get_or_404(source_id)
    days = int((request.get_json() or {}).get('days', 7))
    ids = [row[0] for row in _orphan_query(source, days).with_entities(Channel.id).all()]
    _delete_channels_in_batches(ids)
    return jsonify({'deleted': len(ids), 'source': source.name})


@sources_bp.route('/channels/inactive-count')
def inactive_channel_count_global():
    from datetime import timedelta
    from collections import defaultdict
    days = int(request.args.get('days', 14))
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    rows = (
        Channel.query
        .join(Source, Channel.source_id == Source.id)
        .add_columns(Source.name.label('source_name'))
        .filter(
            Channel.is_active == False,
            Channel.scrape_pinned == False,
            db.or_(Channel.last_seen_at == None, Channel.last_seen_at < cutoff),
        )
        .order_by(Source.name, Channel.name)
        .all()
    )
    total = len(rows)
    by_source = defaultdict(list)
    for ch, source_name in rows:
        by_source[source_name].append({
            'id': ch.id,
            'name': ch.name,
            'is_enabled': bool(ch.is_enabled),
            'last_seen_at': ch.last_seen_at.isoformat() if ch.last_seen_at else None,
        })
    breakdown = [
        {'source': src, 'count': len(chs), 'channels': chs}
        for src, chs in sorted(by_source.items(), key=lambda x: -len(x[1]))
    ]
    return jsonify({'count': total, 'days': days, 'by_source': breakdown})


@sources_bp.route('/channels/delete-inactive', methods=['POST'])
def delete_inactive_channels_global():
    from datetime import timedelta
    body = request.get_json() or {}
    days = int(body.get('days', 14))
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    ids = [row[0] for row in Channel.query.filter(
        Channel.is_active == False,
        Channel.scrape_pinned == False,
        db.or_(Channel.last_seen_at == None, Channel.last_seen_at < cutoff),
    ).with_entities(Channel.id).all()]
    if 'ids' in body:
        # The modal's selection. It can only narrow what is eligible, and an
        # empty selection deletes nothing.
        selected = set(body['ids'] or [])
        ids = [i for i in ids if i in selected]
    _delete_channels_in_batches(ids)
    return jsonify({'deleted': len(ids), 'days': days})


@sources_bp.route('/sources/<int:source_id>/audit-status')
def audit_status(source_id):
    import time as _time
    import redis as _redis
    from rq import Queue
    from rq.registry import StartedJobRegistry
    from ..channel_tags import event_channel_clause

    source = Source.query.get_or_404(source_id)
    event_count = source.channels.filter(Channel.is_active == True, event_channel_clause()).count()
    try:
        r = _redis.from_url(current_app.config['REDIS_URL'])
        key = f'audit:progress:{source.name}'
        raw = r.get(key)
        if raw:
            data = json.loads(raw)
            # Stale check — treat as dead if no heartbeat for 90s
            if _time.time() - data.get('ts', 0) > 90:
                r.delete(key)
            else:
                return jsonify({'status': 'running', 'event_count': event_count, **data})
        q = Queue('scraper', connection=r)
        for job_id in q.get_job_ids():
            try:
                job = q.fetch_job(job_id)
                if job and job.args and job.args[0] == source.name \
                        and 'stream_audit' in (job.func_name or ''):
                    scope = (job.args[1] if len(job.args) > 1 and isinstance(job.args[1], str)
                             else (load_source_cache(source.id).get('last_audit_result') or {}).get('scope', 'linear'))
                    return jsonify({'status': 'queued', 'event_count': event_count,
                                    'scope': scope})
            except Exception:
                pass
        registry = StartedJobRegistry('scraper', connection=r)
        for job_id in registry.get_job_ids():
            try:
                from rq.job import Job
                job = Job.fetch(job_id, connection=r)
                if job.args and job.args[0] == source.name \
                        and 'stream_audit' in (job.func_name or ''):
                    scope = (job.args[1] if len(job.args) > 1 and isinstance(job.args[1], str)
                             else (load_source_cache(source.id).get('last_audit_result') or {}).get('scope', 'linear'))
                    return jsonify({'status': 'running', 'phase': 'starting',
                                    'event_count': event_count,
                                    'scope': scope})
            except Exception:
                pass
    except Exception:
        pass
    _audit_cache = load_source_cache(source.id)
    last_result = _audit_cache.get('last_audit_result')
    last_report = _audit_cache.get('last_audit_report')
    return jsonify({'status': 'idle', 'event_count': event_count,
                    'last_result': last_result, 'last_report': last_report})


@sources_bp.route('/sources/chnum-overlaps')
def chnum_overlaps():
    """Return a list of channel-number overlap warnings across all M3U outputs."""
    return jsonify({'warnings': get_global_chnum_overlaps()})


@sources_bp.route('/sources/<int:source_id>', methods=['PATCH'])
def update_source(source_id):
    source = Source.query.get_or_404(source_id)
    data = request.get_json()

    # Disabling always runs off the request thread via run_source_disable —
    # never inline — regardless of what else is in the payload. SQLite's
    # writer lock is database-wide, not per-row, so committing this inline
    # can otherwise mean waiting out busy_timeout (30s) behind an unrelated
    # active scrape's chunked commits, freezing the gunicorn worker handling
    # this request for that whole window (observed live 2026-08-14: with 2
    # workers, made the whole admin UI look locked up). Keeping this the
    # ONLY place the disable+cancel+purge+xml-refresh sequence is
    # implemented also avoids a second inline copy silently drifting from
    # it (code review, 2026-08-14). Enabling doesn't purge/lock anything, so
    # it's cheap enough to stay inline below.
    disabling_now = data.get('is_enabled') is False and source.is_enabled
    if disabling_now:
        trigger_source_disable(source.id)
        if set(data.keys()) == {'is_enabled'}:
            return jsonify({'status': 'queued'}), 202
        # Other fields are also changing in this same request — apply them
        # below as normal. is_enabled itself is deliberately left untouched
        # here; the queued job above owns flipping it.

    changed = False
    if 'is_enabled' in data and not disabling_now:
        new_enabled = bool(data['is_enabled'])
        if new_enabled and not source.is_enabled:
            # Re-enabling — cancel any disable that's still queued from a
            # moment ago (e.g. a quick off/on click) so it doesn't run after
            # this commit and silently flip the source back off, see
            # cancel_pending_source_disable's docstring.
            cancel_pending_source_disable(source.id)
        source.is_enabled = new_enabled
        changed = True
    if 'scrape_interval' in data:
        try:
            interval = int(data['scrape_interval'])
        except (TypeError, ValueError):
            return jsonify({'error': 'scrape_interval must be an integer number of minutes'}), 422
        recommended, minimum, maximum = _scrape_interval_limits(source.name)
        if interval < minimum or interval > maximum:
            return jsonify({
                'error': f'scrape_interval must be between {minimum} and {maximum} minutes for {source.display_name}',
                'recommended': recommended,
                'min': minimum,
                'max': maximum,
            }), 422
        source.scrape_interval = interval
    if 'scrape_cron' in data:
        cron = data['scrape_cron'] or None
        if cron and _croniter is not None:
            try:
                _croniter(cron)
            except Exception:
                return jsonify({'error': 'Invalid cron expression'}), 422
        source.scrape_cron = cron
        changed = True
    if 'chnum_start' in data:
        val = data['chnum_start']
        if val is None or val == '':
            source.chnum_start = None
        else:
            try:
                n = int(val)
                source.chnum_start = n if n > 0 else None
            except (ValueError, TypeError):
                return jsonify({'error': 'chnum_start must be a positive integer'}), 422
        changed = True
    if 'epg_only' in data:
        source.epg_only = bool(data['epg_only'])
        changed = True
    if 'new_channel_policy' in data:
        policy = (data['new_channel_policy'] or 'inherit').strip().lower()
        if policy not in ('inherit', 'enabled', 'review'):
            return jsonify({'error': 'new_channel_policy must be inherit, enabled, or review'}), 422
        source.new_channel_policy = policy
        changed = True
    if 'disable_after_misses' in data:
        return jsonify({'error': 'Set missing-channel limits per group in Edit playlist'}), 422
    if changed:
        baseline_warnings = set(get_global_chnum_overlaps())
        db.session.flush()
        new_warnings = [w for w in get_global_chnum_overlaps() if w not in baseline_warnings]
        if new_warnings:
            db.session.rollback()
            return jsonify({'error': 'Channel number overlaps detected', 'warnings': new_warnings}), 409
    db.session.commit()
    # Disabling's own cancel/purge/xml-refresh follow-up is entirely owned by
    # the queued run_source_disable job triggered above — nothing to do here
    # for that case. For every other change, keep the existing unconditional
    # refresh so M3U/EPG output picks up whatever just changed.
    if not disabling_now:
        _invalidate_and_refresh_xml()
    return jsonify(source.to_dict())


@sources_bp.route('/sources/<int:source_id>/disable-status')
def source_disable_status(source_id):
    """Polled by the admin UI while a disable toggle is queued (see
    setSourceEnabled/update_source's async disable path) to know when it's
    safe to drop the "Disabling…" indicator. status is 'pending'/'done'/
    'error' — see get_source_disable_status."""
    return jsonify(get_source_disable_status(source_id))


@sources_bp.route('/sources/<int:source_id>/channels', methods=['DELETE'])
def delete_source_channels(source_id):
    """Delete all channels (and their programs via cascade) for a source."""
    source = Source.query.get_or_404(source_id)
    matched = source.channels.count()
    trigger_source_channel_purge(source.id)
    return jsonify({'status': 'queued', 'source': source.name, 'matched': matched})


@sources_bp.route('/sources/<int:source_id>/config', methods=['GET'])
def get_source_config(source_id):
    from ..lite import lite_active
    source      = Source.query.get_or_404(source_id)
    scraper_cls = registry.get(source.name)
    saved       = source.config or {}
    schema      = [f.to_dict() for f in (scraper_cls.config_schema if scraper_cls else [])
                   if not f.hidden and (not lite_active() or not f.advanced or saved.get(f.key))]
    retired     = None
    if scraper_cls is None and source.scraper_missing_since is not None:
        from ..worker import _SCRAPER_MISSING_GRACE_DAYS
        missing_since = source.scraper_missing_since
        if missing_since.tzinfo is None:
            missing_since = missing_since.replace(tzinfo=timezone.utc)
        purge_at = missing_since + timedelta(days=_SCRAPER_MISSING_GRACE_DAYS)
        days_left = max(0, (purge_at - datetime.now(timezone.utc)).days)
        retired = {'purge_at': purge_at.isoformat(), 'days_left': days_left}
    secret_keys = {f['key'] for f in schema if f['secret']}
    values = {}
    for f in schema:
        key = f['key']
        if key in secret_keys and saved.get(key):
            values[key] = '••••••••'
        else:
            values[key] = saved.get(key, f['default'] or '')
    if source.name == 'pluto' and 'auth_mode' not in saved:
        # Installs saved before 'auth_mode' existed already have real
        # credentials stored (it used to be mandatory) — reflect the mode
        # that's actually in effect rather than the field's schema default.
        values['auth_mode'] = 'login' if (saved.get('username') and saved.get('password')) else 'anonymous'
    if source.name in ('free_networks', 'free_events') and scraper_cls:
        # The checklist shows what is off now: opt-in and new networks included.
        values['disabled_networks'] = ','.join(sorted(scraper_cls.disabled_networks(saved)))
    if source.name == 'fox_one' and not values.get('home_zip_code'):
        # Older installs kept FOX One's home ZIP on the shared TV-provider
        # account (Settings > TV Everywhere); the scraper still falls back to
        # it, so show it here until it's saved on the source.
        from ..tve.accounts import shared_tve_account
        account = shared_tve_account()
        values['home_zip_code'] = ((account.config or {}).get('home_zip_code') or '').strip() if account else ''
    config_complete = bool(scraper_cls and is_source_config_complete(source.name, scraper_cls, saved))
    config_status = (
        'configured'
        if config_complete else
        ('required' if scraper_cls and getattr(scraper_cls, 'config_required', False) else 'optional')
    )
    extra = {}
    if source.name == 'fox_one':
        extra['fox_one'] = _fox_one_signin_info(saved)
    if source.name == 'espn':
        extra['espn'] = {'signed_in': bool(saved.get('refresh_token')),
                         'signed_in_at': saved.get('signed_in_at'),
                         'event_filter': _espn_event_filter(saved) or {'sport_mode': 'all', 'sports': {}, 'teams': []},
                         **_espn_tve_info(saved)}
    if source.name == 'amazon_sports':
        extra['amazon_sports'] = _amazon_sports_info(saved)
    if source.name == 'amazon_prime_free':
        signed_in = bool((saved.get('cookie_header') or '').strip())
        extra['amazon'] = {'signed_in': signed_in,
                           'signed_in_at': saved.get('signed_in_at') if signed_in else None}
    if source.name == 'nfl':
        extra['nfl'] = _nfl_signin_info(saved)
    if source.name == 'cbs_sports':
        extra['cbs_sports'] = _cbs_sports_signin_info(saved)
    if source.name == 'b1g_plus':
        extra['b1g_plus'] = {**_b1g_plus_filter_info(source, saved),
                             'signed_in': bool(saved.get('token')),
                             'email': saved.get('email'),
                             'subscription': saved.get('subscription'),
                             'subscription_active': saved.get('subscription_active'),
                             'signin_error': saved.get('signin_error')}
    if source.name == 'hbomax':
        jar = saved.get('cookie_jar') or {}
        extra['hbomax'] = {'signed_in': bool(jar.get('cookies')),
                           'email': saved.get('email'),
                           'signed_in_at': saved.get('cookie_jar_captured_at'),
                           'signin_error': saved.get('signin_error'),
                           'plan_note': saved.get('plan_note')}
    if source.name == 'reelz_tve':
        extra['reelz_tve'] = {
            'linked':         bool(saved.get('linked_at')),
            'linked_at':      saved.get('linked_at'),
            'has_link_token': bool(saved.get('session_link')),
            'has_subscriber': bool(saved.get('email')),
            'signin_error':   saved.get('signin_error'),
        }
    if source.name == 'nsn':
        extra['nsn'] = _nsn_filter_info(source, saved)
    if source.name == 'mlb':
        from ..scrapers.mlb import RELINK_URL, TEAM_NETWORKS, team_networks_on
        extra['mlb'] = {'signed_in': bool(saved.get('refresh_token')),
                        'email': saved.get('email'),
                        'entitlements': saved.get('entitlements') or [],
                        'team_networks': [TEAM_NETWORKS[c]['name']
                                          for c in team_networks_on(saved.get('entitlements') or [])],
                        'entitlements_at': saved.get('entitlements_at'),
                        'relink_url': RELINK_URL,
                        'signin_error': saved.get('signin_error')}
    if source.name == 'hulu_live':
        extra['hulu_live'] = _hulu_live_info(saved)
    if source.name == 'gray_local':
        extra['gray_local'] = _gray_local_info(saved)
    if source.name == 'peacock':
        # Same reasoning as hbomax/mlb/paramount below: user_token isn't in
        # config_schema (nothing to type), so it never reaches `values` above —
        # the panel needs it surfaced here to show a real signed-in state.
        extra['peacock'] = {'signed_in': bool(saved.get('user_token')),
                            'email': saved.get('email'),
                            'signed_in_at': saved.get('signed_in_at'),
                            'event_filter': _peacock_event_filter(saved)}
    if source.name == 'philo':
        extra['philo'] = {'signed_in': bool(saved.get('session_cookies'))}
    if source.name == 'paramount':
        extra['paramount'] = {'signed_in': bool((saved.get('cookies') or {}).get('CBS_COM')),
                              'account_status': saved.get('account_status'),
                              'showtime_available': saved.get('showtime_available'),
                              'plan': saved.get('plan'),
                              'access_error': saved.get('access_error'),
                              'signin_error': saved.get('signin_error')}
    from ..scrapers.viewlift_tve import VIEWLIFT_SOURCES
    if source.name in VIEWLIFT_SOURCES and scraper_cls:
        login = saved.get(f'{scraper_cls.key}_account') or {}
        extra['viewlift'] = {'signed_in': bool(login.get('refresh_token')), 'email': login.get('email'),
                             'signed_in_at': login.get('signed_in_at'), 'brand': scraper_cls.brand,
                             'domain': scraper_cls.domain_name, 'signup': scraper_cls.account_signup,
                             'market_note': scraper_cls.market_note}
    from ..tve.accounts import SEPARATE_SIGNIN_SOURCES
    if source.name in SEPARATE_SIGNIN_SOURCES:
        from .api_tve import _source_signin_payload
        extra['tve_signin'] = _source_signin_payload(source.name)
    if source.name == 'versant_tve':
        from ..scrapers import versant_msnow
        session = versant_msnow.saved_session(saved)
        extra['msnow'] = {'signed_in_at': (session or {}).get('signed_in_at'),
                          'email': (session or {}).get('email'),
                          'signin_error': saved.get('msnow_signin_error')}
    if source.name == 'dazn_tve':
        extra['dazn'] = _dazn_card_info(source)
    if source.name == 'tennis_tve':
        extra['tennis'] = _tennis_card_info(source)
    if source.name == 'directv':
        from ..scrapers import directv_device_auth
        extra['directv'] = {'code_signed_in': directv_device_auth.is_device_session(saved)}
    if source.name in ('free_networks', 'free_events'):
        # Channel count per network for the checklist labels. Free Events
        # counts only current events: ended ones linger a day before deletion.
        counts: dict[str, int] = {}
        rows = source.channels
        if source.name == 'free_events':
            rows = rows.filter(Channel.is_active.is_(True))
        for (scid,) in rows.with_entities(Channel.source_channel_id):
            key = (scid or '').split('.', 1)[0]
            counts[key] = counts.get(key, 0) + 1
        extra['option_counts'] = {'disabled_networks': counts}
        from ..network_choices import network_keys, new_networks
        extra['new_options'] = {'disabled_networks': sorted(new_networks(saved, network_keys(scraper_cls)))
                                if scraper_cls else []}
    return jsonify({'schema': schema, 'values': values, 'config_complete': config_complete,
                    'config_status': config_status,
                    'oauth_token_time': saved.get('oauth_token_time'),
                    'token_captured_at': saved.get('token_captured_at'),
                    'retired': retired, **extra})


@sources_bp.route('/sources/<int:source_id>/espn-event-preview')
def espn_event_preview(source_id):
    """Sports and leagues in the event window, for the ESPN card's picker.

    Served from the summary the last scrape saved, so the picker opens at
    once; a live schedule fetch is the fallback before any scrape has saved
    one, or once it is older than a scrape interval or two.
    """
    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'Not an ESPN source'}), 404
    from ..config_store import load_source_cache, persist_source_cache_updates
    from ..scrapers.espn import (EVENT_END_GRACE_SECONDS, EVENT_PREVIEW_CACHE_KEY, EVENT_SERVICE_LABELS,
                                 EVENT_TEAMS_CACHE_KEY, ESPNScraper, attach_event_teams, event_playable,
                                 event_preview_summary)
    cache = load_source_cache(source.id)
    summary = cache.get(EVENT_PREVIEW_CACHE_KEY)
    # Summaries saved before team filtering have no teams for the team picker.
    if (not isinstance(summary, dict) or _time.time() - float(summary.get('fetched_at') or 0) > 12 * 3600
            or any('teams' not in e for e in summary.get('events') or [])
            or summary.get('known_services') != list(EVENT_SERVICE_LABELS)):
        try:
            airings = [a for a in ESPNScraper(config=source.config or {})._candidate_event_airings()
                       if event_playable(a, source.config or {})]
            # Teams the last scrape looked up; new events fall back to their
            # titles rather than making the picker wait on hundreds of lookups.
            attach_event_teams(airings, cache.get(EVENT_TEAMS_CACHE_KEY), fetch=False)
            summary = event_preview_summary(airings)
        except Exception:
            logger.exception('[espn] event lineup preview failed')
            return jsonify({'error': 'Could not load the ESPN event schedule'}), 502
        persist_source_cache_updates(source.id, {EVENT_PREVIEW_CACHE_KEY: summary})
    # Drop events whose retirement grace has passed since the summary was made.
    cutoff = _time.time() - EVENT_END_GRACE_SECONDS
    events = [e for e in summary.get('events') or [] if not e.get('end') or e['end'] > cutoff]
    return jsonify({'window_hours': 48, 'fetched_at': summary.get('fetched_at'), 'events': events})


@sources_bp.route('/sources/<int:source_id>/amazon-sports-preview')
def amazon_sports_preview(source_id):
    """Events the last scrape found, before filters, for the Amazon Sports
    card's subscription and sport/league picker. There is no live fallback:
    a scrape is a few hundred Amazon requests."""
    source = Source.query.get_or_404(source_id)
    if source.name != 'amazon_sports':
        return jsonify({'error': 'Not an Amazon Sports source'}), 404
    from ..config_store import load_source_cache
    from ..scrapers.amazon_sports import EVENT_PREVIEW_CACHE_KEY
    summary = load_source_cache(source.id).get(EVENT_PREVIEW_CACHE_KEY)
    if not isinstance(summary, dict):
        return jsonify({'error': 'Run a scrape to list the events, subscriptions and sports Amazon has.'}), 404
    events = [e for e in summary.get('events') or [] if not e.get('end') or e['end'] > _time.time()]
    return jsonify({'window_hours': summary.get('window_hours'), 'fetched_at': summary.get('fetched_at'),
                    'events': events})


@sources_bp.route('/sources/<int:source_id>/peacock-event-preview')
def peacock_event_preview(source_id):
    """Sports and leagues in the Live & Upcoming window, for the Peacock
    card's sport/league picker. Served from the last scrape's summary, like
    Amazon Sports — a live fetch would need a signed-in session mid-request."""
    source = Source.query.get_or_404(source_id)
    if source.name != 'peacock':
        return jsonify({'error': 'Not a Peacock source'}), 404
    from ..config_store import load_source_cache
    from ..scrapers.peacock import EVENT_PREVIEW_CACHE_KEY
    summary = load_source_cache(source.id).get(EVENT_PREVIEW_CACHE_KEY)
    if not isinstance(summary, dict):
        return jsonify({'error': 'Run a scrape to list the sports Peacock has live or upcoming.'}), 404
    events = [e for e in summary.get('events') or [] if not e.get('end') or e['end'] > _time.time()]
    return jsonify({'fetched_at': summary.get('fetched_at'), 'events': events})


def _peacock_event_filter(cfg: dict) -> dict | None:
    from ..scrapers.peacock import clean_event_filter
    try:
        return clean_event_filter(cfg.get('event_filter'))
    except ValueError:
        return None


def _amazon_sports_event_filter(cfg: dict) -> dict | None:
    from ..scrapers.amazon_sports import clean_event_filter
    try:
        return clean_event_filter(cfg.get('event_filter'))
    except ValueError:
        return None


def _amazon_sports_info(saved: dict) -> dict:
    """What the Amazon Sports card needs: whether the Amazon Free source it
    borrows a session from is signed in, and the saved filter."""
    from ..scrapers.amazon_sports import ACCOUNT_SOURCE, amazon_account_config, clean_event_filter
    account = Source.query.filter_by(name=ACCOUNT_SOURCE).first()
    return {'signed_in': bool(amazon_account_config().get('cookie_header')),
            'account_source_id': account.id if account else None,
            'event_filter': _amazon_sports_event_filter(saved) or clean_event_filter(None)}


def _espn_tv_provider() -> tuple[str, str]:
    """(Adobe mvpd id, display name) of the TV provider under Settings → TV
    Everywhere — the same id the other Adobe v2 sign-ins (NBC) use."""
    from ..tve.accounts import tve_account_for
    account = tve_account_for('espn')
    cfg = (account.config or {}) if account else {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or '').strip()
    return mso_id, (cfg.get('selected_mso_name') or mso_id).strip()


def _espn_event_filter(cfg: dict) -> dict | None:
    """A saved event filter in its normalized form, so filters saved before a
    field was added compare equal to the same filter saved after."""
    from ..scrapers.espn import clean_event_filter
    try:
        return clean_event_filter(cfg.get('event_filter'))
    except ValueError:
        return None


def _espn_tve_info(saved: dict) -> dict:
    """What the ESPN card needs for its TV-provider sign-in."""
    from ..tve.providers import tve_provider_choices
    mso_id, mso_name = _espn_tv_provider()
    keep = {i: n for i, n in ((saved.get('adobe_mvpd'), saved.get('adobe_mvpd_name')), (mso_id, mso_name)) if i}
    providers = tve_provider_choices(keep=keep)
    return {'tve_signed_in': bool(saved.get('adobe_client_id')),
            'tve_mvpd_id': saved.get('adobe_mvpd'),
            'tve_mvpd_name': saved.get('adobe_mvpd_name') or saved.get('adobe_mvpd'),
            'tve_signed_in_at': saved.get('adobe_signed_in_at'),
            'tve_expires_at': saved.get('adobe_expires_at'),
            'providers': [{'id': p['id'], 'name': p['name']} for p in providers],
            'settings_mvpd_id': mso_id, 'settings_mvpd_name': mso_name}


def _fox_one_signin_info(saved: dict) -> dict:
    """What FOX One's card needs to render its sign-in section."""
    from ..scrapers.fox_one import FoxOneScraper
    from ..tve.accounts import shared_tve_account
    from ..tve.providers import saved_providers, tve_provider_choices, unsupported_network_reason

    login = FoxOneScraper(config=dict(saved))._mvpd_login()
    account = shared_tve_account()
    shared_ready = bool(account and account.is_enabled and account.has_credentials())
    shared_mso = ''
    if account:
        cfg = account.config or {}
        shared_mso = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or cfg.get('adobe_mso_id') or '').strip()
    keep = saved_providers(account)
    if login and login.mso_id:
        keep.setdefault(login.mso_id, login.mso_id)
    providers = tve_provider_choices(keep=keep)
    names = {p['id']: p['name'] for p in providers}
    return {
        'providers': [{'id': p['id'], 'name': p['name']} for p in providers],
        'shared_ready': shared_ready,
        'shared_provider_name': names.get(shared_mso, shared_mso),
        'mso_id': login.mso_id if login else '',
        'unsupported': unsupported_network_reason('foxone', login.mso_id) if login else None,
        'last_signed_in_at': saved.get('access_token_captured_at'),
        'signin_error': saved.get('signin_error') or '',
        'signin_error_at': saved.get('signin_error_at') or 0,
        'direct_signed_in_at': saved.get('direct_signed_in_at') or 0,
        'direct_email': saved.get('direct_email') or '',
    }


@sources_bp.route('/sources/<int:source_id>/config', methods=['POST'])
def save_source_config(source_id):
    source      = Source.query.get_or_404(source_id)
    scraper_cls = registry.get(source.name)
    schema      = scraper_cls.config_schema if scraper_cls else []
    secret_keys = {f.key for f in schema if f.secret}
    data        = request.get_json() or {}
    current     = dict(source.config or {})
    old         = dict(source.config or {})
    for field in schema:
        key = field.key
        if key not in data:
            continue
        val = data[key]
        if key in secret_keys and val == '••••••••':
            continue
        if val == '' and not field.required:
            current.pop(key, None)
        else:
            current[key] = val
    if source.name == 'free_events' and 'disabled_networks' in data:
        # The checklist sends every unticked network; opt-in networks are
        # stored as the ones ticked (FreeEventsScraper.disabled_networks).
        from ..scrapers.free_events import FreeEventsScraper
        FreeEventsScraper.store_networks(current, {
            k.strip() for k in str(data.get('disabled_networks') or '').split(',') if k.strip()})
    if source.name in ('free_networks', 'free_events') and isinstance(data.get('networks_shown'), list):
        # Every network the saved checklist listed has now been seen. A page
        # opened before an update lists fewer; the rest stay new, and off.
        from ..network_choices import KNOWN_KEY, join_keys, split_keys
        shown = {str(k) for k in data['networks_shown']}
        current[KNOWN_KEY] = join_keys(split_keys(current.get(KNOWN_KEY)) | shown)
    if source.name == 'espn' and 'event_filter' in data:
        from ..scrapers.espn import clean_event_filter
        try:
            current['event_filter'] = clean_event_filter(data['event_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    if source.name == 'b1g_plus' and 'event_filter' in data:
        from ..scrapers.b1g_plus import clean_event_filter
        try:
            current['event_filter'] = clean_event_filter(data['event_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    if source.name == 'peacock' and 'event_filter' in data:
        from ..scrapers.peacock import clean_event_filter
        try:
            current['event_filter'] = clean_event_filter(data['event_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    if source.name == 'gray_local' and 'station_filter' in data:
        from ..scrapers.gray_local import clean_station_filter
        try:
            current['station_filter'] = clean_station_filter(data['station_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    if source.name == 'nsn' and 'event_filter' in data:
        from ..scrapers.nsn import clean_event_filter
        try:
            current['event_filter'] = clean_event_filter(data['event_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    if source.name == 'amazon_sports' and 'event_filter' in data:
        from ..scrapers.amazon_sports import clean_event_filter
        try:
            current['event_filter'] = clean_event_filter(data['event_filter'])
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 422
    # If login credentials changed, purge any cached auth state so the next run
    # is forced through a fresh login. Otherwise scrapers that cache auth in
    # config keep authenticating as the *old* account — the new credentials are
    # never exercised until the stale token/cookie finally fails:
    #   Fubo   — access_token/refresh_token/token_time (refresh valid ~1 year)
    #   Frndly — session_id/login_time
    #   Amazon — cookie_header (session cookies) + browser_storage_state
    # Pluto fetches session tokens live and Tubi caches its bearer in-memory, so
    # those self-heal with no cached state to clear. Stable per-install
    # identifiers (device_id, freecast client_id) are NOT account-bound and are
    # left untouched. An auth key the user explicitly set in this same save
    # (e.g. a freshly pasted Amazon cookie_header) is preserved.
    # secret_keys (schema-derived, computed above) is unioned in here so any
    # scraper's field marked secret=True is automatically watched for changes
    # — a hardcoded list would silently miss a future credential field.
    _CRED_IDENTITY_KEYS = {'username', 'email', 'amazon_email'}
    _CRED_KEYS   = _CRED_IDENTITY_KEYS | secret_keys
    # Sling's username/password only autofill the interactive browser sign-in
    # form (see sling.py ConfigField help text) — the live session lives in
    # the oauth_token/etc AUTH_STATE fields below, decoupled from these two.
    # Editing them shouldn't purge a working session or force a rescrape.
    if source.name == 'sling':
        _CRED_KEYS = _CRED_KEYS - {'username', 'password'}
    # FOX One's own-login fields are handled by its own block below, which
    # knows whether they're actually in use.
    if source.name == 'fox_one':
        _CRED_KEYS = _CRED_KEYS - {'mvpd_username', 'mvpd_password'}
    # DirecTV signed in with a code doesn't run on the email/password — they're
    # only its fallback — so saving or editing them must not purge that session.
    if source.name == 'directv' and old.get('auth_method') == 'device_code':
        _CRED_KEYS = _CRED_KEYS - {'username', 'password'}
    _AUTH_STATE  = ('access_token', 'refresh_token', 'token_time',
                    'bearer_token', 'activation_token', 'token_captured_at',
                    'client_context', 'cookies', 'identity_cookie',
                    'identity_cookie_expires_at', 'auth_method',
                    'session_id', 'login_time',
                    'cookie_header', 'browser_storage_state',
                    'browser_auth_token',
                    'oauth_token', 'oauth_token_secret', 'oauth_token_time',
                    'subscriber_id', 'account_status', 'legacy_subs', 'user_subs',
                    'user_dma', 'user_offset', 'user_zip')

    def _norm_cred(key: str, val) -> str:
        # Whitespace from autofill/paste shouldn't read as a credential change
        # for any field. Case only gets folded for identity fields (username/
        # email) — a secret's case always matters, so folding it there would
        # mask a real credential change and skip the auth-state purge below.
        s = str(val or '').strip()
        return s if key in secret_keys else s.casefold()

    creds_changed = any(
        f.key in _CRED_KEYS and _norm_cred(f.key, old.get(f.key)) != _norm_cred(f.key, current.get(f.key))
        for f in schema
    )
    def _toggle_enabled(cfg: dict, key: str) -> bool:
        return str(cfg.get(key, '')).strip().lower() in {'1', 'true', 'yes', 'on'}

    # Both toggles change the lineup. Only a subscription-mode change needs
    # the existing auth reset; FAST filtering must preserve the browser login.
    sling_subscription_changed = source.name == 'sling' and (
        _toggle_enabled(old, 'include_subscription_channels') != _toggle_enabled(current, 'include_subscription_channels')
    )
    sling_lineup_changed = source.name == 'sling' and (
        _toggle_enabled(old, 'include_subscription_channels') != _toggle_enabled(current, 'include_subscription_channels')
        or _toggle_enabled(old, 'exclude_fast_channels') != _toggle_enabled(current, 'exclude_fast_channels')
    )
    # DirecTV's FAST-exclusion toggle likewise changes the channel inventory
    # (filters out the 4xxx FAST channel-number range) rather than a playback
    # preference, so it also needs an immediate rescrape below. So does the
    # DirecTV-numbering toggle: it collapses satellite HD/SD pairs at scrape time.
    directv_lineup_changed = source.name == 'directv' and any(
        _toggle_enabled(old, key) != _toggle_enabled(current, key)
        for key in ('exclude_fast_channels', 'use_provider_numbers')
    )
    from ..scrapers.espn import EVENT_SERVICE_CONFIG_KEYS
    espn_event_keys = tuple(EVENT_SERVICE_CONFIG_KEYS.values())
    espn_events_changed = source.name == 'espn' and (
        any(_toggle_enabled(old, key) != _toggle_enabled(current, key) for key in espn_event_keys)
        or _espn_event_filter(old) != _espn_event_filter(current)
    )
    espn_any_events = any(_toggle_enabled(current, key) for key in espn_event_keys)
    amazon_sports_filter_changed = source.name == 'amazon_sports' and (
        _amazon_sports_event_filter(old) != _amazon_sports_event_filter(current))
    peacock_filter_changed = source.name == 'peacock' and (
        _peacock_event_filter(old) != _peacock_event_filter(current))
    b1g_plus_filter_changed = source.name == 'b1g_plus' and (
        _b1g_plus_event_filter(old) != _b1g_plus_event_filter(current))
    nsn_filter_changed = source.name == 'nsn' and (
        _nsn_event_filter(old) != _nsn_event_filter(current))
    gray_stations_changed = source.name == 'gray_local' and (
        (old.get('station_filter') or []) != (current.get('station_filter') or []))
    ncaa_filter_changed = source.name == 'ncaa' and any(
        (old.get(k) or '') != (current.get(k) or '') for k in ('disabled_game_sports', 'disabled_game_divisions'))
    if source.name == 'espn' and espn_any_events and not hasattr(Channel, 'retire_at'):
        return jsonify({'error': 'ESPN events require a FastChannels image rebuild and restart.'}), 503
    if creds_changed or sling_subscription_changed:
        for tk in _AUTH_STATE:
            if data.get(tk) in (None, '', '••••••••'):  # skip values set in this save
                current.pop(tk, None)
    # Spectrum's sign-in is entirely browser-driven (app.tve.browser_login.
    # spectrum), so the auth-state purge above (which only clears DB-side
    # bookkeeping like access_token) doesn't touch the actual risk: a stale
    # session for the OLD account can still be sitting in the isolated
    # Camoufox profile and silently carry over on the next "Sign in to
    # Spectrum" click, without ever showing a real login form for the NEW
    # credentials just saved here. force_fresh_signin makes the next sign-in
    # clear Spectrum/Cox cookies before ever trusting a carried-over session,
    # rather than relying on the account-mismatch guard to catch it
    # reactively (which works, but ends in a slow reject-and-timeout instead
    # of an immediate real login form).
    if source.name == 'spectrum' and creds_changed:
        current['force_fresh_signin'] = True
    # FOX One: switching sign-in method, or changing the separate login while
    # it's in use, means the saved token belongs to a different account —
    # drop it so the next play signs in again. A changed separate login also
    # gets an empty browser profile on its next sign-in, so the old account's
    # remembered session can't carry over.
    if source.name == 'fox_one':
        def _method(cfg):
            method = (cfg.get('signin_method') or '').strip()
            return method if method in ('own', 'direct') else 'shared'
        own_login_changed = any(
            _norm_cred(k, old.get(k)) != _norm_cred(k, current.get(k))
            for k in ('mvpd_provider_id', 'mvpd_username', 'mvpd_password')
        )
        method_changed = _method(old) != _method(current)
        if method_changed or (_method(current) == 'own' and own_login_changed):
            for k in ('access_token', 'access_expires_at', 'access_token_captured_at',
                      'platform_location', 'platform_location_cached_at',
                      'signin_error', 'signin_error_at'):
                current.pop(k, None)
            if _method(current) == 'own':
                current['reset_browser_profile'] = True
    # Turning off PBS's curated station set drops those stations from the next
    # scrape's fetch_channels() result, but the normal reconcile path only marks
    # missed channels — it waits out a miss-threshold grace period before deleting,
    # so nothing visibly changes for hours. That grace period exists to protect
    # against a transient scrape failure, not an explicit "stop using this list"
    # config change, so purge immediately here instead — computed entirely from
    # config (no live PBS API calls, so no risk of a transient lookup failure
    # deleting real data). Only clear (non-DRM) channels are affected; DRM feeds
    # are never covered by the curated list.
    pbs_deleted = 0
    if source.name == 'pbs':
        def _pbs_truthy(v):
            return str(v or '').strip().lower() in {'1', 'true', 'yes', 'on'}
        old_curated = _pbs_truthy(old.get('include_preconfigured', True))
        new_curated = _pbs_truthy(current.get('include_preconfigured', True))
        if old_curated and not new_curated:
            from ..scrapers.pbs import _DEFAULT_STATIONS
            manual_station_ids = {
                entry.split(':', 1)[0].strip()
                for entry in re.split(r'[\s,]+', str(current.get('manual_feeds') or ''))
                if entry.strip()
            }
            curated_ids = set(_DEFAULT_STATIONS) - manual_station_ids
            if curated_ids:
                for ch in Channel.query.filter(Channel.source_id == source.id, Channel.stream_type != 'dash').all():
                    if (ch.source_channel_id or '').split(':', 1)[0] in curated_ids:
                        db.session.delete(ch)
                        pbs_deleted += 1

    event_deleted = 0
    if espn_events_changed and not espn_any_events:
        from ..models import FeedChannelNumber
        from ..chnum import delete_channel_rows
        for ch in source.channels.filter(Channel.source_channel_id.like('airing:%')).all():
            FeedChannelNumber.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
            delete_channel_rows([ch.id])
            db.session.delete(ch)
            event_deleted += 1
    # NFL, MLB and CBS Sports game channels: turning them off removes them now.
    game_toggle, game_prefix = {'nfl': ('include_games', 'game:'),
                                'mlb': ('include_games', 'game:'),
                                'cbs_sports': ('include_events', 'event:')}.get(source.name, (None, None))
    games_changed = bool(game_toggle) and (
        _toggle_enabled(old, game_toggle) != _toggle_enabled(current, game_toggle))
    if games_changed and not _toggle_enabled(current, game_toggle):
        from ..models import FeedChannelNumber
        from ..chnum import delete_channel_rows
        for ch in source.channels.filter(Channel.source_channel_id.like(f'{game_prefix}%')).all():
            FeedChannelNumber.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
            delete_channel_rows([ch.id])
            db.session.delete(ch)
            event_deleted += 1

    # Free Networks / Free Events: an unticked network's channels go now, not
    # after the reconcile grace period or the next scrape (same reasoning as PBS
    # above); ticking one on queues a full scrape below to bring its channels in.
    networks_reenabled = False
    if source.name in ('free_networks', 'free_events'):
        from ..models import FeedChannelNumber
        from ..chnum import delete_channel_rows
        if source.name == 'free_events':
            from ..scrapers.free_events import FreeEventsScraper as _NetScraper
        else:
            from ..scrapers.free_networks import FreeNetworksScraper as _NetScraper
        old_off = _NetScraper.disabled_networks(old)
        new_off = _NetScraper.disabled_networks(current)
        networks_reenabled = bool(old_off - new_off)
        for key in new_off - old_off:
            # startswith, not LIKE: "_" in a key (hudl_wjob) is a LIKE wildcard.
            for ch in source.channels.filter(
                    Channel.source_channel_id.startswith(f'{key}.', autoescape=True)).all():
                FeedChannelNumber.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
                delete_channel_rows([ch.id])
                db.session.delete(ch)
                event_deleted += 1

    # Gray Local News: deselecting stations is a deliberate "stop using these",
    # so drop the removed stations' channels now instead of waiting out the
    # reconcile miss-threshold / orphan grace (same reasoning as PBS and Free
    # Networks above). Doing it here also keeps a large deselect from reaching
    # the scrape as a sudden channel drop, which the suspicious-collapse guard
    # would read as an upstream glitch — preserving the old rows active and
    # setting source.last_error, so the stations never actually leave. The
    # always-on shared channels (InvestigateTV / Local News Live) are matched
    # by their call signs and never touched; each station channel stores its
    # station label as its description, so match removed stations on that to
    # leave the kept stations' channels (and their assigned numbers) alone.
    gray_deleted = 0
    if source.name == 'gray_local' and gray_stations_changed:
        from ..models import FeedChannelNumber
        from ..chnum import delete_channel_rows
        from ..scrapers.gray_local import SHARED, clean_station_filter, station_label
        try:
            old_sites = set(clean_station_filter(old.get('station_filter')))
        except ValueError:
            old_sites = set()
        removed_sites = old_sites - set(current.get('station_filter') or [])
        if removed_sites:
            removed_labels = [station_label(s) for s in removed_sites]
            for ch in source.channels.filter(
                    Channel.source_channel_id.notin_(list(SHARED)),
                    Channel.description.in_(removed_labels)).all():
                FeedChannelNumber.query.filter_by(channel_id=ch.id).delete(synchronize_session=False)
                delete_channel_rows([ch.id])
                db.session.delete(ch)
                gray_deleted += 1

    source.config = current
    auto_enabled = False
    if (
        scraper_cls
        and source.name in {'pluto', 'localnow'}
        and not source.is_enabled
        and is_source_config_complete(source.name, scraper_cls, current)
    ):
        source.is_enabled = True
        auto_enabled = True
    db.session.commit()
    if pbs_deleted or event_deleted or gray_deleted:
        _invalidate_and_refresh_xml()
    full_scrape_queued = False
    if source.name == 'sling' and (creds_changed or sling_lineup_changed) and source.is_enabled:
        # Credentials and the subscription/FAST-exclusion toggles can add/remove
        # channels. A normal scheduled scrape may be EPG-only for other sources,
        # so make this refresh deterministic and immediate after the config commit.
        trigger_scrape(source.name, force_full=True)
        full_scrape_queued = True
    elif source.name == 'directv' and directv_lineup_changed and source.is_enabled:
        # Same rationale as Sling above — the FAST-exclusion and numbering
        # toggles change which channels come back from fetch_channels().
        trigger_scrape(source.name, force_full=True)
        full_scrape_queued = True
    elif espn_events_changed and source.is_enabled and espn_any_events:
        trigger_scrape('espn', force_full=True)
        full_scrape_queued = True
    elif amazon_sports_filter_changed and source.is_enabled:
        trigger_scrape('amazon_sports', force_full=True)
        full_scrape_queued = True
    elif peacock_filter_changed and source.is_enabled:
        trigger_scrape('peacock', force_full=True)
        full_scrape_queued = True
    elif b1g_plus_filter_changed and source.is_enabled:
        trigger_scrape('b1g_plus', force_full=True)
        full_scrape_queued = True
    elif nsn_filter_changed and source.is_enabled:
        trigger_scrape('nsn', force_full=True)
        full_scrape_queued = True
    elif gray_stations_changed and source.is_enabled:
        trigger_scrape('gray_local', force_full=True)
        full_scrape_queued = True
    elif ncaa_filter_changed and source.is_enabled:
        trigger_scrape('ncaa', force_full=True)
        full_scrape_queued = True
    elif networks_reenabled and source.is_enabled:
        trigger_scrape(source.name, force_full=True)
        full_scrape_queued = True
    elif games_changed and source.is_enabled and _toggle_enabled(current, game_toggle):
        trigger_scrape(source.name, force_full=True)
        full_scrape_queued = True
    elif source.name == 'pbs' and old != current and source.is_enabled:
        # Any PBS config change (curated toggle, ZIP codes, or hand-editing
        # manual_feeds directly) can change the channel set — same immediate-
        # refresh rationale as Sling above, rather than waiting up to
        # scrape_interval (360min) for the next scheduled scrape.
        trigger_scrape('pbs', force_full=True)
        full_scrape_queued = True
    config_complete = bool(scraper_cls and is_source_config_complete(source.name, scraper_cls, current))
    config_status = (
        'configured'
        if config_complete else
        ('required' if scraper_cls and getattr(scraper_cls, 'config_required', False) else 'optional')
    )
    return jsonify({
        'status': 'saved',
        'source': source.name,
        'is_enabled': source.is_enabled,
        'auto_enabled': auto_enabled,
        'full_scrape_queued': full_scrape_queued,
        'deleted_channels': pbs_deleted + event_deleted + gray_deleted,
        'config_complete': config_complete,
        'config_status': config_status,
    })


# ── PBS Station & Feed Finder ───────────────────────────────────────────────
# Lets the admin search PBS stations by ZIP and hand-pick individual feeds —
# clear or DRM (Widevine) — that aren't already covered by the curated station
# list / ZIP codes config. DRM feeds play only via the PrismCast bridge.
# Manages the `manual_feeds` config list ("station_id:profile" pairs).

@sources_bp.route('/sources/<int:source_id>/pbs-station-search')
def pbs_station_search(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'pbs':
        return jsonify({'error': 'not a pbs source'}), 400
    zip_code = (request.args.get('zip') or '').strip()
    from ..scrapers.pbs import PBSScraper
    scraper = PBSScraper(config=source.config or {})
    try:
        stations = scraper.search_stations(zip_code)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    except Exception as e:
        logger.warning('[pbs-station-search] lookup failed for zip=%s: %s', zip_code, e)
        return jsonify({'error': f'PBS lookup failed: {e}'}), 502
    return jsonify({'stations': stations})


def _pbs_manual_feed_list(cfg: dict) -> list[dict]:
    """Combines manual_feeds (the scraper's source of truth, "station_id:profile"
    pairs) with the display-only manual_feed_station_names lookup, falling back to
    the raw station id for entries added before name-tracking existed."""
    from ..scrapers.pbs import PBSScraper
    station_names = cfg.get('manual_feed_station_names') or {}
    entries = []
    for raw in re.split(r'[\s,]+', str(cfg.get('manual_feeds') or '')):
        raw = raw.strip()
        if not raw:
            continue
        station_id, _, profile = raw.partition(':')
        if not station_id or not profile:
            continue
        entries.append({
            'station_id': station_id,
            'profile': profile,
            'label': PBSScraper._profile_label_for(profile),
            'station_name': station_names.get(station_id) or station_id,
        })
    return entries


@sources_bp.route('/sources/<int:source_id>/pbs-manual-feeds')
def pbs_manual_feeds(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'pbs':
        return jsonify({'error': 'not a pbs source'}), 400
    return jsonify({'feeds': _pbs_manual_feed_list(source.config or {})})


@sources_bp.route('/sources/<int:source_id>/pbs-add-manual-feed', methods=['POST'])
def pbs_add_manual_feed(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'pbs':
        return jsonify({'error': 'not a pbs source'}), 400
    from ..scrapers.pbs import PBSScraper, _NATIONAL_SECONDARY_PROFILES
    data = request.get_json() or {}
    station_id = (data.get('station_id') or '').strip()
    profile = (data.get('profile') or '').strip()
    if not PBSScraper._valid_station_id(station_id) or not profile:
        return jsonify({'error': 'invalid station_id or profile'}), 400
    display_name = (data.get('name') or '').strip()
    callsign = (data.get('callsign') or '').strip()
    if callsign and callsign not in display_name:
        display_name = f'{display_name} ({callsign})' if display_name else callsign

    # Create/FNX/NHK/World are the same national feed regardless of which station's
    # page you found them on — the scraper dedupes them across stations (first one
    # scraped wins), so adding a second station's copy is a silent no-op rather than
    # a distinct channel. Warn rather than let the "Added" response imply otherwise.
    warning = None
    if profile in _NATIONAL_SECONDARY_PROFILES:
        existing_national = Channel.query.filter(
            Channel.source_id == source.id,
            Channel.source_channel_id.like(f'%:{profile}:%'),
            db.not_(Channel.source_channel_id.like(f'{station_id}:%')),
        ).first()
        if existing_national:
            warning = (
                f"{PBSScraper._profile_label_for(profile)} is a shared national feed — "
                f"{existing_national.name} already provides it, so this station's copy "
                f"won't create an additional channel."
            )

    cfg = dict(source.config or {})
    existing = [s.strip() for s in re.split(r'[\s,]+', str(cfg.get('manual_feeds') or '')) if s.strip()]
    key = f'{station_id}:{profile}'
    is_new = key not in existing
    if is_new:
        existing.append(key)
    names = dict(cfg.get('manual_feed_station_names') or {})
    if display_name:
        names[station_id] = display_name
    cfg['manual_feeds'] = ', '.join(existing)
    cfg['manual_feed_station_names'] = names
    source.config = cfg
    db.session.commit()
    # The feed won't exist until the scraper actually runs — without this, it
    # wouldn't appear until the next scheduled scrape (scrape_interval=360min).
    # Same immediate-refresh rationale as Sling's config save (credentials/lineup
    # changes that add channels trigger a forced full scrape rather than making
    # the user find "Run now" themselves).
    scrape_queued = False
    if is_new and source.is_enabled:
        trigger_scrape('pbs', force_full=True)
        scrape_queued = True
    return jsonify({
        'status': 'ok', 'feeds': _pbs_manual_feed_list(cfg),
        'scrape_queued': scrape_queued, 'warning': warning,
    })


@sources_bp.route('/sources/<int:source_id>/pbs-remove-manual-feed', methods=['POST'])
def pbs_remove_manual_feed(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'pbs':
        return jsonify({'error': 'not a pbs source'}), 400
    from ..scrapers.pbs import PBSScraper
    data = request.get_json() or {}
    station_id = (data.get('station_id') or '').strip()
    profile = (data.get('profile') or '').strip()
    # station_id/profile feed the LIKE pattern below that deletes channels;
    # validate station_id as a UUID (can't contain % or _) and reject LIKE
    # wildcard characters in profile so a bad/malicious value can't broaden
    # the delete beyond the one feed being removed.
    if not PBSScraper._valid_station_id(station_id) or not profile or '%' in profile or '_' in profile:
        return jsonify({'error': 'invalid station_id or profile'}), 400
    key = f'{station_id}:{profile}'

    cfg = dict(source.config or {})
    existing = [s.strip() for s in re.split(r'[\s,]+', str(cfg.get('manual_feeds') or '')) if s.strip()]
    existing = [s for s in existing if s != key]
    cfg['manual_feeds'] = ', '.join(existing)
    if not any(s.startswith(f'{station_id}:') for s in existing):
        names = dict(cfg.get('manual_feed_station_names') or {})
        names.pop(station_id, None)
        cfg['manual_feed_station_names'] = names
    source.config = cfg

    # The scraper won't emit this feed on the next scrape once it's out of
    # manual_feeds, but that scrape may be hours away (scrape_interval) and the
    # reconcile miss-threshold would otherwise leave the stale row active in the
    # meantime. Delete it immediately, same as removing/disabling a source deletes
    # its channels — cascades to programs (ORM) and feed_channel_numbers (DB
    # ondelete=CASCADE). Filters on the exact profile so sibling feeds from the
    # same station (e.g. keeping Main while removing PBS KIDS) are untouched.
    deleted = 0
    if station_id and profile:
        orphans = Channel.query.filter(
            Channel.source_id == source.id,
            Channel.source_channel_id.like(f'{station_id}:{profile}:%'),
        ).all()
        for ch in orphans:
            db.session.delete(ch)
            deleted += 1

    db.session.commit()
    if deleted:
        _invalidate_and_refresh_xml()
    return jsonify({'status': 'ok', 'feeds': _pbs_manual_feed_list(cfg), 'deleted_channels': deleted})


# ── Sling interactive browser login ─────────────────────────────────────────
# A real, human-operated sign-in: a Camoufox (anti-detect Firefox) tab loads
# sling.com in the sign-in (maintenance) RQ worker, auto-fills the saved credentials, and the
# admin UI streams periodic screenshots of it and forwards the admin's own
# clicks/keystrokes back — so a real person solves the real hCaptcha
# challenge. The job captures the OAuth token from the auth-callback URL (or
# localStorage as a fallback) once sign-in succeeds and saves it. State is
# relayed through Redis (not held in this process) since screenshot/input
# requests can land on a different gunicorn worker than started the job.

@sources_bp.route('/sources/<int:source_id>/sling-browser-login/start', methods=['POST'])
def sling_browser_login_start(source_id):
    from .tasks import trigger_sling_browser_login

    source = Source.query.get_or_404(source_id)
    if source.name != 'sling':
        return jsonify({'error': 'not a sling source'}), 400
    started = trigger_sling_browser_login()
    return jsonify({'status': 'started' if started else 'already_running'})


@sources_bp.route('/sources/<int:source_id>/sling-browser-login/state')
def sling_browser_login_state(source_id):
    import base64
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    if source.name != 'sling':
        return jsonify({'error': 'not a sling source'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='sling-browser-login')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('sling:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('sling:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    return jsonify(result)


@sources_bp.route('/sources/<int:source_id>/sling-browser-login/input', methods=['POST'])
def sling_browser_login_input(source_id):
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    if source.name != 'sling':
        return jsonify({'error': 'not a sling source'}), 400
    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('sling:browser-login:input', json.dumps(payload))
    r.expire('sling:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@sources_bp.route('/sources/<int:source_id>/sling-browser-login/stop', methods=['POST'])
def sling_browser_login_stop(source_id):
    from .tasks import stop_sling_browser_login

    source = Source.query.get_or_404(source_id)
    if source.name != 'sling':
        return jsonify({'error': 'not a sling source'}), 400
    stop_sling_browser_login()
    return jsonify({'status': 'stopping'})


# ── Spectrum interactive browser sign-in ────────────────────────────────────
# Same shape as Sling's above: a Camoufox tab drives id.spectrum.net's real
# login page and the admin UI streams screenshots / forwards clicks+keystrokes
# so a human solves the real reCAPTCHA and types credentials directly into the
# live page. See app.tve.browser_login.spectrum.run_spectrum_signin's
# docstring for the recaptcha/ThreatMetrix gate this exists to get past.

@sources_bp.route('/sources/<int:source_id>/spectrum-browser-login/start', methods=['POST'])
def spectrum_browser_login_start(source_id):
    from .tasks import trigger_spectrum_signin

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400
    started = trigger_spectrum_signin()
    if not started:
        # The person is now watching whatever sign-in is running, including
        # an unattended re-login — see SPECTRUM_SIGNIN_ATTENDED_KEY.
        import redis as _redis
        try:
            r = _redis.from_url(current_app.config['REDIS_URL'])
            r.setex('spectrum:browser-login:attended', 630, '1')
        except Exception as exc:
            logger.warning('[spectrum-auth] could not mark the running sign-in attended: %s', exc)
    return jsonify({'status': 'started' if started else 'already_running'})


@sources_bp.route('/sources/<int:source_id>/spectrum-browser-login/state')
def spectrum_browser_login_state(source_id):
    import base64
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='spectrum-signin')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('spectrum:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('spectrum:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    return jsonify(result)


@sources_bp.route('/sources/<int:source_id>/spectrum-browser-login/input', methods=['POST'])
def spectrum_browser_login_input(source_id):
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400
    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('spectrum:browser-login:input', json.dumps(payload))
    r.expire('spectrum:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@sources_bp.route('/sources/<int:source_id>/spectrum-browser-login/stop', methods=['POST'])
def spectrum_browser_login_stop(source_id):
    from .tasks import stop_spectrum_signin

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400
    stop_spectrum_signin()
    return jsonify({'status': 'stopping'})


@sources_bp.route('/sources/<int:source_id>/spectrum-auth', methods=['DELETE'])
def clear_spectrum_auth(source_id):
    """Forget everything Spectrum sign-in captured — tokens, device id, and the
    opportunistically-harvested cox.com cookie jar — AND the saved
    username/password, which only feed the browser sign-in's autofill; they
    have to be re-entered (or typed into the relayed browser) afterwards.
    The only config kept is foreign_cookies_scrubbed (a fact about the
    browser profile, not the session — see below).

    Sets force_fresh_signin on the (otherwise emptied) config rather than
    leaving it truly blank: this route only clears DB-side bookkeeping
    synchronously, but a stale session for the old account can still be
    sitting in the isolated Camoufox profile (/data/browser_profiles/spectrum,
    added 2026-09-22 — before that it was the profile every MVPD login shared,
    which is why this route used to leave it untouched entirely: no safe way
    to clear just Spectrum's part of a shared profile from here). The flag
    makes the NEXT "Sign in to Spectrum" click clear those cookies for real
    before ever trusting a carried-over session, so this button actually
    delivers what its confirm dialog promises — a real fresh sign-in next
    time — rather than only resetting bookkeeping the browser's own saved
    session would silently paper over."""
    import redis as _redis

    from .tasks import _job_already_active, get_signin_queue, stop_spectrum_signin

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400

    # A sign-in still running (an unattended re-login, say) would save its
    # tokens back into the config cleared below. Stopping kills the shared
    # MVPD browser, so only when Spectrum's own job is the one running.
    try:
        if _job_already_active(get_signin_queue(), 'spectrum-signin'):
            stop_spectrum_signin()
    except Exception as exc:
        logger.warning('[spectrum-auth] could not check for a running sign-in: %s', exc)
    cfg = {'force_fresh_signin': True}
    # About the browser profile, not the session: its one-time foreign-cookie
    # and recaptcha.net storage scrub stays done, or every clear reruns it
    # (and wipes reCAPTCHA's history in the profile for nothing).
    if (source.config or {}).get('foreign_cookies_scrubbed'):
        cfg['foreign_cookies_scrubbed'] = True
    source.config = cfg
    db.session.commit()

    try:
        r = _redis.from_url(current_app.config['REDIS_URL'])
        r.delete(
            'spectrum:browser-login:status', 'spectrum:browser-login:screenshot',
            'spectrum:browser-login:input', 'spectrum:browser-login:hint',
        )
    except Exception as exc:
        logger.warning('[spectrum-auth] unable to clear Redis state for source_id=%s: %s',
                       source_id, exc)

    logger.info('[spectrum-auth] cleared saved session for source_id=%s', source_id)
    return jsonify({'status': 'cleared'})


@sources_bp.route('/sources/<int:source_id>/spectrum-renew', methods=['POST'])
def spectrum_renew_session(source_id):
    """Renew the saved session from its device verifier now, with no browser
    (SpectrumScraper._renew_with_device_verifier) — the same renewal the
    watchdog runs near the refresh ceiling or after a rejected refresh,
    without waiting for either."""
    from app.config_store import persist_source_config_updates
    from app.scrapers.spectrum import SpectrumScraper

    source = Source.query.get_or_404(source_id)
    if source.name != 'spectrum':
        return jsonify({'error': 'not a spectrum source'}), 400
    cfg = dict(source.config or {})
    if not cfg.get('device_verifier') or not cfg.get('client_device_id'):
        return jsonify({'error': 'No saved device verifier — use "Sign in to Spectrum" first.'}), 400
    scraper = SpectrumScraper(config=cfg)
    ok = scraper._renew_with_device_verifier(ignore_cooldown=True)
    if scraper._pending_config_updates:
        persist_source_config_updates(source.id, scraper._pending_config_updates)
    if ok:
        return jsonify({'status': 'renewed', 'expires_at': scraper.config.get('token_expires_at'),
                        'refresh_ceiling_at': scraper.config.get('refresh_ceiling_at')})
    if not scraper._pending_config_updates:
        return jsonify({'error': 'A renewal just ran — try again in a minute.'}), 409
    reason = str(scraper.config.get('auto_relogin_last_error') or '').split(': ', 1)[-1]
    return jsonify({'error': f'Spectrum refused the renewal ({reason}). Use "Sign in to Spectrum" instead.'}), 502


# ── FOX One sign-in ─────────────────────────────────────────────────────────
# Runs the same browser-assisted TV-provider sign-in the TVE settings page
# uses (app.tve.browser_login.foxone), with the same job lock and redis
# status keys — so /state, /input and /stop are the TVE page's own views.

def _fox_one_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'fox_one':
        return None, (jsonify({'error': 'not a FOX One source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/fox-one-browser-login/start', methods=['POST'])
def fox_one_browser_login_start(source_id):
    from ..scrapers.fox_one import FoxOneScraper
    from ..tve.providers import unsupported_network_reason
    from .tasks import trigger_foxone_browser_login

    source, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    scraper = FoxOneScraper(config=dict(source.config or {}))
    login = scraper._mvpd_login()
    if not login:
        if scraper._signin_method() == 'own':
            return jsonify({'error': 'Choose a TV provider for FOX One\'s separate login and save first.'}), 400
        return jsonify({'error': 'Set up your TV provider under Settings > TV Everywhere first, '
                                 'or give FOX One a separate login.'}), 400
    reason = unsupported_network_reason('foxone', login.mso_id)
    if reason:
        return jsonify({'error': reason}), 400
    started = trigger_foxone_browser_login()
    return jsonify({'status': 'started' if started else 'already_running'})


@sources_bp.route('/sources/<int:source_id>/fox-one-browser-login/state')
def fox_one_browser_login_state(source_id):
    from .api_tve import mvpd_browser_login_state

    _, err = _fox_one_source_or_400(source_id)
    return err or mvpd_browser_login_state()


@sources_bp.route('/sources/<int:source_id>/fox-one-browser-login/input', methods=['POST'])
def fox_one_browser_login_input(source_id):
    from .api_tve import mvpd_browser_login_input

    _, err = _fox_one_source_or_400(source_id)
    return err or mvpd_browser_login_input()


@sources_bp.route('/sources/<int:source_id>/fox-one-browser-login/stop', methods=['POST'])
def fox_one_browser_login_stop(source_id):
    from .api_tve import mvpd_browser_login_stop

    _, err = _fox_one_source_or_400(source_id)
    return err or mvpd_browser_login_stop()


# Phone-link sign-in for FOX One: the provider login happens on the user's
# own device (app/tve/link_login.py). Status/stop are the TVE link-login ones.

@sources_bp.route('/sources/<int:source_id>/fox-one-link-login/start', methods=['POST'])
def fox_one_link_login_start(source_id):
    import uuid
    import redis as _redis
    from ..scrapers.fox_one import FoxOneScraper
    from ..tve.link_login import STATUS_KEY, job_timeout
    from ..tve.providers import unsupported_network_reason
    from .tasks import get_signin_queue

    source, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    scraper = FoxOneScraper(config=dict(source.config or {}))
    login = scraper._mvpd_login()
    if not login:
        if scraper._signin_method() == 'own':
            return jsonify({'error': 'Choose a TV provider for FOX One\'s separate login and save first.'}), 400
        return jsonify({'error': 'Set up your TV provider under Settings > TV Everywhere first, '
                                 'or give FOX One a separate login.'}), 400
    reason = unsupported_network_reason('foxone', login.mso_id)
    if reason:
        return jsonify({'error': reason}), 400
    run_id = uuid.uuid4().hex
    status = {'run_id': run_id, 'family': 'foxone', 'requestor_id': None, 'mso_id': login.mso_id,
              'state': 'starting', 'message': 'Getting a sign-in link…', 'steps': []}
    _redis.from_url(current_app.config['REDIS_URL']).setex(STATUS_KEY, 900, json.dumps(status))
    get_signin_queue().enqueue('app.tve.link_login.run_link_login', 'foxone', None, login.mso_id, run_id,
                             job_timeout=job_timeout('foxone', login.mso_id))
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/fox-one-link-login/state')
def fox_one_link_login_state(source_id):
    from .api_tve import tve_link_login_state

    _, err = _fox_one_source_or_400(source_id)
    return err or tve_link_login_state()


@sources_bp.route('/sources/<int:source_id>/fox-one-link-login/stop', methods=['POST'])
def fox_one_link_login_stop(source_id):
    from .api_tve import tve_link_login_stop

    _, err = _fox_one_source_or_400(source_id)
    return err or tve_link_login_stop()


@sources_bp.route('/sources/<int:source_id>/fox-one-auth', methods=['DELETE'])
def clear_fox_one_auth(source_id):
    """Forget FOX One's saved sign-in (tokens, device id, cached location)
    but keep its settings — sign-in method, separate login, home ZIP. A
    separate login's browser profile is emptied on the next sign-in; the
    shared TVE profile is left alone, since other networks use it."""
    source, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    for k in ('access_token', 'access_expires_at', 'access_token_captured_at', 'refresh_token',
              'platform_location', 'platform_location_cached_at', 'device_id',
              'signin_error', 'signin_error_at'):
        cfg.pop(k, None)
    if (cfg.get('signin_method') or '').strip() == 'own':
        cfg['reset_browser_profile'] = True
    source.config = cfg
    db.session.commit()
    logger.info('[fox-one-auth] cleared saved sign-in for source_id=%s', source_id)
    return jsonify({'status': 'cleared'})


# TV-code sign-in for a direct FOX One subscription: the user enters the code
# at go.fox.com; a sign-in queue job waits — see app.scrapers.fox_one.

@sources_bp.route('/sources/<int:source_id>/fox-one-direct-link/start', methods=['POST'])
def fox_one_direct_link_start(source_id):
    import redis as _redis
    import requests as _requests
    from ..scrapers.fox_one import LINK_STATUS_KEY, link_status, start_link
    from ..tve.adobe_pass import TVEAuthError
    from .tasks import get_signin_queue

    _, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    try:
        ctx = start_link()
    except (TVEAuthError, _requests.RequestException, ValueError) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.fox_one.run_link', ctx, job_timeout=660)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/fox-one-direct-link/state')
def fox_one_direct_link_state(source_id):
    import redis as _redis
    from ..scrapers.fox_one import LINK_STATUS_KEY

    _, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.fox_one.run_link'))


@sources_bp.route('/sources/<int:source_id>/fox-one-direct-link/stop', methods=['POST'])
def fox_one_direct_link_stop(source_id):
    import redis as _redis
    from ..scrapers.fox_one import LINK_STATUS_KEY

    _, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/fox-one-direct-auth/<kind>', methods=['DELETE'])
def clear_fox_one_direct_auth(source_id, kind):
    from ..config_store import persist_source_cache_updates
    from ..scrapers.fox_one import DIRECT_CACHE_KEY

    source, err = _fox_one_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    for key in ('direct_signed_in_at', 'direct_email', 'platform_location',
                'platform_location_cached_at', 'signin_error', 'signin_error_at'):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    persist_source_cache_updates(source.id, {DIRECT_CACHE_KEY: None, 'entitlements': None})
    return jsonify({'status': 'cleared'})


# ── REELZ TV-provider link (mint without the captcha) ───────────────────────────
# Mints the hidden REELZ+ LINK account through Katapy's app API — no reCAPTCHA,
# no copy-paste of a token URL — then shows the user the activate page/code and
# waits for them to finish their own TV-provider sign-in there. Entitlement is
# judged by the live page (ReelzTVEScraper.has_live_access), never the app API.

# Give the poll job a little over its own wait window before RQ reaps it.
_LINK_POLL_JOB_TIMEOUT = 15 * 60 + 120


def _reelz_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'reelz_tve':
        return None, (jsonify({'error': 'not a REELZ source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/reelz-link/start', methods=['POST'])
def reelz_link_start(source_id):
    import uuid
    import redis as _redis
    from ..scrapers._reelz_katapy import KatapyError
    from ..scrapers.reelz_tve import (ACTIVATE_PAGE, LINK_STATUS_KEY, ReelzTVEScraper,
                                      link_status, run_link)
    from .tasks import get_signin_queue

    source, err = _reelz_source_or_400(source_id)
    if err:
        return err

    scraper = ReelzTVEScraper(config=dict(source.config or {}))
    try:
        out = scraper.mint_link_account()
    except KatapyError as exc:
        return jsonify({'error': str(exc)}), 502

    # mint_link_account mutates the scraper's config in memory; persist those
    # keys to the source (this runs outside the scrape worker that would flush).
    cfg = dict(source.config or {})
    cfg.update(out['config'])
    for key in ('signin_error', 'signin_error_at'):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()

    # The provider link is bound to the device (katapy_device), so a re-setup on
    # an already-linked device is live at once — report success instead of a code
    # the user can't use. check_access may adopt a rotated token; persist it.
    if scraper.check_access():
        cfg = dict(source.config or {})
        cfg.update(scraper._pending_config_updates)
        cfg['linked_at'] = int(_time.time())
        source.config = cfg
        db.session.commit()
        return jsonify({'state': 'success', 'message': 'Already linked — REELZ is ready.'})

    ctx = {'run_id': uuid.uuid4().hex, 'token': out['config']['session_link'],
           'activate_url': out['activate_url'], 'activation_code': out['activation_code']}
    status = link_status(ctx, 'waiting',
                         'Open the link and sign in with your TV provider to finish.')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue(run_link, ctx, job_timeout=_LINK_POLL_JOB_TIMEOUT)
    # The shared code-link widget shows `url` + `code`: point it at the plain
    # activate page, which takes the typed code (so the QR/phone path works).
    return jsonify({**status, 'url': ACTIVATE_PAGE, 'code': out['activation_code']})


@sources_bp.route('/sources/<int:source_id>/reelz-link/state')
def reelz_link_state(source_id):
    import redis as _redis
    from ..scrapers.reelz_tve import LINK_STATUS_KEY

    _, err = _reelz_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(json.loads(raw) if raw else {'state': 'idle'})


@sources_bp.route('/sources/<int:source_id>/reelz-link/stop', methods=['POST'])
def reelz_link_stop(source_id):
    import redis as _redis
    from ..scrapers.reelz_tve import LINK_STATUS_KEY

    _, err = _reelz_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


# ── Amazon auto-login ──────────────────────────────────────────────────────────

@sources_bp.route('/sources/<int:source_id>/amazon-auto-login', methods=['POST'])
def amazon_auto_login(source_id):
    import threading
    from ..scrapers.amazon_auth import run_amazon_auth

    source = Source.query.get_or_404(source_id)
    if source.name != 'amazon_prime_free':
        return jsonify({'error': 'not an amazon source'}), 400

    cfg = source.config or {}
    email = (cfg.get('amazon_email') or '').strip()
    password = (cfg.get('amazon_password') or '').strip()
    # A blank password means sign in with a code Amazon texts to the phone.
    if not email:
        return jsonify({'error': 'amazon_email must be saved first'}), 400

    redis_url = current_app.config['REDIS_URL']
    storage_state_json = cfg.get('browser_storage_state') or None
    # Read here: the sign-in thread runs without an app context.
    from ..debug_flag import debug_logging_enabled
    debug = debug_logging_enabled()

    t = threading.Thread(
        target=run_amazon_auth,
        args=(redis_url, source_id, email, password, storage_state_json, debug),
        daemon=True,
    )
    t.start()
    return jsonify({'status': 'started'})


@sources_bp.route('/sources/<int:source_id>/amazon-auth', methods=['DELETE'])
def clear_amazon_auth(source_id):
    """Forget Amazon sign-in state but retain the user's saved credentials.

    This is a recovery path for password/account changes and newly enabled MFA.
    Playback envelopes and resolved URLs are tied to the old Amazon session, so
    discard those along with the browser cookies.
    """
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    if source.name != 'amazon_prime_free':
        return jsonify({'error': 'not an amazon source'}), 400

    cfg = dict(source.config or {})
    cfg.pop('cookie_header', None)
    cfg.pop('browser_storage_state', None)
    cfg.pop('signed_in_at', None)
    source.config = cfg
    SourceCache.query.filter(
        SourceCache.source_id == source.id,
        SourceCache.cache_key.in_(('channel_pe', 'stream_url_cache')),
    ).delete(synchronize_session=False)
    db.session.commit()
    # Amazon Sports plays on this account too.
    for name in AMAZON_DRM_SOURCES:
        stream_pin.clear(name)

    # Remove any completed or waiting browser-login state so it cannot be
    # picked up after the user has explicitly cleared the account session.
    try:
        r = _redis.from_url(current_app.config['REDIS_URL'])
        r.delete(
            f'amazon:auth:status:{source_id}',
            f'amazon:auth:otp:{source_id}',
            f'amazon:auth:result:{source_id}',
        )
    except Exception as exc:
        # The database state is already safely cleared; Redis is only
        # short-lived login coordination state.
        logger.warning('[amazon-auth] unable to clear Redis state for source_id=%s: %s',
                       source_id, exc)

    logger.info('[amazon-auth] cleared saved session for source_id=%s', source_id)
    return jsonify({'status': 'cleared'})


@sources_bp.route('/sources/<int:source_id>/philo-login/send-code', methods=['POST'])
def philo_login_send_code(source_id):
    """Step 1 of Philo's passwordless sign-in: email/phone → Philo sends a 6-digit code.

    Stashes the sign-in context (anon cookies + device_ident) in Redis, keyed by
    source, so the verify step can complete the exchange."""
    import redis as _redis
    from ..scrapers.philo import PhiloScraper

    source = Source.query.get_or_404(source_id)
    if source.name != 'philo':
        return jsonify({'error': 'not a philo source'}), 400
    data = request.get_json() or {}
    ident = (data.get('ident') or '').strip()
    if not ident:
        # Fall back to the email saved on the source, if any.
        ident = ((source.config or {}).get('email') or '').strip()
    try:
        ctx = PhiloScraper.request_login_code(ident, voice=bool(data.get('voice')))
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.setex(f'philo:login:ctx:{source_id}', 900, json.dumps(ctx))
    return jsonify({'status': 'sent', 'ident': ident, 'can_resend': ctx.get('can_resend', True)})


@sources_bp.route('/sources/<int:source_id>/philo-login/verify', methods=['POST'])
def philo_login_verify(source_id):
    """Step 2: submit the code → persist the (~1-year) session cookies to the source."""
    import redis as _redis
    from ..scrapers.philo import PhiloScraper

    source = Source.query.get_or_404(source_id)
    if source.name != 'philo':
        return jsonify({'error': 'not a philo source'}), 400
    data = request.get_json() or {}
    code = (data.get('code') or '').strip()
    r = _redis.from_url(current_app.config['REDIS_URL'])
    raw = r.get(f'philo:login:ctx:{source_id}')
    if not raw:
        return jsonify({'error': 'Sign-in session expired — request a new code.'}), 400
    try:
        result = PhiloScraper.verify_login_code(json.loads(raw), code)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    cfg = dict(source.config or {})
    cfg['session_cookies'] = result['session_cookies']
    cfg['session_born'] = _time.time()
    if result.get('user_id'):
        cfg['philo_user_id'] = result['user_id']
    cfg.pop('player_id', None)   # re-mint a player for the new session on next resolve
    source.config = cfg
    db.session.commit()
    r.delete(f'philo:login:ctx:{source_id}')
    config_complete = bool(is_source_config_complete('philo', registry.get('philo'), cfg))
    return jsonify({'status': 'signed_in', 'config_complete': config_complete})


def _viewlift_scraper_cls(source):
    """The ViewLift scraper class for a source, or None (see viewlift_tve.py)."""
    from ..scrapers.viewlift_tve import VIEWLIFT_SOURCES
    return registry.get(source.name) if source.name in VIEWLIFT_SOURCES else None


def _save_viewlift_login(source, cls, login: dict) -> None:
    cfg = dict(source.config or {})
    cfg[f'{cls.key}_account'] = login
    cfg['email'] = login['email']
    source.config = cfg
    db.session.commit()


# /nesn-login/ is the path NESN's panel used before the other ViewLift sites.
@sources_bp.route('/sources/<int:source_id>/viewlift-login/send-code', methods=['POST'])
@sources_bp.route('/sources/<int:source_id>/nesn-login/send-code', methods=['POST'])
def viewlift_login_send_code(source_id):
    """Step 1 of a ViewLift account sign-in (passwordless, like Philo's): the
    site either creates the account from the email alone (signed in at once)
    or emails a code. The TV-provider sign-in is linked to this account."""
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    cls = _viewlift_scraper_cls(source)
    if not cls:
        return jsonify({'error': 'not a ViewLift source'}), 400
    data = request.get_json() or {}
    email = (data.get('email') or '').strip() or ((source.config or {}).get('email') or '').strip()
    try:
        result = cls.begin_account_login(email)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    if result['status'] == 'signed_in':
        _save_viewlift_login(source, cls, result['login'])
        return jsonify({'status': 'signed_in', 'email': email})
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        f'{cls.key}:login:ctx:{source_id}', 900, json.dumps(result['ctx']))
    return jsonify({'status': 'sent', 'email': email})


@sources_bp.route('/sources/<int:source_id>/viewlift-login/verify', methods=['POST'])
@sources_bp.route('/sources/<int:source_id>/nesn-login/verify', methods=['POST'])
def viewlift_login_verify(source_id):
    """Step 2, when the site emailed a code: the code → the account login, kept on the source."""
    import redis as _redis

    source = Source.query.get_or_404(source_id)
    cls = _viewlift_scraper_cls(source)
    if not cls:
        return jsonify({'error': 'not a ViewLift source'}), 400
    code = ((request.get_json() or {}).get('code') or '').strip()
    r = _redis.from_url(current_app.config['REDIS_URL'])
    raw = r.get(f'{cls.key}:login:ctx:{source_id}')
    if not raw:
        return jsonify({'error': 'Sign-in session expired — request a new code.'}), 400
    try:
        login = cls.verify_login_code(json.loads(raw), code)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400
    _save_viewlift_login(source, cls, login)
    r.delete(f'{cls.key}:login:ctx:{source_id}')
    return jsonify({'status': 'signed_in'})


# ── Peacock sign-in (email -> emailed code, no password) ─────────────────────

@sources_bp.route('/sources/<int:source_id>/peacock-login/send-code', methods=['POST'])
def peacock_login_send_code(source_id):
    import redis as _redis
    from ..scrapers.peacock import PeacockScraper, PeacockLoginError

    source = Source.query.get_or_404(source_id)
    if source.name != 'peacock':
        return jsonify({'error': 'not the Peacock source'}), 400
    data = request.get_json() or {}
    email = (data.get('email') or '').strip() or ((source.config or {}).get('email') or '').strip()
    try:
        ctx = PeacockScraper.request_login_code(email)
    except PeacockLoginError as e:
        return jsonify({'error': str(e)}), 400
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        f'peacock:login:ctx:{source_id}', 900, json.dumps(ctx))
    return jsonify({'status': 'sent', 'email': email})


@sources_bp.route('/sources/<int:source_id>/peacock-login/verify', methods=['POST'])
def peacock_login_verify(source_id):
    import redis as _redis
    from ..scrapers.peacock import PeacockScraper, PeacockLoginError

    source = Source.query.get_or_404(source_id)
    if source.name != 'peacock':
        return jsonify({'error': 'not the Peacock source'}), 400
    code = ((request.get_json() or {}).get('code') or '').strip()
    r = _redis.from_url(current_app.config['REDIS_URL'])
    raw = r.get(f'peacock:login:ctx:{source_id}')
    if not raw:
        return jsonify({'error': 'Sign-in session expired — request a new code.'}), 400
    try:
        login = PeacockScraper.verify_login_code(json.loads(raw), code)
    except PeacockLoginError as e:
        return jsonify({'error': str(e)}), 400
    cfg = dict(source.config or {})
    cfg.update(login)
    source.config = cfg
    db.session.commit()
    r.delete(f'peacock:login:ctx:{source_id}')
    return jsonify({'status': 'signed_in'})


# ── MS NOW Membership sign-in (Versant TVE) ───────────────────────────────────
# A sign-in queue job drives ms.now's page — see app.scrapers.versant_msnow.

@sources_bp.route('/sources/<int:source_id>/msnow-login/start', methods=['POST'])
def msnow_login_start(source_id):
    import redis as _redis
    from ..config_store import persist_source_config_updates
    from ..scrapers import versant_msnow

    source = Source.query.get_or_404(source_id)
    if source.name != 'versant_tve':
        return jsonify({'error': 'not the Versant source'}), 400
    if not versant_msnow.configured(source.config or {}):
        return jsonify({'error': 'Add your MS NOW email and password first.'}), 400
    persist_source_config_updates(source.id, {'msnow_signin_error': None})
    status = versant_msnow.login_status('signing-in', 'Starting the MS NOW sign-in…')
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        versant_msnow.STATUS_KEY, versant_msnow.STATUS_TTL, json.dumps(status))
    versant_msnow.enqueue_login(source.id)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/msnow-login/state')
def msnow_login_state(source_id):
    import redis as _redis
    from ..scrapers import versant_msnow

    raw = _redis.from_url(current_app.config['REDIS_URL']).get(versant_msnow.STATUS_KEY)
    return jsonify(json.loads(raw) if raw else {'state': 'idle'})


@sources_bp.route('/sources/<int:source_id>/msnow-login/signout', methods=['POST'])
def msnow_signout(source_id):
    from ..scrapers import versant_msnow

    source = Source.query.get_or_404(source_id)
    if source.name != 'versant_tve':
        return jsonify({'error': 'not the Versant source'}), 400
    versant_msnow.sign_out(source.id)
    return jsonify({'ok': True})


# ── Tennis Channel subscription sign-in (app/scrapers/tennis_site.py) ───────

def _tennis_card_info(source) -> dict:
    """What the Tennis Channel card shows for a subscriber's sign-in."""
    from ..scrapers import tennis_site as td
    cfg = source.config or {}
    email, password = (cfg.get('email') or '').strip(), cfg.get('password') or ''
    saved = (load_source_cache(source.id) or {}).get(td.SESSION_KEY) or {}
    if not email or not password or saved.get('key') != td.login_key(email, password):
        return {'signed_in': False}
    return {'signed_in': bool(saved.get('cookies')), 'email': email, 'plan': saved.get('plan'),
            'signed_in_at': saved.get('at'), 'error': saved.get('refused')}


@sources_bp.route('/sources/<int:source_id>/tennis-signin', methods=['POST'])
def tennis_signin(source_id):
    """Sign in now with the saved email and password, so the card can say
    whether they work and whether the account has a plan."""
    import requests
    from ..scrapers.tennis_tve import NETWORK_KEY, TennisTVEScraper
    from ..tve.accounts import reenable_not_authorized_channels
    from ..tve.adobe_pass import TVEAuthError

    source = Source.query.get_or_404(source_id)
    if source.name != 'tennis_tve':
        return jsonify({'error': 'not the Tennis Channel source'}), 400
    cfg = source.config or {}
    if not (cfg.get('email') or '').strip() or not cfg.get('password'):
        return jsonify({'error': 'Enter your Tennis Channel email and password.'}), 400
    scraper = TennisTVEScraper(config=dict(cfg))
    try:
        scraper.direct_session().sign_in_now()
    except TVEAuthError as e:
        return jsonify({'error': str(e)}), 400
    except (requests.RequestException, RuntimeError) as e:
        logger.warning('[tennis_tve] sign-in failed: %s', e)
        return jsonify({'error': 'Could not reach the Tennis Channel sign-in. Try again in a few minutes.'}), 502
    info = _tennis_card_info(source)
    if info.get('plan') == 'active':
        reenable_not_authorized_channels(NETWORK_KEY)
    return jsonify({'status': 'signed_in', 'tennis': info})


@sources_bp.route('/sources/<int:source_id>/tennis-signout', methods=['POST'])
def tennis_signout(source_id):
    """Forget the subscriber's sign-in, email and password; keep the choice of
    sign-in method and any TV-provider sign-in."""
    from ..config_store import persist_source_cache_updates
    from ..scrapers.tennis_site import SESSION_KEY

    source = Source.query.get_or_404(source_id)
    if source.name != 'tennis_tve':
        return jsonify({'error': 'not the Tennis Channel source'}), 400
    source.config = {k: v for k, v in (source.config or {}).items() if k not in ('email', 'password')}
    db.session.commit()
    persist_source_cache_updates(source.id, {SESSION_KEY: None, 'tennis_streams': {}})
    logger.info('[tennis_tve] subscriber signed out')
    return jsonify({'status': 'signed_out'})


def _dazn_card_info(source) -> dict:
    """What the DAZN card shows for a direct account: whether it's signed in,
    how, and what the account is (free or paid)."""
    from ..scrapers import dazn_tve as dz
    cache = load_source_cache(source.id) or {}
    cfg = source.config or {}
    direct, link = cache.get('dazn_direct') or {}, cache.get('dazn_link') or {}
    if (cfg.get('email') or '').strip() and cfg.get('password') and direct.get('token'):
        how, token, at, email = 'password', (cache.get('dazn_session') or {}).get('token') or direct['token'], direct.get('signed_in_at'), direct.get('email')
    elif link.get('token'):
        how, token, at, email = 'link', (cache.get('dazn_session') or {}).get('token') or link['token'], link.get('captured_at'), link.get('email')
    else:
        return {'signed_in': False}
    c = dz.claims(token)
    return {'signed_in': True, 'how': how, 'email': email,
            'tier': 'paid' if c.get('userstatus') == 'ActivePaid' else 'free', 'signed_in_at': at}


@sources_bp.route('/sources/<int:source_id>/dazn-signin', methods=['POST'])
def dazn_signin(source_id):
    """Sign in now with the saved email and password, so a wrong password
    shows on the card instead of waiting for the next scrape."""
    from ..config_store import persist_source_cache_updates
    from ..scrapers import dazn_tve as dz
    from ..tve.adobe_pass import TVEAuthError

    source = Source.query.get_or_404(source_id)
    if source.name != 'dazn_tve':
        return jsonify({'error': 'not the DAZN source'}), 400
    scraper = dz.DaznTVEScraper(config=dict(source.config or {}))
    try:
        scraper._token()
    except TVEAuthError as e:
        return jsonify({'error': str(e)}), 400
    finally:
        persist_source_cache_updates(source.id, scraper._pending_cache_updates)
    return jsonify({'status': 'signed_in', 'dazn': _dazn_card_info(source)})


@sources_bp.route('/sources/<int:source_id>/dazn-signout', methods=['POST'])
def dazn_signout(source_id):
    """Sign a direct DAZN account out: forget the saved sign-in and the
    password, keep the choice of sign-in method."""
    import redis as _redis
    from ..tve.accounts import clear_signin_state

    source = Source.query.get_or_404(source_id)
    if source.name != 'dazn_tve':
        return jsonify({'error': 'not the DAZN source'}), 400
    clear_signin_state(source, None)
    cfg = dict(source.config or {})
    for k in ('email', 'password'):
        cfg.pop(k, None)
    source.config = cfg
    db.session.commit()
    _redis.from_url(current_app.config['REDIS_URL']).delete(f'dazn:link:{source_id}')
    logger.info('[dazn] direct account signed out')
    return jsonify({'status': 'signed_out'})


# ── DAZN direct account: sign in with a link ────────────────────────────────
# For a DAZN account with no password (Google sign-in): DAZN's "sign in with
# your phone" pairing, opened wherever the user is signed in to DAZN. No TV
# provider is involved; the token is kept on the source ('dazn_link').

@sources_bp.route('/sources/<int:source_id>/dazn-link/start', methods=['POST'])
def dazn_link_start(source_id):
    import redis as _redis
    from ..scrapers import dazn_tve as dz
    from ..tve.adobe_pass import TVEAuthError

    source = Source.query.get_or_404(source_id)
    if source.name != 'dazn_tve':
        return jsonify({'error': 'not the DAZN source'}), 400
    device_id = dz.new_device_id()
    try:
        link = dz.request_device_link(device_id)
    except TVEAuthError as e:
        return jsonify({'error': str(e)}), 502
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        f'dazn:link:{source_id}', 900, json.dumps({'device_id': device_id, 'second_screen_id': link['second_screen_id']}))
    return jsonify({'url': link['url']})


@sources_bp.route('/sources/<int:source_id>/dazn-link/state')
def dazn_link_state(source_id):
    import redis as _redis
    from ..config_store import persist_source_cache_updates
    from ..scrapers import dazn_tve as dz

    source = Source.query.get_or_404(source_id)
    if source.name != 'dazn_tve':
        return jsonify({'error': 'not the DAZN source'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    raw = r.get(f'dazn:link:{source_id}')
    if not raw:
        return jsonify({'state': 'expired'})
    ctx = json.loads(raw)
    token = dz.poll_device_link(ctx['second_screen_id'])
    if not token:
        return jsonify({'state': 'waiting'})
    r.delete(f'dazn:link:{source_id}')
    scraper = dz.DaznTVEScraper(config=dict(source.config or {}))
    email = None
    try:  # the token doesn't carry the address; the profile does (shown on the card)
        import requests as _requests
        pr = _requests.get('https://user-profile.ar.indazn.com/v3/UserProfile', timeout=15, headers=dz.dazn_headers(token))
        email = (pr.json() or {}).get('Email') if pr.ok else None
    except Exception:  # noqa: BLE001
        pass
    scraper._update_cache('dazn_link', {'token': token, 'device_id': ctx['device_id'],
                                        'captured_at': int(_time.time()), 'email': email})
    scraper._update_cache('dazn_session', {})
    scraper._update_cache('dazn_streams', {})
    persist_source_cache_updates(source.id, scraper._pending_cache_updates)
    return jsonify({'state': 'signed_in'})


# ── ESPN TV activation code ──────────────────────────────────────────────────
# ESPN's password login is reCAPTCHA-gated, so sign-in uses the same code flow
# as ESPN's TV apps: show a code, the user enters it at espn.com/activate, and a
# fast-queue job waits on ESPN's websocket for the result — see app.scrapers.espn.

@sources_bp.route('/sources/<int:source_id>/espn-activation/start', methods=['POST'])
def espn_activation_start(source_id):
    import redis as _redis
    import requests as _requests
    from ..scrapers.espn import ACTIVATION_STATUS_KEY, ACTIVATE_URL, ESPNAuthError, request_activation_code
    from .tasks import get_signin_queue

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    try:
        plate = request_activation_code()
    except (ESPNAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    # Overwriting the status with the new code is also what retires any job
    # still waiting on an older code (run_activation watches this key).
    _redis.from_url(current_app.config['REDIS_URL']).setex(ACTIVATION_STATUS_KEY, 720, json.dumps(
        {'state': 'waiting', 'code': plate['pairingCode'], 'url': ACTIVATE_URL}))
    get_signin_queue().enqueue('app.scrapers.espn.run_activation', plate, job_timeout=660)
    return jsonify({'status': 'waiting', 'code': plate['pairingCode'], 'url': ACTIVATE_URL})


def _with_code_queue_notice(status: dict, func_name: str) -> dict:
    """A code/link sign-in's code is on screen before its job runs; if that
    job is still queued, say what it's behind (the code still works)."""
    if status.get('state') == 'waiting':
        from .tasks import SIGNIN_CODE_STILL_USABLE, signin_queue_notice
        notice = signin_queue_notice(func_name=func_name, tail=SIGNIN_CODE_STILL_USABLE)
        if notice:
            status['queue_notice'] = notice
    return status


@sources_bp.route('/sources/<int:source_id>/espn-activation/state')
def espn_activation_state(source_id):
    import redis as _redis
    from ..scrapers.espn import ACTIVATION_STATUS_KEY

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(ACTIVATION_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.espn.run_activation'))


@sources_bp.route('/sources/<int:source_id>/espn-activation/stop', methods=['POST'])
def espn_activation_stop(source_id):
    import redis as _redis
    from ..scrapers.espn import ACTIVATION_STATUS_KEY

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    _redis.from_url(current_app.config['REDIS_URL']).delete(ACTIVATION_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/espn-auth', methods=['DELETE'])
def clear_espn_auth(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    cfg = dict(source.config or {})
    for key in ('access_token', 'refresh_token', 'access_expires_at', 'signed_in_at'):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    return jsonify({'status': 'cleared'})


# ── NFL activation code (TV provider or NFL account) ────────────────────────
# Both sign-ins are NFL's own activation code entered at nfl.com/activate; a
# sign-in-queue job polls NFL's keystore for the result — see app.scrapers.nfl.

def _nfl_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'nfl':
        return None, (jsonify({'error': 'not an nfl source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/nfl-link/start', methods=['POST'])
def nfl_link_start(source_id):
    import redis as _redis
    import requests as _requests
    import uuid as _uuid
    from ..scrapers.nfl import LINK_KINDS, LINK_STATUS_KEY, NFLAuthError, link_status, start_link
    from .tasks import get_signin_queue

    source, err = _nfl_source_or_400(source_id)
    if err:
        return err
    kind = ((request.get_json(silent=True) or {}).get('kind') or '').strip()
    if kind not in LINK_KINDS:
        return jsonify({'error': 'Unknown sign-in type'}), 400
    cfg = dict(source.config or {})
    if not cfg.get('device_id'):
        cfg['device_id'] = str(_uuid.uuid4())
        source.config = cfg
        db.session.commit()
    try:
        ctx = start_link(kind, cfg['device_id'])
    except (NFLAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    # Overwriting the status with the new code is also what retires any job
    # still waiting on an older code (run_link watches this key).
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.nfl.run_link', ctx, job_timeout=660)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/nfl-link/state')
def nfl_link_state(source_id):
    import redis as _redis
    from ..scrapers.nfl import LINK_STATUS_KEY

    _, err = _nfl_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.nfl.run_link'))


@sources_bp.route('/sources/<int:source_id>/nfl-link/stop', methods=['POST'])
def nfl_link_stop(source_id):
    import redis as _redis
    from ..scrapers.nfl import LINK_STATUS_KEY

    _, err = _nfl_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/nfl-auth/<kind>', methods=['DELETE'])
def clear_nfl_auth(source_id, kind):
    from ..scrapers.nfl import LINK_CONFIG_KEYS, TOKEN_CONFIG_KEYS

    source, err = _nfl_source_or_400(source_id)
    if err:
        return err
    if kind not in LINK_CONFIG_KEYS:
        return jsonify({'error': 'Unknown sign-in type'}), 400
    cfg = dict(source.config or {})
    # Tokens carry the sign-in's claims, so they go too.
    for key in LINK_CONFIG_KEYS[kind] + TOKEN_CONFIG_KEYS:
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    if source.is_enabled:
        trigger_scrape('nfl', force_full=True)
    return jsonify({'status': 'cleared'})


def _nfl_signin_info(saved: dict) -> dict:
    """What the NFL card shows about its sign-ins and what they unlock."""
    from ..scrapers.nfl import active_plans, jwt_claims
    claims = jwt_claims(saved.get('phone_access_token'))
    return {'tve_signed_in': bool(saved.get('mvpd_user_id')),
            'tve_provider': saved.get('mvpd_name') or saved.get('mvpd_idp'),
            'account_signed_in': bool(saved.get('nfl_uid')),
            'account_email': saved.get('nfl_email'),
            'plans': sorted(p for p in active_plans(claims) if p != 'FREE'),
            'networks': sorted((claims.get('networks') or {}).keys())}


# ── CBS Sports TV-provider sign-in (short code at cbssports.com/androidtv/activate)
# The provider sign-in lives at Adobe (requestor CBS_SPORTS) keyed by the
# source's device id; a sign-in-queue job polls for it — see app.scrapers.cbs_sports.

def _cbs_sports_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'cbs_sports':
        return None, (jsonify({'error': 'not a cbs_sports source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/cbs-sports-link/start', methods=['POST'])
def cbs_sports_link_start(source_id):
    import redis as _redis
    import requests as _requests
    import uuid as _uuid
    from ..scrapers.cbs_sports import (LINK_STATUS_KEY, link_status, signin_with_saved_hulu_link,
                                       start_hulu_link, start_link)
    from ..tve.adobe_pass import TVEAuthError
    from .tasks import get_signin_queue

    source, err = _cbs_sports_source_or_400(source_id)
    if err:
        return err
    r = _redis.from_url(current_app.config['REDIS_URL'])
    try:
        if (request.get_json(silent=True) or {}).get('kind') == 'hulu':
            r.delete(LINK_STATUS_KEY)  # stops any code still being waited on
            if signin_with_saved_hulu_link():
                return jsonify({'state': 'success'})
            ctx = start_hulu_link()
        else:
            # A fresh device id per sign-in: Adobe keys the sign-in to it, so a
            # new one can't pick up a previous account's.
            ctx = start_link(str(_uuid.uuid4()))
    except (TVEAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    r.setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.cbs_sports.run_link', ctx, job_timeout=660)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/cbs-sports-link/state')
def cbs_sports_link_state(source_id):
    import redis as _redis
    from ..scrapers.cbs_sports import LINK_STATUS_KEY

    _, err = _cbs_sports_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.cbs_sports.run_link'))


@sources_bp.route('/sources/<int:source_id>/cbs-sports-link/stop', methods=['POST'])
def cbs_sports_link_stop(source_id):
    import redis as _redis
    from ..scrapers.cbs_sports import LINK_STATUS_KEY

    _, err = _cbs_sports_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/cbs-sports-auth/<kind>', methods=['DELETE'])
def clear_cbs_sports_auth(source_id, kind):
    from ..scrapers.cbs_sports import SIGNIN_CONFIG_KEYS, adobe_logout

    source, err = _cbs_sports_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    if cfg.get('device_id') and cfg.get('adobe_user_id'):
        try:
            adobe_logout(cfg['device_id'])
        except Exception:  # noqa: BLE001 — signing out locally still counts
            logger.warning('[cbs_sports] Adobe logout failed', exc_info=True)
    for key in SIGNIN_CONFIG_KEYS + ('signin_error',):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    if source.is_enabled:
        trigger_scrape('cbs_sports', force_full=True)
    return jsonify({'status': 'cleared'})


def _cbs_sports_signin_info(saved: dict) -> dict:
    from ..tve.accounts import shared_tve_account
    from ..tve.mvpd.hulu import shared_status
    from ..tve.providers import saved_providers, tve_provider_choices
    tve = shared_tve_account()
    tve_provider = ((tve.config or {}).get('selected_mso_id') or '') if tve else ''
    providers = tve_provider_choices(keep=saved_providers(tve))
    # Hulu signs in differently here, so keep it among the common ones at the top.
    hulu = next((p for p in providers if p['id'] == 'Hulu'), {'id': 'Hulu', 'name': 'Hulu'})
    providers = [p for p in providers if p['id'] != 'Hulu']
    providers.insert(min(4, len(providers)), hulu)
    authz = saved.get('authz') or {}
    return {'signed_in': bool(saved.get('adobe_user_id')),
            'hulu': shared_status(),
            'providers': [{'id': p['id'], 'name': p['name']} for p in providers],
            'tve_provider': tve_provider,
            'provider': saved.get('adobe_mvpd'),
            'signin_error': saved.get('signin_error'),
            'cbs': bool((authz.get('CBS_ENTERTAINMENT') or {}).get('ok')),
            'cbssn': bool((authz.get('CBS_SPORTS_NETWORK') or {}).get('ok'))}


# ── Paramount+ sign-in (activation code at paramountplus.com/activate/androidtv)
# The user enters the code with a Paramount+ account or a TV provider; a
# sign-in-queue job polls for it and saves the session — see app.scrapers.paramount.

def _paramount_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'paramount':
        return None, (jsonify({'error': 'not a paramount source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/paramount-link/start', methods=['POST'])
def paramount_link_start(source_id):
    import redis as _redis
    import requests as _requests
    import uuid as _uuid
    from ..scrapers.paramount import LINK_STATUS_KEY, ParamountAuthError, link_status, start_link
    from .tasks import get_signin_queue

    _, err = _paramount_source_or_400(source_id)
    if err:
        return err
    try:
        ctx = start_link(str(_uuid.uuid4()))
    except (ParamountAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.paramount.run_link', ctx, job_timeout=660)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/paramount-link/state')
def paramount_link_state(source_id):
    import redis as _redis
    from ..scrapers.paramount import LINK_STATUS_KEY

    _, err = _paramount_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.paramount.run_link'))


@sources_bp.route('/sources/<int:source_id>/paramount-link/stop', methods=['POST'])
def paramount_link_stop(source_id):
    import redis as _redis
    from ..scrapers.paramount import LINK_STATUS_KEY

    _, err = _paramount_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/paramount-auth/<kind>', methods=['DELETE'])
def clear_paramount_auth(source_id, kind):
    from ..scrapers.paramount import SIGNIN_CONFIG_KEYS

    source, err = _paramount_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    for key in SIGNIN_CONFIG_KEYS + ('signin_error',):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    if source.is_enabled:
        trigger_scrape('paramount', force_full=True)
    return jsonify({'status': 'cleared'})


# ── B1G+ sign-in (6-digit code at bigtenplus.com/code) ──────────────────────
# The user enters the code on bigtenplus.com while signed in; a sign-in-queue
# job polls for the session — see app.scrapers.b1g_plus.

def _b1g_plus_event_filter(cfg: dict) -> dict | None:
    from ..scrapers.b1g_plus import clean_event_filter
    try:
        return clean_event_filter(cfg.get('event_filter'))
    except ValueError:
        return None


def _b1g_plus_filter_info(source, saved: dict) -> dict:
    """The saved filter and the sports/schools the card's checklists offer."""
    from ..scrapers.b1g_plus import BASE_SPORTS, BIG_TEN_SCHOOLS, SEEN_SPORTS_CACHE_KEY, clean_event_filter
    policy = _b1g_plus_event_filter(saved) or clean_event_filter(None)
    seen = load_source_cache(source.id).get(SEEN_SPORTS_CACHE_KEY) or {}
    sports = list(dict.fromkeys([*BASE_SPORTS, *sorted(seen), *policy['sports']]))
    schools = list(dict.fromkeys([*BIG_TEN_SCHOOLS, *policy['schools']]))
    return {'event_filter': policy, 'sports': sorted(sports, key=lambda s: s.split("'s ")[-1] + s),
            'schools': schools}


def _gray_local_info(saved: dict) -> dict:
    """Gray Local News: the picked stations and every station the picker offers, by market."""
    from ..scrapers.gray_local import STATIONS, clean_station_filter, station_label
    try:
        picked = clean_station_filter(saved.get('station_filter'))
    except ValueError:
        picked = []
    return {'station_filter': picked,
            'stations': [{'site': site, 'call': site.upper(), 'domain': dom, 'market': market,
                          'label': station_label(site)} for site, dom, market in STATIONS]}


def _nsn_event_filter(cfg: dict) -> dict | None:
    from ..scrapers.nsn import clean_event_filter
    try:
        return clean_event_filter(cfg.get('event_filter'))
    except ValueError:
        return None


def _nsn_filter_info(source, saved: dict) -> dict:
    """Northeast Sports Network: the saved filter and the sports/schools its checklists offer."""
    from ..scrapers.nsn import (BASE_SCHOOLS, BASE_SPORTS, SEEN_SCHOOLS_CACHE_KEY, SEEN_SPORTS_CACHE_KEY,
                                clean_event_filter)
    policy = _nsn_event_filter(saved) or clean_event_filter(None)
    cache = load_source_cache(source.id)
    sports = list(dict.fromkeys([*BASE_SPORTS, *sorted(cache.get(SEEN_SPORTS_CACHE_KEY) or {}),
                                 *policy['sports']]))
    schools = list(dict.fromkeys([*BASE_SCHOOLS, *sorted(cache.get(SEEN_SCHOOLS_CACHE_KEY) or {}),
                                  *policy['schools']]))
    return {'event_filter': policy, 'sports': sorted(sports, key=lambda s: s.split("' ")[-1].split("'s ")[-1] + s),
            'schools': sorted(schools, key=str.casefold)}


def _b1g_plus_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'b1g_plus':
        return None, (jsonify({'error': 'not a b1g_plus source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/b1g-plus-link/start', methods=['POST'])
def b1g_plus_link_start(source_id):
    import redis as _redis
    import requests as _requests
    import uuid as _uuid
    from ..scrapers.b1g_plus import LINK_STATUS_KEY, B1GAuthError, link_status, start_link
    from .tasks import get_signin_queue

    source, err = _b1g_plus_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    if not cfg.get('device_id'):
        cfg['device_id'] = str(_uuid.uuid4())
        source.config = cfg
        db.session.commit()
    try:
        ctx = start_link(cfg['device_id'])
    except (B1GAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.b1g_plus.run_link', ctx, job_timeout=420)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/b1g-plus-link/state')
def b1g_plus_link_state(source_id):
    import redis as _redis
    from ..scrapers.b1g_plus import LINK_STATUS_KEY

    _, err = _b1g_plus_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.b1g_plus.run_link'))


@sources_bp.route('/sources/<int:source_id>/b1g-plus-link/stop', methods=['POST'])
def b1g_plus_link_stop(source_id):
    import redis as _redis
    from ..scrapers.b1g_plus import LINK_STATUS_KEY

    _, err = _b1g_plus_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/b1g-plus-auth/<kind>', methods=['DELETE'])
def clear_b1g_plus_auth(source_id, kind):
    from ..scrapers.b1g_plus import SIGNIN_CONFIG_KEYS, logout

    source, err = _b1g_plus_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    if cfg.get('token'):
        try:
            logout(cfg['token'])
        except Exception:  # noqa: BLE001 — signing out locally still counts
            logger.warning('[b1g_plus] logout failed', exc_info=True)
    for key in SIGNIN_CONFIG_KEYS + ('signin_error',):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    if source.is_enabled:
        trigger_scrape('b1g_plus', force_full=True)
    return jsonify({'status': 'cleared'})


# ── HBO Max sign-in (headless Camoufox web login + st-cookie fallback) ───────
# The web /login is Arkose-gated but a real Camoufox browser clears it; a sign-in
# queue job runs the login and stores the cookie jar — see app.scrapers.hbomax_login.

def _hbomax_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'hbomax':
        return None, (jsonify({'error': 'not an hbomax source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/hbomax-login/start', methods=['POST'])
def hbomax_login_start(source_id):
    import redis as _redis
    from ..scrapers.hbomax_login import HBOMAX_LOGIN_STATUS_KEY, _login_status
    from .tasks import get_signin_queue

    source, err = _hbomax_source_or_400(source_id)
    if err:
        return err
    cfg = source.config or {}
    if not (cfg.get('email') or '').strip() or not cfg.get('password'):
        return jsonify({'error': 'Add your HBO Max email and password first.'}), 400
    status = _login_status('signing-in', 'Starting the HBO Max sign-in…', 'browser')
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        HBOMAX_LOGIN_STATUS_KEY, 420, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.hbomax_login.run_hbomax_login', source.id, job_timeout=300)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/hbomax-login/state')
def hbomax_login_state(source_id):
    import redis as _redis
    from ..scrapers.hbomax_login import HBOMAX_LOGIN_STATUS_KEY

    _, err = _hbomax_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(HBOMAX_LOGIN_STATUS_KEY)
    return jsonify(json.loads(raw) if raw else {'state': 'idle'})


@sources_bp.route('/sources/<int:source_id>/hbomax-login/manual', methods=['POST'])
def hbomax_login_manual(source_id):
    """Fallback: accept a user-pasted `st` cookie value (for when Camoufox is
    blocked)."""
    from ..scrapers.hbomax_login import save_manual_st

    source, err = _hbomax_source_or_400(source_id)
    if err:
        return err
    data = request.get_json(silent=True) or {}
    result = save_manual_st(source.id, data.get('st') or '', data.get('device_id'))
    if not result.get('ok'):
        return jsonify({'error': result.get('error') or 'Could not save the session.'}), 400
    return jsonify({'status': 'saved'})


@sources_bp.route('/sources/<int:source_id>/hbomax-auth', methods=['DELETE'])
def clear_hbomax_auth(source_id):
    source, err = _hbomax_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    for key in ('cookie_jar', 'cookie_jar_captured_at', 'signin_error', 'plan_note'):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    return jsonify({'status': 'cleared'})


# ── MLB account sign-in (Okta device code) ──────────────────────────────────
# MLB's TV code: the user enters it at ids.mlb.com/activate; a sign-in queue
# job polls Okta for the tokens — see app.scrapers.mlb.

def _mlb_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'mlb':
        return None, (jsonify({'error': 'not an mlb source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/mlb-link/start', methods=['POST'])
def mlb_link_start(source_id):
    import redis as _redis
    import requests as _requests
    from ..scrapers.mlb import LINK_STATUS_KEY, MLBAuthError, link_status, start_link
    from .tasks import get_signin_queue

    _, err = _mlb_source_or_400(source_id)
    if err:
        return err
    try:
        ctx = start_link()
    except (MLBAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, 720, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.mlb.run_link', ctx, job_timeout=660)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/mlb-link/state')
def mlb_link_state(source_id):
    import redis as _redis
    from ..scrapers.mlb import LINK_STATUS_KEY

    _, err = _mlb_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.mlb.run_link'))


@sources_bp.route('/sources/<int:source_id>/mlb-link/stop', methods=['POST'])
def mlb_link_stop(source_id):
    import redis as _redis
    from ..scrapers.mlb import LINK_STATUS_KEY

    _, err = _mlb_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


# ── Hulu + Live TV sign-in (Hulu device code) ────────────────────────────────
# The user enters the code at hulu.com/activate; a sign-in queue job polls for
# the device token and saves the shared Hulu link — see app.scrapers.hulu_live
# and app.tve.mvpd.hulu.

def _hulu_live_info(saved: dict) -> dict:
    from ..tve.mvpd.hulu import shared_status
    status = shared_status()
    latlon = saved.get('home_latlon') or {}
    return {'signed_in': status['linked'],
            'hulu': status,
            'live_tv': saved.get('live_tv'),
            'max_streams': saved.get('max_streams'),
            'home_latlon': latlon if latlon.get('input') == str(saved.get('home_location') or '').strip()[:5] else None,
            'signin_error': saved.get('signin_error')}


def _hulu_live_source_or_400(source_id):
    source = Source.query.get_or_404(source_id)
    if source.name != 'hulu_live':
        return None, (jsonify({'error': 'not the hulu_live source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/hulu-live-link/start', methods=['POST'])
def hulu_live_link_start(source_id):
    import redis as _redis
    import requests as _requests
    from ..scrapers.hulu_live import LINK_STATUS_KEY, _LINK_TIMEOUT, link_status, start_link
    from ..tve.adobe_pass import TVEAuthError
    from .tasks import get_signin_queue

    _, err = _hulu_live_source_or_400(source_id)
    if err:
        return err
    try:
        ctx = start_link()
    except (TVEAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = link_status(ctx, 'waiting')
    _redis.from_url(current_app.config['REDIS_URL']).setex(LINK_STATUS_KEY, _LINK_TIMEOUT + 120, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.hulu_live.run_link', ctx, job_timeout=_LINK_TIMEOUT + 60)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/hulu-live-link/state')
def hulu_live_link_state(source_id):
    import redis as _redis
    from ..scrapers.hulu_live import LINK_STATUS_KEY

    _, err = _hulu_live_source_or_400(source_id)
    if err:
        return err
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(LINK_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.hulu_live.run_link'))


@sources_bp.route('/sources/<int:source_id>/hulu-live-link/stop', methods=['POST'])
def hulu_live_link_stop(source_id):
    import redis as _redis
    from ..scrapers.hulu_live import LINK_STATUS_KEY

    _, err = _hulu_live_source_or_400(source_id)
    if err:
        return err
    _redis.from_url(current_app.config['REDIS_URL']).delete(LINK_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/hulu-link', methods=['DELETE'])
def hulu_link_delete():
    """Forgets the shared Hulu link, for every place that uses it."""
    from ..tve.mvpd.hulu import unlink_shared
    unlink_shared()
    return jsonify({'status': 'unlinked'})


@sources_bp.route('/sources/<int:source_id>/mlb-auth/<kind>', methods=['DELETE'])
def clear_mlb_auth(source_id, kind):
    from ..scrapers.mlb import SIGNIN_CONFIG_KEYS, clear_session, revoke

    source, err = _mlb_source_or_400(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    if cfg.get('refresh_token'):
        try:
            revoke(cfg['refresh_token'])
        except Exception:  # noqa: BLE001 — signing out locally still counts
            logger.warning('[mlb] token revoke failed', exc_info=True)
    for key in SIGNIN_CONFIG_KEYS + ('signin_error',):
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    clear_session(source.id)
    if source.is_enabled:
        trigger_scrape('mlb', force_full=True)
    return jsonify({'status': 'cleared'})


# ── ESPN TV-provider sign-in (Adobe Pass v2 link) ───────────────────────────
# The user opens Adobe's sign-in link on their own device; a fast-queue job
# polls Adobe until the provider sign-in lands — see app.scrapers.espn.

@sources_bp.route('/sources/<int:source_id>/espn-tve/start', methods=['POST'])
def espn_tve_start(source_id):
    import redis as _redis
    import requests as _requests
    from ..scrapers.espn import (ADOBE_STATUS_KEY, _ADOBE_SIGNIN_TIMEOUT, ESPNAuthError,
                                 adobe_status, start_adobe_signin)
    from .tasks import get_signin_queue

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    # The card may pick a provider just for ESPN; otherwise fall back to the
    # shared one from Settings → TV Everywhere. start_adobe_signin validates
    # the choice against ESPN's own accepted-provider list.
    mso_id = ((request.get_json(silent=True) or {}).get('provider_id') or '').strip()
    if not mso_id:
        mso_id, _ = _espn_tv_provider()
    if not mso_id:
        return jsonify({'error': 'Choose a TV provider first.'}), 400
    try:
        pending = start_adobe_signin(mso_id)
    except (ESPNAuthError, _requests.RequestException) as e:
        return jsonify({'error': str(e)}), 502
    status = adobe_status(pending, 'waiting')
    # Overwriting the status with the new code retires any job still waiting
    # on an older one (run_adobe_signin watches this key).
    _redis.from_url(current_app.config['REDIS_URL']).setex(
        ADOBE_STATUS_KEY, _ADOBE_SIGNIN_TIMEOUT + 120, json.dumps(status))
    get_signin_queue().enqueue('app.scrapers.espn.run_adobe_signin', pending,
                             job_timeout=_ADOBE_SIGNIN_TIMEOUT + 60)
    return jsonify(status)


@sources_bp.route('/sources/<int:source_id>/espn-tve/state')
def espn_tve_state(source_id):
    import redis as _redis
    from ..scrapers.espn import ADOBE_STATUS_KEY

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(ADOBE_STATUS_KEY)
    return jsonify(_with_code_queue_notice(json.loads(raw) if raw else {'state': 'idle'},
                                           'app.scrapers.espn.run_adobe_signin'))


@sources_bp.route('/sources/<int:source_id>/espn-tve/stop', methods=['POST'])
def espn_tve_stop(source_id):
    import redis as _redis
    from ..scrapers.espn import ADOBE_STATUS_KEY

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    _redis.from_url(current_app.config['REDIS_URL']).delete(ADOBE_STATUS_KEY)
    return jsonify({'status': 'stopped'})


@sources_bp.route('/sources/<int:source_id>/espn-tve-auth', methods=['DELETE'])
def clear_espn_tve_auth(source_id):
    from ..scrapers.espn import ADOBE_CONFIG_KEYS

    source = Source.query.get_or_404(source_id)
    if source.name != 'espn':
        return jsonify({'error': 'not an espn source'}), 400
    cfg = dict(source.config or {})
    for key in ADOBE_CONFIG_KEYS:
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    return jsonify({'status': 'cleared'})


@sources_bp.route('/sources/<int:source_id>/amazon-auth-status')
def amazon_auth_status(source_id):
    import redis as _redis
    r = _redis.from_url(current_app.config['REDIS_URL'])

    raw = r.get(f'amazon:auth:status:{source_id}')
    if not raw:
        return jsonify({'status': 'idle'})

    data = json.loads(raw)

    if data.get('status') == 'success':
        # Atomically claim the result — only the first poller that wins the
        # getdel persists the cookies; subsequent polls see None and skip.
        result_raw = r.getdel(f'amazon:auth:result:{source_id}')
        if result_raw:
            try:
                result = json.loads(result_raw)
                source = Source.query.get(source_id)
                if source:
                    cfg = dict(source.config or {})
                    cfg['cookie_header'] = result['cookie_header']
                    cfg['browser_storage_state'] = result['storage_state']
                    cfg['signed_in_at'] = datetime.now(timezone.utc).isoformat()
                    source.config = cfg
                    db.session.commit()
                    logger.info('[amazon-auth] persisted cookies to source config source_id=%s', source_id)
            except Exception as exc:
                logger.error('[amazon-auth] failed to persist result: %s', exc)

    return jsonify(data)


@sources_bp.route('/sources/<int:source_id>/amazon-auth-otp', methods=['POST'])
def amazon_auth_otp(source_id):
    import redis as _redis
    data = request.get_json() or {}
    otp = (data.get('otp') or '').strip()
    if not otp:
        return jsonify({'error': 'otp required'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.set(f'amazon:auth:otp:{source_id}', otp, ex=300)
    return jsonify({'status': 'ok'})


# -- DirecTV Stream auto-login ---------------------------------------------
# No OTP route: the captured flow does normal email/password login. If DirecTV
# serves MFA or a bot check, directv.py reports it through the status poll.

@sources_bp.route('/sources/<int:source_id>/directv-auto-login', methods=['POST'])
def directv_auto_login(source_id):
    import threading
    from ..scrapers.directv import run_directv_auth

    source = Source.query.get_or_404(source_id)
    if source.name != 'directv':
        return jsonify({'error': 'not a directv source'}), 400

    cfg = source.config or {}
    username = (cfg.get('username') or '').strip()
    password = (cfg.get('password') or '').strip()
    if not username or not password:
        return jsonify({'error': 'Enter your DirecTV email and password first.'}), 400

    redis_url = current_app.config['REDIS_URL']
    app = current_app._get_current_object()

    t = threading.Thread(
        target=run_directv_auth,
        args=(redis_url, source_id, username, password, app),
        kwargs={'method': 'web'},
        daemon=True,
    )
    t.start()
    return jsonify({'status': 'started'})


# -- DirecTV code sign-in --------------------------------------------------
# The second sign-in method (app/scrapers/directv_device_auth.py). No job runs:
# the pending code lives in redis and each status poll from the open settings
# panel checks DirecTV once, so closing the panel simply stops the sign-in.

_DIRECTV_SESSION_KEYS = (
    'bearer_token', 'refresh_token', 'activation_token', 'client_context', 'cookies',
    'token_captured_at', 'identity_cookie', 'identity_cookie_expires_at', 'auth_method',
)


def _directv_code_key(source_id: int) -> str:
    return f'directv:code:{source_id}'


def _directv_source_or_error(source_id: int):
    source = Source.query.get_or_404(source_id)
    if source.name != 'directv':
        return None, (jsonify({'error': 'not a directv source'}), 400)
    return source, None


@sources_bp.route('/sources/<int:source_id>/directv-code-login', methods=['POST', 'DELETE'])
def directv_code_login(source_id):
    import redis as _redis
    from ..scrapers import directv_device_auth

    source, err = _directv_source_or_error(source_id)
    if err:
        return err
    r = _redis.from_url(current_app.config['REDIS_URL'])
    if request.method == 'DELETE':
        r.delete(_directv_code_key(source_id))
        return jsonify({'state': 'idle'})
    try:
        grant = directv_device_auth.start_grant()
    except Exception as exc:
        logger.warning('[directv-code] could not start sign-in: %s', exc)
        return jsonify({'error': str(exc)}), 502
    ttl = max(60, int(grant['expires_at'] - _time.time()))
    r.set(_directv_code_key(source_id), json.dumps(grant), ex=ttl)
    return jsonify({'state': 'waiting', 'code': grant['user_code'], 'url': grant['url']})


@sources_bp.route('/sources/<int:source_id>/directv-code-state')
def directv_code_state(source_id):
    import redis as _redis
    from ..config_store import persist_source_cache_updates
    from ..extensions import db
    from ..scrapers import directv_device_auth
    from ..scrapers.directv import apply_auth_result, queue_followup_scrape

    source, err = _directv_source_or_error(source_id)
    if err:
        return err
    r = _redis.from_url(current_app.config['REDIS_URL'])
    raw = r.get(_directv_code_key(source_id))
    if not raw:
        signed_in = directv_device_auth.is_device_session(source.config)
        return jsonify({'state': 'success'} if signed_in else
                       {'state': 'expired', 'message': 'The code expired.'})
    grant = json.loads(raw)
    waiting = {'state': 'waiting', 'code': grant['user_code'], 'url': grant['url']}
    # One DirecTV poll per interval no matter how many tabs are watching.
    if not r.set(f'{_directv_code_key(source_id)}:poll', '1', nx=True, ex=int(grant['interval'])):
        return jsonify(waiting)
    try:
        result = directv_device_auth.poll_grant(grant['device_code'])
        if result and not result.get('activation_token') and result.get('refresh_token'):
            # The grant can come back without the DRM activation token; a refresh mints one.
            result = directv_device_auth.refresh_session(result['refresh_token'])
    except Exception as exc:
        logger.warning('[directv-code] sign-in poll failed: %s', exc)
        return jsonify(waiting)
    if not result:
        return jsonify(waiting)
    r.delete(_directv_code_key(source_id))
    if not result.get('refresh_token') or not result.get('activation_token'):
        logger.warning('[directv-code] grant returned no refresh or activation token')
        return jsonify({'state': 'error',
                        'message': 'DirecTV approved the code but returned an incomplete session.'})
    cfg = dict(source.config or {})
    apply_auth_result(cfg, result)
    source.config = cfg
    db.session.commit()
    persist_source_cache_updates(source.id, {'directv_playback': {}})
    queue_followup_scrape(r, source.name)
    logger.info('[directv-code] source_id=%s signed in with a code', source_id)
    return jsonify({'state': 'success'})


@sources_bp.route('/sources/<int:source_id>/directv-logout', methods=['POST'])
def directv_logout(source_id):
    """Drop the stored DirecTV session. A saved email/password stays, so the next
    watchdog pass signs back in with it; with none saved the source is signed out."""
    import redis as _redis
    from ..config_store import persist_source_cache_updates
    from ..extensions import db

    source, err = _directv_source_or_error(source_id)
    if err:
        return err
    cfg = dict(source.config or {})
    for key in _DIRECTV_SESSION_KEYS:
        cfg.pop(key, None)
    source.config = cfg
    db.session.commit()
    persist_source_cache_updates(source.id, {'directv_playback': {}})
    _redis.from_url(current_app.config['REDIS_URL']).delete(_directv_code_key(source_id))
    return jsonify({'status': 'signed_out'})


@sources_bp.route('/sources/<int:source_id>/directv-auth-status')
def directv_auth_status(source_id):
    import redis as _redis
    r = _redis.from_url(current_app.config['REDIS_URL'])

    raw = r.get(f'directv:auth:status:{source_id}')
    if not raw:
        return jsonify({'status': 'idle'})

    data = json.loads(raw)

    if data.get('status') == 'success':
        # Atomically claim the result -- only the first poller that wins the
        # getdel persists the token; subsequent polls see None and skip.
        result_raw = r.getdel(f'directv:auth:result:{source_id}')
        if result_raw:
            try:
                result = json.loads(result_raw)
                source = Source.query.get(source_id)
                if source:
                    from ..scrapers.directv import apply_auth_result
                    cfg = dict(source.config or {})
                    apply_auth_result(cfg, result)
                    source.config = cfg
                    db.session.commit()
                    logger.info('[directv-auth] persisted session to source config source_id=%s', source_id)
            except Exception as exc:
                logger.error('[directv-auth] failed to persist result: %s', exc)

    return jsonify(data)
