"""
Background worker — run with: python -m app.worker
"""
import ctypes as _ctypes
import logging
import multiprocessing
import gc
import re
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Callable

import redis
import requests as _req
from rq.job import Job
from rq import Worker, Queue, Connection
from rq.worker import SimpleWorker as _SimpleWorker
from rq.timeouts import BaseDeathPenalty as _BaseDeathPenalty
from rq.registry import StartedJobRegistry
from apscheduler.schedulers.background import BackgroundScheduler
from croniter import croniter as _croniter
from sqlalchemy import or_, text
from sqlalchemy.exc import OperationalError as _SAOperationalError
from sqlalchemy.orm.attributes import flag_modified as _flag_modified
from app import create_app
from app.config_store import (
    persist_source_config_updates,
    persist_source_cache_updates,
    load_source_cache,
)
from app.db_batches import WritePacer, delete_in_batches, yield_writer_lock
from app.extensions import db
from app.hls import inspect_hls_drm, parse_stream_info as _parse_stream_info, parse_dash_stream_info as _parse_dash_stream_info, WIDEVINE_UUID, PLAYREADY_UUID
from app.models import Source, Channel, Program, Feed, AppSettings, SourceCache
import time as _time
from urllib.parse import urljoin as _urljoin
from app.scrapers import registry
from app.scrapers.playlist import is_playlist_source, event_group_miss_limit, linear_group_miss_limit
from app.scrapers.base import (
    EVENT_CHANNEL_TAG,
    StreamDeadError,
    StreamUnavailableError,
    ScrapeRetrySoonError,
    ScrapeSkipError,
    is_ssl_handshake_failure,
    is_transient_network_error,
)
from app.scrapers.category_utils import category_for_channel
from app.channel_tags import (AUTO_EVENT_REASONS, EVENT_RETIRED_REASON, EVENT_MISSING_REASON,
                              EVENT_SCHEDULE_MISSING_REASON, EVENT_FILTERED_REASON,
                              event_channel_clause)
from app.event_lifecycle import hide_event, restore_event, delete_event
from app.tve.adobe_pass import TVENotAuthorizedError, never_signed_in, resolver_for_audit, signin_needed
from app.xml_cache import (
    ARTIFACT_IDLE_SECONDS, ARTIFACT_PURGE_SECONDS, artifact_in_use, ensure_xml_artifact, get_artifact,
    invalidate_xml_cache, purge_idle_artifacts, sweep_unused_artifacts, write_artifact,
    delete_xml_artifact,
)
from app.routes.images import delete_cached_logo

from app.timezone_utils import make_tz_formatter
if not logging.root.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(make_tz_formatter('%(asctime)s %(levelname)-8s %(name)s: %(message)s'))
    logging.root.setLevel(logging.INFO)
    logging.root.addHandler(_handler)

# APScheduler logs every job execution at INFO — suppress to WARNING
logging.getLogger('apscheduler').setLevel(logging.WARNING)
logging.getLogger('rq.worker').setLevel(logging.WARNING)
logging.getLogger('rq.registry').setLevel(logging.WARNING)

from app.logfile import setup as _setup_logfile
_setup_logfile()
logger = logging.getLogger(__name__)
_CHANNEL_MISS_THRESHOLD = 3
_STALE_STARTED_JOB_GRACE_SECONDS = 300
_SCRAPER_MISSING_GRACE_DAYS = 7

flask_app = create_app()
from app.config import VERSION as _VERSION
_NETWORK_OUTAGE_UNTIL = 0.0
_NETWORK_OUTAGE_REASON = ''


class ScrapePhaseTimeoutError(Exception):
    pass


class AuditChannelTimeoutError(TimeoutError):
    pass


def _run_with_signal_timeout(label: str, timeout_seconds: int | None, fn):
    if not timeout_seconds:
        return fn()

    def _alarm_handler(_signum, _frame):
        raise AuditChannelTimeoutError(f"{label} timed out after {timeout_seconds}s")

    previous_handler = signal.getsignal(signal.SIGALRM)
    parent_remaining, _ = signal.getitimer(signal.ITIMER_REAL)
    signal.signal(signal.SIGALRM, _alarm_handler)
    signal.setitimer(signal.ITIMER_REAL, timeout_seconds)
    step_start = _time.monotonic()
    try:
        return fn()
    finally:
        step_elapsed = _time.monotonic() - step_start
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if parent_remaining > 0:
            signal.setitimer(signal.ITIMER_REAL, max(1, parent_remaining - step_elapsed))


_STATUS_CODE_RE = re.compile(r'\b(?:HTTP\s+|returned\s+|status\s+)(\d{3})\b')
# 452 is Roku's playback response for every channel from outside the US (GH #64).
_GEO_BLOCK_STATUS_CODES = (403, 451, 452)


def _http_status_from_exception(exc: Exception) -> int | None:
    """Best-effort HTTP status extraction from a scraper's raised message text."""
    match = _STATUS_CODE_RE.search(str(exc))
    return int(match.group(1)) if match else None


def _is_geo_block_error(exc: Exception) -> bool:
    """True for a resolve()-time exception signalling an IP-level geo/legal
    block (403/451/452). Covers scrapers that embed the status in the message
    (e.g. Roku's raw RuntimeError) as well as ones that raise ScrapeSkipError
    with a static message and no status code at all (e.g. LocalNow's shared
    403/451 homepage-bootstrap check)."""
    return isinstance(exc, ScrapeSkipError) or _http_status_from_exception(exc) in _GEO_BLOCK_STATUS_CODES


def _outside_us_hint_for(source) -> str | None:
    """Geo explanation for a failed/aborted audit of a US-only source when the
    server itself is outside the US. Best-effort — never raises."""
    try:
        from app.geo_check import outside_us_hint
        countries = [c for (c,) in db.session.query(Channel.country)
                     .filter(Channel.source_id == source.id).distinct()]
        return outside_us_hint(countries)
    except Exception as exc:
        logger.debug('[audit] geo hint failed: %s', exc)
        return None


def _audit_reason_from_exception(exc: Exception) -> str:
    message = str(exc).strip()
    name = type(exc).__name__
    if not message:
        return name
    if message == name or message.startswith(f'{name}:'):
        return message
    http_match = _STATUS_CODE_RE.search(message)
    if http_match:
        return f'HTTP {http_match.group(1)}: {message}'
    return f'{name}: {message}'


def _enqueue_xml_refresh_job() -> None:
    try:
        r = redis.from_url(flask_app.config['REDIS_URL'])
        q = Queue('fast', connection=r)
        job_id = 'xml-refresh'

        # If the job appears to be running (in StartedJobRegistry), verify a live
        # fast worker actually owns it. After a container restart the registry entry
        # persists in Redis (RDB snapshot) even though no worker is executing the
        # job. In that case it's a zombie and must be cleared before re-enqueuing.
        started_registry = StartedJobRegistry(q.name, connection=q.connection)
        if job_id in started_registry.get_job_ids():
            from rq import Worker as _Worker
            live_fast_workers = [
                w for w in _Worker.all(connection=r)
                if 'fast' in w.queue_names()
            ]
            if not live_fast_workers:
                started_registry.remove(job_id)
                try:
                    job = Job.fetch(job_id, connection=r)
                    job.delete()
                except Exception:
                    pass
                logger.warning('[xml-cache] cleared orphaned xml-refresh from StartedJobRegistry (no live fast workers)')
            else:
                logger.debug('[xml-cache] refresh already running')
                return

        queued_ids = set(q.get_job_ids())
        if job_id in queued_ids:
            logger.debug('[xml-cache] refresh already queued')
            return

        try:
            job = Job.fetch(job_id, connection=q.connection)
            status = job.get_status(refresh=False)
            if status in {'queued', 'deferred', 'scheduled'}:
                logger.debug('[xml-cache] refresh already queued/running')
                return
            if status == 'started':
                # Zombie hash not in any registry — delete so enqueue can proceed.
                try:
                    job.delete()
                except Exception:
                    pass
                logger.warning('[xml-cache] deleted zombie xml-refresh job, enqueuing fresh one')
        except Exception:
            pass
        q.enqueue('app.worker.run_xml_refresh', job_timeout=1800, job_id=job_id)
        logger.debug('[xml-cache] enqueued refresh job')
    except Exception:
        logger.exception('[xml-cache] could not enqueue refresh job')


def _cleanup_stale_started_job(q: Queue, job_id: str) -> bool:
    registry = StartedJobRegistry(q.name, connection=q.connection)
    if job_id not in registry:
        return False
    try:
        job = Job.fetch(job_id, connection=q.connection)
    except Exception:
        registry.remove(job_id)
        logger.warning('[rq] removed stale started-job marker for missing job %s', job_id)
        return True

    if job.get_status(refresh=False) != 'started':
        registry.remove(job)
        try:
            job.delete()
        except Exception:
            pass
        logger.warning('[rq] removed stale started-job marker for non-started job %s', job_id)
        return True

    now = datetime.now(timezone.utc)
    started_at = _utc_aware(getattr(job, 'started_at', None))
    last_heartbeat = _utc_aware(getattr(job, 'last_heartbeat', None))
    heartbeat_age = (now - last_heartbeat).total_seconds() if last_heartbeat else None
    started_age = (now - started_at).total_seconds() if started_at else None

    if heartbeat_age is not None and heartbeat_age > _STALE_STARTED_JOB_GRACE_SECONDS:
        registry.remove(job)
        try:
            job.delete()
        except Exception:
            pass
        logger.warning('[rq] removed stale started job %s after %.0fs without heartbeat', job_id, heartbeat_age)
        return True

    if last_heartbeat is None and started_age is not None and started_age > _STALE_STARTED_JOB_GRACE_SECONDS:
        registry.remove(job)
        try:
            job.delete()
        except Exception:
            pass
        logger.warning(
            '[rq] removed stale started job %s after %.0fs without heartbeat metadata',
            job_id,
            started_age,
        )
        return True

    return False


def _scrape_job_ids(source_name: str) -> tuple[str, str]:
    base = f'scrape-{source_name}'
    return base, f'{base}-force-full'


def _scrape_job_already_active(q: Queue, source_name: str) -> bool:
    job_ids = _scrape_job_ids(source_name)
    for job_id in job_ids:
        _cleanup_stale_started_job(q, job_id)
    active_ids = set(q.get_job_ids()) | set(StartedJobRegistry(q.name, connection=q.connection).get_job_ids())
    if any(job_id in active_ids for job_id in job_ids):
        return True
    for job_id in job_ids:
        try:
            job = Job.fetch(job_id, connection=q.connection)
            if job.get_status(refresh=False) in {'queued', 'started', 'deferred', 'scheduled'}:
                return True
        except Exception:
            pass
    return False


def _any_scrapes_active() -> bool:
    """Return True if any scraper jobs are queued or running.

    A manual tvtv-cache-refresh (every due guide station at once) defers
    while this is True, so a started-job marker left behind by a scrape
    worker that died mid-job must not count as "active" forever — reuse the
    same heartbeat-based staleness check _scrape_job_already_active() uses,
    or a single stuck marker would starve it indefinitely.
    """
    try:
        r = redis.from_url(flask_app.config['REDIS_URL'])
        q = Queue('scraper', connection=r)
        queued = [jid for jid in q.get_job_ids() if jid.startswith('scrape-')]
        registry = StartedJobRegistry(q.name, connection=r)
        running = []
        for jid in registry.get_job_ids():
            if not jid.startswith('scrape-'):
                continue
            if _cleanup_stale_started_job(q, jid):
                continue
            running.append(jid)
        return bool(queued or running)
    except Exception:
        return False


def _no_scrapes_pending(current_source_name: str) -> bool:
    """Return True if no other scrape jobs are queued or running.

    When multiple sources share a cron schedule they land in the scraper queue
    back-to-back. Triggering the xml-refresh after the first one finishes means
    the fast worker rebuilds M3U/EPG while the remaining sources haven't written
    their data yet. Deferring until the queue drains ensures one clean rebuild
    captures all sources.
    """
    try:
        r = redis.from_url(flask_app.config['REDIS_URL'])
        q = Queue('scraper', connection=r)
        current_job_ids = set(_scrape_job_ids(current_source_name))
        other_running = [
            jid for jid in StartedJobRegistry(q.name, connection=r).get_job_ids()
            if jid not in current_job_ids
        ]
        queued = [jid for jid in q.get_job_ids() if jid.startswith('scrape-')]
        if other_running or queued:
            logger.debug('[%s] deferring xml refresh — %d scraper job(s) still pending',
                        current_source_name, len(other_running) + len(queued))
            return False
        return True
    except Exception:
        return True  # safe fallback: don't suppress the refresh


def _utc_aware(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def run_scraper(source_name: str, force_full: bool = False):
    with flask_app.app_context():
        db.session.remove()
        from .models import AppSettings
        _app_settings = AppSettings.get()
        _gracenote_auto_fill = getattr(_app_settings, 'gracenote_auto_fill', True)
        source = Source.query.filter_by(name=source_name).first()
        if not source:
            logger.error(f'Source not found: {source_name}')
            return
        if not source.is_enabled:
            logger.info('[%s] Scrape skipped: source disabled', source_name)
            return

        outage_reason = _active_network_outage()
        if outage_reason:
            source.last_error = outage_reason
            db.session.commit()
            logger.warning('[%s] Scrape skipped: %s', source_name, outage_reason)
            return

        scraper_cls = registry.get(source_name)
        if not scraper_cls:
            source.last_error = f'No scraper registered for {source_name}'
            db.session.commit()
            return

        t0 = time.monotonic()
        logger.info('[%s] Scrape job started', source_name)
        scraper = None
        channels = None
        programs = None
        db_channels = None
        epg_input = None
        _progress = _make_progress_writer(source_name)
        try:
            phase_timeouts = dict(getattr(scraper_cls, 'phase_timeouts', {}) or {})
            _env_epg = AppSettings._env_int('SCRAPE_EPG_TIMEOUT')
            if _env_epg:
                # Raise the ceiling only — never lower a source's own override
                # (Roku/Vidaa set epg=900) below what it already needs.
                phase_timeouts['epg'] = max(phase_timeouts.get('epg', 0), _env_epg)

            def _phase_timeout(phase_name: str) -> int | None:
                value = phase_timeouts.get(phase_name)
                return int(value) if value else None

            def _run_phase(phase_name: str, fn, *args, **kwargs):
                timeout_seconds = _phase_timeout(phase_name)
                if not timeout_seconds:
                    return fn(*args, **kwargs)

                def _alarm_handler(_signum, _frame):
                    raise ScrapePhaseTimeoutError(
                        f'[{source_name}] {phase_name} phase timed out after {timeout_seconds}s'
                    )

                previous_handler = signal.getsignal(signal.SIGALRM)
                parent_remaining, _ = signal.getitimer(signal.ITIMER_REAL)
                signal.signal(signal.SIGALRM, _alarm_handler)
                signal.setitimer(signal.ITIMER_REAL, timeout_seconds)
                phase_start = _time.monotonic()
                try:
                    return fn(*args, **kwargs)
                finally:
                    phase_elapsed = _time.monotonic() - phase_start
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    signal.signal(signal.SIGALRM, previous_handler)
                    if parent_remaining > 0:
                        new_remaining = max(1, parent_remaining - phase_elapsed)
                        signal.setitimer(signal.ITIMER_REAL, new_remaining)

            scraper = _run_phase('init', scraper_cls, config=source.config or {})
            scraper._progress_cb = _progress
            refresh_hours = getattr(scraper_cls, 'channel_refresh_hours', 0)

            # Decide whether to skip the channel list fetch this run.
            # If channel_refresh_hours > 0 and we fetched channels within that window,
            # only refresh EPG using the existing DB channel list.
            #
            # This MUST be gated on last_channel_fetch_at, not last_scraped_at:
            # EPG-only runs bump last_scraped_at every scrape_interval, so for any
            # source where scrape_interval < channel_refresh_hours, gating on
            # last_scraped_at meant age_hours never reached the window and
            # fetch_channels() was permanently skipped (channels went stale, only
            # resolve() kept streams alive). last_channel_fetch_at is stamped only
            # when a full channel fetch succeeds. NULL (existing installs / never
            # fetched) → skip_channels stays False → one full fetch, then self-heals.
            skip_channels = False
            if refresh_hours > 0 and source.last_channel_fetch_at:
                last = _utc_aware(source.last_channel_fetch_at)
                age_hours = (datetime.now(timezone.utc) - last).total_seconds() / 3600
                skip_channels = age_hours < refresh_hours
            if force_full:
                skip_channels = False

            # Run pre_run_setup (e.g. auth bootstrap) and persist any config
            # updates (like tokens) immediately — before the long scrape starts —
            # so they survive even if the job times out mid-EPG.
            _progress('bootstrap')
            _run_phase('bootstrap', scraper.pre_run_setup)
            _apply_scraper_config_updates(source, scraper)
            for _pre_attempt in range(3):
                try:
                    db.session.commit()
                    break
                except _SAOperationalError:
                    db.session.rollback()
                    if _pre_attempt == 2:
                        raise
                    time.sleep(5 * (_pre_attempt + 1))

            if skip_channels:
                from app.scrapers.base import ChannelData as _CD
                db_channels = _epg_channels_for_source(source)
                epg_input   = [_CD(source_channel_id=ch.source_channel_id,
                                   name=ch.name,
                                   stream_url=ch.stream_url or '',
                                   slug=ch.slug or '',
                                   guide_key=ch.guide_key) for ch in db_channels]
                enabled_ids = {
                    ch.source_channel_id
                    for ch in db_channels
                    if ch.is_enabled and ch.source_channel_id
                }
                _progress('epg', 0, len(epg_input))
                programs = _run_phase(
                    'epg',
                    scraper.fetch_epg,
                    epg_input,
                    skip_ids=_fresh_epg_sids(source, horizon_hours=12.0 if source.name == 'roku' else 2.0),
                    enabled_ids=enabled_ids,
                )
                for _attempt in range(3):
                    try:
                        _upsert_programs(source, programs, progress_cb=_progress)
                        _apply_scraper_config_updates(source, scraper)
                        _now = datetime.now(timezone.utc)
                        source.last_scraped_at     = _now
                        source.last_epg_success_at = _now
                        source.last_error          = None
                        db.session.commit()
                        break
                    except _SAOperationalError:
                        db.session.rollback()
                        if _attempt == 2:
                            raise
                        _wait = 5 * (_attempt + 1)
                        logger.warning('[%s] DB locked (EPG-only, attempt %d/3), retrying in %ds',
                                       source_name, _attempt + 1, _wait)
                        time.sleep(_wait)
                invalidate_xml_cache()
                elapsed = time.monotonic() - t0
                logger.info('[%s] EPG-only run complete — %d channels, %d programs (%.1fs)',
                            source_name, len(db_channels), len(programs), elapsed)
            else:
                _progress('channels')
                channels = _run_phase('channels', scraper.fetch_channels)

                # Commit channels before running EPG so that a timeout in the EPG
                # phase doesn't discard a successful channel fetch (issue #14 —
                # first-run users on high-latency VPNs ended up with 0 channels).
                _active_geos = None
                if hasattr(scraper, '_geos'):
                    _active_geos = {g.upper() for g in scraper._geos()}
                _upsert_started = datetime.now(timezone.utc)
                _first_scrape = db.session.query(Channel.id).filter(
                    Channel.source_id == source.id).first() is None
                for _attempt in range(3):
                    try:
                        if source.scrape_interval != 0:
                            _upsert_channels(
                                source, channels, _gracenote_auto_fill,
                                active_geos=_active_geos,
                                miss_threshold=getattr(scraper, 'channel_miss_threshold', _CHANNEL_MISS_THRESHOLD),
                                rehome_by_guide_key=getattr(scraper, 'rehome_by_guide_key', False),
                                allow_suspicious_collapse=getattr(scraper, 'allow_suspicious_channel_collapse', False),
                                pinned_channel_ids=getattr(scraper, 'pinned_channel_ids', frozenset()),
                                excluded_channel_ids=getattr(scraper, 'excluded_channel_ids', frozenset()),
                                hide_missing_event_channels=getattr(scraper, 'hide_missing_event_channels', False),
                                kept_channel_ids=scraper.kept_channel_ids,
                            )
                        # Persist scraper config/cache FIRST. persist_*() call
                        # db.session.expire_all(), which DISCARDS unflushed attribute
                        # writes — so the timestamp stamps must come AFTER it (the
                        # EPG-commit path below already orders them this way). Doing it
                        # the other way silently dropped last_channel_fetch_at for every
                        # scraper that queues config/cache updates in the channel phase.
                        _apply_scraper_config_updates(source, scraper)
                        if (source.config or {}).get('first_import_pending') and channels:
                            # A playlist added with "enable all now": that choice
                            # covers this first import only. Anything a later
                            # refresh turns up goes to the review queue.
                            _cfg = dict(source.config)
                            _cfg.pop('first_import_pending', None)
                            source.config = _cfg
                            source.new_channel_policy = 'review'
                        if source.scrape_interval != 0:
                            # Stamp last_scraped_at as soon as channels are committed.
                            # The EPG phase below re-stamps on success, but if it
                            # instead skips/fails (e.g. Roku's session gets rejected
                            # before EPG), the source would otherwise keep a full
                            # channel list while still reporting "Last scraped: Never".
                            source.last_scraped_at = datetime.now(timezone.utc)
                            # Stamp the channel-fetch clock too — this (not
                            # last_scraped_at) gates the channel_refresh_hours skip.
                            # Set only here, on a successful full fetch; EPG-only
                            # runs and failed fetches leave it untouched so the next
                            # scrape retries the full fetch.
                            source.last_channel_fetch_at = source.last_scraped_at
                        db.session.commit()
                        # Clear so the EPG commit's _apply_scraper_config_updates
                        # only persists updates added during the EPG phase, not a
                        # re-merge of the already-committed channel-phase snapshot.
                        if hasattr(scraper, '_pending_config_updates'):
                            scraper._pending_config_updates.clear()
                        if hasattr(scraper, '_pending_cache_updates'):
                            scraper._pending_cache_updates.clear()
                        break
                    except _SAOperationalError as _dbe:
                        db.session.rollback()
                        if _attempt == 2:
                            raise
                        _wait = 5 * (_attempt + 1)
                        logger.warning('[%s] DB locked (channel upsert, attempt %d/3), retrying in %ds',
                                       source_name, _attempt + 1, _wait)
                        time.sleep(_wait)

                # New channels on a FairPlay-HLS / Widevine-DASH source: flag the DRM
                # ones now so their first play already gets Widevine. A source's first
                # scrape (whole lineup new) gets the full stream audit instead — it
                # runs on this same queue, so it starts once this scrape finishes.
                if (_first_scrape and getattr(scraper, 'audit_on_first_scrape', False)
                        and source.scrape_interval != 0):
                    try:
                        from app.routes.tasks import trigger_stream_audit
                        logger.info('[%s] first scrape — queuing a stream audit', source_name)
                        trigger_stream_audit(source_name)
                    except Exception as _audit_exc:
                        logger.warning('[%s] first-scrape stream audit not queued: %s', source_name, _audit_exc)
                elif getattr(scraper, 'probe_new_channels_for_drm', False) and source.scrape_interval != 0:
                    try:
                        _new_ids = [cid for (cid,) in (
                            db.session.query(Channel.id)
                            .filter(Channel.source_id == source.id,
                                    Channel.first_seen_at >= _upsert_started)
                            .all()
                        )]
                        if _new_ids:
                            if len(_new_ids) > _NEW_CHANNEL_DRM_PROBE_MAX:
                                logger.info('[%s] %d new channels — DRM-probing the first %d, '
                                            'the stream audit covers the rest',
                                            source_name, len(_new_ids), _NEW_CHANNEL_DRM_PROBE_MAX)
                            from app.routes.tasks import trigger_new_channel_drm_probe
                            trigger_new_channel_drm_probe(source_name, _new_ids[:_NEW_CHANNEL_DRM_PROBE_MAX])
                    except Exception as _probe_exc:
                        logger.warning('[%s] new-channel DRM probe not queued: %s', source_name, _probe_exc)

                _progress('epg', 0, len(channels))
                # Query enabled_ids after channels are committed so new channels
                # (added just above) are included and get EPG on the first run.
                enabled_ids = {
                    sid for (sid,) in (
                        db.session.query(Channel.source_channel_id)
                        .filter(
                            Channel.source_id == source.id,
                            Channel.is_enabled == True,
                            Channel.source_channel_id != None,
                        )
                        .all()
                    )
                }
                programs = _run_phase(
                    'epg',
                    scraper.fetch_epg,
                    channels,
                    skip_ids=_fresh_epg_sids(source, horizon_hours=12.0 if source.name == 'roku' else 2.0),
                    enabled_ids=enabled_ids,
                )
                for _attempt in range(3):
                    try:
                        _upsert_programs(source, programs, progress_cb=_progress)
                        _apply_scraper_config_updates(source, scraper)
                        _now = datetime.now(timezone.utc)
                        source.last_scraped_at     = _now
                        source.last_epg_success_at = _now
                        source.last_error          = None
                        db.session.commit()
                        break
                    except _SAOperationalError as _dbe:
                        db.session.rollback()
                        if _attempt == 2:
                            raise
                        _wait = 5 * (_attempt + 1)
                        logger.warning('[%s] DB locked (attempt %d/3), retrying in %ds',
                                       source_name, _attempt + 1, _wait)
                        time.sleep(_wait)
                invalidate_xml_cache()
                elapsed = time.monotonic() - t0
                logger.info('[%s] Scrape complete — %d channels, %d programs (%.1fs)',
                            source_name, len(channels), len(programs), elapsed)
                if source_name == 'whale':
                    _enqueue_whale_detail_fill()
                if scraper.retry_soon:
                    minutes = _schedule_scrape_retry(source_name)
                    if minutes:
                        logger.info('[%s] Scraping again in %d minutes: the listing was incomplete', source_name, minutes)
                else:
                    _clear_scrape_retry(source_name)
                logo_urls = [ch.logo_url for ch in channels if ch.logo_url]
                if logo_urls:
                    # Publish the phase change immediately so the UI does not sit
                    # on "EPG 100%" while the first cache callback is still pending.
                    _progress('logos', 0, len(set(logo_urls)))
                _prewarm_logos(source_name, logo_urls, progress_cb=_progress)
            _progress('done')
        except ScrapeSkipError as e:
            elapsed = time.monotonic() - t0
            message = str(e)
            if isinstance(e, ScrapeRetrySoonError):
                minutes = _schedule_scrape_retry(source_name)
                message += (f' Keeping the current channels; trying again in {minutes} minutes.' if minutes
                            else ' Keeping the current channels until the next scheduled scrape.')
            logger.warning('[%s] Scrape skipped after %.1fs: %s', source_name, elapsed, message)
            db.session.rollback()
            _apply_scraper_config_updates(source, scraper)
            source.last_error = message
            db.session.commit()
            _progress('done')
        except ScrapePhaseTimeoutError as e:
            elapsed = time.monotonic() - t0
            logger.error('[%s] Scrape aborted after %.1fs: %s', source_name, elapsed, e)
            db.session.rollback()
            _apply_scraper_config_updates(source, scraper)
            source.last_error = str(e)
            db.session.commit()
            _progress('done')
        except TVENotAuthorizedError as e:
            # A known, understood condition (e.g. the configured MVPD isn't a
            # participating provider for this network) — the stream audit
            # already logs the exact same exception at INFO with no
            # traceback (see _audit_progress's not_authorized handling); the
            # scrape path should be just as quiet instead of an ERROR-level
            # full traceback for something that isn't a surprise.
            elapsed = time.monotonic() - t0
            logger.info('[%s] Scrape skipped after %.1fs: not authorized — %s', source_name, elapsed, e)
            db.session.rollback()
            _apply_scraper_config_updates(source, scraper)
            source.last_error = str(e)
            db.session.commit()
            _progress('done')
        except Exception as e:
            elapsed = time.monotonic() - t0
            if signin_needed(e):
                # Nobody has signed in to this TVE source yet, or its sign-in lapsed:
                # expected, and the message already says what to do. One INFO line,
                # no traceback.
                logger.info('[%s] Scrape skipped after %.1fs: sign-in needed — %s', source_name, elapsed, e)
                db.session.rollback()
                _apply_scraper_config_updates(source, scraper)
                source.last_error = str(e)
                db.session.commit()
                _progress('done')
                return
            if _is_transient_network_error(e):
                reason = _network_error_summary(e)
                _mark_network_outage(reason)
                logger.warning('[%s] Scrape skipped after %.1fs due to transient network failure: %s',
                               source_name, elapsed, reason)
                db.session.rollback()
                _apply_scraper_config_updates(source, scraper)
                source.last_error = reason
                db.session.commit()
                _progress('done')
                return
            logger.exception('[%s] Scrape failed after %.1fs', source_name, elapsed)
            # Rollback any partial writes before recording the error, otherwise
            # the commit below will fail if the session is in a dirty/locked state.
            db.session.rollback()
            _apply_scraper_config_updates(source, scraper)
            source.last_error = str(e)
            try:
                db.session.commit()
            except Exception:
                logger.warning('[%s] Could not persist last_error to DB', source_name)
            _progress('done')
        finally:
            # Unconditional (not just on the success path) — a scrape pile-up's
            # deferred startup refresh must still fire once the queue drains
            # even if the LAST job to finish hit an exception (e.g. not
            # authorized, DB lock exhausted); otherwise M3U/EPG output stays
            # stale until that source's next scheduled cycle. Idempotent/
            # dedup-safe (see _enqueue_xml_refresh_job), so this is harmless
            # alongside any other trigger.
            try:
                if _no_scrapes_pending(source_name):
                    _enqueue_xml_refresh_job()
            except Exception:
                logger.warning('[%s] deferred xml-refresh check failed', source_name, exc_info=True)
            channels = None
            programs = None
            db_channels = None
            epg_input = None
            scraper = None
            gc.collect()
            try:
                _ctypes.CDLL('libc.so.6').malloc_trim(0)
            except Exception:
                pass


def _iter_exception_chain(exc: Exception):
    seen = set()
    current = exc
    while current and id(current) not in seen:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def _is_transient_network_error(exc: Exception) -> bool:
    return is_transient_network_error(exc)


def _is_ssl_handshake_failure(exc: Exception) -> bool:
    return is_ssl_handshake_failure(exc)


def _network_error_summary(exc: Exception) -> str:
    for err in _iter_exception_chain(exc):
        text = str(err).strip()
        lowered = text.lower()
        if 'network is unreachable' in lowered:
            return 'Network unavailable: no route to the internet. FastChannels will retry automatically.'
        if 'temporary failure in name resolution' in lowered or 'failed to resolve' in lowered or 'err_name_not_resolved' in lowered:
            return 'Network unavailable: DNS resolution failed. FastChannels will retry automatically.'
    return 'Network unavailable: transient connectivity failure. FastChannels will retry automatically.'


def _mark_network_outage(reason: str, cooldown_seconds: int = 90) -> None:
    global _NETWORK_OUTAGE_UNTIL, _NETWORK_OUTAGE_REASON
    _NETWORK_OUTAGE_UNTIL = time.monotonic() + cooldown_seconds
    _NETWORK_OUTAGE_REASON = reason


def _active_network_outage() -> str | None:
    if time.monotonic() < _NETWORK_OUTAGE_UNTIL:
        return _NETWORK_OUTAGE_REASON
    return None


def _drm_bridge_mode_for(source_name: str) -> bool:
    """Whether a DRM channel on this source should be kept active + bridged rather
    than disabled — true if EITHER the PrismCast bridge or the FastChannels Player
    bridge can plausibly serve it. Caller still gates on _bridge_capable (scraper has
    license_url) separately. See drm_bridge.drm_bridge_mode_for for details."""
    from app.drm_bridge import drm_bridge_mode_for
    return drm_bridge_mode_for(source_name)


def _active_bridge_label(source_name: str) -> str:
    """Which bridge(s) a just-flagged channel on this source is actually reachable
    through right now — PrismCast, FastChannels Player, or both. See
    drm_bridge.active_bridge_label for details."""
    from app.drm_bridge import active_bridge_label
    return active_bridge_label(source_name)


# disable_reason values FastChannels sets itself when a stream stops working.
# When the audit later finds the stream working again, both are undone. A channel
# the user disabled by hand has no reason and is_active still True, so it is
# never touched here.
_AUTO_RECOVERABLE_REASONS = ('Dead', 'NotAuthorized')

# Report-row statuses the bulk audit counts in `checked` (every such row
# is appended after a checked += 1). The recheck reconciliation and both
# prune paths key off this one set — keep it in step with the bulk writers.
_COUNTED_STATUSES = ('unavailable', 'vod', 'drm', 'drm_bridge')


def _recompute_row_counters(summary: dict, rows) -> None:
    """Recompute the summary's row-status counters from report rows.
    `errors` is deliberately NOT recomputed: the bulk audit increments it
    for failures that write no row (transient resolve failures, cooldown
    opt-outs, empty resolves), so the row count would understate it."""
    for _key, _st in (('unavailable', 'unavailable'),
                      ('not_authorized', 'not-authorized'),
                      ('vod', 'vod'), ('flagged', 'drm'),
                      ('bridged', 'drm_bridge'), ('dead', 'dead'),
                      ('skipped_403', 'rate-limited')):
        summary[_key] = sum(1 for c in rows if c.get('status') == _st)


def _unavailable_row_status(ch) -> str:
    """Report-row status for a StreamUnavailableError verdict.

    A channel disabled by an earlier verdict stays disabled (the audit
    leaves its flags untouched) — keep that verdict and count it, rather
    than relabelling it "unavailable" and hiding that it is still off:
    Dead -> 'dead', NotAuthorized -> 'not-authorized', VOD -> 'vod',
    DRM:* -> 'drm', AuditError:* -> 'error'. An active channel (or one
    whose disable reason is none of those) is a genuine 'unavailable'.
    """
    reason = ch.disable_reason or ''
    if reason == 'Dead':
        return 'dead'
    if reason == 'NotAuthorized':
        return 'not-authorized'
    if reason == 'VOD':
        return 'vod'
    if reason.startswith('DRM'):
        return 'drm'
    if reason.startswith('AuditError'):
        return 'error'
    return 'unavailable'


def _reactivate_recovered(ch) -> None:
    """Undo an automatic disable once the audit sees the stream work again."""
    if ch.disable_reason in _AUTO_RECOVERABLE_REASONS:
        ch.auto_enable()
    if not ch.is_active:
        ch.is_active = True
        ch.disable_reason = None
        logger.info('[audit] re-activated previously disabled channel: %s', ch.name)


def run_stream_audit(source_name: str, scope: str = 'linear'):
    """
    Stream Audit — resolves selected channels (active and previously dead/VOD) via
    the scraper, fetches the HLS manifest using the scraper's session (so
    source-specific headers like Origin/Referer are included), drills master →
    variant playlist, and checks for dead streams, VOD-only content, and
    SAMPLE-AES DRM encryption.  Flagged channels are marked is_active=False so
    they drop out of M3U/EPG output; previously-dead channels that pass are
    re-activated automatically.
    """
    if scope not in ('linear', 'all'):
        raise ValueError(f'Invalid stream audit scope: {scope}')
    with flask_app.app_context():
        source = Source.query.filter_by(name=source_name).first()
        if not source:
            logger.error('[audit] source not found: %s', source_name)
            return
        if not source.is_enabled:
            logger.info('[audit] %s: source disabled, skipping', source_name)
            return

        scraper_cls = registry.get(source_name)
        if not scraper_cls or not getattr(scraper_cls, 'stream_audit_enabled', False):
            logger.info('[audit] %s: stream audit not enabled for this source, skipping', source_name)
            return

        from app.scrapers.base import missing_audit_config
        _missing = missing_audit_config(scraper_cls, source.config)
        if _missing:
            _skip_msg = f"Required config missing: {', '.join(_missing)}"
            logger.warning('[audit] %s: %s — skipping audit', source_name, _skip_msg)
            persist_source_cache_updates(source.id, {'last_audit_result': {
                'skipped_reason': _skip_msg,
                'ts': datetime.now(timezone.utc).isoformat(),
            }})
            return

        scraper = scraper_cls(config=source.config or {})
        try:
            scraper.pre_run_setup()
        except Exception as _pre_exc:
            logger.debug('[audit] pre_run_setup failed (non-fatal): %s', _pre_exc)

        # Fail fast on a source-wide problem (e.g. bad credentials) instead of
        # letting every channel's resolve() hit it and tripping the 20-error
        # abort with a vague "20 errors" summary.
        _pf_failure = None
        try:
            scraper.audit_preflight()
        except Exception as _pf_exc:
            if never_signed_in(_pf_exc):
                # No sign-in has been made: not a broken sign-in to report and stop
                # on. Go on to the channels so the ones that play stay on and the
                # ones that need a sign-in are switched off (NotAuthorized).
                logger.info('[audit] %s: not signed in — checking each channel anyway', source_name)
            else:
                _pf_failure = _pf_exc
        if _pf_failure is not None:
            _skip_msg = f'Sign-in failed — {str(_pf_failure).strip() or type(_pf_failure).__name__}'
            _geo_hint = _outside_us_hint_for(source)
            if _geo_hint:
                _skip_msg += f' ({_geo_hint})'
            logger.warning('[audit] %s: %s — skipping audit', source_name, _skip_msg)
            persist_source_cache_updates(source.id, {'last_audit_result': {
                'skipped_reason': _skip_msg,
                'ts': datetime.now(timezone.utc).isoformat(),
            }})
            return

        # Some scrapers (e.g. Tubi) need a full channel fetch before auditing
        # to warm their URL cache and establish the correct session cookies.
        # Without this, per-channel resolve() calls lack session context and
        # CDN requests return 422.
        if getattr(scraper_cls, 'scrape_before_audit', False):
            logger.info('[audit] %s: pre-audit channel refresh to warm URL cache…', source_name)
            try:
                scraper.fetch_channels()
            except Exception as _refresh_exc:
                logger.warning('[audit] %s: pre-audit refresh failed (non-fatal): %s', source_name, _refresh_exc)

        # Sources such as DirecTV are intrinsically bridge-only. Re-sync before
        # auditing so a prior generic audit or manual state drift cannot leave
        # channels out of the bridge feed.
        _sync_intrinsic_drm_bridge(source)
        db.session.commit()

        channels_query = source.channels
        if hasattr(Channel, 'retire_at'):
            channels_query = channels_query.filter(
                or_(Channel.retire_at.is_(None), Channel.retire_at > datetime.now(timezone.utc))
            )
        audit_candidates = channels_query.filter(
            db.or_(
                Channel.is_active == True,
                Channel.disable_reason.in_(['Dead', 'VOD', 'NotAuthorized']),
                Channel.disable_reason.like('AuditError:%'),
                # DRM-disabled channels need re-checking too, not just a one-time flag:
                # a source can become bridge-trusted (DRM_BRIDGE_TRUSTED_SOURCES or the
                # PrismCast toggle) after these were legacy-disabled, and without this
                # they'd sit excluded from every future audit forever, never picking up
                # the bridge branch below.
                Channel.disable_reason == 'DRM',
                Channel.disable_reason.like('DRM:%'),
            )
        )
        # Channels the source's own filter leaves out are listed in the report
        # with its reason, so the modal doesn't look like it lost them.
        _narrowed = scraper.audit_candidates(audit_candidates)
        skipped_by_source = []
        if _narrowed is not audit_candidates:
            _kept_ids = {cid for (cid,) in _narrowed.with_entities(Channel.id)}
            skipped_by_source = [
                {'id': cid, 'name': name, 'status': 'skipped', 'reason': scraper_cls.audit_skip_reason}
                for cid, name in audit_candidates.with_entities(Channel.id, Channel.name).order_by(Channel.name)
                if cid not in _kept_ids
            ]
        audit_candidates = _narrowed
        skipped_events = 0
        if scope == 'linear':
            skipped_events = audit_candidates.filter(event_channel_clause()).count()
            audit_candidates = audit_candidates.filter(~event_channel_clause())
        channels = audit_candidates.all()
        total    = len(channels)
        _audit_ids = [ch.id for ch in channels]
        checked  = 0
        flagged  = 0
        bridged  = 0   # DRM channels kept active and routed via the PrismCast bridge
        dead     = 0
        vod      = 0
        not_authorized = 0
        errors   = 0
        skipped_403 = 0
        unavailable = 0  # events due but not up yet (StreamUnavailableError) — expected, shown separately
        # A DRM (FairPlay) channel is bridged — kept active + marked requires_drm_bridge so
        # it flows into a bridge feed — only when BOTH some bridge mode is on (PrismCast
        # globally, or FastChannels Player for its trusted sources) AND the source has
        # license handling.
        # Otherwise it keeps the legacy disable behavior (is_active=False). Default-off
        # means users with neither bridge configured are unaffected.
        _bridge_capable = bool(getattr(scraper_cls, 'license_url', None))
        _drm_bridge_mode = _drm_bridge_mode_for(source_name)
        # Sources that declare this are unconditionally DRM on every channel, by the
        # scraper's own static knowledge — not something to re-derive from a live
        # manifest fetch every audit cycle. A single fetch landing mid-ad-break (SSAI
        # splices in genuinely clear ad segments on an otherwise-encrypted live
        # channel — confirmed live 2026-09-12 on warner_tve: the play-time check found
        # real Widevine DRM, the audit ~4 minutes later found none, same channel) would
        # otherwise read as "clear," wrongly clearing requires_drm_bridge and exposing
        # an undecryptable stream to normal clients. Below, this only widens the
        # DRM-positive branch's trigger condition; the exact drm_type is still read
        # from the manifest when present, and only defaults when the flag forced it.
        _always_drm = getattr(scraper_cls, 'all_channels_require_drm_bridge', False)
        consecutive_errors = 0
        consecutive_skipped_403 = 0  # geo-block detector
        consecutive_transient_errors = 0  # resolve-timeout detector
        aborted_reason = None  # set just before any early-abort break below
        scanned = 0
        report_channels = list(skipped_by_source)
        _audit_ignore_4xx = getattr(scraper_cls, 'audit_ignore_4xx', False)
        _audit_ignore_vod = getattr(scraper_cls, 'audit_ignore_vod', False)

        logger.info('[audit] %s: checking %d channels (scope=%s, events skipped=%d)…',
                    source_name, total, scope, skipped_events)

        # Live progress → Redis key audit:progress:{source_name}
        _audit_key = f'audit:progress:{source_name}'
        try:
            _redis_audit = redis.from_url(flask_app.config['REDIS_URL'])
            _redis_audit.ping()
        except Exception:
            _redis_audit = None

        import json as _json_audit
        def _audit_progress(done, total_, flagged_=0, dead_=0, vod_=0, errors_=0, skipped_403_=0, phase='checking',
                             not_authorized_=0, unavailable_=0, cooldown_override: tuple | None = None):
            if not _redis_audit:
                return
            try:
                if phase == 'done':
                    _redis_audit.delete(_audit_key)
                else:
                    # Surface any active rate-limit cooldown so the audit modal can show
                    # the paused state instead of freezing. Two sources for this:
                    #  - a scraper-level cooldown (e.g. Roku 403) the scraper tracks itself
                    #    across the whole audit run via _cooldown_active/_remaining/_reason
                    #  - cooldown_override: this loop's own generic per-request 403/429/5xx
                    #    backoff (see the retry block below) — loop-local, not scraper state,
                    #    so it's passed in directly as (remaining_seconds, reason) instead.
                    _cd_remaining = None
                    _cd_reason = None
                    if cooldown_override:
                        _cd_remaining, _cd_reason = cooldown_override
                    else:
                        _cd_active = getattr(scraper, '_cooldown_active', None)
                        if callable(_cd_active) and _cd_active():
                            _cd_rem_fn = getattr(scraper, '_cooldown_remaining', None)
                            _cd_remaining = int(_cd_rem_fn()) if callable(_cd_rem_fn) else None
                            _cd_reason = getattr(scraper, '_cooldown_reason', None)
                    _redis_audit.setex(_audit_key, 600, _json_audit.dumps({
                        'phase': phase, 'done': done, 'total': total_,
                        'scope': scope, 'skipped_events': skipped_events,
                        'flagged': flagged_, 'dead': dead_, 'vod': vod_, 'errors': errors_,
                        'skipped_403': skipped_403_,
                        'not_authorized': not_authorized_,
                        'unavailable': unavailable_,
                        'cooldown_remaining': _cd_remaining,
                        'cooldown_reason': _cd_reason,
                        'current_index': getattr(_audit_progress, '_current_index', None),
                        'current_channel': getattr(_audit_progress, '_current_channel', None),
                        'ts': _time.time(),
                    }))
            except Exception:
                pass

        _audit_progress(0, total)

        def _mark_audit_error_inactive(channel, reason):
            channel.is_active = False
            channel.disable_reason = reason

        # Brief warmup pause — gives any residual rate-limit ban time to clear
        _time.sleep(5)

        # Use the scraper's own session so source-specific headers (Origin, Referer,
        # auth tokens, etc.) are included in every CDN request.
        sess = scraper.session
        _audit_channel_timeout = int(getattr(scraper_cls, "audit_channel_timeout_seconds", 20 if source_name == "plex" else 0) or 0)
        for i, ch in enumerate(channels, 1):
            scanned = i
            try:
                _audit_item_t0 = _time.monotonic()
                _audit_verbose = source_name == 'plex'
                if _audit_verbose:
                    logger.debug('[audit-debug] %s %d/%d start id=%s name=%s url=%s',
                                source_name, i, total, ch.source_channel_id, ch.name, (ch.stream_url or '')[:120])
                _audit_progress._current_index = i
                _audit_progress._current_channel = ch.name
                _audit_progress(i - 1, total, flagged, dead, vod, errors, skipped_403, not_authorized_=not_authorized, unavailable_=unavailable)
                # Resolve the raw stream URL. Use audit_resolve() if the scraper
                # provides a lighter-weight bulk-check variant (e.g. Plex skips tune).
                _resolve = resolver_for_audit(getattr(scraper, 'audit_resolve', scraper.resolve))
                _resolve_t0 = _time.monotonic()
                try:
                    resolved_url = _run_with_signal_timeout(
                        f"[audit] {source_name} {i}/{total} resolve {ch.name}",
                        _audit_channel_timeout,
                        lambda: _resolve(ch.stream_url),
                    )
                    if _audit_verbose:
                        logger.debug('[audit-debug] %s %d/%d resolved in %.2fs -> %s',
                                    source_name, i, total, _time.monotonic() - _resolve_t0, (resolved_url or '')[:160])
                except StreamDeadError as dead_exc:
                    ch.is_active      = False
                    ch.is_enabled     = False
                    ch.disable_reason = 'Dead'
                    dead += 1
                    consecutive_errors = 0
                    report_channels.append({
                        'id': ch.id,
                        'name': ch.name,
                        'status': 'dead',
                        'reason': _audit_reason_from_exception(dead_exc),
                    })
                    logger.info('[audit] dead stream: %s  (confirmed by scraper)', ch.name)
                    continue
                except TVENotAuthorizedError as auth_exc:
                    ch.is_active = False
                    ch.is_enabled = False
                    ch.disable_reason = 'NotAuthorized'
                    not_authorized += 1
                    consecutive_errors = 0
                    consecutive_transient_errors = 0
                    report_channels.append({
                        'id': ch.id,
                        'name': ch.name,
                        'status': 'not-authorized',
                        'reason': _audit_reason_from_exception(auth_exc),
                    })
                    logger.info('[audit] not authorized: %s  (%s)', ch.name, auth_exc)
                    continue
                except StreamUnavailableError as unavail_exc:
                    # Expected right now (event not started / late start / in
                    # its end-grace tail), not a failure: no error-budget cost,
                    # counters reset like the other expected verdicts. Two
                    # raise paths can land here: audit_resolve's cached-start
                    # pre-start raise, and resolve's manifest-probe refusal
                    # (404/410, or 5xx inside the grace window).
                    # A channel disabled by an earlier verdict stays disabled
                    # (we leave its flags untouched) — keep that verdict and,
                    # for the auto-recoverable ones, its Re-enable button,
                    # instead of relabelling it "unavailable" and hiding that
                    # it is still off. Counters must match the row status:
                    # dead/not-authorized/error count toward their own
                    # counter only; vod/drm ALSO count in `checked` (every
                    # other vod/drm write follows a checked += 1 — see
                    # _COUNTED_STATUSES); a genuine unavailable counts
                    # checked+unavailable, exactly once.
                    consecutive_errors = 0
                    consecutive_skipped_403 = 0
                    consecutive_transient_errors = 0
                    status = _unavailable_row_status(ch)
                    if status == 'not-authorized':
                        not_authorized += 1
                    elif status == 'dead':
                        dead += 1
                    elif status == 'vod':
                        # Every other vod/drm write follows a checked += 1
                        # and the recheck counted set assumes it, so count
                        # this one the same way or ok drops by one for good.
                        checked += 1
                        vod += 1
                    elif status == 'drm':
                        checked += 1
                        flagged += 1
                    elif status == 'error':
                        errors += 1
                    else:
                        checked += 1
                        unavailable += 1
                    report_channels.append({
                        'id': ch.id,
                        'name': ch.name,
                        'status': status,
                        'reason': _audit_reason_from_exception(unavail_exc),
                    })
                    logger.info('[audit] unavailable (expected): %s (%s)', ch.name, unavail_exc)
                    continue
                except Exception as re_exc:
                    if _is_transient_network_error(re_exc):
                        logger.warning('[audit] transient resolve failure for %s: %s', ch.name, re_exc)
                        errors += 1
                        consecutive_transient_errors += 1
                        if consecutive_transient_errors >= 20:
                            logger.warning('[audit] %s: %d consecutive transient resolve failures — '
                                           'source API may be unreachable, aborting audit.',
                                           source_name, consecutive_transient_errors)
                            aborted_reason = '%d consecutive transient resolve failures (source API unreachable)' % consecutive_transient_errors
                            break
                        continue
                    # If the scraper entered a rate-limit cooldown, wait it out rather
                    # than burning through the consecutive-error budget on channels that
                    # will all fail until the cooldown expires. Opt-out via
                    # _cooldown_wait_in_audit = False (see MvpdCooldownMixin): built for
                    # Roku's cooldown, which is short and reliably clears on its own —
                    # actively sleeping through it and retrying is the right move there.
                    # DIRECTV's MVPD cooldown (2026-08-17) isn't reliably clearing within
                    # any one audit's patience, and since a retry that fails re-arms a
                    # fresh cooldown, this loop was sleeping through and retrying EVERY
                    # remaining channel — one 4-channel audit took ~9 minutes of pure
                    # waiting for zero benefit. Scrapers that opt out still show cooldown
                    # state in the modal (that's _audit_progress's own independent check
                    # above, not this loop) — they just fail each channel immediately
                    # instead of blocking the whole audit on a cooldown that isn't
                    # expected to clear soon.
                    _cooldown_active = getattr(scraper, '_cooldown_active', None)
                    _cooldown_remaining = getattr(scraper, '_cooldown_remaining', None)
                    if callable(_cooldown_active) and _cooldown_active():
                        if not getattr(scraper, '_cooldown_wait_in_audit', True):
                            errors += 1
                            continue
                        wait = int((_cooldown_remaining() if callable(_cooldown_remaining) else 60) + 2)
                        logger.warning('[audit] %s: rate-limit cooldown active — waiting %ds',
                                       source_name, wait)
                        # Sleep in short slices, refreshing the progress heartbeat each
                        # time so the audit modal shows a live "paused — cooldown" state
                        # instead of going stale (the status endpoint drops us after 90s
                        # without a heartbeat). Resume early if the cooldown clears.
                        _waited = 0
                        while _waited < wait:
                            _audit_progress(i - 1, total, flagged, dead, vod, errors,
                                            skipped_403, phase='cooldown', not_authorized_=not_authorized, unavailable_=unavailable)
                            _time.sleep(min(15, wait - _waited))
                            _waited += 15
                            if not _cooldown_active():
                                break
                        errors += 1
                        continue
                    if _is_geo_block_error(re_exc):
                        # 403/451 (and scrapers that raise ScrapeSkipError for the same
                        # reason, e.g. LocalNow) are IP-level geo/legal blocks — skip,
                        # don't penalize (GH #22).
                        skipped_403 += 1
                        consecutive_skipped_403 += 1
                        consecutive_errors = 0
                        report_channels.append({
                            'id': ch.id,
                            'name': ch.name,
                            'status': 'rate-limited',
                            'reason': _audit_reason_from_exception(re_exc),
                        })
                        logger.info('[audit] %s: resolve hit a geo/legal block for %s, skipping: %s',
                                    source_name, ch.name, re_exc)
                        if consecutive_skipped_403 >= 30:
                            logger.warning('[audit] %s: %d consecutive geo-blocked responses (HTTP 403/451/452) — '
                                           'aborting audit.',
                                           source_name, consecutive_skipped_403)
                            aborted_reason = '%d consecutive geo-blocked responses (HTTP 403/451/452)' % consecutive_skipped_403
                            break
                        continue
                    logger.warning('[audit] resolve failed for %s: %s', ch.name, re_exc)
                    errors += 1
                    consecutive_errors += 1
                    report_channels.append({
                        'id': ch.id,
                        'name': ch.name,
                        'status': 'error',
                        'reason': _audit_reason_from_exception(re_exc),
                    })
                    if consecutive_errors >= 20:
                        logger.error('[audit] %s: 20 consecutive errors — aborting.', source_name)
                        aborted_reason = '20 consecutive errors — last: ' + _audit_reason_from_exception(re_exc)
                        break
                    continue

                # audit_resolve() may return an opaque internal URL (e.g. stirr://)
                # as a sentinel meaning "channel confirmed alive, skip manifest fetch".
                # None means the scraper could not resolve the URL (e.g. PRS failure).
                if not resolved_url:
                    errors += 1
                    consecutive_errors += 1
                    logger.warning('[audit] %s: resolve() returned None for %s', source_name, ch.name)
                    if consecutive_errors >= 20:
                        logger.error('[audit] %s: 20 consecutive errors — aborting.', source_name)
                        aborted_reason = '20 consecutive errors — last: resolve returned nothing'
                        break
                    continue
                if not resolved_url.startswith('http'):
                    checked += 1
                    consecutive_errors = 0
                    consecutive_skipped_403 = 0
                    consecutive_transient_errors = 0
                    _reactivate_recovered(ch)
                    # Opaque-URL scrapers (stirr/xumo/roku/localnow/plex) confirm
                    # liveness without fetching the manifest, so stream_info (the
                    # resolution/codec badge) would otherwise never be populated by an
                    # audit. Backfill it once when missing via a play-time resolve +
                    # master parse, so a fresh audit fills in absent resolution badges.
                    # Best-effort: skip non-HLS sources (e.g. Amazon DASH/DRM) and
                    # swallow any failure so it never affects the liveness verdict.
                    if ch.stream_info is None and (ch.stream_type or 'hls').lower() == 'hls':
                        try:
                            play_url = scraper.resolve(ch.stream_url)
                            if play_url and play_url.startswith('http'):
                                # Some opaque-URL scrapers (e.g. Stirr's weathernationtv
                                # CDN) front legacy-cipher hosts that reject the audit
                                # session's default SECLEVEL=2 handshake. Prefer the
                                # scraper's lax-TLS CDN session — the same one the play
                                # proxy uses — so the badge backfill matches playback.
                                _cdn = getattr(scraper, '_cdn_session', None) or sess
                                rinfo = _cdn.get(play_url, timeout=12, allow_redirects=True)
                                if rinfo.status_code == 200 and '#EXT-X-STREAM-INF' in rinfo.text:
                                    si = _parse_stream_info(rinfo.text)
                                    if si:
                                        ch.stream_info = si
                                        logger.debug('[audit] backfilled stream_info for %s: %s',
                                                     ch.name, si.get('max_resolution') or '?')
                        except Exception as _si_exc:
                            logger.debug('[audit] stream_info backfill failed for %s: %s',
                                         ch.name, _si_exc)
                    logger.debug('[audit] %s: opaque URL — existence confirmed by scraper, skipping manifest fetch', ch.name)
                    continue

                _manifest_t0 = _time.monotonic()
                try:
                    r = _run_with_signal_timeout(
                        f"[audit] {source_name} {i}/{total} manifest {ch.name}",
                        _audit_channel_timeout,
                        lambda: sess.get(resolved_url, timeout=15, allow_redirects=True),
                    )
                    if _audit_verbose:
                        logger.debug('[audit-debug] %s %d/%d manifest in %.2fs status=%s bytes=%s final=%s',
                                    source_name, i, total, _time.monotonic() - _manifest_t0, r.status_code, len(r.content), (r.url or '')[:160])
                except Exception as req_exc:
                    if _is_ssl_handshake_failure(req_exc):
                        ch.is_active      = False
                        ch.is_enabled     = False
                        ch.disable_reason = 'Dead'
                        dead += 1
                        consecutive_errors = 0
                        report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'dead', 'reason': 'SSL'})
                        logger.info('[audit] dead stream: %s  (SSL handshake rejected by server)', ch.name)
                        continue
                    if _is_transient_network_error(req_exc):
                        # DNS failure after we've already checked several channels means
                        # the network is fine but this specific hostname doesn't resolve —
                        # treat as dead.  If checked < 5 we may be in a full network
                        # outage, so keep it transient to avoid false mass-kills.
                        dns_markers = ('name resolution', 'failed to resolve',
                                       'temporary failure in name resolution',
                                       'err_name_not_resolved', 'nameresolut')
                        exc_text = str(req_exc).lower()
                        is_dns = any(m in exc_text for m in dns_markers)
                        if is_dns and checked >= 5:
                            ch.is_active      = False
                            ch.is_enabled     = False
                            ch.disable_reason = 'Dead'
                            dead += 1
                            consecutive_errors = 0
                            report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'dead', 'reason': 'DNS'})
                            logger.info('[audit] dead stream: %s  (hostname does not resolve)', ch.name)
                        else:
                            logger.warning('[audit] transient manifest fetch failure for %s: %s', ch.name, req_exc)
                            errors += 1
                        continue
                    raise

                if r.status_code in (403, 429, 500, 502, 503, 504):
                    # 403 is an IP-level geo-block; a long sleep won't help, but a
                    # brief one (10s) avoids hammering the CDN on the first few hits
                    # before we decide it's a persistent block.  429/5xx get the full
                    # graduated backoff as before.
                    if r.status_code == 403 and consecutive_skipped_403 < 5:
                        _audit_progress(i - 1, total, flagged, dead, vod, errors, skipped_403,
                                         not_authorized_=not_authorized, unavailable_=unavailable,
                                         cooldown_override=(10, 'HTTP 403 — geo-block check'))
                        _time.sleep(10)
                    elif r.status_code != 403 and consecutive_skipped_403 < 5:
                        wait = 30 + skipped_403 * 5
                        logger.warning('[audit] %s rate-limited (%d), backing off %ds…',
                                       source_name, r.status_code, wait)
                        _audit_progress(i - 1, total, flagged, dead, vod, errors, skipped_403,
                                         not_authorized_=not_authorized, unavailable_=unavailable,
                                         cooldown_override=(min(wait, 30), f'HTTP {r.status_code} — rate-limited'))
                        _time.sleep(min(wait, 30))
                    r = _run_with_signal_timeout(
                        f"[audit] {source_name} {i}/{total} manifest-retry {ch.name}",
                        _audit_channel_timeout,
                        lambda: sess.get(resolved_url, timeout=15, allow_redirects=True),
                    )

                if r.status_code in (400, 404, 410, 422):
                    if _audit_ignore_4xx:
                        checked += 1
                        consecutive_errors = 0
                        consecutive_skipped_403 = 0
                        continue
                    ch.is_active      = False
                    ch.is_enabled     = False
                    ch.disable_reason = 'Dead'
                    dead += 1
                    consecutive_errors = 0
                    consecutive_skipped_403 = 0
                    report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'dead', 'reason': f'HTTP {r.status_code}'})
                    logger.info('[audit] dead stream: %s  (HTTP %d)', ch.name, r.status_code)
                    continue

                if r.status_code in (*_GEO_BLOCK_STATUS_CODES, 429, 500, 502, 503, 504):
                    # Still rate-limited or transient server error after backoff —
                    # skip without penalising the consecutive-error budget.
                    # 500/502/504 are CDN hiccups, not stream problems. 451 is
                    # permanent so it's deliberately excluded from the backoff tuple above.
                    skipped_403 += 1
                    consecutive_skipped_403 += 1
                    consecutive_errors = 0
                    report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'rate-limited', 'reason': f'HTTP {r.status_code}'})
                    logger.info('[audit] %s transient error (%d) after backoff, skipping',
                                ch.name, r.status_code)
                    if consecutive_skipped_403 >= 30:
                        logger.warning('[audit] %s: %d consecutive geo-blocked responses (HTTP 403/451/452) — '
                                       'aborting audit.',
                                       source_name, consecutive_skipped_403)
                        aborted_reason = '%d consecutive geo-blocked responses (HTTP 403/451/452)' % consecutive_skipped_403
                        break
                    continue

                if r.status_code != 200:
                    _mark_audit_error_inactive(ch, f'AuditError: HTTP {r.status_code}')
                    logger.warning('[audit] error: %s (HTTP %d) — marked inactive', ch.name, r.status_code)
                    errors += 1
                    consecutive_errors += 1
                    consecutive_skipped_403 = 0
                    report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'error', 'reason': f'HTTP {r.status_code}'})
                    if consecutive_errors >= 20:
                        logger.error('[audit] %s: 20 consecutive errors — aborting. '
                                     'Source may be rate-limiting or down.', source_name)
                        aborted_reason = '20 consecutive errors — last: HTTP %d' % r.status_code
                        break
                    continue

                consecutive_errors = 0
                consecutive_skipped_403 = 0
                consecutive_transient_errors = 0
                checked += 1
                manifest_text = r.text
                manifest_url  = r.url

                # ── DASH/MPD manifest ──────────────────────────────────────
                if '<MPD ' in manifest_text or (manifest_text.lstrip().startswith('<?xml')
                                                and '<MPD' in manifest_text):
                    if 'type="static"' in manifest_text:
                        if _audit_ignore_vod:
                            continue
                        ch.is_active      = False
                        ch.is_enabled     = False
                        ch.disable_reason = 'VOD'
                        vod += 1
                        report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'vod', 'reason': 'VOD'})
                        logger.info('[audit] DASH VOD (not live): %s', ch.name)
                        continue
                    # Resolution/codec badge from the MPD's video Representations — the DASH
                    # equivalent of the HLS stream_info parse below (Amazon, Sling, etc.).
                    _dash_info = _parse_dash_stream_info(manifest_text)
                    if _dash_info:
                        ch.stream_info = _dash_info
                    _widevine  = WIDEVINE_UUID
                    _playready = PLAYREADY_UUID
                    _dash_has_widevine = _widevine in manifest_text.lower()
                    _dash_has_drm_marker = _dash_has_widevine or _playready in manifest_text.lower()
                    if _always_drm or _dash_has_drm_marker:
                        # 'Widevine' is also the default when the flag forced this with no
                        # marker in THIS particular fetch (e.g. an ad-break segment window)
                        # — every current all_channels_require_drm_bridge source is Widevine.
                        _dash_drm_type = 'PlayReady' if (_dash_has_drm_marker and not _dash_has_widevine) else 'Widevine'
                        if _bridge_capable and _drm_bridge_mode:
                            # DASH+Widevine (e.g. Amazon, Sling) plays via whichever bridge(s)
                            # are actually on for this source (PrismCast browser/EME and/or
                            # FastChannels Player) — keep it active and mark it for the bridge
                            # rather than disabling.
                            ch.requires_drm_bridge = True
                            if not ch.is_active:
                                ch.is_active = True
                            if ch.disable_reason == 'NotAuthorized':
                                ch.auto_enable()
                            # Re-enable a channel a prior (pre-bridge-eligible) pass legacy-
                            # disabled for this same DRM reason — e.g. Roku channels disabled
                            # before 'roku' joined DRM_BRIDGE_TRUSTED_SOURCES. Never touches
                            # a channel the user disabled for an unrelated reason.
                            if not ch.is_enabled and (ch.disable_reason or '').startswith('DRM'):
                                ch.auto_enable()
                            ch.disable_reason = None
                            bridged += 1
                            report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'drm_bridge', 'reason': _dash_drm_type})
                            logger.info('[audit] DASH DRM→%s bridge: %s (%s)',
                                        _active_bridge_label(source_name), ch.name, _dash_drm_type)
                        else:
                            ch.requires_drm_bridge = False
                            ch.is_active      = False
                            ch.is_enabled     = False
                            ch.disable_reason = f'DRM:{_dash_drm_type}'
                            flagged += 1
                            report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'drm', 'reason': _dash_drm_type})
                            logger.info('[audit] DASH DRM: %s  →  %s (%s)', ch.name, manifest_url[:80], _dash_drm_type)
                    else:
                        # DASH alive (no VOD, no DRM) — clear any stale bridge marker and
                        # re-activate if it was previously dead.
                        if getattr(ch, 'requires_drm_bridge', False):
                            ch.requires_drm_bridge = False
                        _reactivate_recovered(ch)
                    continue   # DASH — skip HLS checks below

                # EXT-X-KEY only appears in media playlists, not master playlists.
                # If we landed on a master, parse stream_info then fetch the first
                # variant to continue DRM / VOD checks on the media playlist.
                if '#EXT-X-STREAM-INF' in manifest_text:
                    stream_info = _parse_stream_info(manifest_text)
                    if stream_info:
                        ch.stream_info = stream_info
                        logger.debug('[audit] stream_info for %s: %s %s %s',
                                     ch.name,
                                     stream_info.get('max_resolution') or '?',
                                     stream_info.get('video_codec') or '?',
                                     '4K' if stream_info.get('has_4k') else '')
                    variant_url = None
                    for line in manifest_text.splitlines():
                        line = line.strip()
                        if line and not line.startswith('#'):
                            variant_url = _urljoin(manifest_url, line)
                            break
                    if variant_url and not variant_url.lower().split('?')[0].endswith('.ts'):
                        try:
                            rv = sess.get(variant_url, timeout=10)
                            if rv.status_code == 200:
                                manifest_text = rv.text
                                logger.debug('[audit] variant fetched for %s (%d bytes)',
                                             ch.name, len(manifest_text))
                            else:
                                logger.debug('[audit] variant returned %d for %s',
                                             rv.status_code, ch.name)
                        except Exception as ve:
                            logger.debug('[audit] variant fetch failed for %s: %s', ch.name, ve)

                if (
                    'EXT-X-PLAYLIST-TYPE:VOD' in manifest_text
                    and '#EXT-X-ENDLIST' in manifest_text
                ):
                    if _audit_ignore_vod:
                        continue
                    ch.is_active      = False
                    ch.is_enabled     = False
                    ch.disable_reason = 'VOD'
                    vod += 1
                    report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'vod', 'reason': 'VOD'})
                    logger.info('[audit] finished VOD (not live): %s', ch.name)
                    continue

                drm = inspect_hls_drm(manifest_text)
                if not drm and _always_drm:
                    # No marker in THIS particular fetch (e.g. an ad-break segment
                    # window) — every current all_channels_require_drm_bridge source is
                    # Widevine, so default to that rather than trusting a fetch that
                    # landed on genuinely-clear ad content as proof the whole channel
                    # is clear.
                    drm = {'drm_type': 'Widevine'}
                if drm:
                    _drm_type = drm.get('drm_type', 'DRM')
                    if _bridge_capable and _drm_bridge_mode:
                        # Bridge mode + source can serve a decryptable variant: keep the
                        # channel active and mark it for whichever bridge(s) are actually on
                        # for this source — held out of the standard feed (unplayable on a
                        # normal client) but included in the bridge feed(s).
                        ch.requires_drm_bridge = True
                        if not ch.is_active:
                            ch.is_active = True
                        if ch.disable_reason == 'NotAuthorized':
                            ch.auto_enable()
                        if not ch.is_enabled and (ch.disable_reason or '').startswith('DRM'):
                            ch.auto_enable()
                        ch.disable_reason = None
                        bridged += 1
                        report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'drm_bridge', 'reason': _drm_type})
                        # Name the variant that actually plays: on resolve_dash() sources
                        # (Roku, Fubo) the FairPlay HLS is skipped for Widevine DASH.
                        if hasattr(scraper_cls, 'resolve_dash'):
                            logger.info('[audit] %s: HLS is %s → plays as Widevine DASH via %s',
                                        ch.name, _drm_type, _active_bridge_label(source_name))
                        else:
                            logger.info('[audit] %s: HLS is %s → %s bridge',
                                        ch.name, _drm_type, _active_bridge_label(source_name))
                    else:
                        # Disable mode (or non-bridge-capable source): drop it as before.
                        ch.requires_drm_bridge = False
                        ch.is_active      = False
                        ch.is_enabled     = False
                        ch.disable_reason = f'DRM:{_drm_type}'
                        flagged += 1
                        report_channels.append({'id': ch.id, 'name': ch.name, 'status': 'drm', 'reason': _drm_type})
                        logger.info('[audit] DRM: %s  →  %s (%s)', ch.name, manifest_url[:80], _drm_type)
                else:
                    # Clear HLS — plays directly. Clear any stale bridge marker so the
                    # channel returns to the standard feed, and re-activate if it was dead.
                    if getattr(ch, 'requires_drm_bridge', False):
                        ch.requires_drm_bridge = False
                        logger.info('[audit] DRM-bridge cleared (now clear HLS): %s', ch.name)
                    _reactivate_recovered(ch)

            except Exception as e:
                if _is_transient_network_error(e):
                    logger.warning('[audit] transient audit failure for %s: %s', ch.name, e)
                    errors += 1
                    continue
                logger.warning('[audit] error for %s: %s', ch.name, e)
                errors += 1
                consecutive_errors += 1

            finally:
                # Commit each channel's result before checking the next one. The
                # implicit transaction holds SQLite's database-wide writer lock
                # from the first write to commit, and committing every 25 channels
                # held it across 25 channels' network checks (10-25s on Pluto), long
                # enough on a slower source to fail other writers (issue #86).
                db.session.commit()
                if i % 25 == 0:
                    source.last_audited_at = datetime.now(timezone.utc)
                    db.session.commit()
                    persist_source_cache_updates(source.id, {'last_audit_result': {
                        'total': i, 'checked': checked, 'flagged': flagged, 'bridged': bridged,
                        'dead': dead, 'vod': vod, 'not_authorized': not_authorized, 'errors': errors, 'skipped_403': skipped_403,
                        'unavailable': unavailable,
                        'ts': datetime.now(timezone.utc).isoformat(),
                        'partial': True,
                    }})
                    _audit_progress(i, total, flagged, dead, vod, errors, skipped_403, not_authorized_=not_authorized, unavailable_=unavailable)
                    logger.info('[audit] %s: %d/%d — checked=%d flagged=%d dead=%d vod=%d not_authorized=%d errors=%d skipped_403=%d unavailable=%d',
                                source_name, i, total, checked, flagged, dead, vod, not_authorized, errors, skipped_403, unavailable)

                if source_name == 'plex':
                    logger.debug('[audit-debug] %s %d/%d finish elapsed=%.2fs checked=%d dead=%d flagged=%d vod=%d errors=%d',
                                source_name, i, total, _time.monotonic() - locals().get('_audit_item_t0', _time.monotonic()),
                                checked, dead, flagged, vod, errors)

                _time.sleep(0.3)

        # The source card's channel badge counts only channels in output (active,
        # enabled, with a stream URL), but the audit also re-checks dead and
        # user-disabled ones. Record the difference so the two numbers reconcile.
        if aborted_reason:
            _geo_hint = _outside_us_hint_for(source)
            if _geo_hint:
                aborted_reason += f' — {_geo_hint}'

        not_in_output = Channel.query.filter(
            Channel.id.in_(_audit_ids),
            db.not_(db.and_(Channel.is_active == True, Channel.is_enabled == True,
                            Channel.stream_url != None)),
        ).count() if _audit_ids else 0

        source.last_audited_at = datetime.now(timezone.utc)
        db.session.commit()
        persist_source_cache_updates(source.id, {
            'last_audit_result': {
                # On an early abort, 'total' is what was actually scanned — not the
                # channel count — so the UI doesn't claim channels were checked.
                'total': scanned if aborted_reason else total,
                'channel_count': total, 'aborted_reason': aborted_reason,
                'scope': scope, 'skipped_events': skipped_events,
                'skipped_by_source': len(skipped_by_source),
                'not_in_output': not_in_output,
                'checked': checked, 'flagged': flagged, 'bridged': bridged,
                'dead': dead, 'vod': vod, 'not_authorized': not_authorized, 'errors': errors, 'skipped_403': skipped_403,
                'unavailable': unavailable,
                'ts': datetime.now(timezone.utc).isoformat(),
            },
            'last_audit_report': {
                'channels': report_channels,
                'ts': datetime.now(timezone.utc).isoformat(),
            },
        })
        _audit_progress(0, 0, phase='done')
        logger.info('[audit] %s: done — total=%d checked=%d flagged=%d bridged=%d dead=%d vod=%d not_authorized=%d errors=%d skipped_403=%d unavailable=%d',
                    source_name, total, checked, flagged, bridged, dead, vod, not_authorized, errors, skipped_403, unavailable)
        # The audit decides which channels are bridge-only, so the playlists (regular
        # and every bridge output) change with it: rebuild now rather than at the next
        # scheduled refresh, or a user copying a playlist right after auditing gets the
        # old channel set. Dedup-safe.
        if checked:
            _enqueue_xml_refresh_job()
        if aborted_reason:
            logger.warning('[audit] %s: aborted after %d/%d channels — %s', source_name, scanned, total, aborted_reason)


def run_stream_audit_recheck(source_name: str, channel_ids: list):
    """
    Re-audit a specific subset of channels (e.g. rate-limited ones from last run).
    Merges results back into last_audit_report and last_audit_result in-place.
    """
    logger.info('[audit-recheck] %s: starting recheck of %d channel(s): %s',
                source_name, len(channel_ids), channel_ids)
    with flask_app.app_context():
        source = Source.query.filter_by(name=source_name).first()
        if not source:
            logger.warning('[audit-recheck] %s: source not found', source_name)
            return
        if not source.is_enabled:
            logger.info('[audit-recheck] %s: source disabled, skipping', source_name)
            return

        scraper_cls = registry.get(source_name)
        if not scraper_cls:
            logger.warning('[audit-recheck] %s: no scraper registered', source_name)
            return

        scraper = scraper_cls(config=source.config or {})
        try:
            scraper.pre_run_setup()
        except Exception:
            pass
        # Same DASH classification inputs the bulk audit uses, so a recheck
        # of a started DRM event lands on its bridged/drm verdict instead
        # of a plain pass (see the 200 branch below).
        _bridge_capable_rc = bool(getattr(scraper_cls, 'license_url', None))
        _drm_bridge_mode_rc = _drm_bridge_mode_for(source_name)
        _always_drm_rc = getattr(scraper_cls, 'all_channels_require_drm_bridge', False)
        _audit_ignore_vod_rc = getattr(scraper_cls, 'audit_ignore_vod', False)

        previous_scope = (load_source_cache(source.id).get('last_audit_result') or {}).get('scope', 'linear')
        channels_query = Channel.query.filter(Channel.id.in_(channel_ids), Channel.source_id == source.id)
        if previous_scope != 'all':
            channels_query = channels_query.filter(~event_channel_clause())
        channels = channels_query.all()
        # Ids requested but not returned may be deleted channels OR channels
        # filtered out by the scope clause above. Only prune rows whose ids
        # are confirmed absent from the Channel table entirely.
        _found_ids = {c.id for c in channels}
        _absent_ids = set()
        _not_returned = [cid for cid in channel_ids if cid not in _found_ids]
        if _not_returned:
            _present = {cid for cid, in db.session.query(Channel.id).filter(
                Channel.id.in_(_not_returned)).all()}
            _absent_ids = set(_not_returned) - _present
        total = len(channels)
        if not total:
            # Every requested channel is gone (e.g. an ended event channel
            # deleted since the audit). Prune confirmed-deleted rows from
            # the saved report so stale 'Not up yet' entries stop counting
            # against ok forever — the Recheck button would otherwise offer
            # the same dead ids on every open until a full audit runs.
            # `checked` drops by one per pruned COUNTED row (the bulk audit
            # counted it); uncounted rows (dead/not-authorized/error/
            # rate-limited) leave checked alone. `errors` keeps its bulk
            # value (row-less failures included).
            if _absent_ids:
                _cache = load_source_cache(source.id)
                _report = dict(_cache.get('last_audit_report') or {})
                _all_rows = _report.get('channels') or []
                _rows = [c for c in _all_rows if c.get('id') not in _absent_ids]
                _pruned = [c for c in _all_rows if c.get('id') in _absent_ids]
                if _pruned:
                    _report['channels'] = _rows
                    _report['ts'] = datetime.now(timezone.utc).isoformat()
                    _summary = dict(_cache.get('last_audit_result') or {})
                    _recompute_row_counters(_summary, _rows)
                    if isinstance(_summary.get('checked'), int):
                        _summary['checked'] = max(0, _summary['checked'] - sum(
                            1 for c in _pruned
                            if c.get('status') in _COUNTED_STATUSES))
                    _summary['ts'] = datetime.now(timezone.utc).isoformat()
                    persist_source_cache_updates(source.id, {
                        'last_audit_report': _report,
                        'last_audit_result': _summary,
                    })
                    logger.info('[audit-recheck] %s: pruned %d stale row(s) for deleted channels',
                                source_name, len(_pruned))
            return

        _audit_key = f'audit:progress:{source_name}'
        try:
            _redis_rc = redis.from_url(flask_app.config['REDIS_URL'])
            _redis_rc.ping()
        except Exception:
            _redis_rc = None

        import json as _json_rc
        _unavail_so_far = 0

        def _rc_progress(done, total_, phase='checking'):
            if not _redis_rc:
                return
            try:
                if phase == 'done':
                    _redis_rc.delete(_audit_key)
                else:
                    _redis_rc.setex(_audit_key, 600, _json_rc.dumps({
                        'phase': 'recheck', 'done': done, 'total': total_,
                        'scope': previous_scope, 'unavailable': _unavail_so_far,
                        'ts': _time.time(),
                    }))
            except Exception:
                pass

        _rc_progress(0, total)
        sess = scraper.session
        recheck_results = {}  # channel_id → {'status', 'reason'} or None if ok

        for i, ch in enumerate(channels, 1):
            # The previous channel's result, committed before this one's network
            # check so the writer lock isn't held across them (see run_stream_audit).
            db.session.commit()
            try:
                _resolve = resolver_for_audit(getattr(scraper, 'audit_resolve', scraper.resolve))
                try:
                    resolved_url = _resolve(ch.stream_url)
                except StreamDeadError as dead_exc:
                    ch.is_active = False
                    ch.is_enabled = False
                    ch.disable_reason = 'Dead'
                    recheck_results[ch.id] = {
                        'status': 'dead',
                        'reason': _audit_reason_from_exception(dead_exc),
                    }
                    _rc_progress(i, total)
                    continue
                except TVENotAuthorizedError as auth_exc:
                    ch.is_active = False
                    ch.is_enabled = False
                    ch.disable_reason = 'NotAuthorized'
                    recheck_results[ch.id] = {
                        'status': 'not-authorized',
                        'reason': _audit_reason_from_exception(auth_exc),
                    }
                    _rc_progress(i, total)
                    continue
                except StreamUnavailableError as unavail_exc:
                    # Expected right now (event not started / late start / in
                    # its end-grace tail) — not a failure, not dead, not
                    # rate-limited. Leave the channel as it stands. If it was
                    # disabled by an earlier verdict, keep that verdict (and
                    # its Re-enable button) instead of relabelling. Counting:
                    # a recheck only refreshes the REASON for a row whose
                    # status it keeps — the merge below recomputes counts
                    # from row statuses and reconciles `checked`, so a
                    # status change here that the bulk audit did not count
                    # (e.g. rate-limited -> unavailable) is handled there.
                    _status = _unavailable_row_status(ch)
                    recheck_results[ch.id] = {
                        'status': _status,
                        'reason': _audit_reason_from_exception(unavail_exc),
                    }
                    if _status == 'unavailable':
                        _unavail_so_far += 1
                    _rc_progress(i, total)
                    continue
                except Exception as re_exc:
                    recheck_results[ch.id] = {
                        'status': 'rate-limited',
                        'reason': f'Resolve failed: {_audit_reason_from_exception(re_exc)}',
                    }
                    _rc_progress(i, total)
                    continue

                if not resolved_url or not resolved_url.startswith('http'):
                    # Opaque-URL scrapers (the TVE sources, stirr/xumo/roku/...) confirm
                    # liveness in resolve() itself, as the full audit treats them: there
                    # is no manifest to fetch, so a resolve that returns is a pass.
                    _reactivate_recovered(ch)
                    recheck_results[ch.id] = None  # ok
                    _rc_progress(i, total)
                    continue

                try:
                    r = sess.get(resolved_url, timeout=15, allow_redirects=True)
                except Exception as req_exc:
                    recheck_results[ch.id] = {
                        'status': 'rate-limited',
                        'reason': f'Network error: {_audit_reason_from_exception(req_exc)}',
                    }
                    _rc_progress(i, total)
                    continue

                if r.status_code in (403, 429, 503):
                    _time.sleep(30)
                    r = sess.get(resolved_url, timeout=15, allow_redirects=True)

                if r.status_code in (400, 404, 410, 422):
                    ch.is_active = False
                    ch.is_enabled = False
                    ch.disable_reason = 'Dead'
                    recheck_results[ch.id] = {'status': 'dead', 'reason': f'HTTP {r.status_code}'}
                    _rc_progress(i, total)
                    continue

                if r.status_code in (403, 429, 503):
                    recheck_results[ch.id] = {'status': 'rate-limited', 'reason': f'HTTP {r.status_code}'}
                    _rc_progress(i, total)
                    continue

                if r.status_code != 200:
                    recheck_results[ch.id] = {'status': 'rate-limited', 'reason': f'HTTP {r.status_code}'}
                    _rc_progress(i, total)
                    continue

                # 200: classify like the bulk audit. A started DRM channel
                # (Peacock events are Widevine DASH) must land on its
                # bridged/drm verdict — recording a plain pass would drop
                # it from the report AND leave requires_drm_bridge unset,
                # putting an unplayable stream in standard playlists until
                # a full audit. Static/finished manifests are VOD.
                _manifest_rc = r.text or ''
                def _rc_drm_verdict(drm_type_rc):
                    if _bridge_capable_rc and _drm_bridge_mode_rc:
                        ch.requires_drm_bridge = True
                        if not ch.is_active:
                            ch.is_active = True
                        if ch.disable_reason == 'NotAuthorized':
                            ch.auto_enable()
                        if not ch.is_enabled and (ch.disable_reason or '').startswith('DRM'):
                            ch.auto_enable()
                        ch.disable_reason = None
                        return {'status': 'drm_bridge', 'reason': drm_type_rc}
                    ch.requires_drm_bridge = False
                    ch.is_active = False
                    ch.is_enabled = False
                    ch.disable_reason = f'DRM:{drm_type_rc}'
                    return {'status': 'drm', 'reason': drm_type_rc}
                if '<MPD ' in _manifest_rc or (_manifest_rc.lstrip().startswith('<?xml')
                                                and '<MPD' in _manifest_rc):
                    if 'type="static"' in _manifest_rc:
                        if _audit_ignore_vod_rc:
                            recheck_results[ch.id] = None  # ok (VOD ignored)
                        else:
                            ch.is_active = False
                            ch.is_enabled = False
                            ch.disable_reason = 'VOD'
                            recheck_results[ch.id] = {'status': 'vod', 'reason': 'VOD'}
                        _rc_progress(i, total)
                        continue
                    _low_rc = _manifest_rc.lower()
                    _has_wv_rc = WIDEVINE_UUID in _low_rc
                    _has_drm_rc = _has_wv_rc or PLAYREADY_UUID in _low_rc
                    if _always_drm_rc or _has_drm_rc:
                        _type_rc = 'PlayReady' if (_has_drm_rc and not _has_wv_rc) else 'Widevine'
                        recheck_results[ch.id] = _rc_drm_verdict(_type_rc)
                        _rc_progress(i, total)
                        continue
                    if getattr(ch, 'requires_drm_bridge', False):
                        ch.requires_drm_bridge = False
                else:
                    # HLS: EXT-X-KEY/VOD markers live in the media playlist,
                    # not a master — drill to the first variant like the
                    # bulk audit, or a DRM master passes as clear.
                    if '#EXT-X-STREAM-INF' in _manifest_rc:
                        _si_rc = _parse_stream_info(_manifest_rc)
                        if _si_rc:
                            ch.stream_info = _si_rc
                        _variant_rc = None
                        for _line_rc in _manifest_rc.splitlines():
                            _line_rc = _line_rc.strip()
                            if _line_rc and not _line_rc.startswith('#'):
                                _variant_rc = _urljoin(r.url, _line_rc)
                                break
                        if _variant_rc and not _variant_rc.lower().split('?')[0].endswith('.ts'):
                            try:
                                _rv_rc = sess.get(_variant_rc, timeout=10)
                                if _rv_rc.status_code == 200:
                                    _manifest_rc = _rv_rc.text
                            except Exception:
                                pass
                    if (
                        'EXT-X-PLAYLIST-TYPE:VOD' in _manifest_rc
                        and '#EXT-X-ENDLIST' in _manifest_rc
                    ):
                        if _audit_ignore_vod_rc:
                            recheck_results[ch.id] = None  # ok (VOD ignored)
                        else:
                            ch.is_active = False
                            ch.is_enabled = False
                            ch.disable_reason = 'VOD'
                            recheck_results[ch.id] = {'status': 'vod', 'reason': 'VOD'}
                        _rc_progress(i, total)
                        continue
                    _drm_rc = inspect_hls_drm(_manifest_rc)
                    if not _drm_rc and _always_drm_rc:
                        _drm_rc = {'drm_type': 'Widevine'}
                    if _drm_rc:
                        recheck_results[ch.id] = _rc_drm_verdict(_drm_rc.get('drm_type', 'DRM'))
                        _rc_progress(i, total)
                        continue
                    if getattr(ch, 'requires_drm_bridge', False):
                        ch.requires_drm_bridge = False
                # Live and clear — re-enable if it was previously flagged
                _reactivate_recovered(ch)
                recheck_results[ch.id] = None  # ok

            except Exception as e:
                logger.warning('[audit-recheck] unexpected error for %s: %s', ch.name, e)
                recheck_results[ch.id] = {'status': 'rate-limited', 'reason': _audit_reason_from_exception(e)}

            _rc_progress(i, total)
            _time.sleep(0.3)

        db.session.commit()

        # Merge recheck results back into the saved report (now in source_cache)
        _audit_cache = load_source_cache(source.id)
        report = dict(_audit_cache.get('last_audit_report') or {})
        existing = {c['id']: c for c in (report.get('channels') or []) if c.get('id')}
        # Pre-merge snapshot for the `checked` reconciliation below — taken
        # BEFORE the prune/merge overwrites `existing` (prune statuses are
        # captured in _pruned_counted first, then the snapshot is rebuilt
        # without the pruned ids so the loop treats them as absent).
        _prev_status = {cid: c.get('status') for cid, c in existing.items()}
        # Prune confirmed-deleted rows (ids absent from the Channel table)
        # on this normal merge path too: a mixed recheck set must not leave
        # deleted channels' rows in the report forever. Counted pruned rows
        # subtract from `checked` in the reconciliation below (their ids
        # have no recheck result, so the loop never sees them); uncounted
        # rows leave `checked` alone.
        _pruned_counted = 0
        _pruned_rows = 0
        if _absent_ids:
            _pruned_counted = sum(
                1 for cid in _absent_ids
                if (existing.get(cid) or {}).get('status') in _COUNTED_STATUSES)
            _pruned_rows = sum(1 for cid in _absent_ids if cid in existing)
            for cid in _absent_ids:
                existing.pop(cid, None)
            _prev_status = {cid: c.get('status') for cid, c in existing.items()}
        # Rows the unavailable branch (above) could not decide (disabled
        # channel kept at its prior verdict: dead / not-authorized / vod /
        # drm / error / unavailable) enter recheck_results with that status;
        # the merge refreshes the reason and the reconciliation below
        # adjusts `checked` only where the status actually changed category.
        for ch_id, result in recheck_results.items():
            if result is None:
                # Now passing — remove from report
                existing.pop(ch_id, None)
            else:
                # Still failing — update reason in report
                ch = next((c for c in channels if c.id == ch_id), None)
                existing[ch_id] = {'id': ch_id, 'name': ch.name if ch else str(ch_id), **result}

        report['channels'] = list(existing.values())
        report['ts'] = datetime.now(timezone.utc).isoformat()

        # Update result summary counters from the merged rows, so they stay
        # in step with the rows the templates list — EXCEPT `errors`
        # (see _recompute_row_counters).
        result_summary = dict(_audit_cache.get('last_audit_result') or {})
        _recompute_row_counters(result_summary, existing.values())
        # `checked` reconciliation for recheck-merge (templates compute
        # ok = checked - vod - flagged - bridged - unavailable). Row-status
        # counters above are recomputed from merged rows except `errors`
        # (bulk also counts row-less failures). The bulk audit counts a row
        # in `checked` only for vod/drm/drm_bridge/
        # unavailable verdicts (every such row is appended after a
        # checked += 1); dead/not-authorized/error/rate-limited rows were
        # never in `checked`, and passing channels append no row but WERE
        # counted. Per rechecked channel, with prev = pre-merge status:
        #  - prev is ABSENT (no previous row): no adjustment in either
        #    direction — a bulk-counted pass and a never-scanned channel
        #    are indistinguishable here (see the loop below).
        #  - now is a counted row status (vod/drm/drm_bridge/unavailable):
        #    +1 if prev was uncounted, else 0.
        #  - now is an uncounted row status (rate-limited/error/dead/
        #    not-authorized): -1 if prev was counted, else 0.
        #  - now is None (channel passes): +1 if prev was uncounted (bulk
        #    never counted it; a recheck pass must), else 0 — removing a
        #    counted row WITHOUT subtracting is what lets a recovered
        #    event finally show as ok.
        # Disabled rows kept at their prior status by the unavailable
        # branch above are prev == now, so no adjustment.
        # Pruned confirmed-deleted counted rows subtract here (they were in
        # `checked`; leaving them would raise ok for a channel that is gone).
        _adj = -_pruned_counted
        for ch_id, result in recheck_results.items():
            if ch_id not in _prev_status:
                # No previous row: we cannot tell a bulk-counted pass from
                # a never-scanned channel with the data on hand, so adjust
                # nothing in either direction. (The stale-button path that
                # motivated an adjustment here is closed in the UI, which
                # now clears its cached recheck ids with the report; via
                # the API this case stays display-counts only.)
                continue
            _was_counted = _prev_status[ch_id] in _COUNTED_STATUSES
            if result is None:
                if not _was_counted:
                    _adj += 1
            elif result.get('status') in _COUNTED_STATUSES:
                if not _was_counted:
                    _adj += 1
            else:
                if _was_counted:
                    _adj -= 1
        if _adj and isinstance(result_summary.get('checked'), int):
            result_summary['checked'] = max(0, result_summary['checked'] + _adj)
        result_summary['ts'] = datetime.now(timezone.utc).isoformat()

        persist_source_cache_updates(source.id, {
            'last_audit_report': report,
            'last_audit_result': result_summary,
        })
        # The recheck changes the same bridge/disable flags the bulk audit
        # does, so the cached playlists change with it: rebuild now rather
        # than at the next scheduled refresh (dedup-safe).
        _enqueue_xml_refresh_job()
        _rc_progress(0, 0, phase='done')
        logger.info('[audit-recheck] %s: done — rechecked=%d still_blocked=%d pruned_deleted=%d',
                    source_name, total, result_summary.get('skipped_403', 0), _pruned_rows)


def _make_progress_writer(source_name: str):
    """Return a callable(phase, done=0, total=0, detail=None) that writes scrape
    progress to Redis. detail is a short label for what is running now (Free
    Networks passes the network's name). Phase 'done' deletes the key.  Silently
    no-ops if Redis is unavailable."""
    import json as _json
    key = f'scrape:progress:{source_name}'
    try:
        r = redis.from_url(flask_app.config['REDIS_URL'], socket_timeout=3, socket_connect_timeout=3)
        r.ping()
    except Exception:
        return lambda *a, **kw: None

    def _write(phase: str, done: int = 0, total: int = 0, detail: str | None = None):
        try:
            if phase == 'done':
                r.delete(key)
            else:
                data = {'phase': phase, 'done': done, 'total': total}
                if detail:
                    data['detail'] = detail
                r.setex(key, 600, _json.dumps(data))
        except Exception:
            pass
    return _write


def _apply_scraper_config_updates(source, scraper) -> None:
    """Persist any config + cache updates the scraper queued.

    Config updates merge into source.config; cache updates upsert into the
    source_cache table (so they never bloat the config blob)."""
    if not scraper:
        return
    if scraper._pending_config_updates:
        persist_source_config_updates(source.id, scraper._pending_config_updates)
        logger.debug('[%s] persisting %d config update(s): %s',
                     source.name, len(scraper._pending_config_updates),
                     list(scraper._pending_config_updates.keys()))
    if getattr(scraper, '_pending_cache_updates', None):
        persist_source_cache_updates(source.id, scraper._pending_cache_updates)
        logger.debug('[%s] persisting %d cache update(s): %s',
                     source.name, len(scraper._pending_cache_updates),
                     list(scraper._pending_cache_updates.keys()))


def _epg_channels_for_source(source) -> list[Channel]:
    """Return DB channels that should participate in EPG refreshes.

    DRM-bridge channels stay is_active=True (they're only held out of the standard
    feed, not disabled), so they're naturally included here and keep their guide."""
    return source.channels.filter(Channel.is_active == True).all()


def _prewarm_logos(source_name: str, logo_urls: list[str], progress_cb=None) -> None:
    """
    Pre-warm the logo cache for *logo_urls*.  Runs inside the RQ job process
    after a full channel scrape; uses an internal ThreadPoolExecutor so fetches
    are concurrent without blocking the job thread.
    """
    from app.routes.images import prewarm_logo_cache
    urls = [u for u in logo_urls if u]
    if not urls:
        return

    def _cb(done: int, cb_total: int) -> None:
        if progress_cb:
            progress_cb('logos', done, cb_total)

    try:
        prewarm_logo_cache(urls, progress_cb=_cb)
    except Exception:
        logger.exception('[%s] logo cache pre-warm failed', source_name)


# Always rebuilt, requested or not, so a new install's first DVR/Plex fetch
# never waits on a build.
_ALWAYS_BUILT_ARTIFACTS = frozenset({'master', 'master-m3u', 'feed-default', 'feed-default-m3u'})


def _refresh_xml_artifacts(only_keys: set[str] | None = None) -> None:
    """Refresh master/feed XML and M3U artifacts after scrape commits land.

    A full pass skips artifacts nobody has requested within the idle window
    (they're built on their next request instead). `only_keys` builds just
    those artifacts — the on-request path — with no idle check or sweep.
    """
    started_at = time.monotonic()
    from app.generators.m3u import generate_gracenote_m3u, generate_m3u, generate_native_m3u, generate_mixed_m3u, generate_combined_ah4c_m3u, generate_combined_m3u, generate_prismcast_m3u, generate_capture_m3u, generate_charon_m3u, generate_fc_player_m3u, feed_number_kwargs, feed_to_query_filters, _MASTER_GRACENOTE_START
    from app import fc_player_bridge as _fc_player_bridge
    from app import capture as _capture
    from app.generators.xmltv import feed_xml_artifact_key, write_xmltv

    for attempt in range(2):
        # The feed list below is read now, so the sweep's grace counts from here.
        pass_started = time.time()
        _settings = AppSettings.get()
        _configured_base_url = (_settings.effective_public_base_url() or '').strip().rstrip('/')
        if not _configured_base_url:
            logger.warning(
                'Public Base URL is not configured — generated M3U/XMLTV artifacts will use '
                'http://localhost:5523, which is not reachable from other devices. '
                'Set it in Settings > FastChannels Server URL.'
            )
        base_url = _configured_base_url or 'http://localhost:5523'
        xml_artifacts: list[tuple[str, Callable]] = [
            ('master', lambda fp: write_xmltv(fp, {}, base_url=base_url)),
        ]
        # Method-specific artifacts only exist while their bridge method and the
        # global Bridge policy are both enabled.
        prismcast_url = (_settings.effective_prismcast_url() or '').strip().rstrip('/')
        prismcast_inner = (_settings.effective_prismcast_inner_url() or base_url).strip().rstrip('/')
        prismcast_ready = _settings.prismcast_capture_configured()
        fc_player_ready = _fc_player_bridge.hdmi_bridge_active(_settings)
        ah4c_url = ((_settings.effective_fc_player_bridge_ah4c_url() or '').strip().rstrip('/')
                    if _fc_player_bridge.ah4c_bridge_active(_settings) else '')
        # ADBTuner: the playlist it polls exists as soon as the method is on (Set up
        # needs it to create the list); the DVR playlists also need that list's id.
        adbtuner_source_ready = bool(_settings.bridge_enabled and _settings.fc_player_bridge_enabled
                                     and _settings.effective_adbtuner_url())
        adbtuner_url = (_settings.effective_adbtuner_url() or ''
                        if _fc_player_bridge.adbtuner_bridge_active(_settings) else '')
        adbtuner_kw = {'adbtuner_base_url': adbtuner_url, 'adbtuner_list_id': _settings.adbtuner_list_id}
        # Built-in capture add-on: installed, switched on, and Bridge mode on.
        capture_ready = bool(_settings.bridge_enabled) and _capture.is_active()
        # Charon (a Windows Chrome capture server): enabled, has a URL, Bridge mode on.
        charon_ready = _settings.charon_capture_configured()
        m3u_artifacts: list[tuple[str, Callable]] = [
            ('master-m3u', lambda fp: fp.write(generate_m3u({}, base_url=base_url))),
            # EXPERIMENTAL: mixed Gracenote/XMLTV single-source playlist — see
            # generate_mixed_m3u docstring.
            ('master-mixed-m3u', lambda fp: fp.write(generate_mixed_m3u({}, base_url=base_url))),
        ]
        if prismcast_ready:
            m3u_artifacts.append((
                'master-prismcast-m3u',
                lambda fp: fp.write(generate_prismcast_m3u(
                    {}, base_url=base_url, prismcast_url=prismcast_url, inner_base_url=prismcast_inner)),
            ))
        if fc_player_ready:
            m3u_artifacts.append((
                'master-fc-player-m3u',
                lambda fp: fp.write(generate_fc_player_m3u({}, base_url=base_url)),
            ))
        if capture_ready:
            m3u_artifacts.append((
                'master-capture-m3u',
                lambda fp: fp.write(generate_capture_m3u({}, base_url=base_url)),
            ))
        if charon_ready:
            m3u_artifacts.append((
                'master-charon-m3u',
                lambda fp: fp.write(generate_charon_m3u({}, base_url=base_url)),
            ))
        if adbtuner_source_ready:
            m3u_artifacts.append((
                'master-fc-player-adbtuner-source-m3u',
                lambda fp: fp.write(generate_fc_player_m3u({}, base_url=base_url, gracenote=None)),
            ))
        if ah4c_url:
            m3u_artifacts.append((
                'master-fc-player-ah4c-m3u',
                lambda fp: fp.write(generate_fc_player_m3u({}, base_url=base_url, ah4c_base_url=ah4c_url)),
            ))
        # namespace_start without a feed numbers from the master Gracenote rows.
        default_gn_start = _MASTER_GRACENOTE_START
        m3u_artifacts.append((
            'master-gracenote-m3u',
            lambda fp: fp.write(generate_gracenote_m3u({}, base_url=base_url, namespace_start=default_gn_start)),
        ))
        if prismcast_ready:
            m3u_artifacts.append((
                'master-prismcast-gracenote-m3u',
                lambda fp: fp.write(generate_prismcast_m3u(
                    {}, base_url=base_url, prismcast_url=prismcast_url, inner_base_url=prismcast_inner,
                    namespace_start=default_gn_start, gracenote=True)),
            ))
        if fc_player_ready:
            m3u_artifacts.append((
                'master-fc-player-gracenote-m3u',
                lambda fp: fp.write(generate_fc_player_m3u(
                    {}, base_url=base_url, namespace_start=default_gn_start, gracenote=True)),
            ))
        if capture_ready:
            m3u_artifacts.append((
                'master-capture-gracenote-m3u',
                lambda fp: fp.write(generate_capture_m3u(
                    {}, base_url=base_url, namespace_start=default_gn_start, gracenote=True)),
            ))
        if charon_ready:
            m3u_artifacts.append((
                'master-charon-gracenote-m3u',
                lambda fp: fp.write(generate_charon_m3u(
                    {}, base_url=base_url, namespace_start=default_gn_start, gracenote=True)),
            ))
        if ah4c_url:
            m3u_artifacts.append((
                'master-fc-player-ah4c-gracenote-m3u',
                lambda fp: fp.write(generate_fc_player_m3u(
                    {}, base_url=base_url, namespace_start=default_gn_start, gracenote=True, ah4c_base_url=ah4c_url)),
            ))
        default_uses_master = False
        for feed in Feed.query.filter_by(is_enabled=True).order_by(Feed.slug).all():
            filters = feed_to_query_filters(feed.filters or {})
            xml_key = feed_xml_artifact_key(feed)
            if xml_key == 'master':
                default_uses_master = True
            else:
                xml_artifacts.append((
                    xml_key,
                    lambda fp, filters=filters, feed_name=feed.name: write_xmltv(
                        fp,
                        filters,
                        base_url=base_url,
                        feed_name=feed_name,
                    ),
                ))
            if _settings.native_output_enabled:
                xml_artifacts.append((
                    f'feed-{feed.slug}-native',
                    lambda fp, filters=filters, feed_name=feed.name: write_xmltv(
                        fp,
                        filters,
                        base_url=base_url,
                        feed_name=feed_name,
                        native=True,
                    ),
                ))
            std_kw = feed_number_kwargs(feed)
            m3u_artifacts.append((
                f'feed-{feed.slug}-m3u',
                lambda fp, filters=filters, std_kw=std_kw: fp.write(
                    generate_m3u(filters, base_url=base_url, **std_kw)
                ),
            ))
            # The native playlist carries all channels (incl. Gracenote-mapped ones
            # Plex ignores) and is description-stripped: Threadfin's M3U parser bleeds
            # the long, comma-bearing channel blurb into the channel name. The blurb is
            # a channel-level attribute only — program data still rides in the EPG XML —
            # so stripping it is lossless for guides and makes the native M3U import
            # cleanly into Threadfin/Plex and other bridges.
            if _settings.native_output_enabled:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-native-m3u',
                    lambda fp, filters=filters, std_kw=std_kw, slug=feed.slug: fp.write(
                        generate_native_m3u(filters, base_url=base_url, include_description=False,
                                            epg_url=f'{base_url}/feeds/{slug}/native/epg.xml', **std_kw)
                    ),
                ))
            # EXPERIMENTAL: mixed Gracenote/XMLTV single-source playlist, pairs with
            # this feed's regular /epg.xml — see generate_mixed_m3u docstring.
            m3u_artifacts.append((
                f'feed-{feed.slug}-mixed-m3u',
                lambda fp, filters=filters, std_kw=std_kw: fp.write(
                    generate_mixed_m3u(filters, base_url=base_url, **std_kw)
                ),
            ))
            if prismcast_ready:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-prismcast-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_prismcast_m3u(
                            filters, base_url=base_url, prismcast_url=prismcast_url,
                            inner_base_url=prismcast_inner, **std_kw)
                    ),
                ))
            if fc_player_ready:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-fc-player-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_fc_player_m3u(filters, base_url=base_url, **std_kw)
                    ),
                ))
            if capture_ready:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-capture-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_capture_m3u(filters, base_url=base_url, **std_kw)
                    ),
                ))
            if charon_ready:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-charon-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_charon_m3u(filters, base_url=base_url, **std_kw)
                    ),
                ))
            if ah4c_url:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-fc-player-ah4c-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_fc_player_m3u(filters, base_url=base_url, ah4c_base_url=ah4c_url, **std_kw)
                    ),
                ))
            if adbtuner_url:
                m3u_artifacts.append((
                    f'feed-{feed.slug}-fc-player-adbtuner-m3u',
                    lambda fp, filters=filters, std_kw=std_kw: fp.write(
                        generate_fc_player_m3u(filters, base_url=base_url, **adbtuner_kw, **std_kw)
                    ),
                ))
            # Mixed guide mode: one bridge playlist per method instead of a
            # standard + Gracenote pair (see generate_mixed_m3u).
            if (feed.guide_mode or 'split') == 'mixed':
                if prismcast_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-prismcast-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_prismcast_m3u(
                                filters, base_url=base_url, prismcast_url=prismcast_url,
                                inner_base_url=prismcast_inner, gracenote=None, **std_kw)
                        ),
                    ))
                if fc_player_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=None, **std_kw)
                        ),
                    ))
                if ah4c_url:
                    # Whole feed in one playlist — see generate_combined_ah4c_m3u.
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-combined-ah4c-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_combined_ah4c_m3u(filters, base_url=base_url, **std_kw)
                        ),
                    ))
                if capture_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-capture-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_capture_m3u(filters, base_url=base_url, gracenote=None, **std_kw)
                        ),
                    ))
                    # Whole feed in one playlist, DRM channels via capture.
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-combined-capture-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_combined_m3u(filters, base_url=base_url, via='capture', **std_kw)
                        ),
                    ))
                if charon_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-charon-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_charon_m3u(filters, base_url=base_url, gracenote=None, **std_kw)
                        ),
                    ))
                    # Whole feed in one playlist, DRM channels via Charon.
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-combined-charon-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_combined_m3u(filters, base_url=base_url, via='charon', **std_kw)
                        ),
                    ))
                if ah4c_url:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-ah4c-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=None,
                                                   ah4c_base_url=ah4c_url, **std_kw)
                        ),
                    ))
                if adbtuner_url:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-adbtuner-mixed-m3u',
                        lambda fp, filters=filters, std_kw=std_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=None,
                                                   **adbtuner_kw, **std_kw)
                        ),
                    ))
            # Gracenote halves only exist for split guide mode: a mixed-mode feed's
            # DVR sources use the mixed playlists, so building these is wasted work.
            if (feed.guide_mode or 'split') != 'mixed':
                gn_kw = feed_number_kwargs(feed)
                m3u_artifacts.append((
                    f'feed-{feed.slug}-gracenote-m3u',
                    lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                        generate_gracenote_m3u(filters, base_url=base_url, **gn_kw)
                    ),
                ))
                if prismcast_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-prismcast-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_prismcast_m3u(
                                filters, base_url=base_url, prismcast_url=prismcast_url,
                                inner_base_url=prismcast_inner, gracenote=True, **gn_kw)
                        ),
                    ))
                if fc_player_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=True, **gn_kw)
                        ),
                    ))
                if capture_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-capture-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_capture_m3u(filters, base_url=base_url, gracenote=True, **gn_kw)
                        ),
                    ))
                if charon_ready:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-charon-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_charon_m3u(filters, base_url=base_url, gracenote=True, **gn_kw)
                        ),
                    ))
                if ah4c_url:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-ah4c-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=True, ah4c_base_url=ah4c_url, **gn_kw)
                        ),
                    ))
                if adbtuner_url:
                    m3u_artifacts.append((
                        f'feed-{feed.slug}-fc-player-adbtuner-gracenote-m3u',
                        lambda fp, filters=filters, gn_kw=gn_kw: fp.write(
                            generate_fc_player_m3u(filters, base_url=base_url, gracenote=True, **adbtuner_kw, **gn_kw)
                        ),
                    ))

        # Every key the routes can serve right now, idle or not.
        live_keys = {k for k, _w in xml_artifacts} | {k for k, _w in m3u_artifacts}
        idle_keys: list[str] = []
        if only_keys is not None:
            xml_artifacts = [a for a in xml_artifacts if a[0] in only_keys]
            m3u_artifacts = [a for a in m3u_artifacts if a[0] in only_keys]
        else:
            def _keep(artifacts):
                kept = []
                for cache_key, writer in artifacts:
                    if cache_key in _ALWAYS_BUILT_ARTIFACTS or artifact_in_use(cache_key, now=pass_started):
                        kept.append((cache_key, writer))
                    else:
                        idle_keys.append(cache_key)
                return kept
            xml_artifacts = _keep(xml_artifacts)
            m3u_artifacts = _keep(m3u_artifacts)

        rebuilt_xml = 0
        for cache_key, writer in xml_artifacts:
            try:
                ensure_xml_artifact(cache_key, writer)
                rebuilt_xml += 1
            except Exception:
                logger.exception('[xml-cache] failed to refresh %s', cache_key)
        if default_uses_master and get_artifact('master', ext='xml') is not None:
            delete_xml_artifact('feed-default')
        rebuilt_m3u = 0
        for cache_key, writer in m3u_artifacts:
            try:
                write_artifact(cache_key, writer, ext='m3u')
                rebuilt_m3u += 1
            except Exception:
                logger.exception('[m3u-cache] failed to refresh %s', cache_key)

        missing_m3u = [cache_key for cache_key, _writer in m3u_artifacts if get_artifact(cache_key, ext='m3u') is None]
        if missing_m3u and attempt == 0:
            logger.warning('[artifacts] missing M3U artifact(s) after refresh pass; retrying once: %s', missing_m3u)
            continue

        if only_keys is not None:
            logger.info('[artifacts] built %d XML and %d M3U artifact(s) on request: %s (%.1fs)',
                        rebuilt_xml, rebuilt_m3u, ', '.join(sorted(only_keys)),
                        time.monotonic() - started_at)
            if missing_m3u:
                logger.warning('[artifacts] on-request build left M3U artifact(s) missing: %s', missing_m3u)
            break
        if missing_m3u:
            logger.warning('[artifacts] still missing M3U artifact(s) after retry: %s', missing_m3u)
        try:
            purged, purged_bytes = purge_idle_artifacts(idle_keys, now=pass_started)
            if purged:
                logger.info('[artifacts] removed %d cache file(s) not requested in %d days, freed %.1f MB',
                            purged, ARTIFACT_PURGE_SECONDS // 86400, purged_bytes / 1024 / 1024)
        except Exception:
            logger.exception('[artifacts] idle-artifact purge failed')
        # live_keys is exactly what the output routes can serve right now, so
        # anything else on disk is from a deleted feed or a bridge method
        # that's been switched off (GitHub #73).
        try:
            swept, swept_bytes = sweep_unused_artifacts(live_keys, since=pass_started)
            if swept:
                logger.info('[artifacts] removed %d unused cache file(s), freed %.1f MB',
                            swept, swept_bytes / 1024 / 1024)
        except Exception:
            logger.exception('[artifacts] unused-artifact sweep failed')
        elapsed = time.monotonic() - started_at
        if idle_keys:
            logger.info('[artifacts] refreshed %d XML artifact(s) and %d M3U artifact(s); '
                        'skipped %d not requested in %d days (%.1fs)', rebuilt_xml, rebuilt_m3u,
                        len(idle_keys), ARTIFACT_IDLE_SECONDS // 86400, elapsed)
        else:
            logger.info('[artifacts] refreshed %d XML artifact(s) and %d M3U artifact(s) (%.1fs)',
                        rebuilt_xml, rebuilt_m3u, elapsed)
        break


def _refresh_xml_artifacts_job(only_keys: set[str] | None = None) -> None:
    # Forked child inherits the parent's root logger handlers.  Reset to a
    # single clean StreamHandler so the child never double-logs, then
    # re-attach the shared log file so /admin/logs sees this job's output too
    # (it otherwise only reached `docker logs` via stdout).
    logging.root.handlers = []
    _h = logging.StreamHandler(sys.stdout)
    _h.setFormatter(make_tz_formatter('%(asctime)s %(levelname)-8s %(name)s: %(message)s'))
    logging.root.setLevel(logging.INFO)
    logging.root.addHandler(_h)
    _setup_logfile()
    with flask_app.app_context():
        # The forked child inherits the parent's SQLAlchemy connection pool,
        # and SQLite connections must never be used across a fork.  Replace
        # the pool without closing the parent's connections (SQLAlchemy's
        # documented post-fork recipe).
        db.engine.dispose(close=False)
        _settle_channel_numbers()
        _refresh_xml_artifacts(only_keys)


def _settle_channel_numbers() -> None:
    """Store the numbers this rebuild is about to hand out.

    Enabling a channel (singly, in bulk, from the duplicates page or the DVR
    API) only queues a rebuild. Until its number is saved, each playlist would
    number it on its own from just the channels in that playlist, so it could
    get a number a channel elsewhere (say a bridge-only source) already has,
    and a different one per playlist. Saving here numbers it once against
    everything in output. Failing to save must not stop the rebuild.
    """
    try:
        _refresh_auto_channel_numbers()
        db.session.commit()
    except Exception as exc:  # noqa: BLE001
        db.session.rollback()
        logger.warning('[chnum] could not save channel numbers before the rebuild: %s', exc)


def _refresh_xml_artifacts_subprocess(timeout_seconds: int = 1800, only_keys: set[str] | None = None) -> None:
    proc = multiprocessing.Process(target=_refresh_xml_artifacts_job, args=(only_keys,), name='xml-refresh')
    proc.start()
    proc.join(timeout_seconds)
    if proc.is_alive():
        logger.error('[xml-cache] refresh subprocess exceeded %ss; terminating', timeout_seconds)
        proc.terminate()
        proc.join(10)
    elif proc.exitcode not in (0, None):
        logger.error('[xml-cache] refresh subprocess exited with code %s', proc.exitcode)


def run_xml_refresh():
    # Runs on the 'fast' queue, whose SimpleWorker executes jobs in-process
    # (no fork).  Building ~150-200MB of artifacts inline permanently bloats
    # the worker's RSS via allocator fragmentation, so do the build in a
    # short-lived child process instead — the memory dies with the child.
    _refresh_xml_artifacts_subprocess()


def run_artifact_build(cache_keys: list[str]):
    """Build specific artifacts for a request that found them missing or idle."""
    _refresh_xml_artifacts_subprocess(timeout_seconds=300, only_keys=set(cache_keys))


def run_whale_detail_fill():
    """Maintenance job: fill the Whale detail cache (descriptions/posters) for
    the next 24 h of programs and write it into the guide. See
    app/scrapers/whale.py fill_detail_cache()."""
    with flask_app.app_context():
        from app.scrapers.whale import fill_detail_cache
        updated, left, limited = fill_detail_cache()
        if updated:
            _invalidate_and_refresh_xml()
    # One short slice per job: re-enqueue at the back of the queue so other
    # maintenance jobs (sign-ins, cache refreshes) run in between. A 429 stops
    # the chain; the 3-hourly scheduler job restarts it.
    if left and not limited:
        _enqueue_whale_detail_fill(_continuation=True)


def _enqueue_whale_detail_fill(_continuation: bool = False) -> str:
    """Queue the Whale detail fill unless one is already queued or running, or
    Whale is off."""
    try:
        with flask_app.app_context():
            src = Source.query.filter_by(name='whale').first()
            if not src or not src.is_enabled:
                return 'disabled'
        r = redis.from_url(flask_app.config['REDIS_URL'])
        q = Queue('maintenance', connection=r)
        # The running slice is still "started" when it re-enqueues its successor,
        # so only queued jobs block a continuation.
        active = set(q.get_job_ids())
        if not _continuation:
            active |= set(StartedJobRegistry(q.name, connection=q.connection).get_job_ids())
        if any(j.startswith('whale-detail-fill') for j in active):
            return 'active'
        q.enqueue('app.worker.run_whale_detail_fill', job_timeout=600,
                  job_id=f'whale-detail-fill-{int(time.time())}')
        if not _continuation:   # per-slice results are logged by the fill itself
            logger.info('[whale] enqueued detail fill')
        return 'queued'
    except Exception as exc:
        logger.warning('[whale] could not enqueue detail fill: %s', exc)
        return 'error'


def run_tvtv_cache_refresh(max_stations: int | None = None):
    """Refresh the Gracenote guide cache (app/guide_cache.py): the stations
    something reads guide data from, Gracenote's listings first, tvtv as
    fallback. Runs nightly; a manual refresh does the same. The name is
    historical; the job id and route keep it."""
    with flask_app.app_context():
        from app.guide_cache import refresh

        settings = AppSettings.get()
        settings.tvtv_cache_last_attempt_at = datetime.now(timezone.utc)
        db.session.commit()
        refresh(max_stations=max_stations)


def _invalidate_and_refresh_xml() -> None:
    invalidate_xml_cache()
    # Subprocess so callers on the non-forking 'fast' worker (e.g. channel
    # auto-disable) don't accumulate the build's RSS.  Maintenance-queue
    # callers already run in a forked work-horse; the extra fork is free.
    _refresh_xml_artifacts_subprocess()


def _channel_ids_for_filters(filters: dict) -> list[int]:
    # Delegates to the canonical bulk-filter helper so this path can't drift
    # from the API (it previously did — silently ignoring feed/duplicates=unique
    # /drm=vod/presence=pinned). Lazy import avoids a circular import at load.
    from app.routes.api_shared import _apply_channel_filters
    q = _apply_channel_filters(Channel.query.join(Source), filters)
    return [row[0] for row in q.with_entities(Channel.id).all()]


def run_gracenote_auto_clear():
    """Clear gracenote_id from all channels with gracenote_mode='auto'.
    Called when the user disables global auto-fill and confirms the clear."""
    with flask_app.app_context():
        rows = Channel.query.filter_by(gracenote_mode='auto').all()
        cleared = 0
        for ch in rows:
            if ch.gracenote_id:
                ch.gracenote_id = None
                cleared += 1
        db.session.commit()
        logger.info('[gracenote-clear] cleared gracenote_id from %d auto-mode channels', cleared)


def run_gracenote_clear_all():
    """Clear ALL Gracenote IDs and set all channels to mode='off'.
    Used by the settings-page 'Disable & Clear All' action."""
    with flask_app.app_context():
        rows = Channel.query.filter(Channel.gracenote_mode != 'off').all()
        count = 0
        for ch in rows:
            ch.gracenote_id = None
            ch.gracenote_mode = 'off'
            ch.gracenote_locked = False
            count += 1
        db.session.commit()
        _invalidate_and_refresh_xml()
        logger.info('[gracenote-clear-all] set %d channels to off mode', count)


def _purge_source_channels_and_programs(source) -> tuple[int, int]:
    """Delete all channels and programs belonging to `source`. Batches the
    channel-id IN-clause to stay under SQLite's default variable limit."""
    from app.chnum import delete_channel_rows
    ch_ids = [row[0] for row in source.channels.with_entities(Channel.id).all()]
    deleted_programs = 0
    _ID_BATCH = 900
    for i in range(0, len(ch_ids), _ID_BATCH):
        deleted_programs += delete_in_batches(Program, Program.channel_id.in_(ch_ids[i:i + _ID_BATCH]))
    delete_channel_rows(ch_ids)
    deleted_channels = source.channels.delete(synchronize_session=False)
    return deleted_channels or 0, deleted_programs


def run_source_channel_purge(source_id: int):
    with flask_app.app_context():
        source = Source.query.get(source_id)
        if not source:
            logger.warning('[source-purge] source_id=%s not found', source_id)
            return
        deleted_channels, deleted_programs = _purge_source_channels_and_programs(source)
        db.session.commit()
        _invalidate_and_refresh_xml()
        logger.info(
            '[source-purge] source=%s deleted %d channels and %d programs',
            source.name, deleted_channels, deleted_programs,
        )


def _keeps_channels_when_disabled(source_name: str) -> bool:
    """Built-in sources are purged on disable (a re-scrape restores them). The
    user's own channels are not: 'custom' channels exist nowhere else, and a
    playlist's disable is a pause — Delete is the action that removes it."""
    return source_name == 'custom' or is_playlist_source(source_name)


def run_playlist_delete(source_id: int):
    """Permanently remove a user-created playlist source and everything hanging
    off it. Background job for the same reason run_source_disable is one:
    SQLite's writer lock is database-wide, so doing this inline can stall the
    request behind an unrelated scrape's commits."""
    with flask_app.app_context():
        source = Source.query.get(source_id)
        if not source:
            return
        if not is_playlist_source(source.name):
            logger.error('[playlist-delete] refusing to delete non-playlist source %s', source.name)
            return
        name = source.name

        from app.routes.tasks import cancel_source_jobs
        cancel_source_jobs(name)

        channel_ids = [row[0] for row in source.channels.with_entities(Channel.id).all()]
        logo_urls = [row[0] for row in source.channels.with_entities(Channel.logo_url).all() if row[0]]

        from app.models import Feed, FeedChannelNumber, SourceCache
        # Bulk deletes bypass ORM cascades, so dependents go explicitly.
        _ID_BATCH = 900
        for i in range(0, len(channel_ids), _ID_BATCH):
            FeedChannelNumber.query.filter(
                FeedChannelNumber.channel_id.in_(channel_ids[i:i + _ID_BATCH])
            ).delete(synchronize_session=False)
        deleted_channels, deleted_programs = _purge_source_channels_and_programs(source)
        SourceCache.query.filter_by(source_id=source.id).delete(synchronize_session=False)

        # Scrub feeds: a leftover source name would re-attach a future playlist
        # that reuses the slug, and SQLite can reuse a deleted channel's row id.
        gone = set(channel_ids)
        for feed in Feed.query.all():
            filters = dict(feed.filters or {})
            changed = False
            for key in ('sources', 'exclude_sources'):
                if name in (filters.get(key) or []):
                    scrubbed = _scrubbed_feed_list(key, filters[key], {name})
                    if scrubbed != filters[key]:
                        filters[key] = scrubbed
                        changed = True
            for key in ('channel_ids', 'excluded_channel_ids', 'pinned_channel_ids'):
                ids = filters.get(key)
                if isinstance(ids, list) and gone.intersection(ids):
                    scrubbed = _scrubbed_feed_list(key, ids, gone)
                    if scrubbed != ids:
                        filters[key] = scrubbed
                        changed = True
            if changed:
                feed.filters = filters

        db.session.delete(source)
        db.session.commit()

        logger.info('[playlist-delete] removed %s: %d channels, %d programs',
                    name, deleted_channels, deleted_programs)
        for url in set(logo_urls):
            try:
                delete_cached_logo(url)
            except Exception:
                pass
        # Queue the M3U/EPG rebuild instead of running it here. It takes a
        # minute or two on a big install, and done inline it held this job
        # (and any delete queued behind it) open long after the source was
        # gone. The old artifacts stay served until the rebuild lands.
        invalidate_xml_cache()
        _enqueue_xml_refresh_job()


def run_deferred_persist(kind: str, source_id: int, updates: dict):
    """A play-path config/cache write that found the database busy (see
    app.config_store._defer_persist), made here with the normal wait."""
    with flask_app.app_context():
        persist = persist_source_config_updates if kind == 'config' else persist_source_cache_updates
        if persist(source_id, updates):
            logger.info('[config-store] saved deferred source %s %s update (%s)',
                        source_id, kind, ', '.join(updates))


def run_source_disable(source_id: int):
    """Background counterpart to update_source's disable path (app/routes/
    api.py) — flips is_enabled off, then runs the same cancel/purge/xml-
    refresh follow-up, off the request thread.

    Queued instead of committing inline because SQLite's writer lock is
    database-wide, not per-row: disabling one source could otherwise have to
    wait out busy_timeout (30s) behind an unrelated active scrape's chunked
    commits — and since that wait happened inside the HTTP request, it froze
    whichever gunicorn worker was holding it for the full 30s (observed live
    2026-08-14: with only 2 workers, this made the whole admin UI look
    locked up). A background job can absorb that same wait fine; a browser
    tab shouldn't have to sit through it.
    """
    with flask_app.app_context():
        source = Source.query.get(source_id)
        if not source or not source.is_enabled:
            return  # already disabled, or deleted, before this job ran
        source.is_enabled = False
        db.session.commit()

        from app.routes.tasks import cancel_source_jobs, trigger_source_channel_purge
        cancel_source_jobs(source.name)
        if not _keeps_channels_when_disabled(source.name):
            # Mark stale now (cheap — old M3U/EPG stays on disk and keeps
            # being served, see invalidate_xml_cache's docstring) rather than
            # running the full subprocess rebuild here: the queued purge job
            # below does its own _invalidate_and_refresh_xml() right after,
            # against a query that already excludes this source's channels
            # via Source.is_enabled == True — a rebuild here would produce
            # byte-identical output to that one, just paid for twice.
            invalidate_xml_cache()
            trigger_source_channel_purge(source.id)
        else:
            # No purge job follows for 'custom' or a playlist (their
            # channels aren't deleted on disable), so this is the only
            # rebuild that will happen — must be the real one.
            _invalidate_and_refresh_xml()
        logger.info('[source-disable] %s disabled', source.name)


def run_bulk_channel_update(filters: dict, enable: bool):
    with flask_app.app_context():
        ids = _channel_ids_for_filters(filters or {})
        updated = 0
        if ids:
            if not enable:
                # An explicit bulk disable replaces the automatic retirement
                # decision, so a later schedule extension must not turn it on.
                Channel.query.filter(
                    Channel.id.in_(ids),
                    Channel.disable_reason.in_(AUTO_EVENT_REASONS),
                ).update({'disable_reason': None}, synchronize_session=False)
            # Any explicit bulk enable/disable counts as reviewing the channel, so
            # clear the 'pending' marker — it leaves the "Needs review" filter.
            values = {'is_enabled': enable, 'user_disabled': not enable,
                      'review_state': 'approved'}
            if enable:
                values['is_active'] = True
                values['disable_reason'] = None
                values['last_seen_at'] = datetime.now(timezone.utc)
                values['missed_scrapes'] = 0
            updated = Channel.query.filter(Channel.id.in_(ids)).update(
                values, synchronize_session=False
            )
            db.session.commit()
            _invalidate_and_refresh_xml()
        logger.info(
            '[channel-bulk] %s %d channel(s)',
            'enabled' if enable else 'disabled',
            updated,
        )


def run_bulk_channel_review(filters: dict):
    with flask_app.app_context():
        ids = _channel_ids_for_filters(filters or {})
        updated = 0
        if ids:
            updated = Channel.query.filter(Channel.id.in_(ids)).update(
                {'review_state': 'approved'}, synchronize_session=False
            )
            db.session.commit()
            # No XML refresh: these channels stay is_enabled=False, so M3U/EPG
            # output is unchanged by clearing the pending marker.
        logger.info('[channel-review-bulk] marked %d channel(s) reviewed', updated)


def run_channel_auto_disable(channel_id: int, reason: str):
    with flask_app.app_context():
        ch = Channel.query.get(channel_id)
        if not ch:
            logger.warning('[play] auto-disable skipped; channel_id=%s not found', channel_id)
            return
        if not ch.is_active and not ch.is_enabled and ch.disable_reason == reason:  # exact match is fine; reason already includes DRM type
            return
        ch_name = ch.name
        ch_source_name = ch.source.name if ch.source else '?'
        ch_source_channel_id = ch.source_channel_id

        def _commit_with_retry():
            for _attempt in range(3):
                try:
                    db.session.commit()
                    return
                except _SAOperationalError:
                    db.session.rollback()
                    if _attempt == 2:
                        raise
                    time.sleep(3 * (_attempt + 1))

        # DRM caught at play time: if some bridge mode is on (PrismCast or FastChannels
        # Player) and the source can be bridged, keep the channel active and route it
        # to a bridge feed
        # (same as the audit) instead of disabling it. Otherwise fall through to the
        # legacy disable.
        if reason.startswith('DRM') and _drm_bridge_mode_for(ch_source_name):
            scraper_cls = registry.get(ch_source_name)
            if scraper_cls and getattr(scraper_cls, 'license_url', None):
                if ch.requires_drm_bridge and ch.is_active:
                    return  # already bridged
                ch.requires_drm_bridge = True
                ch.is_active = True
                if not ch.is_enabled and (ch.disable_reason or '').startswith('DRM'):
                    ch.auto_enable()
                ch.disable_reason = None
                _commit_with_retry()
                _invalidate_and_refresh_xml()
                logger.info(
                    '[play] %s detected — bridged channel %s (%s/%s)',
                    reason, ch_name, ch_source_name, ch_source_channel_id,
                )
                return

        was_active = ch.is_active
        ch.requires_drm_bridge = False
        ch.is_active = False
        ch.is_enabled = False
        ch.disable_reason = reason
        if was_active:
            ch.went_inactive_at = datetime.now(timezone.utc)
        _commit_with_retry()
        _invalidate_and_refresh_xml()
        logger.warning(
            '[play] %s detected — auto-disabled channel %s (%s/%s)',
            reason,
            ch_name,
            ch_source_name,
            ch_source_channel_id,
        )


# Cap per scrape: a first-ever scrape inserts the whole lineup, which is the stream
# audit's job. This probe is for the handful of channels a routine scrape adds.
_NEW_CHANNEL_DRM_PROBE_MAX = 25


def run_new_channel_drm_probe(source_name: str, channel_ids: list):
    """Flag newly-scraped DRM channels for the Widevine path before anyone plays them.

    For sources whose default HLS is FairPlay but that also serve CENC DASH+Widevine
    (probe_new_channels_for_drm), only requires_drm_bridge channels get the Widevine
    variant. The stream audit is manual, so otherwise a new DRM channel stays
    unflagged until a first tune fails on FairPlay (Shaka 4040) and the play proxy
    flags it. resolve_dash() returning an MPD means the channel is DRM — on Fubo it
    matched the stream audit on all 159 active channels (119 DRM / 40 clear,
    2026-09-29).
    """
    drm_ids = []
    with flask_app.app_context():
        source = Source.query.filter_by(name=source_name).first()
        if not source or not source.is_enabled:
            return
        scraper_cls = registry.get(source_name)
        if (not scraper_cls or not getattr(scraper_cls, 'probe_new_channels_for_drm', False)
                or not _drm_bridge_mode_for(source_name)):
            return
        channels = (
            Channel.query
            .filter(Channel.id.in_(channel_ids),
                    Channel.is_active == True,
                    Channel.requires_drm_bridge == False)
            .all()
        )
        if not channels:
            return
        scraper = scraper_cls(config=source.config or {})
        try:
            scraper.pre_run_setup()
        except Exception:
            pass
        for ch in channels:
            try:
                result = scraper.resolve_dash(ch.stream_url, allow_cached=False)
            except Exception as e:
                logger.info('[drm-probe] %s: could not check %s: %s', source_name, ch.name, e)
                continue
            if (result or {}).get('mpd_url'):
                # Same end state as the audit's / play proxy's bridge branch. Set
                # inline rather than via run_channel_auto_disable so N channels cost
                # one XML rebuild, not N (~40s each).
                ch.requires_drm_bridge = True
                drm_ids.append(ch.id)
                logger.info('[drm-probe] %s: DRM → plays as Widevine DASH via %s',
                            ch.name, _active_bridge_label(source_name))
        try:
            _apply_scraper_config_updates(source, scraper)
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            logger.warning('[drm-probe] %s: commit failed: %s', source_name, e)
            return
        logger.info('[drm-probe] %s: checked %d new channel(s), %d DRM → Widevine path',
                    source_name, len(channels), len(drm_ids))
        if drm_ids:
            _invalidate_and_refresh_xml()


def _fresh_epg_sids(source, horizon_hours: float = 2.0) -> set[str]:
    """Return source_channel_ids whose programs already cover the next horizon_hours.

    Used to skip redundant content-proxy calls for channels whose EPG data is
    still fresh, reducing API request volume during scrape runs.
    """
    min_end = datetime.now(timezone.utc) + timedelta(hours=horizon_hours)
    rows = (
        db.session.query(Channel.source_channel_id)
        .join(Program, Program.channel_id == Channel.id)
        .filter(
            Channel.source_id == source.id,
            Program.end_time > min_end,
        )
        .distinct()
        .all()
    )
    return {row[0] for row in rows}


_WIN1252_REMAP = str.maketrans({
    0x80: '€',  0x81: None,  0x82: '‚',  0x83: 'ƒ',  0x84: '„',
    0x85: '…',  0x86: '†',  0x87: '‡',  0x88: 'ˆ',  0x89: '‰',
    0x8A: 'Š',  0x8B: '‹',  0x8C: 'Œ',  0x8D: None,  0x8E: 'Ž',
    0x8F: None,  0x90: None,  0x91: ''',  0x92: ''',  0x93: '"',
    0x94: '"',  0x95: '•',  0x96: '–',  0x97: '—',  0x98: '˜',
    0x99: '™',  0x9A: 'š',  0x9B: '›',  0x9C: 'œ',  0x9D: None,
    0x9E: 'ž',  0x9F: 'Ÿ',
    0x00A0: ' ',   # NO-BREAK SPACE → regular space
    0x200B: None,  # ZERO WIDTH SPACE
    0xFFFD: None,  # REPLACEMENT CHARACTER
})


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


def _sanitize_description(s: str | None) -> str | None:
    if not s:
        return None
    s = _try_fix_mojibake(s)
    s = s.translate(_WIN1252_REMAP)
    s = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]+', '', s)  # strip remaining C0 controls
    s = re.sub(r'[\r\n\t]+', ' ', s)
    s = re.sub(r'  +', ' ', s).strip()
    return s or None


def _validate_logo_url(url: str, cache: dict[str, bool]) -> bool:
    cached = cache.get(url)
    if cached is not None:
        return cached

    ok = False
    try:
        resp = _req.head(url, allow_redirects=True, timeout=5)
        content_type = (resp.headers.get('content-type') or '').lower()
        ok = resp.ok and (not content_type or content_type.startswith('image/'))
        if not ok:
            resp = _req.get(url, allow_redirects=True, timeout=5, stream=True)
            content_type = (resp.headers.get('content-type') or '').lower()
            ok = resp.ok and content_type.startswith('image/')
            resp.close()
    except Exception:
        ok = False

    cache[url] = ok
    return ok


def _resolved_logo_url(existing_logo: str | None, incoming_logo: str | None, cache: dict[str, bool]) -> str | None:
    current = (existing_logo or '').strip() or None
    incoming = (incoming_logo or '').strip() or None

    if not incoming:
        return current
    if not current or incoming == current:
        return incoming
    # Bundled logos ship with the app, so a scraper switching to one is taken
    # as-is; without this an existing channel kept its old upstream URL forever.
    if incoming.startswith('/static/'):
        return incoming
    if not incoming.startswith(('http://', 'https://')):
        return current
    # Never keep a non-absolute existing URL when we have an absolute replacement.
    if not (current or '').startswith(('http://', 'https://')):
        if _validate_logo_url(incoming, cache):
            return incoming
        return current
    if _validate_logo_url(incoming, cache):
        return incoming
    return current


def _refresh_auto_channel_numbers() -> None:
    """Settle channel numbers (app.chnum.settle): the one place numbers are
    assigned. Flushes; the caller commits."""
    from app.chnum import settle
    settle()


_IDENTITY_STOPWORDS = {
    'the', 'a', 'an', 'and', '&', 'by', 'of', 'tv', 'hd', 'sd', 'uhd', '4k',
    'channel', 'network', 'live', 'plus', 'es', 'en', 'español', 'espanol',
}


def _name_tokens(name: str) -> set[str]:
    """Lowercase alphanumeric word set with stopwords removed, for identity comparison."""
    words = re.findall(r'[a-z0-9]+', (name or '').lower())
    return {w for w in words if w not in _IDENTITY_STOPWORDS}


def _is_identity_swap(old_name: str, new_name: str) -> bool:
    """True when a channel's name changed enough that it's effectively a different
    channel occupying the same upstream slot (e.g. Vizio reusing a channelId).

    Conservative: ignores case/stopword/HD-suffix noise and only fires when the
    two names share almost no meaningful words, so ordinary renames don't trip it.
    """
    old = (old_name or '').strip()
    new = (new_name or '').strip()
    if not old or not new or old == new:
        return False
    a, b = _name_tokens(old), _name_tokens(new)
    if not a or not b:
        return False
    # Substring/superset rename (e.g. "A&E" → "A&E HD") is not a swap.
    if a <= b or b <= a:
        return False
    overlap = len(a & b) / len(a | b)
    return overlap < 0.34


def _extract_gracenote_id(cd):
    """Gracenote ID a scraper supplied for a channel: the explicit field, or the
    Roku-style "{play_id}|{gracenote_id}" slug encoding."""
    gid = getattr(cd, 'gracenote_id', None) or None
    if not gid and getattr(cd, 'slug', None) and '|' in cd.slug:
        candidate = cd.slug.split('|', 1)[1].strip()
        if candidate and candidate.isdigit():
            gid = candidate
    return gid


def _backfill_stale_native_gracenote(source, channel_data_list):
    """One-time per source: re-sync auto-mode native Gracenote IDs to the source's
    current value, clearing IDs left stale on rotating slots that settled before
    the content-change re-sync existed. CSV and manual IDs are preserved, and no
    review flag is set (silent correction). Reuses the data this scrape already
    fetched, so it costs no extra network and retries until a scrape succeeds."""
    from app.gracenote_map import lookup_gracenote
    current = {cd.source_channel_id: _extract_gracenote_id(cd)
               for cd in channel_data_list if cd.source_channel_id is not None}
    cleared = resynced = 0
    for ch in source.channels.all():
        mode = (getattr(ch, 'gracenote_mode', None)
                or ('manual' if getattr(ch, 'gracenote_locked', False) else 'auto')).strip().lower()
        if mode != 'auto' or ch.source_channel_id not in current:
            continue
        stored = ch.gracenote_id or None
        if not stored:
            continue  # never introduce a new ID here
        csv_match = lookup_gracenote(source.name, ch.source_channel_id)
        if csv_match and csv_match.get('tmsid') == stored:
            continue  # community-CSV mapping — preserve
        new_val = current[ch.source_channel_id]  # source's current native value (may be None)
        if stored == (new_val or None):
            continue
        ch.gracenote_id = new_val
        if new_val is None:
            cleared += 1
            logger.info('[%s] gracenote backfill: cleared stale ID %s on %r (id=%s)',
                        source.name, stored, ch.name, ch.source_channel_id)
        else:
            resynced += 1
    if cleared or resynced:
        logger.info('[%s] gracenote backfill: cleared %d stale, re-synced %d native ID(s)',
                    source.name, cleared, resynced)


def _sync_intrinsic_drm_bridge(source) -> None:
    """Mirror channels that are inherently bridge-only into requires_drm_bridge.

    Most DRM-capable sources only need this for DASH rows. Some premium sources,
    such as DirecTV Stream, are all-DRM even when their manifests are HLS; those
    scrapers advertise all_channels_require_drm_bridge. The flag is gated on
    whether some bridge mode (PrismCast or FastChannels Player) is on for this source and only
    flips requires_drm_bridge; audit still owns disable/dead state.

    A source without license handling can't have bridge channels, so any flag
    left from before it dropped DRM (Warner TVE, 2026-10) is cleared."""
    scraper_cls = registry.get(source.name)
    if not scraper_cls:
        return
    if not getattr(scraper_cls, 'license_url', None):
        cleared = source.channels.filter(Channel.requires_drm_bridge.is_(True)).update(
            {Channel.requires_drm_bridge: False}, synchronize_session='fetch')
        if cleared:
            logger.info('[%s] requires_drm_bridge cleared on %d channel(s): source has no DRM',
                        source.name, cleared)
        return
    want = _drm_bridge_mode_for(source.name)
    q = source.channels
    label = 'all'
    if not getattr(scraper_cls, 'all_channels_require_drm_bridge', False):
        q = q.filter(Channel.stream_type == 'dash')
        label = 'DASH'
    changed = 0
    for ch in q.all():
        if bool(ch.requires_drm_bridge) != want:
            ch.requires_drm_bridge = want
            changed += 1
    if changed:
        logger.info('[%s] %s %d %schannel(s) as bridge-only', source.name,
                    'marked' if want else 'unmarked', changed, '' if label == 'all' else f'{label} ')


def _upsert_channels(source, channel_data_list, gracenote_auto_fill: bool = True, active_geos: set | None = None,
                     miss_threshold: int = _CHANNEL_MISS_THRESHOLD, rehome_by_guide_key: bool = False,
                     allow_suspicious_collapse: bool = False, pinned_channel_ids: frozenset = frozenset(),
                     excluded_channel_ids: frozenset = frozenset(),
                     hide_missing_event_channels: bool = False,
                     kept_channel_ids: frozenset = frozenset()):
    existing = {ch.source_channel_id: ch for ch in source.channels.all()}
    # Build a guide_key → channel index so we can re-use an existing DB row
    # when a scraper assigns a new uuid to the same content (e.g. Vidaa rotating
    # a channel slot).  Only channels with a guide_key participate; if two DB rows
    # share the same guide_key the slot is ambiguous and rehoming is skipped.
    gk_index: dict[str, object] = {}
    gk_ambiguous: set[str] = set()
    if rehome_by_guide_key:
        for _src_id, _ch in existing.items():
            _gk = _ch.guide_key or ''
            if not _gk:
                continue
            if _gk in gk_index:
                gk_ambiguous.add(_gk)
            else:
                gk_index[_gk] = _ch
    incoming_ids = {cd.source_channel_id for cd in channel_data_list} if rehome_by_guide_key else set()

    logo_validation_cache: dict[str, bool] = {}
    seen_at = datetime.now(timezone.utc)

    # Resolve how newly-discovered channels should enter: 'enabled' (flow straight
    # into feeds, the historical default) or 'review' (held in the review queue with
    # is_enabled=False, review_state='pending' — invisible to every feed/M3U/EPG
    # until a user approves).  Per-source policy wins; 'inherit' defers to the
    # global AppSettings.auto_allow_new_channels switch.  Only affects true inserts;
    # returning/rehomed channels keep their prior state.
    # Event channels (fc:event) are an exception when
    # AppSettings.event_channels_skip_review is on (default): they enter enabled
    # even under an inherited or explicit per-source 'review' policy, because the
    # sport/league/team/event-group choice already selected them and a held event
    # can miss its window (#83).
    _app_settings = AppSettings.get()
    _policy = (getattr(source, 'new_channel_policy', None) or 'inherit')
    if _policy == 'inherit':
        _auto_allow = getattr(_app_settings, 'auto_allow_new_channels', True)
        _policy = 'enabled' if _auto_allow else 'review'
    _policy_review = _policy == 'review'
    _events_skip_review = getattr(_app_settings, 'event_channels_skip_review', True) is not False

    for cd in channel_data_list:
        if cd.name:
            try:
                cd.name = cd.name.encode('latin-1').decode('utf-8')
            except (UnicodeDecodeError, UnicodeEncodeError):
                pass
            cd.name = cd.name.replace(',', '')
        ch = existing.get(cd.source_channel_id)

        # Secondary lookup: when the uuid changed but guide_key is stable, migrate
        # the existing DB row to the new uuid so user settings are preserved.
        if ch is None and rehome_by_guide_key:
            _gk = getattr(cd, 'guide_key', None) or ''
            if _gk and _gk not in gk_ambiguous:
                _candidate = gk_index.get(_gk)
                if (_candidate is not None
                        and _candidate.missed_scrapes > 0
                        and _candidate.source_channel_id not in incoming_ids):
                    logger.info(
                        '[%s] rehoming channel by guide_key %r: %s → %s (%r → %r)',
                        source.name, _gk,
                        _candidate.source_channel_id, cd.source_channel_id,
                        _candidate.name, cd.name,
                    )
                    del existing[_candidate.source_channel_id]
                    _candidate.source_channel_id = cd.source_channel_id
                    existing[cd.source_channel_id] = _candidate
                    del gk_index[_gk]  # prevent double-rehoming the same slot
                    ch = _candidate

        gracenote_id = _extract_gracenote_id(cd)

        if ch:
            stream_url_changed = ch.stream_url != cd.stream_url
            # Detect when a slot now carries *different content* than before — e.g.
            # Vizio rotating a fixed FEATURED promo slot from "Duck Dynasty by A&E"
            # to "Garfield and Friends". This invalidates any retained auto
            # Gracenote ID (otherwise the slot keeps serving the previous
            # occupant's guide). Prefer guide_key, the source's content/schedule
            # key, when both sides have one; fall back to a conservative name-swap
            # heuristic for sources that don't expose a guide_key. A pure rebrand
            # with a stable guide_key is NOT a content change.
            old_name = ch.name
            old_gk   = (ch.guide_key or '').strip()
            new_gk   = (getattr(cd, 'guide_key', None) or '').strip()
            if old_gk and new_gk:
                content_changed = old_gk != new_gk
            else:
                content_changed = _is_identity_swap(old_name, cd.name)
            if content_changed:
                # Persistent rotator signal — count every swap regardless of enabled
                # state, so a rotating slot (Vizio FEATURED*, etc.) is flagged on any
                # source. Snapshot the prior occupant before name/gracenote_id are
                # overwritten below (used by the changes report and badge tooltip).
                ch.content_swap_count    = (ch.content_swap_count or 0) + 1
                ch.previous_name         = old_name
                ch.previous_gracenote_id = ch.gracenote_id or None
                if ch.is_enabled:
                    logger.warning('[%s] enabled slot content changed (id=%s): %r → %r (guide_key %r → %r); flagging for Gracenote review',
                                   source.name, ch.source_channel_id, old_name, cd.name,
                                   old_gk or None, new_gk or None)
                    ch.identity_changed_at = seen_at
            ch.name          = cd.name
            ch.playlist_group = getattr(cd, 'playlist_group', None)
            ch.stream_url    = cd.stream_url
            ch.retire_at     = getattr(cd, 'retire_at', None)
            ch.delete_at     = getattr(cd, 'delete_at', None)
            ch.sport         = getattr(cd, 'sport', None)
            ch.league        = getattr(cd, 'league', None)
            ch.stream_type   = cd.stream_type
            ch.provider_number = cd.provider_number
            old_logo_url = ch.logo_url
            if not getattr(ch, 'logo_url_pinned', False):
                next_logo = _resolved_logo_url(ch.logo_url, cd.logo_url, logo_validation_cache)
                if next_logo != (ch.logo_url or None) and next_logo != (cd.logo_url or '').strip():
                    logger.info('[%s] keeping existing logo for %s after invalid replacement URL from scrape',
                                source.name, cd.name)
                ch.logo_url = next_logo
                if old_logo_url and old_logo_url != (next_logo or ''):
                    delete_cached_logo(old_logo_url)
                    logger.debug('[%s] evicted cached logo for %s (URL changed)', source.name, cd.name)
            ch.slug          = cd.slug
            ch.category      = ch.category_override or category_for_channel(cd.name, cd.category, source.name)
            ch.language      = ch.language_override or cd.language
            ch.country       = cd.country
            ch.tags          = ','.join(cd.tags) if getattr(cd, 'tags', None) else None
            if getattr(cd, 'description', None):
                ch.description = _sanitize_description(cd.description)
            if getattr(cd, 'guide_key', None):
                ch.guide_key = cd.guide_key
            # Placeholder-guide fields track the source, including being
            # removed there. None for every scraper but playlists, whose rows
            # are NULL anyway — so this never touches a custom channel's
            # user-set block length (custom channels aren't upserted).
            ch.guide_title = getattr(cd, 'guide_title', None)
            ch.guide_art = getattr(cd, 'guide_art', None)
            if getattr(cd, 'guide_block_minutes', None) is not None or ch.guide_block_minutes is not None:
                ch.guide_block_minutes = getattr(cd, 'guide_block_minutes', None)
            # Don't resurrect channels the stream audit flagged as Dead, VOD, NotAuthorized, or DRM
            # unless the stream URL changed (source may have fixed the channel).
            _flagged = ch.disable_reason in ('Dead', 'VOD', 'NotAuthorized') or (ch.disable_reason or '').startswith('DRM')
            if _flagged and not stream_url_changed:
                ch.is_active  = False  # re-enforce — a prior scrape may have revived it
                ch.is_enabled = False
            else:
                if (ch.missed_scrapes or 0) > 0:
                    ch.returned_at = seen_at
                ch.is_active = True
                if ch.disable_reason in (EVENT_MISSING_REASON, EVENT_SCHEDULE_MISSING_REASON,
                                         EVENT_FILTERED_REASON):
                    restore_event(ch, ch.disable_reason)
                if stream_url_changed and _flagged:
                    ch.disable_reason = None  # clear flag; let next audit re-check
            if ch.retire_at and _utc_aware(ch.retire_at) <= seen_at:
                hide_event(ch, EVENT_RETIRED_REASON, seen_at)
            elif ch.disable_reason == EVENT_RETIRED_REASON:
                # A later scrape moved the event past its old retirement time.
                # Restore only channels that retirement itself disabled.
                restore_event(ch, EVENT_RETIRED_REASON)
            ch.last_seen_at = seen_at
            ch.missed_scrapes = 0
            if cd.source_channel_id in pinned_channel_ids and not ch.scrape_pinned:
                ch.scrape_pinned = True  # scraper-declared exemption from channel_miss_threshold
            mode = (getattr(ch, 'gracenote_mode', None) or ('manual' if getattr(ch, 'gracenote_locked', False) else 'auto')).strip().lower()
            # Auto mode tracks the source. Normally we keep an existing ID when a
            # scrape returns nothing (transient source gaps shouldn't wipe a good
            # ID). But when the slot's *content* changed we must re-sync to the
            # source's current value — even if that's None — so a rotating slot
            # can't keep serving the previous occupant's Gracenote schedule.
            # Manual/Off modes are user-owned and left untouched (the content-change
            # flag still surfaces so the user can fix a now-wrong manual ID).
            if mode == 'auto' and gracenote_auto_fill:
                if content_changed:
                    if (ch.gracenote_id or None) != (gracenote_id or None):
                        logger.warning('[%s] re-syncing auto Gracenote ID on content change for %r: %s → %s',
                                       source.name, cd.name, ch.gracenote_id, gracenote_id)
                    ch.gracenote_id = gracenote_id  # may be None → drops the stale ID
                elif gracenote_id is not None:
                    ch.gracenote_id = gracenote_id
        else:
            _born_pending = _policy_review and not (
                _events_skip_review and EVENT_CHANNEL_TAG in (getattr(cd, 'tags', None) or ())
            )
            new_channel = Channel(
                source_id         = source.id,
                source_channel_id = cd.source_channel_id,
                name              = cd.name,
                stream_url        = cd.stream_url,
                stream_type       = cd.stream_type,
                logo_url          = cd.logo_url,
                slug              = cd.slug,
                category          = category_for_channel(cd.name, cd.category, source.name),
                language          = cd.language,
                country           = cd.country,
                tags              = ','.join(cd.tags) if getattr(cd, 'tags', None) else None,
                playlist_group    = getattr(cd, 'playlist_group', None),
                sport             = getattr(cd, 'sport', None),
                league            = getattr(cd, 'league', None),
                description       = _sanitize_description(cd.description) if getattr(cd, 'description', None) else None,
                number            = None,
                provider_number   = cd.provider_number,
                gracenote_id      = gracenote_id if gracenote_auto_fill else None,
                gracenote_locked  = False,
                gracenote_mode    = (getattr(cd, 'gracenote_mode', None) or 'auto'),
                guide_key         = getattr(cd, 'guide_key', None),
                guide_title       = getattr(cd, 'guide_title', None),
                guide_art         = getattr(cd, 'guide_art', None),
                guide_block_minutes = getattr(cd, 'guide_block_minutes', None),
                last_seen_at      = seen_at,
                first_seen_at     = seen_at,
                is_active         = True,
                is_enabled        = not _born_pending,
                review_state      = 'pending' if _born_pending else 'approved',
                missed_scrapes    = 0,
                scrape_pinned     = cd.source_channel_id in pinned_channel_ids,
            )
            if hasattr(Channel, 'retire_at'):
                new_channel.retire_at = getattr(cd, 'retire_at', None)
                new_channel.delete_at = getattr(cd, 'delete_at', None)
                if new_channel.retire_at and _utc_aware(new_channel.retire_at) <= seen_at:
                    hide_event(new_channel, EVENT_RETIRED_REASON, seen_at)
            db.session.add(new_channel)

    seen = {cd.source_channel_id for cd in channel_data_list}
    existing_active_ids = {ch_id for ch_id, ch in existing.items() if ch.is_active}
    missing_active_ids = existing_active_ids - seen - kept_channel_ids
    # Explicit scraper filters are not missing upstream channels. Identify them
    # from the fetched inventory, including rows imported before tags existed.
    filtered_ids = (set(excluded_channel_ids) & set(existing)) - seen
    for ch_id in filtered_ids:
        ch = existing[ch_id]
        if hide_missing_event_channels and EVENT_CHANNEL_TAG in (ch.tags or '').split(','):
            hide_event(ch, EVENT_FILTERED_REASON, seen_at)
        else:
            if ch.is_active:
                ch.went_inactive_at = seen_at
            ch.is_active = False
        # Keep user settings and refresh last_seen_at while upstream still
        # lists the channel, so orphan cleanup does not erase filtered rows.
        ch.last_seen_at = seen_at
        ch.missed_scrapes = 0

    # Event inventories are short-lived: a successful refresh that no longer
    # lists an event should remove it from output immediately. Keep its row and
    # user choices until the normal event deletion deadline.
    missing_event_ids = {
        ch_id for ch_id in set(existing) - seen - filtered_ids
        if hide_missing_event_channels
        and EVENT_CHANNEL_TAG in (existing[ch_id].tags or '').split(',')
        and not existing[ch_id].scrape_pinned
    }
    newly_hidden = 0
    for ch_id in missing_event_ids:
        ch = existing[ch_id]
        if ch.is_active:
            ch.missed_scrapes = (ch.missed_scrapes or 0) + 1
            newly_hidden += 1
        hide_event(ch, EVENT_SCHEDULE_MISSING_REASON, seen_at)
    if newly_hidden:
        logger.info('[%s] hid %d events absent from refreshed schedule', source.name, newly_hidden)

    # Channels from regions the scraper no longer has configured are intentionally
    # absent — exclude them from the collapse ratio so a region removal doesn't
    # trigger the false-positive guard.
    if active_geos is not None:
        region_removed_ids = {
            ch_id for ch_id in missing_active_ids
            if (existing[ch_id].country or '').upper() not in active_geos
        }
    else:
        region_removed_ids = set()
    missing_active_organic = missing_active_ids - region_removed_ids - filtered_ids - missing_event_ids

    # Guard against upstream/parser glitches returning a tiny partial lineup.
    # If we previously had a substantial active set and the new fetch would
    # deactivate most of it, keep the old rows active and log loudly instead
    # of collapsing the source to a handful of channels.
    organic_existing = len(existing_active_ids - region_removed_ids - filtered_ids - missing_event_ids)
    if organic_existing > 0:
        missing_ratio = len(missing_active_organic) / max(organic_existing, 1)
    else:
        missing_ratio = 0.0
    suspicious_collapse = (
        organic_existing >= 50
        and len(seen) < max(25, int(organic_existing * 0.35))
        and missing_ratio >= 0.6
    )

    # Always deactivate channels from removed regions regardless of collapse guard.
    # Clear last_seen_at so the orphan-cleanup query treats them as immediately
    # eligible — their last_seen_at reflects the previous scrape (today), which
    # would otherwise keep them past the N-day cutoff.
    for ch_id in region_removed_ids:
        ch = existing[ch_id]
        ch.missed_scrapes = (ch.missed_scrapes or 0) + 1
        if ch.is_active:
            ch.went_inactive_at = seen_at
        ch.is_active = False
        ch.last_seen_at = None
        logger.info(
            '[%s] marking inactive — region %s no longer configured: %s (%s)',
            source.name,
            ch.country,
            ch.name,
            ch.source_channel_id,
        )

    if suspicious_collapse and not allow_suspicious_collapse:
        logger.warning(
            '[%s] suspicious channel refresh collapse: existing_active=%d incoming=%d missing_active=%d; preserving prior active rows',
            source.name,
            len(existing_active_ids),
            len(seen),
            len(missing_active_organic),
        )
    else:
        for ch_id, ch in existing.items():
            if (ch_id not in seen and ch_id not in region_removed_ids and ch_id not in filtered_ids
                    and ch_id not in missing_event_ids and ch_id not in kept_channel_ids):
                # Event groups are short-lived. Keep their policy in the source
                # config even when the entire group is absent from this import.
                group = ch.playlist_group
                if group is None and is_playlist_source(source.name):
                    group = (ch.tags or '').split(',', 1)[0]
                event_limit = event_group_miss_limit(source.config or {}, group) if is_playlist_source(source.name) else 0
                if event_limit and not ch.scrape_pinned:
                    next_missed = (ch.missed_scrapes or 0) + 1
                    ch.missed_scrapes = next_missed
                    if next_missed >= event_limit:
                        delete_event(ch)
                        logger.info('[%s] deleted event after %d missed playlist imports: %s (%s)',
                                    source.name, next_missed, ch.name, ch.source_channel_id)
                    else:
                        hide_event(ch, EVENT_MISSING_REASON, seen_at)
                        if next_missed == 1:
                            logger.info('[%s] hid missing event; delete after %d missed imports: %s (%s)',
                                        source.name, event_limit, ch.name, ch.source_channel_id)
                    continue
                disable_after_misses = linear_group_miss_limit(source.config or {}, group) if is_playlist_source(source.name) else 0
                if not ch.is_active and not (disable_after_misses and ch.is_enabled and not ch.scrape_pinned):
                    continue  # already inactive and no pending playlist auto-disable
                next_missed = (ch.missed_scrapes or 0) + 1
                ch.missed_scrapes = next_missed
                if disable_after_misses and next_missed >= disable_after_misses and ch.is_enabled and not ch.scrape_pinned:
                    ch.is_enabled = False
                    ch.disable_reason = 'Missing from playlist'
                    logger.info(
                        '[%s] auto-disabled after %d missed playlist imports: %s (%s)',
                        source.name, next_missed, ch.name, ch.source_channel_id,
                    )
                if ch.is_active and next_missed >= miss_threshold:
                    if ch.scrape_pinned:
                        logger.info(
                            '[%s] missed %d scrapes but scrape_pinned — keeping active: %s (%s)',
                            source.name,
                            next_missed,
                            ch.name,
                            ch.source_channel_id,
                        )
                    else:
                        ch.is_active = False
                        ch.went_inactive_at = seen_at
                        logger.info(
                            '[%s] marking inactive after %d missed channel scrapes: %s (%s)',
                            source.name,
                            next_missed,
                            ch.name,
                            ch.source_channel_id,
                        )
    # One-time per source: correct Gracenote IDs left stale on rotating slots that
    # settled before the content-change re-sync existed (e.g. Vizio FEATURED promo
    # carousels still pointing at a previous occupant's schedule). Gated so it runs
    # once, only on a scrape that actually returned channels, and only when
    # auto-fill is enabled — matching the forward-fix's auto-mode semantics.
    if (gracenote_auto_fill and channel_data_list
            and not getattr(source, 'gracenote_resync_done', False)):
        _backfill_stale_native_gracenote(source, channel_data_list)
        source.gracenote_resync_done = True
    _sync_intrinsic_drm_bridge(source)
    db.session.flush()
    _refresh_auto_channel_numbers()


def _prune_old_programs(batch_size: int = 1000):
    """Delete programs that ended more than 2 hours ago, in batches.

    Use timezone-aware UTC to match the rest of the worker's program handling
    and avoid Python 3.12's utcnow() deprecation warning.

    Batches are committed individually so the SQLite write lock is held only
    briefly and yielded between batches. The batch size is deliberately small:
    a 5k+ row DELETE committed in one shot can hold the single writer long
    enough to exhaust a concurrent scrape's busy_timeout (observed as
    '[source] DB locked' retries). Keeping each commit sub-second lets any
    other writer slip in between batches well within busy_timeout.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(hours=2)
    total_deleted = 0

    while True:
        ids = [
            row[0] for row in (
                Program.query
                .filter(Program.end_time < cutoff)
                .order_by(Program.end_time.asc())
                .with_entities(Program.id)
                .limit(batch_size)
                .all()
            )
        ]
        if not ids:
            break

        deleted = (
            Program.query
            .filter(Program.id.in_(ids))
            .delete(synchronize_session=False)
        ) or 0
        db.session.commit()
        total_deleted += deleted

        if deleted < batch_size:
            break
        yield_writer_lock()

    if total_deleted:
        logger.info('[worker] pruned %d expired EPG entries', total_deleted)


def _retire_expired_event_channels() -> int:
    """Apply scraper-supplied deadlines to channels tagged as events."""
    if not hasattr(Channel, 'retire_at'):
        return 0

    now = datetime.now(timezone.utc)
    retired = 0
    deleted = 0
    due = Channel.query.filter(or_(
        Channel.retire_at <= now,
        Channel.delete_at <= now,
    )).all()
    for ch in due:
        if EVENT_CHANNEL_TAG not in (ch.tags or '').split(','):
            continue
        # SQLite returns naive datetimes even for timezone-aware columns.
        delete_at = _utc_aware(ch.delete_at)
        retire_at = _utc_aware(ch.retire_at)
        if delete_at and now >= delete_at:
            delete_event(ch)
            deleted += 1
        elif retire_at and now >= retire_at:
            if hide_event(ch, EVENT_RETIRED_REASON, now):
                retired += 1
    if retired or deleted:
        db.session.commit()
        logger.info('[worker] retired %d time-limited channel(s), deleted %d', retired, deleted)
    return retired + deleted


# Shared by _prune_bogus_programs and _upsert_programs, which must agree on
# what counts as a "sane" program timestamp.
_BOGUS_TIMESTAMP_FUTURE_DAYS = 90  # nothing legitimate is scheduled >90d out
_BOGUS_TIMESTAMP_PAST_DAYS   = 7   # anything this old should already be gone


def _prune_bogus_programs(batch_size: int = 1000):
    """Delete EPG rows with impossible timestamps a scraper mis-parsed.

    _prune_old_programs only trims the past; a scraper timestamp bug (observed:
    stirr emitting end_time values around year 8390) can leave far-future junk
    that the normal prune never touches and that sits in the table forever.
    """
    now = datetime.now(timezone.utc)
    hi = now + timedelta(days=_BOGUS_TIMESTAMP_FUTURE_DAYS)
    lo = now - timedelta(days=_BOGUS_TIMESTAMP_PAST_DAYS)
    total_deleted = 0

    while True:
        # Two single-column queries (each a seekable indexed range scan) instead
        # of one OR spanning both end_time and start_time — SQLite's OR
        # optimization only produces indexed seeks when every term shares a
        # column; mixing columns forces a full index scan on every batch.
        ids = sorted({
            row[0] for row in (
                Program.query
                .filter(or_(Program.end_time > hi, Program.end_time < lo))
                .with_entities(Program.id)
                .limit(batch_size)
                .all()
            )
        } | {
            row[0] for row in (
                Program.query
                .filter(or_(Program.start_time > hi, Program.start_time < lo))
                .with_entities(Program.id)
                .limit(batch_size)
                .all()
            )
        })
        if not ids:
            break

        deleted = (
            Program.query
            .filter(Program.id.in_(ids))
            .delete(synchronize_session=False)
        ) or 0
        db.session.commit()
        total_deleted += deleted
        yield_writer_lock()

    if total_deleted:
        logger.info('[worker] pruned %d bogus-timestamp EPG entries', total_deleted)


def _cleanup_orphans(batch_size: int = 2000):
    """Delete rows whose parent records no longer exist, in small batches.

    Each batch is committed immediately so the write lock is held only briefly.
    Avoids locking contention with gunicorn workers during startup cleanup.
    """
    import sqlalchemy as _sa

    deleted_programs = 0
    while True:
        ids = [
            row[0] for row in db.session.execute(text(
                "SELECT p.id FROM programs p "
                "LEFT JOIN channels c ON p.channel_id = c.id "
                "WHERE c.id IS NULL LIMIT :n"
            ), {"n": batch_size}).fetchall()
        ]
        if not ids:
            break
        db.session.execute(
            _sa.delete(Program).where(Program.id.in_(ids))
        )
        deleted_programs += len(ids)
        db.session.commit()
        if len(ids) < batch_size:
            break

    deleted_channels = 0
    while True:
        ids = [
            row[0] for row in db.session.execute(text(
                "SELECT c.id FROM channels c "
                "LEFT JOIN sources s ON c.source_id = s.id "
                "WHERE s.id IS NULL LIMIT :n"
            ), {"n": batch_size}).fetchall()
        ]
        if not ids:
            break
        db.session.execute(
            _sa.delete(Channel).where(Channel.id.in_(ids))
        )
        deleted_channels += len(ids)
        db.session.commit()
        if len(ids) < batch_size:
            break

    if deleted_programs or deleted_channels:
        logger.info(
            '[worker] cleaned %d orphan programs and %d orphan channels',
            deleted_programs,
            deleted_channels,
        )


def _normalize_episode(season, episode):
    """Strip season-prefixed compound episode codes (S4E01 arriving as 401).

    Several upstreams (Plex, TCL, Tubi, Pluto) send production-code style
    episode numbers with the season prepended: S4E01 → 401, S3E07 → 307.
    Detect via ``episode // 100 == season`` and keep only the episode part.

    Only applied for season >= 2. In season 1 the compound form (S1E18 → 118)
    is mathematically indistinguishable from a genuine high-numbered episode of
    a long single-season show — daily court/talk strips and telenovelas
    routinely run season 1 well past episode 100 — so stripping there silently
    collapsed real episodes (150 → 50) and corrupted EPG/DVR episode identity.
    Leaving season-1 values untouched is the safe choice; the worst case is a
    cosmetic prefix in the displayed episode number. Season-1 rows previously
    mangled self-heal to their genuine value as each scrape window is rewritten.

    Exact multiples of 100 (E00 doesn't exist in the compound scheme) and
    genuine large numbers (S5 E105, S12 E4991) fail the checks and pass through.
    Non-integer season/episode values are returned untouched (never coerced).
    """
    try:
        s = int(season)
        e = int(episode)
    except (TypeError, ValueError):
        return episode
    if s >= 2 and e >= 100 and e // 100 == s and e % 100 != 0:
        return e % 100
    return episode


def _upsert_programs(source, program_data_list, progress_cb=None):
    if not program_data_list:
        return
    channels = {ch.source_channel_id: ch for ch in source.channels.all()}
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=2)

    # Reject programs with impossible timestamps before they influence anything
    # below — scraper-side date parsing bugs (unit-ambiguous epoch values,
    # corrupt upstream feed data) have produced multi-millennium start/end
    # times in the past (e.g. stirr ~year 8390, freelivesports ~year 1783). A
    # bogus far-future end_time left in would also blow out the delete-window
    # calculation just below, since win_end takes the max end_time seen.
    sanity_hi = now + timedelta(days=_BOGUS_TIMESTAMP_FUTURE_DAYS)
    sanity_lo = now - timedelta(days=_BOGUS_TIMESTAMP_PAST_DAYS)
    bogus_skipped = 0
    # Plausible dates that are just old (start/end within the past year,
    # nothing in the future range) are an upstream feed serving a stale
    # schedule — e.g. freelivesports HorizonSports keeps months-old rows.
    # That's routine and logged at INFO; anything else (far future, ancient,
    # missing) smells like a parse bug and stays a WARNING.
    stale_skipped = 0
    stale_floor = now - timedelta(days=365)

    incoming_by_channel_id: dict[int, list] = {}
    for pd in program_data_list:
        ch = channels.get(pd.source_channel_id)
        if not ch:
            continue
        start = _utc_aware(pd.start_time)
        end = _utc_aware(pd.end_time)
        if start is None or end is None or not (sanity_lo <= start <= sanity_hi) or not (sanity_lo <= end <= sanity_hi):
            if start is not None and end is not None and stale_floor <= start <= end <= sanity_hi and start < sanity_lo:
                stale_skipped += 1
            else:
                bogus_skipped += 1
            continue
        incoming_by_channel_id.setdefault(ch.id, []).append(pd)

    if stale_skipped:
        logger.info(
            '[%s] skipped %d stale program(s) from upstream (older than %d days)',
            source.name, stale_skipped, _BOGUS_TIMESTAMP_PAST_DAYS,
        )
    if bogus_skipped:
        logger.warning(
            '[%s] rejected %d program(s) with out-of-range start/end timestamps',
            source.name, bogus_skipped,
        )

    # Delete only the time window covered by the incoming batch, so programs
    # beyond that window (fetched in earlier runs) are preserved.  This lets
    # sources like Roku — which return a short lookahead per request — build
    # up a rolling horizon across repeated fetches.
    #
    # Group channels by their (win_start, win_end) so scrapers that return the
    # same range for every channel (e.g. TCL's 426 channels) collapse to a
    # single DELETE rather than one per channel.
    window_to_ids: dict[tuple, list[int]] = {}
    for channel_id, incoming_rows in incoming_by_channel_id.items():
        active_rows = [row for row in incoming_rows if _utc_aware(row.end_time) > cutoff]
        if not active_rows:
            continue
        # Delete window covers ALL incoming rows for this channel, not just active ones.
        # Using only active_rows for win_start would miss programs that aged past the
        # cutoff between the scrape and the upsert, leaving stale rows permanently.
        win_start = min(_utc_aware(row.start_time) for row in incoming_rows)
        win_end   = max(_utc_aware(row.end_time)   for row in incoming_rows)
        window_to_ids.setdefault((win_start, win_end), []).append(channel_id)

    _ID_BATCH = 900  # stay under SQLite's default variable limit
    pacer = WritePacer()
    for (win_start, win_end), ch_ids in window_to_ids.items():
        for i in range(0, len(ch_ids), _ID_BATCH):
            delete_in_batches(
                Program,
                Program.channel_id.in_(ch_ids[i:i + _ID_BATCH]),
                Program.end_time   >  win_start,
                Program.start_time <  win_end,
                pacer=pacer,
            )
    pacer.finish()

    rows = []
    for channel_id, pd_list in incoming_by_channel_id.items():
        for pd in pd_list:
            rows.append({
                'channel_id':    channel_id,
                'title':         pd.title,
                'description':   _sanitize_description(pd.description),
                'start_time':    pd.start_time,
                'end_time':      pd.end_time,
                'poster_url':    pd.poster_url,
                'category':      pd.category,
                'rating':        pd.rating,
                'episode_title': pd.episode_title,
                'season':        pd.season,
                'episode':       _normalize_episode(pd.season, pd.episode),
                'original_air_date': pd.original_air_date,
                'is_live':           pd.is_live,
                'program_type':      getattr(pd, 'program_type', None),
                'series_id':         getattr(pd, 'series_id',    None),
                'episode_id':        getattr(pd, 'episode_id',   None),
            })
    # Write in chunks so the write lock isn't held for the full batch.
    _CHUNK = 500
    total_rows = len(rows)
    pacer = WritePacer()
    for i in range(0, total_rows, _CHUNK):
        db.session.execute(Program.__table__.insert(), rows[i:i + _CHUNK])
        pacer.wrote()
        if progress_cb:
            progress_cb('db', min(i + _CHUNK, total_rows), total_rows)
    pacer.finish()


# A scrape that ends in ScrapeRetrySoonError asks for an early retry: the
# scraper worker stores when, and the scheduler (a separate process) enqueues
# it then. A few tries, further apart each time, then the normal interval.
_SCRAPE_RETRY_KEY = 'fastchannels:scrape_retry:{}'
_SCRAPE_RETRY_MINUTES = (5, 10, 15)


def _schedule_scrape_retry(source_name: str) -> int | None:
    """Store the next early retry; its delay in minutes, or None when the
    tries are used up."""
    try:
        r = redis.from_url(flask_app.config['REDIS_URL'])
        key = _SCRAPE_RETRY_KEY.format(source_name)
        attempt = int(r.hget(key, 'attempt') or 0)
        if attempt >= len(_SCRAPE_RETRY_MINUTES):
            return None
        minutes = _SCRAPE_RETRY_MINUTES[attempt]
        r.hset(key, mapping={'attempt': attempt + 1, 'at': time.time() + minutes * 60})
        r.expire(key, 86400)
        return minutes
    except Exception as e:
        logger.warning('[%s] Could not schedule an early retry: %s', source_name, e)
        return None


def _clear_scrape_retry(source_name: str) -> None:
    try:
        redis.from_url(flask_app.config['REDIS_URL']).delete(_SCRAPE_RETRY_KEY.format(source_name))
    except Exception:
        pass


def _take_scrape_retry(r, source_name: str) -> bool:
    """True once when a source's early retry is due. The attempt count stays
    until a scrape succeeds."""
    key = _SCRAPE_RETRY_KEY.format(source_name)
    at = r.hget(key, 'at')
    if at is None or float(at) > time.time():
        return False
    return bool(r.hdel(key, 'at'))


# In-memory record of when each source was last enqueued, so we don't
# double-queue a source that's still running (last_scraped_at not yet updated).
_last_enqueued: dict[str, datetime] = {}

# In-memory record of when a source was first seen continuously "active" (a
# scrape job queued/started that the scheduler keeps skipping). A genuinely hung
# scrape holds its slot until the RQ job_timeout (up to an hour) with no signal,
# so we track how long it's been stuck and surface a warning once it crosses the
# threshold. Cleared as soon as the source is no longer active.
_active_since: dict[str, datetime] = {}
# Sources we've already warned about while currently stuck, so each hang logs
# (and stamps last_error) once rather than every scheduler tick. Cleared on clear.
_stuck_warned: set[str] = set()

# Prefix that tags the last_error WE set for a hung scrape, so _clear_source_stuck
# can recognise and retract its own message without touching a real scraper error.
_STUCK_ERROR_PREFIX = 'Scrape stuck/active'


def _note_source_stuck(source, now):
    """Track a source whose scrape slot is held by an active/hung job and warn
    (once) if it has been stuck well past its interval. Returns nothing."""
    started = _active_since.setdefault(source.name, now)
    stuck_min = (now - started).total_seconds() / 60
    # A normal scrape finishes inside one interval; flag at 2 intervals (floor
    # 30m) so slow-but-progressing runs don't trip it, but a true hang does.
    interval = source.scrape_interval or 0
    threshold = max(2 * interval, 30) if interval else 30
    if stuck_min > threshold and source.name not in _stuck_warned:
        _stuck_warned.add(source.name)
        logger.warning(
            '[scheduler] %s scrape has held its slot for %.0fm (interval=%dm) — '
            'job likely hung; not re-enqueuing until it clears.',
            source.name, stuck_min, interval,
        )
        # Don't clobber a genuine scraper error with the generic stuck message —
        # only surface "stuck" when nothing more specific is already recorded.
        if not (source.last_error or '').strip():
            try:
                source.last_error = (
                    f'{_STUCK_ERROR_PREFIX} for {stuck_min:.0f}m (interval={interval}m) — '
                    f'job likely hung; will not re-enqueue until it clears.'
                )
                db.session.commit()
            except Exception:
                db.session.rollback()


def _clear_source_stuck(source):
    """Forget stuck-state tracking for a source that is no longer active, and
    retract a stale stuck-message we set. A successful scrape resets last_error to
    None on its own, but a hang killed by RQ's job_timeout never runs that path, so
    the message would otherwise leave the source pinned red in the dashboard."""
    name = getattr(source, 'name', source)
    was_tracked = name in _active_since or name in _stuck_warned
    _active_since.pop(name, None)
    _stuck_warned.discard(name)
    if was_tracked and hasattr(source, 'last_error') \
            and (source.last_error or '').startswith(_STUCK_ERROR_PREFIX):
        try:
            source.last_error = None
            db.session.commit()
        except Exception:
            db.session.rollback()


def _scrape_due_calc(source, now, last):
    """Shared cron/interval due-check math. Returns (is_due, next_run_estimate).
    next_run_estimate is None when scrape_interval=0 (never) or the cron
    expression is invalid; used both to decide whether to enqueue a scrape
    now (_is_source_due) and to display an estimated next-scrape time
    (app/routes/admin.py's _next_scrape_estimate)."""
    if source.scrape_cron:
        try:
            prev = _croniter(source.scrape_cron, now).get_prev(datetime)
            is_due = last is None or prev >= last
            next_run = now if is_due else _croniter(source.scrape_cron, now).get_next(datetime)
            return is_due, next_run
        except Exception:
            logger.warning('[scheduler] Invalid cron expression for %s: %r', source.name, source.scrape_cron)
            return False, None
    if not source.scrape_interval:
        return False, None  # scrape_interval=0 means never auto-scrape
    if last is None:
        return True, now
    is_due = (now - last).total_seconds() >= source.scrape_interval * 60
    next_run = now if is_due else last + timedelta(minutes=source.scrape_interval)
    return is_due, next_run


def _is_source_due(source, now, last):
    """Return True if this source should be enqueued for a scrape right now."""
    return _scrape_due_calc(source, now, last)[0]


def _schedule_due_scrapes():
    """Enqueue scrapes for enabled sources whose interval has elapsed."""
    now = datetime.now(timezone.utc)
    with flask_app.app_context():
        try:
            r = redis.from_url(flask_app.config['REDIS_URL'])
            q = Queue('scraper', connection=r)
        except Exception as e:
            logger.error('[scheduler] Redis unavailable: %s', e)
            return

        # Stamp the liveness heartbeat on every healthy tick. The dashboard reads
        # this to alarm if the scheduler stops ticking (crash loop / hang / bad TZ).
        from app.scheduler_health import write_heartbeat
        write_heartbeat(flask_app.config['REDIS_URL'])

        # A TVE browser-assisted sign-in (Camoufox) is interactive — a human is
        # watching a live screenshot modal — and runs on its own 'scraper'-
        # queue-independent worker, so a scrape sweep can genuinely run
        # concurrently with one and compete for CPU/DB. Skip this sweep
        # entirely rather than pile new scraper-queue work on top of a TVE
        # session; nothing is lost, since this sweep just runs again in 60s
        # and always re-evaluates every source's actual elapsed interval
        # rather than tracking "missed" ticks.
        from app.routes.tasks import _mvpd_tve_profile_busy, get_signin_queue
        if _mvpd_tve_profile_busy(get_signin_queue()):
            logger.debug('[scheduler] TVE browser-login in progress — skipping this due-scrape sweep')
            return

        sources = Source.query.filter_by(is_enabled=True).all()
        for source in sources:
            if _scrape_job_already_active(q, source.name):
                _last_enqueued[source.name] = now
                _note_source_stuck(source, now)
                continue
            _clear_source_stuck(source)
            last_scraped = _utc_aware(source.last_scraped_at)
            last_queued = _utc_aware(_last_enqueued.get(source.name))
            candidates = [t for t in (last_scraped, last_queued) if t is not None]
            last = max(candidates) if candidates else None

            retry = _take_scrape_retry(r, source.name)
            if retry or _is_source_due(source, now, last):
                try:
                    q.enqueue('app.worker.run_scraper', source.name, job_timeout=3600, job_id=f'scrape-{source.name}')
                    _last_enqueued[source.name] = now
                    if retry:
                        logger.info('[scheduler] Enqueued %s (early retry)', source.name)
                    elif source.scrape_cron:
                        logger.info('[scheduler] Enqueued %s (cron=%s)', source.name, source.scrape_cron)
                    else:
                        logger.debug('[scheduler] Enqueued %s (interval=%dm, age=%s)',
                                    source.name, source.scrape_interval,
                                    f'{(now - last).total_seconds() / 60:.0f}m' if last else 'never')
                except Exception as e:
                    logger.error('[scheduler] Failed to enqueue %s: %s', source.name, e)


def seed_sources():
    with flask_app.app_context():
        scrapers = registry.get_all()
        # A DRM source (license_url) the FastChannels Player bridge hasn't been
        # tested with is PrismCast-only until it's added to the trusted list.
        from app.drm_bridge import DRM_BRIDGE_TRUSTED_SOURCES
        from app.capture import SITE_SOURCES   # Built-in Capture only, by design
        untested = sorted({cls.source_name for cls in scrapers.values() if getattr(cls, 'license_url', None)}
                          - DRM_BRIDGE_TRUSTED_SOURCES - SITE_SOURCES)
        if untested:
            logger.warning('DRM sources not on DRM_BRIDGE_TRUSTED_SOURCES (PrismCast only until tested with '
                           'FastChannels Player): %s', ', '.join(untested))
        default_disabled_sources = {'amazon_prime_free', 'amazon_sports', 'aenetworks_tve', 'fox_tve', 'discovery_tve', 'amcn_tve', 'fox_one', 'nbc_tve', 'warner_tve', 'cspan', 'sling', 'localnow', 'pluto', 'frndlytv', 'fubo', 'hdhomerun', 'freecast', 'vidaa', 'philo', 'directv', 'pbs', 'tubi', 'spectrum', 'espn', 'nfl', 'cbs_sports', 'free_networks', 'versant_tve', 'zeam', 'vix', 'univision_tve', 'disney_tve', 'tennis_tve', 'dazn_tve', 'cspan_tve', 'sundance_tve', 'cnn_tve', 'nesn_tve', 'monumental_tve', 'altitude_tve', 'myoutdoortv_tve', 'sportsnet_pittsburgh_tve', 'paramount', 'reelz_tve', 'b1g_plus', 'nsn', 'gray_local', 'ncaa', 'newsmax_tve', 'mlb', 'hbomax', 'hulu_live', 'youtubetv', 'bein_connect', 'peacock'}
        no_release = sorted({cls.source_name for cls in scrapers.values() if not getattr(cls, 'added_in', None)})
        if no_release:
            logger.warning('Sources without added_in (set it to the release they ship in): %s', ', '.join(no_release))
        # Custom Channels source: always seeded, always enabled, never auto-scraped
        if not Source.query.filter_by(name='custom').first():
            db.session.add(Source(
                name='custom',
                display_name='Custom Channels',
                scrape_interval=0,
                config={},
                epg_only=False,
                is_enabled=True,
            ))
            db.session.flush()
        # A fresh install has no scraper sources yet: everything seeded now is
        # the starting lineup, not "new", so the What's New baseline moves past it.
        fresh_install = not Source.query.filter(Source.name != 'custom').first()
        now = datetime.now(timezone.utc)
        seeded_names = set()
        for name, cls in scrapers.items():
            canonical_name = getattr(cls, 'source_name', None) or name
            if name != canonical_name or canonical_name in seeded_names:
                continue
            seeded_names.add(canonical_name)
            if not Source.query.filter_by(name=canonical_name).first():
                db.session.add(Source(
                    name            = canonical_name,
                    display_name    = cls.display_name or canonical_name.title(),
                    scrape_interval = cls.scrape_interval,
                    config          = {},
                    epg_only        = False,
                    is_enabled      = canonical_name not in default_disabled_sources,
                    created_at      = now,
                ))
        # Reset legacy flags so upgrading users do not get stuck with sources
        # silently excluded from M3U output after the UI toggle is removed.
        Source.query.filter_by(epg_only=True).update({'epg_only': False}, synchronize_session=False)
        if not fresh_install:
            from app.whats_new import stamp_recent_untracked
            caught_up = stamp_recent_untracked(scrapers, now)
            if caught_up:
                logger.info('Marked %d recently released source(s) as new for the dashboard', caught_up)
        if fresh_install:
            AppSettings.query.filter_by(id=1).update(
                {'whats_new_seen_at': datetime.now(timezone.utc).replace(tzinfo=None)},
                synchronize_session=False)
        db.session.commit()
        logger.info(f'Seeded {len(seeded_names)} sources')


def purge_orphaned_sources():
    """Force-purge a source (and its channels/programs) once its scraper class has
    been absent from the registry for _SCRAPER_MISSING_GRACE_DAYS straight boots.

    registry._discover() swallows import errors for a broken scraper module the
    same way it does for a deleted one, so a single missing-from-registry check
    can't tell "file removed" from "file present but failing to import" (bad
    deploy, missing dependency). The grace period buys time for a transient
    import failure to get fixed before real data is deleted; scraper_missing_since
    clears itself the moment the class reappears in the registry.
    """
    with flask_app.app_context():
        known = set(registry.get_all().keys())
        now = datetime.now(timezone.utc)
        for source in Source.query.all():
            # User-created playlist sources (m3u_*) share one scraper class that
            # is never in the registry under their own names — they are not
            # orphans, and must never start the purge clock.
            if source.name in known or is_playlist_source(source.name):
                if source.scraper_missing_since is not None:
                    source.scraper_missing_since = None
                    db.session.commit()
                    logger.info('[source-orphan-check] %s scraper reappeared in registry; cleared missing marker', source.name)
                continue

            if source.scraper_missing_since is None:
                source.scraper_missing_since = now
                db.session.commit()
                logger.warning(
                    '[source-orphan-check] %s has no registered scraper class; starting '
                    '%dd grace period before its channels/programs are purged',
                    source.name, _SCRAPER_MISSING_GRACE_DAYS,
                )
                continue

            missing_since = source.scraper_missing_since
            if missing_since.tzinfo is None:
                missing_since = missing_since.replace(tzinfo=timezone.utc)
            age_days = (now - missing_since).total_seconds() / 86400
            if age_days < _SCRAPER_MISSING_GRACE_DAYS:
                logger.warning(
                    '[source-orphan-check] %s still has no registered scraper class '
                    '(%.1fd of %dd grace elapsed)',
                    source.name, age_days, _SCRAPER_MISSING_GRACE_DAYS,
                )
                continue

            source_id, source_name = source.id, source.name
            deleted_channels, deleted_programs = _purge_source_channels_and_programs(source)
            SourceCache.query.filter_by(source_id=source_id).delete(synchronize_session=False)
            db.session.delete(source)
            db.session.commit()
            _invalidate_and_refresh_xml()
            logger.warning(
                '[source-orphan-check] purged orphaned source=%s (id=%s): scraper class '
                'missing for %.1fd, deleted %d channels and %d programs',
                source_name, source_id, age_days, deleted_channels, deleted_programs,
            )


def purge_disabled_source_leftovers():
    """Sweep up channels/programs left behind by a disable whose purge job never
    ran — e.g. the container restarted between run_source_disable committing
    is_enabled=False and its queued run_source_channel_purge executing. The
    queue lives in the embedded Redis (no persistence, see docker-compose), so
    that job is gone for good once that happens; nothing else re-triggers it.

    'custom' and playlist sources are exempt, same as run_source_disable — their
    channels are meant to survive a disable.
    """
    with flask_app.app_context():
        leftover_sources = [
            source for source in (
                Source.query
                .filter(Source.is_enabled == False)
                .join(Channel, Channel.source_id == Source.id)
                .distinct()
                .all()
            )
            if not _keeps_channels_when_disabled(source.name)
        ]
        if not leftover_sources:
            return
        any_purged = False
        for source in leftover_sources:
            deleted_channels, deleted_programs = _purge_source_channels_and_programs(source)
            db.session.commit()
            any_purged = True
            logger.warning(
                '[disabled-source-sweep] source=%s was disabled but still had channels '
                '(purge job likely lost to a restart) — deleted %d channels and %d programs',
                source.name, deleted_channels, deleted_programs,
            )
        if any_purged:
            _invalidate_and_refresh_xml()


def _rq_prune():
    """RQ job target: prune expired EPG entries. Runs inside the RQ worker process."""
    with flask_app.app_context():
        try:
            if _retire_expired_event_channels():
                _invalidate_and_refresh_xml()
        except Exception:
            db.session.rollback()
            logger.exception('[worker] channel retirement failed')
        _prune_old_programs()


def _warn_stale_channel_fetches():
    """Log a WARNING for any enabled source whose channel list hasn't been
    refreshed in well over its channel_refresh_hours window.

    This is the canary for the class of bug where a source keeps reporting
    successful scrapes (last_scraped_at advancing via EPG-only runs) while
    fetch_channels() silently never runs and the channel list rots — invisible
    because resolve() keeps existing streams playing. A divergence between
    "scraped recently" and "channels fetched recently" surfaces it within a day.
    """
    now = datetime.now(timezone.utc)
    for source in Source.query.filter_by(is_enabled=True).all():
        scraper_cls = registry.get(source.name)
        refresh_hours = getattr(scraper_cls, 'channel_refresh_hours', 0) if scraper_cls else 0
        if not refresh_hours or not source.scrape_interval:
            continue
        last_fetch = _utc_aware(source.last_channel_fetch_at)
        if last_fetch is None:
            continue  # never fetched under the new clock — next scrape will do a full fetch
        age_hours = (now - last_fetch).total_seconds() / 3600
        if age_hours > 2 * refresh_hours:
            logger.warning(
                '[integrity] %s channel list is stale: last full fetch %.1fh ago '
                '(channel_refresh_hours=%d). EPG may be advancing without channel refresh.',
                source.name, age_hours, refresh_hours,
            )


def _warn_stale_epg_refreshes():
    """Log a WARNING for any enabled source whose EPG hasn't refreshed in well
    over its scrape interval, even though it still reports recent scrapes.

    The mirror image of _warn_stale_channel_fetches. last_scraped_at is stamped
    right after the channel commit, *before* the EPG phase runs — so a run that
    fetches channels fine but whose EPG phase then hangs or fails looks like a
    full success. last_epg_success_at is stamped only when programs commit, so a
    divergence between "scraped recently" and "EPG refreshed recently" surfaces a
    silently-failing EPG (guide data rotting while channels stay healthy) within
    a couple of intervals.
    """
    now = datetime.now(timezone.utc)
    for source in Source.query.filter_by(is_enabled=True).all():
        if not source.scrape_interval:
            continue  # 0 = never auto-scraped; cron-only sources handled elsewhere
        if source.scrape_cron:
            continue  # interval isn't the governing clock for cron sources
        last_epg = _utc_aware(source.last_epg_success_at)
        if last_epg is None:
            continue  # never succeeded under the new clock — next good run stamps it
        age_min = (now - last_epg).total_seconds() / 60
        # Two full intervals of grace: a single failed/hung run won't trip it.
        if age_min > 2 * source.scrape_interval:
            logger.warning(
                '[integrity] %s EPG is stale: last successful EPG refresh %.0fm ago '
                '(scrape_interval=%dm). Channels may be refreshing while EPG silently '
                'fails or hangs — guide data is going stale.',
                source.name, age_min, source.scrape_interval,
            )


def _rq_refresh_mvpd_catalog():
    """RQ job target: refresh the TV-provider catalog the provider dropdowns
    are built from (app/tve/mvpd_catalog.py) once it's a day old."""
    from app.tve.mvpd_catalog import refresh_catalog
    try:
        refresh_catalog()
    except Exception as e:
        logger.warning('[mvpd-catalog] refresh failed, keeping the current catalog: %s', e)


def _rq_integrity_cleanup(include_orphan_purge: bool = True):
    """RQ job target: delete orphan channels/programs. Runs inside the RQ worker process.

    include_orphan_purge=False is used only by the boot-time immediate enqueue
    (see scheduler startup below) — entrypoint.sh already runs
    purge_orphaned_sources() synchronously before any worker starts, so redoing
    it here on every single boot would just be duplicate scanning/logging. The
    recurring daily job (the default) still runs it, since that's what lets a
    long-lived container that never restarts advance/clear a grace period.
    """
    with flask_app.app_context():
        _cleanup_orphans()
        try:
            _warn_stale_channel_fetches()
        except Exception as exc:
            logger.warning('[integrity] stale-channel-fetch check failed: %s', exc)
        try:
            _warn_stale_epg_refreshes()
        except Exception as exc:
            logger.warning('[integrity] stale-epg-refresh check failed: %s', exc)
    if include_orphan_purge:
        try:
            purge_orphaned_sources()
        except Exception as exc:
            logger.warning('[integrity] orphaned-source purge check failed: %s', exc)
        try:
            purge_disabled_source_leftovers()
        except Exception as exc:
            logger.warning('[integrity] disabled-source leftover sweep failed: %s', exc)


# Number of nightly DB backups to retain in /data/backups.
_DB_BACKUP_KEEP = 3
_DB_BACKUP_DIR  = '/data/backups'


def _rq_db_backup():
    """RQ job target: write a gzip-compressed online backup of the live SQLite DB
    into /data/backups and prune to the newest _DB_BACKUP_KEEP files.

    Uses sqlite3's online backup API so it is safe to run against the live DB.
    /data is volume-mounted, so these survive container rebuilds.
    """
    import os, shutil, gzip as _gzip, sqlite3 as _sqlite3, tempfile as _tempfile, glob as _glob

    db_path = '/data/fastchannels.db'
    if not os.path.exists(db_path):
        logger.warning('[db-backup] database file not found at %s; skipping', db_path)
        return

    os.makedirs(_DB_BACKUP_DIR, exist_ok=True)
    ts       = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    dest     = os.path.join(_DB_BACKUP_DIR, f'fastchannels_backup_{ts}.db.gz')
    # Stage the uncompressed snapshot on the /data volume, not the default
    # tempdir — /tmp is a small tmpfs in many container setups and a large DB
    # would blow it out with ENOSPC.
    tmp_db   = _tempfile.NamedTemporaryFile(suffix='.db', dir=_DB_BACKUP_DIR, delete=False)
    tmp_db.close()
    try:
        # SQLite online backup — consistent snapshot while the DB is live.
        src = _sqlite3.connect(db_path)
        dst = _sqlite3.connect(tmp_db.name)
        src.backup(dst)
        src.close(); dst.close()
        # Write compressed to a temp path, then atomically move into place so a
        # crash mid-write never leaves a truncated .db.gz that looks valid.
        dest_tmp = dest + '.part'
        with open(tmp_db.name, 'rb') as f_in, _gzip.open(dest_tmp, 'wb', compresslevel=6) as f_out:
            shutil.copyfileobj(f_in, f_out)
        os.replace(dest_tmp, dest)
        size_mb = os.path.getsize(dest) / 1024 / 1024
        logger.info('[db-backup] wrote %s (%.1f MB)', dest, size_mb)
    except Exception as exc:
        logger.error('[db-backup] backup failed: %s', exc)
        try:
            os.unlink(dest + '.part')
        except OSError:
            pass
        return
    finally:
        try:
            os.unlink(tmp_db.name)
        except OSError:
            pass

    # Prune to the newest _DB_BACKUP_KEEP backups.
    try:
        backups = sorted(_glob.glob(os.path.join(_DB_BACKUP_DIR, 'fastchannels_backup_*.db.gz')))
        for old in backups[:-_DB_BACKUP_KEEP]:
            try:
                os.unlink(old)
                logger.info('[db-backup] pruned old backup %s', os.path.basename(old))
            except OSError as exc:
                logger.warning('[db-backup] could not remove %s: %s', old, exc)
    except Exception as exc:
        logger.warning('[db-backup] prune step failed: %s', exc)


# Only VACUUM when the free-page fraction exceeds this — avoids paying the
# full-file rewrite cost every week for a DB that isn't actually fragmented.
_VACUUM_FREE_PAGE_THRESHOLD = 0.25


_YTDLP_MASTER_REQ = 'yt-dlp[default] @ https://github.com/yt-dlp/yt-dlp/archive/master.tar.gz'


def _reload_gunicorn_workers():
    """Gracefully recycle gunicorn's worker processes via SIGHUP.

    yt_dlp is imported lazily (see stream_detector._resolve_youtube) and
    every real caller of it — app.routes.play, app.routes.api_custom_channels — runs inline
    inside a long-lived gunicorn/gevent request worker, never inside an RQ
    job. A worker that already imported yt_dlp keeps that in-memory copy
    for its whole life (up to GUNICORN_MAX_REQUESTS), so a pip upgrade on
    disk alone doesn't reach play-time resolution until a worker happens to
    recycle naturally. SIGHUP tells the arbiter to gracefully replace all
    workers with fresh ones, which pick up the just-installed code on their
    own first (lazy) import.
    """
    import os

    pidfile = '/tmp/gunicorn.pid'
    try:
        with open(pidfile) as f:
            pid = int(f.read().strip())
    except (FileNotFoundError, ValueError) as e:
        logger.warning('[maint] gunicorn pidfile unreadable (%s), skipping worker reload', e)
        return
    try:
        os.kill(pid, signal.SIGHUP)
        logger.info('[maint] sent SIGHUP to gunicorn master (pid %d) to recycle workers', pid)
    except ProcessLookupError:
        logger.warning('[maint] gunicorn master pid %d not found, skipping worker reload', pid)
    except Exception as e:
        logger.error('[maint] failed to signal gunicorn master: %s', e)


def _rq_ytdlp_upgrade():
    """RQ job target: refresh yt-dlp from GitHub master in the running
    container. The Dockerfile installs from master too, but only at image
    build time — YouTube's extractor breaks often enough that a container
    left running for weeks between rebuilds drifts stale.

    subprocess's own timeout is kept well under this job's RQ job_timeout so
    pip's timeout handler (which kills its child on expiry) always fires
    first — if the two timeouts raced, RQ's SIGALRM-based job_timeout could
    interrupt the pip child mid `--force-reinstall` and leave it running
    orphaned, unsupervised, partway through rewriting yt-dlp's package files.
    """
    import subprocess
    from importlib.metadata import version as _pkg_version, PackageNotFoundError

    try:
        old = _pkg_version('yt-dlp')
    except PackageNotFoundError:
        old = 'unknown'

    try:
        result = subprocess.run(
            ['pip', 'install', '--quiet', '--force-reinstall', _YTDLP_MASTER_REQ],
            capture_output=True, text=True, timeout=300,
        )
    except subprocess.TimeoutExpired:
        logger.error('[maint] yt-dlp upgrade timed out after 300s')
        return
    if result.returncode != 0:
        logger.error('[maint] yt-dlp upgrade failed: %s', (result.stderr or '')[-2000:])
        return

    try:
        new = _pkg_version('yt-dlp')
    except PackageNotFoundError:
        new = 'unknown'

    if new != old:
        logger.info('[maint] yt-dlp upgraded %s -> %s', old, new)
    else:
        logger.info('[maint] yt-dlp already at latest (%s)', new)

    # Reinstall succeeded either way — the version string alone doesn't prove
    # nothing changed (yt-dlp only bumps it at tagged releases, not per master
    # commit), so always recycle workers rather than trusting the comparison.
    _reload_gunicorn_workers()


_FEED_WHITELIST_KEYS = ('channel_ids', 'sources')


def _scrubbed_feed_list(key: str, values: list, gone: set) -> list:
    """values minus gone, except a whitelist key never comes back empty: every
    reader treats [] as "no filter", so emptying a feed's channel_ids or
    sources would turn a feed that now matches nothing into the full lineup.
    Its stale entries are kept instead, which still match nothing."""
    kept = [v for v in values if v not in gone]
    if not kept and key in _FEED_WHITELIST_KEYS:
        return values
    return kept


def _scrub_feed_channel_refs() -> int:
    """Drop feed-filter channel ids whose channel no longer exists.

    Only playlist deletion scrubs these inline; channels removed upstream,
    ended event channels, deleted custom channels and boot-time dedup all
    leave stale ids behind. channels.id has no AUTOINCREMENT, so SQLite can
    hand a deleted max id to a new channel and a stale pin/exclude would
    silently attach to it. Returns the number of feeds changed.
    """
    keys = ('channel_ids', 'excluded_channel_ids', 'pinned_channel_ids')
    feeds = Feed.query.all()
    referenced = set()
    for feed in feeds:
        for key in keys:
            ids = (feed.filters or {}).get(key)
            if isinstance(ids, list):
                referenced.update(i for i in ids if isinstance(i, int))
    if not referenced:
        return 0

    existing = {
        row[0] for row in db.session.query(Channel.id)
        .filter(Channel.id.in_(referenced)).all()
    }
    gone = referenced - existing
    if not gone:
        return 0

    changed_feeds = 0
    for feed in feeds:
        filters = dict(feed.filters or {})
        changed = False
        for key in keys:
            ids = filters.get(key)
            if isinstance(ids, list) and gone.intersection(ids):
                scrubbed = _scrubbed_feed_list(key, ids, gone)
                if scrubbed != ids:
                    filters[key] = scrubbed
                    changed = True
        if changed:
            feed.filters = filters
            changed_feeds += 1
    db.session.commit()
    logger.info('[maint] scrubbed %d stale channel id(s) from %d feed(s): %s',
                len(gone), changed_feeds, sorted(gone))
    return changed_feeds


def _rq_weekly_maintenance():
    """RQ job target: sanity-prune bogus EPG rows, scrub stale feed-filter
    channel ids, then VACUUM if the live DB file is heavily fragmented. Runs
    on the scraper queue so its exclusive VACUUM lock is serialized against
    scrapes, same as _rq_prune.
    """
    with flask_app.app_context():
        _prune_bogus_programs()
        try:
            _scrub_feed_channel_refs()
        except Exception as exc:
            db.session.rollback()
            logger.warning('[maint] feed channel-id scrub failed: %s', exc)

        free = db.session.execute(text('PRAGMA freelist_count')).scalar() or 0
        total = db.session.execute(text('PRAGMA page_count')).scalar() or 1
        frac = free / total
        if frac > _VACUUM_FREE_PAGE_THRESHOLD:
            logger.info('[maint] VACUUM: %d/%d pages free (%.0f%%)', free, total, 100 * frac)
            # Engine is isolation_level=None (autocommit), so VACUUM runs outside
            # any open transaction as SQLite requires.
            db.session.execute(text('VACUUM'))
            logger.info('[maint] VACUUM complete')
        else:
            logger.info('[maint] VACUUM skipped: only %.0f%% free', 100 * frac)


if __name__ == '__main__':
    import os

    role = (os.environ.get('FC_WORKER_ROLE') or 'all').strip().lower()

    def _scheduled_prune():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            # Run on the scraper queue (not maintenance) so the prune's writes
            # never overlap a scrape's writes — the single scraper worker
            # serializes them, eliminating prune-vs-scrape SQLite write
            # contention. Stable job_id keeps it identifiable; the hourly
            # max_instances=1 schedule already prevents pile-ups.
            _q = Queue('scraper', connection=_r)
            _q.enqueue('app.worker._rq_prune', job_timeout=900, job_id='prune-epg')
            logger.info('[scheduler] enqueued _rq_prune job')
        except Exception as e:
            logger.error('[scheduler] could not enqueue prune job: %s', e)

    def _scheduled_integrity_cleanup():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            _q = Queue('maintenance', connection=_r)
            _q.enqueue('app.worker._rq_integrity_cleanup', job_timeout=300)
            logger.info('[scheduler] enqueued _rq_integrity_cleanup job')
        except Exception as e:
            logger.error('[scheduler] could not enqueue integrity_cleanup job: %s', e)

    def _scheduled_mvpd_catalog_refresh():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            Queue('maintenance', connection=_r).enqueue('app.worker._rq_refresh_mvpd_catalog', job_timeout=300)
        except Exception as e:
            logger.error('[scheduler] could not enqueue mvpd catalog refresh: %s', e)

    def _scheduled_db_backup():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            _q = Queue('maintenance', connection=_r)
            _q.enqueue('app.worker._rq_db_backup', job_timeout=600)
            logger.info('[scheduler] enqueued _rq_db_backup job')
        except Exception as e:
            logger.error('[scheduler] could not enqueue db_backup job: %s', e)

    def _scheduled_ytdlp_upgrade():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            # Scraper queue, not maintenance — same reasoning as _scheduled_prune:
            # the single scraper worker serializes this pip reinstall away from
            # any concurrent scrape's `import yt_dlp`, which would otherwise race
            # a mid-write package directory on the maintenance queue's own worker.
            # job_timeout is well above the subprocess's own 300s timeout so pip's
            # timeout handler (which kills its child) always fires first.
            _q = Queue('scraper', connection=_r)
            _q.enqueue('app.worker._rq_ytdlp_upgrade', job_timeout=600, job_id='ytdlp-upgrade')
            logger.info('[scheduler] enqueued _rq_ytdlp_upgrade job')
        except Exception as e:
            logger.error('[scheduler] could not enqueue ytdlp_upgrade job: %s', e)

    def _scheduled_weekly_maintenance():
        try:
            _r = redis.from_url(flask_app.config['REDIS_URL'])
            # Scraper queue, not maintenance — same reasoning as _scheduled_prune:
            # the single scraper worker serializes VACUUM's exclusive lock away
            # from any concurrent scrape write.
            _q = Queue('scraper', connection=_r)
            _q.enqueue('app.worker._rq_weekly_maintenance', job_timeout=1800, job_id='weekly-maint')
            logger.info('[scheduler] enqueued _rq_weekly_maintenance job')
        except Exception as e:
            logger.error('[scheduler] could not enqueue weekly_maintenance job: %s', e)

    def _scheduled_logo_cache_cleanup():
        import os as _os
        from app.routes.images import (
            sweep_orphaned_logos, cleanup_poster_cache,
            _LOGO_DIR, _POSTER_DIR,
        )

        with flask_app.app_context():
            active_urls = [
                row[0] for row in
                db.session.query(Channel.logo_url)
                .join(Source, Channel.source_id == Source.id)
                .filter(Channel.logo_url.isnot(None), Source.is_enabled == True)
                .distinct()
                .all()
            ]
        removed = sweep_orphaned_logos(active_urls)
        if removed:
            logger.info('[logo_cache] removed %d orphaned logo files', removed)

        # Delete cached posters for programs that ended more than 2 hours ago
        with flask_app.app_context():
            cutoff = datetime.now(timezone.utc) - timedelta(hours=2)
            expired_urls = [
                row[0] for row in
                db.session.query(Program.poster_url)
                .filter(Program.end_time < cutoff, Program.poster_url.isnot(None))
                .distinct()
                .all()
            ]
        poster_removed = cleanup_poster_cache(expired_urls)
        if poster_removed:
            logger.info('[logo_cache] removed %d expired poster files', poster_removed)

        # Cache stats
        def _dir_stats(path):
            files = size = 0
            try:
                for f in _os.scandir(path):
                    if f.is_file() and not f.name.endswith('.ct'):
                        files += 1
                        size  += f.stat().st_size
            except FileNotFoundError:
                pass
            return files, size

        logo_n,   logo_b   = _dir_stats(_LOGO_DIR)
        poster_n, poster_b = _dir_stats(_POSTER_DIR)
        logger.info(
            '[logo_cache] stats — logos: %d files / %.1fMB  |  posters: %d files / %.1fMB  |  total: %.1fMB',
            logo_n,   logo_b   / 1024 / 1024,
            poster_n, poster_b / 1024 / 1024,
            (logo_b + poster_b) / 1024 / 1024,
        )

    def _run_scheduler():
        # First, so a startup crash loop still shows which version it is.
        logger.info('Scheduler v%s starting', _VERSION)
        # Resolve the scheduler's default timezone through our guarded path BEFORE
        # constructing it. APScheduler defaults to tzlocal.get_localzone(), which
        # HARD-RAISES on a legacy/invalid container TZ (e.g. TZ=US/Eastern) — that
        # would crash this whole worker on startup and silently stop all scrapes.
        # current_zoneinfo() never raises (falls back to system tz, then UTC), and
        # the same value drives the cron jobs below so the UI and scheduler agree.
        with flask_app.app_context():
            from app.models import AppSettings as _AS
            from app.timezone_utils import current_zoneinfo
            _tz = current_zoneinfo(_AS.get().timezone_name)
        scheduler = BackgroundScheduler(daemon=True, timezone=_tz)
        scheduler.add_job(_schedule_due_scrapes, 'interval', minutes=1, id='auto_scrape',
                          max_instances=1, coalesce=True, misfire_grace_time=60)
        scheduler.add_job(_scheduled_prune, 'interval', hours=1, id='epg_prune',
                          max_instances=1, coalesce=True, misfire_grace_time=3600)
        scheduler.add_job(_scheduled_integrity_cleanup, 'interval', days=1, id='integrity_cleanup',
                          max_instances=1, coalesce=True, misfire_grace_time=3600)
        scheduler.add_job(_scheduled_logo_cache_cleanup, 'interval', hours=6, id='logo_cache_cleanup',
                          max_instances=1, coalesce=True, misfire_grace_time=3600)
        # Checks every 6h (and shortly after boot); the job itself only fetches
        # once the catalog is a day old.
        scheduler.add_job(_scheduled_mvpd_catalog_refresh, 'interval', hours=6, id='mvpd_catalog_refresh',
                          next_run_time=datetime.now(_tz) + timedelta(minutes=3),
                          max_instances=1, coalesce=True, misfire_grace_time=3600)

        def _scheduled_directv_token_watchdog():
            # pre_run_setup() is DirecTV's proactive-refresh check, but its only
            # other caller is the scheduled scrape job — which fires on a fixed
            # 12h cadence (scrape_interval) counted from the last scrape, not from
            # when the token was actually captured. That left gaps where the real
            # DirecTV session went stale before the next scheduled scrape could
            # catch it, so play requests hit a reactive 401/403 instead. Check
            # independently on a tighter interval so background reauth actually
            # fires with margin before real expiry — _TOKEN_TTL is sized off the
            # widevine activate/license JWT, observed dying at exactly 2h from
            # capture (2026-08-22), so this interval has to be well under that.
            from app.scrapers.directv import DirectvScraper
            try:
                with flask_app.app_context():
                    source = Source.query.filter_by(name='directv', is_enabled=True).first()
                    if not source:
                        return
                    _cfg = source.config or {}
                    if not DirectvScraper.can_reauth(_cfg):
                        return
                    scraper = DirectvScraper(config=_cfg)
                    try:
                        scraper.pre_run_setup()
                    except ScrapeSkipError:
                        pass
            except Exception as e:
                logger.warning('[directv] token watchdog check failed: %s', e)

        scheduler.add_job(_scheduled_directv_token_watchdog, 'interval', minutes=15,
                          id='directv_token_watchdog', max_instances=1, coalesce=True,
                          misfire_grace_time=300)

        def _scheduled_spectrum_relogin_watchdog():
            # Two jobs, both persisted here. refresh_if_due() silently refreshes the
            # access token while it still has <2h left — the scrape cadence alone
            # only ever reached it after expiry, when the refresh grant 401s and a
            # full browser re-login was needed every 12h. check_relogin_due()
            # decides whether the refresh_token's absolute ceiling
            # (refresh_ceiling_at) is close enough to warrant firing the same
            # Camoufox login flow the "Sign in to Spectrum" button uses (async, via
            # trigger_spectrum_signin) and sets a cooldown marker. A 20min interval
            # against a 3h buffer and 45min cooldown leaves room for several
            # unattended retries before the ceiling actually hits.
            from app.scrapers.spectrum import SpectrumScraper
            try:
                with flask_app.app_context():
                    source = Source.query.filter_by(name='spectrum', is_enabled=True).first()
                    if not source:
                        return
                    scraper = SpectrumScraper(config=source.config or {})
                    scraper.refresh_if_due()
                    scraper.check_relogin_due()
                    if scraper._pending_config_updates:
                        persist_source_config_updates(source.id, scraper._pending_config_updates)
            except Exception as e:
                logger.warning('[spectrum] relogin watchdog check failed: %s', e)

        scheduler.add_job(_scheduled_spectrum_relogin_watchdog, 'interval', minutes=20,
                          id='spectrum_relogin_watchdog', max_instances=1, coalesce=True,
                          misfire_grace_time=600)

        def _scheduled_fc_player_idle_watchdog():
            from app import fc_player_bridge
            try:
                with flask_app.app_context():
                    fc_player_bridge.check_idle_and_stop()
            except Exception as e:
                logger.warning('[fc-player] idle-stop watchdog check failed: %s', e)

        scheduler.add_job(_scheduled_fc_player_idle_watchdog, 'interval', seconds=45,
                          id='fc_player_idle_watchdog', max_instances=1, coalesce=True,
                          misfire_grace_time=60)

        def _scheduled_fc_player_playback_error_watchdog():
            from app import fc_player_bridge
            try:
                with flask_app.app_context():
                    fc_player_bridge.check_playback_errors()
                    fc_player_bridge.check_audio_diagnostics()
            except Exception as e:
                logger.warning('[fc-player] playback-error watchdog check failed: %s', e)

        scheduler.add_job(_scheduled_fc_player_playback_error_watchdog, 'interval', seconds=20,
                          id='fc_player_playback_error_watchdog', max_instances=1, coalesce=True,
                          misfire_grace_time=60)

        # Two-part design (see fc_player_bridge.pending_block_boundaries's docstring for
        # why): this discovery tick just notices known boundaries and registers a
        # precise one-shot job per channel for the exact instant each is due, instead
        # of firing the retune directly on its own 20s cadence. That precise job is
        # what actually eliminates the tick-alignment waste a plain interval poll has
        # (measured live 2026-09-15: up to ~20s of it) — the discovery tick itself can
        # stay coarse since each boundary is known minutes-to-hours before it matters,
        # so there's no rush to *notice* it, only to *act* on it precisely once known.
        # Iterates all currently-tracked channels (plural, not singular) so multiple
        # concurrent ah4c tuners each get their own independently-scheduled job.
        def _fire_fc_player_boundary_retune(channel_key, boundary_ts):
            from app import fc_player_bridge
            try:
                with flask_app.app_context():
                    fc_player_bridge.fire_block_boundary_retune(channel_key, boundary_ts)
            except Exception as e:
                logger.warning('[fc-player] block-boundary retune job failed for %s: %s', channel_key, e)

        # channel_key -> boundary_ts already handed to the scheduler. A 'date' job leaves
        # the jobstore the moment it starts running, so while fire_block_boundary_retune
        # is still verifying (confirmed live 2026-09-24: 14 attempts, ~7s) a discovery
        # tick would re-add it with a past run_date; it then fires at once and APScheduler
        # logs "skipped: maximum number of running instances". Remembering what was
        # scheduled makes the re-add a real no-op. In-process only — after a worker
        # restart the lost job is re-added once, which is the recovery we want.
        _boundary_jobs_scheduled: dict[str, float] = {}

        def _scheduled_fc_player_block_boundary_discovery():
            from app import fc_player_bridge
            try:
                with flask_app.app_context():
                    pending_list = fc_player_bridge.pending_block_boundaries()
                for channel_key, boundary_ts in pending_list:
                    if _boundary_jobs_scheduled.get(channel_key) == boundary_ts:
                        continue
                    # Small head start only — fire_block_boundary_retune does its own
                    # active verification polling from here rather than trusting a
                    # fixed buffer, so this just skips the guaranteed-miss
                    # instant-at-boundary check (see _BLOCK_BOUNDARY_INITIAL_DELAY_S).
                    run_date = datetime.fromtimestamp(
                        boundary_ts + fc_player_bridge._BLOCK_BOUNDARY_INITIAL_DELAY_S, tz=timezone.utc)
                    # replace_existing + a channel-scoped id keeps this self-correcting: a
                    # changed boundary (Sling rescheduling content) just reschedules the
                    # same job to the new instant.
                    scheduler.add_job(
                        _fire_fc_player_boundary_retune, 'date', run_date=run_date,
                        id=f'fc_player_boundary_retune:{channel_key}', replace_existing=True,
                        misfire_grace_time=120, args=[channel_key, boundary_ts],
                    )
                    _boundary_jobs_scheduled[channel_key] = boundary_ts
            except Exception as e:
                logger.warning('[fc-player] block-boundary discovery tick failed: %s', e)

        scheduler.add_job(_scheduled_fc_player_block_boundary_discovery, 'interval', seconds=20,
                          id='fc_player_block_boundary_discovery', max_instances=1, coalesce=True,
                          misfire_grace_time=60)

        def _scheduled_remote_gracenote_refresh():
            from app.gracenote_map import fetch_remote_gracenote_map
            with flask_app.app_context():
                from app.models import AppSettings
                url = AppSettings.get().effective_gracenote_map_url()
            ok, msg = fetch_remote_gracenote_map(url)
            if not ok:
                logger.warning('[gracenote-map] scheduled remote refresh failed: %s', msg)

        scheduler.add_job(_scheduled_remote_gracenote_refresh, 'interval', hours=24,
                          id='gracenote_remote_refresh', max_instances=1, coalesce=True)

        def _scheduled_remote_gracenote_exclusions_refresh():
            from app.gracenote_map import fetch_remote_gracenote_exclusions
            with flask_app.app_context():
                from app.models import AppSettings
                url = AppSettings.get().effective_gracenote_exclusions_url()
            ok, msg = fetch_remote_gracenote_exclusions(url)
            if not ok:
                logger.warning('[gracenote-exclusions] scheduled remote refresh failed: %s', msg)

        # Safety net: a fill pass stops at its deadline or a 429; this resumes it.
        scheduler.add_job(_enqueue_whale_detail_fill, 'interval', hours=3,
                          id='whale_detail_fill', max_instances=1, coalesce=True)

        scheduler.add_job(_scheduled_remote_gracenote_exclusions_refresh, 'interval', hours=24,
                          id='gracenote_exclusions_remote_refresh', max_instances=1, coalesce=True)

        def _scheduled_tvtv_cache_refresh() -> str:
            # Only the stations something reads (~100), a few short commits, so
            # it doesn't defer for scrapes.
            try:
                r = redis.from_url(flask_app.config['REDIS_URL'])
                q = Queue('maintenance', connection=r)
                job_id = 'tvtv-cache-refresh'
                active_ids = set(q.get_job_ids()) | set(StartedJobRegistry(q.name, connection=q.connection).get_job_ids())
                if job_id in active_ids:
                    logger.info('[guide-cache] refresh already queued/running, skipping')
                    return 'active'
                q.enqueue('app.worker.run_tvtv_cache_refresh', job_timeout=1800, job_id=job_id)
                logger.info('[guide-cache] enqueued nightly refresh')
                return 'queued'
            except Exception as exc:
                logger.warning('[guide-cache] could not enqueue via RQ: %s', exc)
                return 'error'

        # 03:00 user local time, jittered up to 25 min: the guide providers
        # rate-limit per IP, and installs sharing one (prod + test here) would
        # otherwise all start at 03:00:00.
        scheduler.add_job(_scheduled_tvtv_cache_refresh, 'cron',
                          hour=3, minute=0, timezone=_tz, jitter=1500,
                          id='tvtv_cache_refresh_night', max_instances=1, coalesce=True,
                          misfire_grace_time=3600)

        # Nightly DB backup at 04:00 user-local. Keeps the newest 3 in /data/backups (volume-mounted,
        # survives container rebuilds).
        scheduler.add_job(_scheduled_db_backup, 'cron',
                          hour=4, minute=0, timezone=_tz,
                          id='db_backup_night', max_instances=1, coalesce=True,
                          misfire_grace_time=3600)

        # Weekly, Sunday 04:30 user-local — after the nightly backup so a fresh
        # backup exists before VACUUM rewrites the live file.
        scheduler.add_job(_scheduled_weekly_maintenance, 'cron',
                          day_of_week='sun', hour=4, minute=30, timezone=_tz,
                          id='weekly_maint', max_instances=1, coalesce=True,
                          misfire_grace_time=3600)

        # Weekly, Sunday 02:00 user-local — independent of the DB backup/VACUUM
        # window above; this just refreshes a pip package.
        scheduler.add_job(_scheduled_ytdlp_upgrade, 'cron',
                          day_of_week='sun', hour=2, minute=0, timezone=_tz,
                          id='ytdlp_upgrade', max_instances=1, coalesce=True,
                          misfire_grace_time=3600)

        def _scheduled_dvr_epg_refresh():
            import re as _re
            import requests as _requests
            with flask_app.app_context():
                from app.models import AppSettings as _AS, Feed as _Feed
                _settings = _AS.get()
                if not (_settings.dvr_epg_auto_refresh if _settings.dvr_epg_auto_refresh is not None else True):
                    return
                dvr_url = (_settings.effective_channels_dvr_url() or '').strip().rstrip('/')
                if not dvr_url:
                    return
                feed_names = [
                    f'FastChannels {f.name}'
                    for f in _Feed.query.filter_by(is_enabled=True).all()
                ]
            import time as _time
            # Ask the DVR which lineups actually exist so DVR-side source names
            # that don't match the "FastChannels <feed>" template (e.g. the
            # "... PrismCast" DRM-bridge sources) are still covered, and lineups
            # with no DVR source aren't blindly PUT (the DVR 200s unknown IDs,
            # so those phantom pushes never surface as errors).
            def _log_unreachable():
                logger.warning('[dvr-epg] could not connect to Channels DVR at %s; guide reload '
                               'skipped, will retry in an hour. Check that Channels DVR is running.',
                               dvr_url)

            lineup_ids = None
            try:
                r = _requests.get(f'{dvr_url}/dvr/lineups', timeout=15, verify=False)
                r.raise_for_status()
                lineup_ids = sorted({
                    lid for lid in r.json().values()
                    if isinstance(lid, str) and lid.startswith('XMLTV-FastChannels')
                })
            except _requests.exceptions.ConnectionError as exc:
                _log_unreachable()
                logger.debug('[dvr-epg] connection error: %s', exc)
                return
            except Exception as exc:
                logger.warning('[dvr-epg] lineup discovery failed (%s); '
                               'falling back to feed-name construction', exc)
            if lineup_ids is None:
                lineup_ids = [
                    'XMLTV-' + _re.sub(r'[^a-zA-Z0-9]', '', name)
                    for name in feed_names
                ]
            refreshed, errors = [], []
            for lineup_id in lineup_ids:
                try:
                    r = _requests.put(f'{dvr_url}/dvr/lineups/{lineup_id}', timeout=15, verify=False)
                    if r.ok:
                        refreshed.append(lineup_id)
                    else:
                        errors.append(f'{lineup_id}={r.status_code}')
                except _requests.exceptions.ConnectionError as exc:
                    # The DVR went away mid-run; the other lineups would fail the same way.
                    _log_unreachable()
                    logger.debug('[dvr-epg] connection error: %s', exc)
                    break
                except Exception as exc:
                    errors.append(f'{lineup_id}={exc}')
                _time.sleep(2)
            if refreshed:
                logger.info('[dvr-epg] pushed guide refresh for %d lineup(s)', len(refreshed))
                logger.debug('[dvr-epg] refreshed lineups: %s', ', '.join(refreshed))
            if errors:
                logger.warning('[dvr-epg] guide refresh errors: %s', ', '.join(errors))

        scheduler.add_job(_scheduled_dvr_epg_refresh, 'interval', hours=1,
                          id='dvr_epg_refresh', max_instances=1, coalesce=True,
                          misfire_grace_time=3600)

        # Amazon DRM no longer uses a global playbackEnvelope: each channel's PE is harvested
        # from the livetv carousel during the normal scrape (and re-minted via enrichItemMetadata
        # on demand), so there is no separate PE auto-refresh job.

        scheduler.start()
        # Mark the scheduler alive the instant it starts, so the dashboard's
        # liveness check has a fresh heartbeat before the first 60s tick — a
        # crash loop never reaches this line, so it can't fake liveness.
        from app.scheduler_health import write_heartbeat
        write_heartbeat(flask_app.config['REDIS_URL'])
        logger.info('Scheduler started — checking sources every 60s')
        with flask_app.app_context():
            try:
                _r = redis.from_url(flask_app.config['REDIS_URL'])
                _q = Queue('maintenance', connection=_r)
                # Skip the orphan-source purge here — entrypoint.sh already ran it
                # synchronously moments ago, before this scheduler process even started.
                _q.enqueue('app.worker._rq_integrity_cleanup', False, job_timeout=300)
            except Exception as _e:
                logger.warning('[scheduler] could not enqueue startup integrity cleanup: %s', _e)
            enabled_sources = Source.query.filter_by(is_enabled=True).count()
            total_sources = Source.query.count()
            from app.models import Feed
            enabled_feeds = Feed.query.filter_by(is_enabled=True).count()
            logger.info(
                'Startup summary — enabled_sources=%d total_sources=%d enabled_feeds=%d',
                enabled_sources,
                total_sources,
                enabled_feeds,
            )
            # Run the first due-scrape sweep now instead of waiting for
            # auto_scrape's own first 60s tick, so the scraper queue is
            # already populated by the time we decide (right below) whether
            # to fire the startup xml-refresh — a container restart routinely
            # leaves EVERY enabled source overdue at once (their intervals
            # all lapsed while it was down), and this refresh's own
            # "was it enqueued" check has nothing to see if it runs first.
            try:
                _schedule_due_scrapes()
            except Exception:
                logger.exception('[scheduler] startup due-scrape sweep failed')
            try:
                # Same courtesy the post-scrape completion path already gives
                # this job (_no_scrapes_pending, see run_scraper) — skip it
                # here too when the sweep above just queued a pile of overdue
                # sources, rather than firing unconditionally and forcing the
                # ~150-200MB rebuild to run concurrently with that whole
                # marathon. Nothing is lost by skipping: the last scraper job
                # to finish re-triggers this exact call once the queue is
                # actually idle (observed live 2026-08-14 — a cold restart
                # with several overdue sources drove the host disk to ~100%
                # util and made gunicorn briefly unresponsive).
                if _any_scrapes_active():
                    logger.debug('[xml-cache] deferring startup refresh — scraper work active')
                else:
                    _enqueue_xml_refresh_job()
            except Exception:
                logger.exception('[xml-cache] startup refresh failed')

            try:
                from app.gracenote_map import fetch_remote_gracenote_map
                url = AppSettings.get().effective_gracenote_map_url()
                ok, msg = fetch_remote_gracenote_map(url)
                if ok:
                    logger.debug('[gracenote-map] startup remote fetch: %s', msg)
                else:
                    logger.warning('[gracenote-map] startup remote fetch failed: %s', msg)
            except Exception:
                logger.exception('[gracenote-map] startup remote fetch error')

            try:
                from app.gracenote_map import fetch_remote_gracenote_exclusions
                url = AppSettings.get().effective_gracenote_exclusions_url()
                ok, msg = fetch_remote_gracenote_exclusions(url)
                if ok:
                    logger.debug('[gracenote-exclusions] startup remote fetch: %s', msg)
                else:
                    logger.warning('[gracenote-exclusions] startup remote fetch failed: %s', msg)
            except Exception:
                logger.exception('[gracenote-exclusions] startup remote fetch error')

        while True:
            time.sleep(3600)

    class _NoopDeathPenalty(_BaseDeathPenalty):
        """Job timeout enforcer that does nothing — safe for non-main threads.

        UnixSignalDeathPenalty (the RQ default) uses SIGALRM which is only
        available in the main thread.  Fast-queue jobs are short-lived so we
        simply let them run to completion without a signal-based timeout.
        """
        def setup_death_penalty(self):
            pass

        def cancel_death_penalty(self):
            pass

    class _FastWorker(_SimpleWorker):
        """SimpleWorker variant safe for a non-main thread.

        SimpleWorker runs jobs in-process (no forking), but its base class
        work() still installs SIGINT/SIGTERM/SIGALRM handlers via signal.signal(),
        which Python only permits in the main thread.  We skip both — the daemon
        thread dies automatically when the main process exits.
        """
        death_penalty_class = _NoopDeathPenalty

        def _install_signal_handlers(self):
            pass

        def perform_job(self, job, queue, **kwargs):
            result = super().perform_job(job, queue, **kwargs)
            gc.collect()
            try:
                _ctypes.CDLL('libc.so.6').malloc_trim(0)
            except Exception:
                pass
            return result

    def _run_fast_worker():
        r_fast = redis.from_url(flask_app.config['REDIS_URL'])
        w = _FastWorker(queues=[Queue('fast', connection=r_fast)], connection=r_fast)
        logger.info('Fast worker v%s listening on queue: fast', _VERSION)
        w.work(logging_level=logging.WARNING)

    def _run_maintenance_worker():
        r_maintenance = redis.from_url(flask_app.config['REDIS_URL'])
        with Connection(r_maintenance):
            worker = Worker(queues=[Queue('maintenance', connection=r_maintenance)])
            logger.info('Maintenance worker v%s listening on queue: maintenance', _VERSION)
            worker.work(logging_level=logging.WARNING)

    def _run_scraper_worker():
        r = redis.from_url(flask_app.config['REDIS_URL'])
        with Connection(r):
            worker = Worker(queues=[Queue('scraper', connection=r)])
            logger.info('Scraper worker v%s listening on queue: scraper', _VERSION)
            worker.work(logging_level=logging.WARNING)

    if role == 'scheduler':
        try:
            _run_scheduler()
        except Exception:
            # The scheduler is the only thing that enqueues scrapes/EPG refreshes.
            # If it dies at startup (bad TZ, import error, DB hiccup) the supervisor
            # in entrypoint.sh restarts it every 5s — a crash loop that scrolls past
            # as a benign-looking warning while NOTHING scrapes. Make it unmistakable
            # in the logs, and back off so the loop doesn't flood them. The stale
            # heartbeat will also light up the dashboard banner.
            logger.critical(
                'Scheduler worker crashed during startup — NO scrapes or EPG '
                'refreshes will run until this is fixed. Backing off 60s before the '
                'supervisor restarts it.', exc_info=True)
            time.sleep(60)
            raise
    elif role == 'fast':
        _run_fast_worker()
    elif role == 'maintenance':
        _run_maintenance_worker()
    elif role == 'scraper':
        _run_scraper_worker()
    else:
        logger.error('Unknown FC_WORKER_ROLE=%r', role)
        sys.exit(2)
