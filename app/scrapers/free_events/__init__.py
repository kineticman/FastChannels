from __future__ import annotations

import logging
import re
import time
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from ..base import BaseScraper, ChannelData, ConfigField, ProgramData, StreamDeadError, EVENT_CHANNEL_TAG
from ...network_choices import KNOWN_KEY, join_keys, new_networks, split_keys
from ._common import (
    LAST_GOOD_CACHE_KEY, Event, EventNotUp, PartialList, event_from_dict,
)
from . import bassmaster, gideo, hudl, mltt, nasaplus, pwhl, redbull, youtube

logger = logging.getLogger(__name__)

NETWORKS = [
    pwhl.PWHL(),
    mltt.MLTT(),
    redbull.RedBullEvents(),
    nasaplus.NASAPlus(),
    bassmaster.Bassmaster(),
    *youtube.CHANNELS,
    *gideo.ACCOUNTS,
    *hudl.CONFERENCES,
]
_BY_KEY = {n.key: n for n in NETWORKS}
OPT_IN_KEYS = frozenset(n.key for n in NETWORKS if not n.default_on)

_SCHEME = 'freeevent://'
_LOOKAHEAD = timedelta(hours=48)
EVENT_END_GRACE_SECONDS = 3600
# Streams open a little before the scheduled start; before this, a tune
# answers "not started" without asking upstream.
_EARLY_TUNE_SECONDS = 45 * 60
# Each network's last good event list, used when its fetch fails: a refresh
# that leaves an event out hides its channel at once (hide_missing_event_channels).
_LAST_GOOD_MAX_AGE = 6 * 3600
_SLOW_FETCH_SECONDS = 5   # worth a debug line even with no events


# While one of a network's events is live or starts within this window, the
# network is fetched every scrape whatever its refresh_minutes: starts move
# (WSL postponed a final by 17.5h) and live events are extended past their
# estimated end only by a fresh fetch.
_BUSY_WINDOW = timedelta(hours=3)
# Scrapes don't land exactly on the minute; a fetch this close to due counts as due.
_DUE_SLACK_SECONDS = 120


def _fetch_due(net, kept: dict, now: datetime) -> bool:
    """Whether a network's schedule is fetched this scrape, given its last
    good fetch ({'at': epoch, 'events': [...]})."""
    at = float(kept.get('at') or 0)
    if not at or kept.get('retry') or time.time() - at >= net.refresh_minutes * 60 - _DUE_SLACK_SECONDS:
        return True
    for d in kept.get('events') or []:
        try:
            start, end = datetime.fromisoformat(d['start']), datetime.fromisoformat(d['end'])
        except (KeyError, TypeError, ValueError):
            return True
        if start <= now + _BUSY_WINDOW and end > now - _BUSY_WINDOW:
            return True
    return False


def _event_to_dict(e: Event) -> dict:
    d = asdict(e)
    d['start'], d['end'] = e.start.isoformat(), e.end.isoformat()
    return d


def network_name(source_channel_id: str | None) -> str | None:
    """Display name of the network a Free Events channel comes from."""
    if not source_channel_id or '.' not in source_channel_id:
        return None
    net = _BY_KEY.get(source_channel_id.split('.', 1)[0])
    return net.name if net else None


def parse_url(raw_url: str) -> tuple[str, str, int | None, int | None]:
    """('pwhl', '386', start epoch, end epoch) from
    freeevent://pwhl/386?start=1797706800&end=1797716700 (start is optional)."""
    if not raw_url.startswith(_SCHEME):
        raise ValueError(f'bad Free Events stream url: {raw_url}')
    key, _, rest = raw_url[len(_SCHEME):].partition('/')
    ref, _, query = rest.partition('?')
    if not key or not ref:
        raise ValueError(f'bad Free Events stream url: {raw_url}')

    def num(name):
        m = re.search(rf'(?:^|&){name}=(\d+)', query)
        return int(m.group(1)) if m else None
    return key, ref, num('start'), num('end')


_GROUP_ORDER = ['Networks', 'Hudl: NCAA conferences', 'Hudl: NAIA & USCAA conferences',
                'Hudl: high schools', 'Hudl: summer baseball']


def _checklist_options() -> list[dict]:
    """The Networks checklist, grouped under headings on the source card."""
    def order(n):
        g = n.group if n.group in _GROUP_ORDER else 'Networks'
        return (_GROUP_ORDER.index(g), (n.label or n.name).lower())
    out = []
    for n in sorted(NETWORKS, key=order):
        o = {'value': n.key, 'label': n.label or n.name, 'group': n.group}
        if n.title:
            o['title'] = n.title
        out.append(o)
    return out


class FreeEventsScraper(BaseScraper):
    """
    Free live events from the leagues' and organizations' own streams, one
    temporary channel per event (named by matchup), with a tick box per
    network, as Free Networks has for 24/7 channels (issue #101). Networks
    here need no sign-in.

    Each network is a module in this package (see _common.EventNetwork);
    one failing never takes the others down. Channel ids are
    "<network>.<event id>"; stream URLs are opaque
    "freeevent://<network>/<ref>?end=<epoch>", resolved by the network at
    play time.
    """

    source_name = 'free_events'
    display_name = 'Free Events'
    source_category = 'network'
    is_beta = True
    # Events move: WSL postponed a final by 17.5h with the guide already
    # showing it. The source runs every 30 minutes, but each network fetches
    # on its own refresh_minutes, and every scrape only while one of its
    # events is live or near (_fetch_due).
    added_in = '6.5.0'
    scrape_interval = 30
    # Event channels only: a slower scrape misses moved start times and new
    # games, and the per-network refresh already keeps idle runs cheap.
    max_scrape_interval = 60
    # YouTube networks make one ~2s lookup per new upcoming stream.
    phase_timeouts = {'init': 30, 'bootstrap': 60, 'channels': 300, 'epg': 300}
    # The admin player can't load YouTube's googlevideo CDN (no CORS for our
    # page, Shaka error 1002): its preview gets a same-origin master, with
    # googlevideo playlists and segments relayed. M3U clients keep the 302.
    browser_master_proxy = True
    browser_relay_hosts = frozenset({'.googlevideo.com'})
    # Every channel is an event; an upcoming one has no stream to audit.
    stream_audit_enabled = False
    # One program per channel: a moved event must not keep its old slot.
    epg_replaces_channel = True
    config_schema = [
        ConfigField(
            'disabled_networks', 'Networks', field_type='checklist',
            options=_checklist_options(),
            help_text=('Untick a network to drop its events. The Hudl conferences start out off: tick the '
                       'ones you follow. Networks added in an update start unticked and are marked New.'),
        ),
    ]

    @staticmethod
    def disabled_networks(config: dict | None) -> set[str]:
        """Network keys that are off: the ones the user unticked, every opt-in
        network (default_on False) the user hasn't ticked, and any added since
        they last saw the checklist (app/network_choices.py)."""
        cfg = config or {}
        opted_in = split_keys(cfg.get('enabled_networks'))
        return split_keys(cfg.get('disabled_networks')) | (OPT_IN_KEYS - opted_in) | new_networks(cfg, _BY_KEY)

    @staticmethod
    def store_networks(cfg: dict, off: set[str]) -> None:
        """Save the checklist's unticked set into cfg as the two keys
        disabled_networks() reads."""
        known = set(_BY_KEY)
        off = {k for k in off if k in known}
        for key, keys in (('disabled_networks', off - OPT_IN_KEYS),
                          ('enabled_networks', OPT_IN_KEYS - off)):
            if keys:
                cfg[key] = ','.join(sorted(keys))
            else:
                cfg.pop(key, None)

    def _events(self):
        """[(network, event)] live now or starting within the lookahead, soonest first."""
        now = datetime.now(timezone.utc)
        disabled = self.disabled_networks(self.config)
        last_good = dict(self.cache.get(LAST_GOOD_CACHE_KEY) or {})
        changed = False
        out = []
        counts = []   # (network, events) for the one summary line below
        skipped = 0
        for net in NETWORKS:
            if net.key in disabled:
                continue
            kept = last_good.get(net.key) or {}
            if not _fetch_due(net, kept, now):
                events = [event_from_dict(d) for d in kept.get('events') or []]
                skipped += 1
                counts.append((net.name, len(events)))
                out.extend((net, e) for e in events if e.end > now and e.start < now + _LOOKAHEAD)
                continue
            t0 = time.monotonic()
            try:
                events = net.events(self)
                last_good[net.key] = {'at': time.time(), 'events': [_event_to_dict(e) for e in events]}
                if isinstance(events, PartialList):
                    last_good[net.key]['retry'] = True
                changed = True
            except Exception as exc:
                fresh = time.time() - float(kept.get('at') or 0) < _LAST_GOOD_MAX_AGE
                events = [event_from_dict(d) for d in kept.get('events') or []] if fresh else []
                logger.warning('[%s] %s events failed: %s%s', self.source_name, net.name, exc,
                               f' (keeping its last {len(events)})' if events else '')
            took = time.monotonic() - t0
            if events or took >= _SLOW_FETCH_SECONDS:
                logger.debug('[%s] %s: %d event(s) (%.1fs)', self.source_name, net.name, len(events), took)
            counts.append((net.name, len(events)))
            out.extend((net, e) for e in events if e.end > now and e.start < now + _LOOKAHEAD)
        if changed:
            self._update_cache(LAST_GOOD_CACHE_KEY, last_good)
        # One line per scrape; each network's own detail is at debug level.
        # Networks with no events are only counted: dozens can be on.
        if counts:
            listed = ', '.join(f'{n} {c}' for n, c in counts if c) or 'none'
            logger.info('[%s] events: %s (%d network(s) on, %d fetched)', self.source_name,
                        listed, len(counts), len(counts) - skipped)
        else:
            logger.info('[%s] events: no networks on', self.source_name)
        # One channel per event: drop copies another network claims (NASA+
        # names its YouTube stream).
        dupes = {d for _, e in out for d in e.same_as}
        out = [(n, e) for n, e in out if f'{n.key}.{e.id}' not in dupes]
        return sorted(out, key=lambda ne: (ne[1].start, ne[0].key, ne[1].id))

    def fetch_channels(self) -> list[ChannelData]:
        self.hide_missing_event_channels = True
        if KNOWN_KEY not in self.config:   # just turned on: nothing is new
            self._update_config(KNOWN_KEY, join_keys(_BY_KEY))
        self._event_items = self._events()
        channels = []
        for net, e in self._event_items:
            cid = f'{net.key}.{e.id}'
            channels.append(ChannelData(
                source_channel_id=cid,
                # "<League> - <matchup>", like the other event sources.
                name=f'{e.league or net.name} - {e.title}'[:256],
                stream_url=(f'{_SCHEME}{net.key}/{e.ref}'
                            f'?start={int(e.start.timestamp())}&end={int(e.end.timestamp())}'),
                logo_url=e.logo,
                category=e.category or ('Sports' if e.sport else None),
                stream_type='hls',
                guide_key=cid,
                tags=[EVENT_CHANNEL_TAG, net.name, *e.tags],
                sport=e.sport,
                league=e.league,
                gracenote_mode='off',
                retire_at=e.end + timedelta(seconds=EVENT_END_GRACE_SECONDS),
                delete_at=e.end + timedelta(seconds=EVENT_END_GRACE_SECONDS + 24 * 3600),
            ))
        return channels

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        wanted = {ch.source_channel_id for ch in channels}
        items = getattr(self, '_event_items', None)
        if items is None:
            items = self._events()
        programs = []
        for net, e in items:
            cid = f'{net.key}.{e.id}'
            if cid not in wanted:
                continue
            league = e.league or net.name
            programs.append(ProgramData(
                source_channel_id=cid,
                title=f'{league}: {e.title}',
                start_time=e.start,
                end_time=e.end,
                description=e.description,
                poster_url=e.poster or e.logo,
                category=';'.join(x for x in (('Sports Event', e.sport) if e.sport else (e.category,))
                                  + (league,) if x),
                is_live=True,
                episode_id=f'{net.key}:{e.id}',
            ))
        return programs

    # ── playback ──

    def audit_resolve(self, raw_url: str) -> str:
        # An upcoming event has no stream yet; its place in the schedule is the check.
        return raw_url

    def resolve(self, raw_url: str) -> str:
        key, ref, start, end = parse_url(raw_url)
        if end is not None and time.time() >= end + EVENT_END_GRACE_SECONDS:
            raise StreamDeadError('Free Events: event has ended')
        if start is not None and time.time() < start - _EARLY_TUNE_SECONDS:
            raise EventNotUp("Free Events: the event hasn't started yet")
        net = _BY_KEY.get(key)
        if not net:
            raise StreamDeadError(f'Free Events: unknown network {key!r}')
        # EventNotUp (a RuntimeError) answers 503 and leaves the channel on.
        return net.resolve(self, ref)
