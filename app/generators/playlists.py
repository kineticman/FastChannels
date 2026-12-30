"""Every playlist FastChannels keeps built, in one table.

An output is a cache key and a function returning its text. The rebuild job
(app/worker.py), the playlist routes (app/routes/output.py) and the Channels
DVR pushes (app/routes/api_dvr.py) all read it, so they can't disagree about
what a playlist holds.

Each feed, and the master playlists (feed None), has one playlist per way of
playing its channels:

    ''                    channels that play directly
    prismcast, fc-player, fc-player-ah4c, fc-player-adbtuner, capture, charon
                          DRM channels, through that bridge method
    combined-ah4c, combined-capture, combined-charon      (feeds only)
                          both, routed when a channel is tuned
    native                (feeds only) the old native URL: the '' playlist
                          without Gracenote IDs or channel descriptions

A method's playlists exist while the method is set up and Bridge mode is on.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from ..models import AppSettings, Feed
from .m3u import (
    feed_number_kwargs, feed_to_query_filters, generate_capture_m3u, generate_charon_m3u,
    generate_combined_m3u, generate_fc_player_m3u, generate_m3u, generate_prismcast_m3u,
)


@dataclass(frozen=True)
class BridgeMethods:
    """Which bridge methods have playlists right now, and where they point."""
    prismcast_url: str = ''
    prismcast_inner_url: str = ''
    fc_player: bool = False
    ah4c_url: str = ''
    adbtuner_url: str = ''
    adbtuner_list_id: int | None = None
    # The playlist ADBTuner polls exists as soon as the method is on (Set up
    # needs it to create the list); the DVR playlists also need that list's id.
    adbtuner_source: bool = False
    capture: bool = False
    charon: bool = False

    @classmethod
    def read(cls, settings: AppSettings, base_url: str) -> 'BridgeMethods':
        from .. import capture, fc_player_bridge

        def clean(url):
            return (url or '').strip().rstrip('/')

        return cls(
            prismcast_url=(clean(settings.effective_prismcast_url())
                           if settings.prismcast_capture_configured() else ''),
            prismcast_inner_url=clean(settings.effective_prismcast_inner_url() or base_url),
            fc_player=fc_player_bridge.hdmi_bridge_active(settings),
            ah4c_url=(clean(settings.effective_fc_player_bridge_ah4c_url())
                      if fc_player_bridge.ah4c_bridge_active(settings) else ''),
            adbtuner_url=(settings.effective_adbtuner_url() or ''
                          if fc_player_bridge.adbtuner_bridge_active(settings) else ''),
            adbtuner_list_id=settings.adbtuner_list_id,
            adbtuner_source=bool(settings.bridge_enabled and settings.fc_player_bridge_enabled
                                 and settings.effective_adbtuner_url()),
            capture=bool(settings.bridge_enabled) and capture.is_active(),
            charon=settings.charon_capture_configured(),
        )


def playlist_key(variant: str, slug: str | None = None) -> str:
    """The cache key of a playlist: 'master-m3u', 'feed-sports-capture-m3u'."""
    owner = f'feed-{slug}' if slug else 'master'
    return f'{owner}-{variant}-m3u' if variant else f'{owner}-m3u'


def playlist_builders(feed: Feed | None, base_url: str,
                      methods: BridgeMethods | None = None, *,
                      filters: dict | None = None) -> dict[str, Callable[[], str]]:
    """{variant: build()} for a feed, or the master playlists when feed is None.
    `filters` are a master URL's own (/m3u?source=...), for a live-built one."""
    if methods is None:
        methods = BridgeMethods.read(AppSettings.get(), base_url)
    from .m3u import _guide_url
    if feed is not None:
        filters = feed_to_query_filters(feed.filters or {})
        guide = _guide_url(base_url, f'/feeds/{feed.slug}/epg.xml')
        kw = feed_number_kwargs(feed)
    else:
        filters = filters or {}
        guide = _guide_url(base_url, '/epg.xml', filters)
        kw = {}
    kw = dict(kw, base_url=base_url, epg_url=guide)

    builders: dict[str, Callable[[], str]] = {'': lambda: generate_m3u(filters, **kw)}
    if feed is not None:
        # Threadfin's M3U parser bleeds the long, comma-bearing channel blurb
        # into the channel name, so this one has always left it out.
        builders['native'] = lambda: generate_m3u(filters, station_ids=False, descriptions=False, **kw)
    if methods.prismcast_url:
        builders['prismcast'] = lambda: generate_prismcast_m3u(
            filters, prismcast_url=methods.prismcast_url, inner_base_url=methods.prismcast_inner_url, **kw)
    if methods.fc_player:
        builders['fc-player'] = lambda: generate_fc_player_m3u(filters, **kw)
    if methods.ah4c_url:
        builders['fc-player-ah4c'] = lambda: generate_fc_player_m3u(
            filters, ah4c_base_url=methods.ah4c_url, **kw)
    if methods.adbtuner_url and feed is not None:
        builders['fc-player-adbtuner'] = lambda: generate_fc_player_m3u(
            filters, adbtuner_base_url=methods.adbtuner_url,
            adbtuner_list_id=methods.adbtuner_list_id, **kw)
    if methods.adbtuner_source and feed is None:
        builders['fc-player-adbtuner-source'] = lambda: generate_fc_player_m3u(
            filters, with_drm_matches=True, **kw)
    if methods.capture:
        builders['capture'] = lambda: generate_capture_m3u(filters, **kw)
    if methods.charon:
        builders['charon'] = lambda: generate_charon_m3u(filters, **kw)
    if feed is not None:
        for via, ready in (('ah4c', methods.ah4c_url), ('capture', methods.capture),
                           ('charon', methods.charon)):
            if ready:
                builders[f'combined-{via}'] = lambda via=via: generate_combined_m3u(filters, via=via, **kw)
    return builders
