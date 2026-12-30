"""FreeTV (freetv.com): Olympusat's free Spanish-language channels (FreeTV
Acción, Banda, Clásico, Drama, Estelar, Familia, Hits, Live, Sureño, Terror,
Asia, Popcorn Central). All Spanish, including Popcorn Central's dubbed
English-language films (its guide is Spanish whatever language is asked for).

The site runs on OTTera (api-ott.freetv.com). Every call carries the web
app's static key (ottera-cs-auth plus ottera-referrer), the same in every
capture and without which the API answers 401 'Signature invalid':
- getobjects?object_type=linear_channel lists all 16 channels in one call.
  Four (Ultra Familia, Ultra Clásico, Ultra Film, Cine Mexicano) have
  required_permissions PR, the paid FreeTV Premium tier, whose player answers
  "You must upgrade to access this video" (code 599), so they're skipped.
- The stream is stream.ads.ottera.tv/playlist.m3u8 for the channel's
  network_id, a number that isn't on the channel object: it's in the
  embedded player the site loads (embeddedVideoPlayer?id=<video id>, the
  channel's current video, video://<channel id + 1> in the guide). It's read
  at channel fetch; the bare URL (content_livestream=1&network_id=N, no ad
  macros) plays clear HLS up to 1080p.
- getvideosegments?linear_channel_id=<id>&timestamp=<now>&max=N is the guide,
  from now (without timestamp it returns a stale page); ~3 weeks are
  available, so a few days' worth is asked for.
Checked 2026-11-02.

The same OTTera calls serve KidsFlix (kidsflix.com), Kartoon Channel!
(kartoonchannel.com) and Toon Goggles (toongoggles.com), so the module is one
OTTera class with an instance per app.
"""
from __future__ import annotations

import re
import time

from ._common import Network, NetChannel, from_epoch, logger, program

_STREAM = 'https://stream.ads.ottera.tv/playlist.m3u8?content_livestream=1&network_id={}'
_NETWORK_RE = re.compile(r"stream\.ads\.ottera\.tv/playlist\.m3u8\?[^'\"]*?network_id=(\d+)")
_VIDEO_RE = re.compile(r'video://(\d+)')
_GUIDE_ROWS = 200


class OTTera(Network):
    """An OTTera web app's linear channels. The app's static key (ottera-cs-auth
    plus ottera-referrer) is in every API call of its site.

    skip_paid: leave out channels with required_permissions (FreeTV Premium).
    KidsFlix's one channel carries a PR permission too yet plays for anyone,
    so it doesn't skip. names: display names by channel id, for apps whose
    channel is named after the page ("Live Guide").

    guide_collection: the collection behind the site's own guide page; only its
    channels are taken, for apps whose full list also holds other regions'
    copies and test channels. languages: channel id -> language where it isn't
    the app's. no_guide: ids whose guide the app leaves empty (they get
    placeholder blocks)."""

    def __init__(self, key: str, name: str, api: str, auth: str, referrer: str, site: str,
                 language: str = 'en', version: str = '15.0', skip_paid: bool = True,
                 names: dict | None = None, category: str | None = None,
                 guide_collection: str | None = None, languages: dict | None = None,
                 no_guide: tuple = ()):
        self.key = key
        self.name = name
        self.api = api
        self.headers = {'ottera-cs-auth': auth, 'ottera-referrer': referrer, 'Origin': site, 'Referer': site + '/'}
        self.params = {'platform': 'web', 'device_type': 'desktop', 'partner': 'internal', 'language': language,
                       'version': version, 'connection': 'wifi'}
        self.language = language
        self.skip_paid = skip_paid
        self.names = names or {}
        self.category = category
        self.guide_collection = guide_collection
        self.languages = languages or {}
        self.no_guide = frozenset(no_guide)

    def _get(self, s, endpoint: str, **params):
        return s.get(self.api + endpoint, params={**self.params, **params}, headers=self.headers)

    def _segments(self, s, channel_id: str) -> list[dict]:
        def fetch():
            r = self._get(s, 'getvideosegments', linear_channel_id=channel_id, parent_id=channel_id,
                          parent_type='linear_channel', timestamp=int(time.time()), timezone='+0000',
                          max=_GUIDE_ROWS, image_format='widescreen', image_width=366)
            return ((r.json() or {}).get('objects') or []) if r else []
        return s.memo(f'{self.key}_segments_{channel_id}', fetch)

    def _network_id(self, s, channel_id: str) -> str | None:
        video_id = next((m.group(1) for o in self._segments(s, channel_id)
                         for m in [_VIDEO_RE.match(o.get('link') or '')] if m), None)
        r = self._get(s, 'embeddedVideoPlayer', id=video_id or int(channel_id) + 1,
                      max_bitrate=10000, max_res=1080)
        m = _NETWORK_RE.search(r.text) if r else None
        return m.group(1) if m else None

    def _guide_channel_ids(self, s) -> set[str]:
        """Channel ids on the site's guide page (guide_collection)."""
        r = self._get(s, 'getreferencedobjects', parent_id=self.guide_collection, parent_type='collection', max=100)
        objects = ((r.json() or {}).get('objects') or []) if r else []
        return {str(o['linear_channel_id']) for o in objects if o.get('linear_channel_id')}

    def channels(self, s):
        r = self._get(s, 'getobjects', object_type='linear_channel', max=100)
        listed = self._guide_channel_ids(s) if self.guide_collection else None
        if listed is not None and not listed:
            # Not "take them all": the scraper keeps the last good list instead.
            logger.warning('[free_networks] %s: guide page lists no channels', self.name)
            return []
        out = []
        for ch in ((r.json() or {}).get('objects') or []) if r else []:
            cid, name = str(ch.get('id') or ''), (ch.get('name') or '').strip()
            if not cid or not name or ch.get('type') != 'linear_channel':
                continue
            if self.skip_paid and ch.get('required_permissions'):
                continue  # FreeTV Premium (paid)
            if listed is not None and cid not in listed:
                continue
            name = self.names.get(cid, name)
            try:
                network_id = self._network_id(s, cid)
            except Exception as exc:  # noqa: BLE001
                logger.warning('[free_networks] %s %s player unavailable: %s', self.name, name, exc)
                continue
            if not network_id:
                logger.info('[free_networks] %s %s: no stream in its player, skipped', self.name, name)
                continue
            out.append(NetChannel(cid, name, _STREAM.format(network_id), logo=ch.get('logo') or None,
                                  language=self.languages.get(cid, self.language), category=self.category,
                                  description=(ch.get('long_description') or ch.get('short_description') or None)))
        return out

    def has_guide(self, channel_id):
        return channel_id not in self.no_guide

    def programs(self, s, channels):
        out = []
        for ch in channels:
            for seg in self._segments(s, ch.id):
                p = program(ch.id, seg.get('name'), from_epoch(seg.get('segment_start_time')),
                            from_epoch(seg.get('segment_end_time')),
                            description=seg.get('long_description') or seg.get('short_description'))
                if p:
                    out.append(p)
        return out


def FreeTV() -> OTTera:
    return OTTera('freetv', 'FreeTV', 'https://api-ott.freetv.com/', '2Ecto78sUJlGg89jCgaz9F0fOWZ',
                  'freetv.com', 'https://www.freetv.com', language='es')


def KidsFlix() -> OTTera:
    """KidsFlix (kidsflix.com): one free kids' movie channel, network 134.
    Checked 2026-12-22."""
    return OTTera('kidsflix', 'KidsFlix', 'https://api-ott.kidsflix.com/', 'tev@i9dGe3qK@@gQm!6fFwgq-B83uP',
                  'kidsflix.com', 'https://www.kidsflix.com', version='14.0', skip_paid=False,
                  names={'292': 'KidsFlix'}, category='Kids')


def Kartoon() -> OTTera:
    """Kartoon Channel! and Rainbow Rangers (kartoonchannel.com). Every
    channel carries a PR permission yet plays for anyone. Checked 2026-12-28."""
    return OTTera('kartoon', 'Kartoon Channel!', 'https://api-ott.kartoonchannel.com/', 'kMvTJwVkL6HJnLpBDidLGLLATX',
                  'kartoonchannel.com', 'https://www.kartoonchannel.com', version='14.0', skip_paid=False,
                  category='Kids', guide_collection='14223')


def ToonGoggles() -> OTTera:
    """Toon Goggles' free kids' channels (toongoggles.com): 17 on its guide
    page, of about 35 in the app (the rest are second copies, single-show loops
    for other regions and a Roku test). Checked 2026-12-28."""
    return OTTera('toongoggles', 'Toon Goggles', 'https://api.toongoggles.com/', 'R984s8U9HCsvXvmkjkzWrrZmDgxLnL',
                  'toongoggles.com', 'https://www.toongoggles.com', version='13', skip_paid=False,
                  category='Kids', guide_collection='263656',
                  languages={'266201': 'es', '273084': 'es'},   # Toon Goggles en Español, Pitufo TV
                  no_guide=('266910', '264554'))                # Angry Birds, Eddie's Wonderland
