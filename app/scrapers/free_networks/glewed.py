"""Glewed TV (glewed.tv): a WordPress FAST site with a "Live TV" shelf of
free 24/7 channels (Estrella News, FITE, TRACE, Frequency's Crime & Justice
and the like). No sign-up.

The channel list is the site's WordPress REST API: video_skrn posts with the
"Live TV" video-type (term 364) or one of the "Live TV" genres (365, 366),
featured image embedded. Tagging is uneven (True History has the genres but
not the type), hence the OR. The stream isn't in the API: each post's page
plays it with SrsPlayer, a plain <video src="...m3u8">, so the page is read
for it. Many posts point at streams that are gone (404, dead DNS, or a
master whose variants 404), so a channel is kept only when its master and
first variant both load. Checked 2026-12-22: 10 of 19 play, clear HLS up to
1080p; the URLs that worked that day are the fallback if the API fails.

No guide of its own. Gracenote IDs, for tvtv's guide, are the stations the
same channels carry on other FAST services, each checked against tvtv's
titles on 2026-12-22. Crime & Justice is Frequency's (linear-474, next to Real
Disaster on 475): 134160 airs Brit Cops / New Scotland Yard Files, which
fits; 121811 (scripted reruns) and 145680 (TV One's) do not.
"""
from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin

import requests

from ..base import infer_language
from ._common import UA, Network, NetChannel, clean, logger

_API = ('https://glewed.tv/wp-json/wp/v2/video_skrn?video-type=364&video-genres=365,366&tax_relation=OR'
        '&per_page=100&_embed=wp:featuredmedia&_fields=id,slug,link,title,excerpt,_links,_embedded')
_STREAM_RE = re.compile(r'''https?://[^"'\s<>]+?\.m3u8[^"'\s<>]*''')

# slug: (gracenote, category, language)
_META = {
    'estrella-news': ('117478', 'News', 'es'),
    'fite': (None, 'Sports', 'en'),
    'defiance-media': (None, 'News', 'en'),
    'pursuit-up': ('112487', 'Outdoors', 'en'),
    'true-history': ('122536', 'History', 'en'),
    'property-reno': ('136736', 'Lifestyle', 'en'),
    'real-disaster-channel': ('134159', 'Documentary', 'en'),
    'crime-justice': ('134160', 'Crime', 'en'),
    'trace-urban': (None, 'Music', 'en'),
    'trace-latina': (None, 'Music', 'es'),
}
# Streams that played on 2026-12-22, used only when the API or pages fail.
_FALLBACK = {
    'estrella-news': ('Estrella News', 'https://estrellatv-glewed.amagi.tv/glewed.m3u8'),
    'fite': ('FITE', 'https://d3d85c7qkywguj.cloudfront.net/v1/master/9d062541f2ff39b5c0f48b743c6411d25f62fc25/'
                     'FiteTV-GlewedTV/263.m3u8'),
    'defiance-media': ('DeFiance Media', 'https://amg01529-defiancetv-defiancemedia-glewed-tre8x.amagi.tv/playlist.m3u8'),
    'pursuit-up': ('Pursuit UP', 'https://linear-205.frequency.stream/dist/glewedtv/205/hls/master/playlist.m3u8'),
    'true-history': ('True History', 'https://linear-188.frequency.stream/dist/glewedtv/188/hls/master/playlist.m3u8'),
    'property-reno': ('Property & Reno', 'https://linear-476.frequency.stream/dist/glewedtv/476/hls/master/playlist.m3u8'),
    'real-disaster-channel': ('Real Disaster Channel',
                              'https://linear-475.frequency.stream/dist/glewedtv/475/hls/master/playlist.m3u8'),
    'crime-justice': ('Crime & Justice', 'https://linear-474.frequency.stream/dist/glewedtv/474/hls/master/playlist.m3u8'),
    'trace-urban': ('Trace Urban', 'https://amg01131-tracetv-traceurban-glewed-g705j.amagi.tv/playlist.m3u8'),
    'trace-latina': ('Trace Latina', 'https://amg01131-tracetv-tracelatina-glewed-vtnk7.amagi.tv/playlist.m3u8'),
}


class Glewed(Network):
    key = 'glewed'
    name = 'Glewed TV'

    def _posts(self, s) -> list[dict]:
        r = s.get(_API, headers={'User-Agent': UA})
        if r is None or not r.ok:
            return []
        try:
            return [p for p in r.json() or [] if isinstance(p, dict) and p.get('slug') and p.get('link')]
        except ValueError:
            return []

    def _stream(self, s, link: str) -> str | None:
        r = s.get(link, headers={'User-Agent': UA})
        if r is None or not r.ok:
            return None
        m = _STREAM_RE.search(r.text)
        return m.group(0).replace('&amp;', '&') if m else None

    def _plays(self, s, url: str) -> bool:
        """Master and its first variant both load. Not s.get: that logs an
        ERROR per failure, and about half of the site's posts point at dead
        streams on every scrape."""
        def fetch(u):
            try:
                r = s.session.get(u, headers={'User-Agent': UA}, timeout=s.budget_timeout(15))
            except requests.RequestException:
                return None
            return r if r.ok and '#EXTM3U' in r.text[:200] else None

        master = fetch(url)
        if master is None:
            return False
        if '#EXT-X-STREAM-INF' not in master.text:
            return True
        variant = next((line.strip() for line in master.text.splitlines()
                        if line.strip() and not line.startswith('#')), None)
        return bool(variant) and fetch(urljoin(master.url, variant)) is not None

    def _found(self, s) -> list[NetChannel]:
        def check(p):
            stream = self._stream(s, p['link'])
            return p, stream, bool(stream) and self._plays(s, stream)

        out, dead = [], []
        with ThreadPoolExecutor(max_workers=5) as pool:
            checked = list(pool.map(check, self._posts(s)))
        for p, stream, plays in checked:
            slug = p['slug']
            name = clean((p.get('title') or {}).get('rendered'))
            if not name or not stream:
                continue
            if not plays:
                dead.append(name)
                continue
            media = ((p.get('_embedded') or {}).get('wp:featuredmedia') or [{}])[0]
            desc = clean((p.get('excerpt') or {}).get('rendered'))
            gracenote, category, language = _META.get(slug, (None, 'Entertainment', None))
            out.append(NetChannel(
                slug, name, stream,
                logo=media.get('source_url'),
                category=category,
                language=language or infer_language(name, desc),
                gracenote_id=gracenote,
                description=desc,
            ))
        if dead:
            logger.info('[free_networks] Glewed TV: %d listed channel(s) with dead streams, skipped', len(dead))
            logger.debug('[free_networks] Glewed TV dead streams: %s', ', '.join(dead))
        return out

    def channels(self, s):
        def fetch():
            out = self._found(s)
            if out:
                return out
            logger.warning('[free_networks] Glewed TV: no live channels from the site, using the 2026-12-22 list')
            return [NetChannel(slug, name, url, category=_META[slug][1], language=_META[slug][2],
                               gracenote_id=_META[slug][0])
                    for slug, (name, url) in _FALLBACK.items()]
        return s.memo(('glewed', 'channels'), fetch)
