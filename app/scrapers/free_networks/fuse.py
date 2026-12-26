"""Fuse+ (fuse.tv/live-tv): Fuse Media's free live channels. Checked
2026-12-22: Complex TV, El Rey Rebel, Fluffy TV, Shades of Black, OUTflix
Movies, LOL! Network, Somos Novelas and Billboard Español TV. No sign-up.

The live-tv page is a Nuxt app over JW Player: each channel is a JW media
item (cdn.jwplayer.com/v2/media/<id>, open JSON) with livestream: true, its
stream in sources[0].file (Amagi, unsigned, stuffed with [MACRO] ad
parameters that are dropped), and its guide in the custom "xml-epg-url"
field: an XMLTV file per channel on CloudFront, about 9 days ahead.
The page links every channel's media id as a jwplayer previews URL; those
are read on each scrape, with the ids seen on 2026-12-22 as a fallback.
"""
from __future__ import annotations

import re

from ..base import infer_language
from ._common import UA, Network, NetChannel, logger, xmltv_programs
from .gizmott import _strip_macros

_PAGE = 'https://www.fuse.tv/live-tv'
_MEDIA = 'https://cdn.jwplayer.com/v2/media/{}'
_PREVIEW_RE = re.compile(r'cdn\.jwplayer\.com(?:\\u002F|/)previews(?:\\u002F|/)([A-Za-z0-9]{8})')
_KNOWN_IDS = ('TJ8r4vtv', 'dqpalmBC', 'gpcbCVyg', 'in8ZJIn0', 'smET9gqX', 'uDq7T5sN', 'uS8VZhDE', 'xSJ50kIX')
_CATEGORY = [
    (re.compile(r'movies|rebel', re.I), 'Movies'),
    (re.compile(r'lol|comedy|fluffy', re.I), 'Comedy'),
    (re.compile(r'novelas', re.I), 'Latino'),
    (re.compile(r'billboard|shades of black|beats', re.I), 'Music'),
]


def _category(name: str) -> str:
    return next((category for pattern, category in _CATEGORY if pattern.search(name)), 'Entertainment')


class Fuse(Network):
    key = 'fuse'
    name = 'Fuse+'

    def _media(self, s) -> list[dict]:
        def fetch():
            ids = list(_KNOWN_IDS)
            r = s.get(_PAGE, headers={'User-Agent': UA})
            if r is not None and r.ok:
                found = list(dict.fromkeys(_PREVIEW_RE.findall(r.text)))
                if found:
                    ids = found + [i for i in ids if i not in found]
            out = []
            for mid in ids:
                m = s.get(_MEDIA.format(mid), headers={'User-Agent': UA})
                if m is None or not m.ok:
                    continue
                for item in (m.json() or {}).get('playlist') or []:
                    if str(item.get('livestream')).lower() == 'true':
                        out.append(item)
            return out
        return s.memo(('fuse', 'media'), fetch)

    def channels(self, s):
        out = []
        for item in self._media(s):
            src = next((x.get('file') for x in item.get('sources') or [] if '.m3u8' in (x.get('file') or '')), None)
            name = (item.get('title') or '').strip()
            if not src or not name:
                continue
            desc = (item.get('description') or '').strip() or None
            out.append(NetChannel(
                item['mediaid'], name, _strip_macros(src),
                logo=item.get('image'),
                category=_category(name),
                language=infer_language(name, desc),
                description=desc,
            ))
        if not out:
            logger.warning('[free_networks] Fuse+: no live channels found')
        return out

    def programs(self, s, channels):
        epg = {item['mediaid']: item.get('xml-epg-url') for item in self._media(s)}
        out = []
        for ch in channels:
            url = epg.get(ch.id)
            if not url:
                continue
            r = s.get(url, headers={'User-Agent': UA})
            if r is None or not r.ok:
                logger.warning('[free_networks] Fuse+ %s: no guide', ch.name)
                continue
            out.extend(xmltv_programs(ch.id, r.content))
        return out
