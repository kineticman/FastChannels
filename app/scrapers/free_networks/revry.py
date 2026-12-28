"""Revry (revry.com/tvguide): Revry's two free LGBTQ+ channels, Revry and
Revry LatinX. No sign-up.

The site is a 24i "Backstage" app. backstage-api.com answers any call that
carries the site's X-Service-ID and X-Application-ID (the same in every
capture) with any X-Device-ID:
- media/channels lists the channels, media/channels/<id>/editions the edition
  id that media/channels/<id>/stream needs. The stream answer wraps the real
  URL in an ad-parameter composer (formula=<url>?ads.x={{MACRO}}...); the bare
  Frequency URL inside it plays, clear HLS up to 1080p.
- epg?from=&to=&channels= is the guide, epoch seconds, about 5 days.
Checked 2026-12-28.
"""
from __future__ import annotations

import time
from urllib.parse import parse_qs, urlsplit

from ._common import Network, NetChannel, from_epoch, logger, program

_API = 'https://backstage-api.com/'
_HEADERS = {
    'X-Service-ID': '0f7df5f0-d19e-11ef-8f78-d97d2702e67c',
    'X-Application-ID': '86ec0a90-d345-11ef-b549-c3f611f19132',
    'X-Device-ID': '5c0c9d0e-6f0b-4b57-9a35-3d1f6a1f7c10',
    'X-Device-Type': 'web',
    'Origin': 'https://www.revry.com',
    'Referer': 'https://www.revry.com/',
}
_GUIDE_DAYS = 5


def _image(images: dict | None, *kinds: str, width: int) -> str | None:
    for kind in kinds:
        sizes = [i for i in (images or {}).get(kind) or [] if i.get('url')]
        if sizes:
            return min(sizes, key=lambda i: abs(((i.get('size') or {}).get('width') or 0) - width))['url']
    return None


class Revry(Network):
    key = 'revry'
    name = 'Revry'

    def _get(self, s, path: str, **params):
        r = s.get(_API + path, params=params, headers=_HEADERS)
        return r.json() if r is not None and r.ok else None

    def _stream(self, s, channel_id: str) -> str | None:
        edition = next((e['id'] for e in self._get(s, f'media/channels/{channel_id}/editions') or []
                        if e.get('id') and e.get('isLiveStream')), None)
        if not edition:
            return None
        data = self._get(s, f'media/channels/{channel_id}/stream', editionId=edition, type='hls', drm='unencrypted')
        url = (data or {}).get('urlSrc') or ''
        formula = parse_qs(urlsplit(url).query).get('formula')
        url = (formula[0] if formula else url).split('?', 1)[0]
        return url if url.endswith('.m3u8') else None

    def channels(self, s):
        out = []
        for ch in (self._get(s, 'media/channels') or {}).get('items') or []:
            cid, name = str(ch.get('id') or ''), (ch.get('label') or '').strip()
            if not cid or not name or ch.get('isHidden'):
                continue
            stream = self._stream(s, cid)
            if not stream:
                logger.warning('[free_networks] Revry %s: no stream', name)
                continue
            latin = 'latin' in name.lower()
            out.append(NetChannel(cid, name, stream, logo=_image(ch.get('images'), 'logo', 'still', width=512),
                                  category='Latino' if latin else 'Entertainment', language='es' if latin else 'en',
                                  description=ch.get('description')))
        return out

    def programs(self, s, channels):
        if not channels:
            return []
        now = int(time.time())
        data = self._get(s, 'epg', **{'from': now - 3600, 'to': now + _GUIDE_DAYS * 86400,
                                      'channels': ','.join(c.id for c in channels)})
        if data is None:
            return None
        out = []
        for ch in channels:
            for b in data.get(ch.id) or []:
                p = program(ch.id, b.get('label'), from_epoch(b.get('startsAt')), from_epoch(b.get('endsAt')),
                            description=b.get('description'),
                            poster_url=_image(b.get('images'), 'still', 'background', width=640))
                if p:
                    out.append(p)
        return out
