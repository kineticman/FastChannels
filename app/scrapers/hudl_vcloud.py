"""Hudl vCloud (formerly BlueFrame) live broadcasts, shared by the sources
that carry them: NSN, NCAA's Hudl-hosted games and Free Events' Hudl
conferences.

A broadcast's VMAP (vcloud.hudl.com/api/broadcast/vmap/<id>) names its live
stream as <Content type="live" streaming="true">, a clear HLS master on
vcloud.hudl.com; no sign-in. That master has no CORS header, so the play
route relays it for browsers (routes/play.py hudl_master_response).

The public broadcast list, vcloud.hudl.com/api/viewer/broadcast, takes a
comma-separated site_id and returns each broadcast's site, shared_sites,
date (ISO), status, require_login ("no" | "ppv" | ...) and access_pass_ids.
"""
from __future__ import annotations

import xml.etree.ElementTree as ET

from .base import StreamDeadError

VMAP = 'https://vcloud.hudl.com/api/broadcast/vmap/{}'
EMBED = 'https://vcloud.hudl.com/broadcast/embed/{}'
BROADCASTS = 'https://vcloud.hudl.com/api/viewer/broadcast'
UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/140.0 Safari/537.36')
_ENDED = ('archived', 'finished', 'unavailable')


def is_free(b: dict) -> bool:
    """Free to watch with no sign-in, published and available. A pay-per-view
    broadcast (require_login "ppv") still gets a stream URL from its VMAP,
    so sources must not list or play one."""
    return (str(b.get('require_login') or '').lower() == 'no'
            and b.get('available') is not False and not b.get('hidden'))


def live_url(session, broadcast_id: str, label: str, *, status: str | None = None,
             not_live: type[Exception] = RuntimeError) -> str:
    """The live HLS master for a broadcast.

    Raises StreamDeadError once the broadcast has ended, else not_live
    (RuntimeError by default) while it has no live stream yet. status, when
    the caller already has the broadcast record, wins over the VMAP's own.
    """
    r = session.get(VMAP.format(broadcast_id), timeout=20,
                    headers={'User-Agent': UA, 'Referer': EMBED.format(broadcast_id)})
    r.raise_for_status()
    try:
        root = ET.fromstring(r.text)
    except ET.ParseError as exc:
        raise RuntimeError(f'{label}: unreadable Hudl player config ({exc})') from exc
    for content in root.iter('Content'):
        url = (content.text or '').strip()
        if content.get('type') == 'live' and content.get('streaming') == 'true' and '.m3u8' in url:
            return url
    if not status:
        b = root.find('.//Broadcast')
        status = b.get('status') if b is not None else None
    status = status or 'Upcoming'
    if status.lower() in _ENDED:
        raise StreamDeadError(f'{label}: broadcast has ended ({status})')
    raise not_live(f'{label}: no live stream yet ({status})')
