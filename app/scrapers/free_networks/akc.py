"""AKC.tv, the American Kennel Club's free channels (akc.tv).

The site's API (B Live) lists each channel's stream, a fixed clear 1080p HLS
URL; no sign-in. Its broadcast ids are the numbers in those URLs. Other ids
are event rings and old show loops, not 24/7 channels. Checked 2026-12-31.
Puppies 24/7 (140) is left out: the API still lists it, but its playlist has
been stuck on the same segments since 2025-12-12.

Guide: get-skej-data, about 40 hours. Entries have Eastern clock times only
("8:22am"), in order from the one on now. The main channel's are 3-hour "AKCtv"
blocks. Meet the Breeds lists a breed video every ~2 minutes, so they are
grouped into half hours that name the breeds.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from ..base import ProgramData
from ._common import ET, UA, Network, NetChannel, clean, logger, program

_STREAM = 'https://install.akctvcontrol.com/speed/broadcast/{}/desktop-playlist.m3u8'
_GUIDE = ('https://api.akctvcontrol.com/b-tv-api/get-skej-data/campaign_id/2061/broadcast_id/{}'
          '/custom-feed-title/Schedule/feed-type/epg/hours/72')
_ART = 'https://web.akctvcontrol.com/tv/2061/24/'

_MAIN, _BREEDS = '138', '139'
_BLOCK = timedelta(minutes=30)


class AKC(Network):
    key = 'akc'
    name = 'AKC.tv'

    def channels(self, s):
        return [
            NetChannel(_MAIN, 'AKC.tv', _STREAM.format(_MAIN),
                       logo=_ART + '1042_poster_thumb_akctv-liveposter205047.jpeg', category='Nature',
                       description='The American Kennel Club\'s channel for dog lovers: shows, sports, '
                                   'training and breeds.'),
            NetChannel(_BREEDS, 'AKC.tv Meet the Breeds', _STREAM.format(_BREEDS),
                       logo=_ART + '4111_poster_thumb_the-meet-the-breeds-channelposter486603.jpeg', category='Nature',
                       description='Nonstop short films about every dog breed.'),
        ]

    def programs(self, s, channels):
        out: list[ProgramData] = []
        failed = False
        for ch in channels:
            r = s.get(_GUIDE.format(ch.id), headers={'User-Agent': UA})
            entries = (r.json() or {}).get('entry') if r is not None and r.ok else None
            if not entries:
                logger.warning('[free_networks] AKC.tv: no guide for %s, keeping the stored one', ch.name)
                failed = True
                continue
            rows = _timed(entries, datetime.now(ET))
            out += _breed_blocks(rows) if ch.id == _BREEDS else [
                p for start, end, e in rows
                if (p := program(ch.id, e.get('title'), start, end, description=e.get('summary'), poster_url=_image(e)))]
        return None if failed and not out else out


def _timed(entries: list[dict], now: datetime) -> list[tuple[datetime, datetime, dict]]:
    """(start, end, entry) with the dates filled in: the first entry is on now,
    and a clock time earlier than the one before it is the next day."""
    def clock(val, after: datetime) -> datetime:
        t = datetime.strptime(val.upper(), '%I:%M%p').time()
        dt = datetime.combine(after.date(), t, ET)
        return dt if dt >= after else datetime.combine(after.date() + timedelta(days=1), t, ET)

    out = []
    prev = None
    for e in entries:
        ext = e.get('extensions') or {}
        try:
            if prev is None:
                # A few minutes' slack in case the next entry is already first.
                start = clock(ext['readable_start_time'], now - timedelta(days=1) + timedelta(minutes=10))
            else:
                start = clock(ext['readable_start_time'], prev)
            end = clock(ext['readable_end_time'], start)
        except (KeyError, AttributeError, ValueError):
            continue
        prev = start
        out.append((start, end, e))
    return out


def _breed_blocks(rows: list[tuple[datetime, datetime, dict]]) -> list[ProgramData]:
    blocks: dict[datetime, list] = {}
    for start, end, e in rows:
        slot = start.replace(minute=start.minute // 30 * 30)
        blocks.setdefault(slot, []).append((end, e))
    out = []
    for slot, items in blocks.items():
        breeds = list(dict.fromkeys(
            b for _, e in items if (b := (clean(e.get('title')) or '').removesuffix(' - AKC Meet the Breeds'))))
        # The listing stops partway through its last block; don't run past it.
        end = min(slot + _BLOCK, items[-1][0]) if slot == max(blocks) else slot + _BLOCK
        p = program(_BREEDS, 'Meet the Breeds', slot, end, description=', '.join(breeds) or None,
                    poster_url=next((i for _, e in items if (i := _image(e))), None))
        if p:
            out.append(p)
    return out


def _image(entry: dict) -> str | None:
    for group in entry.get('media_group') or []:
        for item in group.get('media_item') or []:
            if item.get('src'):
                return item['src']
    return None
