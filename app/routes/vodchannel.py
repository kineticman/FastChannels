"""VOD-to-live channel endpoint.

Serves a rolling, never-ending HLS "live" manifest that is stitched together from
an ordered list of VOD episodes (clear HLS, static segment permalinks).  No
decode/encode happens here -- we only assemble a media playlist that chains each
episode's existing segment URLs with EXT-X-DISCONTINUITY between them and slides a
small window forward against wall-clock time, looping forever.

A channel is defined by a JSON file in VODCHANNEL_DIR (default /data/vodchannels):

    {
      "name": "My VOD Channel",
      "number": "19001",
      "logo": "https://...",
      "description": "Around-the-clock VOD, stitched into a live channel",
      "rung": "1280x720",          # optional; HLS variant RESOLUTION to pin
      "segments_per_episode": null, # optional int cap per episode (shorter loops); null = full episode
      "anchor": 1735689600,         # optional fixed epoch so the timeline is stable
      "episodes": [
        {"title": "...", "master_url": "https://.../media.m3u8", "duration": 1967},
        ...
      ]
    }

Routes:
  GET /vodchannel/<channel>.m3u8   -> the rolling live media playlist
  GET /vodchannel/<channel>.m3u    -> a Channels-DVR custom-channel M3U (one entry)
"""
from __future__ import annotations

import bisect
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urljoin

import requests
from flask import Blueprint, Response, abort, request

logger = logging.getLogger(__name__)
vodchannel_bp = Blueprint('vodchannel', __name__)

CONFIG_DIR = os.environ.get('VODCHANNEL_DIR', '/data/vodchannels')
_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36'
_WINDOW = 8                 # segments listed in the live window
_TIMELINE_TTL = 6 * 3600    # re-parse episode playlists at most this often
_DEFAULT_ANCHOR = 1735689600  # 2025-01-01T00:00:00Z -- stable timeline origin

_CACHE: dict[str, dict] = {}   # channel -> built timeline
_LAST_EP: dict[str, int] = {}  # channel -> last-served episode ordinal (per worker; for transition logs)
_LOCK = threading.Lock()

_KEY_URI_RE = re.compile(r'URI="([^"]*)"')
_KEY_SENTINEL = object()       # "no key emitted yet" marker for the window builder


def _absolutize_key(line: str, base: str) -> str | None:
    """Rewrite an #EXT-X-KEY line's URI to absolute. Returns None for METHOD=NONE."""
    if 'METHOD=NONE' in line:
        return None
    m = _KEY_URI_RE.search(line)
    if not m:
        return line
    return line[:m.start(1)] + urljoin(base, m.group(1)) + line[m.end(1):]


def _fetch(url: str, timeout: int = 20) -> str:
    r = requests.get(url, headers={'User-Agent': _UA}, timeout=timeout)
    r.raise_for_status()
    return r.text


def _pick_media_playlist(master_url: str, rung: str | None) -> str:
    """Return the absolute URL of the chosen variant media playlist.

    Pins a single RESOLUTION rung so every episode's segments share one codec
    profile -- that is what keeps the EXT-X-DISCONTINUITY seams clean.
    """
    text = _fetch(master_url)
    lines = text.splitlines()
    chosen = None
    if rung:
        for i, ln in enumerate(lines):
            if ln.startswith('#EXT-X-STREAM-INF') and rung in ln:
                chosen = lines[i + 1].strip()
                break
    if not chosen:
        for i, ln in enumerate(lines):
            if ln.startswith('#EXT-X-STREAM-INF'):
                chosen = lines[i + 1].strip()
                break
    if not chosen:
        # master_url may itself already be a media playlist
        return master_url
    return urljoin(master_url, chosen)


def _episode_segments(master_url: str, rung: str | None) -> list[tuple[str, float]]:
    media_url = _pick_media_playlist(master_url, rung)
    text = _fetch(media_url)
    # Channels DVR remuxes with `-f mpegts`, so a channel must be single-container
    # MPEG-TS.  Some VOD titles ship fragmented-MP4 (EXT-X-MAP + .mp4/.m4s
    # segments); mixing those into the stream kills the remux.  Reject here so the
    # episode is skipped rather than dead-streaming the channel.
    if '#EXT-X-MAP' in text:
        raise ValueError('fMP4 rendition (EXT-X-MAP present) — not MPEG-TS')
    # AES-128 clear-key (fetchable key, e.g. Pluto VOD) is fine and passed through.
    # SAMPLE-AES is real DRM (FairPlay/Widevine) — reject.
    if 'SAMPLE-AES' in text:
        raise ValueError('SAMPLE-AES encryption (DRM) — not supported')
    # (url, duration, active EXT-X-KEY line or None for clear)
    segs: list[tuple[str, float, str | None]] = []
    dur = 6.0
    cur_key: str | None = None
    for ln in text.splitlines():
        if ln.startswith('#EXT-X-KEY'):
            cur_key = _absolutize_key(ln, media_url)
        elif ln.startswith('#EXTINF'):
            try:
                dur = float(ln.split(':', 1)[1].split(',', 1)[0])
            except (ValueError, IndexError):
                dur = 6.0
        elif ln and not ln.startswith('#'):
            segs.append((urljoin(media_url, ln.strip()), dur, cur_key))
    return segs


def _config_path(channel: str) -> str:
    return os.path.join(CONFIG_DIR, channel + '.json')


def _build_timeline(channel: str) -> dict:
    path = _config_path(channel)
    if not os.path.isfile(path):
        abort(404)
    mtime = os.path.getmtime(path)
    with open(path, encoding='utf-8') as fh:
        cfg = json.load(fh)

    rung = cfg.get('rung')
    cap = cfg.get('segments_per_episode')
    segments: list[tuple[str, float, str | None]] = []
    ep_starts: list[int] = []   # in-loop indices that begin an episode (a seam)
    titles: list[str] = []      # parallel to ep_starts
    for ep in cfg.get('episodes', []):
        url = ep.get('master_url')
        if not url:
            continue
        try:
            segs = _episode_segments(url, rung)
        except Exception as exc:  # noqa: BLE001 -- skip a dead episode, keep the channel
            logger.warning('[vodchannel %s] episode fetch failed (%s): %s', channel, url, exc)
            continue
        if cap:
            segs = segs[:int(cap)]
        if not segs:
            continue
        ep_starts.append(len(segments))
        titles.append(ep.get('title') or f'episode {len(titles) + 1}')
        segments.extend(segs)

    cum = [0.0]
    for _, d, _k in segments:
        cum.append(cum[-1] + d)
    total = cum[-1]
    max_seg = max((d for _, d, _k in segments), default=6.0)

    logger.info('[vodchannel %s] timeline built: %d episodes, %d segments, loop=%.0fs (%.1f min)',
                channel, len(titles), len(segments), total, total / 60.0)

    return {
        'cfg': cfg,
        'segments': segments,
        'ep_starts': ep_starts,       # sorted ascending (0 is first)
        'titles': titles,             # parallel to ep_starts
        'cum': cum,
        'total': total,
        'target': int(max_seg) + 1,
        'anchor': int(cfg.get('anchor') or _DEFAULT_ANCHOR),
        'built': time.time(),
        'mtime': mtime,
    }


def _timeline(channel: str) -> dict:
    with _LOCK:
        tl = _CACHE.get(channel)
        stale = tl is None or (time.time() - tl['built']) > _TIMELINE_TTL
        if not stale:
            # rebuild immediately if the config file was edited on disk
            try:
                if os.path.getmtime(_config_path(channel)) != tl['mtime']:
                    stale = True
            except OSError:
                pass
        if stale:
            tl = _build_timeline(channel)
            _CACHE[channel] = tl
            _LAST_EP.pop(channel, None)
        return tl


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.') \
        + f'{int((ts % 1) * 1000):03d}Z'


@vodchannel_bp.route('/vodchannel/<channel>.m3u8')
def manifest(channel: str):
    tl = _timeline(channel)
    segs = tl['segments']
    n = len(segs)
    if n == 0 or tl['total'] <= 0:
        abort(503)

    cum = tl['cum']
    total = tl['total']
    anchor = tl['anchor']
    ep_starts = tl['ep_starts']
    disc_per_loop = len(ep_starts) or 1

    now = time.time()
    elapsed = now - anchor
    loops = int(elapsed // total)
    in_loop = elapsed - loops * total
    cur = bisect.bisect_right(cum, in_loop) - 1
    cur = max(0, min(cur, n - 1))

    global_index = loops * n + cur
    disc_seq = loops * disc_per_loop + bisect.bisect_right(ep_starts, cur)
    seg_start_wall = now - (in_loop - cum[cur])

    # --- watch logging: current episode + transitions across the seam ---
    titles = tl['titles']
    ep_i = bisect.bisect_right(ep_starts, cur) - 1
    ep_i = max(0, min(ep_i, len(titles) - 1))
    ep_offset = in_loop - cum[ep_starts[ep_i]]
    if _LAST_EP.get(channel) != ep_i:
        _LAST_EP[channel] = ep_i
        logger.info("[vodchannel %s] >> now airing %d/%d '%s'  (loop %d, %.0fs into loop)",
                    channel, ep_i + 1, len(titles), titles[ep_i], loops, in_loop)
    logger.debug('[vodchannel %s] req: ep %d/%d +%0.0fs  media-seq=%d disc-seq=%d  window=%d seg',
                 channel, ep_i + 1, len(titles), ep_offset, global_index, disc_seq, _WINDOW)

    out = [
        '#EXTM3U',
        '#EXT-X-VERSION:3',
        f'#EXT-X-TARGETDURATION:{tl["target"]}',
        f'#EXT-X-MEDIA-SEQUENCE:{global_index}',
        f'#EXT-X-DISCONTINUITY-SEQUENCE:{disc_seq}',
    ]
    last_key = _KEY_SENTINEL
    for k in range(_WINDOW):
        gi = global_index + k
        real = gi % n
        url, dur, key = segs[real]
        if k > 0 and real in ep_starts:   # a seam inside the window (incl. loop wrap at real==0)
            out.append('#EXT-X-DISCONTINUITY')
        if key != last_key:               # emit AES-128 key changes (per-episode) + turn-offs
            if key is not None:
                out.append(key)
            elif last_key is not _KEY_SENTINEL:
                out.append('#EXT-X-KEY:METHOD=NONE')
            last_key = key
        if k == 0:
            out.append(f'#EXT-X-PROGRAM-DATE-TIME:{_iso(seg_start_wall)}')
        out.append(f'#EXTINF:{dur:.3f},')
        out.append(url)

    body = '\n'.join(out) + '\n'
    return Response(body, mimetype='application/vnd.apple.mpegurl', headers={'Cache-Control': 'no-cache'})


@vodchannel_bp.route('/vodchannel/<channel>.m3u')
def custom_channel_m3u(channel: str):
    """A ready-to-add Channels-DVR custom-channel playlist (single channel)."""
    tl = _timeline(channel)
    cfg = tl['cfg']
    base = request.host_url.rstrip('/')
    stream = f'{base}/vodchannel/{channel}.m3u8'
    cid = f'fc-vod-{channel}'
    attrs = [
        f'channel-id="{cid}"',
        f'channel-number="{cfg.get("number", "")}"',
        f'tvg-name="{cfg.get("name", channel)}"',
    ]
    if cfg.get('logo'):
        attrs.append(f'tvg-logo="{cfg["logo"]}"')
    attrs.append(f'tvc-guide-title="{cfg.get("name", channel)}"')
    if cfg.get('description'):
        attrs.append(f'tvc-guide-description="{cfg["description"]}"')
    attrs.append('tvc-guide-placeholders="3600"')
    attrs.append('tvc-stream-vcodec="h264"')
    attrs.append('tvc-stream-acodec="aac"')
    body = '#EXTM3U\n' + f'#EXTINF:-1 {" ".join(attrs)},{cfg.get("name", channel)}\n' + stream + '\n'
    return Response(body, mimetype='application/vnd.apple.mpegurl')
