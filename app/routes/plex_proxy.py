"""Plex playlist proxy: keeps strict FFmpeg playing through ad breaks.

At a commercial break Plex's playlists name MediaTailor segment URLs that have
no file extension. FFmpeg's HLS demuxer (extension_picky, on by default in
recent releases) rejects the whole playlist ("is not in
allowed_segment_extensions"), fails the reload and ends the stream with exit
code 0. So the master and variant playlists come through here and those URLs
get a harmless query parameter ending in .ts. Segments still load straight from
the CDNs.

Since 2026-12-08 Plex serves playlists and wraps some segments on
epg.provider.plex.tv, which 403s Go's User-Agent (Channels DVR). Playlists are
fetched here with our own browser UA, and wrapped segments are unwrapped to
their CDN target.

The upstream playlist URLs carry the Plex token, so they are held in Redis under
a hash rather than put in our own URLs (which land in the access log).

Plex rate-limits per anonymous token (Retry-After: 60). A reload answered 401,
403 or 429 used to go straight back to the player, which retried a few times
and gave up ("tuner lost", forum #4427). Each stored playlist now remembers its
channel and, for a variant, its BANDWIDTH, so such a reload switches the shared
playback identity, re-resolves the channel and carries on with the matching
variant of the new master under the same address.

The new identity is a new ad-insertion session whose EXT-X-MEDIA-SEQUENCE
numbering differs from the old one, often by about 30 lower. Channels DVR
treats a lower sequence as a reset ("Playlist reset to a lower sequence") and
restarts the recording (forum #4468). So each address keeps its own sequence
going up: a new session is lined up with the old one by the origin segment
each URL names, or failing that joined at its live edge, and EXT-X-DISCONTINUITY
marks the join.
"""
import hashlib
import json
import logging
import re
import time
from urllib.parse import parse_qs, urljoin, urlsplit

import redis as _redis
import requests as _requests
from flask import Blueprint, Response, abort, current_app, request

from ..hls import rewrite_playlist
from ..scrapers.plex import PlexScraper, _UA as _PLEX_UA, token_from_url
from ..watching import note_watching

logger = logging.getLogger(__name__)
plex_proxy_bp = Blueprint('plex_proxy', __name__)

_HTTP = _requests.Session()
_REDIS = None
_KEY_PREFIX = 'plex:playlist:'
_TTL = 6 * 3600        # renewed on every reload, so it outlasts any one session
_MEDIA_EXTENSIONS = ('.ts', '.aac', '.m4s', '.mp4', '.vtt')
_REFRESH_LOCK_PREFIX = 'plex:playlist-refresh:'
# After a refresh fails, that playlist's reloads skip it for this long, so a
# block that a new identity doesn't lift costs one Plex request per reload, not four.
_REFRESH_BACKOFF_PREFIX = 'plex:playlist-refresh-failed:'
_REFRESH_BACKOFF = 30
_TOKEN_REFUSED = (401, 403, 429)
_BANDWIDTH_RE = re.compile(r'[:,]BANDWIDTH=(\d+)')
# Per address: the sequence numbering served so far (see _continue_sequence).
_SEQ_PREFIX = 'plex:playlist-seq:'
_SEQ_IDS_KEPT = 16
_MEDIA_SEQUENCE_RE = re.compile(r'^#EXT-X-MEDIA-SEQUENCE:\s*(\d+)')
# Tags that belong to the segment after them, not to the playlist header.
_SEGMENT_TAGS = ('#EXTINF', '#EXT-X-DISCONTINUITY', '#EXT-X-PROGRAM-DATE-TIME', '#EXT-X-KEY',
                 '#EXT-X-MAP', '#EXT-X-BYTERANGE', '#EXT-X-CUE', '#EXT-X-DATERANGE',
                 '#EXT-X-GAP', '#EXT-X-SCTE35', '#EXT-OATCLS')


def _redis_client():
    global _REDIS
    if _REDIS is None:
        _REDIS = _redis.from_url(current_app.config['REDIS_URL'], decode_responses=True,
                                 socket_timeout=2, socket_connect_timeout=2)
    return _REDIS


def playlist_url(url: str, *, channel: str | None = None, bandwidth: int | None = None) -> str | None:
    """Our address for an upstream playlist, or None if it can't be stored.

    channel   — the channel's stored stream_url (plex://<id>), so a refused
                reload can re-resolve it.
    bandwidth — for a variant, its BANDWIDTH in the master, to find the same
                variant in a new master."""
    key = hashlib.sha256(url.encode()).hexdigest()[:32]
    if not _store(key, {'u': url, 'c': channel, 'b': bandwidth}):
        return None
    return f"{request.host_url.rstrip('/')}/play/plex/playlist/{key}.m3u8"


def _store(key: str, entry: dict) -> bool:
    try:
        _redis_client().set(_KEY_PREFIX + key, json.dumps(entry), ex=_TTL)
        return True
    except Exception as e:
        logger.warning('[plex-proxy] could not store playlist URL: %s', type(e).__name__)
        return False


def _load(key: str) -> dict | None:
    """The stored entry; a plain URL is the format from before 2026-12-16."""
    raw = _redis_client().get(_KEY_PREFIX + key)
    if not raw:
        return None
    if raw.startswith('{'):
        try:
            entry = json.loads(raw)
            if isinstance(entry, dict) and entry.get('u'):
                return entry
        except ValueError:
            pass
        return None
    return {'u': raw, 'c': None, 'b': None}


def add_segment_extension(url: str) -> str:
    # A URL whose path already names a media file is left alone: signed CDN URLs
    # (NFL Channel, forum #4385) answer 403 if anything follows the signature.
    if urlsplit(url).path.lower().endswith(_MEDIA_EXTENSIONS):
        return url
    # For the rest, FFmpeg needs the URL itself to end in a known extension.
    return f"{url}{'&' if '?' in url else '?'}fc_ext=.ts"


def unwrap_plex_segment(url: str) -> str:
    """epg.provider.plex.tv/library/parts/<id>/segment?url=<cdn> only 302s to
    <cdn>, but it 403s Go's User-Agent, which is what Channels DVR sends. Hand
    out the redirect target directly."""
    parts = urlsplit(url)
    if parts.hostname != 'epg.provider.plex.tv' or not parts.path.endswith('/segment'):
        return url
    target = parse_qs(parts.query).get('url', [''])[0]
    return target if target.startswith('https://') else url


def _rewrite(text: str, base_url: str, channel: str | None = None) -> str:
    # In a master only the video/audio playlists come through us; subtitle
    # playlists stay direct (their segments are not MPEG-TS).
    proxied: dict[str, int] = {}
    lines = [line.strip() for line in text.splitlines()]
    for previous, line in zip(lines, lines[1:]):
        if previous.startswith('#EXT-X-STREAM-INF') and line and not line.startswith('#'):
            m = _BANDWIDTH_RE.search(previous)
            # 0, not None, without a BANDWIDTH: None marks the master in _refresh.
            proxied[urljoin(base_url, line)] = int(m.group(1)) if m else 0

    def mapper(url: str, kind: str) -> str:
        if kind == 'segment':
            return add_segment_extension(unwrap_plex_segment(url))
        if kind == 'playlist' and url in proxied:
            return playlist_url(url, channel=channel, bandwidth=proxied[url]) or url
        return url

    return rewrite_playlist(text, base_url, mapper)


def _pick_variant(master_text: str, master_url: str, bandwidth: int | None) -> str | None:
    """The variant URL in a master matching bandwidth: the exact BANDWIDTH, else
    the nearest one."""
    variants = []
    lines = [line.strip() for line in master_text.splitlines()]
    for previous, line in zip(lines, lines[1:]):
        if previous.startswith('#EXT-X-STREAM-INF') and line and not line.startswith('#'):
            m = _BANDWIDTH_RE.search(previous)
            variants.append((int(m.group(1)) if m else 0, urljoin(master_url, line)))
    if not variants:
        return None
    if bandwidth is None:
        return max(variants)[1]
    return min(variants, key=lambda v: abs(v[0] - bandwidth))[1]


def _segment_identity(uri: str, base_url: str) -> str:
    """What a segment URL shows, the same in every session: Amagi beacon URLs
    name the origin segment in redirect_url; otherwise the path."""
    parts = urlsplit(unwrap_plex_segment(urljoin(base_url, uri)))
    origin = parse_qs(parts.query).get('redirect_url', [''])[0]
    if origin:
        return urlsplit(origin).path
    return parts.path


def _is_segment_tag(line: str) -> bool:
    return line.startswith(_SEGMENT_TAGS) and not line.startswith('#EXT-X-DISCONTINUITY-SEQUENCE')


def _continue_sequence(text: str, base_url: str, state: dict | None,
                       src: str | None = None) -> tuple[str, dict | None]:
    """Keep EXT-X-MEDIA-SEQUENCE going up across playback-identity switches.

    base_url resolves the segment URIs; src (default base_url) names the
    upstream session. state is what the last reload of this address left: src,
    off (added to upstream sequence numbers), ms (the MEDIA-SEQUENCE served),
    last (the newest sequence served), ids ([identity, sequence] of the newest
    segments) and disc (the sequence that starts a join, while in the window).

    A new src is lined up with the old one by segment identity: same origin
    segment, same number. With nothing in common the new live edge becomes
    last + 1. Either way segments numbered below the last MEDIA-SEQUENCE are
    dropped and the join is marked with EXT-X-DISCONTINUITY. Returns the
    playlist to serve and the new state (None for a master or unparsable text).
    """
    if '#EXT-X-STREAM-INF' in text or '#EXTINF' not in text:
        return text, state

    header: list[str] = []
    segments: list[tuple[list[str], str]] = []   # (tags, uri)
    tags: list[str] = []
    raw_ms = 0
    for line in (l.strip() for l in text.splitlines()):
        if not line:
            continue
        if not line.startswith('#'):
            segments.append((tags, line))
            tags = []
            continue
        m = _MEDIA_SEQUENCE_RE.match(line)
        if m:
            raw_ms = int(m.group(1))
            continue
        if _is_segment_tag(line) or segments or tags:
            # Once segments start every tag stays where it is; those after the
            # last segment (ENDLIST) end up in the trailer.
            tags.append(line)
        else:
            header.append(line)
    trailer = tags
    if not segments:
        return text, state

    ids = [_segment_identity(uri, base_url) for _, uri in segments]
    raw_last = raw_ms + len(segments) - 1
    state = dict(state or {})
    prev_last = state.get('last')
    off = state.get('off', 0)
    disc = state.get('disc')

    src = src or base_url
    if prev_last is not None and state.get('src') != src:
        known: dict[str, int] = {}
        for ident, seq in state.get('ids') or []:
            known[ident] = seq
        matched = None
        for i in range(len(segments) - 1, -1, -1):
            if ids[i] in known and ids.count(ids[i]) == 1:
                matched = known[ids[i]] - (raw_ms + i)
                break
        if matched is not None and raw_last + matched >= state.get('ms', 0):
            off = matched
        else:
            off = prev_last + 1 - raw_last
        disc = prev_last + 1

    first_kept = 0
    floor = state.get('ms')
    if floor is not None:
        while first_kept < len(segments) - 1 and raw_ms + first_kept + off < floor:
            first_kept += 1
    if floor is not None and raw_ms + first_kept + off < floor:
        # Even the newest segment is older than what was served (upstream went
        # back within one session): renumber it to follow on.
        off = (prev_last if prev_last is not None else floor) + 1 - raw_last
        disc = off + raw_last
        first_kept = len(segments) - 1

    # A dropped KEY or MAP still applies to the segments after it.
    carried: dict[str, str] = {}
    for seg_tags, _ in segments[:first_kept]:
        for t in seg_tags:
            for name in ('#EXT-X-KEY', '#EXT-X-MAP'):
                if t.startswith(name):
                    carried[name] = t
    out = list(header)
    ms = raw_ms + first_kept + off
    out.append(f'#EXT-X-MEDIA-SEQUENCE:{ms}')
    for i in range(first_kept, len(segments)):
        seg_tags, uri = segments[i]
        seq = raw_ms + i + off
        seg_tags = list(seg_tags)
        if i == first_kept:
            for name, t in carried.items():
                if not any(x.startswith(name) for x in seg_tags):
                    seg_tags.insert(0, t)
        if seq == disc and '#EXT-X-DISCONTINUITY' not in seg_tags:
            seg_tags.insert(0, '#EXT-X-DISCONTINUITY')
        out.extend(seg_tags)
        out.append(uri)
    out.extend(trailer)

    newest = raw_last + off
    recent = [[ids[i], raw_ms + i + off] for i in range(first_kept, len(segments))
              if ids.count(ids[i]) == 1][-_SEQ_IDS_KEPT:]
    same_session = state.get('src') == src
    new_state = {
        # Reloads served from this upstream session and when it started: logged
        # when Plex refuses one (see _log_refusal).
        'n': (state.get('n') or 0) + 1 if same_session else 1,
        't0': state.get('t0') or time.time() if same_session else time.time(),
        'src': src,
        'off': off,
        'ms': ms,
        'last': max(newest, prev_last) if prev_last is not None else newest,
        'ids': recent,
        'disc': disc if disc is not None and disc >= ms else None,
    }
    return '\n'.join(out) + '\n', new_state


def _load_seq_state(key: str) -> dict | None:
    try:
        raw = _redis_client().get(_SEQ_PREFIX + key)
        return json.loads(raw) if raw else None
    except Exception:
        return None


def _log_refusal(key: str, r, channel: str | None) -> None:
    """What Plex said when it refused a reload, and how much this session had
    reloaded by then: which limit trips is still unknown (forum #4468). DEBUG:
    the INFO line from _refresh already says a refusal happened."""
    if not logger.isEnabledFor(logging.DEBUG):
        return
    state = _load_seq_state(key) or {}
    h = r.headers
    age = time.time() - state['t0'] if state.get('t0') else None
    logger.debug('[plex-proxy] %s refused reload: HTTP %s from %s; retry-after=%s '
                 'ratelimit limit=%s remaining=%s reset=%s; session %s reloads over %s',
                 (channel or '-')[-24:], r.status_code, urlsplit(r.url).hostname,
                 h.get('Retry-After', '-'), h.get('X-RateLimit-Limit', '-'),
                 h.get('X-RateLimit-Remaining', '-'), h.get('X-RateLimit-Reset', '-'),
                 state.get('n', '?'), f'{age / 60:.1f} min' if age is not None else '?')


def _store_seq_state(key: str, state: dict) -> None:
    try:
        _redis_client().set(_SEQ_PREFIX + key, json.dumps(state), ex=_TTL)
    except Exception as e:
        logger.warning('[plex-proxy] could not store sequence state: %s', type(e).__name__)


def _fetch(url: str, headers: dict, host: str):
    """GET with one retry. FFmpeg ends the stream on a single failed reload, and
    a dropped keep-alive connection or a passing 5xx usually clears at once."""
    r = None
    for attempt in (1, 2):
        try:
            r = _HTTP.get(url, headers=headers, timeout=(5, 10))
        except _requests.RequestException as e:
            # Requests exceptions can carry the tokened URL; log only the type.
            logger.warning('[plex-proxy] fetch failed (%s, attempt %d): %s', host, attempt, type(e).__name__)
            r = None
        else:
            if r.status_code < 500:
                break
    return r


def _refresh(key: str, entry: dict, status: int):
    """Re-resolve the entry's channel under a new playback identity and point
    the key at the matching playlist. Returns the new upstream response, or None.

    One request per key does this (a short Redis lock); a reload arriving
    meanwhile re-reads the key and uses whatever it holds by then."""
    channel = entry.get('c')
    if not channel or not channel.startswith('plex://'):
        return None
    client = _redis_client()
    lock = _REFRESH_LOCK_PREFIX + key
    try:
        if client.exists(_REFRESH_BACKOFF_PREFIX + key):
            return None
        have_lock = bool(client.set(lock, '1', nx=True, ex=15))
    except Exception:
        have_lock = False
    if not have_lock:
        return None
    ok = False
    try:
        from ..config_store import persist_source_config_updates
        from ..models import Source
        from ..models import Channel
        source = Source.query.filter_by(name='plex').first()
        if not source:
            return None
        row = Channel.query.filter_by(source_id=source.id, stream_url=channel).first()
        name = row.name if row else channel[len('plex://'):][-24:]
        scraper = PlexScraper(config=source.config or {})
        try:
            if not scraper.rotate_playback_identity(token_from_url(entry['u']),
                                                    reason=f'playlist reload HTTP {status}'):
                logger.warning('[plex-proxy] %s: reload answered HTTP %s and no usable playback identity',
                               name, status)
                return None
            master_url = scraper.resolve(channel)
        finally:
            if scraper._pending_config_updates:
                try:
                    persist_source_config_updates(source.id, scraper._pending_config_updates, wait=False)
                except Exception as e:
                    logger.warning('[plex-proxy] could not persist playback identity: %s', type(e).__name__)
        headers = {'User-Agent': _PLEX_UA}
        master = _fetch(master_url, headers, urlsplit(master_url).hostname)
        if master is None or master.status_code != 200:
            return None
        if entry.get('b') is None or '#EXT-X-STREAM-INF' not in master.text:
            # The stored playlist was the master itself (or Plex now answers
            # with a single media playlist): serve it as is.
            _store(key, dict(entry, u=master.url))
            ok = True
            logger.info('[plex-proxy] %s: reload answered HTTP %s; continued on playback identity %s',
                        name, status, scraper.playback_identity_label)
            return master
        new_url = _pick_variant(master.text, master.url, entry.get('b'))
        if not new_url:
            return None
        _store(key, dict(entry, u=new_url))
        r = _fetch(new_url, headers, urlsplit(new_url).hostname)
        ok = r is not None and r.status_code == 200
        if ok:
            logger.info('[plex-proxy] %s: reload answered HTTP %s; continued on playback identity %s',
                        name, status, scraper.playback_identity_label)
        return r
    except Exception as e:
        logger.warning('[plex-proxy] refresh after HTTP %s failed: %s', status, type(e).__name__)
        return None
    finally:
        try:
            if not ok:
                client.set(_REFRESH_BACKOFF_PREFIX + key, '1', ex=_REFRESH_BACKOFF)
            client.delete(lock)
        except Exception:
            pass


@plex_proxy_bp.route('/play/plex/playlist/<key>.m3u8')
def plex_playlist(key: str):
    try:
        entry = _load(key)
        if entry:
            _redis_client().expire(_KEY_PREFIX + key, _TTL)
    except Exception as e:
        logger.warning('[plex-proxy] could not read playlist URL: %s', type(e).__name__)
        abort(503)
    if not entry:
        abort(404)    # expired or restarted: the player tunes /play again

    # Always our browser UA, never the player's: epg.provider.plex.tv answers
    # Channels DVR's Go-http-client/1.1 with a 403.
    headers = {'User-Agent': _PLEX_UA}
    url = entry['u']
    host = urlsplit(url).hostname
    r = _fetch(url, headers, host)
    # The upstream URL this response belongs to: it changes only when a playback
    # identity switch points the address at a new session.
    src = url
    if r is not None and r.status_code in _TOKEN_REFUSED:
        # The refusal itself, then INFO from _refresh when it recovers or the
        # WARNING further down when it does not.
        try:
            _log_refusal(key, r, entry.get('c'))
        except Exception:
            pass
        refreshed = _refresh(key, entry, r.status_code)
        if refreshed is None:
            # Another reload may have refreshed this key already.
            try:
                latest = _load(key)
            except Exception:
                latest = None
            if latest and latest['u'] != url:
                refreshed = _fetch(latest['u'], headers, urlsplit(latest['u']).hostname)
                src = latest['u']
        else:
            try:
                src = (_load(key) or entry)['u']
            except Exception:
                src = refreshed.url
        if refreshed is not None:
            r = refreshed
    if r is None:
        abort(502)
    if r.status_code != 200:
        logger.warning('[plex-proxy] %s answered HTTP %s', urlsplit(r.url).hostname or host, r.status_code)
        abort(r.status_code if r.status_code >= 400 else 502)

    # Someone is watching Plex: the scheduler holds a due Plex scrape until this lapses.
    note_watching('plex', PlexScraper.hold_scrape_while_watching_minutes)
    text = r.text
    if '#EXT-X-STREAM-INF' not in text:
        before = _load_seq_state(key)
        text, after = _continue_sequence(text, r.url, before, src)
        if after is not None and after != before:
            if before and before.get('src') != after['src'] and before.get('last') is not None:
                logger.info('[plex-proxy] new session joined at sequence %s (offset %+d)',
                            after['disc'] if after['disc'] is not None else after['ms'], after['off'])
            _store_seq_state(key, after)
    return Response(_rewrite(text, r.url, entry.get('c')), mimetype='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-cache', 'Access-Control-Allow-Origin': '*'})
