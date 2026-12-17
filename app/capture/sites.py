"""Sites a capture tuner plays on the provider's own website (SITE_SOURCES), rather
than on our /watch page. Used by the capture daemon only; no Flask here.

YouTube TV: video is only available to YouTube's own web player, so a tuner signed
in by the user opens tv.youtube.com/watch/<id>. Channel list and guide come from the
same API the site's guide page calls, run inside that signed-in page, so there is no
token of ours to store and no screen scraping.

A channel's identity is its station id. The watch id changes with the broadcast, but
an older one redirects to the current broadcast, so the newest one seen is kept in
SITES_PATH and used to tune.
"""
from __future__ import annotations

import json
import threading
import time

from . import SITES_PATH, _read_json, _write_json

_lock = threading.Lock()

HOME_URLS = {'youtubetv': 'https://tv.youtube.com/'}
GUIDE_URLS = {'youtubetv': 'https://tv.youtube.com/live'}
SITE_NAMES = {'youtubetv': 'YouTube TV'}
SIGNED_OUT = 'signed out'


# ── what we know about a site ─────────────────────────────────────────────────

def _load(site: str) -> dict:
    return _read_json(SITES_PATH).get(site) or {}


def _update(site: str, change) -> None:
    with _lock:
        data = _read_json(SITES_PATH)
        entry = data.get(site) or {}
        change(entry)
        data[site] = entry
        _write_json(SITES_PATH, data)


def signed_in_tuners(site: str) -> set[int]:
    return set(_load(site).get('tuners') or [])


def set_signed_in(site: str, tuner: int, value: bool) -> None:
    def change(e):
        tuners = set(e.get('tuners') or [])
        tuners.add(tuner) if value else tuners.discard(tuner)
        e['tuners'] = sorted(tuners)
    _update(site, change)


def master(site: str) -> int | None:
    """The tuner the user signed in on. Every other tuner plays the site on a copy of
    its profile (daemon._clone_signin). Installs from before copying had no master:
    their lowest signed-in tuner is it."""
    e = _load(site)
    if isinstance(e.get('master'), int):
        return e['master']
    tuners = e.get('tuners') or []
    return min(tuners) if tuners else None


def set_master(site: str, tuner: int) -> None:
    """A new sign-in on this tuner. Other tuners' copies are of the old one: they
    drop out until they get a fresh copy."""
    def change(e):
        e['master'] = tuner
        e['tuners'] = [tuner]
    _update(site, change)


def sign_out_all(site: str) -> None:
    """The sign-in itself ended (signed out, or the master found itself signed out):
    every copy of it is gone with it."""
    def change(e):
        e['tuners'] = []
        e['master'] = None
    _update(site, change)


def watch_url(site: str, station: str) -> str | None:
    video = (_load(site).get('watch') or {}).get(station)
    return f'https://tv.youtube.com/watch/{video}' if video else None


def remember_guide(site: str, stations: list[dict]) -> None:
    """Keep each station's newest watch id. A station with nothing on right now has
    none, so its last known one stays."""
    now_ms = time.time() * 1000

    def change(e):
        watch = e.get('watch') or {}
        for st in stations:
            current = [a for a in st['airings'] if a.get('watch')]
            live = [a for a in current if a['start'] <= now_ms < a['end']]
            if current:
                watch[st['id']] = (live or current)[0]['watch']
        e['watch'] = watch
        e['checked_at'] = int(time.time())
    _update(site, change)


# ── scripts run in the page ───────────────────────────────────────────────────

# True once the site shows a signed-in page (not Google's sign-in, not the sales page).
SIGNED_IN_JS = {'youtubetv': """
(location.host === 'tv.youtube.com' && !location.pathname.startsWith('/welcome')
 && !!(window.ytcfg && ytcfg.get('LOGGED_IN')))
"""}

# Whether the guide call can run yet.
READY_JS = {'youtubetv': """
(location.host !== 'tv.youtube.com' ? (document.readyState === 'complete' ? 'elsewhere' : '')
 : location.pathname.startsWith('/welcome') ? 'signed out'
 : (window.ytcfg && ytcfg.get('INNERTUBE_API_KEY')) ? (ytcfg.get('LOGGED_IN') ? 'ready' : 'signed out') : '')
"""}

# {stations: [{id, name, logo, airings: [{start, end, title, description, image,
# info, watch}]}]} from the guide API, following its continuation pages (later pages
# carry rows by station id only, with more of the schedule).
GUIDE_JS = {'youtubetv': r"""
(async () => {
  const origin = location.origin;
  const sapisid = (document.cookie.match(/(?:^|; )SAPISID=([^;]+)/) || [])[1];
  if (!sapisid) return {error: 'signed out'};
  const call = async (body) => {
    const ts = Math.floor(Date.now() / 1000);
    const digest = await crypto.subtle.digest('SHA-1', new TextEncoder().encode(ts + ' ' + sapisid + ' ' + origin));
    const hash = [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, '0')).join('');
    const headers = {'Content-Type': 'application/json', 'Authorization': 'SAPISIDHASH ' + ts + '_' + hash,
                     'X-Origin': origin, 'X-Goog-AuthUser': String(ytcfg.get('SESSION_INDEX') || 0)};
    if (ytcfg.get('DELEGATED_SESSION_ID')) headers['X-Goog-PageId'] = ytcfg.get('DELEGATED_SESSION_ID');
    const r = await fetch('/youtubei/v1/browse?prettyPrint=false&key=' + ytcfg.get('INNERTUBE_API_KEY'),
      {method: 'POST', credentials: 'include', headers,
       body: JSON.stringify({context: ytcfg.get('INNERTUBE_CONTEXT'), ...body})});
    if (!r.ok) throw new Error('guide request failed: HTTP ' + r.status);
    return r.json();
  };
  const text = (o) => (o && (o.simpleText || (o.runs || []).map((x) => x.text).join(''))) || '';
  const image = (o) => {
    const t = o && o.thumbnails;
    if (!t || !t.length) return null;
    const url = t[t.length - 1].url;
    return url.startsWith('//') ? 'https:' + url : url;
  };
  // The line under an airing's title: "TV-G • S7 E109 • Dan Souza".
  const subline = (a) => (a.tertiaryContainer || []).flatMap((c) =>
    (c.unpluggedBadgedTextRenderer && c.unpluggedBadgedTextRenderer.items) || [])
    .map((i) => text(i.unpluggedTextRenderer && i.unpluggedTextRenderer.text))
    .filter(Boolean).join(' • ') || null;
  const stations = new Map();
  const station = (id) => {
    if (!stations.has(id)) stations.set(id, {id, name: '', logo: null, airings: new Map()});
    return stations.get(id);
  };
  let next = null;
  const walk = (o) => {
    if (!o || typeof o !== 'object') return;
    if (o.epgRowRenderer) {
      const row = o.epgRowRenderer;
      const info = row.station && row.station.epgStationRenderer;
      const id = (info && info.stationId) || row.stationId;
      if (!id) return;
      const s = station(id);
      if (info) {
        s.name = text(info.name) || (info.icon && info.icon.accessibility
          && info.icon.accessibility.accessibilityData.label) || s.name;
        s.logo = image(info.icon) || s.logo;
      }
      for (const item of row.airings || []) {
        const a = item.epgAiringRenderer;
        if (!a || !a.beginTimeMs || !a.endTimeMs || !text(a.title)) continue;
        const watch = a.navigationEndpoint && a.navigationEndpoint.watchEndpoint;
        const key = a.beginTimeMs + ' ' + text(a.title);
        const old = s.airings.get(key);
        s.airings.set(key, {start: Number(a.beginTimeMs), end: Number(a.endTimeMs), title: text(a.title),
          description: text(a.quaternaryText) || null, image: image(a.thumbnail),
          info: subline(a) || (old && old.info) || null,
          watch: (watch && watch.videoId) || (old && old.watch) || null});
      }
      return;
    }
    if (o.epgPaginationRenderer && o.epgPaginationRenderer.continuations) {
      const c = o.epgPaginationRenderer.continuations[0];
      next = (c && c.nextContinuationData && c.nextContinuationData.continuation) || next;
    }
    Object.values(o).forEach(walk);
  };
  // What is on now (this call has the current airing and its watch id) ...
  walk(await call({browseId: 'FEunplugged_epg'}));
  // ... then the longer schedule, as the site's own guide asks for it.
  next = null;
  const half = 30 * 60 * 1000;
  walk(await call({browseId: 'FEunplugged_epg', unpluggedBrowseOptions: {epgOptions: {
    maxAiringsPerStation: 18, initialEpgFetchStartTimeMs: String(Math.floor(Date.now() / half) * half),
    initialEpgFetchDurationMs: 12978000, paginationDurationMs: 7194000, maxDurationMs: '604800000'}}}));
  const seen = new Set();
  for (let page = 0; next && !seen.has(next) && page < 12; page++) {
    const token = next;
    seen.add(token);
    walk(await call({continuation: token}));
  }
  return {stations: [...stations.values()].filter((s) => s.name)
    .map((s) => ({...s, airings: [...s.airings.values()]}))};
})()
"""}


# Change channel inside the page that is already loaded, as clicking in the site's
# guide does: about 1.3 s to playing, against 3-11 s for a page load (2026-12-02).
# '' when there is no player to switch, so the caller loads the page instead.
_SWITCH_JS = {'youtubetv': r"""
((id) => {
  const app = document.querySelector('ytu-app');
  if (location.host !== 'tv.youtube.com' || !app || !document.getElementById('movie_player')) return '';
  app.dispatchEvent(new CustomEvent('yt-navigate', {bubbles: true, composed: true, detail: {endpoint: {
    watchEndpoint: {videoId: id},
    commandMetadata: {webCommandMetadata: {url: '/watch/' + id, webPageType: 'WEB_PAGE_TYPE_WATCH'}}}}}));
  return 'switched';
})
"""}

# Between channels the page stays loaded, paused.
PAUSE_JS = {'youtubetv': """
(() => { const p = document.getElementById('movie_player'); if (p && p.pauseVideo) p.pauseVideo(); })()
"""}


def video_id(url: str) -> str:
    return url.split('/watch/', 1)[1].split('?')[0] if '/watch/' in url else ''


def switch_js(site: str, video: str) -> str:
    return f'{_SWITCH_JS[site]}({json.dumps(video)})'


def player_state_js(site: str, height: int) -> str:
    """Drive the site's player (quality, sound, play) and report it in the same
    shape as our /watch page's window.__fcCapture, as a JSON string."""
    quality = 'hd1080' if height >= 1080 else 'hd720'
    return _PLAYER_JS[site].replace('__QUALITY__', quality)


_PLAYER_JS = {'youtubetv': r"""
(() => {
  const out = (o) => JSON.stringify(o);
  if (location.host === 'accounts.google.com' || location.pathname.startsWith('/welcome'))
    return out({state: 'error', error: 'signed out'});
  const player = document.getElementById('movie_player');
  const video = [...document.querySelectorAll('video')].find((v) => v.videoWidth);
  const status = player && player.getPlayerResponse && (player.getPlayerResponse() || {}).playabilityStatus;
  if (status && status.status && status.status !== 'OK' && !video)
    return out({state: 'error', error: status.reason || status.status});
  if (!player || !video) return out({state: 'loading'});
  if (player.setPlaybackQualityRange) player.setPlaybackQualityRange('__QUALITY__', '__QUALITY__');
  if (player.isMuted && player.isMuted()) player.unMute();
  if (video.muted) video.muted = false;
  if (video.paused) { if (player.playVideo) player.playVideo(); else video.play(); }
  const q = video.getVideoPlaybackQuality();
  const nerds = (player.getStatsForNerds && player.getStatsForNerds()) || {};
  const fps = Number(((nerds.resolution || '').match(/@(\d+)/) || [])[1]) || null;
  const ranges = video.buffered;
  return out({
    video_id: ((player.getVideoData && player.getVideoData()) || {}).video_id || '',
    state: !video.paused && q.totalVideoFrames > 0 && player.getPlayerState() === 1 ? 'playing' : 'loading',
    decoded: q.totalVideoFrames, dropped: q.droppedVideoFrames,
    current_time: video.currentTime, ready_state: video.readyState, paused: video.paused, muted: video.muted,
    buffer_s: ranges.length ? Math.round((ranges.end(ranges.length - 1) - video.currentTime) * 10) / 10 : 0,
    video_size: video.videoWidth + 'x' + video.videoHeight,
    source: {width: video.videoWidth, height: video.videoHeight, fps},
  });
})()
"""}


def parse_state(value) -> dict | None:
    try:
        return json.loads(value) if value else None
    except (TypeError, ValueError):
        return None
