import logging
import re
import sys


# Suppress high-frequency / low-signal endpoints from the access log.
_SUPPRESS_PATTERNS = (
    'scrape-status',           # admin UI polls every 2s during scrape
    'disable-status',          # admin UI polls every 1s while a source disable is queued
    'audit-status',            # admin UI polls every 2s during audit
    'directv-auth-status',     # admin UI polls every 2s during DirecTV login
    'sling-browser-login/state', # admin UI polls every ~400ms during Sling sign-in
    'sling-browser-login/input', # mousemove/click/key forwarding — up to ~16/s while dragging
    'tve/browser-login/state',  # admin UI polls every ~400ms during MVPD browser sign-in
    'tve/browser-login/input',  # mousemove/click/key forwarding — up to ~16/s while dragging
    'tve/nbc/browser-login/state',
    'tve/nbc/browser-login/input',
    'tve/fox/browser-login/state',
    'tve/fox/browser-login/input',
    'tve/amcn/browser-login/state',
    'tve/amcn/browser-login/input',
    'tve/discovery/browser-login/state',
    'tve/discovery/browser-login/input',
    'fox-one-browser-login/state',  # FOX One card polls every ~400ms during sign-in
    'fox-one-browser-login/input',  # mousemove/click/key forwarding — up to ~16/s while dragging
    'tve/google/browser-login/state',   # admin UI polls every ~250ms during the standalone Google sign-in
    'tve/google/browser-login/input',   # mousemove/click/key forwarding — up to ~16/s while dragging
    'spectrum-browser-login/state', # admin UI polls every ~400ms during Spectrum sign-in
    'spectrum-browser-login/input', # mousemove/click/key forwarding — up to ~16/s while dragging
    'tve/link-login/state',     # admin UI polls every ~2s while waiting on a phone-link sign-in
    'espn-tve/state',           # ESPN card polls every 3s while waiting on a TV-provider link sign-in
    'espn-activation/state',    # ESPN card polls every 3s while waiting on an activation code
    'fox-one-link-login/state', # FOX One card polls every ~2s while waiting on a phone-link sign-in
    '/api/custom-channels/detect/', # stream detection status polling
    '/images/proxy',           # per-image cache hits — too noisy
    '/logos/',                 # cached logo file hits — too noisy
    '/posters/',               # cached poster file hits — too noisy
    '/play/custom/segment',    # segment proxy is high-volume by design
    '/play/stirr/segment',     # stirr relay segments — one per ~5s per viewer
    '/play/cspan/segment',     # cspan relay segments — one per ~6s per viewer
    '/play/capture/',          # capture add-on HLS: playlist re-poll ~2s + a segment per 2s per viewer
    '/play/stirr/variant',     # stirr variant manifest refresh every ~5s
    '/boundary-status',        # fc_player's Lever 2 poll — 30s far out, 1.5s near a known boundary
    '/proxy.m3u8',             # manifest proxy polls every ~3s during playback
    '"GET /static/',           # static asset cache hits — 304s add no signal
    '"HEAD /static/',          # deployment/sanity probes of static assets
    'GET /api/gracenote/community-summary',  # polled frequently, low signal
    'GET /api/gracenote/remote-map/status', # polled frequently, low signal
    'GET /favicon.ico',                     # browser auto-request, always 404
    'GET /api/system-stats',               # polled frequently, low signal
    'GET /api/channels/inactive-count',    # dashboard badge polling
    'GET /api/settings/local-backups',     # settings-page backup snapshot lookup
    'GET /api/settings/tve/status',        # settings-page TVE network status — fires on every page load, can take several seconds
    '/api/sources/chnum',      # overlap-banner polling
    '/api/feeds/chnum-ranges', # feed page chnum conflict checker
    '/play/fox_tve/key',      # FOX Weather Uplynk AES keys — one per key rotation
    'GET /api/sources HTTP',   # sources list fetched on every poll cycle finish
    '"GET /admin/',            # admin page navigation GETs (POSTs still logged)
    '"HEAD /admin/',           # deployment/sanity probes of admin pages
    'GET /api/logs',           # log viewer polling
)

# Suppress GET /api/sources/{id}/config but keep POSTs and action endpoints
_SUPPRESS_RE = re.compile(r'GET /api/sources/\d+/config |GET /api/channels/\d+/preview|/api/channels/\d+/inspect|GET /api/channels/\d+/feed-membership')

# Suppress feed/M3U/EPG requests — healthy DVR polling, not worth logging
_SUPPRESS_FEED_RE = re.compile(r'"GET /feeds/|"GET /m3u/|"GET /output/')

# Suppress fullscreen player-page hits. PrismCast's headless Chrome (and browser
# players) load /watch/<id> on every tune — HEAD+GET, each doubled by the ?_v
# cache-bust redirect = 4 lines per channel. The actual channel resolution is
# still logged by the app.routes.play logger, so these access lines add no signal.
_SUPPRESS_WATCH_RE = re.compile(r'"(?:GET|HEAD) /watch/\d+')

# DRM DASH manifest polls and license fetches — the channel-was-called-to-play event
# is already logged once by app.routes.play (or the /play/.../m3u8 entry point);
# these are just the player re-polling during an ongoing session, so they're fully
# suppressed on success rather than throttled. Errors (4xx/5xx) still get through.
_SUCCESS_ACCESS_RE = re.compile(r'HTTP/\d(?:\.\d)?" [23]\d\d ')
_SUCCESS_SUPPRESS_PATTERNS = (
    '/play/philo/license',     # Philo DRM license — noisy during startup/key rotation
    '/play/amazon_prime_free/license', # Amazon DRM license — fires per key rotation
    'GET /api/settings/fc-player/devices HTTP',  # Bridge devices card list, on page load
    'GET /api/settings/fc-player/ah4c-activity HTTP',  # Bridge activity card polls every 15s while visible
    'GET /api/capture/status HTTP',  # Built-in Capture panel polls every 10s (1.5s while installing)
    'GET /api/settings/adbtuner/status HTTP',  # ADBTuner card polls every 15s while visible
    '/api/capture/sites/',          # sign-in view: a picture a few times a second
    'POST /api/settings/fc-player/devices/probe',  # read-only adb probe, one per device per page load
    'GET /api/custom-channels/preview-manifest?url=',  # HLS preview refreshes the manifest during playback
    'GET /api/custom-channels/preview-segment?url=',  # HLS preview fetches a segment every few seconds
    'GET /play/pluto/variant?url=',  # Pluto preview refreshes signed variant playlists
    # Feed editor: fired on every open and every filter/order change.
    'POST /api/feeds/preview-order',       # read-only order/number preview (POST only for the big filters body)
    'GET /api/feeds/channel-membership',   # which channels other feeds already include
    'GET /api/channels?feed_eligible=1',   # channel picker list
    'GET /api/stats?source=',              # per-source counts shown in the editor
    'POST /admin/whats-new/seen',          # dashboard "Since you last looked" card's Got it
)
# DAZN's segments are relayed (the CDN token is bound to our user agent): one
# audio and one video segment every ~2s per viewer. ViX's browser preview relays
# its segments too (CORS is vix.com-only) and refreshes its manifest every ~5s
# through browser.mpd?s=; the first browser.mpd (the tune) still logs.
# Paramount+ matches refresh their media playlist through the proxy every ~6s
# per viewer, plus a key fetch at tune; proxy.m3u8 (the tune) still logs.
# Warner TVE (TBS/TNT/truTV/TCM) relays everything below the master: a variant
# refresh and a segment every ~6s per viewer, plus a key per rotation.
# Free Networks' playlist proxy (TrillerTV) refreshes a variant every ~6s per
# viewer; the tune still shows as the app's [play] request line. Its admin
# preview relay (BEATMAG) fetches a variant and a segment every ~2s per viewer;
# the first browser.m3u8 (no ?url=) still logs.
# Pluto's "Route playlists through FastChannels" refreshes a video and an audio
# variant every ~5s per viewer; the tune still shows as the app's [play] request line.
# The admin player's generic relay (browser_relay_hosts, e.g. MLB) fetches a
# variant and a segment every few seconds per viewer; the tune still logs.
# Plex's playlist proxy (the ad-break segment fix) refreshes a variant every
# ~2-3s per viewer; the tune still shows as the app's [play] request line.
# beIN's playlists all come through the proxy: a video and an audio variant every
# ~2s per viewer; the tune still shows as the app's [play] request line.
# Captioned DASH (CNN TVE, HBO Max) fetches a repackaged WebVTT segment every
# ~3s per viewer (app/dash_text.py), and HBO Max refreshes its manifest every
# ~4s through dash.mpd?s=; the first dash.mpd (the tune) still logs.
_SUCCESS_SUPPRESS_RE = re.compile(
    r'(?:GET|HEAD) /play/directv/browser-asset\?url=|(?:GET|HEAD) /play/dazn_tve/[^/]+/seg/'
    r'|(?:GET|HEAD) /play/vix/[^/]+/(?:seg\?|browser\.mpd\?s=)'
    r'|(?:GET|HEAD) /play/paramount/[^/]+/(?:variant\.m3u8|key)\?url='
    r'|(?:GET|HEAD) /play/warner_tve/[^/]+/(?:variant\.m3u8|key|segment\.ts)\?url='
    r'|(?:GET|HEAD) /play/free_networks/[^/]+/(?:variant\.m3u8|browser\.(?:m3u8|ts))\?url='
    r'|(?:GET|HEAD) /play/pluto/variant\?'
    r'|(?:GET|HEAD) /play/plex/playlist/[0-9a-f]+\.m3u8'
    r'|(?:GET|HEAD) /play/bein_connect/[^/ ]+/variant\.m3u8\?'
    r'|(?:GET|HEAD) /play/[^/ ]+/[^/ ]+/relay\?'
    r'|(?:GET|HEAD) /play/dash-text/'
    r'|(?:GET|HEAD) /play/hbomax/[^/ ]+/dash\.mpd\?s='
    # The guide window (Find a guide) looks up every candidate station and
    # guide each time it opens or a search is typed: never worth a line.
    r'|GET /api/stations/[^/ ]+/now-playing[ ?]'
    r'|GET /api/channels/\d+/(?:guide-suggestions|gracenote-suggestions|preview)[ ?]'
    r'|GET /api/playlists/\d+/guide-matches[ ?]')
_DASH_RE = re.compile(r'(?:GET|HEAD) /play/(amazon_prime_free|amazon_sports|cox|philo|sling|pbs|vidaa|fubo|dazn_tve|cnn_tve|hulu_live)/[^/]+/dash\.mpd')
# DirecTV/cox use path-form license URLs (/license/<id>), while vidaa/fubo/sling use
# query-form URLs (/license?channel_id=<id>) — matched via the separator below. Sling's
# fire on every tune, block-boundary swap, and FC Player ad-gap rejoin.
_LICENSE_RE = re.compile(r'POST /play/(directv|cox|vidaa|fubo|sling|espn|dazn_tve|vix|cnn_tve|hulu_live)/license(?:/|\?channel_id=)')
_PLUTO_VARIANT_QUERY_RE = re.compile(r'("(?:GET|HEAD) /play/pluto/variant)\?[^ ]+')
# Warner's ?url= carries the CDN token; ~8h valid, so keep it out of the log.
_WARNER_PROXY_QUERY_RE = re.compile(r'("(?:GET|HEAD) /play/warner_tve/[^/]+/(?:variant\.m3u8|key|segment\.ts))\?[^ ]+')
# Free Networks proxy variants carry signed CDN URLs too.
_FREE_NETWORKS_PROXY_QUERY_RE = re.compile(
    r'("(?:GET|HEAD) /play/free_networks/[^/]+/(?:variant\.m3u8|browser\.(?:m3u8|ts)))\?[^ ]+')
# The generic relay's ?url= carries the CDN's signed token (MLB: 24-48h).
_RELAY_QUERY_RE = re.compile(r'("(?:GET|HEAD) /play/[^/ ]+/[^/ ]+/relay)\?[^ ]+')


# Successful requests that say nothing the app's own log doesn't: shown only with
# debug logging on (Settings → Advanced). Failures always show.
_DEBUG_ONLY_RE = re.compile(
    r'"POST /watch/\d+/debug[ ?]'                   # the app logs the report itself
    r'|"(?:GET|HEAD) /(?:m3u|epg\.xml)[ ?]'          # healthy DVR polling, like /feeds/
    r'|"(?:GET|HEAD) /play/[^/ ]+/[^/ ]+/dash\.mpd[ ?]'  # the [play] line covers it
    r'|"POST /play/roku/license\?')
# The dash-text path carries the CDN's token (base64) and HBO Max's ?s= its
# session URL: shown, when shown at all, without them.
_DASH_TEXT_PATH_RE = re.compile(r'("(?:GET|HEAD) /play/dash-text/)[^ ]*/([^/ ]+\.vtt)')
_HBOMAX_SESSION_QUERY_RE = re.compile(r'("(?:GET|HEAD) /play/hbomax/[^/ ]+/dash\.mpd)\?[^ ]+')


# A tune the app already logs as [play] / [play-auto] / [fc-player]: its access line is debug-only
# too, unless it was slow. Not /play/custom/, which logs its own way, nor the
# longer proxy paths.
_PLAY_TUNE_RE = re.compile(
    r'"(?:GET|HEAD) /play/(?:auto/|auto-capture/|fc-player/)?(?!custom/)[^/ ?]+/[^/ ?]+\.m3u8[ ?]')
_SLOW_TUNE_US = 2_000_000


def _quick_tune(record, msg) -> bool:
    if not _PLAY_TUNE_RE.search(msg):
        return False
    atoms = record.args if isinstance(record.args, dict) else {}
    # No duration to judge by: keep the line.
    return 'D' in atoms and int(atoms['D']) < _SLOW_TUNE_US


class _AccessFilter(logging.Filter):
    def filter(self, record):
        msg = record.getMessage()
        is_success = bool(_SUCCESS_ACCESS_RE.search(msg))
        if is_success and any(p in msg for p in _SUCCESS_SUPPRESS_PATTERNS):
            return False
        if is_success and _SUCCESS_SUPPRESS_RE.search(msg):
            return False
        if is_success and _DASH_RE.search(msg):
            return False
        if is_success and _LICENSE_RE.search(msg):
            return False
        if is_success and (_DEBUG_ONLY_RE.search(msg) or _quick_tune(record, msg)):
            from app.debug_flag import debug_logging_cached
            if not debug_logging_cached():
                return False
        if any(p in msg for p in _SUPPRESS_PATTERNS):
            return False
        if _SUPPRESS_RE.search(msg):
            return False
        if _SUPPRESS_FEED_RE.search(msg):
            return False
        if _SUPPRESS_WATCH_RE.search(msg):
            return False
        # Failed variant requests remain visible, without the signed Pluto URL.
        if _PLUTO_VARIANT_QUERY_RE.search(msg):
            record.msg = _PLUTO_VARIANT_QUERY_RE.sub(r'\1?[redacted]', msg)
            record.args = ()
        # Same for Warner proxy failures.
        elif _WARNER_PROXY_QUERY_RE.search(msg):
            record.msg = _WARNER_PROXY_QUERY_RE.sub(r'\1?[redacted]', msg)
            record.args = ()
        elif _FREE_NETWORKS_PROXY_QUERY_RE.search(msg):
            record.msg = _FREE_NETWORKS_PROXY_QUERY_RE.sub(r'\1?[redacted]', msg)
            record.args = ()
        elif _RELAY_QUERY_RE.search(msg):
            record.msg = _RELAY_QUERY_RE.sub(r'\1?[redacted]', msg)
            record.args = ()
        elif _DASH_TEXT_PATH_RE.search(msg):
            record.msg = _DASH_TEXT_PATH_RE.sub(r'\1[redacted]/\2', msg)
            record.args = ()
        elif _HBOMAX_SESSION_QUERY_RE.search(msg):
            record.msg = _HBOMAX_SESSION_QUERY_RE.sub(r'\1?[redacted]', msg)
            record.args = ()
        return True


# Suppress TLS handshake warnings — Chrome's HTTPS-First mode sends a TLS
# Client Hello to our plain-HTTP port on every navigation, gets rejected, then
# falls back to HTTP automatically.  The warning is harmless but noisy.
#
# Also suppress routine worker-recycling lines from the arbiter (--max-requests
# forces each worker to restart every ~250 requests; "Autorestarting worker",
# "Worker exiting", "Booting worker" fire constantly and add no signal at INFO).
_WORKER_RECYCLE_PATTERNS = (
    'Autorestarting worker after current request',
    'Worker exiting',
    'Booting worker with pid',
)


class _TLSHandshakeFilter(logging.Filter):
    def filter(self, record):
        msg = record.getMessage()
        if 'Invalid HTTP method' in msg or 'Invalid HTTP request line' in msg:
            return False
        if any(p in msg for p in _WORKER_RECYCLE_PATTERNS):
            return False
        return True


def on_starting(server):
    from app.timezone_utils import make_tz_formatter
    _fmt = make_tz_formatter('%(asctime)s %(levelname)-8s %(name)s: %(message)s')
    for name in ('gunicorn.error', 'gunicorn.access'):
        lg = logging.getLogger(name)
        for h in lg.handlers:
            h.setFormatter(_fmt)
        lg.propagate = False  # prevent double-logging via root handler

    logging.getLogger('gunicorn.access').addFilter(_AccessFilter())
    logging.getLogger('gunicorn.error').addFilter(_TLSHandshakeFilter())


# A worker recycled by --max-requests kills open requests after 30 s. Two kinds
# outlast that: a capture MPEG-TS stream (as long as the viewing) and one capture
# of the PrismCast setup test (up to about a minute). A worker serving one
# therefore doesn't recycle until the last of them ends.
_LONG_STREAM_RE = re.compile(r'^(?:/play/capture/\d+\.ts|/api/settings/prismcast/test/capture)$')


def pre_request(worker, req):
    if _LONG_STREAM_RE.match(req.path):
        if not getattr(worker, 'fc_streams', 0):
            worker.fc_streams, worker.fc_max_requests = 0, worker.max_requests
            worker.max_requests = sys.maxsize
        worker.fc_streams += 1


def post_request(worker, req, environ, resp):
    if _LONG_STREAM_RE.match(req.path) and getattr(worker, 'fc_streams', 0):
        worker.fc_streams -= 1
        if not worker.fc_streams:
            worker.max_requests = worker.fc_max_requests
