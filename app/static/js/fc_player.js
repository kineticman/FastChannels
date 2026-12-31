/* fc_player.js — shared Shaka HLS/DASH playback engine for FastChannels.
 *
 * Owns only the stream-loading engine: native-vs-Shaka routing, the Safari/iOS
 * native-HLS fallback, DRM config, and the shaka.load() call. Page-specific UX
 * (layout, status DOM, button rows, stats overlays, show/teardown) stays in each
 * template — the caller wires those in through the callbacks below.
 *
 * Usage:
 *   const player = FCPlayer.load({
 *     video, url, mode, type, license,
 *     onStatus: (text) => { ... },          // info: loading / loaded / native-mode notes
 *     onError:  (info) => { ... },          // info = { phase, err, message, details? }
 *   });
 *   // `player` is the shaka.Player instance, or null for native playback.
 *   // The caller owns its lifetime: keep the reference for stats and destroy it
 *   // on teardown.
 *
 * onError phases: 'browser-unsupported', 'drm-insecure', 'drm-unsupported', 'event' (runtime error
 * during playback), 'load' (load() promise rejected). `message` is a verbose,
 * human-readable string; pages that want terse text can switch on phase/err.code.
 * `details` (Shaka errors only) is the full error as redacted JSON;
 * FCPlayer.showError(el, info) renders both with a Details/Copy toggle.
 *
 * Pass `captureUrl` (the preview API's capture_url) to offer Built-in Capture where
 * the browser has no usable DRM: those errors then carry info.captureUrl, and
 * showError(el, info, onCapture) adds a button that calls onCapture(captureUrl).
 * Playing a capture URL can also fail with phase 'capture' (busy tuners, failed tune).
 */
(function () {
  'use strict';

  function isSafariOrIos() {
    const ua = navigator.userAgent;
    return (/Safari/.test(ua) && !/Chrome/.test(ua)) || /iPad|iPhone|iPod/.test(ua);
  }

  // Error data can hold signed CDN URLs: keep origin + path, drop the query.
  function redactValue(key, value) {
    if (typeof value === 'string' && /^https?:\/\//i.test(value)) {
      try {
        const parsed = new URL(value);
        return `${parsed.origin}${parsed.pathname}`;
      } catch (_) {
        return value;
      }
    }
    if (value instanceof Error) return { name: value.name, message: value.message };
    return value;
  }

  function formatErrorData(data) {
    if (!Array.isArray(data) || !data.length) return '';
    try {
      return JSON.stringify(data, redactValue).slice(0, 500);
    } catch (_) {
      return String(data).slice(0, 500);
    }
  }

  function errorIdentity(err) {
    const codeName = Object.entries(window.shaka?.util?.Error?.Code || {})
      .find(([, value]) => value === err.code)?.[0];
    const categoryName = Object.entries(window.shaka?.util?.Error?.Category || {})
      .find(([, value]) => value === err.category)?.[0];
    return [categoryName, codeName].filter(Boolean).join('.');
  }

  // The full error for the "Details" toggle / bug reports, URLs redacted as above.
  function diagnostics(err) {
    const dump = {
      time: new Date().toISOString(),
      page: window.location.pathname,
      user_agent: navigator.userAgent,
      shaka_version: window.shaka?.Player?.version || null,
    };
    if (err) {
      Object.assign(dump, {
        code: err.code,
        name: errorIdentity(err) || null,
        severity: err.severity,
        message: err.message || null,
        data: err.data,
      });
    }
    try {
      return JSON.stringify(dump, redactValue, 2).slice(0, 8000);
    } catch (_) {
      return String(err);
    }
  }

  // BAD_HTTP_STATUS data is [uri, status, responseText, headers, requestType,
  // responseUri]. Our /play route puts the resolve error in
  // X-FastChannels-Error; otherwise show the (short) response body.
  function formatHttpError(err) {
    const [uri, status, body, headers, , responseUri] = err.data || [];
    const h = headers || {};
    const reason = h['x-fastchannels-error'] || String(body || '').trim().slice(0, 200);
    let path = '';
    try { path = new URL(responseUri || uri, window.location.href).pathname; } catch (_) {}
    return [
      `Stream request failed (HTTP ${status}, Shaka 1001)${reason ? `: ${reason}` : ''}.`,
      path ? `URL: ${path}` : '',
      h['x-fastchannels-request-id'] ? `Request ID: ${h['x-fastchannels-request-id']}` : '',
    ].filter(Boolean).join(' ');
  }

  function formatError(err) {
    if (!err) return 'Shaka playback failed (no error details).';
    if (err.code === 1001 && Array.isArray(err.data) && err.data.length >= 2) return formatHttpError(err);

    const code = err.code || 'unknown';
    const context = [];

    if (err.code === 4042) {
      context.push(`Web Crypto unavailable (secure context: ${window.isSecureContext}; crypto.subtle: ${Boolean(window.crypto?.subtle)})`);
    } else if (err.code === 4040) {
      context.push('encrypted MPEG-TS cannot be played through MediaSource in this browser');
    } else if (err.code === 6007) {
      context.push('DRM license request failed; check the license endpoint, authorization, and network response');
    } else if (err.code === 6008) {
      context.push('the browser CDM rejected the DRM license response');
    } else if (err.code === 6014) {
      context.push('the DRM license has expired');
    } else if (err.code === 6020) {
      context.push(`browser DRM APIs unavailable (secure context: ${window.isSecureContext})`);
    } else if (err.code === 1001 || err.code === 1002) {
      context.push('manifest or segment request failed; check HTTP status, CORS, and network filtering');
    }

    const details = formatErrorData(err.data);
    const identity = errorIdentity(err);
    return [
      `Shaka error ${code}${identity ? ` (${identity})` : ''}: ${err.message || 'playback failed'}.`,
      ...context,
      details ? `Details: ${details}` : '',
    ].filter(Boolean).join(' ');
  }

  // DRM diagnostics must be useful without becoming a second license proxy log.
  // In particular, never expose init data, session IDs, license URLs, or key IDs
  // to callers: all can be content- or session-specific credentials.
  function drmSnapshot(player) {
    const snapshot = {};
    try {
      const info = player.drmInfo && player.drmInfo();
      if (info) {
        snapshot.key_system = info.keySystem || null;
        snapshot.encryption_scheme = info.encryptionScheme || null;
        snapshot.session_type = info.sessionType || null;
      }
    } catch (_) {}
    try {
      const sessions = player.getActiveSessionsMetadata && player.getActiveSessionsMetadata();
      if (Array.isArray(sessions)) {
        snapshot.active_sessions = sessions.length;
        snapshot.session_types = sessions.map((session) => session.sessionType || 'temporary');
      }
    } catch (_) {}
    try {
      const stats = player.getStats && player.getStats();
      if (stats) {
        snapshot.stats = {
          width: stats.width || 0,
          height: stats.height || 0,
          stream_bandwidth: stats.streamBandwidth || 0,
          drm_time_seconds: Number(stats.drmTimeSeconds || 0),
        };
      }
    } catch (_) {}
    return snapshot;
  }

  function seekNearLiveEdge(player, video, opts) {
    try {
      if (!player || !video) return;
      // isLive() is false for DASH "in-progress" content — type="dynamic" with a
      // bounded mediaPresentationDuration, used for a scheduled event recorded
      // into a known-length asset while it airs (confirmed live on Sling's beIN
      // manifests: growing seekRange, but isLive() false). Shaka has a distinct
      // isInProgress() for exactly this case; without it this function no-ops
      // entirely and playback is left wherever Shaka's default load put it
      // (the start), never catching up to live.
      const live = (player.isLive && player.isLive())
        || (player.isInProgress && player.isInProgress());
      if (!live) return;
      const range = player.seekRange && player.seekRange();
      if (!range || !Number.isFinite(range.end) || range.end <= 0) return;
      const liveDelay = Number((opts && opts.liveDelay) || 3);
      const minSeek = Number((opts && opts.minSeek) || 5);
      const target = Math.max(range.start || 0, range.end - liveDelay);
      const from = video.currentTime || 0;
      // A live seek range that starts well past 0 (DASH periods with a large
      // presentationTimeOffset put the timeline at millions of seconds) means a
      // currentTime of 0 is just "the media element hasn't reported a position
      // yet", NOT a real playhead 33M seconds behind live. Seeking on that bogus
      // delta forces a redundant jump to where Shaka already positioned us, and
      // that jump flushes MSE + the CDM mid-startup: both decoders report
      // "no key for key ID ...", and the first audio packet decoded after the key
      // recovers fails outright (PIPELINE_ERROR_DECODE -> Shaka 3016, then 3015
      // appendBuffer errors once the media element is dead). Shaka already starts
      // live content at the live edge on its own, so skip it. Only on the
      // initial load, though — chaseLive()'s later re-syncs call this same
      // function with a genuinely stale `from` after a real stall (the live
      // seek range can slide past the old playhead on segment eviction), and
      // that's exactly the case chaseLive exists to recover from.
      // DASH only: HLS can't be trusted to start at live. DirecTV's HLS keeps a one-hour
      // window and Shaka starts at its oldest end, behind range.start, so it must seek.
      if (opts && opts.isInitialLoad && opts.isDash && from < (range.start || 0)) return;
      const delta = target - from;
      if (Number.isFinite(target) && Math.abs(delta) > minSeek) {
        video.currentTime = target;
        if (opts && typeof opts.onSeek === 'function') {
          opts.onSeek({
            from: Number(from.toFixed(3)),
            to: Number(target.toFixed(3)),
            delta: Number(delta.toFixed(3)),
            range_start: Number((range.start || 0).toFixed(3)),
            range_end: Number(range.end.toFixed(3)),
          });
        }
      }
    } catch (_) {}
  }

  /**
   * Keep only the first two HBO Max key ids (audio 0100, SD video 0101) in a Widevine PSSH box.
   * Anything that isn't a version-0 Widevine PSSH passes through untouched.
   */
  function trimHboKeyIds(initData) {
    const u = new Uint8Array(initData);
    const dv = new DataView(u.buffer, u.byteOffset, u.byteLength);
    const WV = 'edef8ba979d64acea3c827dcd51d21ed';
    const hex = (a) => Array.from(a).map((b) => b.toString(16).padStart(2, '0')).join('');
    const varint = (a, i) => { let n = 0, sh = 0, b; do { b = a[i++]; n += (b & 0x7f) * Math.pow(2, sh); sh += 7; } while (b & 0x80); return [n, i]; };
    const out = [];
    let i = 0;
    while (i + 32 <= u.length) {
      const size = dv.getUint32(i);
      if (size < 32 || i + size > u.length) break;
      const box = u.subarray(i, i + size);
      if (box[8] === 0 && hex(box.subarray(12, 28)) === WV) {
        const data = box.subarray(32, 32 + dv.getUint32(i + 28));
        const kept = [];
        let j = 0;
        while (j < data.length) {
          const start = j;
          let key; [key, j] = varint(data, j);
          const wire = key & 7, field = key >>> 3;
          if (wire === 0) { [, j] = varint(data, j); }
          else if (wire === 2) {
            let len; [len, j] = varint(data, j);
            const vs = j; j += len;
            if (field === 2 && len === 16 && data[vs + 1] > 1) continue; // drop higher-tier key ids
          } else if (wire === 1) { j += 8; } else if (wire === 5) { j += 4; } else { break; }
          kept.push(data.subarray(start, j));
        }
        const dlen = kept.reduce((n, c) => n + c.length, 0);
        const nb = new Uint8Array(32 + dlen);
        nb.set(box.subarray(0, 28), 0);
        new DataView(nb.buffer).setUint32(0, nb.length);
        new DataView(nb.buffer).setUint32(28, dlen);
        let o = 32; kept.forEach((c) => { nb.set(c, o); o += c.length; });
        out.push(nb);
      } else {
        out.push(box);
      }
      i += size;
    }
    if (!out.length) return u;
    const total = out.reduce((n, c) => n + c.length, 0);
    const res = new Uint8Array(total); let o = 0; out.forEach((c) => { res.set(c, o); o += c.length; });
    return res;
  }

  // Does this browser have a CDM we can use? Shaka is configured for Widevine and
  // PlayReady only (no FairPlay), so iOS/iPadOS and desktop Safari can never play
  // these streams. Probe the real capability instead of sniffing the UA: Firefox
  // and Edge work, Chromium builds without Widevine (and some Linux distro
  // builds) don't.
  async function hasSupportedCdm() {
    if (!navigator.requestMediaKeySystemAccess) return false;
    const cfg = [{
      initDataTypes: ['cenc'],
      videoCapabilities: [{ contentType: 'video/mp4; codecs="avc1.42E01E"' }],
    }];
    for (const ks of ['com.widevine.alpha', 'com.microsoft.playready', 'com.microsoft.playready.recommendation']) {
      try { await navigator.requestMediaKeySystemAccess(ks, cfg); return true; } catch (_) { /* try next */ }
    }
    return false;
  }

  function drmUnsupportedMessage() {
    const ua = navigator.userAgent;
    if (/iPad|iPhone|iPod/.test(ua) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1)) {
      return 'This channel uses DRM that iPhone/iPad browsers cannot play (no Widevine). Use Chrome, Edge or Firefox on a computer or Android device, or play it in your TV/Channels app.';
    }
    if (isSafariOrIos()) {
      return 'This channel uses Widevine DRM, which Safari does not support. Use Chrome, Edge or Firefox, or play it in your TV/Channels app.';
    }
    return 'This browser has no usable DRM (Widevine) module, so this channel cannot play here. Use Chrome, Edge or Firefox, or play it in your TV/Channels app.';
  }

  /**
   * Load `url` into the `video` element. Returns the shaka.Player instance, or
   * null when playback is handled natively (direct video / native HLS) or cannot
   * proceed (unsupported browser / insecure DRM context).
   */
  // Built-in Capture: a preview of a capture channel holds one of a few tuners (and,
  // for YouTube TV, one of the account's streams). Tell the server as soon as the
  // player goes away, so the next channel needn't wait for the session to look
  // abandoned (app/routes/capture.py capture_release_channel). Every page's preview
  // goes through here, so none of them has to remember to.
  const CAPTURE_URL = /^(?:https?:\/\/[^/]+)?\/play\/capture\/(\d+)\.m3u8/;
  const captureHeld = new Map();   // <video> -> capture channel id it is playing
  function releaseCapture(id) {
    if (id) navigator.sendBeacon('/api/capture/channels/' + id + '/release');
  }
  window.addEventListener('pagehide', () => {
    captureHeld.forEach(releaseCapture);
    captureHeld.clear();
  });

  // Why a capture didn't play. The route answers in plain text ("All tuners are
  // busy"), but a native player's error event carries none of it, so ask again.
  async function captureFailure(url) {
    try {
      const r = await fetch(url, { cache: 'no-store' });
      const text = (await r.text()).trim();
      if (!r.ok && text) return text.slice(0, 300);
    } catch (_) { /* fall through */ }
    return 'Built-in Capture started, but this browser could not play it.';
  }

  const captureWatch = new WeakMap();   // <video> -> AbortController for the listeners below

  // Status and errors for a capture, which is silent for ~10 s while it tunes.
  function loadCapture(opts, id) {
    const { video, url } = opts;
    const onStatus = opts.onStatus || function () {};
    const onError = opts.onError || function (info) { onStatus(info.message); };
    const watch = new AbortController();
    const { signal } = watch;
    captureWatch.set(video, watch);
    let failed = false;
    const fail = (message, info) => {
      if (signal.aborted) return;
      failed = true;
      onError({ err: null, ...info, phase: 'capture', message, captureUrl: url });
    };
    const player = loadStream({
      ...opts,
      onError: (info) => {
        if (info.phase !== 'load') {
          failed = true;
          onError(info);
          return;
        }
        // BAD_HTTP_STATUS: data is [uri, status, body, ...]
        const err = info.err;
        const reason = err && err.code === 1001 && err.data && typeof err.data[2] === 'string' ? err.data[2].trim() : '';
        fail(reason.slice(0, 300) || info.message, info);
      },
    });
    if (!failed) onStatus('Starting Built-in Capture. This takes about 10 seconds…');
    video.addEventListener('playing', () => {
      if (!failed) onStatus('Playing through Built-in Capture.');
    }, { once: true, signal });
    if (!player) {
      // Native playback (Safari, iOS): no player object to report errors or to destroy.
      video.addEventListener('error', () => {
        if (failed || !video.getAttribute('src')) return;
        failed = true;
        captureFailure(url).then((message) => fail(message));
      }, { signal });
      // Pages end it by removing src and calling load(), which fires 'emptied'.
      video.addEventListener('emptied', () => {
        if (video.getAttribute('src')) return;
        watch.abort();
        if (captureHeld.get(video) === id) {
          captureHeld.delete(video);
          releaseCapture(id);
        }
      }, { signal });
    }
    return player;
  }

  function load(opts) {
    const video = opts && opts.video;
    const m = video ? CAPTURE_URL.exec(String(opts.url || '')) : null;
    if (video && captureWatch.has(video)) {
      captureWatch.get(video).abort();
      captureWatch.delete(video);
    }
    if (video && captureHeld.has(video)) {
      // Native playback has no destroy(): a new load on the element ends the old one.
      const prev = captureHeld.get(video);
      captureHeld.delete(video);
      if (!m || m[1] !== prev) releaseCapture(prev);
    }
    const player = m ? loadCapture(opts, m[1]) : loadStream(withCaptureOffer(opts));
    if (m) {
      captureHeld.set(video, m[1]);
      if (player) {
        const destroy = player.destroy.bind(player);
        player.destroy = function () {
          if (captureHeld.get(video) === m[1]) {
            captureHeld.delete(video);
            releaseCapture(m[1]);
          }
          return destroy();
        };
      }
    }
    return player;
  }

  // The two failures no setting on this page can fix for a DRM stream: tell the
  // page it can play through Built-in Capture instead.
  function withCaptureOffer(opts) {
    if (!opts || !opts.captureUrl || !opts.onError) return opts;
    return {
      ...opts,
      onError: (info) => opts.onError(
        info.phase === 'drm-unsupported' || info.phase === 'drm-insecure'
          ? { ...info, captureUrl: opts.captureUrl } : info),
    };
  }

  function loadStream(opts) {
    const video = opts.video;
    const url = opts.url;
    if (!video || !url) return null;

    const mode = String(opts.mode || '').toLowerCase();
    const type = String(opts.type || '').toLowerCase();
    const license = String(opts.license || '');
    const maxHeight = Number(opts.maxHeight || 0);
    const liveEdgeSync = Boolean(opts.liveEdgeSync);
    // Capture add-on: no ABR. Its 30 fps rungs captured at 60 judder, and a
    // localhost link never needs to step down. See pinBestVariant() below.
    const pinBest = Boolean(opts.pinBestVariant);
    // Capture add-on with closed captions: keep fetching the caption track while it
    // is hidden, so the capture can read its cues (app/capture/captions.py). Shaka
    // otherwise downloads text only while captions are shown.
    const streamText = Boolean(opts.streamText);
    const onStatus = opts.onStatus || function () {};
    const onError = opts.onError || function (info) { onStatus(info.message); };
    const onDrmEvent = opts.onDrmEvent || function () {};

    const isDirect = ['mp4', 'webm', 'mov', 'mkv', 'direct'].includes(type);
    const safari = isSafariOrIos();

    if (isDirect || (mode === 'native' && safari)) {
      video.src = url;
      video.load();
      onStatus('Using native video playback for this stream type.');
      video.play().catch(() => {});
      return null;
    }

    // Safari/iOS: use native HLS to avoid Shaka errors 4040/4042 on AES-128
    // encrypted transport streams that MediaSource can't decrypt. Skip for DASH
    // or DRM streams, which Shaka must handle. Do not use canPlayType() alone:
    // some Chrome environments report HLS support but fail on live MPEG-TS.
    const isDash = mode === 'dash' || type === 'dash';
    const nativeHls = !isDash && !license && safari;
    if (nativeHls) {
      video.src = url;
      video.load();
      onStatus('Using native HLS playback.');
      video.play().catch(() => {});
      return null;
    }

    // Safari and every iOS browser (all WebKit) have no Widevine/PlayReady, so a
    // DRM stream can never play. Say so first: otherwise the generic
    // 'unsupported browser' / 'needs HTTPS' checks below fire and hide the real cause.
    if (license && safari) {
      onError({ phase: 'drm-unsupported', err: null, message: drmUnsupportedMessage() });
      return null;
    }

    if (!window.shaka || !shaka.Player.isBrowserSupported()) {
      onError({ phase: 'browser-unsupported', err: null, message: 'Playback is not supported in this browser.' });
      return null;
    }

    if (license && !window.isSecureContext) {
      onError({ phase: 'drm-insecure', err: null, message: 'DRM streams require a secure context (HTTPS or a browser-trusted origin).' });
      return null;
    }

    shaka.polyfill.installAll();
    onStatus('Loading stream…');
    const player = new shaka.Player();
    const noCdm = { drmUnsupported: true };
    player.attach(video).then(async () => {
      if (license && !(await hasSupportedCdm())) throw noCdm;
      // Prefer plain AAC when a manifest offers several audio codecs. Chrome
      // refuses Widevine outright for ec-3 (Dolby Digital+) — requesting it
      // fails the whole load with DRM.REQUESTED_KEY_SYSTEM_CONFIG_UNAVAILABLE
      // (6001), verified on Chrome/Windows against NBC's dual-codec manifest.
      // Ask for English too: with no preference a feed that lists a second language
      // first, or marks it as the main one, plays in that language. A stream with no
      // English track still plays what it has.
      // The codec list is a hard filter Shaka applies BEFORE language: tracks that
      // miss the first matching entry are dropped. So it must not tell AAC variants
      // apart, or an HE-AAC English track loses to an AAC-LC Spanish one.
      const shakaConfig = {
        preferredAudioCodecs: ['mp4a.40', 'aac'],
        preferredAudioLanguage: 'en',
      };
      if (license) {
        shakaConfig.drm = {
          servers: {
            'com.widevine.alpha':      license,
            'com.microsoft.playready': license,
          },
        };
        const desktopLinux = /Linux/.test(navigator.userAgent) && !/Android|CrOS/.test(navigator.userAgent);
        if (desktopLinux && /\/play\/(hbomax|cnn_tve|discovery_tve)\//.test(license)) {
          // HBO Max, CNN and Discovery (same Warner license stack): the server refuses a request that lists key ids above a software
          // (L3) Chrome CDM's tier: the manifest's PSSH names six keys (audio, SD, 720p and
          // higher) and the whole request fails with vmp_platform_not_verified. HBO's own web
          // player asks only for the audio + SD keys (0100, 0101) on L3, so do the same. Only on
          // desktop Linux: Windows/macOS Chrome have a verified CDM and get 720p with all keys.
          shakaConfig.drm.initDataTransform = (initData) => trimHboKeyIds(initData);
        }
        if (liveEdgeSync) {
          shakaConfig.streaming = {
            bufferingGoal: 20,
            rebufferingGoal: 4,
            bufferBehind: 20,
            liveSync: {
              enabled: true,
              targetLatency: 3,
              targetLatencyTolerance: 2,
              maxPlaybackRate: 1.08,
              minPlaybackRate: 0.95,
            },
          };
        }
      }
      if (streamText) {
        shakaConfig.streaming = Object.assign({}, shakaConfig.streaming, { alwaysStreamText: true });
        shakaConfig.preferredTextLanguage = 'en';
      }
      if (maxHeight > 0 && (license || pinBest)) {
        shakaConfig.restrictions = { maxHeight };
      }
      if (pinBest) {
        // A huge estimate makes the initial pick the top rung, before
        // pinBestVariant() settles on the highest frame rate within it.
        shakaConfig.abr = { enabled: false, defaultBandwidthEstimate: 1e9 };
      }
      player.configure(shakaConfig);
      if (pinBest) player.addEventListener('trackschanged', () => pinBestVariant(player));
      if (license) {
        player.getNetworkingEngine().registerRequestFilter((reqType, request) => {
          if (reqType === 2 /* LICENSE */) request.uris = [license];
        });
      }
      player.addEventListener('error', (event) => {
        const err = event.detail;
        onError({ phase: 'event', err, message: formatError(err), details: diagnostics(err) });
        console.error('[Shaka] error', err.code, err);
      });
      if (license) {
        // These are public Shaka events.  `drmsessionupdate` proves the CDM
        // accepted the license; `keystatuschanged` tells us that a CDM key
        // state transition occurred. Together they separate a rejected license
        // from a later restriction failure such as 4012.
        ['drmsessionupdate', 'keystatuschanged', 'expirationupdated'].forEach((name) => {
          player.addEventListener(name, () => {
            onDrmEvent({ event: name, ...drmSnapshot(player) });
          });
        });
      }
      if (liveEdgeSync) {
        let lastLiveSeek = 0;
        const chaseLive = (reason) => {
          const now = Date.now();
          if (now - lastLiveSeek < 2500) return;
          lastLiveSeek = now;
          seekNearLiveEdge(player, video, {
            liveDelay: 3,
            minSeek: 8,
            onSeek: (info) => {
              if (typeof opts.onLiveEdgeSeek === 'function') {
                opts.onLiveEdgeSeek(Object.assign({ reason }, info));
              }
            },
          });
        };
        player.addEventListener('buffering', (event) => {
          if (!event.buffering) window.setTimeout(() => chaseLive('buffering-ended'), 250);
        });
        video.addEventListener('playing', () => window.setTimeout(() => chaseLive('playing'), 250));
      }
      const mimeType = isDash ? 'application/dash+xml' : 'application/x-mpegURL';
      return player.load(url, null, mimeType);
    }).then(() => {
      onStatus('Stream loaded.');
      if (pinBest) pinBestVariant(player);
      if (license) onDrmEvent({ event: 'loaded', ...drmSnapshot(player) });
      seekNearLiveEdge(player, video, {
        liveDelay: 3,
        minSeek: liveEdgeSync ? 3 : 5,
        isInitialLoad: true,
        isDash,
        onSeek: (info) => {
          if (typeof opts.onLiveEdgeSeek === 'function') {
            opts.onLiveEdgeSeek(Object.assign({ reason: 'load' }, info));
          }
        },
      });
      // Do NOT unmute here: Chrome's autoplay policy rejects play() on an unmuted
      // element without a user gesture, and that rejection is swallowed below —
      // leaving the stream loaded, fully buffered, and silently paused on a single
      // frame with no error anywhere. Stay muted so autoplay is actually allowed;
      // the page's click/keypress handler unmutes and re-plays on a real gesture.
      video.play().catch(() => {});
    }).catch((err) => {
      if (err === noCdm) {
        onError({ phase: 'drm-unsupported', err: null, message: drmUnsupportedMessage() });
        return;
      }
      onError({ phase: 'load', err, message: formatError(err), details: diagnostics(err) });
      console.error('[Shaka] load failed', err);
    });
    return player;
  }

  // Select the best playable variant and keep it: tallest (within the player's
  // maxHeight restriction), then highest frame rate, then bitrate. Re-run on
  // trackschanged, since multi-period streams (ad breaks) bring new variant lists.
  // Variants are video x audio pairs, so only pairs in one language compete:
  // English if the stream has it, else whatever Shaka picked. Without that, a
  // Spanish audio rendition with a higher bitrate (or listed first on a tie)
  // won, overriding preferredAudioLanguage (Showtime East/West on Paramount+).
  function pinBestVariant(player) {
    try {
      let tracks = player.getVariantTracks().filter((t) => t.allowedByApplication !== false && t.allowedByKeySystem !== false);
      if (!tracks.length) return;
      const isEnglish = (t) => /^en(-|$)/i.test(t.language || '');
      const active = tracks.find((t) => t.active);
      if (tracks.some(isEnglish)) tracks = tracks.filter(isEnglish);
      else if (active) tracks = tracks.filter((t) => t.language === active.language);
      // A master playlist without RESOLUTION/FRAME-RATE (Pluto) leaves them unknown
      // until a variant plays, and then only for that one: ranking by height would
      // keep the first-listed (lowest) rung forever (issue #127). Rank by bitrate then.
      // Audio-only variants (ncaa, warner_tve) never have a height: leave them out.
      const sized = tracks.filter((t) => t.videoCodec || t.height).every((t) => t.height);
      // Audio description ties its Original twin on bitrate: never prefer it.
      const plain = (t) => ((t.audioRoles || []).some((r) => /describes-video|description/i.test(r)) ? 0 : 1);
      const score = (t) => (sized
        ? [plain(t), t.height, Math.round((t.frameRate || 0) * 100), t.bandwidth || 0]
        : [plain(t), 0, 0, t.bandwidth || 0]);
      const better = (a, b) => { const x = score(a), y = score(b); for (let i = 0; i < 4; i++) { if (x[i] !== y[i]) return x[i] > y[i]; } return false; };
      const best = tracks.reduce((a, b) => (better(b, a) ? b : a));
      if (!active || active.id !== best.id) player.selectVariantTrack(best, true);
    } catch (e) {
      console.warn('[Shaka] pinBestVariant failed', e);
    }
  }

  // Render onError's info into a status element: the message, plus a
  // "Details" toggle revealing the full diagnostics dump with a Copy button.
  function showError(el, info, onCapture) {
    if (!el) return;
    el.textContent = info.message;
    if (info.captureUrl && onCapture) {
      const row = document.createElement('div');
      row.style.cssText = 'margin-top:10px';
      const play = document.createElement('button');
      play.type = 'button';
      play.className = 'preview-action-btn secondary';
      play.textContent = info.phase === 'capture' ? 'Try again' : 'Play with Built-in Capture';
      play.addEventListener('click', () => onCapture(info.captureUrl));
      row.append(play);
      if (info.phase !== 'capture') {
        const note = document.createElement('div');
        note.style.cssText = 'margin-top:6px';
        note.textContent = 'Takes about 10 seconds to start and uses a tuner.';
        row.append(note);
      }
      el.append(row);
      // The status line is under the player, often below the fold of the preview window.
      row.scrollIntoView({ block: 'nearest' });
    }
    if (!info.details) return;
    const btnStyle = 'margin-left:6px;padding:0 6px;font:inherit;font-size:11px;'
      + 'background:none;color:inherit;border:1px solid currentColor;border-radius:4px;'
      + 'opacity:.75;cursor:pointer';
    const toggle = document.createElement('button');
    toggle.type = 'button';
    toggle.textContent = 'Details';
    toggle.style.cssText = btnStyle;
    const copy = document.createElement('button');
    copy.type = 'button';
    copy.textContent = 'Copy';
    copy.style.cssText = btnStyle + ';display:none';
    const pre = document.createElement('pre');
    pre.textContent = info.details;
    pre.style.cssText = 'display:none;margin:6px 0 0;max-height:220px;overflow:auto;'
      + 'white-space:pre-wrap;word-break:break-all;font-size:11px;text-align:left';
    toggle.addEventListener('click', () => {
      const open = pre.style.display === 'none';
      pre.style.display = open ? 'block' : 'none';
      copy.style.display = open ? '' : 'none';
      toggle.textContent = open ? 'Hide details' : 'Details';
    });
    copy.addEventListener('click', () => {
      const done = () => { copy.textContent = 'Copied'; setTimeout(() => { copy.textContent = 'Copy'; }, 1500); };
      if (navigator.clipboard && window.isSecureContext) {
        navigator.clipboard.writeText(info.details).then(done, () => {});
      } else {
        // Plain-HTTP LAN origins have no Clipboard API.
        const range = document.createRange();
        range.selectNodeContents(pre);
        const sel = window.getSelection();
        sel.removeAllRanges();
        sel.addRange(range);
        try { document.execCommand('copy'); done(); } catch (_) {}
      }
    });
    el.append(toggle, copy, pre);
  }

  window.FCPlayer = { load, formatError, showError, isSafariOrIos };
})();
