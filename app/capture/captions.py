"""Closed captions for Built-in Capture (issue #123, experimental).

A capture records the screen, so the page's captions never reach the output as a
track. With captions on, the session:

1. reads the playing <video>'s caption text track over DevTools (CUE_JS), with
   the track set to "hidden" so the browser loads cues without drawing them;
2. turns the cues (media time) into caption screens on the wall clock, via the
   page's currentTime and Date.now() read together;
3. pipes the encoder's MPEG-TS through cc608.TsInjector, which adds the screens
   as CEA-608 to the H.264 (no re-encode), into a second FFmpeg that writes HLS.

The encoder runs with -copyts and no mux delay, so a frame's PTS is the wall
time x11grab grabbed it (cc608.wall_clock), and page and frames share one clock.

YouTube (TV) has no text track: its captions come inside the stream and the
player draws them as page text. There CUE_JS turns the player's CC on, hides the
caption box, and logs each change of the text with Date.now(), which is already
the frames' clock. Each session turns CC off again when it ends (YT_CC_OFF_JS).
"""
from __future__ import annotations

import logging
import os
import threading

from . import cc608

logger = logging.getLogger('app.capture')

POLL_SECONDS = 1.0
LOOKAHEAD_SECONDS = 3.0     # schedule screens this far ahead (loading one takes up to ~1.5 s)
KEEP_SECONDS = 5.0          # cues ended this long ago are forgotten

# The largest playing video's caption track: which one, and its cues around now.
# Any caption track the page is drawing is switched to hidden, so captions are not
# burned into the picture as well.
CUE_JS = r"""
(() => {
  const vids = [...document.querySelectorAll('video')].filter((v) => v.readyState > 0);
  if (!vids.length) return null;
  const area = (v) => (v.clientWidth || v.videoWidth) * (v.clientHeight || v.videoHeight);
  const v = vids.sort((a, b) => area(b) - area(a))[0];
  const out = {now: Date.now() / 1000, ct: v.currentTime, rate: v.playbackRate || 1,
               paused: v.paused, track: null, cues: []};
  const tracks = [...v.textTracks].filter((t) => t.kind === 'captions' || t.kind === 'subtitles');
  const yt = !tracks.length && /(^|\.)youtube\.com$/.test(location.hostname) && v.closest('.html5-video-player');
  if (yt) {
    // YouTube (TV) has no text track: its player draws the captions it gets inside
    // the stream. Turn them on, hide them, and log each change of the text on screen.
    const st = window.__fcYt || (window.__fcYt = {log: [], last: null, clicked: 0});
    if (!document.getElementById('__fcCcHide')) {
      const s = document.createElement('style');
      s.id = '__fcCcHide';
      s.textContent = '.ytp-caption-window-container{opacity:0!important}';
      document.documentElement.appendChild(s);
    }
    const btn = document.querySelector('.ypc-captions-button, .ytp-subtitles-button');
    if (btn && btn.getAttribute('aria-pressed') === 'false' && Date.now() - st.clicked > 15000) {
      st.clicked = Date.now();
      btn.click();
    }
    const read = () => {
      const txt = [...yt.querySelectorAll('.caption-window')].map((w) =>
        [...w.querySelectorAll('.caption-visual-line')].map((l) => l.textContent.trim())
          .filter(Boolean).join('\n')).filter(Boolean).join('\n');
      if (txt !== st.last) {
        st.last = txt;
        st.log.push([Date.now() / 1000, txt]);
        if (st.log.length > 200) st.log.shift();
      }
    };
    if (st.on !== yt) {
      if (st.obs) st.obs.disconnect();
      st.obs = new MutationObserver(read);
      st.obs.observe(yt, {subtree: true, childList: true, characterData: true});
      st.on = yt;
    }
    read();
    out.track = 'page|youtube';
    out.cc = btn ? btn.getAttribute('aria-pressed') : null;
    out.dom = st.log.splice(0);
    return out;
  }
  if (!tracks.length) return out;
  let t = tracks.includes(window.__fcCcTrack) ? window.__fcCcTrack : null;
  t = t || tracks.find((x) => x.mode === 'showing')
         || tracks.find((x) => x.kind === 'captions' && /^en/i.test(x.language || ''))
         || tracks.find((x) => /^en/i.test(x.language || ''))
         || tracks.find((x) => x.kind === 'captions') || tracks[0];
  window.__fcCcTrack = t;
  for (const x of tracks) if (x.mode === 'showing') x.mode = 'hidden';
  if (t.mode !== 'hidden') t.mode = 'hidden';
  out.track = [t.kind, t.language || '', t.label || ''].join('|');
  const ct = v.currentTime;
  for (const c of (t.cues || [])) {
    if (c.endTime > ct - 1 && c.startTime < ct + 30)
      out.cues.push([c.startTime, c.endTime, c.text || '', typeof c.line === 'number' ? c.line : null]);
    if (out.cues.length >= 300) break;
  }
  return out;
})()
"""

# Undoes the YouTube branch of CUE_JS. YouTube remembers the CC button in the
# tuner's profile, so a later capture without captions would have them burned in.
YT_CC_OFF_JS = r"""
(() => {
  const st = window.__fcYt;
  if (st && st.obs) st.obs.disconnect();
  delete window.__fcYt;
  const s = document.getElementById('__fcCcHide');
  if (s) s.remove();
  const btn = document.querySelector('.ypc-captions-button, .ytp-subtitles-button');
  if (btn && btn.getAttribute('aria-pressed') === 'true') { btn.click(); return 'off'; }
  return btn ? 'was off' : 'no button';
})()
"""

DOM_HOLD_SECONDS = 4.0      # a screen read off the page shows this long unless the text changes


class ScreenBuilder:
    """Page cues (which can overlap: one per caption row) -> a sequence of
    screens, each the text of every cue showing from one cue boundary to the next."""

    def __init__(self):
        self.cues: dict[tuple, tuple] = {}
        self.done_to: float | None = None     # media time of the last screen boundary handed out
        self.last_text = ''
        self.last_ct: float | None = None

    def _text_at(self, t: float) -> str:
        on = [c for c in self.cues.values() if c[0] <= t < c[1]]
        on.sort(key=lambda c: (c[3] if c[3] is not None else 1e9, c[0]))
        return '\n'.join(c[2].strip() for c in on if c[2].strip())

    def update(self, ct: float, cues: list) -> list[tuple[float, float, str]]:
        """New screens (media start, media end, text) starting before ct + LOOKAHEAD."""
        if self.last_ct is not None and (ct < self.last_ct - 2 or ct > self.last_ct + 60):
            self.cues.clear()                   # reload or jump: start over
            self.done_to, self.last_text = None, ''
        self.last_ct = ct
        for s, e, text, line in cues:
            if e > s:
                self.cues[(round(s, 3), round(e, 3), text)] = (s, e, text, line)
        for k in [k for k, c in self.cues.items() if c[1] < ct - KEEP_SECONDS]:
            del self.cues[k]
        lo = ct - 0.5 if self.done_to is None else max(self.done_to, ct - 0.5)
        bounds = sorted({b for c in self.cues.values() for b in c[:2]})
        out = []
        if self.done_to is None:
            bounds = [lo] + [b for b in bounds if b > lo]
        for i, b in enumerate(bounds):
            if b < lo or (self.done_to is not None and b <= self.done_to) or b >= ct + LOOKAHEAD_SECONDS:
                continue
            self.done_to = b
            text = self._text_at(b)
            if text == self.last_text:
                continue
            self.last_text = text
            if not text:
                continue                         # the previous screen's end erases it
            end = next((x for x in bounds[i + 1:] if self._text_at(x) != text), None)
            if end is None:
                end = max(c[1] for c in self.cues.values() if c[0] <= b < c[1])
            out.append((b, end, text))
        return out


class CaptionPipeline:
    """One session's captions: the cue poller and the TS pump. The pump is
    restarted with each encoder (a GPU fallback starts a new one); the poller and
    the scheduler live as long as the session."""

    def __init__(self, session_id: str, evaluate, fps: float):
        self.id = session_id
        self.evaluate = evaluate          # js -> value, in the tuner's page
        self.sched = cc608.CaptionScheduler()
        self.cc_count = 10 if fps > 40 else 20
        self.builder = ScreenBuilder()
        self.track = None
        self.polls_failed = 0
        self.dom_text = ''                # page-drawn captions: the text on screen now
        self.dom_shown = ''               # ... the last screen handed to the scheduler
        self.dom_end = 0.0                # ... and when that screen ends
        self._stop = threading.Event()
        self._poller: threading.Thread | None = None

    # -- page side
    def start_poller(self) -> None:
        if self._poller is None:
            self._poller = threading.Thread(target=self._poll_loop, name=f'cc-{self.id}', daemon=True)
            self._poller.start()

    def stop(self) -> None:
        self._stop.set()
        if self.track == 'page|youtube':
            try:
                logger.info('[capture] session %s: captions: YouTube CC %s', self.id,
                            self.evaluate(YT_CC_OFF_JS))
            except Exception as e:
                logger.info('[capture] session %s: captions: could not turn YouTube CC off (%s)', self.id, e)

    def _poll_loop(self) -> None:
        while not self._stop.wait(POLL_SECONDS):
            try:
                st = self.evaluate(CUE_JS)
                self.polls_failed = 0
            except Exception as e:
                self.polls_failed += 1
                if self.polls_failed == 10:
                    logger.info('[capture] session %s: captions: page not answering (%s)', self.id, e)
                continue
            if not st:
                continue
            if st.get('track') != self.track:
                self.track = st.get('track')
                logger.info('[capture] session %s: captions: %s', self.id,
                            'reading the captions YouTube draws on the page' if self.track == 'page|youtube'
                            else f'reading track {self.track}' if self.track else 'no caption track on the page')
            if 'dom' in st:
                self._dom_update(st)
                continue
            if st.get('paused') or not st.get('cues') and not self.builder.cues:
                continue
            ct, now, rate = float(st['ct']), float(st['now']), float(st.get('rate') or 1) or 1.0
            if self.builder.last_ct is not None and (ct < self.builder.last_ct - 2):
                self.sched.reset()
            for s, e, text in self.builder.update(ct, st.get('cues') or []):
                self.sched.add_screen(now + (s - ct) / rate, now + (e - ct) / rate, text)

    def _dom_update(self, st: dict) -> None:
        """Page-drawn captions: (wall time, text) for each change since the last poll.
        The text was on screen from that moment, the same clock the frames carry.
        One screen per poll at most, the newest, so a word-by-word roll-up never
        queues more loading than the 608 stream can carry."""
        changes = st.get('dom') or []
        if changes:
            at, self.dom_text = float(changes[-1][0]), changes[-1][1]
        else:
            at = float(st['now'])
        text = self.dom_text
        if not text:
            return                     # the shown screen runs out within DOM_HOLD_SECONDS
        if text == self.dom_shown and at < self.dom_end - 2:
            return
        # A new text, or the same one about to run out: (re)load it. Reloading the
        # same words flips in an identical screen, which no one sees.
        start = at if text != self.dom_shown else float(st['now'])
        self.dom_shown, self.dom_end = text, start + DOM_HOLD_SECONDS
        self.sched.add_screen(start, self.dom_end, text, replace=True)

    def stats(self) -> dict:
        return {'track': self.track, 'screens': self.sched.screens, 'skipped': self.sched.skipped}

    # -- stream side
    def pump(self, src_fd: int, dst) -> threading.Thread:
        """Copy TS from the encoder (src_fd) to the HLS FFmpeg's stdin (dst),
        adding captions. Falls back to a plain copy if the injector fails."""
        def run():
            inj = cc608.TsInjector(self.sched, dst.write, cc_count=self.cc_count, clock=cc608.wall_clock)
            broken = False
            buf = b''
            try:
                with os.fdopen(src_fd, 'rb', buffering=0) as src:
                    while True:
                        data = src.read(cc608.TS * 128)
                        if not data:
                            break
                        if broken:
                            dst.write(data)
                            continue
                        buf += data
                        n = len(buf) // cc608.TS * cc608.TS
                        try:
                            for i in range(0, n, cc608.TS):
                                inj.feed(buf[i:i + cc608.TS])
                        except Exception:
                            logger.exception('[capture] session %s: captions: injector failed; '
                                             'passing the video through without them', self.id)
                            broken = True
                            dst.write(buf[i:])      # frames the injector was holding are lost: a blip
                        buf = buf[n:]
                    if not broken:
                        inj.flush()
            except (BrokenPipeError, ValueError, OSError):
                pass                                    # the HLS FFmpeg went away
            finally:
                try:
                    dst.close()
                except OSError:
                    pass
        th = threading.Thread(target=run, name=f'cc-pump-{self.id}', daemon=True)
        th.start()
        return th
