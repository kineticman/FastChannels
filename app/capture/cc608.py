"""CEA-608 caption injector for capture output (issue #123, prototype).

Sits between the capture encoder and the HLS muxer as an MPEG-TS filter:

    ffmpeg ... -f mpegts pipe:1 | cc608 | ffmpeg -f mpegts -i pipe:0 -c copy -f hls ...

For every H.264 access unit it inserts an SEI NAL (ATSC A/53 "GA94" cc_data)
carrying one CEA-608 byte pair for CC1. Nothing is decoded or re-encoded, so it
works the same after x264, VA-API or NVENC.

Captions are pop-on: each cue is loaded into non-displayed memory ahead of its
start, flipped on screen (EOC) at its start time and erased (EDM) at its end.
Times are on the video's PTS clock, in seconds.

B-frames: decoders hand cc_data out in display order, so the byte pairs must be
assigned in display (PTS) order, not in the decode order frames arrive in. A
small window of access units is held back to do that.
"""
from __future__ import annotations

import functools
import re
import sys
import threading
import unicodedata
from collections import deque

# ---------------------------------------------------------------- CEA-608 bytes

def _odd(b: int) -> int:
    """Set bit 7 so the byte has odd parity."""
    return b | 0x80 if bin(b & 0x7F).count('1') % 2 == 0 else b & 0x7F


NULL_PAIR = (0x80, 0x80)

# Miscellaneous control codes, CC1 / field 1 (first byte 0x14).
RCL, BS, EDM, ENM, EOC = 0x20, 0x21, 0x2C, 0x2E, 0x2F

# Preamble address codes: row -> (first byte, base second byte), CC1.
_PAC_ROW = {
    1: (0x11, 0x40), 2: (0x11, 0x60), 3: (0x12, 0x40), 4: (0x12, 0x60),
    5: (0x15, 0x40), 6: (0x15, 0x60), 7: (0x16, 0x40), 8: (0x16, 0x60),
    9: (0x17, 0x40), 10: (0x17, 0x60), 11: (0x10, 0x40), 12: (0x13, 0x40),
    13: (0x13, 0x60), 14: (0x14, 0x40), 15: (0x14, 0x60),
}

# Characters of the basic set that differ from ASCII.
_BASIC = {'á': 0x2A, 'é': 0x5C, 'í': 0x5E, 'ó': 0x5F, 'ú': 0x60, 'ç': 0x7B,
          '÷': 0x7C, 'Ñ': 0x7D, 'ñ': 0x7E, '█': 0x7F}
_ASCII_TAKEN = set('*\\^_`{|}~')       # these positions hold the letters above
# Special North American set: two-byte codes 0x11 0x30-0x3F.
_SPECIAL = {'®': 0x30, '°': 0x31, '½': 0x32, '¿': 0x33, '™': 0x34, '¢': 0x35,
            '£': 0x36, '♪': 0x37, 'à': 0x38, 'è': 0x3A, 'â': 0x3B, 'ê': 0x3C,
            'î': 0x3D, 'ô': 0x3E, 'û': 0x3F}
_FALLBACK = {'*': '#', '\\': '/', '^': "'", '_': '-', '`': "'", '{': '(', '}': ')',
             '|': '!', '~': '-', '‘': "'", '’': "'", '“': '"', '”': '"', '–': '-',
             '—': '-', '…': '...'}

COLS, MAX_ROWS = 32, 4


def _ctrl(code: int) -> list[tuple[int, int]]:
    """A control code, sent twice as 608 decoders expect."""
    pair = (_odd(0x14), _odd(code))
    return [pair, pair]


def _pac(row: int, col: int) -> list[tuple[int, int]]:
    """Position the cursor: PAC indent (multiples of 4) plus a tab offset."""
    b1, base = _PAC_ROW[row]
    out = [(_odd(b1), _odd(base | 0x10 | ((col // 4) << 1)))] * 2
    if col % 4:
        out += [(_odd(0x17), _odd(0x20 + col % 4))] * 2
    return out


def _clean(text: str) -> str:
    text = re.sub(r'<[^>]*>', '', text)                    # WebVTT tags
    text = text.replace('&amp;', '&').replace('&lt;', '<').replace('&gt;', '>').replace('&nbsp;', ' ')
    return text


def _char_items(line: str) -> list[tuple[str, int, int]]:
    """('b', byte, 0) for basic-set chars, ('s', b1, b2) for two-byte specials."""
    items = []
    for ch in line:
        if ch in _SPECIAL:
            items.append(('s', 0x11, _SPECIAL[ch]))
            continue
        if ch in _BASIC:
            items.append(('b', _BASIC[ch], 0))
            continue
        if ch in _FALLBACK:
            ch = _FALLBACK[ch]
        for c in ch:
            if not (0x20 <= ord(c) < 0x7F) or c in _ASCII_TAKEN:
                c = unicodedata.normalize('NFKD', c).encode('ascii', 'ignore').decode()[:1] or '?'
                if c in _ASCII_TAKEN:
                    c = '?'
            items.append(('b', ord(c), 0))
    return items


def _text_pairs(line: str) -> list[tuple[int, int]]:
    out, pending = [], None
    for kind, a, b in _char_items(line):
        if kind == 'b':
            if pending is None:
                pending = a
            else:
                out.append((_odd(pending), _odd(a)))
                pending = None
        else:
            if pending is not None:
                out.append((_odd(pending), 0x80))
                pending = None
            out += [(_odd(a), _odd(b))] * 2          # control-like: sent twice
    if pending is not None:
        out.append((_odd(pending), 0x80))
    return out


def _wrap(text: str) -> list[str]:
    lines = []
    for para in _clean(text).splitlines():
        words, cur = para.split(), ''
        for w in words:
            while len(w) > COLS:                      # a word longer than a row
                if cur:
                    lines.append(cur)
                    cur = ''
                lines.append(w[:COLS])
                w = w[COLS:]
            if not cur:
                cur = w
            elif len(cur) + 1 + len(w) <= COLS:
                cur += ' ' + w
            else:
                lines.append(cur)
                cur = w
        if cur:
            lines.append(cur)
    return lines[-MAX_ROWS:]


def load_pairs(text: str) -> list[tuple[int, int]]:
    """Byte pairs that load `text` into non-displayed memory (pop-on), centred at the bottom."""
    lines = _wrap(text)
    out = _ctrl(RCL) + _ctrl(ENM)
    first_row = 15 - len(lines) + 1
    for i, line in enumerate(lines):
        out += _pac(first_row + i, max(0, (COLS - len(line)) // 2))
        out += _text_pairs(line)
    return out


# ---------------------------------------------------------------- scheduling

class CaptionScheduler:
    """Turns timed caption screens into one 608 byte pair per video frame, in
    display order. Times are seconds on whatever clock the injector gives frames.

    Screens are added (from any thread) in start order; each replaces the one
    before it. Loading a screen takes a frame per two characters, so one that is
    already over by the time it could be loaded is skipped rather than shown
    late, and the captions never fall further and further behind."""

    def __init__(self):
        self._lock = threading.Lock()
        self._pending: deque[tuple[float, float, str]] = deque()
        self._items: deque[tuple[float | None, tuple[int, int]]] = deque()  # (not_before, pair)
        self._loading_end = 0.0        # end of the screen in self._items
        self._shown_end: float | None = None
        self._last_start = float('-inf')
        self._last_pair = NULL_PAIR
        self.screens = self.skipped = 0

    def add_screen(self, start: float, end: float, text: str, replace: bool = False) -> None:
        """replace: drop screens still waiting to load, so this one is next (text read
        off a page arrives late already; a queue of stale screens would only lag more)."""
        if end <= start or not _wrap(text):
            return
        with self._lock:
            if start < self._last_start:
                return
            self._last_start = start
            if replace:
                self._pending.clear()
            self._pending.append((start, end, text))

    def reset(self) -> None:
        """Forget queued screens (the page's timeline jumped)."""
        with self._lock:
            self._pending.clear()
            self._last_start = float('-inf')

    def next_pair(self, t: float) -> tuple[int, int]:
        """The pair for the frame shown at `t`. Call in display order."""
        with self._lock:
            pair = self._next(t)
            self._last_pair = pair
            return pair

    def _next(self, t: float) -> tuple[int, int]:
        if not self._items:
            while self._pending:
                start, end, text = self._pending.popleft()
                if end <= t + 0.3:
                    self.skipped += 1
                    continue
                self._items.extend((None, p) for p in load_pairs(text))
                self._items.extend((start, p) for p in _ctrl(EOC))
                self._loading_end = end
                self.screens += 1
                break
        # The screen on show is over: erase it, unless the next is about to flip in.
        # Never between the two copies of a repeated code.
        second_copy = bool(self._items) and self._items[0][1] == self._last_pair
        if self._shown_end is not None and t >= self._shown_end and not second_copy:
            self._shown_end = None
            flip = next((nb for nb, p in self._items if nb is not None), None)
            if flip is None or flip > t + 0.1:
                self._items.extendleft([(None, _ctrl(EDM)[0])] * 2)
        if not self._items:
            return NULL_PAIR
        not_before, pair = self._items[0]
        if not_before is not None and t < not_before:
            return NULL_PAIR
        if not_before is not None and t >= self._loading_end and pair != self._last_pair:
            # Loaded too late to flip on: over already. Drop it (the next load
            # overwrites the memory) and move on to the next screen.
            self._items.clear()
            self.skipped += 1
            return self._next(t)
        self._items.popleft()
        if not_before is not None:                  # an EOC: the screen is on show
            self._shown_end = self._loading_end
        return pair


# ---------------------------------------------------------------- H.264 SEI

@functools.lru_cache(maxsize=512)
def _sei_nal(pair: tuple[int, int], cc_count: int) -> bytes:
    """An SEI NAL (with start code) holding A/53 cc_data: the pair for field 1,
    padding for field 2 and the rest of the cc_count slots."""
    cc = bytearray([0x40 | cc_count, 0xFF])             # process_cc_data_flag, em_data
    cc += bytes([0xFC, pair[0], pair[1]])               # valid, field 1
    cc += bytes([0xFD, 0x80, 0x80])                     # valid, field 2, null
    for _ in range(cc_count - 2):
        cc += bytes([0xFA, 0x00, 0x00])                 # not valid, DTVCC padding
    cc.append(0xFF)                                     # marker_bits
    payload = bytes([0xB5, 0x00, 0x31]) + b'GA94' + bytes([0x03]) + bytes(cc)
    rbsp = bytearray([0x04])                            # payload type 4: T.35 user data
    size = len(payload)
    while size >= 255:
        rbsp.append(0xFF)
        size -= 255
    rbsp.append(size)
    rbsp += payload
    rbsp.append(0x80)                                   # rbsp_trailing_bits
    # Emulation prevention.
    out, zeros = bytearray(), 0
    for b in rbsp:
        if zeros >= 2 and b <= 3:
            out.append(3)
            zeros = 0
        out.append(b)
        zeros = zeros + 1 if b == 0 else 0
    return b'\x00\x00\x00\x01\x06' + bytes(out)


_START = re.compile(b'\x00\x00\x01')


def insert_sei(au: bytes, sei: bytes) -> bytes:
    """Put `sei` just before the first slice NAL of an Annex B access unit."""
    for m in _START.finditer(au):
        i = m.end()
        if i < len(au) and (au[i] & 0x1F) in (1, 5):
            at = m.start() - 1 if m.start() > 0 and au[m.start() - 1] == 0 else m.start()
            return au[:at] + sei + au[at:]
    return au


# ---------------------------------------------------------------- MPEG-TS

TS = 188
PTS_WRAP = 2 ** 33 / 90000.0      # seconds


def wall_clock(pts: int) -> float:
    """Wall time of a frame from a capture encoded with -copyts: x11grab stamps
    frames with the wall clock, which MPEG-TS keeps modulo 2^33 ticks (26.5 h).
    The frame was grabbed moments ago, so the nearest wrap is the right one."""
    import time
    t = pts / 90000.0
    return t + round((time.time() - t) / PTS_WRAP) * PTS_WRAP


class TsInjector:
    """Feeds 188-byte TS packets through, adding cc_data to the H.264 PID.

    `cc_count`: 20 for 29.97/30 fps, 10 for 59.94/60 (the A/53 9600 bit/s budget)."""

    REORDER = 8      # access units held back to assign pairs in display order

    def __init__(self, scheduler: CaptionScheduler, write, cc_count: int = 20, clock=None):
        self.sched, self.write, self.cc_count = scheduler, write, cc_count
        self.clock = clock or (lambda pts: pts / 90000.0)
        self.pmt_pid = None
        self.video_pid = None
        self.cur = None              # PES being collected: [first packet af bytes, payload bytearray]
        self.window: list[dict] = []
        self.cc = None
        self.first_pts = None
        self.last_t = None
        self.aus = 0

    # -- packets in
    def feed(self, pkt: bytes) -> None:
        if pkt[0] != 0x47:
            raise ValueError('lost TS sync')
        pid = ((pkt[1] & 0x1F) << 8) | pkt[2]
        pusi = bool(pkt[1] & 0x40)
        afc = (pkt[3] >> 4) & 3
        off = 4
        af = b''
        if afc & 2:
            af = pkt[4:5 + pkt[4]]
            off = 5 + pkt[4]
        payload = pkt[off:] if afc & 1 else b''
        if pid == 0 and pusi and self.pmt_pid is None:
            self._pat(payload)
        elif pid == self.pmt_pid and pusi and self.video_pid is None:
            self._pmt(payload)
        if pid != self.video_pid or self.video_pid is None:
            self.write(pkt)
            return
        if self.cc is None:
            self.cc = pkt[3] & 0x0F
        if pusi:
            self._close_pes()
            self.cur = [af, bytearray(payload)]
        elif self.cur is not None:
            self.cur[1] += payload

    def flush(self) -> None:
        self._close_pes()
        while self.window:
            self._assign()
            self._emit_ready(force=True)

    # -- tables
    def _pat(self, p: bytes) -> None:
        s = p[1 + p[0]:]
        n = ((s[1] & 0x0F) << 8 | s[2]) - 9
        for i in range(8, 8 + n, 4):
            prog = s[i] << 8 | s[i + 1]
            if prog:
                self.pmt_pid = (s[i + 2] & 0x1F) << 8 | s[i + 3]
                return

    def _pmt(self, p: bytes) -> None:
        s = p[1 + p[0]:]
        end = 3 + ((s[1] & 0x0F) << 8 | s[2]) - 4
        i = 12 + ((s[10] & 0x0F) << 8 | s[11])
        while i < end:
            st, pid = s[i], (s[i + 1] & 0x1F) << 8 | s[i + 2]
            if st == 0x1B:
                self.video_pid = pid
                return
            i += 5 + ((s[i + 3] & 0x0F) << 8 | s[i + 4])

    # -- PES
    def _close_pes(self) -> None:
        if not self.cur:
            return
        af, pes = self.cur
        self.cur = None
        if pes[:3] != b'\x00\x00\x01' or len(pes) < 9:
            self.window.append({'af': af, 'pes': bytes(pes), 'pts': None, 'pair': NULL_PAIR})
        else:
            pts = None
            if pes[7] & 0x80:
                b = pes[9:14]
                pts = ((b[0] >> 1) & 7) << 30 | b[1] << 22 | (b[2] >> 1) << 15 | b[3] << 7 | b[4] >> 1
            self.window.append({'af': af, 'pes': bytes(pes), 'pts': pts, 'pair': None})
        self.aus += 1
        if len(self.window) > self.REORDER:
            self._assign()
            self._emit_ready()

    def _assign(self) -> None:
        """Give the next display-order frame in the window its pair."""
        todo = [w for w in self.window if w['pair'] is None]
        if not todo:
            return
        # Display order, measured from the oldest frame held so a PTS wrap
        # (2^33 ticks) inside the window doesn't put the post-wrap frames first.
        base = todo[0]['pts']
        half = 1 << 32
        w = min(todo, key=lambda x: ((x['pts'] - base + half) % (1 << 33)) - half)
        if self.first_pts is None:
            self.first_pts = w['pts']
        t = self.clock(w['pts'])
        self.last_t = t
        w['pair'] = self.sched.next_pair(t)

    def _emit_ready(self, force: bool = False) -> None:
        while self.window and (self.window[0]['pair'] is not None):
            w = self.window.pop(0)
            self._emit(w)
        if force and self.window and all(x['pair'] is not None for x in self.window):
            for w in self.window:
                self._emit(w)
            self.window.clear()

    def _emit(self, w: dict) -> None:
        pes = w['pes']
        if w['pts'] is not None:
            hlen = 9 + pes[8]
            au = insert_sei(pes[hlen:], _sei_nal(w['pair'], self.cc_count))
            head = bytearray(pes[:hlen])
            body_len = len(head) - 6 + len(au)
            if (head[4] << 8 | head[5]) != 0:
                body = body_len if body_len <= 0xFFFF else 0
                head[4], head[5] = body >> 8, body & 0xFF
            pes = bytes(head) + au
        self._packetize(w['af'], pes)

    def _packetize(self, af: bytes, pes: bytes) -> None:
        pos, first = 0, True
        while pos < len(pes):
            a = af if first and af else b''
            room = TS - 4 - len(a)
            chunk = pes[pos:pos + room]
            pos += len(chunk)
            short = room - len(chunk)
            if short:                                    # stuffing in the adaptation field
                if a:
                    a = bytes([a[0] + short]) + a[1:] + b'\xFF' * short
                elif short == 1:
                    a = b'\x00'
                else:
                    a = bytes([short - 1, 0x00]) + b'\xFF' * (short - 2)
            afc = (0x30 if a else 0x10)
            hdr = bytes([0x47, (0x40 if first else 0) | (self.video_pid >> 8), self.video_pid & 0xFF,
                         afc | self.cc])
            self.cc = (self.cc + 1) & 0x0F
            pkt = hdr + a + chunk
            assert len(pkt) == TS, len(pkt)
            self.write(pkt)
            first = False


# ---------------------------------------------------------------- CLI (testing)

def _srt_cues(path: str):
    def t(s):
        h, m, rest = s.replace(',', '.').split(':')
        return int(h) * 3600 + int(m) * 60 + float(rest)
    block = re.compile(r'(\d+:\d+:[\d.,]+)\s*-->\s*(\d+:\d+:[\d.,]+)[^\n]*\n(.*?)(?:\n\s*\n|\Z)', re.S)
    for m in block.finditer(open(path, encoding='utf-8-sig').read()):
        yield t(m[1]), t(m[2]), m[3].strip()


def main(argv=None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description='Add CEA-608 captions to an MPEG-TS H.264 stream (stdin -> stdout).')
    ap.add_argument('--srt', help='cues, timed from the first video frame')
    ap.add_argument('--cc-count', type=int, default=20, help='20 for ~30 fps, 10 for ~60 fps')
    a = ap.parse_args(argv)
    sched = CaptionScheduler()
    out = sys.stdout.buffer
    inj = TsInjector(sched, out.write, cc_count=a.cc_count)
    cues = list(_srt_cues(a.srt)) if a.srt else []
    inp = sys.stdin.buffer
    buf = b''
    loaded = 0
    while True:
        data = inp.read(TS * 64)
        if not data:
            break
        buf += data
        n = len(buf) // TS * TS
        for i in range(0, n, TS):
            inj.feed(buf[i:i + TS])
            # Cues are timed from the first frame; hand them over ~10 s ahead,
            # as a page's text track would have them.
            if inj.first_pts is not None:
                base = inj.first_pts / 90000.0
                while loaded < len(cues) and base + cues[loaded][0] < inj.last_t + 10:
                    s, e, txt = cues[loaded]
                    sched.add_screen(base + s, base + e, txt)
                    loaded += 1
        buf = buf[n:]
        out.flush()
    inj.flush()
    out.flush()
    return 0


if __name__ == '__main__':
    sys.exit(main())
