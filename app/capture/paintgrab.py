"""Grab an X display each time it is painted, instead of on a timer ("Smoother
motion", issue #144).

Chrome paints on its own 60 Hz timer. x11grab at 59.94 drifts across it every
~16.7 s, and while the two nearly coincide it grabs one picture twice and misses the
next: 2-3% of frames, in bursts. Here XDamage says when something was painted and
XShm copies the picture once, so there is no second clock to drift.

Pictures go to FFmpeg on stdout as Matroska (raw BGR0). Their timestamps are the
time of day, already placed on the output's frame slots; FFmpeg's fps filter fills
the slots no picture was painted for (a 30 fps channel, a still screen).

Run by daemon.Session as the capture user:
    paintgrab.py <display> <width> <height> <rate num> <rate den> <stats fd>
A JSON line of running totals goes to the stats fd every STATS_SECONDS. Only the
standard library and X libraries Chrome itself depends on (libXdamage, libXext).
"""
import ctypes as C
import fcntl
import json
import os
import queue
import select
import struct
import sys
import threading
import time

BUFFERS = 6              # pictures in flight to FFmpeg before one is lost
STILL_SECONDS = 0.1      # an unchanged screen is still sent this often
STATS_SECONDS = 2
# A picture gets the slot its rhythm predicts while that is at most EARLY slots
# before or LATE after the time it was painted. The room is for paint jitter plus the
# one frame 60 Hz paints gain on 59.94 before Chrome holds a picture twice.
EARLY, LATE = 0.8, 1.6
# Slots every picture is moved later. Pictures are taken the moment they are painted,
# which measured ~20 ms ahead of the sound; the timer grab waits ~8 ms on average.
DELAY = 1

_P = C.c_void_p


class _Segment(C.Structure):
    _fields_ = [('shmseg', C.c_ulong), ('shmid', C.c_int), ('shmaddr', _P), ('readOnly', C.c_int)]


class _Image(C.Structure):      # the start of XImage; Xlib allocates it
    _fields_ = [('width', C.c_int), ('height', C.c_int), ('xoffset', C.c_int), ('format', C.c_int),
                ('data', _P), ('byte_order', C.c_int), ('bitmap_unit', C.c_int),
                ('bitmap_bit_order', C.c_int), ('bitmap_pad', C.c_int), ('depth', C.c_int),
                ('bytes_per_line', C.c_int), ('bits_per_pixel', C.c_int)]


def _fn(lib, name, restype, *argtypes):
    f = getattr(lib, name)
    f.restype, f.argtypes = restype, argtypes
    return f


class Screen:
    """One X display: wait for paints, copy the picture into shared memory."""

    def __init__(self, display: str, width: int, height: int):
        x11, xext = C.CDLL('libX11.so.6'), C.CDLL('libXext.so.6')
        xdamage, libc = C.CDLL('libXdamage.so.1'), C.CDLL(None, use_errno=True)
        self._pending = _fn(x11, 'XPending', C.c_int, _P)
        self._next = _fn(x11, 'XNextEvent', C.c_int, _P, _P)
        self._get = _fn(xext, 'XShmGetImage', C.c_int, _P, C.c_ulong, C.POINTER(_Image), C.c_int, C.c_int, C.c_ulong)
        self._subtract = _fn(xdamage, 'XDamageSubtract', None, _P, C.c_ulong, C.c_ulong, C.c_ulong)
        sync = _fn(x11, 'XSync', C.c_int, _P, C.c_int)
        self.dpy = _fn(x11, 'XOpenDisplay', _P, C.c_char_p)(display.encode())
        if not self.dpy:
            raise RuntimeError(f'cannot open display {display}')
        self.root = _fn(x11, 'XDefaultRootWindow', C.c_ulong, _P)(self.dpy)
        base, err = C.c_int(), C.c_int()
        if not _fn(xdamage, 'XDamageQueryExtension', C.c_int, _P, _P, _P)(self.dpy, C.byref(base), C.byref(err)):
            raise RuntimeError('the display has no DAMAGE extension')
        visual = _fn(x11, 'XDefaultVisual', _P, _P, C.c_int)(self.dpy, 0)
        depth = _fn(x11, 'XDefaultDepth', C.c_int, _P, C.c_int)(self.dpy, 0)
        create = _fn(xext, 'XShmCreateImage', C.POINTER(_Image), _P, _P, C.c_uint, C.c_int, _P,
                     C.POINTER(_Segment), C.c_uint, C.c_uint)
        attach = _fn(xext, 'XShmAttach', C.c_int, _P, C.POINTER(_Segment))
        shmget = _fn(libc, 'shmget', C.c_int, C.c_int, C.c_size_t, C.c_int)
        shmat = _fn(libc, 'shmat', _P, C.c_int, _P, C.c_int)
        shmctl = _fn(libc, 'shmctl', C.c_int, C.c_int, C.c_int, _P)
        size = width * height * 4
        self.images, self.pixels, self._segments = [], [], []
        for _ in range(BUFFERS):
            seg = _Segment()
            image = create(self.dpy, visual, depth, 2, None, C.byref(seg), width, height)   # 2 = ZPixmap
            if not image or image.contents.bytes_per_line != width * 4:
                raise RuntimeError('unexpected picture format')
            seg.shmid = shmget(0, size, 0o1600)
            addr = shmat(seg.shmid, None, 0) if seg.shmid >= 0 else None
            if addr in (None, C.c_void_p(-1).value):
                raise RuntimeError(f'no shared memory ({os.strerror(C.get_errno())})')
            seg.shmaddr = image.contents.data = addr
            attach(self.dpy, C.byref(seg))
            sync(self.dpy, 0)
            shmctl(seg.shmid, 0, None)      # freed once both sides have let go
            self._segments.append(seg)
            self.images.append(image)
            self.pixels.append(memoryview((C.c_char * size).from_address(addr)).cast('B'))
        self.damage = _fn(xdamage, 'XDamageCreate', C.c_ulong, _P, C.c_ulong, C.c_int)(self.dpy, self.root, 3)
        _fn(x11, 'XFlush', C.c_int, _P)(self.dpy)
        self.fd = _fn(x11, 'XConnectionNumber', C.c_int, _P)(self.dpy)
        self._event = (C.c_long * 24)()

    def painted(self) -> bool:
        """Whether anything was painted since the last call (damage events only)."""
        n = 0
        while self._pending(self.dpy):
            self._next(self.dpy, self._event)
            n += 1
        return n > 0

    def rearm(self) -> None:
        self._subtract(self.dpy, self.damage, 0, 0)

    def copy(self, i: int) -> None:
        if not self._get(self.dpy, self.root, self.images[i], 0, 0, 0xffffffff):
            raise RuntimeError('could not copy the screen')


class Slots:
    """Which output frame each picture belongs to."""

    def __init__(self, fps: float):
        self.fps, self.last, self.last_k, self.gap = fps, None, 0.0, 1.0

    def place(self, now: float) -> int | None:
        """The slot for a picture painted now, or None if there is none left for it."""
        k = now * self.fps + DELAY
        if self.last is None:
            self.last, self.last_k = round(k), k
            return self.last
        gap, self.last_k = k - self.last_k, k
        # The step is the average gap when that is steady (1 at 60 fps, 2 at 30),
        # else this gap (24 fps film alternates 2 and 3).
        self.gap = 0.9 * self.gap + 0.1 * min(gap, 8)
        steady = abs(self.gap - round(self.gap)) < 0.25
        slot = self.last + max(1, round(self.gap if steady else gap))
        if not -LATE <= k - slot <= EARLY:
            slot = round(k)
        if slot <= self.last:
            return None
        self.last = slot
        return slot


def _element(ident: bytes, body: bytes) -> bytes:
    return ident + (1 << 56 | len(body)).to_bytes(8, 'big') + body


def _uint(v: int) -> bytes:
    return v.to_bytes(max(1, (v.bit_length() + 7) // 8), 'big')


def matroska_header(width: int, height: int, fps: float) -> bytes:
    e = _element
    # BITMAPINFOHEADER: 32-bit uncompressed; a negative height means top row first.
    bitmap = struct.pack('<IiiHHIIiiII', 40, width, -height, 1, 32, 0, width * height * 4, 0, 0, 0, 0)
    video = e(b'\xe0', e(b'\xb0', _uint(width)) + e(b'\xba', _uint(height)))
    track = (e(b'\xd7', b'\1') + e(b'\x73\xc5', b'\1') + e(b'\x83', b'\1')
             + e(b'\x23\xe3\x83', _uint(round(1e9 / fps)))
             + e(b'\x86', b'V_MS/VFW/FOURCC') + e(b'\x63\xa2', bitmap) + video)
    return (e(b'\x1a\x45\xdf\xa3', e(b'\x42\x82', b'matroska') + e(b'\x42\x87', b'\4') + e(b'\x42\x85', b'\2'))
            + b'\x18\x53\x80\x67\x01' + b'\xff' * 7                    # Segment, length unknown
            + e(b'\x15\x49\xa9\x66', e(b'\x2a\xd7\xb1', _uint(1000)))   # timestamps in microseconds
            + e(b'\x16\x54\xae\x6b', e(b'\xae', track)))


def cluster_header(timestamp_us: int, size: int) -> bytes:
    """Everything before one picture's bytes: a cluster holding a single block."""
    stamp = _element(b'\xe7', _uint(timestamp_us))
    block = b'\xa3' + (1 << 56 | size + 4).to_bytes(8, 'big') + b'\x81\0\0\x80'
    total = len(stamp) + len(block) + size
    return b'\x1f\x43\xb6\x75' + (1 << 56 | total).to_bytes(8, 'big') + stamp + block


def main(argv: list[str]) -> None:
    display, (width, height, num, den, stats_fd) = argv[0], map(int, argv[1:6])
    fps = num / den
    screen, slots = Screen(display, width, height), Slots(fps)
    free: queue.Queue = queue.Queue()
    full: queue.Queue = queue.Queue()
    for i in range(BUFFERS):
        free.put(i)
    try:
        fcntl.fcntl(1, fcntl.F_SETPIPE_SZ, 1 << 20)
    except OSError:
        pass

    def write(data) -> None:
        view = memoryview(data)
        while view:
            view = view[os.write(1, view):]

    def writer() -> None:
        try:
            write(matroska_header(width, height, fps))
            while True:
                i, slot = full.get()
                write(cluster_header(round(slot * 1e6 / fps), width * height * 4))
                write(screen.pixels[i])
                free.put(i)
        except OSError:
            os._exit(0)         # FFmpeg is gone

    threading.Thread(target=writer, daemon=True).start()
    totals = {'painted': 0, 'lost': 0}
    last_sent, last_stats = 0.0, time.monotonic()
    painted = screen.painted()
    while True:
        if not painted:
            select.select([screen.fd], [], [], max(0.0, STILL_SECONDS - (time.time() - last_sent)))
            painted = screen.painted()
        now, tick = time.time(), time.monotonic()
        if tick - last_stats >= STATS_SECONDS:
            last_stats = tick
            try:
                os.write(stats_fd, (json.dumps(totals) + '\n').encode())
            except OSError:
                os._exit(0)     # the capture service is gone
        if not painted and 0 <= now - last_sent < STILL_SECONDS:
            continue
        totals['painted'] += painted
        screen.rearm()          # before the copy: a paint during it signals again
        try:
            i = free.get(timeout=0.05)
        except queue.Empty:     # FFmpeg is behind
            totals['lost'] += painted
            last_sent, painted = now, screen.painted()
            continue
        screen.copy(i)
        last_sent, painted = now, screen.painted()
        slot = slots.place(now)
        if slot is None:
            free.put(i)
        else:
            full.put((i, slot))


if __name__ == '__main__':
    main(sys.argv[1:])
