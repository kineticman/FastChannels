"""DASH manifest fixes shared by the sources whose manifest FastChannels serves.

Segmented WebVTT captions
-------------------------
Some packagers (Bolt: CNN TVE, HBO Max) carry captions as a standalone
``text/vtt`` AdaptationSet of plain .vtt *segments* (SegmentTemplate). Media3
(FastChannels Player) can't play that (forum post 4459, 2026-12-18):

- It treats standalone text as one file. Its SubtitleExtractor parses the first
  segment; for every later one it skips the new data and replays the first
  segment's cues (SubtitleExtractor.seek -> STATE_SEEKING -> writeToOutput). So
  a tune shows ~3 s of captions, the first segment doubled, then nothing.
- It also ignores @presentationTimeOffset on standalone text (DASH-IF
  "Standalone Text Timing"), and Bolt's timelines need it: the first segment
  lands ~57 years into the period and the player stops loading text at all.

fix_segmented_webvtt() turns such an AdaptationSet into fragmented MP4 WebVTT
(``application/mp4``, codecs ``wvtt``, ISO/IEC 14496-30), the standard way to
segment WebVTT in DASH: an init segment from /play/dash-text/init/<ts>.mp4 and
each media segment fetched from the packager and repackaged by
/play/dash-text/... (vtt_to_wvtt_segment). The timeline and
@presentationTimeOffset are left as they are; MP4 text is timed like audio and
video, so the offset applies. Nothing here is CNN- or HBO-specific: any source
that serves its manifest can call it.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import re
import struct
from urllib.parse import urljoin
from xml.sax.saxutils import escape as _xml_escape, unescape as _xml_unescape

from flask import current_app

_PERIOD_RE = re.compile(r'<Period\b.*?</Period>', re.S)
_ADAPTATION_RE = re.compile(r'<AdaptationSet\b.*?</AdaptationSet>', re.S)
_BASEURL_RE = re.compile(r'<BaseURL[^>]*>([^<]*)</BaseURL>')
_TEMPLATE_RE = re.compile(r'<SegmentTemplate\b[^>]*>')
_SEG_FILE_RE = re.compile(r'^[\w.$-]+\.vtt$')
_CUE_LINE_RE = re.compile(
    r'^\s*(\d+):(\d{2}):(\d{2})\.(\d{3})\s+-->\s+(\d+):(\d{2}):(\d{2})\.(\d{3})(.*)$')


def _attr(tag: str, name: str) -> str | None:
    m = re.search(r'\b%s="([^"]*)"' % name, tag)
    return m.group(1) if m else None


def _sign(prefix: str, timescale: int) -> str:
    key = (current_app.secret_key or 'fastchannels').encode()
    return hmac.new(key, f'wvtt|{timescale}|{prefix}'.encode(), hashlib.sha256).hexdigest()[:32]


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip('=')


def _unb64(text: str) -> str:
    return base64.urlsafe_b64decode(text + '=' * (-len(text) % 4)).decode()


def absolutize_segment_urls(manifest_text: str, upstream_url: str) -> str:
    """Make relative media/initialization templates absolute against the
    manifest's own URL, in Periods that have no <BaseURL>.

    For manifests with no BaseURL whose segment paths are relative to the
    manifest URL (Bolt: the path carries the CDN token). A client that resolves
    them against the URL it requested instead of the 302's target (ffmpeg's
    dash demuxer does) would send every segment request to us. Not an injected
    <BaseURL>: the token path has '&'s, and ffmpeg re-parses BaseURL text as
    XML and drops it. Server-inserted ad periods carry their own <BaseURL>
    (another CDN) and are left alone; skipping the whole manifest when any
    BaseURL appeared broke every content period from the first ad break on
    (CNN, 2026-11-13)."""
    head, _, _ = manifest_text.partition('<Period')
    if re.search(r'<BaseURL\b', head):
        return manifest_text

    def _abs(m):
        path = _xml_unescape(m.group(2))
        if re.match(r'https?://', path):
            return m.group(0)
        return f'{m.group(1)}="{_xml_escape(urljoin(upstream_url, path), {chr(34): "&quot;"})}"'

    def _period(m):
        if re.search(r'<BaseURL\b', m.group(0)):
            return m.group(0)
        return re.sub(r'\b(media|initialization)="([^"]*)"', _abs, m.group(0))

    return _PERIOD_RE.sub(_period, manifest_text)


def fix_segmented_webvtt(manifest_text: str, upstream_url: str, host_url: str) -> str:
    """Rewrite standalone, segmented text/vtt AdaptationSets as fragmented MP4
    WebVTT served by /play/dash-text (see the module docstring). host_url is
    this server's base URL (request.host_url). Anything it doesn't recognise
    is left as it was."""
    head, _, _ = manifest_text.partition('<Period')
    mpd_base = _BASEURL_RE.search(head)
    mpd_base_url = urljoin(upstream_url, _xml_unescape(mpd_base.group(1).strip())) if mpd_base else upstream_url
    host = host_url.rstrip('/')

    def _period(pm):
        period = pm.group(0)
        first_set = period.find('<AdaptationSet')
        period_base = _BASEURL_RE.search(period[:first_set if first_set >= 0 else len(period)])
        period_base_url = (urljoin(mpd_base_url, _xml_unescape(period_base.group(1).strip()))
                           if period_base else mpd_base_url)

        def _set(am):
            block = am.group(0)
            if '<BaseURL' in block or 'text/vtt' not in block:
                return block
            opening = block[:block.find('>') + 1]
            reps = re.findall(r'<Representation\b[^>]*>', block)
            mime = _attr(opening, 'mimeType') or next(
                (_attr(r, 'mimeType') for r in reps if _attr(r, 'mimeType')), None)
            if mime != 'text/vtt' or len(reps) != 1:
                return block
            tm = _TEMPLATE_RE.search(block)
            if not tm:
                return block
            template = tm.group(0)
            media = _attr(template, 'media')
            if not media or _attr(template, 'initialization'):
                return block
            media_url = urljoin(period_base_url, _xml_unescape(media))
            prefix, _, tail = media_url.rpartition('/')
            if not _SEG_FILE_RE.match(tail) or not prefix.startswith(('http://', 'https://')):
                return block
            timescale = int(_attr(template, 'timescale') or 1)
            sig = _sign(prefix, timescale)
            new_media = f'{host}/play/dash-text/{sig}/{timescale}/{_b64(prefix)}/{tail}?t=$Time$'
            new_init = f'{host}/play/dash-text/init/{timescale}.mp4'
            new_template = template.replace(
                f'media="{media}"', f'media="{_xml_escape(new_media)}" initialization="{new_init}"')
            block = block.replace(template, new_template, 1)
            block = block.replace('mimeType="text/vtt"', 'mimeType="application/mp4"')
            rep = re.search(r'<Representation\b[^>]*>', block).group(0)
            if not _attr(rep, 'codecs') and 'codecs="wvtt"' not in block[:block.find('>') + 1]:
                block = block.replace(rep, rep.replace('<Representation', '<Representation codecs="wvtt"', 1), 1)
            return block

        return _ADAPTATION_RE.sub(_set, period)

    return _PERIOD_RE.sub(_period, manifest_text)


def segment_source(sig: str, timescale: int, prefix_b64: str, filename: str) -> str | None:
    """The upstream URL of one /play/dash-text segment, or None if the request
    isn't one a manifest of ours named."""
    if not _SEG_FILE_RE.match(filename) or '$' in filename:
        return None
    try:
        prefix = _unb64(prefix_b64)
    except Exception:
        return None
    if not prefix.startswith(('http://', 'https://')):
        return None
    if not hmac.compare_digest(sig, _sign(prefix, timescale)):
        return None
    return f'{prefix}/{filename}'


# ── fragmented MP4 WebVTT (ISO/IEC 14496-30) ────────────────────────────────

def _box(kind: bytes, payload: bytes = b'') -> bytes:
    return struct.pack('>I4s', 8 + len(payload), kind) + payload


def _full(kind: bytes, version: int, flags: int, payload: bytes = b'') -> bytes:
    return _box(kind, struct.pack('>I', (version << 24) | flags) + payload)


_MATRIX = struct.pack('>9I', 0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000)


def wvtt_init_segment(timescale: int) -> bytes:
    """The init segment of a one-track WebVTT fragmented MP4."""
    mvhd = _full(b'mvhd', 0, 0, struct.pack('>IIII', 0, 0, timescale, 0)
                 + struct.pack('>IH', 0x00010000, 0x0100) + b'\0' * 10 + _MATRIX
                 + b'\0' * 24 + struct.pack('>I', 2))
    tkhd = _full(b'tkhd', 0, 3, struct.pack('>IIIII', 0, 0, 1, 0, 0) + b'\0' * 8
                 + struct.pack('>hhhH', 0, 0, 0, 0) + _MATRIX + struct.pack('>II', 0, 0))
    lang = ((ord('e') - 0x60) << 10) | ((ord('n') - 0x60) << 5) | (ord('g') - 0x60)
    mdhd = _full(b'mdhd', 0, 0, struct.pack('>IIIIHH', 0, 0, timescale, 0, lang, 0))
    hdlr = _full(b'hdlr', 0, 0, struct.pack('>I4s', 0, b'text') + b'\0' * 12 + b'WebVTT\0')
    dinf = _box(b'dinf', _full(b'dref', 0, 0, struct.pack('>I', 1) + _full(b'url ', 0, 1)))
    wvtt = _box(b'wvtt', b'\0' * 6 + struct.pack('>H', 1) + _box(b'vttC', b'WEBVTT'))
    stbl = _box(b'stbl', _full(b'stsd', 0, 0, struct.pack('>I', 1) + wvtt)
                + _full(b'stts', 0, 0, struct.pack('>I', 0))
                + _full(b'stsc', 0, 0, struct.pack('>I', 0))
                + _full(b'stsz', 0, 0, struct.pack('>II', 0, 0))
                + _full(b'stco', 0, 0, struct.pack('>I', 0)))
    minf = _box(b'minf', _full(b'nmhd', 0, 0) + dinf + stbl)
    trak = _box(b'trak', tkhd + _box(b'mdia', mdhd + hdlr + minf))
    mvex = _box(b'mvex', _full(b'trex', 0, 0, struct.pack('>IIIII', 1, 1, 0, 0, 0)))
    ftyp = _box(b'ftyp', b'iso6' + struct.pack('>I', 0) + b'iso6dashcmfc')
    return ftyp + _box(b'moov', mvhd + trak + mvex)


def _parse_cues(vtt: str) -> list[tuple[int, int, str, str]]:
    """(start_ms, end_ms, settings, text) of each cue in a WebVTT file."""
    cues = []
    lines = vtt.replace('\r\n', '\n').replace('\r', '\n').split('\n')
    i = 0
    while i < len(lines):
        m = _CUE_LINE_RE.match(lines[i])
        if not m:
            i += 1
            continue
        g = [int(x) for x in m.groups()[:8]]
        start = ((g[0] * 60 + g[1]) * 60 + g[2]) * 1000 + g[3]
        end = ((g[4] * 60 + g[5]) * 60 + g[6]) * 1000 + g[7]
        settings = m.group(9).strip()
        i += 1
        text = []
        while i < len(lines) and lines[i].strip():
            text.append(lines[i])
            i += 1
        if end > start and text:
            cues.append((start, end, settings, '\n'.join(text)))
    return cues


def vtt_to_wvtt_segment(vtt: str, start: int, timescale: int, sequence: int) -> bytes:
    """One WebVTT segment as a fragmented MP4 media segment starting at media
    time `start` (the segment's S@t, in `timescale` units, on the cue clock).

    Each sample covers an interval in which the same cues are on screen; an
    interval with none is an empty cue (vtte). The packager splits cues at
    segment boundaries, so the samples run from `start` to the last cue's end;
    anything before `start` is cut off."""
    def units(ms: int) -> int:
        return ms * timescale // 1000

    cues = [(max(units(s), start), units(e), st, tx) for s, e, st, tx in _parse_cues(vtt)]
    cues = [c for c in cues if c[1] > c[0]]
    points = sorted({start} | {c[0] for c in cues} | {c[1] for c in cues})
    samples = []
    for a, b in zip(points, points[1:]):
        active = [c for c in cues if c[0] <= a and c[1] >= b]
        if active:
            data = b''.join(
                _box(b'vttc', (_box(b'sttg', c[2].encode()) if c[2] else b'')
                     + _box(b'payl', c[3].encode()))
                for c in active)
        else:
            data = _box(b'vtte')
        samples.append((b - a, data))
    if not samples:
        samples = [(max(timescale // 1000, 1), _box(b'vtte'))]

    def moof(data_offset: int) -> bytes:
        trun = _full(b'trun', 0, 0x000301, struct.pack('>Ii', len(samples), data_offset)
                     + b''.join(struct.pack('>II', d, len(s)) for d, s in samples))
        traf = _box(b'traf', _full(b'tfhd', 0, 0x020000, struct.pack('>I', 1))
                    + _full(b'tfdt', 1, 0, struct.pack('>Q', start)) + trun)
        return _box(b'moof', _full(b'mfhd', 0, 0, struct.pack('>I', sequence & 0xFFFFFFFF)) + traf)

    head = moof(0)
    head = moof(len(head) + 8)
    return head + _box(b'mdat', b''.join(s for _, s in samples))
