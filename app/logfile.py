"""
Shared log-file setup for Flask app and RQ worker.
Both processes write to the same file so /admin/logs can show everything.
"""
import fcntl
import logging
import os
import re
from collections import deque
from datetime import datetime
from logging.handlers import RotatingFileHandler
from .debug_flag import debug_logging_cached
from .timezone_utils import current_zoneinfo

LOG_PATH = os.environ.get('LOG_FILE', '/tmp/fastchannels.log')
LOG_MAX_BYTES = int(os.environ.get('LOG_MAX_BYTES', str(5 * 1024 * 1024)))
LOG_BACKUP_COUNT = int(os.environ.get('LOG_BACKUP_COUNT', '3'))


class _TimezoneFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created, tz=current_zoneinfo())
        if datefmt:
            return dt.strftime(datefmt)
        return f"{dt.strftime('%Y-%m-%d %H:%M:%S')},{int(record.msecs):03d}"


_FORMATTER = _TimezoneFormatter('%(asctime)s %(levelname)-8s %(name)s: %(message)s')


# What a debug line must not carry into a log someone pastes into a forum.
# A playlist or custom stream can keep its key anywhere in a URL, so every URL is
# cut to scheme, host and file type.
_URL_RE = re.compile(r"""(https?://)(?:[^/\s'"@]+@)?([^/\s'"?#]*)([/?#][^\s'"]*)?""")
_FILE_TYPE_RE = re.compile(r'\.(m3u8|m3u|mpd|ts|m4s|mp4|aac|vtt|json|xml|key|jpg|png)$', re.IGNORECASE)
_SECRET_PATTERNS = tuple((re.compile(pattern, re.IGNORECASE), repl) for pattern, repl in (
    (r"""(with url: )/[^\s'"]*""", r'\1/…'),                                 # requests' error text
    (r"""\?[\w.%\[\]~-]+=[^\s'"]*""", '?[redacted]'),                        # relative URL's query
    (r"""/(live|movie|series|timeshift)/[^/\s'"]+/[^/\s'"]+/""", r'/\1/[redacted]/[redacted]/'),  # Xtream
    (r"""\b(hdnts|hdntl|hdnea)=[^/\s'"]+""", r'\1=[redacted]'),              # Akamai token in a path
    (r'\beyJ[\w-]{8,}\.[\w-]+\.[\w-]*', '[redacted-token]'),                 # JWT
    (r'\b(Bearer)\s+[\w.~+/=-]{8,}', r'\1 [redacted]'),
    # token=..., csrf=..., 'password': '...' and the like
    (r"""((?:token|csrf|passw(?:or)?d|secret|cookie|authorization|api[_-]?key|session[_-]?id)"""
     r"""(?:["']?\s*=\s*["']?|["']\s*:\s*["']))(?!\[redacted)[^\s'",}&;]{6,}""", r'\1[redacted]'),
))


def _short_url(match) -> str:
    scheme, host, rest = match.group(1), match.group(2), match.group(3) or ''
    # Punctuation that belongs to the sentence around the URL.
    tail = rest[len(rest.rstrip(').,:;]')):]
    rest = rest[:len(rest) - len(tail)]
    if rest in ('', '/'):
        return scheme + host + rest + tail
    file_type = _FILE_TYPE_RE.search(rest.split('?')[0].split('#')[0])
    return f"{scheme}{host}/…{file_type.group(0) if file_type else ''}{tail}"


def redact(text: str) -> str:
    text = _URL_RE.sub(_short_url, text)
    for pattern, repl in _SECRET_PATTERNS:
        text = pattern.sub(repl, text)
    return text


class _DebugGate(logging.Filter):
    """On every output: drops debug lines unless debug logging is on
    (Settings → Advanced, or FC_DEBUG), and strips secrets from those it lets
    through. INFO and above pass untouched."""

    def filter(self, record):
        if record.levelno >= logging.INFO:
            return True
        if not (getattr(record, 'opted_in', False) or debug_logging_cached()):
            return False
        try:
            record.msg, record.args = redact(record.getMessage()), ()
            if record.exc_info:
                record.exc_text = redact(logging.Formatter().formatException(record.exc_info))
                record.exc_info = None
        except Exception:    # a line we can't clean is a line we don't write
            return False
        return True


_DEBUG_GATE = _DebugGate()


def opted_in_logger(logger: logging.Logger) -> logging.LoggerAdapter:
    """For a module with its own debug switch (e.g. FC_WHALE_DEBUG): .debug() lines
    are written even while debug logging is off, so check the switch first.
    Secrets are still stripped."""
    return logging.LoggerAdapter(logger, {'opted_in': True})


class _SharedRotatingFileHandler(RotatingFileHandler):
    """RotatingFileHandler for a file that several processes write to.

    The stock one only knows its own open file: after another process rotates, it
    goes on writing to the backup, then rotates again itself and pushes the real
    history out. This one follows the path to the current file before each line, and
    rotates only under a lock."""

    def _follow(self):
        """Reopen if the path now names another file than the one we have open."""
        if self.stream is None:
            return
        try:
            current = os.stat(self.baseFilename)
        except FileNotFoundError:
            current = None
        if current is None or not os.path.samestat(current, os.fstat(self.stream.fileno())):
            self.stream.close()
            self.stream = self._open()

    def shouldRollover(self, record):
        self._follow()
        return super().shouldRollover(record)

    def doRollover(self):
        # Opened each time: a descriptor inherited over fork shares its lock. Never
        # waits: if another process is rotating, this line goes to the file we have
        # and the next one follows.
        with open(f'{self.baseFilename}.lock', 'a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            try:
                # Someone may have rotated between our size check and the lock.
                self._follow()
                if self.stream is None or os.fstat(self.stream.fileno()).st_size >= self.maxBytes * 0.9:
                    super().doRollover()
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)


def _demote_retry(record):
    """urllib3 warns on every retry, even one that then works. A request that
    runs out of retries still raises, and its caller logs that."""
    if str(record.msg).startswith('Retrying ('):
        record.levelno, record.levelname = logging.DEBUG, 'DEBUG'
    return True


def setup():
    """Attach a FileHandler to the root logger (idempotent)."""
    root = logging.getLogger()
    if root.getEffectiveLevel() > logging.INFO:
        root.setLevel(logging.INFO)

    # RQ's queue housekeeping is very noisy at INFO and doesn't add much
    # operational value compared with our own scrape start/finish logs.
    logging.getLogger('rq.worker').setLevel(logging.WARNING)
    logging.getLogger('rq.registry').setLevel(logging.WARNING)

    # A function, so a repeat setup() doesn't add it twice.
    logging.getLogger('urllib3.connectionpool').addFilter(_demote_retry)

    has_stream = any(isinstance(h, logging.StreamHandler) for h in root.handlers)
    if not has_stream:
        sh = logging.StreamHandler()
        sh.setFormatter(_FORMATTER)
        root.addHandler(sh)

    for h in root.handlers:
        if isinstance(h, (logging.StreamHandler, logging.FileHandler)):
            h.setFormatter(_FORMATTER)

    # Our own loggers make debug records all the time; the gate on each output
    # decides, so the setting works without a restart. Libraries stay at INFO.
    for name in ('app', '__main__'):
        logging.getLogger(name).setLevel(logging.DEBUG)

    has_file = any(isinstance(h, logging.FileHandler) and getattr(h, 'baseFilename', '') == LOG_PATH
                   for h in root.handlers)
    if has_file:
        _gate(root)
        return

    parent = os.path.dirname(LOG_PATH)
    if parent:
        os.makedirs(parent, exist_ok=True)

    fh = _SharedRotatingFileHandler(
        LOG_PATH,
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
    )
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(_FORMATTER)
    root.addHandler(fh)
    _gate(root)


def _gate(root: logging.Logger) -> None:
    for h in root.handlers:
        h.setLevel(logging.DEBUG)
        h.addFilter(_DEBUG_GATE)    # a no-op if it already has it


def tail(n: int = 2500) -> list[str]:
    """Return the last n lines, reading back into the rotated files when the
    current one is short (it is nearly empty right after a rotation)."""
    lines: list[str] = []
    for path in (LOG_PATH, *(f'{LOG_PATH}.{i}' for i in range(1, LOG_BACKUP_COUNT + 1))):
        if len(lines) >= n:
            break
        try:
            with open(path, 'r', errors='replace') as f:
                lines = list(deque(f, maxlen=n - len(lines))) + lines
        except FileNotFoundError:
            continue
    return lines
