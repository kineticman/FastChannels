from __future__ import annotations

import base64
import html
import json
import logging
import re
import time
import uuid
from dataclasses import dataclass
from html.parser import HTMLParser
from time import monotonic
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests

logger = logging.getLogger(__name__)

# Confirmed live 2026-08-17 that Akamai Bot Manager on identity.directv.com
# starts 403ing DIRECTV login attempts fired within ~15s of each other even
# with proper curl_cffi impersonation (see directv.py's directv_login
# docstring) — an 8s gap was not enough headroom when observed back-to-back.
_DIRECTV_LOGIN_THROTTLE_KEY = 'tve:directv-login:last-at'
_DIRECTV_LOGIN_THROTTLE_SECONDS = 20.0

# Atomically reserves the next login slot at least THROTTLE_SECONDS after the
# previous one and returns it, so concurrent callers each get a distinct slot
# instead of racing a separate GET (read) and SET (write).
_RESERVE_SLOT_SCRIPT = """
local last = tonumber(redis.call('GET', KEYS[1]) or '0')
local interval = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local slot = math.max(now, last + interval)
redis.call('SET', KEYS[1], tostring(slot), 'EX', 60)
return tostring(slot)
"""


def _throttle_login(key: str, interval_seconds: float, label: str) -> None:
    """Slot-reservation mechanics behind throttle_directv_login(): a plain
    wall-clock timestamp in Redis, so the gap between real credential POSTs
    holds across every process, route and entry point (a client-side
    cooldown only ever covered clicks within one browser tab). Sleep-based
    so callers don't need special handling, fails open if Redis is
    unavailable, and uses a single atomic Lua script so concurrent callers
    get distinct monotonically-spaced slots instead of racing a plain
    GET-then-SET.
    """
    try:
        import redis
        from ..config import Config
        r = redis.from_url(Config.REDIS_URL)
        next_slot = r.eval(_RESERVE_SLOT_SCRIPT, 1, key, interval_seconds, time.time())
    except Exception:  # noqa: BLE001
        return
    remaining = float(next_slot) - time.time()
    if remaining > 0:
        logger.info('[adobe-pass] throttling %s login by %.1fs (another network signed in recently)', label, remaining)
        time.sleep(remaining)


def throttle_directv_login() -> None:
    """Enforces a minimum gap between real DIRECTV credential POSTs across
    every TVE network and entry point — see _throttle_login()'s docstring
    (confirmed live 2026-08-17 — see _DIRECTV_LOGIN_THROTTLE_SECONDS)."""
    _throttle_login(_DIRECTV_LOGIN_THROTTLE_KEY, _DIRECTV_LOGIN_THROTTLE_SECONDS, 'DIRECTV')


_DIRECTV_LOGIN_FAILURE_COOLDOWN_KEY = 'tve:directv-login:recent-failure'
# Confirmed live 2026-08-17: unlike the ~20s spacing throttle_directv_login()
# enforces between individual attempts, Akamai's block on identity.directv.com
# outlasted a 90s gap during testing — a single audit pass across a
# multi-brand TVE scraper (e.g. Warner's TNT/TBS/truTV, A+E's four networks)
# calls authorize_mvpd() once per brand/requestor_id, each a fresh live
# DIRECTV login attempt with no memory of the others. Once one fails, every
# other channel in that same audit pass is essentially guaranteed to hit the
# same block — worse, it keeps re-triggering (and likely extending) exactly
# the cooldown being waited out. This short-circuits the rest of that pass
# (and any other TVE scraper's channels checked shortly after) instead of
# burning more live attempts against a currently-blocked identity provider.
_DIRECTV_LOGIN_FAILURE_COOLDOWN_SECONDS = 180.0


def _mark_directv_login_failed(reason: str = '') -> None:
    try:
        import redis
        from ..config import Config
        r = redis.from_url(Config.REDIS_URL)
        r.set(
            _DIRECTV_LOGIN_FAILURE_COOLDOWN_KEY, (reason or 'DIRECTV sign-in failed')[:300],
            ex=int(_DIRECTV_LOGIN_FAILURE_COOLDOWN_SECONDS),
        )
    except Exception:  # noqa: BLE001
        pass


def directv_login_cooldown() -> dict | None:
    """Returns {'remaining': int seconds, 'reason': str} if DIRECTV sign-in
    is currently cooling down after a recent failure, else None.

    Reads Redis's own TTL on the failure key rather than a separately
    tracked "cooldown until" timestamp, so "remaining" is always exact —
    no separate expiry bookkeeping to keep in sync.

    Exposed for MvpdCooldownMixin's duck-typed _cooldown_active/
    _cooldown_remaining/_cooldown_reason trio, the same protocol
    app.worker's audit progress reporter already looks for on any scraper
    (see roku.py's own per-source 403 cooldown for the established
    pattern) so the admin audit modal shows "paused, rate-limited" instead
    of every TVE channel just erroring out with no visible explanation.
    Unlike Roku's cooldown (tracked per-source, in that source's own
    config), this one is account-wide — the shared TVE MVPD login, not any
    one scraper — so it lives in Redis, keyed globally, and every TVE
    scraper's mixin reads the same shared state instead of tracking its
    own.
    """
    try:
        import redis
        from ..config import Config
        r = redis.from_url(Config.REDIS_URL)
        ttl = r.ttl(_DIRECTV_LOGIN_FAILURE_COOLDOWN_KEY)
        if ttl is None or ttl <= 0:
            return None
        reason = r.get(_DIRECTV_LOGIN_FAILURE_COOLDOWN_KEY)
        return {
            'remaining': int(ttl),
            'reason': (reason.decode() if isinstance(reason, bytes) else reason) or 'DIRECTV sign-in failed',
        }
    except Exception:  # noqa: BLE001
        return None


class MvpdCooldownMixin:
    """Duck-typed _cooldown_active/_cooldown_remaining/_cooldown_reason —
    see directv_login_cooldown()'s docstring for why/how. Every TVE scraper
    class mixes this in (ahead of BaseScraper) so app.worker's audit
    progress reporter picks it up automatically, same as roku.py's own
    implementation of the same protocol.

    _cooldown_wait_in_audit = False opts these scrapers out of app.worker's
    audit loop actively sleeping through an active cooldown and retrying —
    that behavior (Roku's default) assumes the cooldown reliably clears
    within the audit's patience, which held for Roku but not for DIRECTV's
    MVPD login as of 2026-08-17 (see worker.py's comment at the call site):
    a retry that fails just re-arms a fresh cooldown, so the wait-and-retry
    loop was burning ~2-3 minutes per channel for zero benefit. Cooldown
    state still surfaces in the audit modal either way — that's driven by
    _audit_progress()'s own independent check, not this loop.
    """

    _cooldown_wait_in_audit = False

    def _cooldown_active(self) -> bool:
        return directv_login_cooldown() is not None

    def _cooldown_remaining(self) -> int:
        cooldown = directv_login_cooldown()
        return cooldown['remaining'] if cooldown else 0

    @property
    def _cooldown_reason(self) -> str | None:
        cooldown = directv_login_cooldown()
        return cooldown['reason'] if cooldown else None


ADOBE_BASE = 'https://sp.auth.adobe.com'
AUTHENTICATE_URL = f'{ADOBE_BASE}/adobe-services/authenticate/saml'
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'
DEFAULT_HISTORY_REDIRECT_URL = 'https://www.history.com/mvpd-auth?redirect_url=https%3A%2F%2Fplay.history.com%2Flive'
HISTORY_RESOURCE = '<rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/"><channel><title>HISTORY</title><item></item></channel></rss>'
HISTORY_DAI_MASTER = 'https://dai.google.com/linear/hls/event/3pCfCAVSTz24VQ7jZDXLzw/master.m3u8'
AENETWORKS_LIVE_PAGES = {
    'history': 'https://play.history.com/live',
    'aetv': 'https://play.aetv.com/live',
    'lifetime': 'https://play.mylifetime.com/live',
    'fyi': 'https://play.fyi.tv/live',
}

_STATEMENT_CACHE: dict[str, tuple[float, str]] = {}
_STATEMENT_TTL_SECONDS = 6 * 60 * 60

# Adobe's own authz_token (from /adobe-services/authorize) is good for
# roughly 24h — confirmed against dev/tve2/README.md's reverse-engineering of
# a comparable Adobe Pass client, which caches it by resource and refreshes
# within 5 minutes of expiry. We previously re-minted it (plus a fresh
# shortAuthorize) on every single resolve() even when authn_token was
# already cached, costing two extra Adobe round trips per play/audit for no
# benefit — see authorize_mvpd()'s cached-authz fast path. shortAuthorize
# itself is NOT cached this way: Adobe gives it only ~7 minutes, so it's
# deliberately re-minted fresh every time regardless of authz freshness.
_AUTHZ_TOKEN_TTL_SECONDS = 24 * 60 * 60
_AUTHZ_REFRESH_MARGIN_SECONDS = 5 * 60


class TVEAuthError(RuntimeError):
    pass


class TVENotAuthorizedError(TVEAuthError):
    pass


# What the TVE scrapers say when there is no sign-in at all (not an expired one,
# which reads "sign-in has expired" and is temporary).
_NEVER_SIGNED_IN_MARKERS = ('not signed in yet', 'credentials are not configured')


def never_signed_in(exc: BaseException) -> bool:
    """True for a TVEAuthError that means "no sign-in has been made", as
    opposed to a lapsed one or a provider refusal."""
    if isinstance(exc, TVENotAuthorizedError) or not isinstance(exc, TVEAuthError):
        return False
    if getattr(exc, 'never_signed_in', False):
        return True
    message = str(exc).lower()
    return any(marker in message for marker in _NEVER_SIGNED_IN_MARKERS)


# Broader: any "a person has to sign in (again)" error, including a lapsed one.
_SIGNIN_NEEDED_MARKERS = _NEVER_SIGNED_IN_MARKERS + (
    'sign in again', 'sign-in has expired', 'sign-in expired', 'sign-in was rejected',
    'sign-in stopped working', 'needs you to sign in')


def signin_needed(exc: BaseException) -> bool:
    """True for a TVEAuthError that only a person can fix by signing in, never
    or again. Expected, so a scrape that hits it logs one line, not a
    traceback. (Unlike never_signed_in, it also covers an expired sign-in,
    which the audit must not switch channels off for.)"""
    if isinstance(exc, TVENotAuthorizedError) or not isinstance(exc, TVEAuthError):
        return False
    if getattr(exc, 'signin_needed', False):
        return True
    message = str(exc).lower()
    return any(marker in message for marker in _SIGNIN_NEEDED_MARKERS)


def resolver_for_audit(resolve):
    """Wrap a scraper's resolve for the stream audit so a channel that can't
    play because nobody has signed in reads as not authorized. The audit then
    switches it off (NotAuthorized), and the next audit, or a sign-in's
    re-enable, brings it back once it resolves."""
    def wrapped(raw_url):
        try:
            return resolve(raw_url)
        except TVEAuthError as exc:
            if never_signed_in(exc):
                raise TVENotAuthorizedError(str(exc)) from exc
            raise
    return wrapped


class TVEPendingAuthError(TVEAuthError):
    """Adobe session isn't authenticated yet — not a failure, just not done.

    Raised by fetch_session_token() while polling during a browser-assisted
    pairing, before the human has finished logging in at the MSO.
    """
    pass


@dataclass
class AdobeContext:
    software_statement: str
    client_id: str = ''
    client_secret: str = ''
    access_token: str = ''
    device_id: str = ''
    reg_code: str = ''
    pass_sfp: str = ''
    authn_token: str = ''
    authz_token: str = ''
    short_token: str = ''


class _FormParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.in_form = False
        self.action = ''
        self.inputs: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs) -> None:
        attrs = dict(attrs)
        if tag.lower() == 'form' and not self.in_form:
            self.in_form = True
            self.action = attrs.get('action') or ''
            return
        if self.in_form and tag.lower() == 'input':
            name = attrs.get('name')
            if name:
                self.inputs[name] = attrs.get('value') or ''

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == 'form' and self.in_form:
            self.in_form = False


def _hidden_form(document: str, base_url: str) -> tuple[str, dict[str, str]]:
    parser = _FormParser()
    parser.feed(document)
    if not parser.action and not parser.inputs:
        raise TVEAuthError('Expected Cox SAML form but none was found.')
    return urljoin(base_url, parser.action or base_url), parser.inputs


def _text_between(text: str, tag: str) -> str:
    m = re.search(rf'<{tag}\b[^>]*>(.*?)</{tag}>', text, flags=re.S)
    if not m:
        raise TVEAuthError(f'Missing <{tag}> in Adobe response.')
    value = m.group(1)
    value = re.sub(r'^<!\[CDATA\[(.*)\]\]>$', r'\1', value, flags=re.S)
    return value


def _adobe_error_code(text: str) -> str:
    m = re.search(r'<error\b[^>]*>(.*?)</error>', text or '', flags=re.S)
    if not m:
        return ''
    tag = re.search(r'<([A-Za-z0-9_.:-]+)\b[^>]*/?>', m.group(1))
    return tag.group(1) if tag else ''


def _adobe_error_message(text: str) -> str:
    try:
        details = _text_between(text, 'details').strip()
    except TVEAuthError:
        details = ''
    if details:
        return details

    code = _adobe_error_code(text)
    if code:
        return f'Adobe authorization error: {code}'

    return 'Adobe authorization error'


def _safe_url(value: str) -> str:
    split = urlsplit(value or '')
    safe_query = []
    for key, val in parse_qsl(split.query, keep_blank_values=True):
        if re.search(r'auth|token|sig|key|policy|hdntl|hdnts|jwt|saml', key, re.I):
            safe_query.append((key, '<redacted>'))
        else:
            safe_query.append((key, val))
    return urlunsplit((split.scheme, split.netloc, split.path, urlencode(safe_query), ''))


def _script_urls(html_text: str, page_url: str) -> list[str]:
    urls: list[str] = []
    for match in re.finditer(r'<script\b[^>]+src=["\']([^"\']+)["\']', html_text, flags=re.I):
        src = match.group(1)
        if '/build/desktop/' in src or '/_next/static/' in src:
            urls.append(urljoin(page_url, src))
    return urls


def _extract_adobe_statement(js_text: str, brand: str) -> Optional[str]:
    brand = re.escape(brand)
    patterns = [
        rf'adobeSoftwareStatement=\{{.*?{brand}:"([^"]+)"',
        rf'adobeSoftwareStatement:\{{.*?{brand}:"([^"]+)"',
    ]
    for pattern in patterns:
        m = re.search(pattern, js_text, flags=re.S)
        if m and m.group(1).startswith('eyJ'):
            return m.group(1)
    return None


def discover_aenetworks_software_statement(brand: str = 'history', session: Optional[requests.Session] = None) -> str:
    key = brand.lower()
    cached = _STATEMENT_CACHE.get(key)
    if cached and monotonic() - cached[0] < _STATEMENT_TTL_SECONDS:
        return cached[1]

    sess = session or requests.Session()
    sess.headers.setdefault('User-Agent', UA)

    # A+E's __NEXT_DATA__ config carries every brand's statement in ONE
    # shared `adobeSoftwareStatement` dict, not just the page's own brand —
    # confirmed live 2026-08-28: play.aetv.com/live's config includes aetv,
    # fyi, history AND lifetime together. So a brand whose own page has
    # since died (FYI's play.fyi.tv/live now redirects to a schedule-only
    # page with no __NEXT_DATA__ at all) can still be found on any OTHER
    # brand's still-working page — tried here as a fallback after the
    # brand's own page, since the brand's own page is the more direct/
    # official source on the (likely common) case it still works.
    primary_url = AENETWORKS_LIVE_PAGES.get(key, AENETWORKS_LIVE_PAGES['history'])
    fallback_url = AENETWORKS_LIVE_PAGES['aetv']
    urls_to_try = [primary_url] if primary_url == fallback_url else [primary_url, fallback_url]

    for page_url in urls_to_try:
        try:
            r = sess.get(page_url, timeout=20)
            r.raise_for_status()
        except requests.RequestException:
            continue

        m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', r.text, flags=re.S)
        if m:
            try:
                data = json.loads(html.unescape(m.group(1)))
                statement = (((data.get('props') or {}).get('config') or {}).get('adobeSoftwareStatement') or {}).get(key)
                if statement and statement.startswith('eyJ'):
                    _STATEMENT_CACHE[key] = (monotonic(), statement)
                    return statement
            except (TypeError, ValueError, json.JSONDecodeError):
                pass

        for script_url in _script_urls(r.text, page_url):
            try:
                js = sess.get(script_url, timeout=20).text
            except requests.RequestException:
                continue
            statement = _extract_adobe_statement(js, key)
            if statement:
                _STATEMENT_CACHE[key] = (monotonic(), statement)
                return statement

    raise TVEAuthError('Could not discover A+E Adobe software statement from the live site.')


def invalidate_aenetworks_software_statement(brand: str) -> None:
    """Drop a cached discovered statement so the next call re-discovers it.

    Called when a client bootstrapped from the cached value fails during
    setup, since a stale/rotated statement is rejected before credentials
    are ever checked.
    """
    _STATEMENT_CACHE.pop(brand.lower(), None)


class AdobePassCoxClient:
    def __init__(
        self, *, requestor_id: str, resource: str, software_statement: str,
        redirect_url: str = DEFAULT_HISTORY_REDIRECT_URL, device_fingerprint: str | None = None,
        client_creds: dict | None = None,
    ) -> None:
        self.requestor_id = requestor_id
        self.resource = resource
        self.redirect_url = redirect_url
        self._device_fingerprint = device_fingerprint
        self._client_creds = client_creds
        self.ctx = AdobeContext(software_statement=software_statement)
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': UA,
            'Accept': '*/*',
            'Accept-Language': 'en-US,en;q=0.9',
        })

    def _post(self, url: str, **kwargs) -> requests.Response:
        try:
            r = self.session.post(url, timeout=30, **kwargs)
            r.raise_for_status()
            return r
        except requests.RequestException as exc:
            raise TVEAuthError(str(exc)) from exc

    def _post_lenient(self, url: str, **kwargs) -> requests.Response:
        """Like _post(), but doesn't raise on a non-2xx status.

        Adobe returns error XML bodies (including notAuthorized) under a mix
        of HTTP statuses — sometimes 200, sometimes 400 — so callers that need
        to inspect the body for a specific error code (authorize()) use this
        instead of _post(), which would raise_for_status() and discard the
        body before that inspection ever runs.
        """
        try:
            return self.session.post(url, timeout=30, **kwargs)
        except requests.RequestException as exc:
            raise TVEAuthError(str(exc)) from exc

    def setup_client(self) -> None:
        # A fresh client_creds means a caller looked up a still-fresh
        # (client_id, client_secret, access_token) this account already
        # registered with Adobe for this requestor_id — reuse it instead of
        # minting a brand-new OAuth client on every single attempt. See
        # load_cached_adobe_client_creds()'s docstring: registering a new
        # client every attempt is its own form of the identity churn that
        # register_device()'s docstring already documents mattering for
        # device fingerprints.
        cached = self._client_creds
        if cached and cached.get('client_id') and cached.get('access_token'):
            self.ctx.client_id = cached['client_id']
            self.ctx.client_secret = cached.get('client_secret', '')
            self.ctx.access_token = cached['access_token']
            self.session.headers.update({'Authorization': f'Bearer {self.ctx.access_token}'})
            return

        r = self._post(
            f'{ADOBE_BASE}/o/client/register',
            json={'software_statement': self.ctx.software_statement},
            headers={'Content-Type': 'application/json; charset=UTF-8'},
        )
        data = r.json()
        self.ctx.client_id = data['client_id']
        self.ctx.client_secret = data['client_secret']

        r = self._post(
            f'{ADOBE_BASE}/o/client/token',
            data={
                'grant_type': 'client_credentials',
                'client_id': self.ctx.client_id,
                'client_secret': self.ctx.client_secret,
            },
            headers={'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
        )
        self.ctx.access_token = r.json()['access_token']
        self.session.headers.update({'Authorization': f'Bearer {self.ctx.access_token}'})

    def register_device(self) -> None:
        # A fresh random fingerprint on every call (the old unconditional
        # uuid4().hex here) registers a NEW device with Adobe each time —
        # confirmed live 2026-08-11 against Warner TVE that this invalidates
        # whatever session a previously cached authn_token belonged to, so
        # authorize_mvpd()'s cache-reuse fast path always got rejected with
        # "session has expired (pendingLogout)" and fell through to a full
        # fresh Cox login on every single play, defeating the cache
        # entirely (same login-storm risk class as the fubo/Cox fixes,
        # just triggered by device churn instead of no caching at all).
        # Callers now pass a stable, persisted fingerprint (see
        # _ensure_cox_device_fingerprint) so repeated calls register the
        # SAME device and a cached authn_token's session stays valid.
        fingerprint = self._device_fingerprint or uuid.uuid4().hex
        r = self._post(
            f'{ADOBE_BASE}/indiv/devices',
            json={'fingerprint': fingerprint},
            headers={'Content-Type': 'application/json; charset=UTF-8'},
        )
        self.ctx.device_id = r.json()['deviceId']
        self.ctx.pass_sfp = r.headers.get('pass_sfp') or ''
        if self.ctx.pass_sfp:
            self.session.headers.update({'pass_sfp': self.ctx.pass_sfp})
        self.session.headers.update({
            'ap_42': 'anonymous',
            'ap_11': 'Windows 10',
            'ap_z': UA,
            'Ap_21': self.ctx.device_id,
        })

    def create_regcode(self) -> None:
        r = self._post(
            f'{ADOBE_BASE}/reggie/v1/{self.requestor_id}/regcode',
            data={'requestor': self.requestor_id, 'deviceId': self.ctx.device_id, 'format': 'json'},
            headers={'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
        )
        self.ctx.reg_code = r.json()['code']

    def authenticate_redirect_url(self, mso_id: str) -> str:
        """Build the authenticate/saml URL for a given MSO without fetching it.

        Requires setup_client()/register_device()/create_regcode() to have run
        first. Used by browser-assisted pairing: a real browser (not this
        client) opens this URL and a human completes the MSO's own login page,
        which redirects through Adobe's SAML consumer and binds the resulting
        auth to this client's reg_code server-side — so fetch_session_token()
        can later pick it up from an entirely different HTTP session.
        """
        return AUTHENTICATE_URL + '?' + urlencode({
            'noflash': 'true',
            'mso_id': mso_id,
            'requestor_id': self.requestor_id,
            'no_iframe': 'false',
            'domain_name': 'adobe.com',
            'redirect_url': self.redirect_url,
            'reg_code': self.ctx.reg_code,
        })

    def fetch_session_token(self) -> None:
        try:
            r = self.session.post(
                f'{ADOBE_BASE}/adobe-services/session',
                data={'_method': 'GET', 'reg_code': self.ctx.reg_code, 'requestor_id': self.requestor_id},
                headers={'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
                timeout=30,
            )
        except requests.RequestException as exc:
            raise TVEAuthError(str(exc)) from exc
        # 401 "Data not found" is Adobe's response when no session record
        # exists yet for this reg_code at all — before the MSO round-trip has
        # completed even once. That's a *different* not-done-yet state than
        # the 200 "<pendingLogout" response (a session exists but isn't
        # authenticated yet), but both mean the same thing to a caller: the
        # human hasn't finished signing in at the MSO. Only surfaced during
        # browser-assisted pairing polling (app.worker.run_mvpd_browser_login)
        # — the scripted flows only call fetch_session_token() after their
        # MVPD login has already completed the round-trip synchronously.
        if r.status_code == 401:
            raise TVEPendingAuthError('Adobe has no session yet for this reg_code.')
        if r.status_code >= 400:
            raise TVEAuthError(f'Adobe session endpoint returned HTTP {r.status_code}: {r.text[:300]}')
        if '<pendingLogout' in r.text:
            raise TVEPendingAuthError('Adobe session is not authenticated yet.')
        self.ctx.authn_token = html.unescape(_text_between(r.text, 'authnToken'))

    def _short_authorize(self, session_guid: str) -> str:
        """POST /adobe-services/shortAuthorize using whatever authz_token is
        already on self.ctx.authz_token — either just minted by authorize()
        or a cached ~24h authz_token reused via authorize_with_cached_authz().
        Always hit fresh regardless: Adobe gives this response only ~7
        minutes, so caching it the way authz_token is cached would just mean
        handing back an already-expired token most of the time.
        """
        r = self._post_lenient(
            f'{ADOBE_BASE}/adobe-services/shortAuthorize',
            data={
                'authz_token': self.ctx.authz_token,
                'requestor_id': self.requestor_id,
                'generic_data': '{}',
                'session_guid': session_guid,
                'hashed_guid': 'false',
            },
            headers={'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
        )
        if '<pendingLogout' in r.text:
            raise TVEAuthError('Adobe shortAuthorize returned pendingLogout.')
        if '<error' in r.text:
            message = _adobe_error_message(r.text)
            if _adobe_error_code(r.text) == 'notAuthorized':
                raise TVENotAuthorizedError(message)
            raise TVEAuthError(message)
        if r.status_code >= 400:
            raise TVEAuthError(f'Adobe shortAuthorize returned HTTP {r.status_code}: {r.text[:300]}')
        self.ctx.short_token = r.text
        return self.ctx.short_token

    def authorize(self) -> str:
        mso = _text_between(self.ctx.authn_token, 'simpleTokenMsoID')
        guid = _text_between(self.ctx.authn_token, 'simpleSamlNameID')
        session_index = _text_between(self.ctx.authn_token, 'simpleSamlSessionIndex')
        session_guid = _text_between(self.ctx.authn_token, 'simpleTokenAuthenticationGuid')
        self.session.headers.update({'ap_19': guid, 'ap_23': session_index})

        r = self._post_lenient(
            f'{ADOBE_BASE}/adobe-services/authorize',
            data={
                'resource_id': self.resource,
                'requestor_id': self.requestor_id,
                'authentication_token': self.ctx.authn_token,
                'mso_id': mso,
                'generic_data': '',
                'userMeta': '1',
            },
            headers={'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
        )
        if '<pendingLogout' in r.text:
            # A cached authn_token that's since expired/logged-out looks
            # exactly like this — a normal, expected staleness case (see
            # authorize_mvpd()'s cached-token fast path), not a real failure.
            raise TVEAuthError('Adobe authorize: session has expired (pendingLogout) — authn_token needs re-pairing.')
        if '<error' in r.text:
            message = _adobe_error_message(r.text)
            if _adobe_error_code(r.text) == 'notAuthorized':
                raise TVENotAuthorizedError(message)
            raise TVEAuthError(message)
        if r.status_code >= 400:
            raise TVEAuthError(f'Adobe authorize returned HTTP {r.status_code}: {r.text[:300]}')
        self.ctx.authz_token = html.unescape(_text_between(r.text, 'authzToken'))

        return self._short_authorize(session_guid)

    def authorize_with_cached_authz(self, authz_token: str) -> str:
        """Skip the /adobe-services/authorize round trip using a still-fresh
        authz_token authorize_mvpd() already had cached for this
        (account, requestor_id) — see _AUTHZ_TOKEN_TTL_SECONDS. Goes straight
        to /shortAuthorize, which still always runs fresh (see
        _short_authorize's docstring). Caller must set self.ctx.authn_token
        first, same as authorize() — session_guid/ap_19/ap_23 still derive
        from it, only the /authorize call itself is skipped.
        """
        guid = _text_between(self.ctx.authn_token, 'simpleSamlNameID')
        session_index = _text_between(self.ctx.authn_token, 'simpleSamlSessionIndex')
        session_guid = _text_between(self.ctx.authn_token, 'simpleTokenAuthenticationGuid')
        self.session.headers.update({'ap_19': guid, 'ap_23': session_index})
        self.ctx.authz_token = authz_token
        return self._short_authorize(session_guid)

    def authenticate_with_xfinity_cookies(self, username: str, password: str, cookie_jar: dict) -> None:
        """Login via Comcast_SSO using a transplanted cookie jar harvested
        from a real authenticated browser session, instead of a browser.
        Thin wrapper around app.tve.mvpd's MSO-protocol-agnostic
        login_to_mvpd() — see xfinity.py's xfinity_cookie_jar_login() for the
        actual mechanics/why. This client's own authenticate_redirect_url()
        builds the legacy XML protocol's specific authenticate/saml URL;
        NBC's/FOX's own v2 REST clients generate their own equivalent
        MSO-login URL and call login_to_mvpd() directly instead of going
        through this class at all.

        Deferred import: app.tve.mvpd imports TVEAuthError from this module
        at its own module level, so importing it back here has to happen
        inside a function, not at this module's top level, to avoid a
        circular import.
        """
        from .mvpd import login_to_mvpd
        login_to_mvpd(
            'Comcast_SSO', '', self.authenticate_redirect_url('Comcast_SSO'), username, password,
            cookie_jar=cookie_jar,
        )

    def authorize_with_xfinity_cookies(self, username: str, password: str, cookie_jar: dict) -> str:
        self.setup_client()
        self.register_device()
        self.create_regcode()
        self.authenticate_with_xfinity_cookies(username, password, cookie_jar)
        self.fetch_session_token()
        return self.authorize()

    def authenticate_with_directv(self, username: str, password: str) -> None:
        """Login via DIRECTV (mso_id='DTV'). Unlike Cox/Xfinity, DIRECTV's
        Adobe Pass authenticate call never redirects (see
        app/tve/mvpd/directv.py's directv_login() docstring for the full
        mechanics) — it returns the actual login page's content directly, so
        this fetches it once here before handing off, rather than just
        building a URL like authenticate_with_xfinity_cookies() does.
        """
        try:
            r = self.session.get(self.authenticate_redirect_url('DTV'), allow_redirects=True, timeout=30)
        except requests.RequestException as exc:
            raise TVEAuthError(str(exc)) from exc
        from .mvpd import login_to_mvpd
        login_to_mvpd('DTV', r.text, str(r.url), username, password)

    def authorize_with_directv(self, username: str, password: str) -> str:
        self.setup_client()
        self.register_device()
        self.create_regcode()
        self.authenticate_with_directv(username, password)
        self.fetch_session_token()
        return self.authorize()


def _ensure_cox_device_fingerprint(account) -> str:
    """Get-or-create a stable device fingerprint for this TVEAccount, reused
    across every AdobePassCoxClient.register_device() call instead of a
    fresh random one each time — see register_device()'s docstring for why
    that mattered (it was invalidating cached authn_token sessions)."""
    from ..extensions import db

    cfg = dict(account.config or {})
    fingerprint = cfg.get('device_fingerprint')
    if fingerprint:
        return fingerprint
    fingerprint = uuid.uuid4().hex
    cfg['device_fingerprint'] = fingerprint
    account.config = cfg
    db.session.commit()
    return fingerprint


_ADOBE_CLIENT_CREDS_TTL_SECONDS = 6 * 60 * 60


def commit_token_cache(what: str) -> bool:
    """Commit a cached-token write without letting a busy database fail the caller.

    These rows only save a later resolve some Adobe round trips; the caller
    already has the token in hand. Waiting the full 30s busy_timeout behind
    another writer (or failing on it) used to fail the play itself — issue #86.
    """
    from sqlalchemy.exc import OperationalError
    from ..config_store import short_busy_timeout
    from ..extensions import db
    try:
        with short_busy_timeout():
            db.session.commit()
        return True
    except OperationalError as exc:
        db.session.rollback()
        logger.warning('[adobe-pass] database busy; did not save %s (continuing without it): %s',
                       what, exc.orig)
        return False


def load_cached_adobe_client_creds(account, requestor_id: str) -> dict | None:
    """Get-or-None a still-fresh (client_id, client_secret, access_token)
    this account already registered with Adobe for `requestor_id`.

    setup_client()/_register_client() POST /o/client/register, which mints a
    brand-new OAuth client with Adobe every time it's called — not a token
    refresh, a new client identity. Every caller used to do this on every
    single login/resolve attempt, on top of the (already-fixed, see
    register_device()'s docstring) device-fingerprint churn — the same class
    of attempt-volume/identity churn a rate limiter would plausibly key off
    of. A comparable reverse-engineered implementation caches this for ~6h;
    matched here.
    """
    creds = ((account.config or {}).get('adobe_client_creds') or {}).get(requestor_id)
    if not creds or not creds.get('client_id') or not creds.get('access_token'):
        return None
    if time.time() - creds.get('captured_at', 0) >= _ADOBE_CLIENT_CREDS_TTL_SECONDS:
        return None
    return creds


def save_adobe_client_creds(account, requestor_id: str, client_id: str, client_secret: str, access_token: str) -> None:
    if not client_id or not access_token:
        return
    cfg = dict(account.config or {})
    all_creds = dict(cfg.get('adobe_client_creds') or {})
    all_creds[requestor_id] = {
        'client_id': client_id,
        'client_secret': client_secret,
        'access_token': access_token,
        'captured_at': int(time.time()),
    }
    cfg['adobe_client_creds'] = all_creds
    account.config = cfg
    commit_token_cache(f'{requestor_id} Adobe client')


def refresh_adobe_client_token(client_id: str, client_secret: str) -> str:
    """Mint a new access_token for an already-registered Adobe client.

    Adobe Pass v2 binds an MVPD sign-in to the client (and device) that did
    it — confirmed live 2026-09-28: a newly registered client couldn't see an
    AMC sign-in by code or by MVPD, while a fresh token for the ORIGINAL
    client still saw NBC's 65h-old one (good for ~90 days). So once the ~6h
    token expires, refresh it for the same client rather than registering a
    new one, or the sign-in is lost with it."""
    try:
        r = requests.post(
            f'{ADOBE_BASE}/o/client/token',
            data={'grant_type': 'client_credentials', 'client_id': client_id, 'client_secret': client_secret},
            headers={'User-Agent': UA, 'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8'},
            timeout=30,
        )
        r.raise_for_status()
        token = r.json().get('access_token')
    except (requests.RequestException, ValueError) as exc:
        raise TVEAuthError(f'Adobe client token refresh failed: {exc}') from exc
    if not token:
        raise TVEAuthError('Adobe client token refresh did not return an access_token.')
    return token


def adobe_profile_lapsed(r: requests.Response) -> bool:
    """True when an Adobe Pass v2 decisions reply says the sign-in itself is
    missing or expired, as opposed to the package not including the network.

    With no sign-in Adobe answers 403 with the code at the top level and no
    `decisions` at all (confirmed live 2026-12-24); a decision can also carry
    it in its own `error`."""
    codes = ('authenticated_profile_missing', 'authenticated_profile_expired')
    try:
        data = r.json()
    except ValueError:
        return False
    if not isinstance(data, dict):
        return False
    if data.get('code') in codes:
        return True
    return any((d.get('error') or {}).get('code') in codes
               for d in data.get('decisions') or [] if isinstance(d, dict))


def adobe_signin_gone(requestor: str, mso_id: str, access_token: str, device_fingerprint: str) -> bool:
    """True only when Adobe Pass v2 answers that this client + device holds no
    current `mso_id` sign-in for `requestor` (it expired or was revoked).

    Disney's playback service reports that as 400 adobe-pass-failed-bad-request,
    the same answer it could give for other bad requests, so its callers ask
    Adobe before telling anyone to sign in again. Any failure to get a clear
    answer returns False."""
    fingerprint = base64.b64encode(device_fingerprint.encode()).decode()
    try:
        r = requests.get(
            f'{ADOBE_BASE}/api/v2/{requestor}/profiles/{mso_id}',
            headers={'User-Agent': UA, 'Authorization': f'Bearer {access_token}',
                     'ap-device-identifier': f'fingerprint {fingerprint}'},
            timeout=20,
        )
        if r.status_code != 200:
            return False
        profiles = r.json().get('profiles')
    except (requests.RequestException, ValueError, AttributeError) as exc:
        logger.debug('[tve] Adobe sign-in check for %s failed: %s', requestor, exc)
        return False
    if not isinstance(profiles, dict):
        return False
    profile = profiles.get(mso_id)
    if not profile:
        return True
    not_after = profile.get('notAfter') if isinstance(profile, dict) else None
    return isinstance(not_after, (int, float)) and not_after / 1000 <= time.time()


def is_transient_error(exc: BaseException) -> bool:
    """True for failures that say nothing about whether a saved sign-in is
    still good — network errors, timeouts, 429 and 5xx. A saved sign-in
    should only be written off on a real answer from upstream, never on
    these (that turned an Adobe blip into "sign in again" for providers
    like Spectrum that can't be signed in without a browser)."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
            return True
        response = getattr(exc, 'response', None)
        if isinstance(exc, requests.HTTPError) and response is not None:
            return response.status_code == 429 or response.status_code >= 500
        exc = exc.__cause__
    return False


def _save_mvpd_authn_token(account, requestor_id: str, authn_token: str) -> None:
    if not authn_token:
        return
    from time import time as _wall_time
    cfg = dict(account.config or {})
    mvpd_authn = dict(cfg.get('mvpd_authn') or {})
    mvpd_authn[requestor_id] = {'authn_token': authn_token, 'captured_at': int(_wall_time())}
    cfg['mvpd_authn'] = mvpd_authn
    account.config = cfg
    commit_token_cache(f'{requestor_id} authn token')


def _save_mvpd_authz_token(account, requestor_id: str, authz_token: str) -> None:
    """Persists the ~24h resource authz_token a full authorize() call just
    minted, so the next resolve() for this (account, requestor_id) can reuse
    it via authorize_with_cached_authz() instead of hitting
    /adobe-services/authorize again — see _AUTHZ_TOKEN_TTL_SECONDS.
    """
    if not authz_token:
        return
    from time import time as _wall_time
    cfg = dict(account.config or {})
    mvpd_authz = dict(cfg.get('mvpd_authz') or {})
    mvpd_authz[requestor_id] = {'authz_token': authz_token, 'captured_at': int(_wall_time())}
    cfg['mvpd_authz'] = mvpd_authz
    account.config = cfg
    commit_token_cache(f'{requestor_id} authz token')


def save_xfinity_cookie_jar(account, cookie_jar: dict) -> None:
    """Persists a cookie jar harvested from a real, already-authenticated
    Xfinity browser session (see app/worker.py's run_mvpd_browser_login,
    which harvests this via Playwright's context.cookies() right after a
    successful Comcast_SSO pairing). Account-wide, not per-requestor_id —
    the Akamai Bot Manager cookies and the Xfinity SESSION cookie are both
    scoped to the account/browser session, not to any one network's
    client_id.
    """
    if not cookie_jar:
        return
    from time import time as _wall_time
    from ..extensions import db
    cfg = dict(account.config or {})
    cfg['xfinity_cookie_jar'] = cookie_jar
    cfg['xfinity_cookie_jar_captured_at'] = int(_wall_time())
    account.config = cfg
    db.session.commit()


def save_google_master_token(account, data: dict) -> None:
    """Persists a Google master_token captured via app.tve.google_master_token
    (see its module docstring for the full technique). Account-wide, not
    per-requestor_id — it's tied to the Google account itself, and every
    YouTubeTV-MSO'd requestor_id's browser-login can reuse it to mint a fresh
    signed-in session with zero interactive login, the same way
    save_xfinity_cookie_jar's cookie jar is shared across every Comcast_SSO
    requestor_id.
    """
    if not data or not data.get('master_token'):
        return
    from ..extensions import db
    cfg = dict(account.config or {})
    cfg['google_master_token'] = data
    account.config = cfg
    db.session.commit()


def load_google_master_token(account) -> dict | None:
    return (account.config or {}).get('google_master_token') or None


# How long a detected soft-block on Adobe/YouTubeTV's SAML bounce chain
# (youtube.auth-gateway.net/saml/module.php/authbypass/firstbookend.php)
# keeps every browser-login flow from even attempting another live request.
# Confirmed live 2026-08-19 via extensive multi-signal testing (network/
# console event logging, session-affinity cookie transfer, filled-in
# window.history values — all ruled out as fixes) that this looks like
# accumulated rate-limiting on Adobe's side: the exact same Camoufox setup
# completed this chain successfully earlier the same day, then began
# returning an inert empty <body></body> only after a very high volume of
# attempts. 3h is a guess, not a documented SLA — Adobe doesn't publish one
# — chosen to comfortably outlast a single bad testing session without
# requiring a human to remember to stop clicking "Sign in".
ADOBE_YOUTUBETV_SOFT_BLOCK_SECONDS = 3 * 60 * 60


def save_adobe_youtubetv_soft_block(account, reason: str = '', details: dict | None = None) -> None:
    """Records that Adobe's YouTubeTV SAML bounce chain just showed the
    known soft-block signature (see ADOBE_YOUTUBETV_SOFT_BLOCK_SECONDS'
    docstring) — an empty <body></body> response on the authbypass/
    firstbookend.php hop instead of the real interstitial. Every browser-
    login flow checks load_adobe_youtubetv_soft_block() before spending any
    more time waiting on that hop, so one detection protects every network
    from repeating the same wasted attempt.

    `details` is an optional non-secret response fingerprint (cookie names
    present, ppp/bbp values, last URL, etc.) captured at the moment of
    detection — not used by load_adobe_youtubetv_soft_block()'s gating logic
    at all, just kept alongside `reason` so a later controlled retest can
    compare a fresh detection against this one (e.g. did ppp start at 1 again
    after cooldown, or pick up where it left off) instead of that evidence
    being discarded once the block record itself expires or gets overwritten.
    """
    from time import time as _wall_time
    from ..extensions import db
    cfg = dict(account.config or {})
    entry = {
        'detected_at': int(_wall_time()),
        'retry_after': int(_wall_time()) + ADOBE_YOUTUBETV_SOFT_BLOCK_SECONDS,
        'reason': reason[:200],
    }
    if details:
        entry['details'] = details
    cfg['adobe_youtubetv_soft_block'] = entry
    account.config = cfg
    db.session.commit()


def load_adobe_youtubetv_soft_block(account) -> dict | None:
    """Returns the active block record ({'detected_at', 'retry_after',
    'reason'}) if still within its window, else None (including once
    retry_after has passed — expired blocks are just ignored, not cleared,
    so there's nothing to clean up and a later real success naturally makes
    the stale record irrelevant)."""
    import time
    block = (account.config or {}).get('adobe_youtubetv_soft_block')
    if not block or block.get('retry_after', 0) <= time.time():
        return None
    return block


def _same_redirect_target(actual: str, expected: str) -> bool:
    a, e = urlsplit(actual), urlsplit(expected)
    return (a.scheme, a.netloc, a.path.rstrip('/')) == (e.scheme, e.netloc, e.path.rstrip('/'))


def is_retired_fyi_callback(actual: str, expected: str, requestor_id: str) -> bool:
    """FYI retired its ``www.fyi.tv/mvpd-auth`` handler in late August 2026;
    it now redirects to A+E's FYI schedule page. A bounce back to FYI's
    redirect_url therefore lands there instead, so treat that destination as
    the same callback. Deliberately FYI-specific, not any A+E schedule page."""
    if requestor_id.upper() != 'FYI':
        return False
    try:
        a, e = urlsplit(actual), urlsplit(expected)
        return (
            e.netloc.lower() == 'www.fyi.tv'
            and e.path.rstrip('/') == '/mvpd-auth'
            and a.netloc.lower() == 'www.aetv.com'
            and a.path.rstrip('/') == '/fyi/schedule'
        )
    except Exception:  # noqa: BLE001
        return False


def _bounced_back_without_mso(requestor_id: str, resource: str, software_statement: str, redirect_url: str, mso_id: str) -> bool:
    """Scripted pre-check for "MSO isn't registered for this content owner at
    all" — mirrors app.worker's browser-flow bounce-back detection, confirmed
    live (2026-08-05, Turner/TNT+Sling) to happen entirely server-side on
    Adobe's end, via a single redirect straight back to redirect_url, BEFORE
    the MSO's own domain is ever touched. That makes this check safe to run
    even for MSOs whose real login page blocks scripted clients outright
    (Sling) — we never reach that domain here. Gives resolve() a clean,
    mechanism-based "definitely not authorized" signal instead of whatever
    cryptic error yt-dlp's generic extractor happens to raise when handed a
    redirect chain it doesn't recognize (e.g. "Unable to extract post url").
    Returns False (inconclusive) rather than raising on any failure, so a
    network hiccup here just falls through to the normal yt-dlp attempt.
    """
    try:
        client = AdobePassCoxClient(
            requestor_id=requestor_id, resource=resource,
            software_statement=software_statement, redirect_url=redirect_url,
        )
        client.setup_client()
        client.register_device()
        client.create_regcode()
        auth_url = client.authenticate_redirect_url(mso_id)
        r = client.session.get(auth_url, allow_redirects=True, timeout=20)
        return _same_redirect_target(r.url, redirect_url) or is_retired_fyi_callback(r.url, redirect_url, requestor_id)
    except Exception as exc:  # noqa: BLE001
        logger.info('[adobe-pass] bounce-back pre-check for %s/%s inconclusive: %s', requestor_id, mso_id, exc)
        return False


def authorize_mvpd(
    account,
    *,
    requestor_id: str,
    resource: str,
    software_statement: str,
    redirect_url: str,
) -> tuple[str, requests.Session]:
    """Authenticate a TVEAccount against whichever MSO it's configured for.

    Resumes a cached Adobe authn_token first. Otherwise Comcast_SSO (saved
    cookie jar) and DIRECTV have native clients, Cox raises a "sign in again"
    error (its login page is browser-only now), and any other MSO goes
    through yt-dlp's generic per-provider Adobe Pass login flows (app/tve/ytdlp_mvpd.py) — the
    same legacy sp.auth.adobe.com protocol, just with that MSO's login handled
    by yt-dlp instead of a hand-rolled client. Returns (token, session); the
    session is a plain requests.Session for the yt-dlp path since downstream
    token-exchange calls (NGTV, etc.) authenticate via the token itself, not
    session cookies.
    """
    cfg = account.config or {}
    selected_mso_id = (cfg.get('selected_mso_id') or cfg.get('adobe_mso_id') or 'Cox').strip()
    username = account.username or ''
    password = account.password or ''

    # A prior login — this scripted path's own previous run, OR a human's
    # one-time browser-assisted sign-in (app/worker.py's run_mvpd_browser_login,
    # for MSOs whose login page blocks scripted clients outright, e.g. Sling)
    # — may have already produced a long-lived authn_token for this
    # requestor_id. Try resuming it before ever doing a full fresh login —
    # without this, a scripted MSO does a REAL credential POST on every single
    # resolve() call (confirmed live 2026-08-05), the same login-retry-storm
    # risk already fixed once for fubo.
    device_fingerprint = _ensure_cox_device_fingerprint(account)
    client_creds = load_cached_adobe_client_creds(account, requestor_id)
    cached_authn = ((cfg.get('mvpd_authn') or {}).get(requestor_id) or {}).get('authn_token')
    if cached_authn:
        try:
            client = AdobePassCoxClient(
                requestor_id=requestor_id,
                resource=resource,
                software_statement=software_statement,
                redirect_url=redirect_url,
                device_fingerprint=device_fingerprint,
                client_creds=client_creds,
            )
            client.setup_client()
            if not client_creds:
                save_adobe_client_creds(account, requestor_id, client.ctx.client_id, client.ctx.client_secret, client.ctx.access_token)
            # authorize() sends the ap_42/ap_11/ap_z/Ap_21/pass_sfp headers
            # register_device() sets on self.session — Adobe 400s without them.
            # Must reuse the SAME persisted device_fingerprint as whatever
            # call originally produced cached_authn, or this re-registration
            # invalidates that session server-side (see register_device()'s
            # docstring) and cached_authn always comes back rejected.
            client.register_device()
            client.ctx.authn_token = cached_authn

            # A prior call may also have left a still-fresh authz_token for
            # this requestor_id (~24h lifetime) — reuse it to skip
            # /adobe-services/authorize entirely and go straight to
            # shortAuthorize (see _AUTHZ_TOKEN_TTL_SECONDS). Falls through to
            # a full authorize() below on any staleness/rejection.
            cached_authz_entry = (cfg.get('mvpd_authz') or {}).get(requestor_id) or {}
            cached_authz = cached_authz_entry.get('authz_token')
            authz_captured_at = cached_authz_entry.get('captured_at') or 0
            authz_is_fresh = bool(cached_authz) and (
                time.time() - authz_captured_at < _AUTHZ_TOKEN_TTL_SECONDS - _AUTHZ_REFRESH_MARGIN_SECONDS
            )
            if authz_is_fresh:
                try:
                    token = client.authorize_with_cached_authz(cached_authz)
                    return token, client.session
                except TVENotAuthorizedError:
                    raise  # definitive answer from Adobe — retrying won't change it
                except TVEAuthError as exc:
                    logger.info(
                        '[adobe-pass] cached authz_token for %s rejected, falling back to full authorize: %s',
                        requestor_id, exc,
                    )

            token = client.authorize()
            _save_mvpd_authz_token(account, requestor_id, client.ctx.authz_token)
            return token, client.session
        except TVENotAuthorizedError:
            raise  # definitive answer from Adobe — retrying won't change it
        except TVEAuthError as exc:
            if is_transient_error(exc):
                # Not a rejection — don't throw away a working sign-in and
                # start a real MVPD login over an Adobe blip.
                raise TVEAuthError(f'{requestor_id}: Adobe unreachable reusing the saved sign-in; will retry: {exc}') from exc
            logger.info('[adobe-pass] cached authn_token for %s rejected, re-authenticating: %s', requestor_id, exc)

    # Adobe's "Cox" hands off to Spectrum's browser-only login page now, and
    # Spectrum's is reCAPTCHA-gated — yt-dlp's handlers can't get through
    # either, and repeated scripted attempts only invite the bot check.
    from .mvpd import require_saved_login, require_scripted_mvpd_login
    require_saved_login(username, password, key=requestor_id)
    require_scripted_mvpd_login(selected_mso_id, key=requestor_id)
    require_scripted_mvpd_login((cfg.get('yt_dlp_mso_id') or selected_mso_id).strip(), key=requestor_id)

    if selected_mso_id == 'Comcast_SSO':
        # login.xfinity.com's credential POST is blocked by Akamai Bot
        # Manager for any bare HTTP client, confirmed live 2026-08-14 (see
        # dev/comcast/XFINITY_ADOBE_PASS_DIRECT_HTTP_RESEARCH.md) — yt-dlp's
        # generic path below would just 403 the same way, so don't bother
        # trying it for this MSO. A cookie jar harvested from a real browser
        # session (run_mvpd_browser_login) gets straight through instead.
        cookie_jar = cfg.get('xfinity_cookie_jar')
        if cookie_jar:
            client = AdobePassCoxClient(
                requestor_id=requestor_id,
                resource=resource,
                software_statement=software_statement,
                redirect_url=redirect_url,
                device_fingerprint=device_fingerprint,
                client_creds=client_creds,
            )
            try:
                token = client.authorize_with_xfinity_cookies(username, password, cookie_jar)
                if not client_creds:
                    save_adobe_client_creds(account, requestor_id, client.ctx.client_id, client.ctx.client_secret, client.ctx.access_token)
                _save_mvpd_authn_token(account, requestor_id, client.ctx.authn_token)
                _save_mvpd_authz_token(account, requestor_id, client.ctx.authz_token)
                return token, client.session
            except TVENotAuthorizedError:
                raise  # definitive answer from Adobe — retrying won't change it
            except TVEAuthError as exc:
                logger.info(
                    '[adobe-pass] Xfinity cookie-jar sign-in for %s failed, jar likely stale: %s',
                    requestor_id, exc,
                )
        raise TVEAuthError(
            f'{requestor_id}: no usable Xfinity cookie jar (missing or stale) — '
            'needs a fresh browser-assisted sign-in to re-harvest one.'
        )

    if selected_mso_id == 'DTV':
        # DIRECTV's Adobe Pass login page is a JavaScript SPA — yt-dlp's
        # generic form-scraping fallback below can't drive it at all
        # (confirmed live 2026-08-17: zero <form> tags in the response).
        # app.tve.mvpd.directv drives its real ForgeRock/OpenAM backend
        # directly instead. (Its login-failure circuit breaker lives in
        # login_to_mvpd() itself, not here, so every caller — this legacy
        # client and the 5 v2 REST scrapers that call login_to_mvpd()
        # directly — shares the same cooldown state.)
        client = AdobePassCoxClient(
            requestor_id=requestor_id,
            resource=resource,
            software_statement=software_statement,
            redirect_url=redirect_url,
            device_fingerprint=device_fingerprint,
            client_creds=client_creds,
        )
        token = client.authorize_with_directv(username, password)
        if not client_creds:
            save_adobe_client_creds(account, requestor_id, client.ctx.client_id, client.ctx.client_secret, client.ctx.access_token)
        _save_mvpd_authn_token(account, requestor_id, client.ctx.authn_token)
        _save_mvpd_authz_token(account, requestor_id, client.ctx.authz_token)
        return token, client.session

    yt_dlp_mso_id = (cfg.get('yt_dlp_mso_id') or selected_mso_id).strip()

    if _bounced_back_without_mso(requestor_id, resource, software_statement, redirect_url, yt_dlp_mso_id):
        raise TVENotAuthorizedError(f'{yt_dlp_mso_id} is not a participating provider for {requestor_id}.')

    from .ytdlp_mvpd import authorize_via_ytdlp
    token = authorize_via_ytdlp(
        mso_id=yt_dlp_mso_id,
        username=username,
        password=password,
        requestor_id=requestor_id,
        resource=resource,
        software_statement=software_statement,
        redirect_url=redirect_url,
    )
    session = requests.Session()
    session.headers.update({
        'User-Agent': UA,
        'Accept': '*/*',
        'Accept-Language': 'en-US,en;q=0.9',
    })
    return token, session


def verify_mvpd_history(account, software_statement: Optional[str] = None) -> dict:
    """Validate the account against HISTORY via authorize_mvpd.

    Works for any MSO authorize_mvpd supports since it exercises whichever
    backend the account is configured for. Used by the Settings TVE test
    button.
    """
    cfg = account.config or {}
    selected_mso_id = (cfg.get('selected_mso_id') or cfg.get('adobe_mso_id') or 'Cox').strip()
    statement = software_statement or discover_aenetworks_software_statement('history')
    token, _session = authorize_mvpd(
        account,
        requestor_id='HISTORY',
        resource=HISTORY_RESOURCE,
        software_statement=statement,
        redirect_url=DEFAULT_HISTORY_REDIRECT_URL,
    )
    return {
        'requestor_id': 'HISTORY',
        'mso_id': selected_mso_id,
        'short_authorize_obtained': bool(token),
        'short_authorize_len': len(token or ''),
    }
