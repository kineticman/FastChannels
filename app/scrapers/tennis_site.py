"""
tennis_site.py — the rebuilt tennischannel.com: playback, a short guide, and
signing in with a TV provider or a subscription bought there. Traced 2026-12-23;
dev/tennis/SCOPED.md has the details.

Not a scraper of its own: tennis_tve.py uses it for playback, and for the guide
when the older API has none; app/tve/link_login.py for the TV-provider link.

- The site was rebuilt (Next.js) beside the Sportradar API the TV-provider
  path uses. Its sign-in is Auth0's hosted email + password form, which takes
  a plain form post; Auth0 can ask for a captcha when it is suspicious, and
  then we stop and say so.
- What's kept is the site's own session cookies. They renew themselves on
  responses, so the newest ones are saved after each play.
- Playback: POST /api/playback {contentId} with those cookies → {status:
  READY, stream: {dash, drm: {token, systems}}} or {status: BLOCKED, gate:
  login | subscribe | geo | ...}. Widevine through EZDRM, with the token in the
  license URL's CustomData. The free channels need no cookies.
- TV provider: POST /api/mvpd/start {mvpd, deviceId} → an Adobe link that works
  on any device; POST /api/mvpd/status with the same body then answers
  authorized or not_entitled with the session cookies (30 days). While the
  link is unused it answers HTTP 502 "error". The device id is one we make up;
  asking again with it, without cookies, issues new ones, which is how the
  sign-in renews.
- Guide: only embedded in the /live page, about a day ahead, with Gracenote
  program ids.

Verified with an account that has no plan (gate "subscribe"). Not verified: an
account with a plan. Tennis Channel 2, which is free, goes through the same
playback call signed out.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import time
import uuid
from html import unescape
from urllib.parse import quote, urlsplit

import requests

from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

SITE = 'https://www.tennischannel.com'
LOGIN_HOST = 'login.tennischannel.com'
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
SESSION_KEY = 'tennis_direct'
PROVIDER_SESSION_KEY = 'tennis_provider_session'
# The site's id for Tennis Channel: "channel:<uuid>", base64url.
CONTENT_ID = 'Y2hhbm5lbDplMDkxNTAwYS0xMTEwLTQ1ODEtODc2OC02ZjYwZjVkYzIyZjM'
# Our channel id (the older API's EPG channel) → the site's id.
CONTENT_IDS = {
    '893': CONTENT_ID,
    '930': 'Y2hhbm5lbDoxMDVmZTgwMS03ZDgwLTRmY2MtYWU3ZS1lYjUwYjFhNjVjMGQ',  # Tennis Channel 2
    '931': 'Y2hhbm5lbDo4ZWJlYWNjMC00OTRkLTQ3MmEtYmE0NS05ZTFmNTQ5NTQyNjM',  # Pickleball TV
}
# After a refused password, wait this long before trying the same one again:
# Auth0 locks an account after a run of failures.
_RETRY_REFUSED_AFTER = 6 * 3600


class SignInRefused(TVEAuthError):
    """Only the user can fix this: wrong password, or a captcha."""


def login_key(email: str, password: str) -> str:
    """Ties a saved session to the credentials it came from."""
    return hashlib.sha256(f'{email.casefold()}\0{password}'.encode()).hexdigest()


def _session_cookies(jar) -> dict:
    """The site's sign-in cookies, without the one-off __txn_* login ones."""
    return {c.name: c.value for c in jar
            if c.domain.lstrip('.') in ('www.tennischannel.com', 'tennischannel.com')
            and not c.name.startswith('__txn')}


def sign_in(email: str, password: str) -> dict:
    """Email + password → the site's session cookies."""
    s = requests.Session()
    s.headers.update({'User-Agent': UA, 'Accept-Language': 'en-US,en;q=0.9'})
    page = s.get(f'{SITE}/auth/login', timeout=20)
    page.raise_for_status()
    state = re.search(r'name="state" value="([^"]+)"', page.text)
    if urlsplit(page.url).netloc != LOGIN_HOST or not state:
        raise RuntimeError('Tennis Channel: the sign-in page has changed.')
    if 'name="captcha"' in page.text:
        raise SignInRefused(_CAPTCHA)
    r = s.post(page.url, timeout=30, headers={'Origin': f'https://{LOGIN_HOST}', 'Referer': page.url},
               data={'state': unescape(state.group(1)), 'username': email, 'password': password,
                     'action': 'default'})
    where = urlsplit(r.url)
    if where.netloc == LOGIN_HOST:
        if r.status_code == 429 or r.status_code >= 500:
            raise RuntimeError(f'Tennis Channel: the sign-in failed: HTTP {r.status_code}')
        if 'name="captcha"' in r.text:
            raise SignInRefused(_CAPTCHA)
        if where.path.startswith('/u/login') and r.status_code == 400:
            raise SignInRefused('Tennis Channel: the sign-in was rejected. Check your email and password.')
        raise SignInRefused(f'Tennis Channel: the site asked for an extra sign-in step ({where.path[:60]}), '
                            'which is not supported.')
    cookies = _session_cookies(s.cookies)
    profile = s.get(f'{SITE}/auth/profile', timeout=20)
    if profile.status_code != 200 or not cookies:
        raise RuntimeError(f'Tennis Channel: signed in, but the site opened no session (HTTP {profile.status_code}).')
    return {**cookies, **_session_cookies(s.cookies)}


_CAPTCHA = ('Tennis Channel: the sign-in was rejected because the site asked for a captcha. '
            'Try again in a few hours.')


def request_playback(cookies: dict, content_id: str = CONTENT_ID) -> tuple[dict, dict]:
    """(the site's answer, the cookies to keep from now on)."""
    s = requests.Session()
    for name, value in cookies.items():
        s.cookies.set(name, value, domain='www.tennischannel.com', path='/')
    r = s.post(f'{SITE}/api/playback', json={'contentId': content_id}, timeout=20, headers={
        'User-Agent': UA, 'Origin': SITE, 'Referer': f'{SITE}/live', 'x-tc-live-select': '1'})
    try:
        body = r.json()
    except ValueError:
        body = {}
    if not r.ok or not isinstance(body, dict) or not body.get('status'):
        raise RuntimeError(f'Tennis Channel: the playback request failed: HTTP {r.status_code}')
    return body, _session_cookies(s.cookies)


def stream_entry(body: dict) -> dict:
    """A READY answer as the scraper's cached-stream record."""
    stream = body.get('stream') or {}
    drm = stream.get('drm') or {}
    token = drm.get('token')
    url = next((s.get('licenseUrl') for s in drm.get('systems') or [] if s.get('system') == 'widevine'), None)
    if not stream.get('dash') or not token or not url:
        raise RuntimeError('Tennis Channel: the site returned no Widevine stream.')
    return {'stream': stream['dash'],
            'license_url': f'{url}{"&" if "?" in url else "?"}CustomData={quote(token, safe="")}',
            'license_exp': _expiry(token)}


def _expiry(token: str) -> float:
    try:
        payload = token.split('.')[1]
        return float(json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))['exp'])
    except (IndexError, KeyError, TypeError, ValueError):
        return time.time() + 3600


def new_device_id() -> str:
    return base64.b64encode(str(uuid.uuid4()).encode()).decode()


def _mvpd_post(path: str, mso_id: str, device_id: str) -> requests.Response:
    return requests.post(f'{SITE}/api/mvpd/{path}', json={'mvpd': mso_id, 'deviceId': device_id}, timeout=30,
                         headers={'User-Agent': UA, 'Origin': SITE, 'Referer': f'{SITE}/login/mvpd',
                                  'x-mvpd-flow': '1'})


def mvpd_start(mso_id: str, device_id: str) -> str | None:
    """The TV provider sign-in link, or None if this device is signed in."""
    r = _mvpd_post('start', mso_id, device_id)
    body = _json_dict(r)
    if r.ok and body.get('authenticated'):
        return None
    if not r.ok or not body.get('authUrl'):
        raise TVEAuthError(f'Tennis Channel: the site gave no sign-in link (HTTP {r.status_code} '
                           f'{str(body.get("error") or "")[:80]}).')
    return body['authUrl']


def mvpd_status(mso_id: str, device_id: str) -> tuple[str, str, dict]:
    """(status, the provider's own message, session cookies)."""
    r = _mvpd_post('status', mso_id, device_id)
    body = _json_dict(r)
    return str(body.get('status') or f'HTTP {r.status_code}'), str(body.get('providerMessage') or ''), \
        _session_cookies(r.cookies)


def _json_dict(r: requests.Response) -> dict:
    try:
        body = r.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


class ProviderSession:
    """A TV-provider sign-in made through the site. `save` stores new cookies
    at once, as in DirectSession."""

    def __init__(self, mso_id: str, device_id: str, saved: dict | None, save):
        self.mso_id, self.device_id, self._save = mso_id, device_id, save
        self.key = f'{mso_id}:{device_id}'
        self.cookies = (saved or {}).get('cookies') if (saved or {}).get('key') == self.key else None

    def store(self, cookies: dict) -> None:
        self.cookies = cookies
        self._save({'key': self.key, 'cookies': cookies, 'at': int(time.time())})

    def renew(self) -> None:
        status, message, cookies = mvpd_status(self.mso_id, self.device_id)
        if status == 'authorized' and cookies:
            self.store(cookies)
        elif status == 'not_entitled':
            raise TVENotAuthorizedError(f'Tennis Channel: your TV provider ({self.mso_id}) doesn\'t include Tennis '
                                        f'Channel. {message}'.strip())
        elif status in ('none', 'expired', 'denied'):
            raise SignInRefused(status)
        # "error" can be an outage or a sign-in that has lapsed. Only for a
        # device that isn't signed in does the site offer a new link.
        elif mvpd_start(self.mso_id, self.device_id):
            raise SignInRefused('expired')
        else:
            raise RuntimeError(f'Tennis Channel: could not renew the {self.mso_id} sign-in ({status}).')

    def playback(self) -> dict:
        fresh = not self.cookies
        if fresh:
            self.renew()
        body, kept = request_playback(self.cookies)
        if body['status'] != 'READY' and body.get('gate') == 'login' and not fresh:
            self.renew()
            body, kept = request_playback(self.cookies)
        if body['status'] == 'READY':
            if kept and kept != self.cookies:
                self.store(kept)
            return {**stream_entry(body), 'session': PROVIDER_SESSION_KEY}
        if body.get('gate') == 'geo':
            raise TVENotAuthorizedError('Tennis Channel: not available in your location.')
        raise RuntimeError(f'Tennis Channel: the site refused the stream ({body.get("gate") or body["status"]}).')


def free_stream(channel_id: str) -> dict:
    """A free channel's cached-stream record; no sign-in involved."""
    body, _ = request_playback({}, CONTENT_IDS[channel_id])
    if body['status'] != 'READY':
        raise RuntimeError(f'Tennis Channel: the site refused the stream ({body.get("gate") or body["status"]}).')
    return {**stream_entry(body), 'content_id': CONTENT_IDS[channel_id]}


def live_guide() -> dict[str, list[dict]]:
    """Our channel id → [{title, episode, start, end}] from the /live page,
    where the schedule sits JSON-escaped in the page's script data."""
    r = requests.get(f'{SITE}/live', headers={'User-Agent': UA}, timeout=30)
    r.raise_for_status()
    # Each push holds one JSON string; together they are the page's data.
    chunks = re.findall(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', r.text)
    data = ''.join(json.loads(c) for c in chunks)
    channels = {content: cid for cid, content in CONTENT_IDS.items()}
    guide: dict[str, list[dict]] = {}
    for m in re.finditer(r'"rows":(?=\[)', data):
        rows, _ = json.JSONDecoder().raw_decode(data, m.end())
        for row in rows:
            cid = channels.get(row.get('contentId')) if isinstance(row, dict) else None
            if cid and cid not in guide:
                guide[cid] = [{'title': (e.get('title') or '').strip(), 'episode': (e.get('meta') or '').strip(),
                               'start': e['startMs'] / 1000, 'end': e['endMs'] / 1000}
                              for e in row.get('entries') or [] if e.get('startMs') and e.get('endMs')]
    return guide


class DirectSession:
    """The saved sign-in for one set of credentials. `save` stores it at once:
    a play that then fails must not lose a new session or a refusal."""

    def __init__(self, email: str, password: str, saved: dict | None, save):
        self.email, self.password = email, password
        self.key = login_key(email, password)
        self._save = save
        self.saved = saved if saved and saved.get('key') == self.key else {}

    def _store(self, **values) -> None:
        self.saved = {**values, 'key': self.key}
        self._save(self.saved)

    def cookies(self) -> dict:
        return self.saved.get('cookies') or self._sign_in()

    def _sign_in(self) -> dict:
        refused = self.saved.get('refused')
        if refused and time.time() - float(self.saved.get('at') or 0) < _RETRY_REFUSED_AFTER:
            raise SignInRefused(refused)
        try:
            cookies = sign_in(self.email, self.password)
        except SignInRefused as exc:
            self._store(refused=str(exc), at=int(time.time()))
            raise
        self._store(cookies=cookies, at=int(time.time()))
        logger.info('[tennis_tve] signed in to tennischannel.com')
        return cookies

    def sign_in_now(self) -> None:
        """The card's Sign in button: a fresh sign-in, even if this password was
        refused before, and a look at whether the account has a plan (which is
        kept for the card). Raises only if the sign-in itself fails."""
        self.saved = {}
        self._sign_in()
        try:
            self.playback()
        except (TVENotAuthorizedError, RuntimeError, requests.RequestException) as exc:
            logger.info('[tennis_tve] after signing in: %s', exc)

    def _note_plan(self, plan: str) -> None:
        if self.saved.get('plan') != plan:
            self._store(**{**self.saved, 'plan': plan})

    def playback(self) -> dict:
        """The stream for Tennis Channel, signing in (again) when needed."""
        had_session = bool(self.saved.get('cookies'))
        body = self._ask(self.cookies())
        if body['status'] != 'READY' and body.get('gate') == 'login' and had_session:
            body = self._ask(self._sign_in())
        if body['status'] == 'READY':
            self._note_plan('active')
            return stream_entry(body)
        gate = body.get('gate')
        if gate == 'subscribe':
            self._note_plan('none')
            raise TVENotAuthorizedError('Tennis Channel: this account has no active Tennis Channel subscription.')
        if gate == 'geo':
            self._note_plan('geo')
            raise TVENotAuthorizedError('Tennis Channel: not available in your location.')
        raise RuntimeError(f'Tennis Channel: the site refused the stream ({gate or body["status"]}).')

    def _ask(self, cookies: dict) -> dict:
        body, kept = request_playback(cookies)
        if kept and kept != cookies and body.get('gate') != 'login':
            self._store(**{**self.saved, 'cookies': kept})
        return body
