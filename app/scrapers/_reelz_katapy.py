"""
_reelz_katapy.py — mint the hidden REELZ+ "LINK" account through Katapy's
Android app API, so the user never has to clear the reCAPTCHA on reelzplus.com
or copy a token URL out of the address bar.

This does exactly what the official app (com.qbc.android.reelz, v1.7.5) does to
create the TV-provider link account — nothing more. It mints an anonymous
account and returns the activate page/code; the user still completes their own
TV-provider sign-in interactively on reelzplus.com, and entitlement is still
judged by the signed-in live page (see reelz_tve.ReelzTVEScraper.resolve), not
here. The app API (livetv.php) is deliberately NOT used for playback: it hands
back stream URLs even to a hasAccess=0 account, so it is not an entitlement
gate. See dev/reelz/findings.md.

Call sequence the app uses, which together clears the empty-500 the naive
one-shot call returns (a missing server session context):

  1. GET /android/bin/appconfig.php   — picks up Set-Cookie, confirms linkProvider
  2. GET /android/bin/signin_session.php — server issues an anonymous User
     (token, ktyid, redisid, date, install)
  3. GET /android/bin/subscribe.php?mode=linkProvider — mints the LINK account
     (token + 6-char activationCd), carrying the anonymous token/ktyid, the
     server-issued install value, and the shared cookie jar.

All three share one requests.Session (cookie jar), send the app's two headers,
and use the app's parameter encoding (URL-encode, then strip base64 '=' padding
and newlines). Responses are HTML-unescaped, base64-decoded, then JSON; the
literal body "error" means an API-level failure.
"""
from __future__ import annotations

import base64
import html
import json
import logging
import secrets
from urllib.parse import quote

import requests

logger = logging.getLogger(__name__)

API = 'https://my.katapy.tv'
APIKEY = '983244565467578'
APP_VERSION = '1.7.5'
APP_BUILD = '1.9.0'
ACCOUNT_CD = 'reelz'
# An Android-style User-Agent (the app takes http.agent; Dalvik is the shape
# the server expects). Kept deliberately generic — no device identity leaks
# into it.
ANDROID_UA = ('Dalvik/2.1.0 (Linux; U; Android 13; Pixel 6 Build/TQ3A.230805.001)')

# Where the user finishes the provider sign-in. embed=true keeps it in the
# app's WebView chrome; newToken=true tells the page to adopt the token.
ACTIVATE_URL = ('https://reelzplus.com/reelz-en/activate'
                '?embed=true&token={token}&activationCd={code}&newToken=true')


class KatapyError(Exception):
    """A Katapy API call failed (HTTP error, an "error" body, or bad JSON)."""


def new_device() -> dict:
    """A fresh, stable-per-install Android device identity. Persist the return
    value (reelz_tve stores it in source config) and pass it back to mint so
    the same account keeps the same device."""
    return {
        'deviceId': secrets.token_hex(8),            # stands in for ANDROID_ID
        'deviceNm': 'Pixel 6',
        'deviceOS': 'Android 13 API 33',
        'deviceModel': 'google oriole',
        'deviceType': 'PHONE',
        'build': APP_BUILD,
        'screenSize': '1080x2400',
    }


def _encode(params: dict) -> str:
    """The app's k22.t encoding: URL-encode each key and value (UTF-8), join
    with '=', then strip '%3D%0A', '%3D' and '%0A' from each pair — so base64
    values lose their '=' padding and newlines, exactly as the server expects."""
    pairs = []
    for key, value in params.items():
        if value is None:
            continue
        pair = f'{quote(str(key), safe="")}={quote(str(value), safe="")}'
        pair = pair.replace('%3D%0A', '').replace('%3D', '').replace('%0A', '')
        pairs.append(pair)
    return '&'.join(pairs)


def _b64(value: str) -> str:
    """Base64 a string the way the app does for ktyid (standard, with padding;
    the padding is then stripped by _encode)."""
    return base64.b64encode(value.encode('utf-8')).decode('ascii')


class KatapySession:
    """One minting session: holds the shared cookie jar and the device
    identity, and carries the anonymous token/ktyid across the calls."""

    def __init__(self, device: dict | None = None, *, lang: str = 'en',
                 country: str = 'US', timeout: int = 30):
        self.device = dict(device or new_device())
        self.lang = lang
        self.country = country
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': ANDROID_UA,
            'Cache-Control': 'No-Cache',
        })
        self.user: dict | None = None  # the most recent User JSON

    # ── low-level ────────────────────────────────────────────────────────────

    def _common(self) -> dict:
        """kr2.b: the params every call carries. token/ktyid are added once an
        anonymous (or link) User exists, exactly as the app does."""
        params = {
            'device': 'ANDRO',
            'v': APP_VERSION,
            'lang': self.lang,
            'accountCd': ACCOUNT_CD,
        }
        if self.user:
            token = self.user.get('token')
            ktyid = self.user.get('ktyid')
            if token:
                params['token'] = token
            if ktyid:
                params['ktyid'] = _b64(str(ktyid))
        return params

    def _get(self, path: str, params: dict) -> str:
        """GET, returning the raw body. Shared cookie jar is automatic."""
        params = {**params, 'apikey': APIKEY}
        url = f'{API}{path}?{_encode(params)}'
        try:
            r = self.session.get(url, timeout=self.timeout)
            r.raise_for_status()
        except requests.RequestException as exc:
            raise KatapyError(f'{path}: request failed: {exc}') from exc
        return r.text

    def _get_json(self, path: str, params: dict) -> dict:
        """GET a base64-JSON endpoint and decode it the app's way:
        html-unescape → base64 → UTF-8 → JSON. A decoded 'error' raises."""
        raw = self._get(path, params)
        decoded = base64.b64decode(html.unescape(raw.strip())).decode('utf-8', 'replace')
        if decoded.strip().lower() == 'error':
            raise KatapyError(f'{path}: server returned "error".')
        try:
            return json.loads(decoded)
        except json.JSONDecodeError as exc:
            raise KatapyError(f'{path}: response was not JSON ({exc}).') from exc

    # ── the three app calls ────────────────────────────────────────────────────

    def appconfig(self) -> dict:
        cfg = self._get_json('/android/bin/appconfig.php', self._common())
        sub = (cfg.get('subscriptionConfig') or {})
        opts = (sub.get('displayOptions') or {})
        if not opts.get('linkProvider'):
            # The provider-link path is gated off server-side; minting would be
            # meaningless. Surface it rather than mint an account that can't link.
            raise KatapyError('REELZ: TV-provider linking is not currently offered by the service.')
        if cfg.get('countryCd'):
            self.country = cfg['countryCd']
        return cfg

    def signin_session(self) -> dict:
        """Get the anonymous User (token, ktyid, install, …)."""
        params = {**self._common(), **self.device, 'country': self.country}
        user = self._get_json('/android/bin/signin_session.php', params)
        self.user = user
        return user

    def subscribe_link_provider(self) -> dict:
        """Mint the LINK account. Requires an anonymous User from
        signin_session() first (its token/ktyid/install are what clear the 500)."""
        if not self.user:
            raise KatapyError('subscribe: call signin_session() first.')
        install = self.user.get('install')
        params = {**self._common(), **self.device, 'country': self.country,
                  'mode': 'linkProvider'}
        if install:
            params['installId'] = install
        user = self._get_json('/android/bin/subscribe.php', params)
        self.user = user
        return user


def mint_link_account(device: dict | None = None, *, lang: str = 'en',
                      country: str = 'US', timeout: int = 30) -> dict:
    """Run the full mint sequence and return what the UI needs:

        {
          'token':          <reelz-u session token>,
          'activation_code': <6-char code to type at reelzplus.com/activate>,
          'activate_url':   <full embed activate URL>,
          'device':         <device identity used; persist and reuse it>,
          'user':           <the raw LINK User JSON>,
        }

    Raises KatapyError on any failure. This only creates the account; the user
    then completes their TV-provider sign-in on the returned page, and
    entitlement is checked later by the signed-in live page.
    """
    s = KatapySession(device=device, lang=lang, country=country, timeout=timeout)
    s.appconfig()
    s.signin_session()
    user = s.subscribe_link_provider()

    token = (user.get('token') or '').strip()
    code = (user.get('activationCd') or '').strip()
    if not token:
        raise KatapyError('REELZ: the service did not return a session token.')
    if (user.get('typeCd') or '').upper() != 'LINK':
        raise KatapyError(f'REELZ: unexpected account type {user.get("typeCd")!r} (expected LINK).')

    return {
        'token': token,
        'activation_code': code or None,
        'activate_url': ACTIVATE_URL.format(token=token, code=code),
        'device': s.device,
        'user': user,
    }


if __name__ == '__main__':  # pragma: no cover - manual dry-run
    # Dry-run: mints an anonymous LINK account and prints the activate URL/code.
    # No provider credentials are involved; nothing is linked.
    import sys
    logging.basicConfig(level=logging.INFO)
    try:
        out = mint_link_account()
    except KatapyError as exc:
        print(f'FAILED: {exc}', file=sys.stderr)
        sys.exit(1)
    print('token (first 8):', out['token'][:8] + '…')
    print('activation code:', out['activation_code'])
    print('activate URL:   ', out['activate_url'])
    print('device:         ', out['device'])
