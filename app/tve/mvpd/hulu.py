"""Hulu (Hulu + Live TV) sign-in — one of the pluggable MVPD login backends
dispatched by app/tve/mvpd/__init__.py's login_to_mvpd().

Hulu's own login page is reCAPTCHA-gated, so a scripted password sign-in is
out. Instead the account is linked once with Hulu's device code (the user
enters a code at hulu.com/activate), which gives a long-lived Hulu device
token. From then on every Adobe Pass sign-in through Hulu is scripted.

There is one saved link for the whole install, used by Hulu + Live TV, the
shared TV Everywhere sign-in and CBS. It lives in the tve_accounts row
SHARED_LINK_ID. A source with its own separate TV provider sign-in keeps its own
link on that account instead. Every renewal goes through signed_in_link().

The scripted sign-in:

  device_token  --/v2/device/device_token/authenticate-->  user_token (12h)
  user_token as the `_hulu_session` cookie
      --GET auth.hulu.com/v1/oauth2/authorize?<Adobe's OAuth params>-->  {code, state}
  Adobe's redirect_uri?code=&state=  --follow-->  the network's own callback

This is what Hulu's own login page does in the browser once it sees a
signed-in session (hoth-ui OAuth2ClientHandler: authn_entitlements, then
oauth2/authorize, both with `Cookie: _hulu_session=<token>`). All of it was
verified live 2026-11-17 against Discovery TVE (dev/hulu/FINDINGS.md):

  - /v1/device/code/authenticate answers 404 (errorCode 1004) until the code
    is entered, then the normal auth response.
  - The device token ROTATES on every refresh; the reply's token must be
    saved. A token that has already been rotated still refreshes, so two
    workers refreshing at once don't lock the account out.
  - The Adobe callback needs no cookies from the earlier authenticate step;
    a fresh session follows it to the network's code URL.
  - oauth2/authorize hands out a code even for a plan without Live TV;
    Discovery then fails with a misleading "activation code has expired".
    So the entitlement check runs first and gives the real reason.
"""
from __future__ import annotations

import fcntl
import html
import logging
import re
import secrets
import time
from contextlib import contextmanager
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit

import requests

from ..adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

AUTH_BASE = 'https://auth.hulu.com'
ACTIVATE_URL = 'https://hulu.com/activate'  # → auth.hulu.com/activate
ACCOUNT_KEY = 'hulu_device'
SHARED_LINK_ID = 'hulu_link'  # tve_accounts.provider_id of the shared link's row
_RELINK_HINT = 'Link Hulu again with a new code.'
# Identity the Hulu Android app presents. device_id 166 is the app's fixed id
# for Android; the serial is ours, made once per link and kept with it.
_APP_VERSION = '6.34.0+18552420-google'
_DEVICE_ID = '166'
_MODEL = 'Pixel 7'
# Refresh the user token once less than this much of its life is left.
_USER_TOKEN_MARGIN = 30 * 60


class HuluNotLinked(TVEAuthError):
    """The account has no linked Hulu device (or Hulu revoked it); only a new
    "Sign in on my phone" can fix it."""
    signin_needed = True


def _headers(serial: str) -> dict[str, str]:
    return {
        'User-Agent': f'Hulu/{_APP_VERSION} (Android 13; en_US; {_MODEL}; Build/TQ3A.230901.001;)',
        'X-Hulu-User-Agent': f'androidv4/{_APP_VERSION}/{serial};OS_33,MODEL_{_MODEL}',
    }


def _device_fields(serial: str) -> dict[str, str]:
    return {
        'serial_number': serial, 'friendly_name': _MODEL, 'device_id': _DEVICE_ID,
        'device_platform': 'Android', 'time_zone': 'America/New_York',
    }


def _auth_data(reply: dict) -> dict:
    # Device-code replies are wrapped in "data"; refresh replies are not.
    data = reply.get('data') if isinstance(reply.get('data'), dict) else reply
    return data or {}


def _link_from_auth(serial: str, data: dict, previous: dict | None = None) -> dict:
    link = dict(previous or {})
    link['serial'] = serial
    if data.get('device_token'):
        link['device_token'] = data['device_token']
    if data.get('user_token'):
        link['user_token'] = data['user_token']
        link['user_token_expires_at'] = int(time.time()) + int(data.get('expires_in') or 0)
    link.setdefault('linked_at', int(time.time()))
    link['refreshed_at'] = int(time.time())
    return link


# ── device-code linking (used by the phone sign-in, app/tve/link_login.py) ──

def new_serial() -> str:
    return secrets.token_hex(8)


def register_device_code(serial: str) -> str:
    """Starts a link; returns the code the user enters at ACTIVATE_URL."""
    r = requests.post(f'{AUTH_BASE}/v1/device/code/register', headers=_headers(serial), timeout=20,
                      data={'serial_number': serial, 'friendly_name': _MODEL})
    if r.status_code != 200:
        raise TVEAuthError(f'Hulu did not hand out a sign-in code (HTTP {r.status_code}).')
    code = ((r.json() or {}).get('code') or '').strip()
    if not code:
        raise TVEAuthError('Hulu did not hand out a sign-in code.')
    return code


def poll_device_code(code: str, serial: str) -> dict | None:
    """None until the code has been entered; then the new link dict."""
    r = requests.post(f'{AUTH_BASE}/v1/device/code/authenticate', headers=_headers(serial), timeout=20,
                      data={'code': code, **_device_fields(serial)})
    if r.status_code == 404:
        return None  # errorCode 1004: not entered yet
    if r.status_code != 200:
        raise TVEAuthError(f'Hulu sign-in check returned HTTP {r.status_code}: {r.text[:200]}')
    data = _auth_data(r.json() or {})
    if not data.get('device_token'):
        raise TVEAuthError('Hulu sign-in finished without a device token.')
    return _link_from_auth(serial, data)


# ── the saved link ──────────────────────────────────────────────────────────
# `account` below is the TVEAccount signing in, or None for sources that have no
# TVE account (Hulu + Live TV, CBS). Only a separate per-source sign-in holds its
# own link; everything else means the shared one.

def _own_link(account) -> bool:
    return account is not None and account.is_separate()


def _holder(account, *, create: bool = False):
    """The row that holds `account`'s link, read fresh (another process may have
    rotated the token), or None when the shared row doesn't exist yet."""
    from ...extensions import db
    from ...models import TVEAccount

    if _own_link(account):
        try:
            db.session.refresh(account)
        except Exception:  # noqa: BLE001 - a detached/new row: use what we have
            pass
        return account
    row = TVEAccount.query.filter_by(provider_id=SHARED_LINK_ID).populate_existing().first()
    if row is None and create:
        row = TVEAccount(provider_id=SHARED_LINK_ID, display_name='Hulu', is_enabled=False, config={})
        db.session.add(row)
    return row


def _saved(account) -> dict:
    row = _holder(account)
    link = ((row.config or {}) if row else {}).get(ACCOUNT_KEY)
    return link if isinstance(link, dict) else {}


def hulu_link(account=None) -> dict | None:
    link = _saved(account)
    return link if link.get('device_token') and link.get('serial') else None


def save_hulu_link(account, link: dict | None) -> None:
    """Writes the link (None removes it, keeping the device serial so linking
    again doesn't add another device to the Hulu account)."""
    from ...extensions import db

    row = _holder(account, create=True)
    cfg = dict(row.config or {})
    if link:
        cfg[ACCOUNT_KEY] = link
    elif (cfg.get(ACCOUNT_KEY) or {}).get('serial'):
        cfg[ACCOUNT_KEY] = {'serial': cfg[ACCOUNT_KEY]['serial']}
    row.config = cfg
    db.session.commit()


def new_link_serial(account=None) -> str:
    """Reuse the saved serial when relinking, so Hulu keeps showing one
    FastChannels device instead of a new one per link."""
    return _saved(account).get('serial') or new_serial()


def shared_status() -> dict:
    """What the admin pages show about the shared link."""
    link = hulu_link()
    return {'linked': bool(link), 'refused': bool(link and link.get('refused_at'))}


def unlink_shared() -> None:
    """Forgets the shared link, including the copies older versions kept (and
    the upgrade adopted from). No Hulu logout call."""
    from ...models import Source, TVEAccount
    from ..accounts import SHARED_PROVIDER_ID

    old = [Source.query.filter_by(name=name).first() for name in ('hulu_live', 'cbs_sports')]
    old.append(TVEAccount.query.filter_by(provider_id=SHARED_PROVIDER_ID).first())
    for row in old:
        if row and ACCOUNT_KEY in (row.config or {}):
            row.config = {k: v for k, v in row.config.items() if k != ACCOUNT_KEY}
    if old[0]:
        old[0].config = {k: v for k, v in (old[0].config or {}).items()
                         if k not in ('live_tv', 'max_streams', 'plan_checked_at', 'signin_error')}
    save_hulu_link(None, None)  # commits all of the above


@contextmanager
def _refresh_lock(account, timeout_s: float = 10.0):
    """One renewal at a time per link, across processes. Gives up after
    timeout_s and goes ahead: a rotated device token still refreshes."""
    name = account.id if _own_link(account) else 'shared'
    with open(f'/tmp/fastchannels-hulu-link-{name}.lock', 'a') as lock_file:
        deadline = time.monotonic() + timeout_s
        while True:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.25)  # gevent-patched: other greenlets keep running
        yield  # closing the file releases the lock


def refresh_link(link: dict, *, relink_hint: str = 'Use "Sign in on my phone" to link Hulu again.',
                 timeout=20) -> dict:
    """Renews a link: a new user token and (usually) a rotated device token.
    Saves nothing; the caller must store the returned link right away, since
    the old device token is superseded. Raises HuluNotLinked when Hulu refuses
    the device token, TVEAuthError for anything worth retrying."""
    serial = link['serial']
    try:
        r = requests.post(f'{AUTH_BASE}/v2/device/device_token/authenticate', headers=_headers(serial),
                          timeout=timeout, data={'device_token': link['device_token'], 'action': 'token_refresh',
                                                 **_device_fields(serial)})
    except requests.RequestException as exc:
        raise TVEAuthError(f'Could not reach Hulu to renew the sign-in; will retry: {exc}') from exc
    if r.status_code in (400, 401, 403):
        logger.info('[hulu] device token refused (HTTP %s): %s', r.status_code, r.text[:200])
        raise HuluNotLinked(f'Hulu no longer accepts this FastChannels sign-in. {relink_hint}')
    if r.status_code != 200:
        raise TVEAuthError(f'Hulu returned HTTP {r.status_code} renewing the sign-in; will retry.')
    data = _auth_data(r.json() or {})
    if not data.get('user_token'):
        raise TVEAuthError('Hulu renewed the sign-in without a user token; will retry.')
    new_link = _link_from_auth(serial, data, previous=link)
    logger.info('[hulu] renewed the Hulu sign-in (device token rotated: %s)',
                new_link['device_token'] != link['device_token'])
    return new_link


def user_token_fresh(link: dict | None) -> bool:
    return bool(link and link.get('user_token')
                and int(link.get('user_token_expires_at') or 0) - time.time() > _USER_TOKEN_MARGIN)


def api_headers(link: dict) -> dict[str, str]:
    """Headers for Hulu's app APIs (guide, playlist, users/self) as the
    linked Android device, with its current user token."""
    return {**_headers(link['serial']), 'Authorization': f"Bearer {link['user_token']}",
            'Accept': 'application/json'}


LIVE_TV_PACKAGES = {'16', '38'}  # Live TV; 38 is the Spanish Live TV bundle


def user_info(link: dict, timeout=20) -> dict:
    """The signed-in Hulu user with its subscription (package_ids, features)."""
    r = requests.get('https://home.hulu.com/v3/users/self', headers=api_headers(link), timeout=timeout,
                     params={'action': 'login', 'expand': 'subscriptions'})
    r.raise_for_status()
    return (r.json() or {}).get('data') or {}


def signed_in_link(account=None, *, force: bool = False, timeout=20,
                   relink_hint: str = _RELINK_HINT) -> dict:
    """The saved link with a user token that has some life left, renewing (and
    saving the rotated device token) when needed. A link Hulu refuses is kept
    and marked, so the pages can say it needs linking again."""
    link = hulu_link(account)
    if not link:
        raise HuluNotLinked(f'Hulu isn\'t linked to FastChannels yet. {relink_hint}')
    if user_token_fresh(link) and not force:
        return link
    with _refresh_lock(account):
        stored = hulu_link(account)  # someone may have renewed it while we waited
        if not stored:
            raise HuluNotLinked(f'Hulu isn\'t linked to FastChannels any more. {relink_hint}')
        if user_token_fresh(stored) and (not force or stored.get('user_token') != link.get('user_token')):
            return stored
        try:
            new_link, refused = refresh_link(stored, relink_hint=relink_hint, timeout=timeout), None
            new_link.pop('refused_at', None)
        except HuluNotLinked as exc:
            new_link, refused = {**stored, 'refused_at': int(time.time())}, exc
        # Don't bring back a link unlinked, or overwrite one replaced, meanwhile.
        if (hulu_link(account) or {}).get('device_token') == stored['device_token']:
            save_hulu_link(account, new_link)
        if refused:
            raise refused
        return new_link


def user_token(account=None, *, force_refresh: bool = False) -> str:
    return signed_in_link(account, force=force_refresh)['user_token']


# ── the MVPD login itself ───────────────────────────────────────────────────

def _oauth_params(page_url: str) -> dict[str, str]:
    parts = urlsplit(page_url or '')
    if parts.netloc != 'auth.hulu.com' or not parts.path.startswith('/oauth2/login'):
        raise TVEAuthError(f'Unexpected Hulu login page: {parts.netloc}{parts.path}')
    params = {k: v[0] for k, v in parse_qs(parts.query).items()}
    for required in ('client_id', 'redirect_uri', 'state'):
        if not params.get(required):
            raise TVEAuthError(f'Hulu login page is missing {required}.')
    return params


def _get(path: str, params: dict, token: str) -> requests.Response:
    return requests.get(f'{AUTH_BASE}{path}', params=params, timeout=20, headers={
        'User-Agent': _headers('0')['User-Agent'], 'Accept': 'application/json',
        'Cookie': f'_hulu_session={token}',
    })


def hulu_oauth_login(page_url: str, account, *, link: dict | None = None) -> str:
    """Completes the Hulu step of an Adobe Pass sign-in from Adobe's redirect
    to auth.hulu.com/oauth2/login, and returns the URL the network's callback
    finally lands on (login_to_mvpd()'s contract). `link` signs in with a link
    that isn't saved yet; its user token must be current."""
    params = _oauth_params(page_url)
    token = link['user_token'] if link else user_token(account)
    for attempt in (1, 2):
        r = _get('/v1/user/authn_entitlements', params, token)
        if r.status_code in (401, 403) and attempt == 1 and not link:
            token = user_token(account, force_refresh=True)  # Hulu dropped the user token early
            continue
        break
    if r.status_code != 200:
        raise TVEAuthError(f'Hulu entitlement check returned HTTP {r.status_code}: {r.text[:200]}')
    resources = (r.json() or {}).get('resources') or [{}]
    if not resources[0].get('authorized'):
        raise TVENotAuthorizedError(
            'Your Hulu plan doesn\'t include Live TV, so Hulu can\'t sign in to TV Everywhere networks.')

    r = _get('/v1/oauth2/authorize', params, token)
    if r.status_code != 200 or not (r.json() or {}).get('code'):
        raise TVEAuthError(f'Hulu sign-in returned HTTP {r.status_code}: {r.text[:200]}')
    reply = r.json()
    callback = f"{params['redirect_uri']}?{urlencode({'code': reply['code'], 'state': reply.get('state') or params['state']})}"
    landed = _follow_callback(callback)
    logger.info('[hulu] signed in through Hulu for %s', params.get('requestor_id') or params['client_id'])
    return landed


def _follow_callback(url: str) -> str:
    """Hands Hulu's code to Adobe and follows the redirects to wherever the
    network's callback lands. The sign-in is recorded once Adobe has taken
    the code (the first hop), so a network landing page that errors or times
    out afterwards isn't a failure: the URL it was sent to (which carries any
    code the network needs, e.g. Discovery's gauth-sync?code=) is returned."""
    session = requests.Session()
    headers = {'User-Agent': _headers('0')['User-Agent'], 'Accept': 'text/html,*/*'}
    for hop in range(10):
        try:
            r = session.get(url, headers=headers, allow_redirects=False, timeout=30)
        except requests.RequestException as exc:
            if hop == 0:
                raise TVEAuthError(f'Could not finish the Hulu sign-in with Adobe: {exc}') from exc
            return url
        location = r.headers.get('location')
        if r.status_code not in (301, 302, 303, 307, 308) or not location:
            if hop == 0 and r.status_code >= 400:
                raise TVEAuthError(f'Adobe refused the Hulu sign-in (HTTP {r.status_code}): {r.text[:200]}')
            return url
        url = urljoin(url, location)
    return url


def _find_hulu_login(url: str) -> str | None:
    """Follows a network's sign-in link (the one the phone sign-in would show
    the user) to Hulu's login page, or None if it never gets there, e.g. a
    page that wants a code typed in."""
    session = requests.Session()
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                             '(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36',
               'Accept': 'text/html,*/*'}
    for _ in range(10):
        parts = urlsplit(url)
        if parts.netloc == 'auth.hulu.com' and parts.path.startswith('/oauth2/login'):
            return url
        try:
            r = session.get(url, headers=headers, allow_redirects=False, timeout=30)
        except requests.RequestException:
            return None
        location = r.headers.get('location')
        if r.status_code in (301, 302, 303, 307, 308) and location:
            url = urljoin(url, location)
            continue
        # A page that sends the browser on with a meta refresh or script.
        m = re.search(r'https://auth\.hulu\.com/oauth2/login\?[^"\'<>\s]+', html.unescape(r.text or ''))
        return m.group(0) if m else None
    return None


def complete_signin_url(url: str, account, *, link: dict | None = None) -> bool:
    """Finishes a network's sign-in link through the linked Hulu device
    instead of the user opening it. False when the link doesn't lead to
    Hulu's login page (the caller shows it to the user as before). Raises
    TVENotAuthorizedError when Hulu says the plan doesn't cover it."""
    login_url = _find_hulu_login(url)
    if not login_url:
        return False
    hulu_oauth_login(login_url, account, link=link)
    return True
