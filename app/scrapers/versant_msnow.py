"""
versant_msnow.py — signing in with an MS NOW Membership (ms.now's own paid
subscription), the second way to get MS NOW on the Versant source. It covers
MS NOW only; the other Versant networks need a TV provider.

Not a scraper of its own: versant_tve.py uses it for the `msnow` channel.

- Sign-in is email + password to Versant's account service (register.ms.now),
  which wants an invisible reCAPTCHA token, so a Camoufox browser drives the
  real ms.now/sign-in page in a sign-in queue job.
- What's kept is that service's SESSION cookie (90 days). It mints short
  (5 min) access tokens with a plain POST — no browser, no captcha.
- api.ms.now's `drmProtectedAsset` takes such a token and returns the same
  kind of Widevine DASH + AxDRM license token the TV-provider path gets from
  ViewLift, against the same license server.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import time
import uuid

import requests

from ..tve.adobe_pass import TVEAuthError, TVENotAuthorizedError

logger = logging.getLogger(__name__)

CHANNEL_ID = 'msnow'
SIGNIN_URL = 'https://www.ms.now/sign-in'
ORIGIN = 'https://www.ms.now'
ACCOUNT_API = 'https://register.ms.now/api/v4/client/502'
GRAPHQL_URL = 'https://api.ms.now/graphql'
# ms.now/live's own player settings (MSNBCLiveVideoSettings.liveVideoId).
LIVE_VIDEO_ID = '90d1ee33-952c-4d22-912f-02f7d4a07a1a'
_QUERY = ('query DrmProtectedAsset($id: String!, $drmAsset: drmAssetType!, $options: Int, '
          '$skipEntitlementCheck: Boolean) { drmProtectedAsset(id: $id, drmAsset: $drmAsset, '
          'options: $options, skipEntitlementCheck: $skipEntitlementCheck) { videoAsset } }')

STATUS_KEY = 'msnow:login:status'
STATUS_TTL = 420
_PROFILE_BASE = '/data/browser_profiles'
_STEP_TIMEOUT = 45.0
# Automatic sign-ins (a dead session found at play time) at most this often.
_RELOGIN_KEY = 'msnow:relogin'
_RELOGIN_EVERY = 3600


class SessionExpired(TVEAuthError):
    """The saved SESSION cookie no longer works; only a new sign-in helps."""


def login_status(state: str, message: str = '') -> dict:
    return {'state': state, 'message': message, 'at': int(time.time())}


def configured(config: dict) -> bool:
    """The card is set to MS NOW Membership and has both credentials."""
    return config.get('sign_in_method') == 'subscription' and bool((config.get('msnow_email') or '').strip() and config.get('msnow_password'))


def saved_session(config: dict) -> dict | None:
    """The saved sign-in, if it belongs to the email now on the card."""
    session = config.get('msnow_session') or {}
    email = (config.get('msnow_email') or '').strip().casefold()
    if not session.get('cookies') or not configured(config) or session.get('email', '').casefold() != email:
        return None
    return session


def _access_token(session: dict) -> str:
    headers = {'User-Agent': session['user_agent'], 'Origin': ORIGIN, 'Referer': ORIGIN + '/'}
    try:
        r = requests.post(f'{ACCOUNT_API}/users/{session["user_id"]}/auth/token',
                          json={'scope': 'users:read_write', 'refresh_entitlements': False},
                          headers=headers, cookies=session['cookies'], timeout=20)
        body = r.json()
        token = (body.get('data') or {}).get('access_token')
    except (requests.RequestException, ValueError, AttributeError) as exc:
        raise TVEAuthError(f'MS NOW: could not renew the sign-in: {type(exc).__name__}') from exc
    if token:
        return token
    code = (body.get('error') or {}).get('code')
    # AUTH_1011 is the one answer that means the session itself is gone.
    if code == 'AUTH_1011':
        raise SessionExpired('MS NOW: the membership sign-in has expired.')
    raise TVEAuthError(f'MS NOW: could not renew the sign-in (HTTP {r.status_code} {code or ""}).')


def widevine_asset(session: dict) -> dict:
    """{'url', 'licenseToken', ...} for the live channel, as this member."""
    token = _access_token(session)
    try:
        r = requests.post(
            GRAPHQL_URL, timeout=20,
            headers={'User-Agent': session['user_agent'], 'Origin': ORIGIN, 'Referer': ORIGIN + '/',
                     'Authorization': f'Bearer {token}', 'x-user-id': str(session['user_id'])},
            json={'query': _QUERY, 'variables': {'id': LIVE_VIDEO_ID, 'drmAsset': 'FullEpisode',
                                                 'options': 0, 'skipEntitlementCheck': False}})
        body = r.json()
    except (requests.RequestException, ValueError) as exc:
        raise TVEAuthError(f'MS NOW: could not reach ms.now: {type(exc).__name__}') from exc
    raw = ((body.get('data') or {}).get('drmProtectedAsset') or {}).get('videoAsset')
    if not raw:
        errors = body.get('errors') or [{}]
        raise TVEAuthError(f'MS NOW: no stream returned: {str(errors[0].get("message") or r.status_code)[:200]}')
    asset = json.loads(raw)
    info = (asset.get('video') or {}).get('streamingInfo') or {}
    widevine = (info.get('videoAssets') or {}).get('widevine') or {}
    if not asset.get('playable') or not widevine.get('url') or not widevine.get('licenseToken'):
        raise TVENotAuthorizedError('MS NOW: this account has no playable membership.')
    return widevine


def enqueue_login(source_id: int) -> None:
    from ..routes.tasks import get_signin_queue
    get_signin_queue().enqueue('app.scrapers.versant_msnow.run_msnow_login', source_id, job_timeout=300)


def request_relogin(source_id: int, config: dict) -> None:
    """Queue a sign-in with the saved password, unless the last one failed (a
    wrong password must not be retried forever) or one was queued recently."""
    if config.get('msnow_signin_error'):
        return
    try:
        import redis
        from flask import current_app
        if redis.from_url(current_app.config['REDIS_URL']).set(_RELOGIN_KEY, '1', nx=True, ex=_RELOGIN_EVERY):
            enqueue_login(source_id)
    except Exception as exc:  # noqa: BLE001 — the play error matters more
        logger.warning('[versant_tve] could not queue the MS NOW sign-in: %s', exc)


def _drive_login(page, ctx, email: str, password: str) -> dict:
    """Sign in on the real page; return the session to save."""
    seen: dict = {}

    def on_response(response):
        for step in ('search/profile', 'signin'):
            if response.url.endswith(f'/users/{step}') and response.request.method == 'POST':
                try:
                    seen[step] = response.json()
                except Exception:  # noqa: BLE001
                    seen[step] = {}

    def wait_for(step: str) -> dict:
        deadline = time.time() + _STEP_TIMEOUT
        while time.time() < deadline:
            if step in seen:
                return seen[step]
            page.wait_for_timeout(500)
        raise RuntimeError('ms.now did not answer the sign-in. Try again.')

    ctx.on('response', on_response)
    page.goto(SIGNIN_URL, timeout=45000, wait_until='domcontentloaded')
    page.wait_for_timeout(5000)
    field = page.wait_for_selector('input[type=email]', timeout=20000, state='visible')
    field.fill(email)
    field.press('Enter')

    # For an unknown email the next screen creates an account, so never go on
    # to type the password there.
    found = (wait_for('search/profile').get('data') or {}).get('result') or []
    if not any(a.get('is_registered') for a in found):
        raise RuntimeError('There is no MS NOW account for that email.')
    try:
        field = page.wait_for_selector('input[type=password]', timeout=20000, state='visible')
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError('ms.now did not ask for a password. If you sign in to MS NOW with Google or '
                           'Apple, set a password on ms.now first.') from exc
    field.fill(password)
    field.press('Enter')

    body = wait_for('signin')
    data = body.get('data') or {}
    if not data.get('access_token'):
        code = (body.get('error') or {}).get('code')
        if code == 'AUTH_1037':
            raise RuntimeError('MS NOW rejected that email and password.')
        raise RuntimeError(f'MS NOW refused the sign-in ({code or "no reason given"}).')
    if 'Member' not in (data.get('app_access') or []):
        raise RuntimeError('That account signed in, but it has no MS NOW Membership.')
    page.wait_for_timeout(2000)
    cookies = {c['name']: c['value'] for c in ctx.cookies() if 'register.ms.now' in c['domain']}
    if 'SESSION' not in cookies:
        raise RuntimeError('MS NOW signed in but sent no session cookie.')
    return {'user_id': str(data['user_id']), 'email': email, 'cookies': cookies,
            'user_agent': page.evaluate('navigator.userAgent'), 'signed_in_at': int(time.time())}


def run_msnow_login(source_id: int) -> None:
    """RQ job: sign in to MS NOW with Camoufox and save the session on the
    Versant source. Status is published to STATUS_KEY."""
    import redis

    from app.worker import flask_app
    from ..config_store import persist_source_config_updates, persist_source_cache_updates
    from ..models import Source

    with flask_app.app_context():
        r = redis.from_url(flask_app.config['REDIS_URL'])

        def set_status(state: str, message: str = '') -> None:
            r.setex(STATUS_KEY, STATUS_TTL, json.dumps(login_status(state, message)))

        src = Source.query.filter_by(name='versant_tve').first()
        if not src or src.id != source_id or not configured(src.config or {}):
            set_status('error', 'Add your MS NOW email and password first.')
            return
        email = src.config['msnow_email'].strip()
        password = src.config['msnow_password']
        try:
            from camoufox.sync_api import Camoufox
        except ImportError:
            set_status('error', 'Camoufox is not installed on this container.')
            return

        profile_dir = os.path.join(_PROFILE_BASE, f'msnow-{uuid.uuid4().hex[:8]}')
        os.makedirs(profile_dir, exist_ok=True)
        set_status('signing-in', 'Signing in on ms.now…')
        try:
            with Camoufox(headless='virtual', os='windows', humanize=True, window=(1280, 800),
                          persistent_context=True, user_data_dir=profile_dir) as ctx:
                page = ctx.pages[0] if ctx.pages else ctx.new_page()
                session = _drive_login(page, ctx, email, password)
        except Exception as exc:  # noqa: BLE001
            # Playwright's message can quote what was being typed: its type only.
            why = type(exc).__name__ if type(exc).__module__.startswith('playwright') else str(exc)[:300]
            logger.warning('[versant_tve] MS NOW sign-in failed: %s', why)
            persist_source_config_updates(src.id, {'msnow_signin_error': why})
            set_status('error', why)
            return
        finally:
            shutil.rmtree(profile_dir, ignore_errors=True)

        persist_source_config_updates(src.id, {'msnow_session': session, 'msnow_signin_error': None})
        # Drop any MS NOW stream cached from the TV-provider sign-in.
        _forget_playback(src.id, persist_source_cache_updates)
        logger.info('[versant_tve] signed in with an MS NOW Membership')
        set_status('success', 'Signed in to MS NOW.')


def _forget_playback(source_id: int, persist) -> None:
    from ..config_store import load_source_cache
    playback = dict((load_source_cache(source_id) or {}).get('versant_playback') or {})
    if playback.pop(CHANNEL_ID, None) is not None:
        persist(source_id, {'versant_playback': playback})


def sign_out(source_id: int) -> None:
    from ..config_store import persist_source_config_updates, persist_source_cache_updates
    persist_source_config_updates(source_id, {'msnow_session': None, 'msnow_signin_error': None,
                                              'msnow_email': None, 'msnow_password': None})
    _forget_playback(source_id, persist_source_cache_updates)
