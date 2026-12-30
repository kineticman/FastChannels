"""Discovery TVE browser-assisted login (Bolt / Max platform).

Rebuilt 2026-12-30 with the platform migration (see app/scrapers/discovery_tve.py
and project_discovery_tve_bolt_migration memory). The old flow drove the dead
api.discovery.com "gauth" authorize → MSO → code → /login chain. Live TVE now
runs on WBD's Bolt platform: the web sign-in (play.discovery.com →
/gauth/broker/authorize → Adobe Pass requestor `discovery` → the TV provider →
/v2/login) is Arkose-gated, so a real Camoufox browser drives it and we harvest
the resulting `st` cookie jar (the hbomax.py / Xfinity-TVE cookie-jar pattern).

The flow streams the browser to the admin modal (screenshots + input relay), so
the user picks their TV provider and, for providers whose own login blocks
scripted clients, signs in by hand; stored credentials are autofilled when a
provider form shows up. Completion is detected by the `st` cookie on
.discovery.com turning from anonymous into a signed-in user token.
"""
import base64
import json
import logging
import time
import uuid
from urllib.parse import urlsplit

import redis

from app.worker import flask_app
from app.models import Source
from app.tve.accounts import tve_account_for
from app.config_store import persist_source_config_updates
from app.tve.adobe_pass import TVEAuthError
from app.tve.browser_login.common import (
    SpectrumWantsCoxProvider,
    _watch_spectrum_auth_results,
    _spectrum_signin_error_message,
    MVPD_BROWSER_LOGIN_STATUS_KEY,
    MVPD_BROWSER_LOGIN_INPUT_KEY,
    MVPD_BROWSER_LOGIN_STOP_KEY,
    MVPD_BROWSER_LOGIN_SHOT_KEY,
    _safe_page_url,
    _set_expected_spectrum_username,
    _settle_after_mvpd_navigation,
    _record_tve_login_error,
    _relay_input_and_screenshot,
    _try_autofill_credentials,
    _log_signin_timeout_snapshot,
    _is_browser_death,
    install_browser_login_activity_log,
    uninstall_browser_login_activity_log,
)

logger = logging.getLogger(__name__)

_SOURCE_NAME = 'discovery_tve'
# Deep-link straight to the provider picker ("Connect Your Provider"). The
# homepage buries sign-in behind the account menu and a "Sign in with TV
# Provider" button whose label moves around, so landing on the picker is far
# more reliable; the user then clicks their provider and drives the login.
SIGNIN_URL = 'https://play.discovery.com/auth/providers'
_PROFILE_DIR = '/data/browser_profiles/mvpd_tve'
_LOGIN_TIMEOUT_SECONDS = 240
# WBD's own sites. The saved login is the TV provider's, so it is never typed there.
_WBD_DOMAINS = ('discovery.com', 'discoveryplus.com', 'hbomax.com', 'max.com', 'discomax.com')
_AUTOFILL_MAX_TRIES = 2
# An empty login form still on screen this long after we submitted it means the
# provider turned the login down.
_REJECTED_AFTER_SECONDS = 2.5
_STATUS_REFRESH_SECONDS = 30  # the status expires after 120


def _claims(token: str) -> dict:
    try:
        p = (token or '').split('.')[1]
        p += '=' * (-len(p) % 4)
        data = json.loads(base64.urlsafe_b64decode(p))
        return data if isinstance(data, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _is_user_token(token: str) -> bool:
    """Whether a Bolt `st` is a signed-in user session rather than the
    anonymous one. Goes by the `anonymous` claim, else by a user/account
    identifier claim (fpa tokens carry one once signed in)."""
    claims = _claims(token)
    if not claims:
        return False
    if 'anonymous' in claims:
        return claims['anonymous'] is False
    sub = str(claims.get('sub') or '')
    return bool(claims.get('userId') or claims.get('accountId')
                or (sub and 'anon' not in sub.lower()))


def _is_discovery_cookie(c: dict) -> bool:
    domain = (c.get('domain') or '').lstrip('.').lower()
    return domain == 'discovery.com' or domain.endswith('.discovery.com')


def _capture_session(ctx) -> dict | None:
    """Return {'cookies': [...], 'device_id': ...} once the `st` cookie is a
    signed-in user session, else None. Only Discovery's own cookies are kept."""
    cookies = [c for c in ctx.cookies() if _is_discovery_cookie(c)]
    st = next((c for c in cookies if c['name'] == 'st' and _is_user_token(c['value'])), None)
    if not st:
        return None
    device_id = _claims(st['value']).get('deviceId') or str(uuid.uuid4())
    return {
        # Drop any other (anonymous) st so the scraper never picks the wrong one.
        'cookies': [{'name': c['name'], 'value': c['value']} for c in cookies
                    if c['name'] != 'st' or c is st],
        'device_id': device_id,
        'captured_at': int(time.time()),
    }


def _provider_form_ready(page, username: str) -> bool:
    """True when a TV provider's empty login form is on screen. Not on WBD's
    own pages, and not once the user has started typing a login of their own."""
    url = urlsplit(_safe_page_url(page))
    host = (url.hostname or '').lower()
    if url.scheme != 'https' or any(host == d or host.endswith('.' + d) for d in _WBD_DOMAINS):
        return False
    password_field = page.locator('input[type="password"]:visible')
    if not password_field.count() or password_field.first.input_value(timeout=1000):
        return False
    user_field = page.locator('input[type="email"]:visible, input[type="text"]:visible')
    typed = user_field.first.input_value(timeout=1000).strip() if user_field.count() else ''
    return not typed or typed.lower() == username.lower()


def _run_discovery_browser_assisted_login(r, set_status, source, account, mso_id: str, mso_name: str) -> None:
    """Open play.discovery.com, let the user sign in with their TV provider
    (autofilling stored credentials when a provider form appears), and harvest
    the Bolt `st` cookie jar."""
    try:
        from camoufox.sync_api import Camoufox
    except ImportError:
        set_status('error', 'Camoufox is not installed on this container')
        return

    import os
    try:
        os.makedirs(_PROFILE_DIR, exist_ok=True)
    except Exception as exc:  # noqa: BLE001
        logger.warning('[discovery-mvpd-login] could not create profile dir: %s', exc)

    username = (account.username or '').strip()
    password = account.password or ''
    session = None
    try:
        with Camoufox(headless='virtual', os='windows', humanize=True, window=(1280, 800),
                      persistent_context=True, user_data_dir=_PROFILE_DIR) as ctx:
            page = ctx.pages[0] if ctx.pages else ctx.new_page()
            _watch_spectrum_auth_results(page, 'discovery-mvpd-login')
            page.on('crash', lambda p: logger.warning('[discovery-mvpd-login] page CRASH (%s)', _safe_page_url(p)))
            page.on('pageerror', lambda exc: logger.debug('[discovery-mvpd-login] page JS error: %s', str(exc)[:300]))

            set_status('running', f'Opening Discovery sign-in — choose {mso_name} and sign in…')
            try:
                page.goto(SIGNIN_URL, wait_until='domcontentloaded', timeout=30000)
            except Exception as exc:  # noqa: BLE001
                if _is_browser_death(exc):
                    raise
                set_status('error', f'Discovery TVE: failed to load the sign-in page ({exc})')
                return
            # Protect the first screenshot from cancelling an in-flight SAML
            # bounce (see _settle_after_mvpd_navigation's docstring).
            _settle_after_mvpd_navigation(page, set_status=set_status, source_name=_SOURCE_NAME)

            # Best-effort: nudge the sign-in UI open so the provider picker is
            # the first thing the user sees. Harmless if the control isn't there
            # (the relay lets the user drive it by hand).
            for label in ('Sign In', 'Sign in', 'Log In', 'Log in'):
                try:
                    btn = page.get_by_text(label, exact=True)
                    if btn.count():
                        btn.first.click(timeout=2500)
                        break
                except Exception as exc:  # noqa: BLE001
                    if _is_browser_death(exc):
                        raise

            # Stored credentials are filled in when the provider's form shows up,
            # which is only after the user has picked it from Discovery's list,
            # however long that takes. Forms that ask for the email on a page of
            # its own, and captchas, are left to the user.
            autofill_tries = _AUTOFILL_MAX_TRIES if username and password else 0
            _set_expected_spectrum_username(page, username)

            shown = {'message': '', 'at': 0.0}

            def say(message: str) -> None:
                now = time.monotonic()
                if message != shown['message'] or now - shown['at'] > _STATUS_REFRESH_SECONDS:
                    shown.update(message=message, at=now)
                    set_status('running', message, _safe_page_url(page))

            def show_filled() -> None:
                """Publish the half-filled form: the loop below, which sends
                the screenshots, stands still while the login is typed."""
                try:
                    r.setex(MVPD_BROWSER_LOGIN_SHOT_KEY, 30, page.screenshot(type='jpeg', quality=60))
                    page.wait_for_timeout(700)  # longer than the window's 400 ms refresh
                except Exception as exc:  # noqa: BLE001
                    if _is_browser_death(exc):
                        raise

            say(f'Choose {mso_name} below, then sign in…')
            submitted = rejected = False
            spectrum_error = None
            form_since = None
            started = time.monotonic()
            deadline = started + _LOGIN_TIMEOUT_SECONDS
            last_shot = 0.0
            cancelled = False
            while time.monotonic() < deadline:
                if r.exists(MVPD_BROWSER_LOGIN_STOP_KEY):
                    cancelled = True
                    break
                now = time.monotonic()
                if now - last_shot > 0.25:
                    last_shot = now
                    if _relay_input_and_screenshot(page, r, waiting_since=started):
                        cancelled = True
                        break
                try:
                    session = _capture_session(ctx)
                except Exception as exc:  # noqa: BLE001
                    if _is_browser_death(exc):
                        raise
                    session = None
                if session:
                    break
                # Spectrum pages that no waiting will fix (bot check, outage).
                # A plain wrong password isn't one: the user can retype it.
                spectrum_error = _spectrum_signin_error_message(page, 'Discovery TVE', mso_id)
                if spectrum_error:
                    break
                if autofill_tries:
                    try:
                        if _provider_form_ready(page, username):
                            autofill_tries -= 1
                            say('Filling in your saved login…')
                            if _try_autofill_credentials(
                                page, username, password, r=r,
                                stop_key=MVPD_BROWSER_LOGIN_STOP_KEY, input_key=MVPD_BROWSER_LOGIN_INPUT_KEY,
                                navigation_already_settled=True,
                                log_tag='discovery-mvpd-login', source_name=_SOURCE_NAME,
                                on_filled=show_filled,
                            ):
                                autofill_tries = 0  # once: a wrong password must not be resent
                                submitted = True
                                say(f'Filled in your saved login, waiting for {mso_name}…')
                            else:
                                say(f'Couldn\'t fill in your saved login. Sign in to {mso_name} below.')
                    except Exception as exc:  # noqa: BLE001
                        if _is_browser_death(exc):
                            raise
                elif submitted and not rejected:
                    try:
                        empty_form = _provider_form_ready(page, username)
                    except Exception as exc:  # noqa: BLE001
                        if _is_browser_death(exc):
                            raise
                        empty_form = False  # mid-navigation
                    form_since = (form_since or now) if empty_form else None
                    if form_since and now - form_since > _REJECTED_AFTER_SECONDS:
                        rejected = True
                        logger.info('[discovery-mvpd-login] %s did not accept the saved login', mso_name)
                        say(f'{mso_name} didn\'t accept your saved login. Type it below, '
                            'or fix it in Settings → TV Everywhere and try again.')
                say(shown['message'])
                page.wait_for_timeout(120)

            if cancelled:
                set_status('stopped', 'Cancelled')
                return
            if spectrum_error:
                _record_tve_login_error('discovery', spectrum_error)
                set_status('error', spectrum_error)
                return
            if not session:
                _log_signin_timeout_snapshot(page, 'discovery-mvpd-login')
                set_status('error', 'Discovery TVE: timed out waiting for sign-in to complete.')
                return
    except BaseException as exc:  # noqa: BLE001
        if r.exists(MVPD_BROWSER_LOGIN_STOP_KEY):
            set_status('stopped', 'Cancelled')
            return
        if isinstance(exc, SpectrumWantsCoxProvider):
            # IDLI-4213, "choose Cox Spectrum": an answer for the user, not a
            # crash. The user picks the provider on Discovery's page, so the
            # saved one isn't switched for them.
            _record_tve_login_error('discovery', str(exc))
            set_status('error', str(exc))
            return
        logger.exception('[discovery-mvpd-login] browser-assisted session failed')
        set_status('error', f'Browser session failed: {exc}')
        return

    with flask_app.app_context():
        persist_source_config_updates(source.id, {
            'cookie_jar': session,
            'cookie_jar_captured_at': session['captured_at'],
            'signin_error': None,
        })
    set_status('success', f'Signed in — Discovery TVE authorized via {mso_name}.')
    logger.info('[discovery-mvpd-login] paired mso_id=%s (browser-assisted, %d cookies)',
                mso_id, len(session['cookies']))
    try:
        from app.routes.tasks import trigger_scrape
        # This runs on the Camoufox relay thread, which has no app context of
        # its own (the one pushed in run_discovery_browser_login is on another
        # thread), so wrap the enqueue — otherwise it falls back to a context-
        # less thread that can't persist the new channels.
        with flask_app.app_context():
            trigger_scrape('discovery_tve', force_full=True)
    except Exception as exc:  # noqa: BLE001
        logger.debug('[discovery-mvpd-login] post-login rescrape not triggered: %s', exc)


def run_discovery_browser_login(mso_id: str):
    """Standalone "Sign in" for Discovery TVE (Bolt platform). Streams the
    browser to the admin modal and harvests the `st` cookie jar."""
    _ctx = flask_app.app_context()
    _ctx.push()
    _ctx_popped = {'v': False}
    _activity_handler = None
    try:
        try:
            r = redis.from_url(flask_app.config['REDIS_URL'])
            r.ping()
        except Exception as exc:  # noqa: BLE001
            logger.warning('[discovery-mvpd-login] Redis unavailable, aborting: %s', exc)
            return
        _activity_handler = install_browser_login_activity_log(r)

        def set_status(state: str, message: str = '', url: str = ''):
            try:
                r.setex(MVPD_BROWSER_LOGIN_STATUS_KEY, 120,
                        json.dumps({'state': state, 'message': message, 'url': url,
                                    'requestor_id': 'Discovery TVE', 'steps': []}))
            except Exception:  # noqa: BLE001
                pass

        r.delete(MVPD_BROWSER_LOGIN_STOP_KEY)
        r.delete(MVPD_BROWSER_LOGIN_INPUT_KEY)
        set_status('running', 'Signing in to Discovery TVE…')

        source = Source.query.filter_by(name='discovery_tve').first()
        if not source:
            set_status('error', 'Discovery TVE source not found.')
            return
        account = tve_account_for(_SOURCE_NAME)
        if not account or not account.is_enabled:
            set_status('error', 'TVE credentials are not configured in Settings.')
            return
        mso_name = ((account.config or {}).get('selected_mso_name') or mso_id).strip()

        _ctx.pop()
        _ctx_popped['v'] = True
        _run_discovery_browser_assisted_login(r, set_status, source, account, mso_id, mso_name)
    except Exception as exc:  # noqa: BLE001
        logger.exception('[discovery-mvpd-login] login job failed')
        try:
            r.setex(MVPD_BROWSER_LOGIN_STATUS_KEY, 120,
                    json.dumps({'state': 'error', 'message': f'Discovery TVE: {exc}',
                                'url': '', 'requestor_id': 'Discovery TVE', 'steps': []}))
        except Exception:  # noqa: BLE001
            pass
        _record_tve_login_error('discovery', str(exc)[:300])
    finally:
        uninstall_browser_login_activity_log(_activity_handler)
        if not _ctx_popped['v']:
            _ctx.pop()
