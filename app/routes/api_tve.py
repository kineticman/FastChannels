import json
import logging
import os as _os

logger = logging.getLogger(__name__)
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request, current_app
from ..extensions import db
from ..models import Source, TVEAccount, SourceCache
from ..tve.accounts import (
    SEPARATE_SIGNIN_SOURCES, SHARED_DISPLAY_NAME, SHARED_PROVIDER_ID, clear_signin_state,
    get_or_create_separate_tve_account, get_or_create_shared_tve_account, separate_signin_info,
    separate_tve_account, shared_tve_account, source_for_network_key, tve_account_for_network,
    uses_separate_signin,
)
from ..tve.adobe_pass import TVEAuthError, verify_mvpd_history
from ..tve.providers import saved_providers, tve_provider_choices, unsupported_network_reason

tve_bp = Blueprint('api_tve', __name__)


@tve_bp.route('/settings/tve/mvpd', methods=['GET', 'POST'])
def tve_mvpd_settings():
    account = get_or_create_shared_tve_account()
    if request.method == 'POST':
        data = request.get_json(force=True) or {}
        provider_choices = {p['id']: p for p in tve_provider_choices(keep=saved_providers(account))}
        selected_mso_id = (data.get('provider_id') or data.get('selected_mso_id') or 'Cox').strip()
        if selected_mso_id not in provider_choices:
            return jsonify({'error': 'Unsupported TVE provider.'}), 400
        selected_provider = provider_choices[selected_mso_id]
        if 'is_enabled' in data:
            account.is_enabled = bool(data['is_enabled'])
        if 'username' in data:
            account.username = (data.get('username') or '').strip() or None
        if data.get('clear_password'):
            account.password = None
        elif 'password' in data and (data.get('password') or ''):
            account.password = data.get('password')

        cfg = dict(account.config or {})
        cfg['selected_mso_id'] = selected_mso_id
        cfg['selected_mso_name'] = selected_provider['name']
        if 'auth_backend' in data:
            auth_backend = (data.get('auth_backend') or 'native').strip()
            if auth_backend not in {'native', 'yt_dlp'}:
                return jsonify({'error': 'Unsupported TVE auth backend.'}), 400
            cfg['auth_backend'] = auth_backend
        if 'adobe_mso_id' in data:
            cfg['adobe_mso_id'] = (data.get('adobe_mso_id') or selected_mso_id).strip() or selected_mso_id
        else:
            cfg.setdefault('adobe_mso_id', selected_mso_id)
        if 'yt_dlp_mso_id' in data:
            cfg['yt_dlp_mso_id'] = (data.get('yt_dlp_mso_id') or selected_mso_id).strip() or selected_mso_id
        else:
            cfg['yt_dlp_mso_id'] = selected_mso_id
        if data.get('clear_software_statement'):
            cfg.pop('software_statement', None)
        elif 'software_statement' in data:
            statement = (data.get('software_statement') or '').strip()
            if statement:
                cfg['software_statement'] = statement
        # Legacy: FOX One's home ZIP now lives on the fox_one source itself;
        # this shared value is only its fallback for older installs.
        if 'home_zip_code' in data:
            cfg['home_zip_code'] = (data.get('home_zip_code') or '').strip()
        account.config = cfg
        db.session.commit()
    return jsonify(account.to_safe_dict())


@tve_bp.route('/sources/<int:source_id>/tve-signin', methods=['GET', 'POST'])
def source_tve_signin(source_id):
    """Which TV provider login one TVE source signs in with: the shared one
    (Settings → TV Everywhere) or a separate one of its own, which is signed
    in by phone link from the source's card."""
    source = Source.query.get_or_404(source_id)
    if source.name not in SEPARATE_SIGNIN_SOURCES:
        return jsonify({'error': 'This source always uses the shared TV provider sign-in.'}), 400
    if request.method == 'GET':
        return jsonify(_source_signin_payload(source.name))

    data = request.get_json(force=True) or {}
    mode = (data.get('mode') or '').strip()
    if mode not in {'shared', 'separate'}:
        return jsonify({'error': 'Unknown sign-in choice.'}), 400
    own = separate_tve_account(source.name)
    was_separate = bool(own and own.is_enabled)
    # The account whose sign-in the source has been using until now.
    leaving = own if was_separate else shared_tve_account()
    changed = was_separate != (mode == 'separate')

    if mode == 'shared':
        # Keep the provider choice so switching back doesn't mean redoing it.
        if own:
            own.is_enabled = False
    else:
        provider_choices = {p['id']: p for p in tve_provider_choices(keep=saved_providers(own))}
        provider_id = (data.get('provider_id') or '').strip()
        if provider_id not in provider_choices:
            return jsonify({'error': 'Choose a TV provider.'}), 400
        for row in _source_status_rows(source.name):
            reason = unsupported_network_reason(row.get('family') or '', provider_id)
            if reason:
                return jsonify({'error': reason}), 400
        own = own or get_or_create_separate_tve_account(source.name)
        cfg = dict(own.config or {})
        if changed or cfg.get('selected_mso_id') != provider_id:
            changed = True
            cfg = {}  # a fresh start: nothing recorded earlier applies to this login
        # Same keys the shared account's settings form writes.
        cfg.update({'selected_mso_id': provider_id, 'selected_mso_name': provider_choices[provider_id]['name'],
                    'adobe_mso_id': provider_id, 'yt_dlp_mso_id': provider_id})
        own.config = cfg
        own.is_enabled = True

    if changed:
        clear_signin_state(source, leaving if leaving is not own or mode == 'shared' else None)
        # A browser sign-in still running for the old login is abandoned now.
        from .tasks import stop_family_browser_login
        for family, requestor_id in {(row.get('family'), row.get('requestor_id'))
                                     for row in _source_status_rows(source.name)}:
            stop_family_browser_login(family or '', requestor_id)
        logger.info('[tve] %s now signs in with %s', source.name,
                    'its own TV provider login' if mode == 'separate' else 'the shared TV provider login')
    db.session.commit()
    return jsonify({**_source_signin_payload(source.name), 'signin_changed': changed})


def _source_status_rows(source_name: str) -> list[dict]:
    """This source's rows from the status list (one per network it signs in to)."""
    from ..tve.status import tve_network_status
    return [n for n in tve_network_status(shared_tve_account()) if n.get('source') == source_name]


def _source_signin_payload(source_name: str) -> dict:
    """separate_signin_info() plus the source's networks: what to sign in to
    (each is one /settings/tve/link-login run) and how each stands."""
    info = separate_signin_info(source_name)
    info['networks'] = [
        {k: row.get(k) for k in ('label', 'family', 'requestor_id', 'last_signed_in_at', 'needs_signin', 'never_signed_in',
                                 'last_error_message', 'last_error_at', 'unsupported')}
        for row in _source_status_rows(source_name)
    ]
    # Sources whose TV-provider sign-in runs an interactive browser here (a
    # relay) rather than a phone link. The value is the browser-login endpoint
    # family, i.e. /settings/tve/<family>/browser-login/*.
    info['browser_login'] = _BROWSER_LOGIN_SIGNIN.get(source_name)
    return info


# source name -> browser-login endpoint family (its sign-in opens a browser
# here instead of a phone link).
_BROWSER_LOGIN_SIGNIN = {'discovery_tve': 'discovery'}


def _separate_login_refusal(source_name: str | None):
    """A source's separate login only signs in by phone link — the 400 for
    its "Sign in for me" route, or None when it uses the shared login."""
    if not uses_separate_signin(source_name):
        return None
    return jsonify({'error': 'This network uses a separate login, which signs in on your phone — '
                             'use "Sign in on my phone" on its card under Sources.'}), 400


@tve_bp.route('/settings/tve/status')
def tve_network_status_route():
    from ..tve.status import tve_network_status
    account = shared_tve_account()
    return jsonify({'networks': tve_network_status(account)})


_MVPD_BROWSER_PROFILE_DIR = '/data/browser_profiles/mvpd_tve'


def _forget_mvpd_browser_profile() -> bool:
    """Remove the shared Camoufox profile that backs the MVPD/Adobe-Pass browser
    sign-ins (discovery, nbc, fox, amcn, legacy), so the next browser sign-in
    starts with no remembered session. Shared across those sources by design, so
    this affects all of them; their saved FastChannels tokens are untouched (a
    separate concern), they just re-prompt on the next browser sign-in. Mirrors
    the profile cleanup in tve_reset(). Returns True if a profile was removed."""
    import shutil
    removed = False
    try:
        if _os.path.isdir(_MVPD_BROWSER_PROFILE_DIR):
            shutil.rmtree(_MVPD_BROWSER_PROFILE_DIR)
            removed = True
    except Exception as exc:  # noqa: BLE001
        logger.warning('[tve] could not remove browser profile dir: %s', exc)
    try:
        import redis as _redis
        r = _redis.from_url(current_app.config['REDIS_URL'])
        keys = []
        for pattern in ('mvpd:browser-login:*', 'nbc-mvpd:browser-login:*', 'fox-mvpd:browser-login:*'):
            keys.extend(r.keys(pattern))
        if keys:
            r.delete(*keys)
    except Exception as exc:  # noqa: BLE001
        logger.warning('[tve] could not flush browser-login redis keys: %s', exc)
    return removed


@tve_bp.route('/settings/tve/signout', methods=['POST'])
def tve_signout():
    """Sign one network out: forget the saved sign-in (tokens, device identity
    and the cached playback state built on it) but keep the TV provider
    choice, so signing back in is one click. Other networks are untouched.

    With forget_browser in the body, also wipe the shared Camoufox browser
    profile so the next browser sign-in starts cold (see
    _forget_mvpd_browser_profile)."""
    from ..tve.accounts import tve_account_for
    from ..tve.mvpd_targets import token_cache_key
    from ..tve.status import tve_network_status

    data = request.get_json(silent=True) or {}
    family = (data.get('family') or '').strip()
    requestor_id = (data.get('requestor_id') or '').strip() or None
    # Opt-in: also wipe the shared Camoufox profile so the next browser sign-in
    # starts cold (new provider/account, or a session that went stale). Off by
    # default — normally remembering the browser makes re-signin one click.
    forget_browser = bool(data.get('forget_browser'))
    row = next((n for n in tve_network_status(shared_tve_account())
                if n.get('family') == family and (n.get('requestor_id') or None) == requestor_id), None)
    if not row:
        return jsonify({'error': 'Unknown network.'}), 404
    source = Source.query.filter_by(name=row.get('source')).first()
    account = tve_account_for(row.get('source'))
    if not source or not account:
        return jsonify({'error': 'Nothing is saved for this network.'}), 404

    browser_forgotten = _forget_mvpd_browser_profile() if forget_browser else False

    cfg = dict(account.config or {})
    errors = dict(cfg.get('tve_last_error') or {})
    if family == 'legacy':
        # One requestor's Adobe token on the account; its siblings keep theirs.
        key = token_cache_key(requestor_id)
        authn = dict(cfg.get('mvpd_authn') or {})
        authn.pop(key, None)
        cfg['mvpd_authn'] = authn
        errors.pop(key, None)
        account.config = cfg
    else:
        # The source's own state (see SIGNIN_STATE); these sources carry one network each.
        clear_signin_state(source, account)
        cfg = dict(account.config or {})
        errors.pop(family, None)
        cfg['tve_last_error'] = errors
        account.config = cfg
        db.session.commit()
        logger.info('[tve] %s signed out (browser_forgotten=%s)', row.get('label'), browser_forgotten)
        return jsonify({'status': 'signed_out', 'label': row.get('label'),
                        'browser_forgotten': browser_forgotten})
    cfg['tve_last_error'] = errors
    account.config = cfg
    db.session.commit()
    logger.info('[tve] %s signed out (browser_forgotten=%s)', row.get('label'), browser_forgotten)
    return jsonify({'status': 'signed_out', 'label': row.get('label'),
                    'browser_forgotten': browser_forgotten})


# Sources whose auth identity is TVE/Adobe-Pass-tied. Kept as one list so
# reset and any future TVE-wide admin action stay in sync automatically.
_TVE_SOURCE_NAMES = ('aenetworks_tve', 'fox_tve', 'discovery_tve', 'amcn_tve', 'warner_tve', 'nbc_tve',
                     'versant_tve', 'univision_tve', 'disney_tve', 'tennis_tve', 'dazn_tve', 'cspan_tve',
                     'sundance_tve', 'cnn_tve', 'nesn_tve', 'monumental_tve', 'altitude_tve',
                     'myoutdoortv_tve', 'sportsnet_pittsburgh_tve', 'newsmax_tve',
                     'bein_connect')

# FOX One is a Premium source with its own settings (sign-in method,
# separate login, home ZIP); a TVE reset only drops the sign-in it got from
# the shared account.
_FOX_ONE_SIGNIN_KEYS = ('access_token', 'access_expires_at', 'access_token_captured_at',
                        'platform_location', 'platform_location_cached_at', 'device_id',
                        'signin_error', 'signin_error_at')


@tve_bp.route('/settings/tve/reset', methods=['POST'])
def tve_reset():
    """Wipe every saved TVE credential and cached sign-in so the next test
    starts genuinely cold — same four things a manual "test like a new user"
    reset needs: the account row (username/password + cached Adobe Pass
    tokens), each TVE source's own device-identity cache, the credential-tied
    SourceCache rows (adobe_auth:*, discovery_tve_session, nbc_entitlements/
    playback), and the on-disk Camoufox profile holding real Adobe SSO
    cookies. Deliberately narrower than a full wipe — leaves non-auth scraper
    cache (bootstrap configs, manifests, audit results) alone since that
    isn't a credential and just repopulates on the next scrape regardless of
    sign-in state.
    """
    import shutil

    account = shared_tve_account()
    # home_zip_code is a user preference (FOX One's legacy fallback — see
    # FoxOneScraper._home_zip_code), not a credential or cached sign-in
    # artifact — a reset shouldn't make the user re-enter it.
    preserved_zip = ((account.config or {}).get('home_zip_code') or '').strip() if account else ''
    if account:
        db.session.delete(account)
        db.session.flush()
    if preserved_zip:
        db.session.add(TVEAccount(
            provider_id=SHARED_PROVIDER_ID, display_name=SHARED_DISPLAY_NAME, is_enabled=False,
            config={'home_zip_code': preserved_zip},
        ))

    # Separate per-source sign-ins are saved TVE credentials too.
    for name in SEPARATE_SIGNIN_SOURCES:
        own = separate_tve_account(name)
        if own:
            db.session.delete(own)

    sources = Source.query.filter(Source.name.in_(_TVE_SOURCE_NAMES)).all()
    source_ids = [s.id for s in sources]
    for s in sources:
        s.config = {}
    fox_one = Source.query.filter_by(name='fox_one').first()
    if fox_one and (fox_one.config or {}).get('signin_method') not in ('own', 'direct'):
        fox_one.config = {k: v for k, v in (fox_one.config or {}).items() if k not in _FOX_ONE_SIGNIN_KEYS}

    if source_ids:
        SourceCache.query.filter(
            SourceCache.source_id.in_(source_ids),
            db.or_(
                SourceCache.cache_key.like('adobe_auth:%'),
                SourceCache.cache_key.in_(('discovery_tve_session', 'nbc_entitlements', 'nbc_playback',
                                            'versant_session', 'versant_playback',
                                            'univision_user', 'univision_qpat_user',
                                            'univision_media_tokens', 'disney_adobe_tokens',
                                            'disney_streams', 'fairplay_sessions',
                                            'tennis_client', 'tennis_streams', 'tennis_direct',
                                            'tennis_provider_session',
                                            'newsmax_client', 'newsmax_authz',
                                            'bein_session', 'bein_streams',
                                            'dazn_session', 'dazn_streams',
                                            'cspan_tve_client', 'cspan_tve_authz',
                                            'sundance_session', 'sundance_streams',
                                            'cnn_tve_client', 'cnn_tve_authz', 'cnn_streams', 'cnn_bolt',
                                            'nesn_session', 'nesn_playback',
                                            'monumental_session', 'monumental_playback',
                                            'altitude_session', 'altitude_playback',
                                            'motv_session', 'motv_playback',
                                            'snp_session', 'snp_streams')),
            ),
        ).delete(synchronize_session=False)

    db.session.commit()

    # The shared Hulu link goes too, unless Hulu + Live TV is on and using it.
    if not Source.query.filter_by(name='hulu_live', is_enabled=True).first():
        from ..tve.mvpd.hulu import unlink_shared
        unlink_shared()

    profile_dir = '/data/browser_profiles/mvpd_tve'
    removed_profile = False
    try:
        if _os.path.isdir(profile_dir):
            shutil.rmtree(profile_dir)
            removed_profile = True
    except Exception as exc:  # noqa: BLE001
        logger.warning('[tve-reset] could not remove browser profile dir: %s', exc)

    try:
        import redis as _redis
        r = _redis.from_url(current_app.config['REDIS_URL'])
        keys = []
        for pattern in ('mvpd:browser-login:*', 'nbc-mvpd:browser-login:*', 'fox-mvpd:browser-login:*'):
            keys.extend(r.keys(pattern))
        if keys:
            r.delete(*keys)
    except Exception as exc:  # noqa: BLE001
        logger.warning('[tve-reset] could not flush redis keys: %s', exc)

    logger.info('[tve-reset] cleared TVE account, %d source configs, browser profile removed=%s', len(sources), removed_profile)
    return jsonify({'ok': True, 'sources_reset': len(sources), 'browser_profile_removed': removed_profile})


@tve_bp.route('/settings/tve/mvpd/test', methods=['POST'])
def test_tve_mvpd_settings():
    account = get_or_create_shared_tve_account()
    if not account.has_credentials():
        return jsonify({'error': 'TVE username and password are required.'}), 400
    cfg = account.config or {}
    selected_mso_name = (cfg.get('selected_mso_name') or cfg.get('selected_mso_id') or 'Cox').strip()
    try:
        result = verify_mvpd_history(
            account,
            software_statement=(account.config or {}).get('software_statement'),
        )
        account.last_auth_status = 'ok'
        account.last_auth_message = f'{selected_mso_name} authorized History via Adobe Pass.'
        account.last_auth_at = datetime.now(timezone.utc)
        db.session.commit()
        return jsonify({'ok': True, 'account': account.to_safe_dict(), 'result': result})
    except TVEAuthError as exc:
        account.last_auth_status = 'error'
        account.last_auth_message = str(exc)[:1000]
        account.last_auth_at = datetime.now(timezone.utc)
        db.session.commit()
        return jsonify({'ok': False, 'error': str(exc), 'account': account.to_safe_dict()}), 502


# ── MVPD interactive browser sign-in (Adobe Pass "second screen" pairing) ──
# For MSOs whose login page blocks scripted clients outright (e.g. Sling's
# identity.sling.com returns HTTP 417 even to a browser-impersonating HTTP
# client — see app/tve/ytdlp_mvpd.py), a real, human-operated Camoufox tab
# completes the MSO's actual login page while this process polls Adobe for
# the resulting authn_token using the same reg_code — see the docstring on
# app.worker.run_mvpd_browser_login for the full mechanism. Same streamed-
# screenshot/forwarded-input pattern as the Sling FAST sign-in above, just
# not tied to a Source (the TVE account isn't one).

@tve_bp.route('/settings/tve/browser-login/requestors')
def mvpd_browser_login_requestors():
    from ..tve.mvpd_targets import REQUESTOR_CHOICES
    return jsonify({'requestors': REQUESTOR_CHOICES})


@tve_bp.route('/settings/tve/browser-login/start', methods=['POST'])
def mvpd_browser_login_start():
    from ..tve.mvpd_targets import resolve_requestor_target
    from .tasks import trigger_mvpd_browser_login

    account = get_or_create_shared_tve_account()
    if not account.is_enabled:
        return jsonify({'error': 'Enable and save the TVE account first.'}), 400
    data = request.get_json(force=True) or {}
    requestor_id = (data.get('requestor_id') or '').strip().upper()
    if not requestor_id:
        return jsonify({'error': 'requestor_id is required.'}), 400
    refusal = _separate_login_refusal(source_for_network_key(requestor_id))
    if refusal:
        return refusal
    cfg = account.config or {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or 'Cox').strip()
    try:
        target = resolve_requestor_target(requestor_id)
    except ValueError as exc:
        return jsonify({'error': str(exc)}), 400
    # Use target['requestor_id'] (the wire-protocol value Adobe actually
    # expects), not the raw admin-UI key — they differ for Warner's truTV
    # (see resolve_requestor_target's docstring). This keeps every use of
    # requestor_id inside run_mvpd_browser_login (AdobePassCoxClient, cached
    # authn_token storage, display labels) consistent with authorize_mvpd()'s
    # play-time cache lookup.
    started = trigger_mvpd_browser_login(
        target['requestor_id'], target['resource'], target['software_statement'], target['redirect_url'], mso_id,
    )
    return jsonify({'status': 'started' if started else 'already_running'})


@tve_bp.route('/settings/tve/browser-login/state')
def mvpd_browser_login_state():
    import base64
    import redis as _redis

    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='mvpd-browser-login')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('mvpd:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('mvpd:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    hint = r.get('mvpd:browser-login:hint')
    if hint:
        result['hint'] = hint.decode('utf-8', 'replace') if isinstance(hint, bytes) else hint
    log_lines = r.lrange('tve:browser-login:log', -40, -1)
    if log_lines:
        result['activity_log'] = [l.decode('utf-8', 'replace') if isinstance(l, bytes) else l for l in log_lines]
    return jsonify(result)


@tve_bp.route('/settings/tve/browser-login/input', methods=['POST'])
def mvpd_browser_login_input():
    import redis as _redis

    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('mvpd:browser-login:input', json.dumps(payload))
    r.expire('mvpd:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@tve_bp.route('/settings/tve/browser-login/stop', methods=['POST'])
def mvpd_browser_login_stop():
    from .tasks import stop_mvpd_browser_login
    stop_mvpd_browser_login()
    return jsonify({'status': 'stopping'})


# ── Phone-link sign-in ──────────────────────────────────────────────────────
# The other way to do a network's provider sign-in: the user opens a link on
# their own device instead of our browser filling in the login — see
# app/tve/link_login.py. Saves land where the browser flow's do.

@tve_bp.route('/settings/tve/signin-method', methods=['POST'])
def tve_signin_method():
    method = ((request.get_json(force=True) or {}).get('method') or '').strip()
    if method not in {'browser', 'phone'}:
        return jsonify({'error': 'Unknown sign-in method.'}), 400
    account = get_or_create_shared_tve_account()
    cfg = dict(account.config or {})
    cfg['signin_method'] = method
    account.config = cfg
    db.session.commit()
    return jsonify({'signin_method': method})


@tve_bp.route('/settings/tve/link-login/start', methods=['POST'])
def tve_link_login_start():
    import uuid
    import redis as _redis
    from ..tve.link_login import LINK_FAMILIES, STATUS_KEY, job_timeout
    from ..tve.providers import tve_account_mso_id
    from .tasks import get_signin_queue, stop_family_browser_login

    data = request.get_json(force=True) or {}
    family = (data.get('family') or '').strip()
    requestor_id = (data.get('requestor_id') or '').strip().upper() or None
    if family not in LINK_FAMILIES:
        return jsonify({'error': 'This network can only sign in with "Sign in for me".'}), 400
    if family == 'legacy' and not requestor_id:
        return jsonify({'error': 'requestor_id is required.'}), 400
    account = tve_account_for_network(requestor_id if family == 'legacy' else family)
    mso_id = tve_account_mso_id(account) if account else ''
    # Hulu signs in with a Hulu code (the run's first step), never a password.
    hulu_ok = bool(account and account.is_enabled and mso_id == 'Hulu')
    if not account or not (account.is_usable() or hulu_ok):
        return jsonify({'error': 'Enter and save your TV provider username and password first.'}), 400
    # Same worker: a browser sign-in left waiting for this network would
    # hold the link job in the queue for up to 30 minutes.
    stop_family_browser_login(family, requestor_id)
    run_id = uuid.uuid4().hex
    status = {'run_id': run_id, 'family': family, 'requestor_id': requestor_id, 'mso_id': mso_id,
              'state': 'starting', 'message': 'Getting a sign-in link…', 'steps': []}
    # A new run_id in the status retires any job still waiting on an older link.
    _redis.from_url(current_app.config['REDIS_URL']).setex(STATUS_KEY, 900, json.dumps(status))
    get_signin_queue().enqueue('app.tve.link_login.run_link_login', family, requestor_id, mso_id, run_id,
                             job_timeout=job_timeout(family, mso_id))
    return jsonify(status)


@tve_bp.route('/settings/tve/link-login/state')
def tve_link_login_state():
    import redis as _redis
    from ..tve.link_login import STATUS_KEY
    from .tasks import signin_queue_notice
    raw = _redis.from_url(current_app.config['REDIS_URL']).get(STATUS_KEY)
    result = json.loads(raw) if raw else {'state': 'idle'}
    if result.get('state') == 'starting' and result.get('run_id'):
        # run_link_login(family, requestor_id, mso_id, run_id, ...)
        notice = signin_queue_notice(func_name='app.tve.link_login.run_link_login',
                                     arg=(3, result['run_id']))
        if notice:
            result['message'] = result['queue_notice'] = notice
    return jsonify(result)


@tve_bp.route('/settings/tve/link-login/stop', methods=['POST'])
def tve_link_login_stop():
    import redis as _redis
    from ..tve.link_login import STATUS_KEY
    _redis.from_url(current_app.config['REDIS_URL']).delete(STATUS_KEY)
    return jsonify({'status': 'stopped'})


# AMC Networks TVE / Discovery TVE standalone sign-in — neither has a
# dedicated Adobe Pass client to register up front, so these reuse the
# legacy flow's redis keys/job (see app.worker._run_amcn_or_discovery_
# standalone_login). Only /start is a distinct route; /state, /input and
# /stop are the SAME view functions as the legacy routes above, just
# registered under these prefixes too — the frontend's MVPD_LOGIN_FAMILIES
# builds state/input/stop URLs from each family's own `base`, so those need
# to resolve even though the underlying redis keys are shared.

@tve_bp.route('/settings/tve/amcn/browser-login/start', methods=['POST'])
def amcn_browser_login_start():
    from .tasks import trigger_amcn_browser_login

    refusal = _separate_login_refusal('amcn_tve')
    if refusal:
        return refusal
    account = get_or_create_shared_tve_account()
    if not account.is_enabled:
        return jsonify({'error': 'Enable and save the TVE account first.'}), 400
    cfg = account.config or {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or 'Cox').strip()
    started = trigger_amcn_browser_login(mso_id)
    return jsonify({'status': 'started' if started else 'already_running'})


@tve_bp.route('/settings/tve/discovery/browser-login/start', methods=['POST'])
def discovery_browser_login_start():
    from .tasks import trigger_discovery_browser_login
    from ..tve.accounts import tve_account_for

    # Discovery's session is a cookie jar stored on the source config, so the
    # browser sign-in works the same for a separate per-source login as for the
    # shared one — the account only supplies which TV provider to pre-select.
    account = tve_account_for('discovery_tve')
    if not account or not account.is_enabled:
        return jsonify({'error': 'Pick a TV provider for Discovery first.'}), 400
    cfg = account.config or {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or 'Cox').strip()
    reason = unsupported_network_reason('discovery', mso_id)
    if reason:
        return jsonify({'error': reason}), 400
    started = trigger_discovery_browser_login(mso_id)
    return jsonify({'status': 'started' if started else 'already_running'})


tve_bp.add_url_rule('/settings/tve/amcn/browser-login/state', 'amcn_browser_login_state', mvpd_browser_login_state)
tve_bp.add_url_rule('/settings/tve/amcn/browser-login/input', 'amcn_browser_login_input', mvpd_browser_login_input, methods=['POST'])
tve_bp.add_url_rule('/settings/tve/amcn/browser-login/stop', 'amcn_browser_login_stop', mvpd_browser_login_stop, methods=['POST'])
tve_bp.add_url_rule('/settings/tve/discovery/browser-login/state', 'discovery_browser_login_state', mvpd_browser_login_state)
tve_bp.add_url_rule('/settings/tve/discovery/browser-login/input', 'discovery_browser_login_input', mvpd_browser_login_input, methods=['POST'])
tve_bp.add_url_rule('/settings/tve/discovery/browser-login/stop', 'discovery_browser_login_stop', mvpd_browser_login_stop, methods=['POST'])


# Standalone "Sign in with Google" — captures a Google master_token directly
# against Google's own embedded Android device-setup page, independent of
# any specific TVE network's Adobe Pass SAML flow. See
# app.worker.run_google_signin's docstring for why this exists as its own
# dedicated flow. Its own redis-key namespace (google-signin:browser-login:*)
# rather than reusing the shared legacy one, so it can run/be watched
# independent of any specific network's own sign-in attempt.
@tve_bp.route('/settings/tve/google/browser-login/start', methods=['POST'])
def google_signin_start():
    from .tasks import trigger_google_signin

    account = get_or_create_shared_tve_account()
    if not account.is_enabled:
        return jsonify({'error': 'Enable and save the TVE account first.'}), 400
    started = trigger_google_signin()
    return jsonify({'status': 'started' if started else 'already_running'})


@tve_bp.route('/settings/tve/google/browser-login/state')
def google_signin_state():
    import base64
    import redis as _redis

    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='google-signin')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('google-signin:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('google-signin:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    hint = r.get('google-signin:browser-login:hint')
    if hint:
        result['hint'] = hint.decode('utf-8', 'replace') if isinstance(hint, bytes) else hint
    log_lines = r.lrange('tve:browser-login:log', -40, -1)
    if log_lines:
        result['activity_log'] = [l.decode('utf-8', 'replace') if isinstance(l, bytes) else l for l in log_lines]
    return jsonify(result)


@tve_bp.route('/settings/tve/google/browser-login/input', methods=['POST'])
def google_signin_input():
    import redis as _redis

    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('google-signin:browser-login:input', json.dumps(payload))
    r.expire('google-signin:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@tve_bp.route('/settings/tve/google/browser-login/stop', methods=['POST'])
def google_signin_stop():
    from .tasks import stop_google_signin
    stop_google_signin()
    return jsonify({'status': 'stopping'})


# ── NBC TVE browser sign-in (Adobe Pass v2 "second screen" pairing) ────────
# NBC TVE uses a different Adobe Pass generation (v2 JSON REST) than Warner/
# A+E's legacy XML protocol — see app.worker.run_nbc_browser_login and
# app/scrapers/nbc_tve.py's AdobePassV2Client. Separate Redis-key
# namespace (nbc-mvpd:*) so it doesn't collide with the legacy job above.

@tve_bp.route('/settings/tve/nbc/browser-login/start', methods=['POST'])
def nbc_browser_login_start():
    from .tasks import trigger_nbc_browser_login

    refusal = _separate_login_refusal('nbc_tve')
    if refusal:
        return refusal
    account = get_or_create_shared_tve_account()
    if not account.is_enabled:
        return jsonify({'error': 'Enable and save the TVE account first.'}), 400
    cfg = account.config or {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or 'Cox').strip()
    started = trigger_nbc_browser_login(mso_id)
    return jsonify({'status': 'started' if started else 'already_running'})


@tve_bp.route('/settings/tve/nbc/browser-login/state')
def nbc_browser_login_state():
    import base64
    import redis as _redis

    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='nbc-mvpd-browser-login')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('nbc-mvpd:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('nbc-mvpd:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    hint = r.get('nbc-mvpd:browser-login:hint')
    if hint:
        result['hint'] = hint.decode('utf-8', 'replace') if isinstance(hint, bytes) else hint
    log_lines = r.lrange('tve:browser-login:log', -40, -1)
    if log_lines:
        result['activity_log'] = [l.decode('utf-8', 'replace') if isinstance(l, bytes) else l for l in log_lines]
    return jsonify(result)


@tve_bp.route('/settings/tve/nbc/browser-login/input', methods=['POST'])
def nbc_browser_login_input():
    import redis as _redis

    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('nbc-mvpd:browser-login:input', json.dumps(payload))
    r.expire('nbc-mvpd:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@tve_bp.route('/settings/tve/nbc/browser-login/stop', methods=['POST'])
def nbc_browser_login_stop():
    from .tasks import stop_nbc_browser_login
    stop_nbc_browser_login()
    return jsonify({'status': 'stopping'})


# ── FOX Sports TVE browser sign-in ──────────────────────────────────────────
# api3.fox.com's own REST flow (app.worker.run_fox_browser_login /
# app/scrapers/fox_tve.py's _fox_sports_mvpd_token) — a third distinct Adobe
# Pass integration style. Separate Redis-key namespace (fox-mvpd:*).

@tve_bp.route('/settings/tve/fox/browser-login/start', methods=['POST'])
def fox_browser_login_start():
    from .tasks import trigger_fox_browser_login

    refusal = _separate_login_refusal('fox_tve')
    if refusal:
        return refusal
    account = get_or_create_shared_tve_account()
    if not account.is_enabled:
        return jsonify({'error': 'Enable and save the TVE account first.'}), 400
    cfg = account.config or {}
    mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or 'Cox').strip()
    started = trigger_fox_browser_login(mso_id)
    return jsonify({'status': 'started' if started else 'already_running'})


@tve_bp.route('/settings/tve/fox/browser-login/state')
def fox_browser_login_state():
    import base64
    import redis as _redis

    r = _redis.from_url(current_app.config['REDIS_URL'])
    from .tasks import signin_queue_notice
    notice = signin_queue_notice(job_id='fox-mvpd-browser-login')
    if notice:
        # Not started yet, so any saved status/screenshot is a previous run's.
        return jsonify({'state': 'queued', 'message': notice, 'queue_notice': notice})
    raw_status = r.get('fox-mvpd:browser-login:status')
    result = json.loads(raw_status) if raw_status else {'state': 'idle'}
    shot = r.get('fox-mvpd:browser-login:screenshot')
    if shot:
        result['screenshot'] = base64.b64encode(shot).decode('ascii')
    hint = r.get('fox-mvpd:browser-login:hint')
    if hint:
        result['hint'] = hint.decode('utf-8', 'replace') if isinstance(hint, bytes) else hint
    log_lines = r.lrange('tve:browser-login:log', -40, -1)
    if log_lines:
        result['activity_log'] = [l.decode('utf-8', 'replace') if isinstance(l, bytes) else l for l in log_lines]
    return jsonify(result)


@tve_bp.route('/settings/tve/fox/browser-login/input', methods=['POST'])
def fox_browser_login_input():
    import redis as _redis

    data = request.get_json() or {}
    kind = data.get('type')
    if kind in ('click', 'mousemove', 'mousedown', 'mouseup'):
        try:
            payload = {'type': kind, 'x': float(data['x']), 'y': float(data['y'])}
        except (KeyError, TypeError, ValueError):
            return jsonify({'error': f'{kind} requires numeric x/y'}), 400
    elif kind == 'key':
        key = str(data.get('key') or '')
        if not key:
            return jsonify({'error': 'key requires a non-empty key'}), 400
        payload = {'type': 'key', 'key': key}
    else:
        return jsonify({'error': 'invalid input type'}), 400
    r = _redis.from_url(current_app.config['REDIS_URL'])
    r.rpush('fox-mvpd:browser-login:input', json.dumps(payload))
    r.expire('fox-mvpd:browser-login:input', 60)
    return jsonify({'status': 'ok'})


@tve_bp.route('/settings/tve/fox/browser-login/stop', methods=['POST'])
def fox_browser_login_stop():
    from .tasks import stop_fox_browser_login
    stop_fox_browser_login()
    return jsonify({'status': 'stopping'})


