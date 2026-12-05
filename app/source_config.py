from __future__ import annotations

from urllib.parse import urlsplit

from flask import current_app


def is_placeholder_public_base_url(value: str | None) -> bool:
    raw = (value or "").strip()
    if not raw:
        return False
    try:
        parsed = urlsplit(raw if "://" in raw else f"http://{raw}")
        host = (parsed.hostname or "").lower().rstrip(".")
    except ValueError:
        return False
    return (
        host in {"example.com", "myserver.example.com", "your-server", "your-server-ip", "192.168.1.x"}
        or host.endswith(".example.com")
    )


def public_base_url_config(app_settings) -> tuple[str, str | None, bool]:
    db_value = (app_settings.public_base_url or "").strip().rstrip("/")
    fastchannels_env = app_settings.env_public_base_url()
    legacy_env = (current_app.config.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")

    if db_value:
        value, source = db_value, "database"
    elif fastchannels_env:
        value, source = fastchannels_env, "FASTCHANNELS_SERVER_URL"
    elif legacy_env:
        value, source = legacy_env, "PUBLIC_BASE_URL"
    else:
        value, source = "", None

    return value, source, not value or is_placeholder_public_base_url(value)


def has_meaningful_source_config(scraper_cls, values: dict | None) -> bool:
    schema = getattr(scraper_cls, 'config_schema', []) or []
    if not schema:
        return False

    saved = values or {}
    for field in schema:
        value = saved.get(field.key)
        default = field.default
        if value in (None, ''):
            continue
        if str(value) == str(default):
            continue
        return True
    return False


def is_source_config_complete(source_name: str, scraper_cls, values: dict | None) -> bool:
    schema = getattr(scraper_cls, 'config_schema', []) or []
    saved = values or {}

    # Amazon playback may work with a manually pasted cookie, but the source
    # should not be presented as fully configured until the account email and
    # the captured session cookie are present. The password is optional: a
    # blank one means sign in with a code texted to the phone.
    if source_name == 'amazon_prime_free':
        return all((saved.get(key) or '').strip() for key in (
            'amazon_email', 'cookie_header',
        ))

    # Amazon Sports has no sign-in of its own; it uses the Amazon Free
    # source's session.
    if source_name == 'amazon_sports':
        from .scrapers.amazon_sports import amazon_account_config
        return bool(amazon_account_config().get('cookie_header'))

    # DirecTV has two sign-in methods: saved email + password, or a code
    # sign-in session (app/scrapers/directv_device_auth.py), which stores neither.
    if source_name == 'directv':
        if saved.get('auth_method') == 'device_code' and saved.get('refresh_token'):
            return True
        return all((saved.get(key) or '').strip() for key in ('username', 'password'))

    required_fields = [field for field in schema if getattr(field, 'required', False)]
    if required_fields:
        return all((saved.get(field.key) or '').strip() for field in required_fields)

    if source_name == 'localnow':
        return bool((saved.get('dma') or '').strip() or (saved.get('market') or '').strip())

    # Philo is passwordless — "configured" means a signed-in session exists
    # (set by the in-app email→code flow), not any typed field.
    if source_name == 'philo':
        return bool(saved.get('session_cookies'))

    # Peacock is passwordless too — "configured" means the OTP sign-in
    # actually completed (user_token saved), not just an email typed in.
    if source_name == 'peacock':
        return bool(saved.get('user_token'))

    # ESPN signs in with a TV activation code (ESPN account) and/or a TV
    # provider link — "configured" means either left a session behind.
    if source_name == 'espn':
        return bool(saved.get('refresh_token') or saved.get('adobe_client_id'))

    # B1G+ — "configured" means the code sign-in saved a session.
    if source_name == 'b1g_plus':
        return bool(saved.get('token'))

    # MLB — "configured" means the TV-code sign-in saved a refresh token.
    if source_name == 'mlb':
        return bool(saved.get('refresh_token'))

    # Hulu + Live TV — "configured" means a Hulu device code link is saved.
    if source_name == 'hulu_live':
        from .tve.mvpd.hulu import hulu_link
        return bool(hulu_link())

    # Paramount+ — "configured" means the activation-code sign-in saved a session.
    if source_name == 'paramount':
        return bool((saved.get('cookies') or {}).get('CBS_COM'))

    # FOX One — "configured" means it has signed in at least once (through
    # either sign-in method, or the hidden refresh_token fallback).
    if source_name == 'fox_one':
        if saved.get('signin_method') == 'direct':
            return bool(saved.get('direct_signed_in_at'))
        return bool(saved.get('access_token_captured_at') or saved.get('refresh_token'))

    # Pluto works fully anonymously — only "incomplete" if the user opted
    # into login mode but hasn't supplied both credentials yet. Installs
    # from before 'auth_mode' existed (username/password used to be
    # mandatory) infer 'login' when both are already saved.
    if source_name == 'pluto':
        has_creds = bool((saved.get('username') or '').strip() and (saved.get('password') or '').strip())
        default_auth_mode = 'login' if has_creds else 'anonymous'
        if (saved.get('auth_mode') or default_auth_mode).strip().lower() != 'login':
            return True
        return has_creds

    return has_meaningful_source_config(scraper_cls, saved)


def build_setup_checklist(app_settings, sources_by_name: dict, scrapers_by_name: dict) -> list[dict]:
    items: list[dict] = []

    _, _, public_base_url_needs_config = public_base_url_config(app_settings)
    if public_base_url_needs_config:
        items.append({
            'key': 'public_base_url',
            'label': 'Set FastChannels Server URL',
            'href': '/admin/settings#settings-card-public-base-url',
            'section': 'settings',
        })

    if not (app_settings.channels_dvr_url or '').strip() and app_settings.env_channels_dvr_url() is None:
        items.append({
            'key': 'channels_dvr_url',
            'label': 'Set Channels DVR URL',
            'href': '/admin/settings#settings-card-channels-dvr',
            'section': 'settings',
        })

    if not (app_settings.timezone_name or '').strip():
        items.append({
            'key': 'timezone_name',
            'label': 'Set Time Zone',
            'href': '/admin/settings#settings-card-timezone',
            'section': 'settings',
        })

    for source_name, label in (('pluto', 'Configure Pluto TV'), ('localnow', 'Configure Local Now')):
        source = sources_by_name.get(source_name)
        scraper_cls = scrapers_by_name.get(source_name)
        if not source or not scraper_cls:
            continue
        if not source.is_enabled:
            continue
        if not is_source_config_complete(source_name, scraper_cls, source.config or {}):
            items.append({
                'key': source_name,
                'label': label,
                'href': '/admin/sources',
                'section': 'sources',
            })

    return items
