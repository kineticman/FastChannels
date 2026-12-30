"""Per-network TVE sign-in status, for the admin settings page.

Reports *when* each network last had a sign-in succeed (browser-assisted or
scripted), not whether it's currently valid — cached credentials have been
observed to expire unpredictably, so a "signed in" badge implying current
truth would be misleading in exactly the way the old "Test" button already
was. A timestamp is honest; resolve()
still surfaces a real error if a cached credential has gone stale, and the
account's "Sign in (browser)" flow re-establishes it.
"""
from __future__ import annotations

import re

_AMCN_REQUESTOR_IDS = ('AMC', 'BBCA', 'IFC', 'WETV')


def tve_network_status(account) -> list[dict]:
    from .mvpd_targets import REQUESTOR_CHOICES, token_cache_key

    from .accounts import source_for_network_key, tve_account_for, uses_separate_signin
    from .providers import tve_account_mso_id, unsupported_network_reason

    cfg = (account.config or {}) if account else {}
    entries: list[dict] = []
    errors = cfg.get('tve_last_error') or {}

    # A source with a separate sign-in keeps its tokens, sign-in times and
    # errors on its own account (see app/tve/accounts.py), so each row reads
    # the account its source actually signs in with.
    source_accounts: dict = {}

    def _account(source_name):
        if source_name not in source_accounts:
            source_accounts[source_name] = (
                tve_account_for(source_name) if uses_separate_signin(source_name) else account)
        return source_accounts[source_name]

    def _cfg(source_name) -> dict:
        acct = _account(source_name)
        return (acct.config or {}) if acct else {}

    def _errors(source_name) -> dict:
        return _cfg(source_name).get('tve_last_error') or {}

    def _needs_signin(key: str, last_signed_in_at, errors=errors) -> bool:
        """A newer-than-last-success error that says only a person can fix it
        (see app/tve/signin_notice.py)."""
        err = errors.get(key) or {}
        at = err.get('at')
        return bool(err.get('needs_signin') and at and not (last_signed_in_at and at <= last_signed_in_at))

    def _last_error(key: str, last_signed_in_at, errors=errors) -> tuple[str | None, int | None]:
        """A network that's never signed in successfully just shows "Never"
        with no indication why (confirmed live 2026-08-11: FYI came back
        "not entitled" while its A+E siblings all succeeded, and there was
        no way to tell that from the admin page). Only surfaces an error
        that's NEWER than the last success — a later successful sign-in
        naturally supersedes an older failure, no explicit clearing needed.
        """
        err = errors.get(key) or {}
        at = err.get('at')
        if not at or (last_signed_in_at and at <= last_signed_in_at):
            return None, None
        return err.get('message'), at

    # 'family' + 'requestor_id' tell the admin UI which sign-in endpoint a
    # row's "Sign in (browser)" button should drive:
    #   'legacy'    -> POST /api/settings/tve/browser-login/start {requestor_id}
    #   'nbc'       -> POST /api/settings/tve/nbc/browser-login/start (fixed target)
    #   'fox'       -> POST /api/settings/tve/fox/browser-login/start (fixed target)
    #   'amcn'      -> POST /api/settings/tve/amcn/browser-login/start (fixed target)
    #   'discovery' -> POST /api/settings/tve/discovery/browser-login/start (fixed target)
    for choice in REQUESTOR_CHOICES:
        source_name = source_for_network_key(choice['requestor_id'])
        mvpd_authn = _cfg(source_name).get('mvpd_authn') or {}
        source_errors = _errors(source_name)
        # Tokens are cached under the wire-protocol requestor_id, which for
        # truTV differs in case from this admin-UI key. No network here: this
        # runs while the Sources page renders.
        cache_key = token_cache_key(choice['requestor_id'])
        cached = mvpd_authn.get(cache_key) or {}
        last_signed_in_at = cached.get('captured_at')
        error_message, error_at = _last_error(cache_key, last_signed_in_at, source_errors)
        entries.append({
            'source': source_name,
            'label': choice['name'],
            'last_signed_in_at': last_signed_in_at,
            'note': None,
            'family': 'legacy',
            'requestor_id': choice['requestor_id'],
            'last_error_message': error_message,
            'last_error_at': error_at,
            'needs_signin': _needs_signin(cache_key, last_signed_in_at, source_errors),
        })

    nbc = _cfg('nbc_tve').get('nbc_mvpd_auth') or {}
    nbc_last_signed_in_at = nbc.get('captured_at')
    nbc_error_message, nbc_error_at = _last_error('nbc', nbc_last_signed_in_at, _errors('nbc_tve'))
    entries.append({
        'source': 'nbc_tve',
        'label': 'NBC TVE',
        'last_signed_in_at': nbc_last_signed_in_at,
        'note': None,
        'family': 'nbc',
        'requestor_id': None,
        'last_error_message': nbc_error_message,
        'last_error_at': nbc_error_at,
        'needs_signin': _needs_signin('nbc', nbc_last_signed_in_at, _errors('nbc_tve')),
    })

    tcm = _cfg('warner_tve').get('tcm_mvpd_auth') or {}
    tcm_last_signed_in_at = tcm.get('captured_at')
    tcm_error_message, tcm_error_at = _last_error('tcm', tcm_last_signed_in_at, _errors('warner_tve'))
    # Older link-login runs reported a definite entitlement denial as a
    # generic save failure. Show the useful Adobe result for those records too.
    old_prefix = 'TCM: save failed: '
    if tcm_error_message and tcm_error_message.startswith(old_prefix) and 'not entitled' in tcm_error_message.lower():
        tcm_error_message = tcm_error_message[len(old_prefix):]
    entries.append({
        'source': 'warner_tve',
        'label': 'TCM (Warner TVE)',
        'last_signed_in_at': tcm_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer.',
        'family': 'tcm',
        'requestor_id': None,
        'last_error_message': tcm_error_message,
        'last_error_at': tcm_error_at,
        'needs_signin': _needs_signin('tcm', tcm_last_signed_in_at, _errors('warner_tve')),
    })

    versant = _cfg('versant_tve').get('versant_mvpd_auth') or {}
    versant_last_signed_in_at = versant.get('captured_at')
    versant_error_message, versant_error_at = _last_error('versant', versant_last_signed_in_at, _errors('versant_tve'))
    entries.append({
        'source': 'versant_tve',
        'label': 'Versant TVE (USA, E!, Syfy, Oxygen, CNBC, MS NOW, Golf)',
        'last_signed_in_at': versant_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer.',
        'family': 'versant',
        'requestor_id': None,
        'last_error_message': versant_error_message,
        'last_error_at': versant_error_at,
        'needs_signin': _needs_signin('versant', versant_last_signed_in_at, _errors('versant_tve')),
    })

    univision = _cfg('univision_tve').get('univision_mvpd_auth') or {}
    univision_last_signed_in_at = univision.get('captured_at')
    univision_error_message, univision_error_at = _last_error('univision', univision_last_signed_in_at,
                                                              _errors('univision_tve'))
    entries.append({
        'source': 'univision_tve',
        'label': 'Univision TVE (Univision, UniMás, Galavisión, TUDN)',
        'last_signed_in_at': univision_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer. N+ 24/7, Zona TUDN and Canal ViX play without it.',
        'family': 'univision',
        'requestor_id': None,
        'last_error_message': univision_error_message,
        'last_error_at': univision_error_at,
        'needs_signin': _needs_signin('univision', univision_last_signed_in_at, _errors('univision_tve')),
    })

    disney = _cfg('disney_tve').get('disney_mvpd_auth') or {}
    disney_signed_in = [a.get('captured_at') for a in disney.values() if a.get('captured_at')]
    disney_last_signed_in_at = min(disney_signed_in) if disney_signed_in else None
    disney_error_message, disney_error_at = _last_error('disney', disney_last_signed_in_at, _errors('disney_tve'))
    entries.append({
        'source': 'disney_tve',
        'label': 'Disney TVE (ABC, Freeform, FX, Nat Geo, Disney Channel)',
        'last_signed_in_at': disney_last_signed_in_at,
        'note': 'Two links, one after the other: abc.com, then DisneyNOW. ABC News Live and ABC local news play without it.',
        'family': 'disney',
        'requestor_id': None,
        'last_error_message': disney_error_message,
        'last_error_at': disney_error_at,
        'needs_signin': _needs_signin('disney', disney_last_signed_in_at, _errors('disney_tve')),
    })

    tennis_last_signed_in_at = (_cfg('tennis_tve').get('tennis_mvpd_auth') or {}).get('captured_at')
    tennis_error_message, tennis_error_at = _last_error('tennis', tennis_last_signed_in_at, _errors('tennis_tve'))
    # A direct subscriber signs in from the source settings alone, like beIN.
    from ..models import Source
    _tennis_source = Source.query.filter_by(name='tennis_tve').first()
    if ((_tennis_source.config or {}) if _tennis_source else {}).get('sign_in_method') != 'subscription':
        entries.append({
            'source': 'tennis_tve',
            'label': 'Tennis Channel TVE',
            'last_signed_in_at': tennis_last_signed_in_at,
            'note': 'Sign in with a link on your phone or computer. Pay Tennis Channel directly? Choose '
                    '"My own subscription" on its source card; no sign-in is needed here.',
            'family': 'tennis',
            'requestor_id': None,
            'last_error_message': tennis_error_message,
            'last_error_at': tennis_error_at,
            'needs_signin': _needs_signin('tennis', tennis_last_signed_in_at, _errors('tennis_tve')),
        })

    newsmax_last_signed_in_at = (_cfg('newsmax_tve').get('newsmax_mvpd_auth') or {}).get('captured_at')
    newsmax_error_message, newsmax_error_at = _last_error('newsmax', newsmax_last_signed_in_at, _errors('newsmax_tve'))
    entries.append({
        'source': 'newsmax_tve',
        'label': 'Newsmax TVE',
        'last_signed_in_at': newsmax_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer.',
        'family': 'newsmax',
        'requestor_id': None,
        'last_error_message': newsmax_error_message,
        'last_error_at': newsmax_error_at,
        'needs_signin': _needs_signin('newsmax', newsmax_last_signed_in_at, _errors('newsmax_tve')),
    })

    # A direct DAZN account signs in from the source settings, with no TV provider.
    from ..models import Source
    _dz_source = Source.query.filter_by(name='dazn_tve').first()
    dazn_direct = ((_dz_source.config or {}) if _dz_source else {}).get('sign_in_method') == 'subscription'
    # A direct beIN subscriber signs in from the source settings alone.
    from ..models import Source
    _bein_source = Source.query.filter_by(name='bein_connect').first()
    if ((_bein_source.config or {}) if _bein_source else {}).get('sign_in_method') != 'subscription':
        bein_last_signed_in_at = (_cfg('bein_connect').get('bein_mvpd_auth') or {}).get('captured_at')
        bein_error_message, bein_error_at = _last_error('bein', bein_last_signed_in_at, _errors('bein_connect'))
        entries.append({
            'source': 'bein_connect',
            'label': 'beIN SPORTS CONNECT',
            'last_signed_in_at': bein_last_signed_in_at,
            'note': 'Sign in with a link on your phone or computer. Pay beIN directly? Choose that on its source '
                    'card; no sign-in is needed here.',
            'family': 'bein',
            'requestor_id': None,
            'last_error_message': bein_error_message,
            'last_error_at': bein_error_at,
            'needs_signin': _needs_signin('bein', bein_last_signed_in_at, _errors('bein_connect')),
        })

    dazn_last_signed_in_at = (_cfg('dazn_tve').get('dazn_auth') or {}).get('captured_at')
    dazn_error_message, dazn_error_at = _last_error('dazn', dazn_last_signed_in_at, _errors('dazn_tve'))
    if not dazn_direct:
        entries.append({
            'source': 'dazn_tve',
            'label': 'DAZN (YES, MSG and DAZN\'s free channels)',
            'last_signed_in_at': dazn_last_signed_in_at,
            'note': 'Two links, one after the other: your DAZN account (open it where you\'re signed in to DAZN; '
                    'a free account works), then your TV provider for YES and MSG.',
            'family': 'dazn',
            'requestor_id': None,
            'last_error_message': dazn_error_message,
            'last_error_at': dazn_error_at,
            'needs_signin': _needs_signin('dazn', dazn_last_signed_in_at, _errors('dazn_tve')),
        })

    cspan_last_signed_in_at = (_cfg('cspan_tve').get('cspan_mvpd_auth') or {}).get('captured_at')
    cspan_error_message, cspan_error_at = _last_error('cspan', cspan_last_signed_in_at, _errors('cspan_tve'))
    entries.append({
        'source': 'cspan_tve',
        'label': 'C-SPAN TVE (C-SPAN, C-SPAN2, C-SPAN3)',
        'last_signed_in_at': cspan_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer.',
        'family': 'cspan',
        'requestor_id': None,
        'last_error_message': cspan_error_message,
        'last_error_at': cspan_error_at,
        'needs_signin': _needs_signin('cspan', cspan_last_signed_in_at, _errors('cspan_tve')),
    })

    sundance_last_signed_in_at = (_cfg('sundance_tve').get('sundance_auth') or {}).get('captured_at')
    sundance_error_message, sundance_error_at = _last_error('sundance', sundance_last_signed_in_at,
                                                            _errors('sundance_tve'))
    entries.append({
        'source': 'sundance_tve',
        'label': 'SundanceTV (AMC Networks)',
        'last_signed_in_at': sundance_last_signed_in_at,
        'note': 'Enter your Sundance email and password in the SundanceTV source settings, then sign in to your '
                'TV provider with a link on your phone or computer.',
        'family': 'sundance',
        'requestor_id': None,
        'last_error_message': sundance_error_message,
        'last_error_at': sundance_error_at,
        'needs_signin': _needs_signin('sundance', sundance_last_signed_in_at, _errors('sundance_tve')),
    })

    cnn_last_signed_in_at = (_cfg('cnn_tve').get('cnn_mvpd_auth') or {}).get('captured_at')
    cnn_error_message, cnn_error_at = _last_error('cnn', cnn_last_signed_in_at, _errors('cnn_tve'))
    entries.append({
        'source': 'cnn_tve',
        'label': 'CNN TVE (CNN, CNN International, HLN)',
        'last_signed_in_at': cnn_last_signed_in_at,
        'note': 'Sign in with a link on your phone or computer.',
        'family': 'cnn',
        'requestor_id': None,
        'last_error_message': cnn_error_message,
        'last_error_at': cnn_error_at,
        'needs_signin': _needs_signin('cnn', cnn_last_signed_in_at, _errors('cnn_tve')),
    })

    # A direct SNP subscriber signs in from the source settings alone, so the
    # row (and its Sign in button) would only mislead.
    from ..models import Source
    _snp_source = Source.query.filter_by(name='sportsnet_pittsburgh_tve').first()
    snp_subscriber = ((_snp_source.config or {}) if _snp_source else {}).get('sign_in_method') == 'subscription'
    snp_last_signed_in_at = (_cfg('sportsnet_pittsburgh_tve').get('snp_auth') or {}).get('captured_at')
    snp_error_message, snp_error_at = _last_error('snp', snp_last_signed_in_at, _errors('sportsnet_pittsburgh_tve'))
    if not snp_subscriber:
        entries.append({
            'source': 'sportsnet_pittsburgh_tve',
            'label': 'SportsNet Pittsburgh TVE (SNP, SNP+)',
            'last_signed_in_at': snp_last_signed_in_at,
            'note': 'Needs a free SNP account: enter its email and password in the SportsNet Pittsburgh TVE source '
                    'settings, then sign in to your TV provider here with a link on your phone or computer. Pay SNP '
                    'directly? Choose "Direct subscription" on its source card; no sign-in is needed here.',
            'family': 'snp',
            'requestor_id': None,
            'last_error_message': snp_error_message,
            'last_error_at': snp_error_at,
            'needs_signin': _needs_signin('snp', snp_last_signed_in_at, _errors('sportsnet_pittsburgh_tve')),
        })

    # ViewLift sites (viewlift_tve.py): an account on the site, then a phone link.
    for source, family, label, market in (
        ('nesn_tve', 'nesn', 'NESN TVE (NESN, NESN+)', 'the NESN market'),
        ('monumental_tve', 'monumental', 'Monumental Sports TVE (MNMT, MNMT2)',
         "Monumental's DC / Maryland / Virginia market"),
        ('altitude_tve', 'altitude', 'Altitude TVE (Altitude Sports)', "Altitude's Rocky Mountain market"),
        ('myoutdoortv_tve', 'motv', 'MyOutdoorTV TVE', None),
    ):
        # A direct subscriber (viewlift_tve.py, beta) has no TV provider to sign in.
        _vl_source = Source.query.filter_by(name=source).first()
        if ((_vl_source.config or {}) if _vl_source else {}).get('sign_in_method') == 'subscription':
            continue
        last_signed_in_at = (_cfg(source).get(f'{family}_mvpd_auth') or {}).get('captured_at')
        error_message, error_at = _last_error(family, last_signed_in_at, _errors(source))
        note = 'Sign in with a link on your phone or computer.'
        if market:
            note += f' Plays only for TV provider accounts in {market}.'
        else:
            note += ' Your TV package needs Outdoor Channel, Sportsman Channel or World Fishing Network.'
        if source != 'myoutdoortv_tve':
            note += (' Pay the network directly? Choose "Direct subscription" on its source card; '
                     'no sign-in is needed here.')
        entries.append({
            'source': source,
            'label': label,
            'last_signed_in_at': last_signed_in_at,
            'note': note,
            'family': family,
            'requestor_id': None,
            'last_error_message': error_message,
            'last_error_at': error_at,
            'needs_signin': _needs_signin(family, last_signed_in_at, _errors(source)),
        })

    fox_last_signed_in_at = _cfg('fox_tve').get('fox_sports_access_token_captured_at')
    fox_error_message, fox_error_at = _last_error('fox', fox_last_signed_in_at, _errors('fox_tve'))
    entries.append({
        'source': 'fox_tve',
        'label': 'FOX TVE',
        'last_signed_in_at': fox_last_signed_in_at,
        'note': None,
        'family': 'fox',
        'requestor_id': None,
        'last_error_message': fox_error_message,
        'last_error_at': fox_error_at,
        'needs_signin': _needs_signin('fox', fox_last_signed_in_at, _errors('fox_tve')),
    })

    amcn_cached_at = None
    try:
        from ..config_store import load_source_cache_by_name
        amcn_keys = [f'adobe_auth:{rid}' for rid in _AMCN_REQUESTOR_IDS]
        amcn_cache = load_source_cache_by_name('amcn_tve', keys=amcn_keys)
        stamps = [v.get('cached_at') for v in amcn_cache.values() if isinstance(v, dict) and v.get('cached_at')]
        amcn_cached_at = max(stamps) if stamps else None
    except Exception:  # noqa: BLE001
        pass
    amcn_error_message, amcn_error_at = _last_error('amcn', amcn_cached_at, _errors('amcn_tve'))
    entries.append({
        'source': 'amcn_tve',
        'label': 'AMC Networks TVE',
        'last_signed_in_at': amcn_cached_at,
        'note': None,
        'family': 'amcn',
        'requestor_id': None,
        'last_error_message': amcn_error_message,
        'last_error_at': amcn_error_at,
        'needs_signin': _needs_signin('amcn', amcn_cached_at, _errors('amcn_tve')),
    })

    # Discovery TVE (Bolt platform) keeps its session as a cookie jar on the
    # source config, not the old SonicAPI session cache, so read when that jar
    # was captured. A fresh capture is newer than any earlier phone-link error,
    # so _last_error()/_needs_signin() supersede the stale failure on their own.
    disco_cached_at = None
    try:
        from ..models import Source as _DiscoSrc
        _ds = _DiscoSrc.query.filter_by(name='discovery_tve').first()
        _dcfg = (_ds.config or {}) if _ds else {}
        disco_cached_at = _dcfg.get('cookie_jar_captured_at') or (_dcfg.get('cookie_jar') or {}).get('captured_at')
    except Exception:  # noqa: BLE001
        pass
    disco_error_message, disco_error_at = _last_error('discovery', disco_cached_at, _errors('discovery_tve'))
    entries.append({
        'source': 'discovery_tve',
        'label': 'Discovery TVE',
        'last_signed_in_at': disco_cached_at,
        'note': None,
        'family': 'discovery',
        'requestor_id': None,
        'last_error_message': disco_error_message,
        'last_error_at': disco_error_at,
        'needs_signin': _needs_signin('discovery', disco_cached_at, _errors('discovery_tve')),
    })

    for entry in entries:
        acct = _account(entry['source'])
        separate = acct is not account
        mso_id = tve_account_mso_id(acct)
        entry['unsupported'] = unsupported_network_reason(entry.get('family') or '', mso_id)
        # Provider name when this network signs in with its own login
        # instead of the shared one...
        entry['separate_provider'] = (
            (((acct.config or {}).get('selected_mso_name') or mso_id) if acct else mso_id) if separate else None)
        # ...which only signs in by phone link, whatever the page-wide choice.
        entry['signin_method'] = 'phone' if separate else None
        # "Never signed in" is not "sign in again": the pages word it
        # themselves, with the choice of the shared provider or a separate one.
        message = entry.get('last_error_message') or ''
        entry['never_signed_in'] = not entry.get('last_signed_in_at') and (
            not message or 'not signed in yet' in message)
        if entry['never_signed_in']:
            entry['last_error_message'] = entry['last_error_at'] = None
        elif message:
            # Each row has its own Sign in button, and for a source with its
            # own provider Settings would be the wrong place.
            entry['last_error_message'] = re.sub(
                r'\s*—\s*sign in again under Settings → TV Everywhere\.?$', '.', message)
    return entries
