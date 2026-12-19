"""Shared DRM-bridge eligibility logic — which sources can be kept active/bridged
rather than disabled when a channel needs DRM decryption, and which of them are
trusted to actually decrypt through an adb-triggered device bridge (as opposed to the
PrismCast browser/EME bridge, which works for a broader set of DRM sources).

Split out of the old Kodi HDMI-encoder bridge module (removed 2026-08-25, see
dev/kodi/removed-from-app/) — both symbols here are load-bearing for FastChannels
Player (app/fc_player_bridge.py) and PrismCast, not Kodi-specific despite originating
there.
"""
from .models import AppSettings
from . import fc_player_bridge

# Sources confirmed (dev/kodi/README.md; also re-validated live against FastChannels
# Player 2026-08-25) to actually decrypt through an adb-triggered device bridge.
#
# Cox Contour (source retired 2026-09-25, code kept in dev/cox/) was excluded — root cause (2026-08-28, full trail in
# dev/comcast/COX_FC_PLAYER_BRIDGE_INVESTIGATION.md): Cox's TVE license server rejects
# every native-Android Widevine client by app identity, not session count, privacy
# mode, security level, or device/platform class. Ruled out each of those in turn via
# live testing (Fire TV Stick and a genuinely Cox-supported Galaxy phone both failed
# identically). Chrome/Shaka works because it's a Cox-recognized browser client, not
# because of anything about "browser" vs "Android" as a platform per se — the wall is
# specifically "not Cox's own signed, registered Contour app." Not fixable from a
# native DRM client on our side; only a screen-capture-style bridge (PrismCast
# running real Chrome) could ever reach Cox TVE outside the browser.
#
# (Warner TVE was on this list until 2026-10, when it moved to Turner's clear
# AES-128 feeds and stopped being a DRM source; SundanceTV likewise left when it
# moved to AMC Networks' clear HLS.)
#
# Shared by app/routes/play.py, app/routes/admin.py, app/routes/api_dvr.py,
# app/generators/m3u.py, and app/worker.py — keep them all in sync via this single
# source of truth.
DRM_BRIDGE_TRUSTED_SOURCES = frozenset({
    'sling', 'nbc_tve', 'pbs', 'amazon_prime_free', 'amazon_sports', 'directv', 'vidaa', 'philo', 'roku',
    'fubo', 'spectrum', 'espn', 'versant_tve', 'vix', 'disney_tve', 'tennis_tve', 'dazn_tve', 'cnn_tve', 'nesn_tve',
    'monumental_tve', 'altitude_tve', 'myoutdoortv_tve', 'sportsnet_pittsburgh_tve',
    'paramount', 'hbomax', 'hulu_live',
    # Peacock confirmed 2026-12-05: real Widevine license acceptance and sustained
    # PlaybackState=PLAYING on FastChannels Player across two devices, driven the
    # same adb-trigger way as the sources above.
    'peacock',
})


# Bridge methods a source can be assigned to. A NULL/empty assignment (Auto)
# keeps the old behaviour: every enabled method that can serve the source carries
# its DRM channels. An explicit choice sends the source's DRM channels only to
# that method's playlists and external-tuner API.
BRIDGE_METHOD_KEYS = ('charon', 'external', 'prismcast', 'capture', 'hdmi', 'ah4c', 'adbtuner')


def source_bridge_method(source) -> str:
    """This source's chosen bridge method key, or '' for Auto (all enabled methods)."""
    if source is None:
        return ''
    value = (getattr(source, 'bridge_method', '') or '').strip().lower()
    return value if value in BRIDGE_METHOD_KEYS else ''


PLAYER_METHODS = frozenset({'hdmi', 'ah4c', 'adbtuner'})


def source_uses_player_bridge(source) -> bool:
    """Whether the shared FastChannels Player callback route may play `source`."""
    chosen = source_bridge_method(source)
    return not chosen or chosen in PLAYER_METHODS


def source_uses_bridge(source, method: str | None) -> bool:
    """Whether DRM channels of `source` belong in `method`'s output.

    Auto (no choice) belongs in every method; an explicit method only in that
    method. method=None disables the check.
    """
    if method is None:
        return True
    chosen = source_bridge_method(source)
    if not chosen:
        return True
    return chosen == method


def method_serves_source(method: str, source_name: str | None) -> bool:
    """Whether `method` can serve DRM channels from `source_name` at all.

    Matches the Bridge page's coverage table: capture handles Linux-Chrome
    sources except the incompatible ones; every other method refuses the
    Capture-only sign-in sites; Player/external methods cover only the verified
    trusted sources; browser methods cover every DRM-capable source.
    """
    if method not in BRIDGE_METHOD_KEYS or not source_name:
        return False
    from . import capture
    if method != 'capture' and source_name in capture.SITE_SOURCES:
        return False
    if method == 'capture':
        return source_name not in capture.INCOMPATIBLE_SOURCES
    if method in ('hdmi', 'ah4c', 'adbtuner', 'external'):
        return source_name in DRM_BRIDGE_TRUSTED_SOURCES
    from .scrapers import registry
    return source_name in registry.drm_capable_source_names()


def _builtin_capture_serves(source_name: str) -> bool:
    """Built-in capture add-on (app/capture) installed and on, and this source's
    license server accepts Linux Chrome."""
    from . import capture
    return capture.is_active() and source_name not in capture.INCOMPATIBLE_SOURCES


def drm_bridge_mode_for(source_name: str) -> bool:
    """Whether a DRM channel on this source should be kept active + bridged rather than
    disabled — true only when the global Bridge policy is on and at least one enabled
    method can serve it: PrismCast works for any license_url-capable source, while
    FastChannels Player is restricted to DRM_BRIDGE_TRUSTED_SOURCES. Callers still
    separately gate on the scraper actually having license_url handling."""
    settings = AppSettings.get()
    if not bool(settings.bridge_enabled):
        return False
    from .capture import SITE_SOURCES
    if source_name in SITE_SOURCES:
        return _builtin_capture_serves(source_name)
    if settings.prismcast_capture_configured() or settings.charon_capture_configured():
        return True
    if _builtin_capture_serves(source_name):
        return True
    if source_name not in DRM_BRIDGE_TRUSTED_SOURCES:
        return False
    return fc_player_bridge.hardware_capture_configured(settings)


def active_bridge_label(source_name: str) -> str:
    """Human-readable name(s) of the bridge(s) actually available for this source right
    now, for log/report messages — so "DRM→bridge" lines don't say "PrismCast" when the
    channel is really only reachable (or also reachable) via FastChannels Player, or
    vice versa. Callers should only call this once drm_bridge_mode_for() is already True;
    it returns 'bridge' as a neutral fallback if neither is actually on (shouldn't happen
    in practice, but a label bug here must never look like a bridging decision)."""
    from .capture import SITE_SOURCES
    if source_name in SITE_SOURCES:
        return 'Built-in capture'
    settings = AppSettings.get()
    browsers = [name for name, on in (('PrismCast', settings.prismcast_capture_configured()),
                                      ('Charon', settings.charon_capture_configured())) if on]
    fc_player = (source_name in DRM_BRIDGE_TRUSTED_SOURCES
                 and fc_player_bridge.hardware_bridge_active(settings))
    if not browsers and not fc_player and _builtin_capture_serves(source_name):
        return 'Built-in capture'
    labels = browsers + (['FastChannels Player'] if fc_player else [])
    return ' + '.join(labels) if labels else 'bridge'
