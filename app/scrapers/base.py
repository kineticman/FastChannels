import copy
import logging
import math
import socket
import time
import unicodedata
from abc import ABC, abstractmethod
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..sports import normalize_league, normalize_sport, sport_for_league

logger = logging.getLogger(__name__)

_SPANISH_LANGUAGE_MARKERS = (
    'en espanol',
    'espanol',
    'español',
    'spanish',
    'latino',
    'latina',
    'latinos',
    'latinas',
    'noticias',
    'deportes',
    'novelas',
    'telenovela',
    'telemundo',
    'univision',
    'canela',
    'estrella',
    'azteca',
    'nuevo latino',
    'siempre latino',
    # Spanish-language channel names / phrases
    'cine de',       # "Cine de Horror", "Cine de Accion"
    'todo cine',     # "Todo Cine"
    'lamusica',      # "LaMúsica TV" (accent stripped by fold)
    'tv amor',       # "TV Amor"
    'multimedios',   # Mexican broadcast network
    'bandamax',      # Mexican music channel
    'ritmoson',      # Latin music channel
    'tele hit',      # Mexican pop music channel
    # Spanish channel names / title words
    'cuando',        # "Cuando Los Angeles Caen"
    'unica',         # "ÚNICA TV" (accent stripped)
    'vas o no',      # "Vas O No Vas USA"
    'en alerta',     # "C4 en Alerta"
    'apostaria',     # "Apostarías por Mí" (accent stripped)
    'naturaleza',    # "Naturaleza Salvaje"
    'atresplayer',   # AtresmediaPlayer (Spanish broadcaster)
    'el rey',        # El Rey Network (Robert Rodriguez's Spanish channel)
    'pitufo',        # "Pitufo TV" (Los Pitufos = The Smurfs, Spanish)
    'vix',           # ViX / Vix+ (Univision/Televisa FAST service)
    'caracol',       # Caracol TV (Colombian network)
    'tudn',          # Telemundo/Univision Deportes Network
    'exitos',        # "Éxitos del Momento" (accent stripped by fold)
    'parejas',       # "Grandes Parejas" (Spanish for couples)
    'ahora',         # "Aqui y Ahora" (Spanish for now)
    'lo mejor de',   # "Lo Mejor de Liga" (Spanish for the best of)
    'desimpedidos',  # Brazilian Portuguese football channel
    # Additional Spanish words / brand names found during language audit
    'accion',        # fold of acción — "FreeTV Acción", "FILMEX Acción"
    'cinepolis',     # Cinépolis (Mexican cinema chain)
    'crimen',        # Spanish for crime — "Crimen", "Todo Crimen"
    'filmex',        # FILMEX Spanish-language movie service
    'lucha',         # Lucha Libre — "Lucha Plus", "Lucha Libre AAA"
    'saborear',      # "Saborear TV" (Mexican food/lifestyle)
    'sangre',        # Spanish for blood — "Runtime Sangre Fría"
    'sureno',        # fold of sureño — "FreeTV Sureño"
    # Common unambiguous Spanish words
    'miedo',         # Spanish for fear — "Mi Miedo Canal"
    'pelicula',      # fold of película — Spanish for movie
    'corazon',       # fold of corazón — Spanish for heart
    'tvoai',         # TVOAI Channel (Spanish-language Roku brand)
    'espanol',       # fold of español — "Dateline en Español", "(Español)" event suffix
    'telemundo',     # Telemundo (Spanish-language network)
    'noticias',      # Spanish for news — "Noticias Telemundo Ahora"
    'astro ciencia', # multi-word to avoid substring collisions on the common word "ciencia"
)


def fold_language_hint(value: str | None) -> str:
    if not value:
        return ''
    normalized = unicodedata.normalize('NFKD', value)
    ascii_only = ''.join(ch for ch in normalized if not unicodedata.combining(ch))
    return ascii_only.casefold()


def infer_language_from_metadata(*values: str | None, default: str = 'en') -> str:
    for value in values:
        folded = fold_language_hint(value)
        if any(marker in folded for marker in _SPANISH_LANGUAGE_MARKERS):
            return 'es'
    return default


# Explicit language signals → ISO 639 code, for scrapers that expose a rich
# description (e.g. FreeCast).  Matched as substrings against the accent-folded,
# lowercased name + description; the FIRST match in this ordered tuple wins, so
# keep the most specific markers first.
#
# These are deliberately *explicit language statements* or unambiguous
# language-specific brands — never bare country/region names.  A channel can be
# English while being about a foreign place ("Discovering China", "True
# African", "Arirang … English language general entertainment channel from
# S. Korea"), so country words would mislabel them.
_LANGUAGE_PHRASE_MARKERS = (
    ('hausa', 'ha'),
    ('yoruba', 'yo'),
    ('haitian creole', 'ht'),
    ('creole language', 'ht'),
    ('kreyol', 'ht'),
    ('russian-language', 'ru'),
    ('russian language', 'ru'),
    ('francophone', 'fr'),
    ('french-language', 'fr'),
    ('french language', 'fr'),
    ('francais', 'fr'),          # "3ABN Français" (name)
    ('mandarin', 'zh'),
    ('cantonese', 'zh'),
    ('chinese-language', 'zh'),
    ('chinese language', 'zh'),
    ('filipino', 'tl'),
    ('tagalog', 'tl'),
    ('korean-language', 'ko'),
    ('korean language', 'ko'),
    ('arabic', 'ar'),
    ('arab world', 'ar'),
    ('arab movie', 'ar'),
    ('arab musical', 'ar'),
    ('arab series', 'ar'),
    ('al arabiya', 'ar'),        # brand (desc never says "Arabic")
    ('asharq', 'ar'),            # brand (pan-Arab news)
    # Portuguese is inferred only from an explicit language statement or phrase,
    # not country references ("from Brazil", "Samba") that can describe
    # bilingual/Latin-music programming.
    ('portuguese-language', 'pt'),
    ('portuguese language', 'pt'),
    ('em portugues', 'pt'),
    # Spanish phrases the name-based pass (_SPANISH_LANGUAGE_MARKERS) misses
    # because they live in the description rather than the channel name.
    ('spanish speaking', 'es'),
    ('spanish-speaking', 'es'),
    ('spanish language', 'es'),
    ('puerto rican', 'es'),
)

# Unicode script → ISO code, for scripts that map cleanly to a single language
# in practice.  Latin is intentionally excluded (ambiguous across en/es/fr/pt…).
_SCRIPT_LANGUAGE_HINTS = (
    ('CYRILLIC', 'ru'),
    ('ARABIC', 'ar'),
    ('HANGUL', 'ko'),
    ('CJK', 'zh'),
    ('DEVANAGARI', 'hi'),
)
_SCRIPT_MIN_CHARS = 4   # ignore a stray symbol; require a real run of script


def _dominant_script_language(text: str | None) -> str | None:
    """Return an ISO code if `text` is dominated by a single non-Latin script.

    Catches descriptions written in the target language (e.g. 3ABN Russia's
    Cyrillic blurb) where no English language phrase is present.
    """
    if not text:
        return None
    counts: dict[str, int] = {}
    for ch in text:
        if not ch.isalpha():
            continue
        char_name = unicodedata.name(ch, '')
        for script, code in _SCRIPT_LANGUAGE_HINTS:
            if script in char_name:
                counts[code] = counts.get(code, 0) + 1
                break
    if not counts:
        return None
    code, n = max(counts.items(), key=lambda kv: kv[1])
    return code if n >= _SCRIPT_MIN_CHARS else None


def infer_language(name: str | None, description: str | None = None,
                   default: str = 'en') -> str:
    """ISO 639 language code from a channel's name + description.

    Richer than `infer_language_from_metadata` (which only distinguishes
    Spanish from the default): tries explicit language phrases, then non-Latin
    script detection on the description, then finally the es/en name heuristic.
    """
    folded = f'{fold_language_hint(name)} {fold_language_hint(description)}'
    for marker, code in _LANGUAGE_PHRASE_MARKERS:
        if marker in folded:
            return code
    script_code = _dominant_script_language(description)
    if script_code:
        return script_code
    return infer_language_from_metadata(name, default=default)


_SSL_HANDSHAKE_MARKERS = (
    'handshake failure',
    'handshake_failure',
    'sslv3 alert',
    'ssl alert',
    'tlsv1 alert',
)


def is_ssl_handshake_failure(exc: Exception) -> bool:
    """Return True when the exception chain contains an SSL handshake rejection.

    Unlike DNS failures or connection timeouts, an SSL handshake alert is
    sent by the server and indicates a persistent protocol mismatch — not a
    transient network blip.  The audit uses this to mark channels as dead
    rather than silently skipping them.
    """
    seen = set()
    current = exc
    while current and id(current) not in seen:
        seen.add(id(current))
        if any(marker in str(current).lower() for marker in _SSL_HANDSHAKE_MARKERS):
            return True
        current = current.__cause__ or current.__context__
    return False


def is_transient_network_error(exc: Exception) -> bool:
    network_types = (
        requests.exceptions.ConnectionError,
        requests.exceptions.Timeout,
        socket.gaierror,
        ConnectionError,
        TimeoutError,
        OSError,
    )
    network_markers = (
        'name resolution',
        'failed to resolve',
        'temporary failure in name resolution',
        'network is unreachable',
        'err_name_not_resolved',
        'max retries exceeded',
        'failed to establish a new connection',
    )

    seen = set()
    current = exc
    while current and id(current) not in seen:
        seen.add(id(current))
        text = str(current).lower()
        if isinstance(current, network_types) and any(marker in text for marker in network_markers):
            return True
        if any(marker in text for marker in network_markers):
            return True
        current = current.__cause__ or current.__context__
    return False


def mask_username(username: str | None) -> str:
    """Log-safe form of an account username/email: logs and the browser-login
    activity log get pasted into public forum threads (confirmed 2026-09-24,
    post #3223 — a full Spectrum username ended up public that way). Keeps
    just enough to recognize which account was used."""
    name = (username or '').strip()
    local, sep, domain = name.partition('@')
    if len(local) <= 4:
        masked = local[:1] + '***'
    else:
        masked = f'{local[:2]}***{local[-2:]}'
    return masked + (sep + domain if sep else '')


def fairplay_session_active(entry, now):
    """Ignore malformed and expired entries both on lookup and on cache merge."""
    expiry = entry.get('expires_at') if isinstance(entry, dict) else None
    return isinstance(expiry, (int, float)) and now < expiry < math.inf


def merge_config_updates(existing: dict | None, updates: dict | None) -> dict:
    """Recursively merge scraper config updates into existing config JSON."""
    merged = copy.deepcopy(existing or {})
    for key, value in (updates or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = merge_config_updates(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def missing_audit_config(scraper_cls, config: dict | None) -> list[str]:
    """audit_requires_config entries this config doesn't satisfy, for display."""
    cfg = config or {}

    def present(key: str) -> bool:
        return bool(str(cfg.get(key) or '').strip())

    missing = []
    for entry in getattr(scraper_cls, 'audit_requires_config', None) or []:
        keys = entry if isinstance(entry, tuple) else (entry,)
        if not any(present(k) for k in keys):
            missing.append(' or '.join(keys))
    return missing


def format_http_reason(prefix: str, status_code: int, detail: str | None = None) -> str:
    reason = f"{prefix} (HTTP {status_code})"
    if detail:
        return f"{reason}: {detail}"
    return reason


class StreamDeadError(Exception):
    """Raised by audit_resolve() when a channel is confirmed dead (not a transient error)."""


class ScrapeSkipError(Exception):
    """Raised when a scraper should skip the current run without treating it as a hard failure."""


class ScrapeRetrySoonError(ScrapeSkipError):
    """Skip this run and try again in a few minutes rather than at the next
    interval: upstream answered, but with a gap that clears up on its own."""


class ConfigField:
    """Declares a single config field a scraper needs from the UI."""
    def __init__(self, key: str, label: str, field_type: str = 'text',
                 required: bool = False, secret: bool = False,
                 placeholder: str = '', help_text: str = '', default=None,
                 options: list | None = None, multiple: bool = False,
                 hidden: bool = False, add_label: str = '', advanced: bool = False):
        self.key         = key          # key in source.config JSON
        self.label       = label        # human label in UI
        self.field_type  = field_type   # 'text' | 'password' | 'select' | 'toggle' | 'number'
                                        # | 'checklist' (one checkbox per option, all on by default;
                                        #   the value stores the UNCHECKED options, comma-separated,
                                        #   so options added later start out on, unless the source
                                        #   tracks new ones: app/network_choices.py)
                                        # | 'list' (one text box per entry with add/remove buttons;
                                        #   the value stores the entries comma-separated)
        self.required    = required
        self.secret      = secret       # never echo back in API responses
        self.placeholder = placeholder
        self.help_text   = help_text
        self.default     = default
        self.options     = options or []  # [{'value': ..., 'label': ...}] for select fields
        self.multiple    = multiple
        self.hidden      = hidden       # internal/auto-managed only — never sent to the UI at all
        self.add_label   = add_label    # 'list' fields: text of the add-entry button
        self.advanced    = advanced     # UI classification only; configured fields stay visible

    def to_dict(self):
        d = {
            'key':         self.key,
            'label':       self.label,
            'field_type':  self.field_type,
            'required':    self.required,
            'secret':      self.secret,
            'placeholder': self.placeholder,
            'help_text':   self.help_text,
            'default':     self.default,
            'advanced':    self.advanced,
        }
        if self.options:
            d['options'] = self.options
        if self.multiple:
            d['multiple'] = self.multiple
        if self.add_label:
            d['add_label'] = self.add_label
        return d


# Marks a temporary event channel in Channel.tags. Reserved: tags otherwise hold
# raw upstream strings, so a plain word like 'event' (a playlist group-title, a
# tvc-guide-tags value) would turn an ordinary channel into an event.
EVENT_CHANNEL_TAG = 'fc:event'


class ChannelData:
    def __init__(self, source_channel_id, name, stream_url, logo_url=None,
                 slug=None, category=None, language='en', country='US',
                 stream_type='hls', number=None, gracenote_id=None,
                 guide_key=None, tags=None, description=None,
                 gracenote_mode=None, provider_number=None,
                 guide_title=None, guide_art=None, guide_block_minutes=None,
                 retire_at=None, delete_at=None, playlist_group=None,
                 sport=None, league=None):
        self.source_channel_id = source_channel_id
        self.name        = name
        self.stream_url  = stream_url
        self.logo_url    = logo_url
        self.slug        = slug or name.lower().replace(' ', '-')
        self.category    = category
        self.language    = language
        self.country     = country
        self.stream_type = stream_type
        self.number      = number
        # Upstream's own channel number as text. Scrapers that synthesize
        # sub-channels (e.g. DirecTV "305.2") pass it explicitly; everyone else
        # gets their integer `number` carried over as-is.
        if provider_number is None and number is not None:
            provider_number = str(number)
        self.provider_number = (str(provider_number).strip() or None) if provider_number is not None else None
        self.gracenote_id = gracenote_id
        # Initial gracenote routing mode for NEW channels only ('auto'|'manual'|
        # 'off'); None defaults to 'auto'. Existing channels keep their stored
        # mode so a re-scrape never overrides a user's choice. 'off' stores the
        # id but keeps the channel in the standard (non-Gracenote) M3U.
        self.gracenote_mode = gracenote_mode
        self.guide_key   = guide_key
        self.tags        = tags or []  # list of raw tag/group strings from source
        self.playlist_group = playlist_group
        if (retire_at or delete_at) and EVENT_CHANNEL_TAG not in self.tags:
            raise ValueError('Channels with retirement or deletion deadlines must have the event tag')
        self.description = description  # optional long-form channel description
        # Placeholder guide (the synthetic blocks emitted for a channel with no
        # programmes): its title when that isn't the channel name, its image,
        # and its block length. Only playlist channels set these.
        self.guide_title = guide_title
        self.guide_art = guide_art
        self.guide_block_minutes = guide_block_minutes
        # Optional lifecycle for event channels; permanent channels leave both unset.
        self.retire_at = retire_at
        self.delete_at = delete_at
        # An event's sport, in app.sports' one vocabulary so feeds can filter
        # on it across sources, and its league as the source names it.
        self.league = (normalize_league(league) or '')[:128] or None
        self.sport = (normalize_sport(sport) or sport_for_league(self.league) or '')[:64] or None


class ProgramData:
    def __init__(self, source_channel_id, title, start_time, end_time,
                 description=None, poster_url=None, category=None, rating=None,
                 episode_title=None, season=None, episode=None,
                 original_air_date=None, is_live=None, program_type=None,
                 series_id=None, episode_id=None):
        self.source_channel_id = source_channel_id
        self.title        = title
        self.start_time   = start_time
        self.end_time     = end_time
        self.description  = description
        self.poster_url   = poster_url
        self.category     = category
        self.rating       = rating
        self.episode_title = episode_title
        self.season       = season
        self.episode      = episode
        self.original_air_date = original_air_date
        self.is_live      = is_live
        self.program_type = program_type  # "movie", "episode", or None
        self.series_id    = series_id    # stable source-level series identifier
        self.episode_id   = episode_id   # stable source-level episode/content identifier


def _is_movie(p: 'ProgramData') -> bool:
    cats = [c.strip().casefold() for c in (p.category or '').split(';') if c.strip()]
    return p.program_type == 'movie' or (p.program_type != 'episode' and ('movie' in cats or 'movies' in cats))


def _group_by_channel_excluding_movies(programs: list['ProgramData']) -> dict[str, list['ProgramData']]:
    """Group programs by channel, excluding movies.

    xmltv.py never emits season/episode/episode-num for anything flagged as
    a movie, so movies are irrelevant noise for these heuristics — worse,
    mixing them into a channel's program count dilutes ratio-based checks
    (a real bug on a mostly-movie channel can look statistically
    insignificant) without ever being visible in the actual EPG output.
    """
    by_channel: dict[str, list['ProgramData']] = {}
    for p in programs:
        if _is_movie(p):
            continue
        by_channel.setdefault(p.source_channel_id, []).append(p)
    return by_channel


def null_placeholder_season_episode(programs: list['ProgramData'], min_titles: int = 3, min_repeats: int = 3) -> None:
    """Null season/episode where it looks like a source-assigned placeholder.

    Some upstream APIs give non-episodic content (news rotations, game-show
    clip channels, shopping segments, sports rebroadcasts, one-off specials)
    a generic season/episode pair (e.g. season 1, episode 0 or 1) instead of
    leaving it blank. Real per-episode data doesn't repeat across unrelated
    titles, so when the same (season, episode) pair is shared by several
    distinct titles on one channel *and* those programs have no other id
    (episode_id) disambiguating them, treat it as a placeholder and null it
    — otherwise it passes along a false shared identity to EPG clients
    (e.g. Channels DVR, which can collapse them into a single airing).

    A second, narrower signal catches the same problem hiding under one
    constant title: a single show repeating one (season, episode) pair many
    times where the underlying content actually differs each airing (proven
    by differing descriptions), rather than a genuine rerun of identical
    content (which keeps the same description every time and is left
    alone — nulling that would destroy a real shared identity Channels DVR
    is correctly using to recognize a rerun).

    Mutates `programs` in place; scoped per channel_id/source_channel_id.
    """
    by_channel = _group_by_channel_excluding_movies(programs)
    for chan_programs in by_channel.values():
        pair_titles: dict[tuple, set] = {}
        pair_progs: dict[tuple, list] = {}
        title_pair_progs: dict[tuple, list] = {}
        for p in chan_programs:
            if p.season is not None and p.episode is not None:
                pair = (p.season, p.episode)
                pair_titles.setdefault(pair, set()).add(p.title)
                pair_progs.setdefault(pair, []).append(p)
                title_pair_progs.setdefault((p.title, p.season, p.episode), []).append(p)

        placeholder_pairs = set()
        for pair, titles in pair_titles.items():
            if len(titles) < min_titles:
                continue
            grp = pair_progs[pair]
            eids = [p.episode_id for p in grp if p.episode_id]
            # Already disambiguated if every program in the group has its
            # own distinct episode_id — a real per-airing identifier means
            # a coincidental season/episode overlap isn't actually a bug.
            distinguished = len(eids) == len(grp) and len(set(eids)) == len(grp)
            if not distinguished:
                placeholder_pairs.add(pair)

        placeholder_title_keys = set()
        for key, grp in title_pair_progs.items():
            if len(grp) < min_repeats:
                continue
            eids = [p.episode_id for p in grp if p.episode_id]
            distinguished = len(eids) == len(grp) and len(set(eids)) == len(grp)
            if distinguished:
                continue
            # description and episode_title are independent content signals —
            # some sources reliably populate one but not the other (e.g. a
            # "Tornado" episode_title with no description). Diversity in
            # either one is evidence the content actually differs.
            descs = {(p.description or '').strip() for p in grp}
            descs.discard('')
            titles = {(p.episode_title or '').strip() for p in grp}
            titles.discard('')
            if len(descs) >= 2 or len(titles) >= 2:
                placeholder_title_keys.add(key)

        if not placeholder_pairs and not placeholder_title_keys:
            continue
        for p in chan_programs:
            if p.season is None or p.episode is None:
                continue
            if (p.season, p.episode) in placeholder_pairs or (p.title, p.season, p.episode) in placeholder_title_keys:
                p.season = None
                p.episode = None


def dedupe_dominant_episode_id(programs: list['ProgramData'], min_count: int = 4, min_ratio: float = 0.5) -> None:
    """Disambiguate a per-title dominant episode_id shared by many airings.

    Some upstream APIs give an entire (or most of) a recurring title's
    schedule the exact same episode/program id — a static placeholder
    rather than a real per-airing identifier. This shows up on 24/7
    unstructured live feeds (e.g. a live-camera or dashcam-style channel)
    and on rolling news blocks that reuse one generic segment id across
    genuinely different hourly content. Passing that id straight through
    makes every airing look identical to EPG clients (e.g. Channels DVR
    collapses them into one).

    Scoped per (channel, title) rather than per whole channel: a news
    affiliate airing several differently-titled placeholder blocks (e.g.
    "Local News", "Latest Local News", "National News Now") alongside real
    distinct programming would dilute a whole-channel ratio below the
    threshold even though each individual title is 100% one static id.

    When one id accounts for most of a title's fetched schedule, suffix it
    with each airing's start time so every airing stays unique, and drop
    season/episode since it's no longer meaningful. Mutates in place.
    """
    from collections import Counter
    by_channel = _group_by_channel_excluding_movies(programs)
    for chan_programs in by_channel.values():
        by_title: dict[str, list['ProgramData']] = {}
        for p in chan_programs:
            by_title.setdefault(p.title, []).append(p)
        for title_programs in by_title.values():
            if len(title_programs) < min_count:
                continue
            ids = [p.episode_id for p in title_programs if p.episode_id]
            if not ids:
                continue
            top_id, top_n = Counter(ids).most_common(1)[0]
            if top_n < min_count or top_n / len(title_programs) <= min_ratio:
                continue
            for p in title_programs:
                if p.episode_id == top_id:
                    p.season = None
                    p.episode = None
                    p.episode_id = f"{top_id}-{p.start_time.strftime('%Y%m%d%H%M%S')}"


class BaseScraper(ABC):
    source_name:     str = None
    source_aliases:  tuple[str, ...] = ()
    display_name:    str = None
    scrape_interval: int = 360
    min_scrape_interval: int = 30
    max_scrape_interval: int = 10080
    stream_audit_enabled: bool = False  # opt-in; enable Stream Audit (health + DRM scan) for this source
    stream_audit_in_audit_all: bool = True  # False = only its own Audit button runs it, not Audit All Sources
    # The play proxy re-fetches the resolved manifest in the background after
    # its 302 (DRM/dead check + resolution badge). Off for upstreams that hand
    # the playback session to whoever fetched the manifest last (Zeam), where
    # that second fetch would break the client's stream.
    play_manifest_check: bool = True
    # 'full' = descriptions + posters + episode metadata; 'basic' = titles + times only.
    # Used by the resolve-duplicates priority key to prefer richer EPG when breaking ties.
    epg_quality: str = 'full'
    # Config keys that must be non-empty for the audit to run; a tuple entry is
    # satisfied by any one of its keys (see missing_audit_config).
    audit_requires_config: list = []
    # Minutes a scheduled scrape waits after the last sign that someone is watching
    # this source (app/watching.py; the source's playback path must call
    # note_watching). 0 = never wait. Capped at one extra scrape_interval by the
    # scheduler; a manual scrape is never held.
    hold_scrape_while_watching_minutes: int = 0
    kodi_props: dict[str, str] = {}  # extra #KODIPROP lines emitted per-channel in M3U output
    license_url: str = None  # DRM license server URL; enables /play/<source>/license proxy endpoint
    config_required: bool = False      # True if source won't return useful channels without user configuration
    is_premium: bool = False           # True for paid/subscription services — shown as a badge in the admin UI
    # 'fast' (free apps that bundle many channels) | 'network' (free, from a network's own
    # website) | 'account' (free with an account) | 'premium' (subscription) | 'tve' | 'local' (antenna tuner)
    source_category: str = 'fast'
    # None derives it from source_category: premium/tve/local are advanced (hidden in lite
    # mode unless on, and an enabled one turns on the DRM UI via drm_in_use()).
    advanced: bool | None = None

    @classmethod
    def is_advanced(cls) -> bool:
        if cls.advanced is not None:
            return cls.advanced
        return cls.source_category in {'premium', 'tve', 'local'}

    added_in: str | None = None      # FastChannels release that first shipped this source ('5.9.0'); None = unreleased. Set it on every new scraper at release.
    under_development: bool = False  # shown in the admin UI; source remains opt-in
    is_beta: bool = False            # "Beta" badge: built, but not yet confirmed by real users
    # The browser player can't follow our 302 to this source's CDN: a same-origin
    # redirect to another origin sends Origin: null, which some CDNs don't allow.
    # True sends the admin preview to /play/<source>/<id>/proxy.m3u8, which fetches
    # the master server-side and serves it from our origin with absolute URLs
    # (app.hls.rewrite_playlist); variants and segments still load from the CDN.
    # M3U clients keep the plain redirect.
    browser_master_proxy: bool = False
    # CDN hosts that also refuse the page's own Origin. With browser_master_proxy,
    # playlists and segments on these hosts are relayed through
    # /play/<source>/<id>/relay too (and only these hosts — it isn't an open proxy).
    # An entry starting with '.' matches that domain's subdomains
    # ('.googlevideo.com' for YouTube's many segment hosts).
    browser_relay_hosts: frozenset = frozenset()
    channel_refresh_hours: int = 0   # 0 = refresh channels every run; >0 = only refresh channels after N hours
    # True when fetch_epg returns a channel's whole schedule: its earlier
    # programs are all replaced, not only those in the new time range, so an
    # event that moves leaves no copy at its old time.
    epg_replaces_channel: bool = False
    channel_miss_threshold: int = 3  # missed scrapes before is_active=False; override per scraper
    # Reset/populate per fetch_channels() with upstream IDs intentionally
    # filtered out. Reconciliation deactivates existing rows without deleting
    # user settings and excludes these IDs from the lineup-collapse guard.
    excluded_channel_ids: set[str] | frozenset[str] = frozenset()
    kept_channel_ids: frozenset = frozenset()  # set by fetch_channels(): source_channel_ids absent from this scrape's list only because the listing was incomplete; reconciliation leaves their rows untouched and doesn't count a miss
    retry_soon: bool = False  # set by fetch_channels() when a scrape succeeded on an incomplete listing: scrape again on the early-retry schedule
    pinned_channel_ids: frozenset = frozenset()  # source_channel_ids born (and kept) scrape_pinned=True — exempt from channel_miss_threshold; for channels that are expected to be intermittently absent from a scrape by design (e.g. a rotating best-effort discovery), not just resilient-by-default
    rehome_by_guide_key: bool = False  # when True, re-use existing DB rows whose guide_key matches an incoming channel whose uuid changed

    # Per-phase wall-clock limits (seconds). Overriding in a subclass replaces
    # the entire dict — set all keys you need, not just the ones you're changing.
    # epg=900 covers per-channel-per-day scrapers (Plex, TCL) even under VPN latency.
    # Set SCRAPE_EPG_TIMEOUT env var to override the epg ceiling at runtime.
    phase_timeouts: dict = {
        'init':      30,
        'bootstrap': 60,
        'channels':  120,
        'epg':       900,
    }

    # Declare config fields your scraper needs.
    # The admin UI auto-renders these — no template changes needed for new scrapers.
    # Example:
    #   config_schema = [
    #       ConfigField('username', 'Username', placeholder='email@example.com'),
    #       ConfigField('password', 'Password', field_type='password', secret=True),
    #   ]
    config_schema: list[ConfigField] = []

    def __init__(self, config: dict = None):
        # Scrapers mutate config at runtime to queue persisted tokens/caches.
        # Work on a deep copy so SQLAlchemy-backed JSON objects are not mutated
        # in-place before the caller explicitly saves pending updates.
        self.config  = copy.deepcopy(config or {})
        self._pending_config_updates: dict = {}
        # Large regenerable caches live in the source_cache table, NOT in config,
        # so Source-entity loads (incl. report joins) never deserialize them.
        # Lazily loaded on first `self.cache` access (see the property below) so the
        # play/resolve hot path doesn't pay a DB join for sources that never use a
        # cache (xumo, pluto, tubi, …) — they just never touch self.cache.
        self._cache: dict | None = None
        self._pending_cache_updates: dict = {}
        self._progress_cb = None   # optional callable(phase, done, total) set by worker
        self.session = requests.Session()
        self._configure_session(self.session)
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (compatible; FastChannels/1.0)'
        })

    def _retry_config(self) -> Retry:
        return Retry(
            total=3,
            connect=3,
            read=2,
            status=2,
            backoff_factor=1.0,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=None,
            raise_on_status=False,
        )

    def _configure_session(self, session: requests.Session) -> None:
        adapter = HTTPAdapter(max_retries=self._retry_config())
        session.mount('https://', adapter)
        session.mount('http://', adapter)

    def new_session(self, *, headers: dict | None = None, cookies: dict | None = None) -> requests.Session:
        session = requests.Session()
        self._configure_session(session)
        session.headers.update(headers or dict(self.session.headers))
        session.cookies.update(cookies or self.session.cookies.get_dict())
        return session

    def _update_config(self, key: str, value) -> None:
        """Queue a config key/value to be persisted by the worker after this run.
        Also updates self.config so the value is usable within the current run."""
        self.config[key] = value
        self._pending_config_updates[key] = value

    @property
    def cache(self) -> dict:
        """Lazily-loaded {cache_key: value} from the source_cache table for this
        scraper's source. The DB query is deferred to first access so scrapers that
        never use a cache pay nothing on the per-request play/resolve path."""
        if self._cache is None:
            self._cache = self._load_source_cache()
        return self._cache

    # Cache keys that are large and only needed on the scrape/EPG path — never on the
    # play/resolve hot path. Excluded from the eager `self.cache` load so a tune doesn't
    # deserialize them; fetch on demand via load_lazy_cache_key() where they ARE needed.
    LAZY_CACHE_KEYS: frozenset = frozenset()

    def _load_source_cache(self) -> dict:
        """Read this source's source_cache rows into a dict.

        Caches live outside Source.config so Source-entity loads never pay to
        deserialize them. Guarded: with no DB/app context (e.g. ad-hoc
        instantiation) the cache simply stays empty and the scraper re-fetches.
        Large EPG-only caches (LAZY_CACHE_KEYS) are skipped here and loaded on demand.
        """
        try:
            from app.config_store import load_source_cache_by_name
            return load_source_cache_by_name(
                self.source_name, exclude=self.LAZY_CACHE_KEYS or None) or {}
        except Exception:
            logger.debug("[%s] could not load source cache; starting empty",
                         getattr(self, 'source_name', '?'), exc_info=True)
            return {}

    def load_lazy_cache_key(self, key: str):
        """Fetch one cache key on demand (for LAZY_CACHE_KEYS excluded from the eager
        load) and merge it into self.cache. Call before reading a large EPG-only cache."""
        if key in self.cache:
            return self.cache[key]
        try:
            from app.config_store import load_source_cache_by_name
            value = load_source_cache_by_name(self.source_name, keys=[key]).get(key)
        except Exception:
            logger.debug("[%s] could not load cache key %s", self.source_name, key, exc_info=True)
            value = None
        self.cache[key] = value
        return value

    def _update_cache(self, key: str, value) -> None:
        """Queue a cache key/value to be persisted (to the source_cache table)
        by the worker/play path after this run. Also updates self.cache so the
        value is usable within the current run. Mirrors _update_config but for
        large regenerable caches that must stay out of the config blob."""
        self.cache[key] = value
        self._pending_cache_updates[key] = value

    def pre_run_setup(self) -> None:
        """Called by the worker before fetch_channels/fetch_epg.
        Override to perform auth or any setup that queues config updates
        (e.g. capturing tokens) so they can be persisted before the long scrape."""
        pass

    def audit_preflight(self) -> None:
        """Called once before a stream audit starts. Raise to skip the audit
        with a clear reason when something source-wide (e.g. sign-in) would
        make every channel fail. Default: no check."""
        pass

    @abstractmethod
    def fetch_channels(self) -> list[ChannelData]: ...

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        return []

    def resolve(self, raw_url: str) -> str:
        """Override to resolve raw stored URLs to playable URLs at request time."""
        return raw_url

    # Shown beside each channel audit_candidates() leaves out.
    audit_skip_reason: str = 'Not checked by this source\'s audit'

    def audit_candidates(self, query):
        """Override to narrow the Channel query a stream audit checks."""
        return query

    @classmethod
    def uses_provider_numbers(cls, config: dict | None) -> bool:
        """True when this source's channels should be numbered with the
        provider's own channel numbers (Channel.provider_number) in M3U
        output instead of the app-assigned tvg-chno. Override in scrapers
        that expose such a setting."""
        return False

    @classmethod
    def license_request_headers(cls, config: dict) -> dict:
        """Headers to attach when proxying a DRM license request to the license server.
        Override in scrapers that require auth on their license server."""
        return {}

    # External playback is opt-in. Listing a channel must never mint a stream.
    playback_drm: tuple[str, ...] = ()
    fairplay_certificate_url = ''
    fairplay_content_id = 'after_scheme'

    def resolve_fairplay(self, raw_url: str) -> dict | None:
        """Return a server-only session with manifest, license_url and license_headers."""
        return None

    def _set_fairplay_session(self, key, session):
        # Only write this channel. The store merges concurrent tunes and prunes
        # expired entries, including the empty marker for a rejected session.
        self.cache.setdefault('fairplay_sessions', {})[key] = session
        self._pending_cache_updates.setdefault('fairplay_sessions', {})[key] = session

    def fairplay_cached(self, key: str, mint, *, scope: str = '') -> dict | None:
        """Keep manifest and license rights together for one sign-in."""
        now = time.time()
        cached = (self.cache.get('fairplay_sessions') or {}).get(key)
        if fairplay_session_active(cached, now) and cached.get('scope') == scope:
            if cached.get('rejected'):
                raise ValueError('FairPlay license refresh temporarily unavailable')
            return cached
        data = mint()
        if not data:
            return None
        session = {'expires_at': now + 600, 'scope': scope, **data}
        self._set_fairplay_session(key, session)
        return session

    def expire_rejected_fairplay(self, raw_url: str, response) -> bool:
        """Return True if the provider rejected stale credentials and a retry can help."""
        return False

    def fairplay_license(self, spc: bytes, key_uri: str, session: dict) -> bytes:
        """Raw SPC/CKC exchange. Providers needing the SKD URI or wrapping override this."""
        response = requests.post(session['license_url'], data=spc, timeout=20, allow_redirects=False,
                                 headers={'Content-Type': 'application/octet-stream',
                                          **(session.get('license_headers') or {})})
        response.raise_for_status()
        ckc = response.content
        mime = response.headers.get('Content-Type', '').lower()
        if (response.status_code != 200 or not ckc.strip() or mime.startswith('text/')
                or 'json' in mime or 'xml' in mime or ckc.lstrip().startswith((b'{', b'[', b'<'))):
            raise ValueError('FairPlay license refused')
        return ckc

    @classmethod
    def get_license_url(cls, config: dict, channel_id: str | None = None) -> str | None:
        """Returns the full license server URL (with any config-dependent query params).
        Override in scrapers that need dynamic or per-channel license URLs."""
        return cls.license_url

    @classmethod
    def process_license_response(cls, response_bytes: bytes) -> bytes:
        """Transform the raw license server response before returning it to the client.
        Override in scrapers whose license server returns a non-standard format (e.g. JSON)."""
        return response_bytes

    @classmethod
    def is_license_error_response(cls, response_bytes: bytes) -> bool:
        """Detect a license server that reports failure with a 2xx HTTP status (e.g. an
        error envelope in the response body instead of a real 4xx/5xx). Returning True
        here makes the license proxy report a clean 502 to the client instead of handing
        the CDM a body it can't parse — which otherwise surfaces as a confusing
        DRM.LICENSE_RESPONSE_REJECTED error instead of an obvious network failure.
        Override in scrapers whose license server has this quirk."""
        return False

    @classmethod
    def get_kodi_props(cls, base_url: str) -> dict[str, str]:
        """Returns #KODIPROP key/value pairs for M3U output.
        If the scraper has a license_url, injects the proxy license_key automatically."""
        props = dict(cls.kodi_props)
        if cls.license_url and 'inputstream.adaptive.license_key' not in props:
            props['inputstream.adaptive.license_key'] = (
                f'{base_url}/play/{cls.source_name}/license||R{{SSM}}|'
            )
        return props

    @classmethod
    def get_kodi_props_for_channel(cls, base_url: str, source_channel_id: str) -> dict[str, str] | None:
        """Per-channel Kodi props override. Return None to use class-level get_kodi_props."""
        return None

    @classmethod
    def community_map_keys(cls, channel) -> list[str]:
        """Candidate community gracenote_map.csv lookup keys for an existing DB Channel row,
        in the same priority order the scraper's own resolve_gracenote() call uses at scrape
        time. Defaults to [source_channel_id], which is correct for most scrapers.

        Override when the scraper looks the CSV up by something else (a call sign, brand, or
        slugified name derived from live scrape data) — otherwise admin UI features that browse
        or bulk-apply the community map (app/routes/api_gracenote.py) will silently find no match for
        this source even though scrape-time auto-assignment works fine."""
        key = getattr(channel, 'source_channel_id', None)
        return [key] if key else []

    @classmethod
    def prepare_license_request(
        cls, challenge: bytes, config: dict, channel_id: str | None = None, **kwargs
    ) -> tuple[bytes, dict]:
        """Returns (body, headers) for a license request.
        Override in scrapers that need auth headers or challenge body transforms."""
        return challenge, cls.license_request_headers(config)

    def run(self) -> tuple[list[ChannelData], list[ProgramData]]:
        channels = self.fetch_channels()
        programs = self.fetch_epg(channels)
        return channels, programs

    def get(self, url: str, **kwargs) -> Optional[requests.Response]:
        try:
            r = self.session.get(url, timeout=30, **kwargs)
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            if is_transient_network_error(e):
                logger.warning(f'[{self.source_name}] transient GET failure for {url}: {e}')
            else:
                logger.error(f'[{self.source_name}] GET {url} failed: {e}')
            return None
