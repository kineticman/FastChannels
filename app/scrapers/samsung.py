# app/scrapers/samsung.py
#
# Samsung TV Plus scraper for FastChannels
#
# Channel metadata and EPG are sourced from Matt Huisman's public mirror:
#   https://github.com/matthuisman/samsung-tvplus-for-channels
#   https://i.mjh.nz/SamsungTVPlus/
#
# All credit for the data aggregation, channel/EPG mirroring, and stream URL
# resolution (jmp2.uk) goes to Matt Huisman (@matthuisman).  We are simply
# consuming his publicly available endpoints — please support his work.
#
#   Channels: https://i.mjh.nz/SamsungTVPlus/.channels.json.gz
#   EPG:      https://i.mjh.nz/SamsungTVPlus/{region}.xml.gz
#
# Stream URLs: https://jmp2.uk/stvp-{channel_id}
#   These redirect through Samsung's SIS CDN to Google DAI or Akamai HLS streams.
#   resolve() follows the jmp2.uk redirect server-side so the play route can issue
#   a single-hop redirect to the final CDN URL (which has Access-Control-Allow-Origin: *),
#   avoiding a multi-hop cross-origin chain in the browser.
#
# No auth required. Data refreshes ~hourly upstream; we scrape every 6 hours.

from __future__ import annotations

import gzip
import io
import json
import logging
import re
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from xml.etree import ElementTree as ET

from .base import BaseScraper, ChannelData, ConfigField, ProgramData, infer_language_from_metadata
from .category_utils import infer_category_from_name

logger = logging.getLogger(__name__)

_CHANNELS_URL = 'https://i.mjh.nz/SamsungTVPlus/.channels.json.gz'
_EPG_URL      = 'https://i.mjh.nz/SamsungTVPlus/{region}.xml.gz'
_STREAM_URL   = 'https://jmp2.uk/stvp-{id}'
REGION_LABELS = {
    'us': 'United States',
    'ca': 'Canada',
    'gb': 'United Kingdom',
    'de': 'Germany',
    'fr': 'France',
    'es': 'Spain',
    'it': 'Italy',
    'kr': 'South Korea',
    'in': 'India',
    'at': 'Austria',
    'ch': 'Switzerland',
    'au': 'Australia',
    'nz': 'New Zealand',
    'ie': 'Ireland',
    'be': 'Belgium',
    'nl': 'Netherlands',
    'lu': 'Luxembourg',
    'dk': 'Denmark',
    'fi': 'Finland',
    'no': 'Norway',
    'se': 'Sweden',
    'pt': 'Portugal',
    'br': 'Brazil',
    'mx': 'Mexico',
    'ph': 'Philippines',
    'sg': 'Singapore',
    'th': 'Thailand',
    'ae': 'United Arab Emirates',
    'eg': 'Egypt',
    'sa': 'Saudi Arabia',
}
ALLOWED_REGIONS = tuple(REGION_LABELS)

# Regions whose lineup is almost all one non-English language. Elsewhere the
# language comes from the channel's name and group.
_REGION_LANGUAGE = {
    'mx': 'es',
    'br': 'pt',
}

# Upstream sends this number for a channel it has no real number for.
_NO_NUMBER = 99999

# What each channel had before the mirror moved to Samsung's TV API (2026-12-28,
# #138):
#   groups        old genre -> channel ids. Always used for these channels: the
#                 new genres are broader and drop "Latino", "Ambiance" and
#                 others, which decide category and Spanish detection.
#   descriptions  } channel id -> value, used only where upstream has none. The
#   logos         } new data has no descriptions and lacks many logos.
_KNOWN_PATH = Path(__file__).resolve().parent.parent / 'data' / 'samsung_channels.json'

# Upstream genre (lowercased) -> our category, for the ones category_utils does
# not know. Kept here because several are too vague to apply to every source.
_GROUP_CATEGORIES = {
    alias: category
    for category, aliases in {
        'Action & Adventure': ('adventure', 'acción'),
        'Ambiance':      ('relax',),
        'Anime':         ('animación', 'animação'),
        'Automotive':    ('auto',),
        'Comedy':        ('comédia', 'comédies', 'commedia', 'komedi', 'komedia', 'komedie', 'komödien',
                          'sitcom'),
        'Documentary':   ('biography', 'docudrama', 'documental', 'documentário', 'documentários',
                          'dokumentarer', 'dokumentarfilm', 'dokumentteja', 'dokumentärer', 'dokus',
                          'education', 'educational', '다큐멘터리'),
        'Drama':         ('draama', 'historical drama', 'medical', 'romance', 'romantico', 'romantik',
                          'soap', 'séries tv/ drames'),
        'Entertainment': ('anthology', 'art', 'community', 'dance', 'entretenimento', 'interview', 'lgbt',
                          'talk', 'underholdning', 'underhållning', 'variety', 'viihde'),
        'Food':          ('cocina', 'gastronomie', 'koch-shows', 'madlaving', 'matlaging', 'matlagning',
                          'ruoanlaitto'),
        'Gaming':        ('esports', 'game'),
        'History':       ('geschichte',),
        'Home & DIY':    ('hobbies',),
        'Kids':          ('animated', 'barneprogram', 'barnprogram', 'børneprogram', 'cartoni animati',
                          'cartoons/puppets', 'infantil', 'kinder', 'kinderen', 'lapset', 'tegnefilm'),
        'Lifestyle':     ('fashion', 'health'),
        'Movies':        ('filmer',),
        'Music':         ('concert', 'music & ambient', 'musica e ambient', 'musiikki', 'musik & ambient',
                          'musikk', 'musique et ambiance', 'muziek', 'música & ambiente'),
        'Nature':        ('animals',),
        'News':          ('debate', 'financial', 'nachrichten', 'nieuws', 'notizie', 'notícias', 'nyheder',
                          'nyheter', 'politics', 'uutiset', '시사'),
        'Reality TV':    ('law', 'reality show', 'reality-tv', 'tosi-tv', 'téléréalité'),
        'Sci-Fi':        ('fantaisie/fantastique', 'fantascienza', 'fantasy', 'fantasía',
                          'science fiction (sy-fy)'),
        'Sports':        ('baseball', 'basketball', 'billiards', 'boxing', 'cricket', 'deportes', 'desporto',
                          'esportes', 'football', 'golf', 'hockey', 'motorsports', 'rugby', 'soccer',
                          'surfing', 'tennis', 'urheilu'),
        'Travel':        ('sur le voyage', 'viaggi', 'viajar'),
        'True Crime':    ('giallo', 'krim', 'krimi', 'kriminal', 'misdaad', 'policier', 'suspense'),
    }.items()
    for alias in aliases
}

# XMLTV datetime format used by this EPG source
_XMLTV_TS_FMT = '%Y%m%d%H%M%S %z'
_ONSCREEN_EPISODE_RE = re.compile(r'^S(?P<season>\d+)E(?P<episode>\d+)$', re.IGNORECASE)


@lru_cache(maxsize=1)
def _known() -> dict[str, dict[str, str]]:
    """Channel id -> value maps from before the TV API change."""
    try:
        data = json.loads(_KNOWN_PATH.read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        logger.warning('[samsung] could not read %s: %s', _KNOWN_PATH.name, exc)
        data = {}
    return {
        'groups': {ch_id: group for group, ids in data.get('groups', {}).items() for ch_id in ids},
        'descriptions': data.get('descriptions', {}),
        'logos': data.get('logos', {}),
    }


def _channel_group(ch_id: str, name: str, upstream: str | None) -> str:
    group = _known()['groups'].get(ch_id) or (upstream or '').strip()
    # "TV Plus" is Samsung's own placeholder, not a genre: go by the name.
    if not group or group.lower() == 'tv plus':
        return infer_category_from_name(name) or 'Entertainment'
    return _GROUP_CATEGORIES.get(group.lower(), group)


def _parse_xmltv_ts(ts: str) -> datetime | None:
    try:
        return datetime.strptime(ts.strip(), _XMLTV_TS_FMT)
    except (ValueError, TypeError):
        return None


def _parse_onscreen_episode_num(prog: ET.Element) -> tuple[int | None, int | None]:
    for epnum in prog.findall('episode-num'):
        if (epnum.get('system') or '').lower() != 'onscreen':
            continue
        text = (epnum.text or '').strip()
        match = _ONSCREEN_EPISODE_RE.match(text)
        if not match:
            continue
        try:
            return int(match.group('season')), int(match.group('episode'))
        except (TypeError, ValueError):
            return None, None
    return None, None


class SamsungScraper(BaseScraper):
    source_name           = 'samsung'
    added_in = '1.9.0'
    display_name          = 'Samsung TV Plus'
    scrape_interval       = 360   # 6 hours — upstream data refreshes ~hourly
    stream_audit_enabled  = True

    config_schema = [
        ConfigField(
            'region',
            'Region',
            field_type='select',
            required=False,
            default='us',
            multiple=True,
            help_text='Choose one or more Samsung regions. Channels and EPG from the selected regions are merged into one source.',
            options=[{'value': code, 'label': REGION_LABELS.get(code, code.upper())} for code in ALLOWED_REGIONS],
        ),
    ]

    # ── helpers ────────────────────────────────────────────────────────────────

    def _regions(self) -> list[str]:
        """Return a list of normalised region codes from config (supports comma/pipe/space separators)."""
        raw = self.config.get('region') or 'us'
        codes = []
        for code in re.split(r'[,|/\s]+', raw):
            code = code.strip().lower()
            if code in ALLOWED_REGIONS and code not in codes:
                codes.append(code)
        return codes or ['us']

    def _fetch_gz_json(self, url: str) -> dict:
        r = self.session.get(url, timeout=30, headers={'User-Agent': 'okhttp/4.12.0'})
        r.raise_for_status()
        with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as gz:
            return json.load(gz)

    def _fetch_gz_xml(self, url: str) -> ET.Element:
        r = self.session.get(url, timeout=30, headers={'User-Agent': 'okhttp/4.12.0'})
        r.raise_for_status()
        with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as gz:
            return ET.parse(gz).getroot()

    # ── resolve ────────────────────────────────────────────────────────────────

    def resolve(self, raw_url: str) -> str:
        """
        Follow the jmp2.uk short-URL redirect chain server-side and return the
        final CDN URL.  This lets the play route issue a single-hop redirect to
        a CDN that already returns Access-Control-Allow-Origin: *, instead of
        sending the browser through multiple cross-origin hops (jmp2.uk →
        sis-global.prod.samsungtv.plus → akamaized.net) which can trigger CORS
        failures in hls.js.
        """
        try:
            # SIS CDN (intermediate hop) rejects HEAD → use GET with stream=True
            # so we follow all redirects and get the final URL without reading the body.
            r = self.session.get(
                raw_url,
                allow_redirects=True,
                timeout=8,
                stream=True,
                headers={'User-Agent': 'okhttp/4.12.0'},
            )
            r.close()
            final_url = r.url
            if final_url and final_url != raw_url:
                logger.debug('[samsung] resolved %s → %s', raw_url, final_url[:80])
                return final_url
        except Exception as e:
            logger.debug('[samsung] resolve follow-redirect failed (%s), using raw URL', e)
        return raw_url

    # ── fetch_channels ─────────────────────────────────────────────────────────

    def fetch_channels(self) -> list[ChannelData]:
        regions = self._regions()
        logger.debug('[samsung] fetching channel list for regions=%s', regions)

        data = self._fetch_gz_json(_CHANNELS_URL)
        all_regions = data.get('regions', {})

        channels: list[ChannelData] = []
        seen_ids: set[str] = set()

        for region in regions:
            region_data = all_regions.get(region)
            if not region_data:
                logger.warning('[samsung] region %r not found; available: %s',
                               region, list(all_regions.keys()))
                continue

            channels_raw = region_data.get('channels', {})
            region_count = 0

            for ch_id, ch in channels_raw.items():
                if ch_id in seen_ids:
                    continue
                # Skip DRM/licensed channels — they won't play without the license
                if ch.get('license_url'):
                    continue

                seen_ids.add(ch_id)
                name     = ch.get('name') or ch_id
                logo     = ch.get('logo') or _known()['logos'].get(ch_id)
                group    = _channel_group(ch_id, name, ch.get('group'))
                chno     = ch.get('chno')
                language = infer_language_from_metadata(
                    name, group, default=_REGION_LANGUAGE.get(region, 'en'))

                description = (ch.get('description') or '').strip() or _known()['descriptions'].get(ch_id)

                channels.append(ChannelData(
                    source_channel_id = ch_id,
                    name              = name,
                    stream_url        = _STREAM_URL.format(id=ch_id),
                    logo_url          = logo,
                    category          = group,
                    language          = language,
                    country           = region.upper(),
                    stream_type       = 'hls',
                    number            = int(chno) if chno and int(chno) != _NO_NUMBER else None,
                    description       = description,
                ))
                region_count += 1

            logger.debug('[samsung] %d channels fetched (region=%s)', region_count, region)

        logger.debug('[samsung] %d total channels across %d region(s)', len(channels), len(regions))
        return channels

    # ── fetch_epg ──────────────────────────────────────────────────────────────

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        regions = self._regions()
        known_ids = {ch.source_channel_id for ch in channels}

        logger.debug('[samsung] fetching EPG for regions=%s (%d channels)', regions, len(known_ids))

        programs: list[ProgramData] = []

        for region in regions:
            try:
                root = self._fetch_gz_xml(_EPG_URL.format(region=region))
            except Exception as exc:
                logger.warning('[samsung] EPG fetch failed for region=%s: %s', region, exc)
                continue

            region_count = 0
            for prog in root.iter('programme'):
                ch_id = prog.get('channel', '')
                if ch_id not in known_ids:
                    continue

                start = _parse_xmltv_ts(prog.get('start', ''))
                stop  = _parse_xmltv_ts(prog.get('stop', ''))
                if not start or not stop:
                    continue

                title     = (prog.findtext('title') or '').strip() or 'Unknown'
                desc      = (prog.findtext('desc') or '').strip() or None
                rating    = (prog.findtext('rating/value') or '').strip() or None
                episode_title = (prog.findtext('sub-title') or '').strip() or None
                season, episode = _parse_onscreen_episode_num(prog)
                icon_el   = prog.find('icon')
                poster    = icon_el.get('src') if icon_el is not None else None
                cats      = [c.text.strip() for c in prog.findall('category') if c.text and c.text.strip()]
                category  = ';'.join(cats) if cats else None

                programs.append(ProgramData(
                    source_channel_id = ch_id,
                    title             = title,
                    start_time        = start,
                    end_time          = stop,
                    description       = desc,
                    poster_url        = poster,
                    rating            = rating,
                    episode_title     = episode_title,
                    season            = season,
                    episode           = episode,
                    category          = category,
                ))
                region_count += 1

            logger.debug('[samsung] %d programs parsed (region=%s)', region_count, region)

        logger.debug('[samsung] %d total programs across %d region(s)', len(programs), len(regions))
        return programs
