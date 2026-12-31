"""TVS Television Network's free channels (watchyour.tv): old TV shows, films
and music.

The site needs no account and plays fixed HLS URLs, one quality each
(288p to 720p). It lists 39 channels; these are the ones whose guide names the
shows. Checked 2026-12-31. Pinball needs site headers for its HLS key.
Left out: Variety and Consumer Direct (infomercials), and 21
channels whose listings are empty or "teleup-event_..." placeholders.

Guide: guide.php, every channel's current Eastern day in UTC, midnight to
midnight, with no way to ask for the next one. Hours after that get blocks
named after the channel, which the next day's listings replace. Titles are the
operator's file names, so episode numbers and leftovers such as "-encoded2" are
taken out, and the song clips and promos between shows are folded into the show
before them.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta

from ..base import ProgramData
from ._common import UA, UTC, Network, NetChannel, clean, logger, program

_SITE = 'https://www.watchyour.tv/'
_STREAM = 'https://rpn.bozztv.com/gusa/gusa-{}/index.m3u8'
_LOGO = _SITE + 'epg/channellogos/{}.png'

# site id: (name, stream slug, logo, category, description)
_CHANNELS = {
    '837': ('TVS Pinball Network', 'TVSCartoonNetwork', 'tvs-cartoon-network', 'Kids',
            'Classic animated cartoons.'),
    '820': ('TVS Classic Movies', 'tvsclassicmovies', 'tvs-classic-movies', 'Movies',
            'Hollywood films, mostly from the 1950s to the 1970s.'),
    '819': ('TVS Drive In Movie', 'tvsdriveinmovie', 'tvs-drive-in-movie', 'Movies',
            'Drive-in horror, science fiction and action films.'),
    '842': ('TVS Film Noir Network', 'TVSFilmNoir', 'tvs-film-noir-network', 'Movies',
            'Crime films and film noir of the 1940s and 1950s.'),
    '822': ('TVS Nostalgia Movie Network', 'tvsNostalgiaMovies', 'tvs-nostalgia-movies', 'Movies',
            'Films of the 1930s to the 1950s.'),
    '821': ('TVS Western Movie', 'tvswesternmovies', 'tvs-western-movie', 'Westerns',
            'Western films and series, currently Cimarron Strip.'),
    '799': ('TVS Main Street', 'tvsmainst', 'tvs-main-street', 'Westerns',
            'Early TV westerns: Annie Oakley, Kit Carson, Cowboy G-Men, Jim Bowie and more.'),
    '843': ('TVS Cipher Network', 'tvsmystery', 'tvs-mystery-network', 'Classic TV',
            'Mystery and suspense series such as Suspense, One Step Beyond and Sherlock Holmes.'),
    '844': ('TVS Front Page Detective', 'tvsfrontpagedetective', 'tvs-front-page-detective-', 'Classic TV',
            'Detective and police series and TV movies.'),
    '797': ('TVS Nostalgia', 'nostalgia', 'tvs-nostalgia', 'Classic TV',
            'Comedy and variety of the 1950s and 1960s.'),
    '849': ('TVS Vintage Network', 'tvsvintage', 'tvs-vintage-network', 'Classic TV',
            'Television from its first years: live variety, drama and talk.'),
    '817': ('TVS Light Network', 'TVSFamilyChannel', 'tvs-family-channel', 'Classic TV',
            'Family films and series.'),
    '818': ('TVS Tel Ra Network', 'tvstn', 'tvs-television-network', 'Classic TV',
            'A mix of 1960s to 1980s series, boxing and wrestling.'),
    '845': ('TVS Opus Network', 'tvsmusic', 'tvs-music-network', 'Music',
            'Music and variety shows of the 1950s to the 1970s.'),
    '795': ('TVS Tavern TV', 'tavern', 'tvs-tavern-tv', 'Sports',
            'Vintage boxing, bowling, roller derby and skating.'),
    '841': ('TVS Today Home Entertainment Network', 'TVSTodayHomeEntertainment',
            'tvs-today-home-entertainment-network', 'Lifestyle', 'Mari, a cooking and talk show, on repeat.'),
}
_PINBALL = _STREAM.format(_CHANNELS['837'][1])
_FILM_CHANNELS = {'820', '819', '842', '822'}
# Mostly series, but a long entry with a year is a film.
_MIXED_CHANNELS = {'817', '844'}

_CLIP = timedelta(minutes=6)       # shorter entries are song clips and promos
_CLIP_RUN = timedelta(minutes=15)  # the most of them one show absorbs
_AHEAD = timedelta(hours=36)

_LEFTOVERS_RE = re.compile(r'(?:\s*\(\d\))?(?:\s+copy)?-encoded\d*$|\s*\(8\d\d\)\s*\d{3}-\d{4}$', re.I)
_YEAR_RE = re.compile(r'\s*\((?:19|20)\d\d\)$')
_EPISODE_RE = re.compile(r'^(.+?)[\s-]+(?:S(\d{1,2})E|(\d{1,2})x)(\d{1,3})r?\b[\s-]*(.*)$', re.I)
_EP_RE = re.compile(r'^(.+?)[\s-]+Ep (\d+)\b[\s-]*(.*)$')
_FILE_NUMBER_RE = re.compile(r'(?<=[a-z.])\s*\d{1,2}$', re.I)
_FILE_NAMES = {
    'bowling': 'Bowling', 'skating': 'Roller Skating', 'bombers rollerskate': 'Bombers Roller Derby', 'womenroller': "Women's Roller Derby",
    'rollerderby': 'Roller Derby', 'lucile ball comedy hour': 'Lucille Ball Comedy Hour',
    'cowboy g men': 'Cowboy G-Men',
}


class TVS(Network):
    key = 'tvs'
    name = 'TVS Television Network'

    proxied = True

    def proxies(self, url):
        return url == _PINBALL

    def proxy_allows(self, url):
        return url == _PINBALL or bool(re.fullmatch(
            re.escape(_PINBALL.removesuffix('index.m3u8')) +
            r'tracks-v1a1/mono\.m3u8\?nimblesessionid=[0-9]+', url))

    def proxy_headers(self):
        return {'Origin': _SITE.rstrip('/'), 'Referer': _SITE}

    def channels(self, s):
        return [NetChannel(cid, name, _STREAM.format(slug), logo=_LOGO.format(logo), category=category,
                           description=description)
                for cid, (name, slug, logo, category, description) in _CHANNELS.items()]

    def programs(self, s, channels):
        r = s.get(_SITE + 'guide.php', headers={'User-Agent': UA})
        if r is None or not r.ok:
            return None
        listed = {str(c.get('id')): c.get('shows') or [] for c in r.json()}
        now = datetime.now(UTC)
        out: list[ProgramData] = []
        for ch in channels:
            rows = _fold_clips(_timed(listed.get(ch.id) or []), ch.name)
            if not rows or rows[-1][1] <= now:
                logger.warning('[free_networks] TVS: no current guide for %s, keeping the stored one', ch.name)
                continue
            out += [p for start, end, title in rows
                    if (p := program(ch.id, start=start, end=end, **_describe(ch.id, title, end - start)))]
            t = rows[-1][1]
            while t < now + _AHEAD:
                end = t.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
                out.append(program(ch.id, ch.name, t, end))
                t = end
        return out or None


def _timed(shows: list[dict]) -> list[tuple[datetime, datetime, str]]:
    out = []
    for show in shows:
        try:
            start, end = (datetime.fromisoformat(f"{show[k + '_day']}T{show[k]}").replace(tzinfo=UTC)
                          for k in ('start', 'end'))
        except (KeyError, ValueError):
            continue
        title = clean(show.get('name'))
        if title and end > start and not title.startswith('teleup-event'):
            out.append((start, end, title))
    return sorted(out)


def _fold_clips(rows, channel_name: str) -> list[tuple[datetime, datetime, str]]:
    """The shows, each running on over the clips after it. A longer run of
    clips, or one with no show before it, is a block of its own."""
    merged = []   # [start, end, title or None for clips]
    for start, end, title in rows:
        if end - start < _CLIP:
            title = None
        if title is None and merged and merged[-1][2] is None and merged[-1][1] == start:
            merged[-1][1] = end
        else:
            merged.append([start, end, title])
    out = []
    for start, end, title in merged:
        if title is None and out and out[-1][1] == start and end - start <= _CLIP_RUN:
            out[-1] = (out[-1][0], end, out[-1][2])
        elif title is None and end - start < timedelta(minutes=1):
            continue   # the logo that opens the day
        else:
            out.append((start, end, title or channel_name))
    return out


def _describe(channel_id: str, name: str, length: timedelta) -> dict:
    """title, episode and film fields from one of their file names."""
    name = _LEFTOVERS_RE.sub('', name).strip()
    film = channel_id in _FILM_CHANNELS or (
        channel_id in _MIXED_CHANNELS and length >= timedelta(hours=1) and bool(_YEAR_RE.search(name)))
    if film:
        return {'title': _YEAR_RE.sub('', name), 'program_type': 'movie', 'category': 'Movies',
                'description': f'{y.group().strip(" ()")} film.' if (y := _YEAR_RE.search(name)) else None}
    season = episode = None
    if m := _EPISODE_RE.match(name):
        name, season, episode, subtitle = m[1], int(m[2] or m[3]), int(m[4]), m[5]
    elif m := _EP_RE.match(name):
        name, subtitle = m[1], m[3]
    else:
        name, _, subtitle = name.partition(' - ')
    if not re.search(r'\b(?:Part|Pt)\s*\d+$', name):
        name = _FILE_NUMBER_RE.sub('', name)
    name = _FILE_NAMES.get(name.lower(), name)
    return {'title': name[0].upper() + name[1:] if name else name, 'episode_title': subtitle or None,
            'season': season, 'episode': episode}
