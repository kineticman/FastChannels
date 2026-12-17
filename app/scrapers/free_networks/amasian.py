"""Amasian (amasian.tv): free Asian-entertainment FAST lineup run by ODK Media
(OnDemandKorea). Korean, Chinese, Japanese, Vietnamese, Indian and global news
channels, no login. Scoped 2026-12-11 from a HAR of the site.

The site's player talks to odkmedia.io, which answers GETs with a
`service-name: amasian` header and nothing else:

- /odx/api/v4/category-channels/ is the whole lineup (41 channels, listed once
  per category it belongs to): id, slug, title, description, logo, and a
  stream_url.
- /odx/api/v4/channels/epgs/?channel_ids=[..]&column_size=N&start_time=ISO is
  the guide: titles, descriptions, thumbnails, start and end. Several ids per
  request.

stream_url is the playlist with the web player's ad and device parameters
stuffed on (and an unfilled [PALN] nonce). Amagi playlists play clear without
any of it, so they are stored bare. The vimai ones come in two kinds: an SSAI
session (ssai-us.vimai.io/v1/ssai_session.m3u8) whose `u=` parameter is the
origin playlist, which plays on its own, so that origin is stored; and a plain
fast.vimai.io playout URL. Wurl streams keep their `ads.wurl_*` identifiers,
which the playlist path alone doesn't carry.
"""
from __future__ import annotations

import logging
import re
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

from ..base import infer_language
from ._common import UA, Network, NetChannel, parse_iso, program

logger = logging.getLogger(__name__)

_API = 'https://odkmedia.io/odx/api/v4'
_GUIDE_BATCH = 5    # channels per guide request
# Programmes asked per channel. The API takes any size; short-programme channels
# (China En Vivo) need ~300 to reach three days out, and the longest guides
# top out around a week.
_GUIDE_ROWS = 300

# Site category -> country of the channels in it.
_COUNTRY = {'korea': 'KR', 'china': 'CN', 'japan': 'JP', 'vietnam': 'VN'}
_LANGUAGES = {'en', 'es', 'ko', 'vi', 'zh', 'ja', 'hi'}

# Name patterns first (first match wins), then the site's category slugs.
_CATEGORY_BY_NAME = [
    (re.compile(r'en vivo', re.I), 'Latino'),
    (re.compile(r'anime', re.I), 'Anime'),
    (re.compile(r'game|black desert|gaming', re.I), 'Gaming'),
    (re.compile(r'\bmusic\b|saga', re.I), 'Music'),
    (re.compile(r'\bfood|oishii|cooking', re.I), 'Food'),
    (re.compile(r'travel', re.I), 'Travel'),
    (re.compile(r'history|warfare', re.I), 'History'),
    (re.compile(r'discovery|magellan|wildest', re.I), 'Documentary'),
    (re.compile(r'news|ndtv|india today|usa today|ytn|aap ki adalat|globalbiz|business', re.I), 'News'),
    (re.compile(r'movies?\b|cinema|bollywood|blockbuster', re.I), 'Movies'),
    (re.compile(r'sports?|fuel tv|kung.?fu', re.I), 'Sports'),
    (re.compile(r'drama|romcom|dynasty|wedding|short|detectives', re.I), 'Drama'),
]
_CATEGORY_BY_GROUP = [
    ('global-news-and-business', 'News'),
    ('sports', 'Sports'),
    ('anime-and-gaming', 'Anime'),
    ('blockbusters-and-dramas', 'Drama'),
    ('life-and-culture', 'Lifestyle'),
]


def _clean_stream(url: str) -> str:
    """The playlist without the web player's per-session parameters."""
    parts = urlsplit(url)
    query = parse_qs(parts.query)
    if 'ssai_session' in parts.path and query.get('u'):
        return query['u'][0]
    if 'wurl.com' in (parts.hostname or ''):
        keep = [(k, v[0]) for k, v in query.items() if k in ('ads.wurl_channel', 'ads.wurl_name')]
        return urlunsplit(parts._replace(query=urlencode(keep)))
    return urlunsplit(parts._replace(query=''))


def _category(name: str, groups: list[str]) -> str:
    for pattern, category in _CATEGORY_BY_NAME:
        if pattern.search(name):
            return category
    for group, category in _CATEGORY_BY_GROUP:
        if group in groups:
            return category
    return 'Entertainment'


class Amasian(Network):
    key = 'amasian'
    name = 'Amasian'

    def _headers(self) -> dict:
        return {'service-name': 'amasian', 'Origin': 'https://amasian.tv', 'Referer': 'https://amasian.tv/',
                'User-Agent': UA}

    def _lineup(self, s) -> dict[int, dict]:
        """Channel id -> channel row, with the site categories it appears under."""
        def fetch():
            r = s.get(f'{_API}/category-channels/', headers=self._headers())
            groups = ((r.json() if r is not None else {}) or {}).get('result') or []
            seen: dict[int, dict] = {}
            for group in groups:
                for ch in group.get('channels') or []:
                    if not ch.get('id'):
                        continue
                    row = seen.setdefault(ch['id'], {**ch, '_groups': []})
                    row['_groups'].append(group.get('slug') or '')
            return seen
        return s.memo(('amasian', 'lineup'), fetch)

    def channels(self, s):
        out = []
        for cid, row in sorted(self._lineup(s).items(), key=lambda kv: kv[1].get('number') or 0):
            url = row.get('stream_url')
            name = (row.get('title') or '').strip()
            if not url or not name:
                continue
            groups = row['_groups']
            lang = (parse_qs(urlsplit(url).query).get('content_language') or [''])[0].lower()
            description = (row.get('description') or '').strip() or None
            out.append(NetChannel(
                str(cid), name, _clean_stream(url),
                logo=(row.get('images') or {}).get('logo'),
                category=_category(name, groups),
                language=lang if lang in _LANGUAGES else infer_language(name, description),
                country=next((_COUNTRY[g] for g in groups if g in _COUNTRY), 'US'),
                description=description,
            ))
        return out

    def programs(self, s, channels):
        ids = [ch.id for ch in channels if ch.id.isdigit()]
        out = []
        for i in range(0, len(ids), _GUIDE_BATCH):
            batch = ids[i:i + _GUIDE_BATCH]
            r = s.get(f'{_API}/channels/epgs/', headers=self._headers(),
                      params={'column': 0, 'channel_ids': '[' + ','.join(batch) + ']',
                              'column_size': _GUIDE_ROWS})
            body = (r.json() if r is not None else {}) or {}
            for row in (body.get('result') or {}).get('results') or []:
                cid = str(row.get('id'))
                seen = set()
                for e in row.get('epgs') or []:
                    if e.get('disabled_at') or e.get('id') in seen:
                        continue
                    seen.add(e.get('id'))
                    p = program(cid, e.get('title'), parse_iso(e.get('start_time')), parse_iso(e.get('end_time')),
                                description=e.get('description'), poster_url=e.get('thumbnail') or None)
                    if p:
                        out.append(p)
        return out
