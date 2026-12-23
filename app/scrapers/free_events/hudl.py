"""College and high-school conferences that stream on Hudl TV ("Powered by
Hudl TV" sites, formerly BlueFrame), one Free Events network per conference.
Each starts unticked: there are dozens, with hundreds of games a week in
season, so the user picks the ones they follow.

Each conference site is a BlueFrame portal whose config
(apps.blueframetech.com/api/v1/bft/<slug>/config.json) lists its Hudl vCloud
site ids. vcloud.hudl.com/api/viewer/broadcast takes a comma-separated
site_id with after/before (epoch) and viewer_status=3 (upcoming or
streaming), so one request covers every ticked conference. Each broadcast
says require_login: "no" is free with no sign-in, "ppv" is paid (checked
2026-12-21: LEC and SIAC all "no", GLVC all "ppv", Cascade mixed per
school). Only "no" is carried. access_pass_ids is set on some free games
too, so it is not the test.

Playback is the broadcast's VMAP, as for NSN (hudl_vcloud.live_url).
Conference list from the request sheet on #101 (2026-12-21); left out: TAPPS
(domain parked), CAF Media (429 to scripts), single-school pages.
"""
from __future__ import annotations

import logging
import re
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from ...sports import _ALIASES as _SPORT_ALIASES, _CANONICAL_SPORTS
from .. import hudl_vcloud
from ..nsn import is_high_school, league_for, school_name, sport_and_gender
from ._common import Event, EventNetwork, EventNotUp

logger = logging.getLogger(__name__)

_CONFIG = 'https://apps.blueframetech.com/api/v1/bft/{}/config.json'
SITES_CACHE_KEY = 'free_events_hudl_sites'   # {slug: [fetched epoch, [site ids]]}
_SITES_TTL = 7 * 86400
_LOOKAHEAD = timedelta(hours=48)
_LOOKBEHIND = timedelta(hours=6)      # games that started earlier and are still on
_IDS_PER_REQUEST = 500              # all 34 conferences are ~460 ids, a ~3.4 KB URL: one request
_PER_PAGE = 100
_MAX_PAGES = 10
_CONFIG_WORKERS = 6                   # parallel portal-config reads
_REQUEST_GAP = 1.0                    # seconds between Hudl requests in one scrape
_DEFAULT_HOURS = 2.5
_SPORT_HOURS = {'Basketball': 2.25, 'Hockey': 2.75, 'Football': 3.25, 'Volleyball': 2.0,
                'Soccer': 2.25, 'Lacrosse': 2.5, 'Baseball': 3.0, 'Softball': 2.5,
                'Field Hockey': 2.0, 'Wrestling': 3.0}
_LIVE_EXTENSION = timedelta(minutes=45)
_BATCH_ATTR = '_hudl_batch'           # (monotonic, result) on the scraper instance
_BATCH_TTL = 600                      # one scrape; never reused by the next


class Conference(EventNetwork):
    default_on = False
    # Fetched every scrape while a game is live or near (most evenings in
    # season); otherwise every 2 hours. One request covers all conferences.
    refresh_minutes = 120

    def __init__(self, slug: str, short: str, full: str, assoc: str | None = 'NCAA',
                 league: str | None = None):
        self.slug, self.short, self.full = slug, short, full
        self.key = f'hudl_{slug.lower()}'
        self.name = f'Hudl: {short}'
        self.description = f'{full} games on Hudl TV'
        # assoc: the college association ("NCAA", "NAIA", "USCAA") used in
        # league names, None for high-school networks; league: a fixed league
        # for non-school leagues.
        self.assoc, self.fixed_league = assoc, league
        self.label, self.title = short, full
        self.group = ('Hudl: summer baseball' if league else
                      'Hudl: high schools' if assoc is None else
                      'Hudl: NCAA conferences' if assoc == 'NCAA' else
                      'Hudl: NAIA & USCAA conferences')

    # ── schedule ──

    def events(self, scraper) -> list[Event]:
        batch = _batch(scraper)
        if isinstance(batch, Exception):
            raise batch
        games = batch.get(self.key, [])
        if games is None:   # an empty list would count as a good fetch
            raise RuntimeError('its school list could not be read')
        now = datetime.now(timezone.utc)
        out = []
        for b in games:
            e = self._event(b, now)
            if e:
                out.append(e)
        return out

    def _event(self, b: dict, now: datetime) -> Event | None:
        bid = str(b.get('id') or '')
        start = _parse_date(b.get('date'))
        if not bid.isdigit() or not start:
            return None
        end = start + _duration(b)
        live = str(b.get('status') or '').lower() in ('streaming', 'live')
        if live and end <= now:
            end = now + _LIVE_EXTENSION
        if end <= now:
            return None
        sport, _ = sport_and_gender(b)
        title = clean_title(b.get('title'), b.get('site_title'))
        desc = (b.get('description') or '').strip()
        if not desc or desc == (b.get('title') or '').strip():
            parts = [p for p in (b.get('section_title'), (b.get('site_title') or '').strip()) if p]
            desc = ' · '.join(parts) + f'. Live on {self.full} (Hudl TV).'
        return Event(
            id=bid, title=title, start=start, end=end, ref=bid,
            league=self.league(b), sport=sport, category='Sports',
            logo=b.get('medium_image') or b.get('large_image'),
            poster=b.get('large_image') or b.get('medium_image'),
            description=desc, live=live,
        )

    def league(self, b: dict) -> str:
        """The feed filter's vocabulary, as NSN uses: "NCAAM", "NCAA Women's
        Soccer", "High School Boys' Basketball"; "NAIA ..." for NAIA schools."""
        if self.fixed_league:
            return self.fixed_league
        lg = league_for(b)
        if is_high_school(b) or self.assoc == 'NCAA':
            return lg
        # A high-school network's occasional college game: no association known.
        assoc = self.assoc or 'College'
        return (lg.replace('NCAAM', f"{assoc} Men's Basketball")
                  .replace('NCAAW', f"{assoc} Women's Basketball")
                  .replace('NCAA', assoc))

    # ── playback ──

    def resolve(self, scraper, ref: str) -> str:
        return hudl_vcloud.live_url(scraper.session, ref, self.name, not_live=EventNotUp)


# slug (BlueFrame config), short name, full name, association / fixed league.
CONFERENCES = [
    Conference('aeast', 'Atlantic East', 'Atlantic East Conference'),
    Conference('americanriverssportsnetwork', 'American Rivers', 'American Rivers Conference'),
    Conference('ccbltv', 'Cape Cod League', 'Cape Cod Baseball League', assoc=None, league='Cape Cod League'),
    Conference('cascadesportsnetwork', 'Cascade', 'Cascade Collegiate Conference', assoc='NAIA'),
    Conference('cacc', 'CACC', 'Central Atlantic Collegiate Conference'),
    Conference('ciaa', 'CIAA', 'Central Intercollegiate Athletic Association'),
    Conference('CCIW', 'CCIW', 'College Conference of Illinois & Wisconsin'),
    Conference('conferencecarolinas', 'Conference Carolinas', 'Conference Carolinas'),
    Conference('cccnetwork', 'CNE', 'Conference of New England'),
    Conference('ecc', 'East Coast', 'East Coast Conference'),
    Conference('empire8network', 'Empire 8', 'Empire 8 Athletic Conference'),
    Conference('fciacathletics', 'FCIAC (CT high schools)', 'Fairfield County Interscholastic Athletic Conference', assoc=None),
    Conference('fcbl', 'Futures League', 'Futures Collegiate Baseball League', assoc=None, league='Futures League'),
    Conference('gpacnetwork', 'GPAC', 'Great Plains Athletic Conference', assoc='NAIA'),
    Conference('hoa', 'Heart of America', 'Heart of America Athletic Conference', assoc='NAIA'),
    Conference('wjob', 'Heartland (IN high schools)', 'Heartland Sports Network', assoc=None),
    Conference('littleeast', 'Little East', 'Little East Conference'),
    Conference('mascac', 'MASCAC', 'Massachusetts State Collegiate Athletic Conference'),
    Conference('miaasportsnetwork', 'MIAA', 'Michigan Intercollegiate Athletic Association'),
    Conference('MAC', 'Middle Atlantic', 'Middle Atlantic Conferences'),
    Conference('midwestconference', 'Midwest Conference', 'Midwest Conference'),
    Conference('MIAC', 'MIAC', 'Minnesota Intercollegiate Athletic Conference'),
    Conference('nec', 'NEC', 'Northeast Conference (NEC Front Row)'),
    Conference('NEWMAC', 'NEWMAC', "New England Women's and Men's Athletic Conference"),
    Conference('ncac', 'NCAC', 'North Coast Athletic Conference'),
    Conference('pbc', 'Peach Belt', 'Peach Belt Conference'),
    Conference('PSACNetwork', 'PSAC', 'Pennsylvania State Athletic Conference'),
    Conference('PresidentsAthleticConference', "Presidents' (PAC)", "Presidents' Athletic Conference"),
    Conference('rrsn', 'RRSN (IN high schools)', 'Regional Radio Sports Network', assoc=None),
    Conference('siac', 'SIAC', 'Southern Intercollegiate Athletic Conference'),
    Conference('SUNYAC', 'SUNYAC', 'State University of New York Athletic Conference'),
    Conference('TheSunConference', 'The Sun', 'The Sun Conference', assoc='NAIA'),
    Conference('umacsportsnetwork', 'UMAC', 'Upper Midwest Athletic Conference'),
    Conference('WIAC', 'WIAC', 'Wisconsin Intercollegiate Athletic Conference'),
    Conference('ysccsportsnetwork', 'YSCC', 'Yankee Small College Conference', assoc='USCAA'),
]


# ── one fetch per scrape for every ticked conference ──

def _batch(scraper) -> dict[str, list[dict] | None] | Exception:
    """{conference key: [free broadcasts]} for every ticked conference (None
    for one whose site ids couldn't be read),
    fetched once per scrape and kept on the scraper instance."""
    hit = getattr(scraper, _BATCH_ATTR, None)
    if hit is not None and time.monotonic() - hit[0] < _BATCH_TTL:
        return hit[1]
    try:
        result = _fetch_batch(scraper)
    except Exception as exc:
        result = exc
    setattr(scraper, _BATCH_ATTR, (time.monotonic(), result))
    return result


def _fetch_batch(scraper) -> dict[str, list[dict] | None]:
    started = time.monotonic()
    disabled = scraper.disabled_networks(scraper.config)
    confs = [c for c in CONFERENCES if c.key not in disabled]
    sites, config_reads = _site_ids(scraper, confs)
    owner: dict[str, str] = {}          # site id -> first ticked conference listing it
    for c in confs:
        for sid in sites.get(c.slug) or []:
            owner.setdefault(str(sid), c.key)
    unread = {c.key: None for c in confs if c.slug not in sites}
    ids = list(owner)
    if not ids:
        return unread
    now = datetime.now(timezone.utc)
    params = {'viewer_status': 3, 'per_page': _PER_PAGE,
              'after': int((now - _LOOKBEHIND).timestamp()),
              'before': int((now + _LOOKAHEAD).timestamp())}
    seen: dict[str, dict] = {}
    requests_made = 0
    for i in range(0, len(ids), _IDS_PER_REQUEST):
        chunk = ','.join(ids[i:i + _IDS_PER_REQUEST])
        for page in range(1, _MAX_PAGES + 1):
            if requests_made:
                time.sleep(_REQUEST_GAP)
            r = scraper.session.get(hudl_vcloud.BROADCASTS, timeout=30,
                                    params={**params, 'site_id': chunk, 'page': page},
                                    headers={'User-Agent': hudl_vcloud.UA, 'Accept': 'application/json'})
            requests_made += 1
            r.raise_for_status()
            data = r.json() or {}
            for b in data.get('broadcasts') or []:
                seen.setdefault(str(b.get('id')), b)
            if page >= int(data.get('num_pages') or 1):
                break
    out: dict[str, list[dict]] = {}
    for b in seen.values():
        if not is_free(b):
            continue
        key = owner.get(str(b.get('site_id')))
        if key is None:
            for shared in b.get('shared_sites') or []:
                sid = str(shared.get('id') if isinstance(shared, dict) else shared)
                if sid in owner:
                    key = owner[sid]
                    break
        if key:
            out.setdefault(key, []).append(b)
    # The batch runs inside whichever ticked conference is listed first, so
    # that conference's own timing line carries this time too.
    logger.debug('[free_events] Hudl: %d free broadcast(s) of %d for %d conference(s), '
                 '%d request(s), %d config read(s) (%.1fs)',
                 sum(map(len, out.values())), len(seen), len(confs), requests_made,
                 config_reads, time.monotonic() - started)
    return {**out, **unread}


def _site_ids(scraper, confs: list[Conference]) -> tuple[dict[str, list], int]:
    """({slug: [vCloud site ids]}, configs read) from each conference's portal config, kept
    about a week; a stale list is used if the config can't be read.

    The configs are static files on Hudl's app CDN, not the vCloud API, so
    the missing ones are read in parallel with no gap: ticking every
    conference costs a second or two once, not a second per conference.
    Each entry's week is stretched by up to 3 days by its slug, so entries
    saved together don't all expire on the same scrape."""
    cache = dict(scraper.cache.get(SITES_CACHE_KEY) or {})
    out, todo = {}, []
    now = time.time()
    for c in confs:
        kept = cache.get(c.slug)
        ttl = _SITES_TTL + zlib.crc32(c.slug.encode()) % (3 * 86400)
        if kept and now - float(kept[0]) < ttl:
            out[c.slug] = kept[1]
        else:
            todo.append(c)
    if not todo:
        return out, 0

    def read(c: Conference) -> list[str]:
        r = scraper.session.get(_CONFIG.format(c.slug), timeout=20,
                                headers={'User-Agent': hudl_vcloud.UA, 'Accept': 'application/json'})
        r.raise_for_status()
        ids = [str(s) for s in ((r.json() or {}).get('vCloud') or {}).get('siteIds') or []]
        if not ids:
            raise ValueError('no site ids in config')
        return ids

    changed = False
    with ThreadPoolExecutor(max_workers=min(_CONFIG_WORKERS, len(todo))) as pool:
        futures = {c: pool.submit(read, c) for c in todo}
    for c, fut in futures.items():
        kept = cache.get(c.slug)
        try:
            ids = fut.result()
            cache[c.slug] = [int(now), ids]
            changed = True
            out[c.slug] = ids
        except Exception as exc:
            logger.info('[free_events] Hudl %s: config failed: %s%s', c.short, exc,
                        ' (using the last list)' if kept else '')
            if kept:
                out[c.slug] = kept[1]
    if changed:
        scraper._update_cache(SITES_CACHE_KEY, cache)
    return out, len(todo)


# ── broadcast fields ──

def is_free(b: dict) -> bool:
    """Free with no sign-in, published and not over."""
    return (hudl_vcloud.is_free(b)
            and str(b.get('status') or '').lower() not in ('archived', 'finished', 'unavailable'))


def _parse_date(raw) -> datetime | None:
    try:
        d = datetime.fromisoformat(str(raw))
    except (TypeError, ValueError):
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def _duration(b: dict) -> timedelta:
    """expected_duration is seconds on this API (14400, 9000); minutes are
    accepted too, as NSN's feed gives them. Else a per-sport estimate."""
    try:
        raw = int(b.get('expected_duration'))
    except (TypeError, ValueError):
        raw = 0
    if 1800 <= raw <= 8 * 3600:
        return timedelta(seconds=raw)
    if 30 <= raw <= 8 * 60:
        return timedelta(minutes=raw)
    sport, _ = sport_and_gender(b)
    return timedelta(hours=_SPORT_HOURS.get(sport, _DEFAULT_HOURS))


_MATCHUP_RE = re.compile(r'\s(?:vs?\.?|at|@)\s', re.I)
_SPORT_CODE_RE = re.compile(r'^(?:M|W)?(?:BB|SB|BSB|FB|VB|SOC|LAX|IH|WR|TF|XC|GOLF|TEN|SW)\s+', re.I)
_DATE_TAIL_RE = re.compile(r'(?:\s*[-|]\s*[A-Za-z\' ]{0,30})?\s*[-|]\s*\d{1,2}/\d{1,2}(?:/\d{2,4})?\s*$')
# "... Wheeler 2 Game Mens Varsity Basketball": the league already says it.
_VARSITY_TAIL_RE = re.compile(r"\s+(?:\d+\s+Games?\s+)?(?:(?:Men'?s|Women'?s|Boys'?|Girls'?)\s+)?Varsity\s+[A-Za-z ]{3,30}$", re.I)
_LEAD_OPPONENT_RE = re.compile(r'^([A-Za-z\' ]{0,30}?)\s*\b(vs?\.?|at|@)\s+', re.I)


def _is_sport(text: str) -> bool:
    """Empty or a known sport name ("Baseball"), never a team ("Spring Hill")."""
    key = ' '.join(text.split()).casefold()
    return not key or key in _SPORT_ALIASES or key in _CANONICAL_SPORTS


def clean_title(raw: str | None, site_title: str | None = None) -> str:
    """A matchup from Hudl's free-form titles:
    "MBB | Spring Hill @ Albany State" → "Spring Hill @ Albany State";
    "Chesterton @ Hobart | 2026 Girls Basketball | Heartland Sports Network" → "Chesterton @ Hobart";
    "BASKETBALL NIGHT IN THE REGION: Elkhart at Chesterton - Basketball - 12/23/26" → "Elkhart at Chesterton";
    "SB The College of Idaho vs Park University" → "The College of Idaho vs Park University";
    "Baseball vs. Waldorf" on Northwestern's site → "Northwestern vs. Waldorf"."""
    title = ' '.join(str(raw or '').split())
    if not title:
        return school_name(site_title) or (site_title or '').strip() or 'Live game'
    parts = [p.strip() for p in title.split(' | ') if p.strip()]
    title = next((p for p in parts if _MATCHUP_RE.search(f' {p} ')), parts[0] if parts else title)
    title = _DATE_TAIL_RE.sub('', title).strip()
    head, sep, rest = title.partition(': ')
    if sep and len(head.split()) <= 6 and _MATCHUP_RE.search(f' {rest} '):
        title = rest.strip()
    title = _SPORT_CODE_RE.sub('', title).strip()
    title = _VARSITY_TAIL_RE.sub('', title).strip()
    # Only the opponent named ("Baseball vs. Waldorf", "vs Bay Path"): the
    # home side is the school whose site carries it.
    m = _LEAD_OPPONENT_RE.match(title)
    if m and _is_sport(m.group(1)) and (home := school_name(site_title)):
        title = f'{home} {m.group(2)} {title[m.end():]}'.strip()
    return title or 'Live game'
