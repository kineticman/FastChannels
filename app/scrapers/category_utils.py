# app/scrapers/category_utils.py
#
# Shared name-based category inference and normalization for FAST channel scrapers.
#
# Usage:
#   from .category_utils import infer_category_from_name, normalize_category
#
#   category = infer_category_from_name(channel_name)  # returns str | None
#   category = normalize_category(raw_category)        # maps dirty → canonical

from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Canonical category list
# ---------------------------------------------------------------------------
# Every category stored in the DB should be one of these strings.
CANONICAL_CATEGORIES: tuple[str, ...] = (
    'Action & Adventure',
    'Ambiance',
    'Anime',
    'Automotive',
    'Broadcast',
    'Classic TV',
    'Comedy',
    'Documentary',
    'Drama',
    'Entertainment',
    'Faith',
    'Food',
    'Game Shows',
    'Gaming',
    'History',
    'Home & DIY',
    'Horror',
    'International',
    'Kids',
    'Latino',
    'Lifestyle',
    'Local News',
    'Movies',
    'Music',
    'Nature',
    'News',
    'Outdoors',
    'Reality TV',
    'Sci-Fi',
    'Science',
    'Shopping',
    'Sports',
    'Travel',
    'True Crime',
    'Westerns',
)

# ---------------------------------------------------------------------------
# Normalization map — lowercase raw value → canonical label
# ---------------------------------------------------------------------------
# Any category NOT in this map and NOT already in CANONICAL_CATEGORIES is
# passed through unchanged (future-proofing for new scrapers).
_CANONICAL_MAP: dict[str, str] = {
    # Action & Adventure
    'action':                       'Action & Adventure',
    'action & drama':               'Action & Adventure',
    'action/adventure':             'Action & Adventure',

    # Anime
    'anime & gaming':               'Anime',

    # Classic TV
    'classics':                     'Classic TV',

    # Documentary
    'documentaries':                'Documentary',
    'factual':                      'Documentary',

    # Drama
    'tv dramas':                    'Drama',

    # Vizio WatchFree+ compound categories
    'kids + family':                'Kids',
    'food + travel':                'Food',
    'nature + science':             'Nature',
    'history + docs':               'History',
    'inspiration + faith':          'Faith',
    'westerns + classics':          'Classic TV',
    'news + opinion':               'News',
    'crime + thriller':             'True Crime',
    'mood + ambiance':              'Ambiance',
    'culture + lifestyle':          'Lifestyle',
    'en español':                   'Latino',
    'home':                         'Home & DIY',
    'featured':                     'Entertainment',
    'creators':                     'Entertainment',   # WatchFree+ YouTube-creator bucket

    # Samsung TV Plus raw group labels (localized / regional)
    'actualités':                   'News',
    'auto & motor':                 'Automotive',
    'bambini':                      'Kids',
    'calcio':                       'Sports',
    'cine':                         'Movies',
    'cinéma':                       'Movies',
    'comedia':                      'Comedy',
    'crime':                        'True Crime',
    'crimen':                       'True Crime',
    'cucina & viaggi':              'Food',
    'deporte':                      'Sports',
    'devotional':                   'Faith',
    'divertissement':               'Entertainment',
    'documentaires':                'Documentary',
    'documentales':                 'Documentary',
    'documentari':                  'Documentary',
    'documentaries':                'Documentary',
    'dokus & wissen':               'Documentary',
    'english news':                 'News',
    'entertainment':                'Entertainment',
    'entretenimiento':              'Entertainment',
    'film':                         'Movies',
    'filme':                        'Movies',
    'food & travel':                'Food',
    'fußball':                      'Sports',
    'game shows':                   'Game Shows',
    'hindi news':                   'News',
    'home & food':                  'Lifestyle',
    'infotainment':                 'Documentary',
    'intrattenimento':              'Entertainment',
    'jeunesse':                     'Kids',
    'kids':                         'Kids',
    'latino':                       'Latino',
    'lifestyle':                    'Lifestyle',
    'lifestyle & pop culture':      'Lifestyle',
    'motor sports':                 'Sports',
    'movies':                       'Movies',
    'musica':                       'Music',
    'musik':                        'Music',
    'musique':                      'Music',
    'música':                       'Music',
    'nature':                       'Nature',
    'nature, history & science':    'Science',
    'news':                         'News',
    'news & opinion':               'News',
    'niños':                        'Kids',
    'noticias':                     'News',
    'reality':                      'Reality TV',
    'reality competition':          'Reality TV',
    'reality tv':                   'Reality TV',
    'regional news':                'Local News',
    'sci-fi & horror':              'Horror',
    'serie':                        'Drama',
    'serie tv':                     'Drama',
    'serien':                       'Drama',
    'sport':                        'Sports',
    'sports':                       'Sports',
    'sports & outdoors':            'Outdoors',
    'séries tv':                    'Drama',
    'tv series':                    'Drama',
    'telenovela':                   'Latino',
    'télé réalité':                 'Reality TV',
    'viajes y cocina':              'Food',
    'voyages et gastronomie':       'Food',
    'western & classic tv':         'Westerns',
    '뉴스':                          'News',
    '드라마':                        'Drama',
    '라이프스타일':                  'Lifestyle',
    '쇼핑':                          'Shopping',
    '스포츠':                        'Sports',
    '시사/교양':                     'Documentary',
    '실시간':                        'Entertainment',
    '어린이':                        'Kids',
    '영화':                          'Movies',
    '예능':                          'Entertainment',
    '음악':                          'Music',

    # Pluto TV UK-specific buckets
    'bingeable drama':              'Drama',
    'crime drama':                  'Drama',
    'how to use pluto tv':          'Entertainment',
    'living':                       'Lifestyle',
    'new on pluto tv':              'Entertainment',
    'paranormal':                   'Horror',
    'real life adventure':          'Reality TV',
    'sci-fi & fantasy':             'Sci-Fi',

    # Entertainment — misc catch-alls and source artifacts
    'tv':                           'Entertainment',   # Vizio WatchFree+ generic bucket
    'general':                      'Entertainment',
    'pop culture':                  'Entertainment',
    'black entertainment':          'Entertainment',
    'recommended':                  'Entertainment',
    'her stories':                  'Entertainment',
    'new on local now':             'Entertainment',
    'more cities':                  'Entertainment',
    'live tv':                      'Entertainment',
    'daytime tv':                   'Entertainment',
    'talk show':                    'Entertainment',

    # Faith
    'faith & family':               'Faith',
    'family and faith':             'Faith',
    'religious':                    'Faith',
    'religion':                     'Faith',

    # Food
    'cooking':                      'Food',
    'good eats':                    'Food',
    'quality eats':                 'Food',

    # Game Shows
    'game show':                    'Game Shows',
    'games & competition':          'Game Shows',
    'daytime + game shows':         'Game Shows',

    # History
    'history & learning':           'History',
    'history + science':            'History',

    # Home & DIY
    'home & design':                'Home & DIY',

    # Home & Food — lifestyle-oriented combo, mapped to Lifestyle
    'home & food':                  'Lifestyle',
    'home + food':                  'Lifestyle',

    # Horror (combos leading with Horror)
    'horror & sci-fi':              'Horror',
    'horror and scifi':             'Horror',
    'april ghouls':                 'Horror',

    # International
    'bollywood':                    'International',

    # Kids
    'kids & family':                'Kids',
    'family':                       'Kids',

    # Latino — all Spanish-language genre variants
    'en espanol':                   'Latino',
    'en español':                   'Latino',
    'español':                      'Latino',
    'spanish':                      'Latino',
    'spanish language':             'Latino',
    'latin':                        'Latino',

    # Lifestyle
    'lifestyle & pop culture':      'Lifestyle',

    # Movies
    'movie channels':               'Movies',
    'movies and tv':                'Movies',
    'tv & movies':                  'Movies',

    # Music
    'music & radio':                'Music',
    'music video':                  'Music',
    'music videos':                 'Music',

    # Nature
    'animals & nature':             'Nature',
    'animals + nature':             'Nature',
    'nature and outdoors':          'Nature',
    'science & nature':             'Nature',
    'nature, history & science':    'Science',

    # Local News
    'local channels':               'Local News',   # Vizio WatchFree+ category

    # News
    'national news':                'News',
    'global news':                  'News',
    'news & opinion':               'News',
    'news + opinion':               'News',
    'news and opinion':             'News',
    'business news':                'News',
    'business':                     'News',
    'weather':                      'News',

    # Outdoors
    'sports & outdoors':            'Outdoors',

    # Reality TV
    'reality':                      'Reality TV',
    'reality competition':          'Reality TV',
    'competition reality':          'Reality TV',
    'competition and reality':      'Reality TV',
    # Pluto's seasonal Big Brother pop-up. The live-feed camera channels sit in
    # this category and nothing else, and their names ("Big Brother Camera 1")
    # infer nothing, so without this they land in the uncategorized bucket.
    # It also pins the main "Big Brother" channel, which today only lands on
    # Reality TV via the order Pluto happens to return its categories in.
    'big brother live':             'Reality TV',

    # Sci-Fi (combos leading with Sci-Fi)
    'sci-fi & horror':              'Sci-Fi',
    'sci-fi & supernatural':        'Sci-Fi',
    'science fiction':              'Sci-Fi',

    # Science
    'technology':                   'Science',

    # Sports
    'motor sports':                 'Sports',
    'combat sports':                'Sports',
    'sports on now':                'Sports',

    # Travel
    'travel & lifestyle':           'Travel',

    # True Crime
    'crime':                        'True Crime',
    'crime tv':                     'True Crime',
    'just in crime':                'True Crime',
    'mystery':                      'True Crime',
    'thriller':                     'True Crime',

    # Westerns
    'western':                      'Westerns',
    'western & classic tv':         'Westerns',
    'westerns & country':           'Westerns',

    # Spectrum channels/v3 raw genre labels — confirmed live 2026-09-17 that
    # 113/502 channels (HBO, AMC, Discovery, Bravo, HGTV, Lifetime, local
    # affiliates...) fell through to no category before these were added;
    # 'Premiums' covers HBO/Showtime/Starz/Cinemax-type premium channels.
    'premiums':                     'Movies',
    'broadcasters':                 'Broadcast',
    'life & style':                 'Lifestyle',
    'news & info':                  'News',
    'inspiration':                  'Faith',
    'learning':                     'Documentary',
    'kids & teens':                 'Kids',
}


_PRESENTED_BY_RE = re.compile(r'\s+presented\s+by\s+.+$', re.IGNORECASE)
_LOCAL_CALL_SIGN_RE = re.compile(r'\([^)]*\b[kw][a-z]{2,4}\b[^)]*\)')
_NUMBERED_FOX_LOCAL_RE = re.compile(r'^fox \d+\s+local\b')
_CANONICAL_LOWER: dict[str, str] = {}  # populated lazily on first use
_NETWORK_NUMBERED_NEWS_RE = re.compile(r'^(abc|cbs|fox|nbc)\d+\s+news\b')
_CALL_SIGN_LEADING_NEWS_RE = re.compile(r'^[kw][a-z]{2,4}\b.*\bnews\b')
# "<NETWORK> [N] <CALLSIGN> <City> <ST>" — Sinclair/STIRR style, where the call
# sign is bare (no parentheses) and the name never says "news", so neither
# _LOCAL_CALL_SIGN_RE nor the ' news' check below sees it. The call sign is
# matched case-sensitively: a real one is always upper-case, which stops city
# words like "Waco" or "West" from being read as a call sign.
_NETWORK_BARE_CALL_SIGN_RE = re.compile(r'^(?i:abc|cbs|fox|nbc)\s+(?:\d+\s+)?[KW][A-Z]{2,3}\s+\S')

# Sources whose channels are real OTA broadcast stations (full call signs that
# span genres), so the bare call-sign → Local News heuristic should NOT apply —
# their scraper supplies a real genre or the genre-neutral 'Broadcast' category.
_CALLSIGN_GENRE_TRUSTED_SOURCES: frozenset[str] = frozenset({'hdhomerun'})


def normalize_category(raw: str | None) -> str | None:
    """Map a raw scraper category string to a canonical category label.

    Priority:
      1. Explicit alias in _CANONICAL_MAP
      2. Already a canonical category (case-insensitive pass-through)
      3. Unknown → None  (logged at DEBUG so new values are visible in logs)
    """
    if not raw:
        return raw

    # Strip sponsor suffixes like "Quality Eats Presented by Capital One".
    cleaned = _PRESENTED_BY_RE.sub('', raw.strip()).strip()
    key = cleaned.lower()

    # 1. Explicit alias
    if key in _CANONICAL_MAP:
        return _CANONICAL_MAP[key]

    # 2. Already canonical
    if not _CANONICAL_LOWER:
        _CANONICAL_LOWER.update({c.lower(): c for c in CANONICAL_CATEGORIES})
    if key in _CANONICAL_LOWER:
        return _CANONICAL_LOWER[key]

    # 3. Unknown — discard rather than let garbage through. Log each value once
    # per process: scrapes and the boot backfill call this for every channel,
    # so the same few values otherwise repeat thousands of times.
    if cleaned not in _LOGGED_UNKNOWN and len(_LOGGED_UNKNOWN) < 5000:
        _LOGGED_UNKNOWN.add(cleaned)
        logger.debug("normalize_category: unrecognized value %r (raw: %r)", cleaned, raw)
    return None


_LOGGED_UNKNOWN: set[str] = set()


# ---------------------------------------------------------------------------
# Name-based category inference
# ---------------------------------------------------------------------------
# Each entry: (set-of-substrings, canonical category label).
# All comparisons are lowercased before matching.
# Rules are checked in order; the first keyword match wins.
_NAME_CATEGORY_RULES: list[tuple[set[str], str]] = [
    # Sports — checked before News so "CBS Sports" doesn't fall through
    ({
        'sport', 'deportes',
        'nfl', 'nba ', 'nhl', 'mlb', 'nascar', 'nhra', 'pga tour',
        'ufc', 'mma', 'tennis', 'golf', 'wrestling', 'boxing', 'ringside',
        'billiard', 'pickleball', 'bassmaster', 'x games', 'pbr:',
        'motocross', 'f1 channel', 'espn', 'fubo', 'fanduel tv', 'fanduel',
        'draftkings', 'sportsgrid', 'speed sport', 'swerve combat',
        'swerve women', 'hbo boxing', 'one championship', 'pfl mma',
        'dazn', 'top rank', 'lucha plus', 'big 12 studios', 'acc digital',
        'red bull tv', 'outside tv', 'myoutdoortv', 'racer select',
        'racing america', 'top barça', 'uefa', 'fifa+', 'pursuitup',
        'rig tv', 'monster jam', 'hong kong fight', 'hi-yah',
        'american ninja', 'american gladiator', 'meateater',
        'nesn', 'overtime', 'fuel tv', 'team usa tv', 'fear factor',
        'jim rome',
        'nhl network', 'nbc sports', 'bowling', 'poker', 'surf league',
        'baseball tv', 'beinsport', 'bein sport', 'sportsnet', 'willow sport',
        # Spectrum's numbered MLB Extra Innings out-of-market feed slots (e.g.
        # "iND Game 02 HD IP") — the channel name itself carries no other
        # sports keyword; confirmed live 2026-09-17 by cross-referencing the
        # channel's own EPG (100% MLB programming) since the raw genre field
        # is empty for most of these slots.
        'ind game',
        # One-off event livestreams (Sotal apps) arrive with no genre.
        'cup final',
    }, 'Sports'),
    # Music
    ({
        'iheart', 'vevo', 'stingray', 'tiktok radio', 'revolt mixtape',
        'circle country', 'electric now', 'mvstv', 'lamusica', 'lamúsica',
        'musica tv', 'música tv', 'fuse +',
        'bet pluto', 'mtv pluto',
        'mtv ', 'concerts by stingray', 'country network',
        'b4u music', 'yrf music', 'raj mus', 'saga music', 'aghani',
    }, 'Music'),
    # Local News — checked before general News so local stations don't fall through
    ({
        'local now',           # Local Now city-specific channels (all markets)
        'abc7', 'abc13', 'abc30', 'abc6 ', 'abc11',
        'kiro 7', 'wpxi', 'wsb ', 'wsoc', 'wftv', 'wapa+',
        "arizona's family", 'first alert',
        'abc localish',
        'news center',         # e.g. News Center Maine
    }, 'Local News'),
    # News / Weather
    ({
        'news', 'noticias', 'weather', 'cnn', 'fox local',
        'usa today', 'the hill', 'tyt-go', 'newsmax', 'oan plus',
        'liveno', 'scripps', 'rcn noticias', 'telemundo al día',
        'telemundo ahora', 'fuerza informativa', 'telediario',
        'inside edition',
        'cheddar', 'bloomberg', 'euronews', 'france 24',
        'al jazeera', 'al arabiya', 'al hadath', 'al araby',
    }, 'News'),
    # True Crime & Mystery
    ({
        'crime', 'mystery', 'court tv', 'cold case', 'first 48', 'cops',
        'jail', 'law & crime', 'forensic files', 'dateline', 'live pd',
        'to catch a', 'american crimes', 'trublu', 'total crime',
        'unsolved', 'i (almost)', 'living with evil', 'dr. g:',
        'chaos on cam', 'untold stories of the er',
        'murder she wrote', 'mysteria', 'mysterious', 'caught in providence',
        'confess by nosey', 'paternity court', 'ghost hunter',
        '48 hours', '20/20',
        'murder', 'killer', 'chasing criminal', 'bounty hunter',
    }, 'True Crime'),
    # Horror
    ({
        'horror', 'scary', 'screambox', 'haunt', 'fear zone', 'dark fears',
        'cine de horror', 'scares by shudder', 'universal monsters',
        'z nation', 'unxplained', 'ghosts are real', 'survive or die',
    }, 'Horror'),
    # Sci-Fi
    ({
        'sci-fi', 'star trek', 'stargate', 'outersphere', 'space & beyond',
        'alien nation', 'sci fi', 'doctor who', 'pluto tv fantastic',
    }, 'Sci-Fi'),
    # Anime
    ({
        'anime', 'crunchyroll', 'retrocrush', 'retro crush', 'yu-gi-oh',
        'hidive',
    }, 'Anime'),
    # Food & Cooking
    ({
        'food network', 'tastemade', 'cooking', 'kitchen', 'chef',
        'emeril', 'jamie oliver', 'bon appetit', 'pbs food',
        "america's test kitchen", 'bobby flay', 'martha stewart',
        'great british baking', 'bbc food', 'delicious eats',
        'gusto', 'foodxp',
    }, 'Food'),
    # Nature & Wildlife
    ({
        'nature', 'wildlife', 'wildearth', 'love nature', 'jack hanna',
        'naturaleza', 'national geographic', 'wicked tuna', 'life below zero',
        'dog whisperer', 'incredible dr. pol', 'paws & claws',
        'magellan', 'curiosity', 'earthday', 'love the planet',
        'bbc earth', 'real disaster', 'pet collective',
        'earth touch', 'wild ocean', 'terra mater',
    }, 'Nature'),
    # Home & DIY
    ({
        'this old house', 'home & diy', 'home crashers', 'homeful',
        'chip & jo', 'gardening', 'tiny house', 'home improvement',
        'powernation', 'inside outside', 'at home with', 'rustic retreat',
        'home.made', 'ultimate builds', 'bbc home & garden', 'repair shop',
    }, 'Home & DIY'),
    # Reality TV
    ({
        'real housewives', 'bravo vault', 'bridezillas', 'braxton family',
        'dance moms', 'jersey shore', 'love & hip hop', 'love after lockup',
        'million dollar listing', 'project runway', 'say yes to the dress',
        'storage wars', 'teen mom', 'bad girls club', 'growing up hip hop',
        'all reality', 'reality rocks', 'pawn stars', 'duck dynasty',
        'survivor', 'the challenge', 'shark tank', 'deal or no deal',
        'supermarket sweep', 'supernanny', 'the masked singer',
        'extreme makeover', 'extreme jobs', 'bachelor nation',
        "dallas cowboys cheerleader", 'world of love island',
        'matched married', 'ax men', 'ice road trucker', 'dog the bounty',
        'the amazing race', 'e! keeping up', 'cheaters',
        'divorce court', 'judge nosey', 'the judge judy channel',
        'judge judy', 'dr. phil', 'the doctors',
        'caso cerrado', 'ellen channel', 'nosey',
    }, 'Reality TV'),
    # Game Shows
    ({
        'game show', 'price is right', 'family feud', 'buzzr',
        "let's make a deal", 'who wants to be a millionaire',
        'celebrity name game',
    }, 'Game Shows'),
    # Comedy
    ({
        'comedy', 'laugh', 'lol network', 'just for laughs', 'sitcom',
        'snl vault', 'portlandia', 'get comedy', 'laff',
        'funniest home video', 'mst3k', 'failarmy', "wild 'n out",
        'national lampoon', 'pink panther', 'johnny carson',
        'carol burnett', 'anger management',
        'cheers + frasier', 'cougar town', 'according to jim',
        'are we there yet', 'saved by the bell', 'my wife and kids',
        'the conners', 'bernie mac', 'dick van dyke', 'life with derek',
        'blossom', 'seinfeld', 'the goldbergs', 'leave it to beaver',
        'ed sullivan', 'the red green channel',
        'funny', 'gags', 'always funny', 'comedy central',
    }, 'Comedy'),
    # Kids & Family
    ({
        'kids', 'family', 'children',
        'dino', 'animation+', 'animation +',
        'junior', 'jr.', 'cartoon', 'barney', 'dinos 24',
        'my little pony', 'strawberry shortcake', 'power rangers',
        'kartoon', 'pocket.watch', 'baby', 'toons',
    }, 'Kids'),
    # Drama & Soaps
    ({
        'drama', 'primetime soaps', 'lifetime love', 'lifetime movie',
        'hallmark', 'tv land drama', 'tv amor', 'kanal d drama',
        'novela', 'supernatural drama', 'general hospital',
        'law & order', 'nypd blue', 'csi', 'the practice',
        'the walking dead', 'silent witness', 'midsomer', 'felicity',
        'degrassi', 'baywatch', 'beverly hills 90210', 'xena',
        'nash bridges', 'bull ', 'heartland classic', 'acorn tv',
        'britbox', 'sundance now',
        'cw forever', 'cw gold', 'allblk', 'alfred hitchcock',
        'tyler perry', 'in the heat of the night', 'tribeca',
        'shout factory',
    }, 'Drama'),
    # Movies
    ({
        'movies', 'movie', 'cinema', 'film', 'cinevault', 'miramax',
        'mgm', 'filmrise', 'samuel goldwyn', 'gravitas', 'asylum',
        'lionsgate', 'paramount movie', 'universal action', 'universal crime',
        'universal westerns', 'xumo free', 'just movies', 'cine',
        'filmex', 'great american rom', 'my time movie', 'cinépolis',
        'maverick black cinema', 'pam grier',
        'amc+', 'kino lorber', 'blackpix', 'shades of black',
        'cinemax', 'mgm+', 'mgm plus', 'ifc', 'sundance channel',
    }, 'Movies'),
    # Westerns
    ({
        'western', 'gunsmoke', 'wild west', 'lone ranger', 'virginian',
        'classic movie western',
    }, 'Westerns'),
    # Faith & Inspiration
    ({
        'dove channel', 'osteen', 'up faith', 'aspire', 'highway to heaven',
        'little house',
        'holiday', 'christmas', 'lifestyle',
        'tbn', 'quran', 'bhajan', 'dharm', 'faith & family', 'christian',
        'padre pio', 'noursat', 'aastha',
    }, 'Faith'),
    # Travel & Adventure
    ({
        'travel', 'adventure', 'exploration', 'xplore', 'places & spaces',
        'no reservations', 'bizarre foods', 'highway thru hell',
        'locked up abroad',
        'voyage', 'travelxp', 'go traveler', 'tv5monde voyage',
    }, 'Travel'),
    # History — checked before Science so "history" keyword routes correctly
    ({
        'history', 'smithsonian', 'ancient aliens', 'modern marvels',
        'military heroes', 'history & warfare', 'combat war',
        'antiques roadshow', 'american pickers',
    }, 'History'),
    # Documentary
    ({
        'docu', 'docurama', 'magellan tv', 'pbs genealogy',
        'documentary', 'curiosity stream', 'nhk', 'get factual', 'pbs',
    }, 'Documentary'),
    # Science
    ({
        'science', 'mythbusters', 'science is amazing', 'science quest',
        'modern innovations', 'classic car auction',
    }, 'Science'),
    # Gaming & Esports
    ({
        'gaming', 'esports', 'league of legends', 'fgteev', 'unspeakable',
        'mrbeast', 'mythical', 'team liquid',
    }, 'Gaming'),
    # Automotive
    ({
        'top gear', 'torque tv', 'mecum', 'discovery turbo',
        'in the garage', 'car chase', 'motortrend', 'velocity',
        'roadkill channel', 'hot rod',
    }, 'Automotive'),
    # Outdoors
    ({
        'outdoor', 'waypoint tv', 'wired2fish', 'xtreme outdoor',
    }, 'Outdoors'),
    # Latino — name-based fallback for channels without a language tag
    ({
        'flixlatino', 'vix ', 'vix+', 'canela.tv', 'canela tv',
        'venevisión', 'novelísima', 'novelisima',
        'remezcla', 'en español', 'atresplayer', 'pitufo',
        'mi raza', 'sobreviví', 'sobrevivi', 'c4 en alerta',
        'telemundo acción', 'telemundo accion', 'telemundo puerto',
        'emoción atres', 'emocion atres', 'única tv', 'unica tv',
        'cine exclusivo', 'azteca', 'univision', 'canal estrellas',
        'imagen tv', 'tvnotas', 'bandamax', 'ritmoson',
        # Estrella TV (Liberman Broadcasting) local affiliates, e.g.
        # "Estrella (KVPA)" — confirmed live 2026-09-17 via its own EPG (all
        # Spanish-language telenovelas/variety/news; "Noticiero Estrella TV").
        # Distinct from 'canal estrellas' above (TV Azteca's unrelated network).
        'estrella',
    }, 'Latino'),
    # Shopping
    ({
        'qvc', 'hsn', 'jewelry television', 'deal zone', 'shopping',
        'amazon live',
    }, 'Shopping'),
    # Award shows and galas, e.g. a one-off Sotal "... Awards Gala Red Carpet"
    # livestream that arrives with no genre.
    ({
        'red carpet', 'awards gala', 'awards show',
    }, 'Entertainment'),
]


# ---------------------------------------------------------------------------
# Name-based hard overrides
# ---------------------------------------------------------------------------
# Maps lowercase channel name → canonical category.  These take priority over
# whatever category the scraper reports, so scrape runs won't undo manual
# corrections.  Add entries here whenever an audit finds a channel that is
# consistently miscategorized by its upstream source.
_NAME_OVERRIDES: dict[str, str] = {
    # ── Action & Adventure ───────────────────────────────────────────────────
    'hunter':                               'Action & Adventure',
    'dangertv':                             'Action & Adventure',
    'universal action':                     'Action & Adventure',
    'xena':                                 'Action & Adventure',
    'xena warrior princess':               'Action & Adventure',
    'xena: warrior princess':              'Action & Adventure',
    'the outpost':                          'Action & Adventure',
    'action packed!':                       'Action & Adventure',
    'electric now':                         'Action & Adventure',
    'electricnow':                          'Action & Adventure',
    'wu tang collection tv':               'Action & Adventure',
    'wu tang collection':                  'Action & Adventure',
    'charge!':                              'Action & Adventure',
    'shockwave':                            'Action & Adventure',
    "pluto tv 80's action":                 'Action & Adventure',
    'macgyver':                             'Action & Adventure',
    'relic hunter':                         'Action & Adventure',
    'monkey':                               'Action & Adventure',
    'the bionic woman':                    'Action & Adventure',
    'six million dollar man':              'Action & Adventure',
    'the incredible hulk':                 'Action & Adventure',
    'hercules: the legendary journeys':     'Action & Adventure',

    # ── Anime ────────────────────────────────────────────────────────────────
    'hunter x hunter':                      'Anime',
    'naruto':                               'Anime',
    'one piece':                            'Anime',
    'boruto: naruto next generations':      'Anime',
    'inuyasha':                             'Anime',
    "jojo's bizarre adventure":             'Anime',
    'sailor moon':                          'Anime',
    'yu-gi-oh!':                            'Anime',
    'anime x hidive':                       'Anime',
    'retrocrush':                           'Anime',
    "it's anime":                           'Anime',

    # ── Automotive ───────────────────────────────────────────────────────────
    'bbc top gear':                         'Automotive',
    'top gear':                             'Automotive',
    'the grand tour':                       'Automotive',
    'drivetribe':                           'Automotive',
    'fifth gear':                           'Automotive',
    'fifth gear (uk)':                      'Automotive',
    'hagerty':                              'Automotive',
    'torque':                               'Automotive',
    'choppertown':                          'Automotive',
    'classic car auctions':                 'Automotive',
    'classic car auctions by history':      'Automotive',
    'powertube tv':                         'Automotive',
    'speedvision':                          'Automotive',
    'motorvision tv':                       'Automotive',
    'motorvision tv español':               'Automotive',
    'discovery turbo tv':                   'Automotive',
    'powernation':                          'Automotive',
    'power nation':                         'Automotive',
    'car chase':                            'Automotive',
    'in the garage':                        'Automotive',
    'racer select':                         'Automotive',
    'torque presented by history':          'Automotive',
    'pluto tv petrolheads':                 'Automotive',
    'xtreme outdoor by history':            'Outdoors',
    'powernation spanish':                  'Automotive',
    'automotions':                          'Automotive',
    'test my ride':                         'Automotive',

    # ── Classic TV ───────────────────────────────────────────────────────────
    'get':                                  'Classic TV',
    'classic tv':                           'Classic TV',
    'h&i':                                  'Classic TV',
    'shout! factory':                       'Classic TV',
    'shout! tv':                            'Classic TV',
    'tv land':                              'Classic TV',
    'a-z best classic tv':                  'Classic TV',
    'a-z classic flix':                     'Classic TV',
    'filmrise classic tv':                  'Classic TV',
    "non-stop '90s":                        'Music',
    'lassie':                               'Classic TV',
    'little house on the prairie':          'Classic TV',
    'the beverly hillbillies':              'Classic TV',
    'heroes & icons':                       'Classic TV',
    'metv':                                 'Classic TV',
    'metv toons':                           'Kids',
    'metv+':                                'Classic TV',

    # ── Comedy ───────────────────────────────────────────────────────────────
    'the conners':                          'Comedy',
    'the marvelous mrs. maisel':            'Comedy',
    'upload':                               'Comedy',
    "wild 'n out":                          'Comedy',
    'classic tv comedy':                    'Classic TV',
    'mystery science theater':             'Comedy',
    'mystery science theater 3000':        'Comedy',
    'mystery science theater 3000 (mst3k)':'Comedy',
    'mst3k':                                'Comedy',
    'are we there yet':                     'Comedy',
    'the carol burnett show':               'Classic TV',
    'lol! network':                         'Comedy',
    'love thy neighbor':                    'Comedy',
    'portlandia':                           'Comedy',
    'tosh.0':                               'Comedy',
    'fxx':                                  'Comedy',
    'whose line is it anyway?':             'Comedy',
    'afroland comedy':                      'Comedy',
    'just for laughs comedy':               'Comedy',
    'just for laughs gags':                 'Comedy',
    'the red green channel':                'Comedy',

    # ── Documentary ──────────────────────────────────────────────────────────
    'documentary+':                         'Documentary',
    'get.factual':                          'Documentary',
    'unique lives':                         'Documentary',
    'wonder':                               'Documentary',
    'ted':                                  'Documentary',
    'vice':                                 'Documentary',
    'pbs genealogy':                        'Documentary',
    'real disaster channel':                'Documentary',
    'inwonder':                             'Documentary',
    'docu vision':                          'Documentary',
    'vice entertainment':                   'Documentary',
    'weird or what? with william shatner':  'Documentary',

    # ── Entertainment ───────────────────────────────────────────────────────
    '365blk [fast]':                        'Entertainment',
    'aspiretv':                             'Entertainment',
    'whoa! that was wild!':                 'Entertainment',
    'bizaar':                               'Entertainment',
    'bounce xl':                            'Entertainment',
    'cirque du soleil':                     'Entertainment',
    'complex tv':                           'Entertainment',
    'geraldo rivera':                       'Entertainment',
    'glewed tv':                            'Entertainment',
    'hot ones':                             'Entertainment',
    'how to use pluto tv':                  'Entertainment',
    'made in hollywood':                    'Entertainment',
    'penn & teller: fool us':               'Entertainment',
    'reelz famous & infamous':              'Entertainment',
    'revry':                                'Entertainment',
    'revry global':                         'Entertainment',
    'revry her':                            'Entertainment',
    'failarmy':                             'Entertainment',
    'watchmojo':                            'Entertainment',
    'the graham norton show':               'Entertainment',
    'tmz':                                  'Entertainment',
    'tvone stars & stories':                'Entertainment',
    'wendy williams':                       'Entertainment',

    # ── Drama ────────────────────────────────────────────────────────────────
    'a touch of frost':                     'Drama',
    'arous beiru':                          'Drama',
    'al loba':                              'Drama',
    'rakuten viki':                         'Drama',
    'new kpop':                             'Music',
    'bbc drama':                            'Drama',
    'bet x tyler perry drama':             'Drama',
    'drama life':                           'Drama',
    'tv land drama':                        'Drama',
    'murdoch mysteries':                    'Drama',
    'bosch':                                'Drama',
    'designated survivor':                  'Drama',
    'heartland':                            'Drama',
    'pulse':                                'Drama',        # PULSE by Lionsgate, medical dramas (Plex)
    'great':                                'Drama',
    'ion':                                  'Drama',
    'ion plus':                             'Drama',
    'lifetime':                             'Movies',
    'las vegas':                            'Drama',
    'lawless':                              'Drama',
    'leverage':                             'Drama',
    'primetime soaps':                      'Drama',
    'the bold and the beautiful':           'Drama',
    'rings of power':                       'Drama',
    'stories by amc':                       'Drama',
    'teen wolf':                            'Drama',
    'teen wolf by mgm':                     'Drama',
    'weeds & nurse jackie':                 'Drama',
    'weeds and nurse jackie':               'Drama',
    'nash bridges':                         'Drama',
    'nashville':                            'Drama',
    'nikita':                               'Drama',
    'nip/tuck':                             'Drama',
    'nip / tuck':                           'Drama',
    'spooks (mi-5)':                        'Drama',
    'mi-5':                                 'Drama',
    'law & order':                          'Drama',
    'midsomer murders':                     'Drama',
    'murder, she wrote':                    'Drama',
    'silent witness and new tricks':        'Drama',
    'silent witness & new tricks':          'Drama',
    'silent witness|new tricks':            'Drama',
    "mcleod's daughters":                   'Drama',
    'mcleods daughters':                    'Drama',
    'britbox mysteries':                    'Drama',
    'series k edge':                        'Drama',
    'series k heart':                       'Drama',
    'series k legacy':                      'Drama',
    'k-drama by cj enm':                   'Drama',
    'k-drama+':                             'Drama',
    'k-stories by cj enm':                 'Drama',
    'kocowa k-drama':                       'Drama',
    'genie k-drama':                        'Drama',
    'baywatch':                             'Drama',
    'wedotv legacy':                        'Drama',
    'alfred hitchcock presents':            'Drama',
    'bull':                                 'Drama',
    'degrassi':                             'Drama',
    'fx':                                   'Drama',
    'ion television':                       'Drama',
    'legacy':                               'Drama',
    'brat tv':                              'Drama',
    'murder she wrote':                     'Drama',
    'flashpoint':                           'Drama',
    'scorpion':                             'Drama',
    'cagney & lacey':                       'Drama',
    'jag':                                  'Drama',
    'rookie blue':                          'Drama',
    'matlock':                              'Drama',
    'ironside':                             'Drama',
    'hawaii five-o':                        'Drama',
    'northern exposure':                    'Drama',
    'prime suspect':                        'Drama',
    'the doctor blake mysteries':           'Drama',
    'the librarians':                       'Drama',

    # ── Faith ────────────────────────────────────────────────────────────────
    'sikh ratnavali':                       'Faith',
    'byu tv':                               'Faith',
    'byutv':                                'Faith',
    'afroland faith':                       'Faith',
    'daystar':                              'Faith',
    'daystar tv':                           'Faith',
    'daystar tv - espanol':                 'Faith',
    'elevation church':                     'Faith',
    'elevation church network':             'Faith',
    'impact gospel':                        'Faith',
    'in touch +':                           'Faith',
    'jltv':                                 'Faith',
    'rightnow tv':                          'Faith',
    'right now tv':                         'Faith',
    't.d. jakes':                           'Faith',
    'joel osteen network':                  'Faith',
    'dove':                                 'Faith',
    'daystar español':                      'Faith',
    'trinity broadcast network':            'Faith',
    'touched by an angel':                  'Faith',
    'camino al cielo':                      'Faith',
    'dove spirit of the heart land':        'Faith',
    'great american faith & living':        'Faith',
    'insp':                                 'Faith',
    'story television':                     'Faith',
    'uptv':                                 'Faith',

    # ── Food ─────────────────────────────────────────────────────────────────
    'new kfood':                            'Food',
    "america's test kitchen":               'Food',
    'bbc food':                             'Food',
    'bizarre foods with andrew zimmern':    'Food',
    "cook's country":                       'Food',
    'come dine with me':                    'Food',
    'great british menu':                   'Food',
    "cook's country channel":               'Food',
    'pbs food':                             'Food',
    'drool':                                'Food',
    'so yummy':                             'Food',
    'sweet escapes':                        'Food',
    'the emeril lagasse channel':           'Food',
    'the jamie oliver channel':             'Food',
    'the jaime oliver channel':             'Food',
    'saborear tv':                          'Food',
    'filmrise concursos de cocina':         'Food',
    'concursos de cocina':                  'Food',
    'pluto tv food':                        'Food',
    'filmrise food':                        'Food',
    'the great british baking channel':     'Food',
    'crema.tv':                             'Food',
    'love wine':                            'Food',

    # ── Game Shows ───────────────────────────────────────────────────────────
    'deal or no deal':                      'Game Shows',
    'gametvgo':                             'Game Shows',
    'impossible - quiz show':              'Game Shows',
    'supermarket sweep':                    'Game Shows',
    "are you smarter than a 5th grader?":  'Game Shows',

    # ── Gaming ───────────────────────────────────────────────────────────────
    'esr':                                  'Gaming',
    'gameplay minecraft':                   'Gaming',
    'gameplay roblox':                      'Gaming',
    'estrella games':                       'Gaming',
    'dungeons & dragons adventures':        'Gaming',
    'jacksepticeye':                        'Gaming',
    'lazarbeam':                            'Gaming',
    'mrbeast':                              'Gaming',
    'prestonplayz':                         'Gaming',
    'team liquid':                          'Gaming',
    'skwad':                                'Gaming',

    # ── History ──────────────────────────────────────────────────────────────
    'royalworld - nobility & dynasties':    'History',
    'historia':                             'History',
    'desimpedidos':                         'Sports',
    'gg good game':                         'Gaming',
    'canal do artesanato':                  'Home & DIY',
    'cine retro':                           'Movies',
    'history & warfare now':                'History',
    'history 365':                          'History',
    'history film channel':                 'History',
    'military heroes':                      'History',
    'modern marvels presented by history':  'History',
    'true history':                         'History',
    'the curse of oak island':              'History',
    'the unxplained with william shatner':  'History',
    'unidentified':                         'History',
    'declassified':                         'History',

    # ── Home & DIY ───────────────────────────────────────────────────────────
    'at home with family handyman':         'Home & DIY',
    'bbc home & garden':                    'Home & DIY',
    'craftsytv':                            'Home & DIY',
    'gardening with monty don':             'Home & DIY',
    'the design network':                   'Home & DIY',
    'this old house':                       'Home & DIY',
    'tiny house nation':                    'Home & DIY',
    'welcome home':                         'Home & DIY',
    'property brothers':                    'Home & DIY',
    'property brothers channel':            'Home & DIY',
    'flipping nation':                      'Home & DIY',
    'grand designs':                        'Home & DIY',
    'my first place':                       'Home & DIY',
    'nbc lx home':                          'Home & DIY',
    'tastemade home':                       'Home & DIY',
    '5-minute crafts':                      'Home & DIY',
    'home.made.nation':                     'Home & DIY',
    'homeful':                              'Home & DIY',
    'ideas en 5 minutos':                   'Home & DIY',
    'lx home streaming':                    'Home & DIY',
    'made it myself tv':                    'Home & DIY',
    'homes under hammer':                   'Home & DIY',
    'garden with monty don':               'Home & DIY',
    'million dollar dream home':           'Home & DIY',
    'how to':                              'Home & DIY',
    'how-to':                              'Home & DIY',
    'diy art':                             'Home & DIY',
    'nesting tv':                          'Home & DIY',

    # ── Horror ───────────────────────────────────────────────────────────────
    'terrified':                            'Horror',
    'ghost dimension':                      'Horror',
    'ghost hunters':                        'Horror',
    'ghost hunters channel':                'Horror',
    'ghosts are real':                      'Horror',
    'ghost stories':                        'Horror',
    'the walking dead channel':             'Horror',
    'the walking dead universe':            'Horror',
    'beyond belief':                        'Horror',
    'beyond paranormal':                    'Horror',
    'paranormal files':                     'Horror',
    'paranormal chronicles':                'Horror',       # Plex has no genre; LG says Reality TV
    'screams tv':                           'Horror',
    'universal monsters':                   'Horror',
    'van helsing':                          'Horror',
    'amc thrillers':                        'Horror',
    'trailers from hell':                   'Horror',
    'watch it scream':                      'Horror',
    'dread tv':                             'Horror',
    'frightflix':                           'Horror',
    'filmrise horror':                      'Horror',
    'horror by alter':                      'Horror',
    'horror stories':                       'Horror',
    'scream factory tv':                    'Horror',
    'screambox tv':                         'Horror',
    'haunt tv':                             'Horror',
    'haunttv':                              'Horror',
    'dark matter tv':                       'Horror',
    'gritos tv':                            'Horror',
    'mi miedo canal':                       'Horror',
    'scares by shudder':                    'Horror',
    'the dead files':                       'Horror',
    'cine de horror':                       'Horror',
    'the walking dead en español':          'Horror',
    'the walking dead espanol':             'Horror',
    'monsters are real':                    'Horror',
    'pluto tv paranormal':                  'Horror',
    'pluto tv terror':                      'Horror',
    'pluto tv halloween':                   'Horror',
    'dark shadows':                         'Horror',
    'beyond belief: fact or fiction':       'Horror',

    # ── International ────────────────────────────────────────────────────────
    'afrolandtv':                           'International',
    'aliwko':                               'International',
    'amasian tv':                           'International',
    'asiancrush':                           'International',
    'jubao':                                'International',
    'mhz now':                              'International',
    'nolly africa hd':                      'International',
    'shemaroo bollywood':                   'International',
    'alpha etc punjabi':                    'International',
    'rai italia':                           'International',
    'rtp açores':                           'International',
    'rtp mundo':                            'International',
    'tv5monde':                             'International',
    'zee anmol':                            'International',
    'zee bangla':                           'International',
    'zee bollywood':                        'International',
    'zee cinema':                           'International',
    'zee cinemalu':                         'International',
    'zee classic':                          'International',
    'zee kannada':                          'International',
    'zee keralam':                          'International',
    'zee marathi':                          'International',
    'zee punjabi':                          'International',
    'zee talkies':                          'International',
    'zee tamil':                            'International',
    'zee telugu':                           'International',
    'zee tv':                               'International',
    'zee world':                            'International',
    'zing':                                 'International',
    'afroland african':                     'International',

    # ── Kids ─────────────────────────────────────────────────────────────────
    # Note: "Kids TV", "Kidz Bop TV", "Kung Fu Movies" and similar are caught
    # by the call-sign regex (K/W + 3 alpha chars) and routed to Local News
    # incorrectly — explicit overrides are required.
    'disney channel':                       'Kids',
    'disney xd':                            'Kids',
    'nickelodeon':                          'Kids',
    'teennick':                             'Kids',
    'kids tv':                              'Kids',
    'kidoodletv canada':                    'Kids',
    'kidz bop tv':                          'Kids',
    'ok gamer':                             'Gaming',
    'beyblade':                             'Kids',
    'pokémon':                              'Kids',
    'super mario':                          'Kids',
    'super mario bros.':                    'Kids',
    'tmnt':                                 'Kids',
    'transformers':                         'Kids',
    'he-man & the masters of the universe': 'Kids',
    'dinos 24/7':                           'Kids',
    'kiddo+':                               'Kids',
    'toon goggles en español':              'Kids',
    'sonic':                                'Kids',
    'sonic the hedgehog':                   'Kids',
    'the lego channel':                     'Kids',

    # ── Lifestyle ────────────────────────────────────────────────────────────
    'fashiontv':                            'Lifestyle',
    'growthday network':                    'Lifestyle',
    'tony robbins network':                 'Lifestyle',
    'backstage':                            'Lifestyle',
    'antiques road trip':                   'Lifestyle',
    'pbs antiques roadshow':                'Lifestyle',
    'omstars tv':                           'Lifestyle',
    'more u':                               'Lifestyle',
    'antiques roadshow':                    'Lifestyle',
    'the bob ross channel':                 'Lifestyle',
    'the martha stewart channel':           'Lifestyle',
    'zenlife by stingray':                  'Ambiance',
    'the hotel inspector':                  'Lifestyle',
    'escape to the country':                'Lifestyle',
    "women's wellness by commune":          'Lifestyle',
    'outdoor channel':                      'Outdoors',
    'cleo tv':                              'Lifestyle',
    'cleotv':                               'Lifestyle',
    'dabl':                                 'Lifestyle',
    'the nest':                             'Lifestyle',
    'fyi':                                  'Lifestyle',
    'latv':                                 'Latino',
    'pluto tv hispanic favorites':          'Latino',       # English-language, Hispanic Heritage Month
    'wwe superstar central':               'Sports',
    'journy tv':                            'Travel',
    'amazon live':                          'Shopping',

    # ── Latino ───────────────────────────────────────────────────────────────
    'américa teve':                         'Latino',
    'america teve':                         'Latino',
    'rcn más':                              'Latino',
    'rcn mas':                              'Latino',
    'vr+':                                  'Latino',
    'única tv':                             'Latino',
    'única  tv':                            'Latino',
    'unica tv':                             'Latino',
    'box cinema':                           'Latino',
    'el rey rebel':                         'Latino',
    'latino vibes':                         'Latino',
    'todo cine':                            'Latino',
    'cine de oro':                          'Movies',
    'grandes parejas':                      'Latino',
    '4uv':                                  'Entertainment',
    'éxitos del momento':                   'Latino',
    'caracol mix':                          'Latino',
    'aqui y ahora':                         'Latino',
    'aquí y ahora':                         'Latino',
    'canela.tv narco-drama':               'Latino',
    'centro america tv':                    'Latino',
    'comercio tv':                          'Latino',
    'estrella':                             'Latino',
    'nuestra tele':                         'Latino',
    'pasiones':                             'Latino',
    'telefe':                               'Latino',
    'televisión dominicana':                'Latino',
    'tr3s':                                 'Latino',
    'novelas y dramas':                     'Latino',
    'canela.tv hollywood y mas':           'Latino',
    # Spanish channels misplaced outside Latino
    'apostarías por mí: multicámaras':     'Latino',
    'cinépolis channel':                    'Latino',
    'csi en español':                       'Latino',
    'filmex acción':                        'Latino',
    'freetv acción':                        'Latino',
    'freetv accion':                        'Latino',
    'freetv sureño':                        'Latino',
    # FreeTV (Mexico) family: all Spanish-language, keep them together
    # (Roku labels some Entertainment, free_networks sends no genre).
    'freetv asia':                          'Latino',
    'freetv banda':                         'Latino',
    'freetv clásico':                       'Latino',
    'freetv drama':                         'Latino',
    'freetv estelar':                       'Latino',
    'freetv hits':                          'Latino',
    'freetv horror':                        'Latino',
    'freetv live':                          'Latino',
    'freetv terror':                        'Latino',
    'teleonce america':                     'Latino',
    'homeful en español':                   'Latino',
    'nosey escándalos':                     'Latino',
    'runtime sangre fría':                  'Latino',
    'todo novelas más pasiones':            'Latino',
    'todo novelas mas pasiones':            'Latino',
    'azteca internacional':                 'Latino',
    'latination':                           'Latino',
    'trace latina':                         'Music',

    # ── Local News ───────────────────────────────────────────────────────────
    # The call-sign regex (W/K + 3 alpha + non-alpha) catches non-news channels
    # whose names happen to start with W or K — override them explicitly:
    'kung fu movies':                       'Action & Adventure',
    'wild west tv':                         'Westerns',
    'west':                                 'Westerns',
    'wine watches & whiskey':               'Lifestyle',
    'witz comedy tv':                       'Comedy',
    'witz-comedy tv':                       'Comedy',
    'wild oceans':                          'Nature',
    'witz comedy':                          'Comedy',
    # Stations that don't match the call-sign or network patterns above
    '9&10 news northern michigan':          'Local News',
    '12 news beaumont tx':                  'Local News',
    'erie news now':                        'Local News',
    'news center maine nbc portland-bangor me': 'Local News',
    'newsday tv long island ny':            'Local News',
    'onnj on new jersey':                   'Local News',
    'localish':                             'Local News',
    # Paramount+ Channels; the call-sign guess reads "Kids" as a station.
    'kids & family fun':                    'Kids',
    'fox 11 green bay wi 2':                'Local News',
    'fox 9 steubenville oh':                'Local News',
    'fox45 wbff baltimore':                 'Local News',
    'fox47 news lansing (wsym)':            'Local News',
    'fox 25 oklahoma city ok':              'Local News',
    'fox 26 fresno ca':                     'Local News',
    'action news jax (cbs47 / fox30)':      'Local News',
    'atlanta news first':                   'Local News',
    'boston 25 news':                       'Local News',   # Roku's name for the same WFXT feed
    'boston 25 news (fox)':                 'Local News',
    'channel 3 eyewitness news':            'Local News',
    'cleveland 19 news plus':               'Local News',
    'local 12 cincinnati oh':               'Local News',
    'local now':                            'Local News',
    'news 3 nbc las vegas nv':              'Local News',
    'news 4 san antonio tx':                'Local News',
    'news 4 tucson (kvoa)':                 'Local News',
    'news 9 oklahoma city ok':              'Local News',
    'news on 6 tulsa ok':                   'Local News',
    'news10nbc rochester ny':               'Local News',
    'newschannel 13 albany ny':             'Local News',
    'spectrum news+':                       'Local News',
    'tampa bay 28':                         'Local News',
    'tmj4 news milwaukee':                  'Local News',
    'wbtv news':                            'Local News',
    'wbtv news 3':                          'Local News',
    'wcnc':                                 'Local News',
    'wn charlotte':                         'Local News',
    'wral news+ raleigh-durham':            'Local News',
    'wsmv 4 news':                          'Local News',
    'wsoc charlotte':                       'Local News',
    '10 nbc wjar providence ri':            'Local News',
    '6 news nbc johnstown pa':              'Local News',
    'apple valley news now':                'Local News',
    'argus news':                           'Local News',
    'ksl-tv -5 salt lake city ut':          'Local News',
    'news22 abc dayton oh':                 'Local News',
    'news 22 abc dayton oh':                'Local News',

    # ── Movies ───────────────────────────────────────────────────────────────
    'fubo movies':                          'Movies',
    'maverick black cinema':                'Movies',
    'midnight pulp':                        'Movies',
    'encore+':                              'Movies',
    'free movies plus':                     'Movies',
    'outflix movies':                       'Movies',
    'lifetime movie favorites':             'Movies',
    'new kmovies':                          'Movies',
    'the asylum':                           'Movies',
    'universal movies':                     'Movies',
    'family movie classics':                'Movies',
    'fetv':                                 'Movies',
    'great american family':               'Movies',
    'hallmark family':                      'Movies',
    'fmc':                                  'Movies',
    'fxm':                                  'Movies',
    'hallmark mystery':                     'Movies',
    'lmn':                                  'Movies',
    'paramount+ with showtime':             'Movies',
    'shoxbet':                              'Movies',
    'showtime 2':                           'Movies',
    'showtime extreme':                     'Movies',
    'showtime next':                        'Movies',
    'showtime showcase':                    'Movies',
    'showtime women':                       'Movies',
    'starz':                                'Movies',
    'starz edge':                           'Movies',
    'starz encore':                         'Movies',
    'starz encore espanol':                 'Movies',
    'starz inblack':                        'Movies',
    'pixl':                                 'Movies',

    # ── Music ────────────────────────────────────────────────────────────────
    'saga music haryanvi':                  'Music',
    'saga music':                           'Music',
    'yrf music':                            'Music',
    'axs tv':                               'Music',
    'bet jams':                             'Music',
    'bet soul':                             'Music',
    'cmt':                                  'Music',
    'hot country':                          'Music',
    'mtv':                                  'Music',
    'mtv2':                                 'Music',
    'mtvu':                                 'Music',
    'nickmusic':                            'Music',
    'vh1':                                  'Music',
    'flashback 70s':                        'Music',
    'remember the 80s':                     'Music',
    'pop adult':                            'Music',
    'ghaint punjab':                        'Music',
    'smooth jazz':                          'Music',
    'easy listening':                       'Music',
    'classic rock':                         'Music',
    'hit list':                             'Music',
    'hip-hop/r&b':                          'Music',
    'qwest tv':                             'Music',
    'k-asmr':                               'Music',
    'euro hits - vidaa':                    'Music',
    'def jam':                              'Music',
    'circle country':                       'Music',
    'billboard tv':                         'Music',
    'revolt mixtape':                       'Music',
    'circle':                               'Music',
    'stingray holidayscapes':               'Ambiance',
    'allhiphop':                            'Music',
    'time2rlx':                             'Ambiance',

    # ── Ambiance ─────────────────────────────────────────────────────────────
    # Seasonal Yule-log loop; Pluto only files it under the rotating
    # "Christmas In July" promo bucket, so no genre reaches us upstream.
    'festive fireplace':                    'Ambiance',
    'roku fireside':                        'Ambiance',

    # ── Nature ───────────────────────────────────────────────────────────────
    'bbc travel':                           'Travel',
    'gousa tv':                             'Travel',
    "cesar's pack leader tv":              'Nature',
    'earthxtra':                            'Nature',
    'go wild':                              'Nature',
    'pbs nature':                           'Nature',
    'real wild':                            'Nature',
    'love nature 4k':                       'Nature',
    'evolution earth':                      'Nature',
    'dog whisperer':                        'Nature',
    'nat geo sharks':                       'Nature',
    'wild nature':                          'Nature',
    'paws and claws':                       'Nature',
    'paws & claws':                         'Nature',
    'love pets':                            'Nature',
    'unleashed by dogtv':                   'Nature',
    'lucky dog':                            'Nature',
    'rovr pets':                            'Nature',
    'samsung wild life':                    'Nature',
    'the pet collective':                   'Nature',
    'inwild':                               'Nature',
    'barktv':                               'Nature',
    'the wicked tuna channel':              'Nature',
    'wicked tuna':                          'Nature',
    'naturaleza':                           'Nature',
    'naturaleza salvaje':                   'Nature',
    'love nature en español':               'Nature',
    'love nature en espanol':               'Nature',
    'love nature spanish':                  'Nature',
    'curiosity animales':                   'Nature',
    'river monsters':                       'Nature',
    'people are awesome':                   'Entertainment',
    'space live powered by sen':            'Science',
    'adventure earth':                      'Nature',
    'terra mater wild':                     'Nature',
    'weather spy':                          'News',

    # ── News ─────────────────────────────────────────────────────────────────
    'the young turks':                      'News',
    'roi tv':                               'News',
    'cna':                                  'News',
    'the grio':                             'News',
    'the prof g channel':                   'News',
    'fox business network':                 'News',
    'fox weather':                          'News',
    'the first':                            'News',
    'weatherspy':                           'News',
    'cnn originals':                        'News',
    'reuters 60':                           'News',
    "real america's voice":                 'News',
    'spot on news':                         'News',
    'telemundo al dia':                     'News',
    '60 minutes':                           'News',
    'today all day':                        'News',
    'usa today':                            'News',
    'cheddar news':                         'News',
    'american stories network':             'News',
    'thegrio':                              'News',
    'noticias telemundo ahora':             'News',
    'telemundo al día':                     'News',
    'rcn noticias':                         'News',
    'bloomberg originals':                  'News',
    'milenio television':                   'News',
    'nbclx':                                'News',

    # ── Outdoors ─────────────────────────────────────────────────────────────
    'giddy up tv':                          'Westerns',
    'mlb channel':                          'Sports',
    'nfl channel':                          'Sports',
    'absinthe tv':                          'Sports',
    'the ringer from spotify':              'Sports',
    'wild tv':                              'Outdoors',
    'rvtv':                                 'Outdoors',
    'the boat show':                        'Outdoors',
    'yachting tv':                          'Outdoors',
    'game & fish tv':                       'Outdoors',
    'hunt fish tv':                         'Outdoors',
    'pursuit':                              'Outdoors',
    'pursuit channel':                      'Outdoors',
    'pursuit up':                           'Outdoors',
    'pursuitup':                            'Outdoors',
    'field & stream tv':                    'Outdoors',
    'world fishing network':                'Outdoors',
    'h2o tv':                               'Outdoors',
    'h20 tv':                               'Outdoors',
    'waypoint':                             'Outdoors',
    'sport fishing tv':                     'Outdoors',

    # ── Reality TV ───────────────────────────────────────────────────────────
    "america's got talent":                 'Reality TV',
    'bad girls club':                       'Reality TV',
    'reality gone wild':                    'Reality TV',
    'the biggest loser':                    'Reality TV',
    'the apprentice':                       'Reality TV',
    'the osbournes':                        'Reality TV',
    'the girls next door':                  'Reality TV',
    'bondi rescue':                         'Reality TV',
    'highway thru hell':                    'Reality TV',
    'fear factor':                          'Reality TV',
    'fear factor usa':                      'Reality TV',
    'wipeout extra':                        'Reality TV',
    'wipeout xtra':                         'Reality TV',
    'wipeoutxtra':                          'Reality TV',
    'confess by nosey':                     'Reality TV',
    'best of dr. phil':                     'Reality TV',
    'judge nosey':                          'Reality TV',
    'nosey':                                'Reality TV',
    'divorce court':                        'Reality TV',
    'dr. phil':                             'Reality TV',
    'judge faith':                          'Reality TV',
    'paternity court':                      'Reality TV',
    'the doctors':                          'Reality TV',
    'bravo vault':                          'Reality TV',
    'intervention':                         'Reality TV',
    'little women: la':                     'Reality TV',
    'duck dynasty by a&e':                 'Reality TV',
    'ice road truckers':                    'Reality TV',
    'ink master':                           'Reality TV',
    'perform by lifetime':                  'Reality TV',
    'perform':                              'Reality TV',  # Lifetime's dance-reality FAST channel, not sports
    'real housewives vault':                'Reality TV',
    'ice pilots nwt (en español)':          'Reality TV',
    'la fiebre del jade':                   'Reality TV',
    'hoarders':                             'Reality TV',
    'pluto tv tough jobs':                  'Reality TV',
    'dog vs duck':                          'Reality TV',
    'paranormal state':                     'Reality TV',
    '5 trucking hell':                      'Reality TV',
    '5 emergency rescue':                   'Reality TV',
    'u&real heroes':                        'Reality TV',

    # ── Sci-Fi ───────────────────────────────────────────────────────────────
    'dark matter':                          'Sci-Fi',
    'bbc sci-fi':                           'Sci-Fi',
    'continuum':                            'Sci-Fi',
    'filmrise sci-fi':                      'Sci-Fi',
    'farscape':                             'Sci-Fi',
    'stargate by mgm':                      'Sci-Fi',
    'the outer limits':                     'Sci-Fi',
    'z nation':                             'Sci-Fi',
    'classic doctor who':                   'Sci-Fi',
    'ancient aliens':                       'Sci-Fi',
    'mysterious worlds':                    'Sci-Fi',
    'unxplained zone':                      'Sci-Fi',
    'comet':                                'Sci-Fi',
    'alien nation':                         'Sci-Fi',
    'alien nation by dust':                 'Sci-Fi',
    'doctor who classic':                   'Sci-Fi',
    'andromeda':                            'Sci-Fi',
    'scifi world':                          'Sci-Fi',

    # ── Science ──────────────────────────────────────────────────────────────
    'curiosity now':                        'Science',
    'cosmic frontiers':                     'Science',
    'mythbusters':                          'Science',
    'pluto tv science':                     'Science',
    'robot wars by mech+':                  'Science',
    'startalk':                             'Science',
    'startalk tv':                          'Science',
    'popular science':                      'Science',
    'nasa+':                                'Science',
    'air & space':                          'Science',
    'space series':                         'Science',

    # ── Shopping ─────────────────────────────────────────────────────────────
    'hsn':                                  'Shopping',
    'qvc':                                  'Shopping',
    'qvc2':                                 'Shopping',
    'shop lc':                              'Shopping',
    'shoplc':                               'Shopping',
    'jtv jewelry love':                     'Shopping',
    'shop tv':                              'Shopping',

    # ── Sports ───────────────────────────────────────────────────────────────
    'telemundo / peacock':                  'Sports',   # FIFA World Cup 2026 (es)
    'willow tv':                            'Sports',
    'willow xtra':                          'Sports',
    'unbeaten':                             'Sports',
    'perfect game tv':                      'Sports',
    'formula 1 tv':                         'Sports',
    'motogp tv':                            'Sports',
    'mtrspt1':                              'Sports',
    'victory plus national':                'Sports',
    'acc digital network':                  'Sports',
    'acc network':                          'Sports',
    'big 12 studios':                       'Sports',
    'big12 studios':                        'Sports',
    'big ten network':                      'Sports',
    'big ten network 4k':                   'Sports',
    'big ten network alternate 2':          'Sports',
    'big ten network alternate 3':          'Sports',
    'big ten network alternate 4':          'Sports',
    'cincinnati reds':                      'Sports',
    'cleveland guardians':                  'Sports',
    'flohockey':                            'Sports',
    'fox soccer plus':                      'Sports',
    'fs1 4k':                               'Sports',
    'game+':                                'Sports',
    'trace sport stars':                    'Sports',
    'hbcu go':                              'Sports',
    # free_networks sub-networks with no upstream genre (beond, mansa,
    # sotal partners, freetv), plus two Plex strays. Siblings where known.
    'adrenaline tv+':                       'Sports',
    'beondtv':                              'Entertainment',
    'black enterprise streaming network':   'News',
    'buzzfeed celeb':                       'Lifestyle',
    'coffee with america':                  'Lifestyle',
    'dr. joe tv':                           'Lifestyle',
    'entrepreneur tv':                      'News',
    'feva tv':                              'Entertainment',
    'hbcu':                                 'Sports',
    'health hero network':                  'Lifestyle',
    'hunting and fishing club tv':          'Outdoors',
    'lovin dubai':                          'Travel',
    'manifest tv':                          'Lifestyle',
    'miami tv fashion':                     'Lifestyle',
    'popcorn central':                      'Entertainment',
    'skull bound tv':                       'Sports',
    'stash tv black stories':               'Movies',
    'stash tv screams and scares':          'Horror',
    'strangely addicting':                  'Reality TV',
    'tasty':                                'Food',
    'tidpix':                               'Movies',
    'united fight alliance':                'Sports',
    'young hollywood':                      'Entertainment',
    'god tv':                               'Faith',
    'pluto tv mistletoe':                   'Movies',
    'crackling fireplace':                  'Ambiance',
    'jomboy media':                         'Sports',
    'pbr ridepass':                         'Sports',
    'playerstv':                            'Sports',
    'racer network':                        'Sports',
    'roar':                                 'Sports',
    'sec network':                          'Sports',
    'the fight network':                    'Sports',
    'billiard tv':                          'Sports',
    'cbs sports hq':                        'Sports',
    'combate global mma':                   'Sports',
    'draftkings network':                   'Sports',
    "espn8: the ocho":                      'Sports',
    'fifa+':                                'Sports',
    'fifa +':                               'Sports',
    'fox sports':                           'Sports',
    'fanduel tv extra':                     'Sports',
    'golfpass':                             'Sports',
    'msg sportszone':                       'Sports',
    'milb':                                 'Sports',
    'nbc sports now':                       'Sports',
    'nesn nation':                          'Sports',
    'pac-12 insider':                       'Sports',
    'pickleballtv':                         'Sports',
    'pickletv':                             'Sports',
    'roku sports channel':                  'Sports',
    'slvr':                                 'Sports',
    'surfer tv':                            'Sports',
    'sportsgrid':                           'Sports',
    'stadium':                              'Sports',
    'tna wrestling':                        'Sports',
    'team usa tv':                          'Sports',
    'the jim rome show':                    'Sports',
    'the nba channel':                      'Sports',
    'ufc':                                  'Sports',
    'unbeaten sports channel':              'Sports',
    'victory+':                             'Sports',
    "women's sports network":               'Sports',
    'world poker tour':                     'Sports',
    "yahoo! sports network":                'Sports',
    'bein sports xtra':                     'Sports',
    'bein sports xtra en español':          'Sports',
    'fubo sports network':                  'Sports',
    'wnba on ion':                          'Sports',
    't2':                                   'Sports',
    'pfl':                                  'Sports',
    'pga tour':                             'Sports',
    'american ninja warrior':               'Sports',
    'sports first - stream free now':       'Sports',
    'real madrid tv':                       'Sports',
    'rugbypass tv':                         'Sports',
    'nascar channel':                       'Sports',
    'motogp':                               'Sports',
    'monster jam':                          'Sports',
    'f1 tv':                                'Sports',
    'speed sport 1':                        'Sports',
    'flohockey 24/7':                       'Sports',
    'floracing':                            'Sports',
    'floracing 24/7':                       'Sports',
    'acl cornhole tv':                      'Sports',
    'bkfctv':                               'Sports',
    'bkfc tv espanol':                      'Sports',
    'dp tour':                              'Sports',
    'hersphere':                            'Drama',    # Lionsgate movies + dramedies, not sports
    'msg national':                         'Sports',
    'msgsn national':                       'Sports',
    'for the fans':                         'Sports',
    'gopro tv':                             'Sports',
    'hi-yah!':                              'Sports',
    'lacrosse tv':                          'Sports',
    'top barca english':                    'Sports',
    'uefa champions league':                'Sports',
    'racer':                                'Sports',
    'zona tudn':                            'Sports',
    'canela.tv deportes':                   'Sports',
    'itv deportes':                         'Sports',
    'telemundo deportes ahora':             'Sports',
    'fox deportes':                         'Sports',
    'combatv':                              'Sports',
    'cg mma en español':                    'Sports',
    'lucha plus':                           'Sports',
    'lucha libre aaa':                      'Sports',

    # ── Travel ───────────────────────────────────────────────────────────────
    'envoy tv':                             'Travel',
    'journy':                               'Travel',
    'travel + adventure':                   'Travel',
    'travel and adventure':                 'Travel',
    'tastemade travel':                     'Travel',
    'gotraveler':                           'Travel',
    'intravel':                             'Travel',
    'a new life in the sun':                'Travel',
    'nomadlife.tv':                         'Travel',

    # ── True Crime ───────────────────────────────────────────────────────────
    'court tv':                             'True Crime',
    'law & crime':                          'True Crime',
    'crime beat tv':                        'True Crime',
    'crime thrillher':                      'True Crime',
    'ion mystery':                          'True Crime',
    'pluto tv crime drama':                 'True Crime',
    'mhz mysteries':                        'True Crime',
    'crimeflix - free crime tv that\'ll keep you hooked': 'True Crime',
    'lapd: life on the beat':               'True Crime',
    'the fbi':                              'True Crime',
    'the fbi files':                        'True Crime',
    'the new detectives':                   'True Crime',
    "sheriffs: el dorado county":           'True Crime',
    'i  (almost) got away with it':         'True Crime',
    'introuble':                            'True Crime',
    'introuble hd':                         'True Crime',
    'locked up abroad':                     'True Crime',
    'forensic files':                       'True Crime',
    'xumo free crime tv':                   'True Crime',
    'crimen':                               'True Crime',
    'crímenes verdaderos':                  'True Crime',
    'crimenes verdaderos':                  'True Crime',
    'crímenes imperfectos':                 'True Crime',
    'crimenes imperfectos':                 'True Crime',
    'delito':                               'True Crime',
    'investiga':                            'True Crime',
    'misterios sin resolver':               'True Crime',
    'todo crimen':                          'True Crime',
    'zona investigación':                   'True Crime',
    'zona investigacion':                   'True Crime',
    'zona investigación tv':               'True Crime',
    'zona investigacion tv':               'True Crime',
    'badge tv':                             'True Crime',
    'a&e':                                  'True Crime',
    'justice central':                      'True Crime',
    'start tv':                             'True Crime',

    # ── Westerns ─────────────────────────────────────────────────────────────
    'the rifleman':                         'Westerns',
    'wanted: dead or alive':                'Westerns',
    'death valley days':                    'Westerns',
    'lone star':                            'Westerns',
    'outlaw':                               'Westerns',
    'bonanza-billies tv':                   'Westerns',
    'the young riders':                     'Westerns',
    'life and legend of wyatt earp':        'Westerns',
    'cowboy movie channel':                 'Westerns',
    'grit':                                 'Westerns',
    'grit xtra':                            'Westerns',
    'old west tv':                          'Westerns',
    'rawhide':                              'Westerns',
    'grjngo - películas del oeste':         'Westerns',
    'grjngo - peliculas del oeste':         'Westerns',

    # Amazon Prime Free and Sling Freestream category audit (June 2026)
    '50 cent action':                       'Action & Adventure',
    'action plus':                          'Action & Adventure',
    'danger tv':                            'Action & Adventure',
    'bewitched':                            'Classic TV',
    'green acres':                          'Classic TV',
    'mr bean live action':                  'Comedy',
    'rifftrax':                             'Comedy',
    'the real mccoys':                      'Classic TV',
    'the stand-up channel':                 'Comedy',
    'the three stooges +':                  'Classic TV',
    'the three stooges+':                   'Classic TV',
    'mayday: air disaster':                 'Documentary',
    'bold and the beautiful':               'Drama',
    'the sherlock holmes channel':          'Drama',
    'weeds/nurse jackie':                   'Drama',
    'dove tv':                              'Faith',
    'jewish life television':               'Faith',
    'pureflix tv':                          'Faith',
    '$100000 pyramid':                     'Game Shows',
    'match game / press your luck':         'Game Shows',
    'dungeons & dragons':                   'Gaming',
    'graystillplays':                       'Gaming',
    'preston & brianna':                    'Gaming',
    'thinknoodles':                         'Gaming',
    'historian':                            'History',
    'paranormal files channel':             'Horror',
    'estrella tv':                          'Latino',
    'estrellatv':                           'Latino',
    'las 3 marias':                         'Latino',
    'max latino east':                      'Latino',
    '6abc philadelphia':                    'Local News',
    'filmrise action':                      'Action & Adventure',
    'filmrise music':                       'Music',
    'non-stop 90s':                         'Music',
    'stingray naturescape':                 'Ambiance',
    'stingray spa':                         'Ambiance',
    'earth day 365':                        'Nature',
    'prof g channel':                       'News',
    'yahoo finance live':                   'News',
    'all weddings we tv':                   'Reality TV',
    'all-out alaska':                       'Reality TV',
    'fear factor: powered by banijay':      'Reality TV',
    'judge & jury':                         'Reality TV',
    'judy justice':                         'Reality TV',
    'personal injury court':                'Reality TV',
    'wipeout':                              'Reality TV',
    'air & space channel':                  'Science',
    'cw presents wwe nxt':                  'Sports',
    'dp world tour':                        'Sports',
    'hbcugo':                               'Sports',
    'hersphere by lionsgate':               'Drama',
    'motorvision – deutsch':                'Automotive',
    'motorvision – english':                'Automotive',
    'nba':                                  'Sports',
    'pro league network':                   'Sports',
    'si tv':                                'Sports',
    'watch aew':                            'Sports',
    "america's dumbest criminals":        'True Crime',
    'dr g medical examiner':                'True Crime',
    'fox justice':                          'True Crime',
    'love kills':                           'True Crime',
    'the life and legend of wyatt earp':    'Westerns',

    # ── FreeCast category audit (June 2026) ──────────────────────────────────
    # English-language channels parked in Entertainment/International/etc. with a
    # clear genre home per their upstream description.
    'law & crime rewind':                   'True Crime',
    'crime & justice':                      'True Crime',
    'real crime uncovered':                 'True Crime',
    'crime & evidence':                     'True Crime',
    'newsmax2':                             'News',
    'yahoo finance':                        'News',
    'property & reno':                      'Home & DIY',
    'novo comedy':                          'Comedy',
    'ace tv':                               'Action & Adventure',
    'retro tv':                             'Classic TV',
    'the loop':                             'Classic TV',
    'silverspur tv':                        'Westerns',
    'icowboy tv':                           'Westerns',
    'iscifi tv2':                           'Sci-Fi',
    'gusto tv':                             'Food',
    'nost':                                 'Movies',
    'horror machine':                       'Horror',
    'outdoor action tv':                    'Outdoors',
    'sport fishing':                        'Outdoors',
    'wired2fish tv':                        'Outdoors',
    'outside':                              'Outdoors',
    'trace urban':                          'Music',
    'golf network':                         'Sports',
    'automotion':                           'Automotive',
    'travel escapes':                       'Travel',
    'jetset network':                       'Travel',
    'drone tv':                             'Ambiance',

    # ── Category audit (June 2026) ───────────────────────────────────────────
    # NULL-category channels: scraper category was unrecognized and no override
    # existed. Each mapped to the category the same channel name already carries
    # in another (non-null) source instance; name-based call where it stands alone.
    'acorn tv mysteries':                   'Drama',
    'action hollywood movies':              'Action & Adventure',
    'allblk gems':                          'Entertainment',
    'american gladiators by mgm':           'Sports',
    'animation+':                           'Comedy',
    'anime 24/7':                           'Anime',
    'antiques roadshow uk':                 'Lifestyle',
    'asian drama':                          'Drama',
    'bbc earth':                            'Nature',
    'bbc game shows':                       'Game Shows',
    'buzzr':                                'Game Shows',
    'caught in providence':                 'True Crime',
    'celebrity name game':                  'Game Shows',
    'chef vs chef':                         'Food',
    'chip & jo: feels like home':           'Home & DIY',
    'boot':                                 'Sports',
    'combat war channel':                   'History',
    'cw forever':                           'Drama',
    'cw gold':                              'Drama',
    'ebony tv by lionsgate':                'Entertainment',
    'family feud':                          'Game Shows',
    'family feud classic':                  'Game Shows',
    'filmrise anime':                       'Anime',
    'filmrise british tv':                  'Movies',
    'filmrise drama':                       'Drama',
    'game show central':                    'Game Shows',
    'generation drama':                     'Drama',
    'gustotv':                              'Food',
    'hallmark movies & more':               'Movies',
    'history & warfare':                    'History',
    'history hit':                          'History',
    'home cooking':                         'Food',
    'hong kong fight club':                 'Sports',
    'iron chef':                            'Food',
    'love nature':                          'Nature',
    'magellantv wildest':                   'Nature',
    'military heroes presented by history': 'History',
    'modern innovations by history':        'History',
    'modern marvels by history':            'History',
    'movieitaly channel':                   'Movies',
    'new k.movies':                         'Movies',
    'no reservations':                      'Travel',
    'outersphere by lionsgate':             'Sci-Fi',
    'pbs travel':                           'Travel',
    'places & spaces':                      'Travel',
    'pocket.watch game-on':                 'Kids',
    'space & beyond':                       'Sci-Fi',
    'tastemade':                            'Food',
    'the price is right':                   'Game Shows',
    'the price is right: the barker era':   'Game Shows',
    'the repair shop':                      'Home & DIY',
    'tvb pearl drama':                      'Drama',
    'wildearth':                            'Nature',
    'hungry':                               'Food',
    'the celebrity name game channel':      'Game Shows',
    'world of love island':                 'Reality TV',
    'bachelor nation':                      'Reality TV',
    "i shouldn't be alive":                 'Documentary',
    'joysauce':                             'Entertainment',
    # Cross-source miscategorizations: same channel sat in the wrong bucket in
    # one or more sources — override forces every instance to its genre home.
    'crunchyroll':                          'Anime',
    'cbs sports golazo network':            'Sports',
    'x games tv':                           'Sports',
    'scripps sports network':               'Sports',
    'overtime':                             'Sports',
    'willow sports':                        'Sports',
    'toon goggles':                         'Kids',
    'teletubbies':                          'Kids',
    'like nastya':                          'Kids',
    'barbie and friends by mattel':         'Kids',
    'true and the rainbow kingdom':         'Kids',
    'dog the bounty hunter':                'Reality TV',
    'the judge judy channel':               'Reality TV',
    # Multi-category dedupe: same channel split across buckets by source —
    # unify each to the home its sibling/variant override already uses.
    'modern marvels':                       'History',
    'outersphere':                          'Sci-Fi',
    'motorvision':                          'Automotive',
    'dr. g: medical examiner':              'True Crime',
    'stingray cityscapes':                  'Ambiance',
    'stingray stargaze':                    'Ambiance',

    # ── Philo premium linear networks ────────────────────────────────────────
    # Philo exposes no channel genre, and these cable brands only exist on Philo,
    # so there's no scraper-provided category and no sibling to inherit from —
    # map them by name here (also fixes existing rows via the boot backfill).
    'discovery channel':                    'Documentary',
    'discovery life':                       'Reality TV',
    'animal planet':                        'Nature',
    'earthx':                               'Nature',
    'medical incredible':                   'Documentary',
    'american heroes channel':              'History',
    'investigation discovery':              'True Crime',
    'destination america':                  'Reality TV',
    'amc':                                  'Movies',
    'sundance tv':                          'Movies',
    'spooks (mi5)':                         'Drama',
    'hgtv':                                 'Home & DIY',
    'magnolia network':                     'Home & DIY',
    'magnolia selects':                     'Home & DIY',
    'architectural digest':                 'Home & DIY',
    'bon appétit':                          'Food',
    'tlc':                                  'Reality TV',
    'we tv':                                'Reality TV',
    'love & marriage':                      'Reality TV',
    'hot bench':                            'Reality TV',
    'ryan and friends':                     'Kids',
    'nost - the nostalgia network':         'Classic TV',
    'bet':                                  'Entertainment',
    'bet her':                              'Entertainment',
    'paramount network':                    'Entertainment',
    'pop tv':                               'Entertainment',
    'oprah winfrey network':                'Entertainment',
    'tv one':                               'Entertainment',
    'bbc america':                          'Entertainment',
    'logo':                                 'Entertainment',
    '365blk':                               'Entertainment',
    'the shade room':                       'Entertainment',
    'infast':                               'Entertainment',

    # ── Category audit (September 2026) ──────────────────────────────────────
    '123 go':                               'Entertainment',
    '123 go spanish':                       'Entertainment',
    '5 minute craft':                       'Home & DIY',
    'como dice el dicho':                   'Latino',
    'el señor de los cielos':               'Latino',
    'el senor de los cielos':               'Latino',
    'galanes':                              'Latino',
    'jajaja':                               'Comedy',
    'lo mejor de liga':                     'Sports',
    'nat geo predators':                    'Nature',
    'pequeños gigantes':                    'Latino',
    'rebelde':                              'Latino',
    'teenvee spanish':                      'Entertainment',
    'the incredible dr pol':                'Reality TV',
    'wnba on ion 1':                        'Sports',
    'wnba on ion 2':                        'Sports',
    'wnba on ion 3':                        'Sports',
    'kids movie club':                      'Kids',
    'boomerang':                            'Kids',
    'syfyhd':                               'Sci-Fi',
    'recipe tv':                            'Food',
    'kino':                                 'Movies',
    'whoa! that was wild':                  'Entertainment',
    'acc network hd':                       'Sports',
    'big 12':                               'Sports',
    'big ten network overflow 2':           'Sports',
    'big ten network overflow 3':           'Sports',
    'big ten network overflow 4':           'Sports',
    'btn hd':                               'Sports',
    'sec network hd':                       'Sports',
    'f1':                                   'Sports',
    'moto gp':                              'Sports',
    'fight network':                        'Sports',
    'tna':                                  'Sports',
    'stadium stream':                       'Sports',
    'cowboy channel':                       'Sports',
    'nash bridges channel':                 'Classic TV',
    'third watch':                          'Classic TV',
    'madtv':                                'Comedy',
    'mtv pluto tv':                         'Reality TV',
    'w3':                                    'Lifestyle',
    'ontv4u':                                'Shopping',
    # ── 2026-12-07 audit: channels with no upstream genre (NULL bucket) ─────
    'ironboar':                             'Reality TV',
    'live from zeam studios':               'Ambiance',
    'pluto tv rocky + creed':               'Movies',
    'shift tv':                             'Automotive',
    'eastenders':                           'Drama',
    'tribunal justice':                     'Entertainment',
    'vikings':                              'Action & Adventure',
    'santa tracker live':                   'Kids',
    'faithope':                             'Faith',
    'itn’s creatureverse':                  'Nature',
    "itn's creatureverse":                  'Nature',
    'yule log tv':                          'Ambiance',
    'cozi':                                 'Classic TV',
    'cozi tv':                              'Classic TV',
    'daystar television network':           'Faith',
    'house of creators':                    'Entertainment',
    # Bare network names, as imported playlists label them (no upstream genre).
    'cbc':                                  'Broadcast',
    'bbc one':                              'Broadcast',
    'itv1':                                 'Broadcast',
    'fox':                                  'Broadcast',
    'cbs':                                  'Broadcast',
    'abc':                                  'Broadcast',
    'cw':                                   'Broadcast',
    'cnbc':                                 'News',
    'discovery':                            'Documentary',
    'fuse':                                 'Music',
    'adult swim':                           'Comedy',
    'bravo':                                'Entertainment',
    'hbo':                                  'Movies',
    # ── 2026-12-07 full audit: names whose category disagreed across sources.
    # Majority of sources' genres (Entertainment/Latino not counted as votes);
    # ties settled from the channel descriptions.
    # Action & Adventure
    'wonderviz':                             'Action & Adventure',
    # Ambiance
    'nature moments':                        'Ambiance',
    'naturestream.tv':                       'Ambiance',
    'stingray cozy café':                    'Ambiance',
    # Anime
    'it’s anime':                            'Anime',
    # Automotive
    'discovery turbo hd':                    'Automotive',
    'donut':                                 'Automotive',
    'torque by history':                     'Automotive',
    'wheels & steel':                        'Automotive',
    # Classic TV
    "80's sitcom flashback":                 'Classic TV',
    'alf':                                   'Classic TV',
    'hasbro legends':                        'Classic TV',
    'that girl':                             'Classic TV',
    'the addams family':                     'Classic TV',
    # Comedy
    '40 y 20':                               'Comedy',
    'are we there yet?':                     'Comedy',
    'corner gas':                            'Comedy',
    'creator tv':                            'Comedy',
    'family ties':                           'Classic TV',
    'fluffy tv':                             'Comedy',
    'ghosts':                                'Comedy',
    'great comedy':                          'Classic TV',
    'hit sitcoms':                           'Classic TV',
    "it's showtime at the apollo":           'Comedy',
    'johnny carson tv':                      'Classic TV',
    "kim's convenience":                     'Comedy',
    'leave it to beaver':                    'Classic TV',
    'mythical 24/7':                         'Comedy',
    'nosotros los guapos':                   'Comedy',
    'pink panther':                          'Classic TV',
    'the dick van dyke show':                'Classic TV',
    'the ed sullivan show':                  'Classic TV',
    'una familia de diez':                   'Comedy',
    'vecinos':                               'Comedy',
    'whose line is it anyway':               'Comedy',
    # Documentary
    'discovering china':                     'Documentary',
    'docs & historias':                      'Documentary',
    # Drama
    '21 jump street':                        'Drama',
    'amor real':                             'Drama',
    'angelique':                             'Drama',
    'bbc drama classics':                    'Drama',
    'canal vix':                             'Drama',
    'cj enm k-stories':                      'Drama',
    'heartland classic':                     'Drama',
    'historias de corazón':                  'Drama',
    'in the heat of the night':              'Drama',
    'la fea mas bella':                      'Drama',
    'la rosa de guadalupe':                  'Drama',
    'los asesinatos de midsomer':            'Drama',
    'novelas de siempre':                    'Drama',
    'supernatural drama':                    'Drama',
    # Entertainment
    'bet pluto tv':                          'Entertainment',
    'cindie tv':                             'Entertainment',
    'et':                                    'Entertainment',
    'fairground ai tv':                      'Entertainment',
    'filmrise creators':                     'Entertainment',
    'in depth with graham bensinger':        'Entertainment',
    'jesser':                                'Entertainment',
    # Faith
    '3abn canada':                           'Faith',
    'christmas plus':                        'Faith',
    'dove channel':                          'Faith',
    'highway to heaven':                     'Faith',
    'pure flix tv':                          'Faith',
    # Food
    'best of bobby flay by food network':    'Food',
    'delicious eats by food network':        'Food',
    'emeril lagasse channel':                'Food',
    'great british baking channel':          'Food',
    'home cooking by food network':          'Food',
    'iron chef en español':                  'Food',
    'jamie oliver':                          'Food',
    # Game Shows
    'america says':                          'Game Shows',
    'bargain hunt':                          'Game Shows',
    # Gaming
    'esports edge':                          'Gaming',
    'fgteev':                                'Gaming',
    'unspeakable':                           'Gaming',
    # History
    'autentic history':                      'History',
    'history and warfare':                   'History',
    # Home & DIY
    'beach day':                             'Home & DIY',
    'chip & jo: feels like home by magnolia network': 'Home & DIY',
    'rustic retreats':                       'Home & DIY',
    'ultimate builds':                       'Home & DIY',
    # Horror
    'fearstream':                            'Horror',
    'haunt tv us':                           'Horror',
    'i was haunted':                         'Horror',
    'mgm presents: horror':                  'Horror',
    'tales from the crypt':                  'Horror',
    # International
    'avaz':                                  'International',
    'caribvision':                           'International',
    # Kids
    '123go!':                                'Kids',
    'pbs retro':                             'Kids',
    'sensical gaming':                       'Kids',
    'the royalty family':                    'Kids',
    # Lifestyle
    'awe plus':                              'Lifestyle',
    'dronetv':                               'Lifestyle',
    'latinocircuit tv':                      'Lifestyle',
    'tony robbins':                          'Lifestyle',
    # Movies
    'always christmas':                      'Movies',
    'at the movies':                         'Movies',
    'cine comedia':                          'Movies',
    'cine en español':                       'Movies',
    'cine estrellatv':                       'Movies',
    'filmrise black tv':                     'Movies',
    'filmrise mysteries':                    'Movies',
    'free holiday movies':                   'Movies',
    'great american romcoms':                'Movies',
    'hallmark holiday favorites':            'Movies',
    'ifc':                                   'Movies',
    'jingle bells wedding bells':            'Movies',
    'lifetime holiday movie favorites':      'Movies',
    'lifetime movies love & drama':          'Movies',
    'lionsgate network':                     'Movies',
    'mercury+':                              'Movies',
    'moovimex':                              'Movies',
    'moviesphere':                           'Movies',
    "pam grier's soul flix":                 'Movies',
    'pelimex':                               'Movies',
    'pluto tv fantastic':                    'Movies',
    'scandal channel':                       'Movies',
    'shades of black':                       'Movies',
    'shout! movies':                         'Movies',
    'slightly off ifc':                      'Movies',
    'sooner: coming of age':                 'Movies',
    'sooner: next gen':                      'Movies',
    'spark tv':                              'Movies',
    'sparktv: light & love':                 'Movies',
    'tribeca channel':                       'Movies',
    'urban tv + movies by tv one':           'Movies',
    # Music
    'billboard español tv':                  'Music',
    'cj enm k-pop':                          'Music',
    'mi raza canal plus':                    'Music',
    'mtv en español':                        'Music',
    'stingray greatest holiday hits':        'Music',
    'stingray hot country christmas':        'Music',
    'stingray soul storm christmas':         'Music',
    'vevo latino':                           'Music',
    # Nature
    'bark tv':                               'Nature',
    'curiosity explora':                     'Nature',
    'dog whisperer with cesar millan':       'Nature',
    'life below zero':                       'Nature',
    'love the planet':                       'Nature',
    'the jack hanna channel':                'Nature',
    'xplore':                                'Nature',
    # News
    'adn noticias':                          'News',
    'cnn headlines':                         'News',
    'cnn noticias':                          'News',
    'estrella news':                         'News',
    'inside edition':                        'News',
    'meidastouch network':                   'News',
    'my money':                              'News',
    'n+ univision 24/7':                     'News',
    'nhk world-japan':                       'News',
    'noticias univision 24/7':               'News',
    'real america’s voice':                  'News',
    'the daily wire tv':                     'News',
    'tyt network':                           'News',
    'valuetainment':                         'News',
    # Outdoors
    'field & stream':                        'Outdoors',
    'outside tv':                            'Outdoors',
    'xtreme outdoor presented by history':   'Outdoors',
    # Reality TV
    'american pickers plus by history':      'Reality TV',
    'ax men':                                'Reality TV',
    'caso cerrado':                          'Reality TV',
    'cheaters':                              'Reality TV',
    'cheaters en español':                   'Reality TV',
    'dr. phil envoy':                        'Reality TV',
    'extreme expeditions':                   'Reality TV',
    'extreme jobs':                          'Reality TV',
    'family unscripted':                     'Reality TV',
    "hell's kitchen":                        'Reality TV',
    "hell's kitchen & kitchen nightmares":   'Reality TV',
    'judge judy':                            'Reality TV',
    'million dollar listing vault':          'Reality TV',
    'operation repo':                        'Reality TV',
    'pawn stars plus by history':            'Reality TV',
    'pluto tv cars':                         'Reality TV',
    'rig tv':                                'Reality TV',
    'shark tank latino':                     'Reality TV',
    'so... real':                            'Reality TV',
    'survive or die':                        'Reality TV',
    'the masked singer':                     'Reality TV',
    'untold stories of the er':              'Reality TV',
    # Sci-Fi
    'star trek':                             'Sci-Fi',
    'stargate':                              'Sci-Fi',
    # Science
    'science is amazing':                    'Science',
    # Shopping
    'deal zone':                             'Shopping',
    'jtv':                                   'Shopping',
    'qvc 365':                               'Shopping',
    'qvc en español':                        'Shopping',
    # Sports
    'barça 24h':                             'Sports',
    'bellator mma':                          'Sports',
    'meateater':                             'Sports',
    'nautical channel':                      'Sports',
    'pac-12 channel':                        'Sports',
    'poker night in america':                'Sports',
    'shooting sports life':                  'Sports',
    'ski & snowboard world cup':             'Sports',
    'surfing plus':                          'Sports',
    'swac tv':                               'Sports',
    'the world poker tour':                  'Sports',
    'triton poker':                          'Sports',
    'vix deportes 24/7':                     'Sports',
    'waypoint tv':                           'Sports',
    'wired2fish':                            'Sports',
    # Travel
    'bbc adventure':                         'Travel',
    'china travel':                          'Travel',
    'escape tv':                             'Travel',
    'travel & food tv':                      'Travel',
    # True Crime
    'a&e alaska state troopers':             'True Crime',
    'chaos on cam by a&e':                   'True Crime',
    'cops':                                  'True Crime',
    'cops en español':                       'True Crime',
    'dateline en español':                   'True Crime',
    'jail en español':                       'True Crime',
    'mysteria':                              'True Crime',
    'on patrol: live':                       'True Crime',
    'universal crime':                       'True Crime',
    "world's wildest police videos":         'True Crime',
    # Vintage sitcom / variety channels: Classic TV, not Comedy.
    '80s sitcom':                            'Classic TV',
    '80s sitcoms':                           'Classic TV',
    '90s sitcoms':                           'Classic TV',
    'blossom':                               'Classic TV',
    'cheers':                                'Classic TV',
    'frasier':                               'Classic TV',
    'retro black laughs':                    'Classic TV',
    'saved by the bell':                     'Classic TV',
    'sitcom legends':                        'Classic TV',
    'three stooges+':                        'Classic TV',
    'tv land sitcoms':                       'Classic TV',
    'upn sitcoms pluto tv':                  'Classic TV',
    'bet throwbacks':                        'Classic TV',
    'el chavo':                              'Classic TV',

    # ── 2026-12-30 Samsung audit ─────────────────────────────────────────────
    # The 2026-12-28 mirror change (#138) moved Samsung TV Plus onto Samsung's
    # TV API, whose genres are broader. Local affiliate stations now arrive in a
    # "News" group (or "Entertainment"/"Documentary"/"Drama"/crime for the ones
    # Samsung files oddly), so category_for_channel settles them at the scraper
    # step (step 3) and the name-based Local News patterns (step 4) never run.
    # Their name forms also don't match the step-2 patterns ("ABC7"/"FOX13" with
    # no space, leading-number stations). Pin each to Local News by name. All
    # verified local in the samsung lineup 2026-12-30; EPG checked where the
    # name was ambiguous (Fox43 = WPMT local, carries syndicated crime filler).
    '10 tampa bay':                          'Local News',
    '11alive':                               'Local News',
    '12news':                                'Local News',
    '13 news now':                           'Local News',
    '13 on your side':                       'Local News',
    '24/7 now news dayton':                  'Local News',
    '25 news kxxv / krhd':                   'Local News',
    '5 on your side':                        'Local News',
    '9news':                                 'Local News',
    'abc10':                                 'Local News',
    'abc11 north carolina':                  'Local News',
    'abc13 houston':                         'Local News',
    'abc15 arizona':                         'Local News',
    'abc30 central ca':                      'Local News',
    'abc7 bay area':                         'Local News',
    'abc7 chicago':                          'Local News',
    'abc7 los angeles':                      'Local News',
    'abc7 new york':                         'Local News',
    'abc7 wwsb':                             'Local News',
    'action news jax':                       'Local News',
    "arizona's family":                      'Local News',
    'boston 25':                             'Local News',
    'cbs8':                                  'Local News',
    'first coast news':                      'Local News',
    'fox 13 salt lake':                      'Local News',
    'fox13 memphis':                         'Local News',
    'fox17 west michigan':                   'Local News',
    'fox23 tulsa':                           'Local News',
    'fox43':                                 'Local News',
    'fox61':                                 'Local News',
    'hawaii news now':                       'Local News',
    'idaho news 6 boise':                    'Local News',
    'lex18 lexington':                       'Local News',
    'n+ univision 24/7 los angeles':         'Local News',
    'n+ univision 24/7 nueva york':          'Local News',
    'nbc26 green bay':                       'Local News',
    'news 3 wtkr norfolk':                   'Local News',
    'news 5 cleveland':                      'Local News',
    'q2 news billings':                      'Local News',
    'wsb atlanta':                           'Local News',
    # WN <city> — a local-news brand (joins the existing 'wn charlotte' above);
    # Samsung splits these between its "News" and "Entertainment" groups.
    'wn atlanta':                            'Local News',
    'wn baltimore':                          'Local News',
    'wn boston':                             'Local News',
    'wn chicago':                            'Local News',
    'wn cleveland':                          'Local News',
    'wn dallas/ft worth':                    'Local News',
    'wn denver':                             'Local News',
    'wn detroit':                            'Local News',
    'wn houston':                            'Local News',
    'wn indianapolis':                       'Local News',
    'wn los angeles':                        'Local News',
    'wn miami':                              'Local News',
    'wn minneapolis':                        'Local News',
    'wn nashville':                          'Local News',
    'wn new york':                           'Local News',
    'wn orlando':                            'Local News',
    'wn philadelphia':                       'Local News',
    'wn phoenix':                            'Local News',
    'wn pittsburgh':                         'Local News',
    'wn portland':                           'Local News',
    'wn raleigh-durham':                     'Local News',
    'wn sacramento':                         'Local News',
    'wn salt lake city':                     'Local News',
    'wn san diego':                          'Local News',
    'wn san francisco':                      'Local News',
    'wn seattle':                            'Local News',
    'wn st louis':                           'Local News',
    'wn tampa':                              'Local News',
    'wn washington dc':                      'Local News',

    # ── 2026-12-30 monthly NULL-bucket audit ─────────────────────────────────
    # Cable networks YouTube TV (and a few free_networks sub-nets) carry with no
    # upstream genre and no sibling/name signal. Classified by network identity;
    # East/West/HD and no-space "STARZEncore" variants spelled out since the
    # _NETWORK_SUFFIX_RE key-stripping doesn't cover every spelling here.
    '800 lb gorilla':                        'Comedy',
    'horse & country':                       'Sports',
    'pettv+':                                'Nature',
    'sanetv':                                'Entertainment',
    'awe':                                   'Lifestyle',
    'antena 3 internacional hd':             'Latino',
    'bounce':                                'Entertainment',
    'c-span2':                               'News',
    'c-span3':                               'News',
    'cars.tv':                               'Automotive',
    'comet tv':                              'Sci-Fi',
    'de película (hd)':                      'Movies',
    'de película clásico':                   'Movies',
    'discovery familia':                     'Documentary',
    'foro tv hd':                            'News',
    'gma life tv':                           'International',
    'gma pinoy tv':                          'International',
    'hbo east':                              'Movies',
    'hbo hits east':                         'Movies',
    'hbo latino east':                       'Latino',
    'hbo max 2':                             'Movies',
    'here tv':                               'Entertainment',
    'hogar de hgtv':                         'Home & DIY',
    'huntstream':                            'Outdoors',
    'id':                                    'True Crime',
    'justicecentral.tv':                     'True Crime',
    'mlf-bass channel':                      'Outdoors',
    'nasa+ earth views':                     'Science',
    'nat geo':                               'Documentary',
    'nat geo mundo':                         'Documentary',
    'nuestra tele internacional':            'Latino',
    'own':                                   'Entertainment',
    'paramount':                             'Entertainment',
    'pets.tv':                               'Nature',
    'recipe.tv':                             'Food',
    'starz east':                            'Movies',
    'starz west':                            'Movies',
    'starzencore action':                    'Action & Adventure',
    'starzencore black':                     'Movies',
    'starzencore classic':                   'Movies',
    'starzencore east':                      'Movies',
    'starzencore español':                   'Latino',
    'starzencore suspense':                  'Movies',
    'starzencore west':                      'Movies',
    'screenpix':                             'Movies',
    'screenpix action':                      'Action & Adventure',
    'screenpix voices':                      'Movies',
    'showtime east':                         'Movies',
    'showtime west':                         'Movies',
    'telehit':                               'Music',
    'telehit música':                        'Music',
    'the filipino channel':                  'International',
    'usa 4k':                                'Entertainment',
    'vsin':                                  'Sports',
    'willow':                                'Sports',
    'willow 2':                              'Sports',
    'world at war':                          'History',
    'youtube tv zen':                        'Ambiance',
    'zee channel: &tv':                      'International',
    'zee tv usa':                            'International',
    'zing usa':                              'International',
    'bein extra español':                    'Sports',
}


# Philo's guide omits genres for these channels. Keep these corrections scoped
# to Philo so a custom playlist entry with the same name is never reclassified.
_PHILO_NAME_OVERRIDES: dict[str, str] = {
    'halloween plus':        'Horror',
    'strangely addicting':   'Reality TV',
    'hbo':                   'Movies',
    'hbo hits':              'Movies',
    'hbo latino hd':         'Latino',
    'reelz':                 'Entertainment',
    'shudder tv':            'Horror',
    'starz encore action':   'Action & Adventure',
    'starz encore black':    'Movies',
    'starz encore classic':  'Movies',
    'starz encore español':  'Latino',
    'starz encore suspense': 'Movies',
}


# Samsung-scoped overrides: names that are a specific channel on Samsung TV Plus
# but mean a different (correctly-categorized) channel on another source, so a
# global override would misclassify the other one. "10TV" is Samsung's WBNS
# Columbus local-news feed, but YouTube TV has a "10TV" it deliberately keeps as
# a real broadcast station ('Broadcast', not 'Local News').
_SAMSUNG_NAME_OVERRIDES: dict[str, str] = {
    '10tv': 'Local News',
}


_NATIONAL_NETWORK_NEWS = {
    'abc news live',
    'cbs news 24/7',
    'fox news talk',
    'nbc news now',
}
# National cable networks that share a "fox " prefix with local affiliates
# ("FOX 5 News DC"), so the network_city_news check below would otherwise send
# them to Local News — as it did for every source carrying Fox News Channel.
_NATIONAL_FOX_PREFIXES = ('fox news', 'fox business')

# Spectrum's own regional news networks (Spectrum News 1 <city>, NY1, Bay News
# 9, News 13, the Spanish Spectrum Noticias feeds). The raw genre is just
# "News & Info", and "Spectrum New 1 - …" is Spectrum's own typo, not ours.
_SPECTRUM_LOCAL_NEWS_RE = re.compile(
    r'^(spectrum new(s)? |spectrum noticias|bay news 9|news 13 central)'
)

# Telemundo's regional news feeds, which sources name in three different word
# orders: "Telemundo Noticias Texas", "Telemundo Texas", "Noticias Telemundo
# Suroeste". Matched against this fixed region list rather than a bare
# "telemundo <x>" prefix, because that prefix also covers non-news feeds
# ("Telemundo Acción" → Latino, "Telemundo Deportes Ahora" → Sports) and the
# national "Noticias Telemundo Ahora" / "Telemundo Al Día".
_TELEMUNDO_NEWS_REGIONS = frozenset({
    'california', 'florida', 'noreste', 'suroeste', 'texas',
})


def _local_news_rule(name_lower: str, name: str) -> str | None:
    if _NETWORK_NUMBERED_NEWS_RE.match(name_lower):
        return 'network_numbered_news'
    if _CALL_SIGN_LEADING_NEWS_RE.match(name_lower):
        return 'leading_call_sign_news'
    if _NUMBERED_FOX_LOCAL_RE.match(name_lower):
        return 'numbered_fox_local'
    if _NETWORK_BARE_CALL_SIGN_RE.match(name):
        return 'network_bare_call_sign'
    if name_lower.startswith(('abc ', 'cbs ', 'fox ', 'nbc ')):
        if _LOCAL_CALL_SIGN_RE.search(name_lower):
            return 'network_call_sign'
        if (' news' in name_lower and name_lower not in _NATIONAL_NETWORK_NEWS
                and not name_lower.startswith(_NATIONAL_FOX_PREFIXES)):
            return 'network_city_news'
    if _SPECTRUM_LOCAL_NEWS_RE.match(name_lower):
        return 'spectrum_regional_news'
    if name_lower.startswith('telemundo noticias ') and name_lower != 'telemundo noticias ahora':
        return 'telemundo_regional_news'
    for prefix in ('telemundo ', 'noticias telemundo '):
        if name_lower.startswith(prefix) and name_lower[len(prefix):] in _TELEMUNDO_NEWS_REGIONS:
            return 'telemundo_regional_news'
    return None


def _western_is_a_place(name_lower: str, raw_category: str | None = None) -> bool:
    """"Western" as geography, not the genre: "WGGB Western Mass News",
    "Spectrum News NECN Central & Western MA", "NCAA Football - Western
    Michigan vs. ...", "NCAAM: Western Kentucky Hilltoppers at Evansville",
    or any channel its source already calls Sports."""
    return ('news' in name_lower or ' vs' in name_lower or name_lower.startswith('ncaa')
            or normalize_category(raw_category) == 'Sports')


# ---------------------------------------------------------------------------
# Cable networks
# ---------------------------------------------------------------------------
# Pay-TV lineups (DirecTV, Spectrum) send no usable genre for most cable
# networks, so they all landed in a catch-all. Keyed on the network name with
# any trailing "HD" / "East" / "West" removed (see _network_key), so one entry
# covers every feed and every source. General-entertainment networks (TBS,
# TNT, USA, FX, AMC, ...) are left out: their catch-all is already right.
_NETWORK_SUFFIX_RE = re.compile(r'(?:\s+(?:hd|east|west|\(103a\)))+$')
_NETWORK_CATEGORIES: dict[str, str] = {
    # News
    'cnbc': 'News', 'cnbc world': 'News', 'hln': 'News', 'ms now': 'News',
    'cspan': 'News', 'cspan 2': 'News', 'c-span': 'News', 'c-span 2': 'News',
    'c-span 3': 'News',
    # Kids
    'disney channel': 'Kids', 'disney xd': 'Kids', 'nickelodeon': 'Kids',
    'cartoon network': 'Kids',
    'discovery': 'Documentary',
    # Nature / Documentary
    'animal planet': 'Nature', 'nat geo wild': 'Nature',
    'national geographic': 'Nature', 'discovery channel': 'Documentary',
    'vice': 'Documentary',
    # True Crime
    'investigation discovery': 'True Crime', 'true crmz': 'True Crime',
    'justice central': 'True Crime', 'oxygen': 'True Crime',
    # Lifestyle-type networks with a real genre
    'hgtv': 'Home & DIY', 'magnolia network': 'Home & DIY',
    'magnolia': 'Home & DIY', 'military makeover channel': 'Home & DIY',
    'food network': 'Food', 'travel channel': 'Travel',
    'history': 'History', 'american heroes': 'History',
    'tlc': 'Reality TV', 'we tv': 'Reality TV', 'fyi': 'Reality TV',
    'destination america': 'Reality TV',
    'gsn': 'Game Shows',
    # Movies
    'lmn': 'Movies', 'tcm': 'Movies', 'shortstv': 'Movies',
    'sundancetv': 'Movies', 'hallmark channel': 'Movies',
    'starz encore': 'Movies', 'starz encore action': 'Movies',
    'starz encore black': 'Movies', 'starz encore classic': 'Movies',
    'starz encore suspense': 'Movies', 'ebony tv': 'Movies',
    '50 cent action channel': 'Action & Adventure',
    # Comedy / Sci-Fi / Classic TV
    'comedy central': 'Comedy', 'fail army': 'Comedy', 'syfy': 'Sci-Fi',
    'tv land': 'Classic TV', 'three stooges': 'Classic TV',
    # Music
    'mtv': 'Music', 'cmt': 'Music', 'fuse': 'Music', 'revolt': 'Music',
    'axs tv': 'Music',
    # Faith
    'daystar': 'Faith', 'daystar espanol': 'Faith', 'enlace': 'Faith',
    'angels broadcast television': 'Faith', 'insp': 'Faith',
    'scientology network': 'Faith', 'uptv': 'Faith', 'up tv': 'Faith',
    # Spanish-language general networks (Univision is already Latino)
    'galavision': 'Latino', 'telemundo': 'Latino', 'unimas': 'Latino',
    'universo': 'Latino', 'canal once': 'Latino', 'hitn': 'Latino',
    # Sports / Outdoors / Shopping / Lifestyle / International
    'tudn': 'Sports', 'players tv': 'Sports',
    'pursuit channel': 'Outdoors', 'rfd hd tv': 'Outdoors', 'rfd-tv': 'Outdoors',
    'shop lc': 'Shopping', 'cleo tv': 'Lifestyle', 'bob ross channel': 'Lifestyle',
    'arirang tv': 'International',
    # General entertainment, where some sources say Lifestyle, Movies, etc.
    'bravo': 'Entertainment', 'e!': 'Entertainment', 'lifetime': 'Entertainment',
    'pop': 'Entertainment', 'tv one': 'Entertainment', 'fox soul': 'Entertainment',
    'freeform': 'Entertainment', 'ryan trahan': 'Entertainment',
    'mi raza canal': 'Entertainment',
}

# DirecTV local stations: "Los Angeles 7 KABC (ABC) HD".
_DTV_LOCAL_RE = re.compile(r'^[a-z .\'-]+ \d+ [kw][a-z]{2,3} \((?:abc|cbs|nbc|fox|cw|mynetworktv|ion)\)')


def _network_key(name_lower: str) -> str:
    return _NETWORK_SUFFIX_RE.sub('', name_lower).strip()


_WWE_RE = re.compile(r'\bwwe\b')


def category_for_channel(name: str, raw_category: str | None, source_name: str | None = None) -> str | None:
    """Return the canonical category for a channel, applying hard overrides first.

    Priority order:
      1. Source-specific or global exact name override
      2. Pattern checks for reliable name-based signals (XITE, K-Drama, Very Local)
      3. normalize_category(raw_category) — scraper-provided value after mapping

    This ensures that re-scraping never undoes manual category corrections.

    `source_name` is optional. Philo-only overrides require it; sources in
    `_CALLSIGN_GENRE_TRUSTED_SOURCES`
    (e.g. HDHomeRun OTA tuners, whose channels are real broadcast call signs
    spanning genres) skip the bare call-sign → Local News guess, so their
    scraper-provided category (a real genre, or 'Broadcast') is honoured.
    For every other source the resolution order is unchanged.
    """
    name_clean = (name or '').strip()
    name_lower = name_clean.lower()

    # 1. Exact override
    if source_name == 'philo' and name_lower in _PHILO_NAME_OVERRIDES:
        return _PHILO_NAME_OVERRIDES[name_lower]
    if source_name == 'samsung' and name_lower in _SAMSUNG_NAME_OVERRIDES:
        return _SAMSUNG_NAME_OVERRIDES[name_lower]
    override = _NAME_OVERRIDES.get(name_lower)
    if override:
        return override
    # A station a source calls Broadcast (a YouTube TV Telemundo local) stays one.
    network = None if raw_category == 'Broadcast' else _NETWORK_CATEGORIES.get(_network_key(name_lower))
    if network:
        return network
    if _DTV_LOCAL_RE.match(name_lower):
        return 'Broadcast'

    # A YouTube TV local is a whole broadcast station, not a news stream, whatever
    # its name looks like ("ABC 6", "WOSU").
    if source_name == 'youtubetv' and raw_category == 'Broadcast':
        return 'Broadcast'

    # 2. High-confidence name patterns
    if name_lower.startswith('fubo radio '):
        return 'Music'
    if name_lower.startswith('xite '):
        return 'Music'
    # Some sources' raw genre for it is "Entertainment" (DirecTV).
    if name_lower.startswith('fox business'):
        return 'News'
    if 'k-drama' in name_lower or 'kdrama' in name_lower:
        return 'Drama'
    if _WWE_RE.search(name_lower):
        return 'Sports'
    if name_lower.endswith(' westerns') or name_lower.endswith(' western'):
        return 'Westerns'
    if (name_lower.startswith('western ') or ' western ' in name_lower) and not _western_is_a_place(name_lower, raw_category):
        return 'Westerns'

    # Local News patterns
    if _local_news_rule(name_lower, name_clean):
        return 'Local News'
    # Local Now local-market feeds, e.g. "Local Now Atlanta" (and the bare
    # "Local Now"). The Allen Media "Local Now <market>" brand is always a
    # DMA news/weather feed.
    if name_lower.startswith('local now'):
        return 'Local News'
    # Hearst "Very Local" stations
    if name_lower.startswith('very ') and ' by ' in name_lower:
        return 'Local News'
    # FOX Local city streams
    if 'fox local' in name_lower:
        return 'Local News'
    # CBS News [City] local streams — but not national feeds
    if name_lower.startswith('cbs news ') and not any(
        x in name_lower for x in ('24/7', ' now', '24x7')
    ):
        return 'Local News'
    # CBS [N] News [City] affiliate stations
    if name_lower.startswith('cbs ') and name_lower[4:5].isdigit():
        return 'Local News'
    # NBC [N] [City] News city streams
    if name_lower.startswith('nbc ') and name_lower[4:5].isdigit():
        return 'Local News'
    # ABC [N] [City] local affiliates (not "ABC News Live" which is national)
    if name_lower.startswith('abc ') and name_lower[4:5].isdigit():
        return 'Local News'
    if name_lower.startswith('abc news ') and name_lower[9:10].isdigit():
        return 'Local News'
    # US broadcast call-sign stations: K/W + 2-4 letters, then space/digit/end.
    # Skipped for sources trusted to supply a real genre from their own metadata
    # (HDHomeRun), where these call signs are full stations spanning genres and
    # should fall through to the scraper-provided category instead of Local News.
    if source_name not in _CALLSIGN_GENRE_TRUSTED_SOURCES:
        if len(name_lower) >= 3 and name_lower[0] in ('k', 'w') and name_lower[1:4].isalpha():
            fourth = name_lower[4:5]
            if not fourth or not fourth.isalpha():
                return 'Local News'
    # Numbered local affiliates: "10 NBC ...", "6 NEWS NBC ...", "News 12 ..."
    if name_lower.startswith(('news 12', 'news10', 'news channel', 'newsday')):
        return 'Local News'

    # 3. Scraper-provided category, normalized
    normalized = normalize_category(raw_category)
    if normalized:
        return normalized

    # 4. Last resort: keyword inference from the channel name. Only reached when
    # the scraper supplied no usable category, so it can never overwrite one.
    return infer_category_from_name(name_lower)


def explain_category(name: str, raw_category: str | None, source_name: str | None = None) -> dict:
    """Return a human-readable explanation of how a channel's category was resolved.

    Returns a dict with:
      source   – 'override' | 'name_pattern' | 'scraper' | 'name_inference' | 'unknown'
      rule     – short machine label for the rule that fired
      detail   – human-readable sentence suitable for a tooltip

    Mirrors category_for_channel: `source_name` in _CALLSIGN_GENRE_TRUSTED_SOURCES
    skips the bare call-sign guess so the scraper-provided category wins.
    """
    name_clean = (name or '').strip()
    name_lower = name_clean.lower()

    # 1. Exact override
    if source_name == 'philo' and name_lower in _PHILO_NAME_OVERRIDES:
        return {
            'source': 'override',
            'rule': 'philo_name_override',
            'detail': 'Matched a Philo channel name with no genre in its guide.',
        }
    if source_name == 'samsung' and name_lower in _SAMSUNG_NAME_OVERRIDES:
        return {
            'source': 'override',
            'rule': 'samsung_name_override',
            'detail': 'Matched a Samsung-scoped channel-name override (name collides with another source).',
        }
    if name_lower in _NAME_OVERRIDES:
        return {
            'source': 'override',
            'rule': 'name_override',
            'detail': 'Matched a hard-coded name override — takes priority over all scraper data.',
        }
    if raw_category != 'Broadcast' and _network_key(name_lower) in _NETWORK_CATEGORIES:
        return {
            'source': 'override',
            'rule': 'network',
            'detail': 'Matched a cable network name (ignoring HD/East/West) → its genre.',
        }
    if _DTV_LOCAL_RE.match(name_lower):
        return {'source': 'name_pattern', 'rule': 'dtv_local', 'detail': 'Local broadcast station name → Broadcast.'}

    # 2. High-confidence name patterns
    if name_lower.startswith('xite '):
        return {'source': 'name_pattern', 'rule': 'xite_prefix', 'detail': 'Name starts with "XITE" → Music.'}
    if name_lower.startswith('fox business'):
        return {'source': 'name_pattern', 'rule': 'fox_business', 'detail': 'Name starts with "Fox Business" → News.'}
    if 'k-drama' in name_lower or 'kdrama' in name_lower:
        return {'source': 'name_pattern', 'rule': 'kdrama', 'detail': 'Name contains "K-Drama" or "KDrama" → Drama.'}
    if _WWE_RE.search(name_lower):
        return {'source': 'name_pattern', 'rule': 'wwe', 'detail': 'Name contains "WWE" → Sports.'}
    if (name_lower.endswith(' westerns') or name_lower.endswith(' western')
            or ((name_lower.startswith('western ') or ' western ' in name_lower)
                and not _western_is_a_place(name_lower, raw_category))):
        return {'source': 'name_pattern', 'rule': 'western', 'detail': 'Name contains "Western" → Westerns.'}
    local_rule = _local_news_rule(name_lower, name_clean)
    if local_rule:
        return {
            'source': 'name_pattern',
            'rule': local_rule,
            'detail': 'Local affiliate naming pattern → Local News.',
        }
    if name_lower.startswith('local now'):
        return {'source': 'name_pattern', 'rule': 'local_now', 'detail': 'Local Now "<market>" feed → Local News.'}
    if name_lower.startswith('very ') and ' by ' in name_lower:
        return {'source': 'name_pattern', 'rule': 'very_local', 'detail': 'Hearst "Very Local by …" station → Local News.'}
    if 'fox local' in name_lower:
        return {'source': 'name_pattern', 'rule': 'fox_local', 'detail': 'FOX Local city stream → Local News.'}
    if name_lower.startswith('cbs news ') and not any(x in name_lower for x in ('24/7', ' now', '24x7')):
        return {'source': 'name_pattern', 'rule': 'cbs_news_city', 'detail': 'CBS News [City] local stream → Local News.'}
    if name_lower.startswith('cbs ') and name_lower[4:5].isdigit():
        return {'source': 'name_pattern', 'rule': 'cbs_numbered', 'detail': 'CBS [N] affiliate pattern → Local News.'}
    if name_lower.startswith('nbc ') and name_lower[4:5].isdigit():
        return {'source': 'name_pattern', 'rule': 'nbc_numbered', 'detail': 'NBC [N] city stream pattern → Local News.'}
    if name_lower.startswith('abc ') and name_lower[4:5].isdigit():
        return {'source': 'name_pattern', 'rule': 'abc_numbered', 'detail': 'ABC [N] local affiliate pattern → Local News.'}
    if name_lower.startswith('abc news ') and name_lower[9:10].isdigit():
        return {'source': 'name_pattern', 'rule': 'abc_news_numbered', 'detail': 'ABC News [N] local stream → Local News.'}
    if source_name not in _CALLSIGN_GENRE_TRUSTED_SOURCES:
        if len(name_lower) >= 3 and name_lower[0] in ('k', 'w') and name_lower[1:4].isalpha():
            if not name_lower[4:5] or not name_lower[4:5].isalpha():
                return {'source': 'name_pattern', 'rule': 'call_sign', 'detail': f'Broadcast call sign ({name[:4].upper()}) → Local News.'}
    if name_lower.startswith(('news 12', 'news10', 'news channel', 'newsday')):
        return {'source': 'name_pattern', 'rule': 'numbered_local', 'detail': 'Numbered local news affiliate pattern → Local News.'}

    # 3. Scraper-provided category
    normalized = normalize_category(raw_category)
    if normalized:
        raw_display = raw_category or '(empty)'
        if normalized == raw_category:
            return {
                'source': 'scraper',
                'rule': 'scraper_passthrough',
                'detail': f'Passed through directly from the scraper as "{raw_display}".',
            }
        return {
            'source': 'scraper',
            'rule': 'scraper_normalized',
            'detail': f'Scraper provided "{raw_display}", normalized to "{normalized}".',
        }

    # 4. Last resort: keyword inference from the channel name.
    inferred = infer_category_from_name(name_lower)
    if inferred:
        return {
            'source': 'name_inference',
            'rule': 'name_keyword',
            'detail': f'No scraper category; inferred "{inferred}" from a keyword in the channel name.',
        }

    return {
        'source': 'unknown',
        'rule': 'no_match',
        'detail': 'No override, pattern, or scraper value matched — category may be unset.',
    }


def infer_category_from_name(title: str) -> str | None:
    """Infer a canonical category label from a channel name via keyword matching.

    Returns the matched category string, or None if nothing matches.
    The caller decides the fallback (e.g. "Entertainment").
    """
    tl = title.lower()
    for keywords, label in _NAME_CATEGORY_RULES:
        if any(kw in tl for kw in keywords):
            return label
    return None
