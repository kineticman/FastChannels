"""Single channels that play on their own website and publish a guide there.
All free with no sign-up, clear HLS. Checked 2026-12-28; each stream URL is
the one the site's player loads, without its ad macros.

- Animation+ (animationplus.com/watch): Frequency stream; api/epg is JSON,
  about 12 hours.
- Creator TV (creatortv.com/watch): Amagi stream; the page's guide is a
  Netlify function, one Eastern day per call.
- The Daily Wire TV (dailywire.com/dwtv): Amagi stream, plays without the
  free account the site suggests; the guide is Amagi's schedules JSON on
  CloudFront, about 8 days.
- NHL (nhl-tv-app.web.viewlift.com): Amagi stream; XMLTV on CloudFront, about
  8 days. This is the NHL's own FAST channel, not NHL Network.
- Field & Stream TV (fieldandstream.com/fs-tv): Frequency stream; the page
  itself carries the next 12 hours (data-start/data-end).
- PowerNation (powernationtv.com/schedule): Amagi stream; the page lists the
  next ~5 hours as Eastern clock times. The page's times match the stream;
  its Gracenote station (123515) lists the same episodes about 10 minutes
  later, so the ID is not used. The page covers less than the 6 hours between
  scrapes, so hourly "PowerNation" blocks follow its last entry.
- SLVR (slvrsports.com/watch-live): OTTera stream; the page's schedule is an
  8-day XMLTV from OTTera.
- FEVA TV (fevatv.com): MuxIP stream; MuxIP's own XMLTV, 7 days. Stirr's copy
  is the same broadcast; Plex's is not.
"""
from __future__ import annotations

import html
import re
from datetime import datetime, timedelta

from ._common import ET, UA, Network, NetChannel, chain_ends, logger, parse_iso, program, xmltv_programs

_FREQ = 'https://linear-{0}.frequency.stream/dist/{1}/{0}/hls/master/playlist.m3u8'
_AMAGI_FEEDS = 'https://d3bd0tgyk368z1.cloudfront.net/feeds/'


class Website(Network):
    """One fixed channel; subclasses parse the guide."""
    channel: NetChannel

    def channels(self, s):
        return [self.channel]

    def _fetch(self, s, url: str, **kw):
        r = s.get(url, headers={'User-Agent': UA}, **kw)
        return r if r is not None and r.ok else None

    def _rows(self, s) -> list | None:
        """ProgramData (or None) items; None for the whole list when the guide
        couldn't be fetched."""
        raise NotImplementedError

    def programs(self, s, channels):
        rows = self._rows(s)
        if rows is None:
            logger.warning('[free_networks] %s: guide unavailable, keeping the stored one', self.name)
            return None
        return [p for p in rows if p]


class AnimationPlus(Website):
    key = 'animationplus'
    name = 'Animation+'
    channel = NetChannel(
        'animationplus', 'Animation+', _FREQ.format(918, 'animationplus'),
        logo='https://static.frequency.com/studio/streamingink/channels/918-400x200.png', category='Comedy',
        description='Independent animation: Cyanide & Happiness and shorts from animators around the web.')

    def _rows(self, s):
        r = self._fetch(s, 'https://animationplus.com/api/epg')
        if r is None:
            return None
        return [program(self.channel.id, x.get('series') or x.get('title'), parse_iso(x.get('start')),
                        parse_iso(x.get('end')), description=x.get('description'),
                        episode_title=x.get('title') if x.get('series') else None,
                        season=x.get('season') or None, episode=x.get('episode') or None,
                        poster_url=x.get('thumbnail'))
                for x in r.json().get('schedules') or []]


class CreatorTV(Website):
    key = 'creatortv'
    name = 'Creator TV'
    channel = NetChannel(
        'creatortv', 'Creator TV', 'https://amg16070-amg16070c1-amgplt0785.playout.now3.amagi.tv/playlist.m3u8',
        logo='https://cdn.prod.website-files.com/63fe2445086cf242710ca277/'
             '6a1fa9d8ad0e35796b4929cf_CreatorTV-Registered-Logo-Whitepink.png',
        category='Comedy', description='Shows from online creators: comedy, dating, food and talk.')
    _DAYS = 4

    def _rows(self, s):
        out, fetched = [], False
        today = datetime.now(ET).date()
        for n in range(self._DAYS):
            r = self._fetch(s, 'https://creator-tv-epg.netlify.app/.netlify/functions/epg',
                            params={'date': (today + timedelta(days=n)).isoformat()})
            if r is None:
                continue
            fetched = True
            for x in r.json().get('programmes') or []:
                m = re.fullmatch(r'S(\d+) E(\d+)', x.get('episode') or '')
                out.append(program(self.channel.id, x.get('title'), parse_iso(x.get('startUTC')),
                                   parse_iso(x.get('endUTC')), episode_title=x.get('subTitle'),
                                   description=x.get('description'), category=x.get('genre'),
                                   season=int(m.group(1)) if m else None, episode=int(m.group(2)) if m else None))
        return out if fetched else None


class DailyWire(Website):
    key = 'dailywire'
    name = 'The Daily Wire TV'
    channel = NetChannel(
        'dwtv', 'The Daily Wire TV',
        'https://amg28361-amg28361c1-thedailywiretv-us-9700.playouts.now.amagi.tv/ts-us-e2-n2/playlist/'
        'amg28361-amg28361c1-amgplt0697/playlist.m3u8',
        logo='https://dailywireplus-v2.imgix.net/images/fast_channel/64be7c52-9660-4891-aae1-66a0717cb363.png',
        category='News', description="The Daily Wire's free 24/7 channel.")

    def _rows(self, s):
        r = self._fetch(s, _AMAGI_FEEDS + 'epg/tdawtv_thedailywiretvusjson/AMG28361C1.json')
        if r is None:
            return None
        return [program(self.channel.id, x.get('title'), parse_iso(x.get('startTime')), parse_iso(x.get('endTime')),
                        episode_title=x.get('episodeTitle'),
                        description=x.get('longDescription') or x.get('shortDescription'),
                        season=x.get('seasonNumber') or None, episode=x.get('episodeNumber') or None,
                        poster_url=next((i.get('uri') for i in x.get('programImages') or [] if i.get('uri')), None))
                for x in r.json().get('schedules') or []]


class NHL(Website):
    key = 'nhl'
    name = 'NHL'
    channel = NetChannel(
        'nhl', 'NHL Channel',
        'https://amg01874-nhl-amg01874c1-amagitv-us-8485.playouts.now.amagi.tv/playlist/'
        'amg01874-nhlinteractivecyberenterprisesllcfast-nhl-amagitvus/playlist.m3u8',
        logo='https://nhl-tv-app.asset.viewlift.com/images/brand/2025/11/12/'
             'national_hockey_league_logo_-1-1762948098815.png',
        category='Sports', description="The NHL's free 24/7 channel: classic games, highlights and shows.")

    def _rows(self, s):
        r = self._fetch(s, _AMAGI_FEEDS + 'nhlpcr/nhlpcr.xml')
        return xmltv_programs(self.channel.id, r.content) if r is not None else None


class FieldAndStream(Website):
    key = 'fieldandstream'
    name = 'Field & Stream TV'
    channel = NetChannel(
        'fstv', 'Field & Stream TV', _FREQ.format(600, 'viewnexa'),
        logo='https://fieldandstream.com/wp-content/uploads/2025/10/FS_Logo_Estb1871_Cream_Horiz-1.png',
        category='Outdoors', description='Hunting, fishing and outdoors shows from Field & Stream.')
    # The Now Playing, Up Next and Coming Up blocks: a title, maybe an episode
    # title, then the airing's span, under different class names.
    _TOKEN_RE = re.compile(
        r'class="(?:now-playing|up-next|program)-title">(?P<title>[^<]*)<'
        r'|class="(?:fstv-now-ep-title|fstv-upnext-ep-title|fstv-program-sub)">(?P<sub>[^<]*)<'
        r'|data-start="(?P<start>[^"]+)" data-end="(?P<end>[^"]+)"')

    def _rows(self, s):
        r = self._fetch(s, 'https://fieldandstream.com/fs-tv')
        rows, title, sub = [], None, None
        for m in self._TOKEN_RE.finditer(r.text) if r is not None else ():
            if m['title'] is not None:
                title, sub = m['title'], None
            elif m['sub'] is not None:
                sub = m['sub']
            elif title:
                rows.append(program(self.channel.id, title, parse_iso(m['start']), parse_iso(m['end']),
                                    episode_title=sub or None))
                title = sub = None
        return rows or None


class PowerNation(Website):
    key = 'powernation'
    name = 'PowerNation'
    channel = NetChannel(
        'powernation', 'PowerNation',
        'https://amg01258-amg01258c5-circle-worldwide-2862.playouts.now.amagi.tv/playlist/'
        'amg01258-raycomsportsfast-powernationroku-circleworldwide/playlist.m3u8',
        logo='https://tmsimg.fancybits.co/assets/s123515_ll_h15_aa.png?w=360&h=270', category='Automotive',
        description='Engine, truck and car builds: Engine Power, Truck Tech, Detroit Muscle and more.')
    _ITEM_RE = re.compile(r'<div class="schedule-time"><strong>(\d{1,2}):(\d\d)([AP])M[^<]*</strong></div>'
                          r'(.*?)(?=<div class="schedule-time">|<h2|$)', re.S)

    def _rows(self, s):
        r = self._fetch(s, 'https://www.powernationtv.com/schedule')
        if r is None:
            return None
        now = datetime.now(ET)
        rows, prev = [], None
        for hour, minute, half, block in self._ITEM_RE.findall(r.text):
            start = now.replace(hour=int(hour) % 12 + (12 if half == 'P' else 0), minute=int(minute),
                                second=0, microsecond=0)
            if prev is None:
                if start > now + timedelta(minutes=5):   # on since before midnight
                    start -= timedelta(days=1)
            while prev is not None and start < prev:
                start += timedelta(days=1)
            prev = start
            title = re.search(r'<h3>(.*?)</h3>', block, re.S)
            episode = re.search(r'Episode:</strong>(.*?)</p>', block, re.S)
            desc = re.findall(r'<p>(?!\s*<strong>)(.*?)</p>', block, re.S)
            image = re.search(r'<img src="([^"]+)"', block)
            if title:
                rows.append((start, {'title': title.group(1), 'episode_title': episode.group(1) if episode else None,
                                     'description': desc[0] if desc else None,
                                     'poster_url': html.unescape(image.group(1)) if image else None}))
        if not rows:
            return None
        out = [program(self.channel.id, row.pop('title'), start, end, **row)
               for start, end, row in chain_ends(rows, fallback_minutes=30)]
        t, until = max(p.end_time for p in out if p), datetime.now(ET) + timedelta(hours=48)
        while t < until:
            end = t.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
            out.append(program(self.channel.id, self.name, t, end))
            t = end
        return out


class RealAmericasVoice(Website):
    """Real America's Voice (americasvoice.news). The page asks
    api.americasvoice.news for the live feed's URL (it carries a token and a
    time limit) and that URL redirects to a signed Uplynk master, so it's read
    at tune time. Clear, 540p. The site's schedule page lists a few overnight
    hours only, so the guide is Gracenote's station 116186, which had the show
    on screen (American Sunrise, 2026-12-28). Not 119147: it runs 5 hours late."""
    key = 'americasvoice'
    name = "Real America's Voice"
    channel = NetChannel(
        'rav', "Real America's Voice", 'live',
        logo='https://m.media-amazon.com/images/G/01/LCXO_Station_Logos/Logo_Art_1920x1080._SL500_FMpng_.png',
        category='News', gracenote_id='116186',
        description="Real America's Voice News: live news and opinion shows.")
    _FEED = 'https://api.americasvoice.news/public/live/feed'

    def has_guide(self, channel_id):
        return False

    def programs(self, s, channels):
        return []

    def resolve(self, s, ref):
        r = self._fetch(s, self._FEED)
        url = (r.json() or {}).get('url') if r is not None else None
        if not url:
            raise RuntimeError("Real America's Voice: the site gave no live feed URL")
        return url


class SLVR(Website):
    key = 'slvr'
    name = 'SLVR Sports & Entertainment'
    channel = NetChannel(
        'slvr', 'SLVR', 'https://bbb-samshow-wurl.otteravision.com/bbb/samshow/samshow.m3u8',
        logo='https://framerusercontent.com/assets/ez5A1ty8KkPEIKRY9mVzG7MOWE0.png', category='Sports',
        description='Arena soccer, German hockey, golf, blackjack and more.')

    def _rows(self, s):
        r = self._fetch(s, 'https://api-ott.tripleb.tv/getrawvideosegments', params={
            'version': '12.5', 'rss_format': 'xmltv', 'days': '8', 'linear_channel_id': '7260',
            'language': 'en', 'partner': 'wurl'})
        if r is None:
            return None
        rows = xmltv_programs(self.channel.id, r.content)
        for p in rows:   # "The Swing Clinic: Putting" -> "Putting"
            p.episode_title = (p.episode_title or '').removeprefix(f'{p.title}: ') or None
        return rows


class FevaTV(Website):
    key = 'feva'
    name = 'FEVA TV'
    channel = NetChannel(
        'fevatv', 'FEVA TV',
        'https://d102ljt5xubhdl.cloudfront.net/v1/master/9d062541f2ff39b5c0f48b743c6411d25f62fc25/'
        'Website-MuxIP-FEVATV/416.m3u8',
        logo='https://framerusercontent.com/assets/yH7LWfcF0yGRnRkNU8xCKsH2BA.png', category='Entertainment',
        description='African, Black and Caribbean film, music and culture.')

    def _rows(self, s):
        r = self._fetch(s, 'https://streaming002.muxip.com/xmltv/19647932', params={
            'scheduleId': '358', 'daysInPast': '0', 'daysInFuture': '7'})
        return xmltv_programs(self.channel.id, r.content) if r is not None else None


NETWORKS = [AnimationPlus(), CreatorTV(), DailyWire(), NHL(), FieldAndStream(), PowerNation(), RealAmericasVoice(),
            SLVR(), FevaTV()]
