import hashlib
import os
from datetime import datetime, timedelta, timezone
from .extensions import db

_LOGO_CACHE_ROOT = '/data/logo_cache/logos'


def _logo_display_url(raw_url: str | None) -> str | None:
    """Return a server-relative proxy URL for a logo so browsers never hit upstream CDNs."""
    if not raw_url:
        return None
    if raw_url.startswith('/'):
        return raw_url  # already local
    key = hashlib.md5(raw_url.encode()).hexdigest()
    ext = next((e for e in ('jpg', 'jpeg', 'png', 'gif') if f'.{e}' in raw_url.lower()), 'jpg')
    cache_dir = _LOGO_CACHE_ROOT
    if os.path.exists(os.path.join(cache_dir, key)):
        return f'/logos/{key}.{ext}'
    # Write .url sidecar so the proxy route can fetch the image on demand.
    url_path = os.path.join(cache_dir, key + '.url')
    if not os.path.exists(url_path):
        try:
            os.makedirs(cache_dir, exist_ok=True)
            with open(url_path, 'w') as _f:
                _f.write(raw_url)
        except OSError:
            return raw_url  # can't write sidecar — fall back to CDN URL
    return f'/images/proxy/logo/{key}.{ext}'


class Source(db.Model):
    __tablename__ = 'sources'

    id              = db.Column(db.Integer, primary_key=True)
    name            = db.Column(db.String(64), unique=True, nullable=False)
    display_name    = db.Column(db.String(128), nullable=False)
    scrape_interval = db.Column(db.Integer, default=360)
    scrape_cron     = db.Column(db.Text, nullable=True)
    is_enabled      = db.Column(db.Boolean, default=True)
    last_scraped_at = db.Column(db.DateTime(timezone=True))
    last_channel_fetch_at = db.Column(db.DateTime(timezone=True))  # last full fetch_channels() — gates channel_refresh_hours skip; distinct from last_scraped_at (bumped by EPG-only runs)
    last_epg_success_at = db.Column(db.DateTime(timezone=True))  # last successful EPG program commit; distinct from last_scraped_at (stamped before EPG runs) so EPG-only failures stay visible
    last_audited_at = db.Column(db.DateTime(timezone=True))
    last_error      = db.Column(db.Text)
    config          = db.Column(db.JSON, default=dict)
    chnum_start     = db.Column(db.Integer, nullable=True)   # starting tvg-chno in combined /m3u output
    epg_only        = db.Column(db.Boolean, default=False)   # if True: excluded from M3U output
    gracenote_resync_done = db.Column(db.Boolean, default=False, nullable=False)  # one-time stale-native-GNID backfill done
    new_channel_policy = db.Column(db.String(16), default='inherit', nullable=False)  # inherit | enabled | review — how newly-scraped channels enter
    scraper_missing_since = db.Column(db.DateTime(timezone=True), nullable=True)  # set when no scraper class is registered for this source; cleared if it reappears
    created_at      = db.Column(db.DateTime(timezone=True), nullable=True)  # set by seed_sources() when the row is first inserted (a new scraper reached this install); NULL = predates tracking

    channels = db.relationship('Channel', backref='source', lazy='dynamic',
                                cascade='all, delete-orphan')

    @property
    def ui_name(self):
        """Label for admin pages only. Playlists, the guide and Channels DVR source
        names keep display_name, so a rebrand here never changes a user's feeds."""
        if self.name == 'localnow':
            return 'BuzzFeed TV (Local Now)'
        return self.display_name

    def next_scrape_at(self):
        """Return the datetime when this source is next due to be scraped, or None if never scraped."""
        if self.scrape_cron:
            try:
                from croniter import croniter
                return croniter(self.scrape_cron, datetime.now(timezone.utc)).get_next(datetime)
            except Exception:
                return None
        if not self.scrape_interval:  # 0 means never auto-scraped
            return None
        if self.last_scraped_at is None:
            return None
        last = self.last_scraped_at
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        return last + timedelta(minutes=self.scrape_interval)

    def __repr__(self):
        return f'<Source {self.name}>'

    def to_dict(self):
        return {
            'id':             self.id,
            'name':           self.name,
            'display_name':   self.display_name,
            'scrape_interval': self.scrape_interval,
            'scrape_cron':    self.scrape_cron,
            'is_enabled':     self.is_enabled,
            'last_scraped_at': self.last_scraped_at.isoformat() if self.last_scraped_at else None,
            'last_channel_fetch_at': self.last_channel_fetch_at.isoformat() if self.last_channel_fetch_at else None,
            'last_epg_success_at': self.last_epg_success_at.isoformat() if self.last_epg_success_at else None,
            'last_audited_at': self.last_audited_at.isoformat() if self.last_audited_at else None,
            'last_error':     self.last_error,
            'channel_count':  self.channels.filter_by(is_active=True).count(),
            'enabled_channel_count': self.channels.filter_by(is_active=True, is_enabled=True).count(),
            'drm_bridge_count': self.channels.filter_by(requires_drm_bridge=True).count(),
            'chnum_start':    self.chnum_start,
            'epg_only':       self.epg_only,
            'new_channel_policy': self.new_channel_policy or 'inherit',
        }


class SourceCache(db.Model):
    """
    Key/value store for a Source's large, regenerable runtime caches
    (e.g. Roku's description_cache / stream_url_cache).  These used to live
    inside Source.config, but that JSON column is loaded — and deserialized —
    by any query that materializes a Source entity (incl. (Channel, Source)
    report joins), so a ~1.24 MB Roku config spiked a worker to 2.4 GB.

    One row per (source_id, cache_key) keeps cache data out of the config
    blob entirely: no Source-entity load pays to deserialize it, and each
    cache can be pruned/rewritten independently of the others.
    """
    __tablename__ = 'source_cache'

    id         = db.Column(db.Integer, primary_key=True)
    source_id  = db.Column(db.Integer, db.ForeignKey('sources.id'), nullable=False)
    cache_key  = db.Column(db.String(64), nullable=False)
    value      = db.Column(db.JSON, nullable=True)
    updated_at = db.Column(db.DateTime(timezone=True),
                           default=lambda: datetime.now(timezone.utc),
                           onupdate=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        db.UniqueConstraint('source_id', 'cache_key', name='uq_source_cache_key'),
        db.Index('idx_source_cache_source', 'source_id'),
    )

    def __repr__(self):
        return f'<SourceCache source_id={self.source_id} key={self.cache_key}>'


class BridgeDevice(db.Model):
    """A Fire TV / Android TV device FastChannels Player runs on, remembered so the
    Bridge page can list every stick — not just the one HDMI Capture address or the
    tuners ah4c happens to report right now. Rows come from a manual add or from a
    real tune (trigger_channel records the resolved adb address). Devices named by
    settings or ah4c show up without a row; a row only adds a label/history."""
    __tablename__ = 'bridge_devices'

    id               = db.Column(db.Integer, primary_key=True)
    address          = db.Column(db.String(270), unique=True, nullable=False)  # host:port
    label            = db.Column(db.String(128), nullable=True)
    added_manually   = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))
    first_seen_at    = db.Column(db.DateTime(timezone=True),
                                 default=lambda: datetime.now(timezone.utc))
    last_tuned_at    = db.Column(db.DateTime(timezone=True), nullable=True)
    last_channel_key = db.Column(db.String(255), nullable=True)
    # Script-set version bmitune.sh reported on its last ah4c tune ('' = scripts
    # too old to report one; NULL = no ah4c tune seen since this was added).
    ah4c_scripts_version = db.Column(db.String(16), nullable=True)


class TVEAccount(db.Model):
    __tablename__ = 'tve_accounts'

    id               = db.Column(db.Integer, primary_key=True)
    provider_id      = db.Column(db.String(64), unique=True, nullable=False)
    display_name     = db.Column(db.String(128), nullable=False)
    username         = db.Column(db.Text, nullable=True)
    password         = db.Column(db.Text, nullable=True)
    is_enabled       = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))
    config           = db.Column(db.JSON, default=dict)
    last_auth_status = db.Column(db.String(32), nullable=True)
    last_auth_message = db.Column(db.Text, nullable=True)
    last_auth_at     = db.Column(db.DateTime(timezone=True), nullable=True)
    created_at       = db.Column(db.DateTime(timezone=True),
                                 default=lambda: datetime.now(timezone.utc))
    updated_at       = db.Column(db.DateTime(timezone=True),
                                 default=lambda: datetime.now(timezone.utc),
                                 onupdate=lambda: datetime.now(timezone.utc))

    def has_credentials(self) -> bool:
        return bool((self.username or '').strip() and (self.password or '').strip())

    def is_separate(self) -> bool:
        """A single source's own login (see app/tve/accounts.py), signed in
        by phone link — it has no username/password."""
        return (self.provider_id or '').startswith('mvpd:')

    def has_hulu_link(self) -> bool:
        """A Hulu device linked by code (app/tve/mvpd/hulu.py), which signs in
        in place of a username/password. The shared account counts it only when
        Hulu is its provider: the link may have been made for another source."""
        from .tve.mvpd.hulu import hulu_link
        cfg = self.config or {}
        mso_id = (cfg.get('yt_dlp_mso_id') or cfg.get('selected_mso_id') or '').strip()
        if not self.is_separate() and mso_id != 'Hulu':
            return False
        return bool(hulu_link(self))

    def is_usable(self) -> bool:
        """Turned on and set up enough for its sources to play: the shared
        account needs its username/password (or a linked Hulu device), a
        separate login doesn't."""
        return bool(self.is_enabled and (self.has_credentials() or self.is_separate() or self.has_hulu_link()))

    def to_safe_dict(self):
        cfg = self.config or {}
        auth_backend = (cfg.get('auth_backend') or 'native').strip()
        return {
            'provider_id': self.provider_id,
            'display_name': self.display_name,
            'username': self.username or '',
            'password_configured': bool((self.password or '').strip()),
            'is_enabled': bool(self.is_enabled),
            'auth_backend': auth_backend if auth_backend in {'native', 'yt_dlp'} else 'native',
            'adobe_mso_id': (cfg.get('adobe_mso_id') or 'Cox').strip(),
            'yt_dlp_mso_id': (cfg.get('yt_dlp_mso_id') or cfg.get('adobe_mso_id') or 'Cox').strip(),
            'selected_mso_id': (cfg.get('selected_mso_id') or cfg.get('yt_dlp_mso_id') or cfg.get('adobe_mso_id') or 'Cox').strip(),
            'selected_mso_name': (cfg.get('selected_mso_name') or self.display_name or 'Cox').strip(),
            'home_zip_code': (cfg.get('home_zip_code') or '').strip(),
            'last_auth_status': self.last_auth_status,
            'last_auth_message': self.last_auth_message,
            'last_auth_at': self.last_auth_at.isoformat() if self.last_auth_at else None,
            'configured': bool(self.is_enabled and self.has_credentials()),
            'xfinity_cookie_jar_captured_at': cfg.get('xfinity_cookie_jar_captured_at'),
            # How the network sign-ins do the provider login: 'phone' (a link the
            # user opens, the default) or 'browser' (our Camoufox fills it in,
            # only when the user chose it).
            'signin_method': 'browser' if cfg.get('signin_method') == 'browser' else 'phone',
        }

    def __repr__(self):
        return f'<TVEAccount {self.provider_id}>'


class Channel(db.Model):
    __tablename__ = 'channels'

    id                = db.Column(db.Integer, primary_key=True)
    source_id         = db.Column(db.Integer, db.ForeignKey('sources.id'), nullable=False)
    source_channel_id = db.Column(db.String(256))
    name              = db.Column(db.String(256), nullable=False)
    slug              = db.Column(db.String(256))
    logo_url          = db.Column(db.Text)
    logo_url_pinned   = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # True when user has manually pinned a logo URL
    stream_url        = db.Column(db.Text)
    stream_type       = db.Column(db.String(16), default='hls')
    category          = db.Column(db.String(128))
    category_override = db.Column(db.String(128), nullable=True)  # set by user; beats all auto logic
    language          = db.Column(db.String(16), default='en')
    language_override = db.Column(db.String(16), nullable=True)   # set by user; beats scraper value
    country           = db.Column(db.String(8), default='US')
    tags              = db.Column(db.Text, nullable=True)          # comma-separated raw tags/groups from source
    playlist_group    = db.Column(db.Text, nullable=True)          # exact M3U group-title, even when the group disappears upstream
    number            = db.Column(db.Integer)
    number_pinned     = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # True when user has manually set/locked this channel number
    provider_number   = db.Column(db.String(16), nullable=True)   # upstream's own channel number as text (may be a sub-channel, e.g. "305.2"); refreshed every scrape, never used by the integer allocator
    pinned_chno       = db.Column(db.String(16), nullable=True)   # user lock to a decimal number ("700.1"); output-only, wins over every other number; whole-number locks use number/number_pinned
    gracenote_id      = db.Column(db.String(32), nullable=True)   # e.g. EP012345678; set by scraper or user
    gracenote_locked  = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # True when user manually sets/locks Gracenote ID
    gracenote_mode    = db.Column(db.String(16), default='auto', nullable=False, server_default='auto')  # auto | manual | off
    guide_key         = db.Column(db.String(256), nullable=True)  # provider-specific guide lookup key (e.g. Plex gridKey)
    description       = db.Column(db.Text, nullable=True)         # optional channel description from scraper
    user_note         = db.Column(db.Text, nullable=True)         # free-form note set by user
    disable_reason    = db.Column(db.String(64), nullable=True)  # e.g. 'DRM'; set by play proxy
    stream_info       = db.Column(db.JSON, nullable=True)        # populated by audit/inspect: max_resolution, video_codec, has_4k, variants
    custom_headers    = db.Column(db.JSON, nullable=True)       # headers required to access stream (custom channels)
    proxy_segments    = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # route segments through FC proxy
    page_url          = db.Column(db.Text, nullable=True)                     # original page URL for re-detection
    redetect_on_play  = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # re-scrape page_url at play time (TTL 5 min)
    guide_title       = db.Column(db.Text, nullable=True)                     # placeholder-guide programme title, when it differs from the channel name (playlist tvc-guide-title)
    guide_art         = db.Column(db.Text, nullable=True)                     # placeholder-guide programme image (playlist tvc-guide-art)
    guide_block_minutes = db.Column(db.Integer, nullable=True)               # EPG placeholder block size for custom channels (None = 60)
    guide_extra       = db.Column(db.Integer, nullable=True)                  # playlist channels: which of the playlist's additional guides (1-3) supplies its listings; None = the main guide
    guide_extra_id    = db.Column(db.Text, nullable=True)                     # that guide's channel id (e.g. Sky NZ "54"); set by user, kept across imports
    is_duplicate      = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # set by user — manual duplicate label (does not disable)
    is_active         = db.Column(db.Boolean, default=True, nullable=False, server_default=db.text('1'))   # set by scraper — channel exists upstream
    is_enabled        = db.Column(db.Boolean, default=True, nullable=False, server_default=db.text('1'))   # set by user or auto-disable — include in M3U/EPG
    user_disabled     = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # user turned it off; automatic recovery must not turn it back on
    requires_drm_bridge = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # set by audit — DRM channel served only via the PrismCast bridge (excluded from standard feed, kept is_active)
    review_state      = db.Column(db.String(16), default='approved', nullable=False, server_default='approved')  # approved | pending — pending channels are held out of all feeds until reviewed
    scrape_pinned     = db.Column(db.Boolean, default=False, nullable=False, server_default=db.text('0'))  # user override: stay active even if missed by scraper
    last_seen_at      = db.Column(db.DateTime(timezone=True), nullable=True)
    first_seen_at     = db.Column(db.DateTime(timezone=True), nullable=True)  # set once on true insert; survives guide_key row-rebind
    went_inactive_at  = db.Column(db.DateTime(timezone=True), nullable=True)
    retire_at         = db.Column(db.DateTime(timezone=True), nullable=True)
    delete_at         = db.Column(db.DateTime(timezone=True), nullable=True)
    sport             = db.Column(db.String(64), nullable=True)    # event's sport in app.sports' vocabulary; set by scraper
    league            = db.Column(db.String(128), nullable=True)   # event's league as the source names it
    returned_at       = db.Column(db.DateTime(timezone=True), nullable=True)
    identity_changed_at = db.Column(db.DateTime(timezone=True), nullable=True)  # set by scraper when an enabled slot's content changed upstream (guide_key/name swap) — needs Gracenote review
    previous_name       = db.Column(db.String(256), nullable=True)  # the occupant's name before the last content swap (paired with identity_changed_at)
    previous_gracenote_id = db.Column(db.String(32), nullable=True)  # the Gracenote ID held before the last content swap re-synced it
    content_swap_count  = db.Column(db.Integer, default=0, nullable=False, server_default=db.text('0'))  # times this slot's content rotated under a stable ID — marks rotating/featured slots
    missed_scrapes    = db.Column(db.Integer, default=0, nullable=False, server_default=db.text('0'))
    created_at        = db.Column(db.DateTime(timezone=True),
                                  default=lambda: datetime.now(timezone.utc))
    updated_at        = db.Column(db.DateTime(timezone=True),
                                  default=lambda: datetime.now(timezone.utc),
                                  onupdate=lambda: datetime.now(timezone.utc))

    programs = db.relationship('Program', backref='channel', lazy='dynamic',
                                cascade='all, delete-orphan')

    __table_args__ = (
        db.UniqueConstraint('source_id', 'source_channel_id', name='uq_source_channel'),
        db.Index('idx_channels_source_id', 'source_id'),
        db.Index('idx_channels_active', 'is_active', 'is_enabled'),
    )

    def auto_enable(self):
        """Turn the channel back on after an automatic disable, unless the user
        turned it off. Every automatic re-enable goes through here."""
        if not self.user_disabled:
            self.is_enabled = True

    def set_user_enabled(self, enabled):
        """An explicit enable/disable by the user."""
        self.is_enabled = bool(enabled)
        self.user_disabled = not enabled

    def __repr__(self):
        return f'<Channel {self.name}>'

    @property
    def logo_display_url(self):
        return _logo_display_url(self.logo_url)

    def to_dict(self):
        return {
            'id':               self.id,
            'source_id':        self.source_id,
            'source_name':      self.source.name if self.source else None,
            'name':             self.name,
            'slug':             self.slug,
            'logo_url':         self.logo_url,
            'logo_display_url': _logo_display_url(self.logo_url),
            'logo_url_pinned':  bool(self.logo_url_pinned),
            'stream_url':       self.stream_url,
            'stream_type':      self.stream_type,
            'category':          self.category,
            'category_override': self.category_override,
            'language':          self.language,
            'language_override': self.language_override,
            'country':          self.country,
            'number':           self.number,
            'number_pinned':    bool(self.number_pinned),
            'provider_number':  self.provider_number,
            'pinned_chno':      self.pinned_chno,
            'gracenote_id':     self.gracenote_id,
            'gracenote_locked': self.gracenote_locked,
            'gracenote_mode':   self.gracenote_mode or 'auto',
            'guide_key':        self.guide_key,
            'playlist_group':   self.playlist_group,
            'description':      self.description,
            'user_note':        self.user_note,
            'is_active':        self.is_active,
            'review_state':     self.review_state or 'approved',
            'first_seen_at':    self.first_seen_at.isoformat() if self.first_seen_at else None,
            'scrape_pinned':    bool(self.scrape_pinned),
            'disable_reason':   self.disable_reason,
            'requires_drm_bridge': bool(self.requires_drm_bridge),
            'is_duplicate':     self.is_duplicate,
            'is_enabled':       self.is_enabled,
            'custom_headers':    self.custom_headers or {},
            'proxy_segments':    bool(self.proxy_segments),
            'page_url':          self.page_url,
            'redetect_on_play':  bool(self.redetect_on_play),
            'guide_block_minutes': self.guide_block_minutes,
            'guide_extra':     self.guide_extra,
            'guide_extra_id':  self.guide_extra_id,
            'last_seen_at':     self.last_seen_at.isoformat() if self.last_seen_at else None,
            'retire_at':       self.retire_at.isoformat() if self.retire_at else None,
            'delete_at':       self.delete_at.isoformat() if self.delete_at else None,
            'sport':           self.sport,
            'league':          self.league,
            'identity_changed_at': self.identity_changed_at.isoformat() if self.identity_changed_at else None,
            'previous_name':    self.previous_name,
            'previous_gracenote_id': self.previous_gracenote_id,
            'content_swap_count': self.content_swap_count or 0,
            'missed_scrapes':   self.missed_scrapes or 0,
        }


class Program(db.Model):
    __tablename__ = 'programs'

    id            = db.Column(db.Integer, primary_key=True)
    channel_id    = db.Column(db.Integer, db.ForeignKey('channels.id'), nullable=False)
    title         = db.Column(db.String(512), nullable=False)
    description   = db.Column(db.Text)
    start_time    = db.Column(db.DateTime(timezone=True), nullable=False)
    end_time      = db.Column(db.DateTime(timezone=True), nullable=False)
    poster_url    = db.Column(db.Text)
    category      = db.Column(db.String(128))
    rating        = db.Column(db.String(16))
    episode_title = db.Column(db.String(256))
    season        = db.Column(db.Integer)
    episode       = db.Column(db.Integer)
    original_air_date = db.Column(db.Date, nullable=True)
    is_live           = db.Column(db.Boolean, nullable=True)
    program_type      = db.Column(db.String(16), nullable=True)  # "movie", "episode", or None
    series_id         = db.Column(db.String(64), nullable=True)
    episode_id        = db.Column(db.String(64), nullable=True)

    __table_args__ = (
        db.Index('idx_programs_channel_id', 'channel_id'),
        db.Index('idx_programs_end_time', 'end_time'),
        db.Index('idx_programs_start_time', 'start_time'),
        db.Index('idx_programs_channel_end_start', 'channel_id', 'end_time', 'start_time'),
    )

    def __repr__(self):
        return f'<Program {self.title} @ {self.start_time}>'


class Feed(db.Model):
    """
    A named, filtered sub-feed that exposes its own /m3u and /epg.xml URLs.
    Filters are stored as a JSON dict and passed directly to generate_m3u()
    / generate_xmltv() at request time — no denormalisation needed.

    Filter keys (all optional):
      sources      list[str]  — Source.name values to include
      categories   list[str]  — channel category strings
      languages    list[str]  — ISO 639-1 codes
      sports       list[str]  — app.sports names; channels without a sport don't match
      max_channels int        — cap on channels returned
    """
    __tablename__ = 'feeds'

    id          = db.Column(db.Integer, primary_key=True)
    slug        = db.Column(db.String(64), unique=True, nullable=False)   # URL-safe, permanent
    name        = db.Column(db.String(128), nullable=False)
    description = db.Column(db.Text, default='')
    filters     = db.Column(db.JSON, default=dict)
    chnum_start = db.Column(db.Integer, nullable=True)   # starting tvg-chno for this feed's M3U output
    guide_mode  = db.Column(db.String(16), nullable=False, default='mixed', server_default='mixed')  # 'split' = separate XMLTV + Gracenote playlists; 'mixed' = one playlist (Channels DVR 2026.08.25+)
    source_order = db.Column(db.JSON, nullable=True)   # Source.name list numbered first, in this order (app.chnum); applies to new numbers, so to all on Renumber
    is_enabled  = db.Column(db.Boolean, default=True)
    created_at  = db.Column(db.DateTime(timezone=True),
                            default=lambda: datetime.now(timezone.utc))
    updated_at  = db.Column(db.DateTime(timezone=True),
                            default=lambda: datetime.now(timezone.utc),
                            onupdate=lambda: datetime.now(timezone.utc))

    def channel_count(self) -> int:
        from .generators.m3u import _build_channel_query, feed_to_query_filters
        return _build_channel_query(feed_to_query_filters(self.filters or {})).count()

    def __repr__(self):
        return f'<Feed {self.slug}>'

    def to_dict(self, base_url: str = '') -> dict:
        base_url = (base_url or '').rstrip('/')
        native_enabled = bool(AppSettings.get().native_output_enabled)
        return {
            'id':          self.id,
            'slug':        self.slug,
            'name':        self.name,
            'description': self.description,
            'filters':     self.filters or {},
            'chnum_start': self.chnum_start,
            'guide_mode':  self.guide_mode or 'split',
            'source_order': list(self.source_order or []),
            'is_enabled':  self.is_enabled,
            'created_at':  self.created_at.isoformat() if self.created_at else None,
            'updated_at':  self.updated_at.isoformat() if self.updated_at else None,
            # Convenience URLs for the client / admin UI
            'm3u_url':        f'{base_url}/feeds/{self.slug}/m3u',
            'epg_url':        f'{base_url}/feeds/{self.slug}/epg.xml',
            # Split guide mode only: a mixed feed has no separate Gracenote playlist.
            'gracenote_url':  (f'{base_url}/feeds/{self.slug}/m3u/gracenote'
                               if (self.guide_mode or 'split') != 'mixed' else None),
            'mixed_url':      f'{base_url}/feeds/{self.slug}/m3u/mixed',
            'native_m3u_url': f'{base_url}/feeds/{self.slug}/native/m3u' if native_enabled else None,
            'native_epg_url': f'{base_url}/feeds/{self.slug}/native/epg.xml' if native_enabled else None,
        }


class FeedChannelNumber(db.Model):
    """Persistent feed-specific channel number assignments (sticky tvg-chno for feeds)."""
    __tablename__ = 'feed_channel_numbers'

    feed_id    = db.Column(db.Integer, db.ForeignKey('feeds.id',    ondelete='CASCADE'), primary_key=True)
    channel_id = db.Column(db.Integer, db.ForeignKey('channels.id', ondelete='CASCADE'), primary_key=True)
    number     = db.Column(db.Integer, nullable=False)

    __table_args__ = (db.Index('ix_feed_channel_numbers_feed_id', 'feed_id'),)


class ChannelNumber(db.Model):
    """A channel's number in one numbering scope -- the only record of it.

    scope_id is a feed id, or one of the master scopes (0, -1, -2, see
    app.chnum), so it has no foreign key. released_at is set
    while the channel is out of the scope and its number is held for it.
    locked marks a number the user set in a feed's editor (a feed lock).
    Written only by app.chnum. (FeedChannelNumber is the previous store, left
    untouched so a downgrade still finds its numbers.)
    """
    __tablename__ = 'channel_numbers'

    scope_id    = db.Column(db.Integer, primary_key=True, autoincrement=False)
    channel_id  = db.Column(db.Integer, db.ForeignKey('channels.id', ondelete='CASCADE'),
                            primary_key=True, autoincrement=False)
    number      = db.Column(db.Integer, nullable=False)
    released_at = db.Column(db.DateTime, nullable=True)
    locked      = db.Column(db.Boolean, nullable=False, default=False,
                            server_default=db.text('0'))

    __table_args__ = (
        db.UniqueConstraint('scope_id', 'number', name='uq_channel_numbers_scope_number'),
        db.Index('ix_channel_numbers_channel_id', 'channel_id'),
    )


class AppSettings(db.Model):
    """Single-row global settings table (always id=1)."""
    __tablename__ = 'app_settings'

    id                   = db.Column(db.Integer, primary_key=True)
    global_chnum_start   = db.Column(db.Integer, nullable=True)  # master tvg-chno start for ungrouped sources
    master_chnum_start   = db.Column(db.Integer, nullable=True)  # where the main numbers (Default feed + master playlists) start; follows the Default feed's start
    master_gracenote_chnum_start = db.Column(db.Integer, nullable=True)  # unused since the main numbers were unified (app.chnum)
    chnum_seeded_at      = db.Column(db.DateTime, nullable=True)  # channel_numbers seeded from the previous numbering (app.chnum.seed_channel_numbers)
    chnum_unified_at     = db.Column(db.DateTime, nullable=True)  # Default feed and master playlists made one set of numbers (app.chnum.unify_main_numbers)
    chnum_locks_scoped_at = db.Column(db.DateTime, nullable=True)  # Channels-page locks made main-numbers-only; feed rows they held became feed locks (app.chnum.scope_main_locks)
    channels_dvr_url     = db.Column(db.Text, nullable=True)     # e.g. http://192.168.1.x:8089
    public_base_url      = db.Column(db.Text, nullable=True)     # e.g. http://192.168.1.x:5523
    timezone_name        = db.Column(db.String(64), nullable=True)  # IANA timezone, e.g. America/New_York
    lite_mode            = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # UI preference only; fresh installs opt in during schema setup
    whats_new_seen_at    = db.Column(db.DateTime, nullable=True)  # "Since you last looked" baseline: sources/channels newer than this are new to the user
    auto_allow_new_channels = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # newly-scraped channels enter feeds enabled (vs. held for review)
    event_channels_skip_review = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # new fc:event channels enter enabled even when the source policy is review (#83)
    gracenote_auto_fill  = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # scrapers auto-assign Gracenote IDs
    dvr_epg_auto_refresh = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # hourly PUT to Channels DVR lineups
    native_output_enabled = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # publish native scraped-only feed M3U and XML outputs
    image_proxy_enabled  = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # proxy/cache logos and posters in output
    epg_program_posters  = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # XMLTV: per-programme <icon> poster
    event_guide_filler   = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # XMLTV: "Event Not Started"/"Event Ended" blocks around event channels' programmes
    m3u_rewrite_timestamps = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # experimental: add Channels DVR timestamp-rewrite directive to M3U entries
    gracenote_map_url          = db.Column(db.Text, nullable=True)      # remote community CSV URL (defaults to built-in Gist)
    gracenote_exclusions_url   = db.Column(db.Text, nullable=True)      # remote known-bad-ID CSV URL (defaults to built-in Gist)
    gracenote_contribution_url = db.Column(db.Text, nullable=True)      # webhook URL for submitting community contributions
    last_contribution_at       = db.Column(db.DateTime, nullable=True)  # server-side rate-limit: last successful submission
    prismcast_url        = db.Column(db.Text, nullable=True)     # PrismCast capture server, e.g. http://192.168.1.x:5589 (DRM bridge)
    prismcast_inner_url  = db.Column(db.Text, nullable=True)     # base URL PrismCast's Chrome uses to reach /watch (loopback/HTTPS for EME secure-context); falls back to public_base_url
    prismcast_max_height = db.Column(db.Integer, nullable=False, default=0, server_default=db.text('0'))  # max source height for /watch playback through PrismCast; 0 = auto
    # Kept for compatibility with pre-bridge-page clients.  New code uses the two
    # explicit settings below: the global policy gate and the PrismCast method.
    drm_bridge_enabled   = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))
    bridge_enabled       = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # global: keep bridge-compatible DRM channels eligible
    prismcast_enabled    = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # method: use PrismCast/Chrome capture
    charon_enabled       = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # method: use a Charon server (Windows Chrome capture) via its /stream/url
    charon_url           = db.Column(db.Text, nullable=True)     # Charon server, e.g. http://192.168.1.x:48590
    tvtv_cache_last_attempt_at = db.Column(db.DateTime, nullable=True)  # throttles startup retry loops when tvtv cache refresh fails
    fc_player_bridge_enabled      = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # FastChannels Player remote-play trigger (app/fc_player_bridge.py) feature toggle
    fc_player_bridge_adb_address  = db.Column(db.Text, nullable=True)  # adb address for the device running the FastChannels Player app, e.g. 192.168.86.91:5555
    fc_player_bridge_encoder_url  = db.Column(db.Text, nullable=True)  # HDMI encoder's fixed output stream URL
    fc_player_bridge_hdmi_enabled = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # method: the single fixed HDMI Capture path (encoder_url); upgraders with a saved URL are backfilled on in schema.py
    fc_player_bridge_idle_stop_enabled = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # stop the device when Channels DVR activity + the web player's heartbeat both go quiet
    fc_player_bridge_captions_enabled  = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # render an English subtitle/CC track when the stream advertises one
    fc_player_bridge_audio_mode   = db.Column(db.Text, nullable=False, default='auto', server_default=db.text("'auto'"))  # 'auto' | 'pcm' (decode Dolby on the device) | 'stereo' (prefer a stereo AAC track, else pcm)
    fc_player_bridge_ah4c_enabled = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # ah4c (github.com/sullrich/ah4c) as the HDMI-capture front end instead of the single fixed encoder_url
    fc_player_bridge_ah4c_url     = db.Column(db.Text, nullable=True)  # ah4c's own base URL, e.g. http://192.168.1.30:7654 — where its /play/tuner/<channel> lives
    ah4c_capture_fallover         = db.Column(db.Boolean, nullable=False, default=True, server_default=db.text('1'))  # play_auto: send a tune to Built-in Capture when every ah4c tuner is busy (app/ah4c_routing.py)
    external_player_enabled       = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # Bridge → External tuners: /api/external-player/v1 for tuners like APITuner (app/routes/external_player.py)
    external_player_token         = db.Column(db.Text, nullable=True)  # bearer token for that API, generated when it's turned on; FC_EXTERNAL_PLAYER_TOKEN overrides it
    external_player_feed_slug     = db.Column(db.String(64), nullable=True)  # NULL includes all eligible channels
    adbtuner_enabled              = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))  # Bridge → ADBTuner: ADBTuner manages the devices and encoders and calls /play/fc-player/...?adb= (app/adbtuner.py)
    adbtuner_url                  = db.Column(db.Text, nullable=True)  # ADBTuner's base URL, e.g. http://192.168.1.30:7968
    adbtuner_api_key              = db.Column(db.Text, nullable=True)  # ADBTuner's API key (x-api-key), only needed when its authentication is on
    adbtuner_list_id              = db.Column(db.Integer, nullable=True)  # id of the passthrough list Set up created in ADBTuner; part of every ADBTuner stream URL
    # JSON snapshot of the Fire TV's display settings immediately before FastChannels
    # first applies its headless preset. Lets the Device Controls modal restore the
    # user's own values instead of guessing what “normal” means for their device.
    fc_player_device_settings_backup = db.Column(db.Text, nullable=True)
    # UI-editable twin of the various FC_*_DEBUG env vars (see app/debug_flag.py) —
    # it lets someone who can't add an environment variable and rebuild (most real
    # users) turn on logger.debug lines and opt-in diagnostics from Settings. Off by
    # default: this is meant to be flipped on briefly while reproducing a specific
    # issue, not left running.
    debug_logging_enabled = db.Column(db.Boolean, nullable=False, default=False, server_default=db.text('0'))
    # Optional admin UI login (app/admin_auth.py) — on while a password hash is set.
    admin_username       = db.Column(db.Text, nullable=True)
    admin_password_hash  = db.Column(db.Text, nullable=True)

    @staticmethod
    def _env_int(name: str) -> int | None:
        raw = (os.environ.get(name) or '').strip()
        if not raw:
            return None
        try:
            value = int(raw)
        except ValueError:
            return None
        return value if value > 0 else None

    @staticmethod
    def _env_str(name: str) -> str | None:
        raw = (os.environ.get(name) or '').strip().rstrip('/')
        return raw or None

    @classmethod
    def env_global_chnum_start(cls) -> int | None:
        return cls._env_int('MASTER_CHANNEL_NUMBER_START')

    @classmethod
    def env_public_base_url(cls) -> str | None:
        return cls._env_str('FASTCHANNELS_SERVER_URL')

    @classmethod
    def env_channels_dvr_url(cls) -> str | None:
        return cls._env_str('CHANNELS_DVR_SERVER_URL')

    def effective_global_chnum_start(self) -> int | None:
        # Primary source is now the default Feed's chnum_start column.
        # AppSettings.global_chnum_start is legacy; schema migration copies it
        # to the feed row on first boot after upgrade.
        default_feed = Feed.query.filter_by(slug='default').first()
        if default_feed and default_feed.chnum_start is not None:
            return default_feed.chnum_start
        return self.env_global_chnum_start()

    def effective_public_base_url(self) -> str | None:
        # Precedence mirrors public_base_url_config(): DB column, then the
        # FASTCHANNELS_SERVER_URL env, then the legacy PUBLIC_BASE_URL env.
        # PUBLIC_BASE_URL must be a first-class fallback here so every consumer
        # (settings API, M3U/XMLTV artifact builds, play proxy) honours it —
        # otherwise an env-only PUBLIC_BASE_URL gets ignored and output URLs
        # fall back to localhost.
        value = (self.public_base_url or '').strip().rstrip('/')
        return value or self.env_public_base_url() or self._env_str('PUBLIC_BASE_URL')

    def effective_channels_dvr_url(self) -> str | None:
        value = (self.channels_dvr_url or '').strip().rstrip('/')
        return value or self.env_channels_dvr_url()

    @classmethod
    def env_prismcast_url(cls) -> str | None:
        return cls._env_str('PRISMCAST_URL')

    @classmethod
    def env_prismcast_inner_url(cls) -> str | None:
        return cls._env_str('PRISMCAST_INNER_URL')

    def effective_prismcast_url(self) -> str | None:
        value = (self.prismcast_url or '').strip().rstrip('/')
        return value or self.env_prismcast_url()

    def prismcast_bridge_active(self) -> bool:
        """Whether PrismCast is an enabled bridge method, independent of its URL."""
        return bool(self.bridge_enabled and self.prismcast_enabled)

    def prismcast_capture_configured(self) -> bool:
        """Whether the enabled PrismCast Capture method has a usable server URL."""
        return bool(self.prismcast_bridge_active() and self.effective_prismcast_url())

    def effective_charon_url(self) -> str | None:
        value = (self.charon_url or '').strip().rstrip('/')
        return value or self._env_str('CHARON_URL')

    def charon_bridge_active(self) -> bool:
        """Whether Charon is an enabled bridge method, independent of its URL."""
        return bool(self.bridge_enabled and self.charon_enabled)

    def charon_capture_configured(self) -> bool:
        """Whether the enabled Charon method has a usable server URL."""
        return bool(self.charon_bridge_active() and self.effective_charon_url())

    def effective_prismcast_inner_url(self) -> str | None:
        # Base URL PrismCast's headless Chrome uses to load this server's /watch
        # pages. For DRM (EME) it must be a browser-trusted SECURE CONTEXT:
        # loopback (http://127.0.0.1:<port>) when co-located, or trusted HTTPS.
        # Falls back to public_base_url (fine for non-DRM channels).
        value = (self.prismcast_inner_url or '').strip().rstrip('/')
        return value or self.env_prismcast_inner_url() or self.effective_public_base_url()

    @classmethod
    def env_fc_player_bridge_adb_address(cls) -> str | None:
        return cls._env_str('FC_PLAYER_BRIDGE_ADB_ADDRESS')

    def effective_fc_player_bridge_adb_address(self) -> str | None:
        value = (self.fc_player_bridge_adb_address or '').strip()
        return value or self.env_fc_player_bridge_adb_address()

    @classmethod
    def env_fc_player_bridge_encoder_url(cls) -> str | None:
        return cls._env_str('FC_PLAYER_BRIDGE_ENCODER_URL')

    def saved_fc_player_bridge_encoder_url(self) -> str | None:
        """The configured capture stream URL whether or not HDMI Capture is on —
        for showing the field on the Bridge page. Everything that acts on the URL
        uses effective_fc_player_bridge_encoder_url() instead."""
        value = (self.fc_player_bridge_encoder_url or '').strip().rstrip('/')
        return value or self.env_fc_player_bridge_encoder_url()

    def effective_fc_player_bridge_encoder_url(self) -> str | None:
        """None unless HDMI Capture is actually turned on, same contract as the
        ah4c URL below — so a leftover URL can't keep the fixed-encoder path alive
        (the M3U, the DVR push, the play route's redirect) after it's switched off."""
        if not self.fc_player_bridge_hdmi_enabled:
            return None
        return self.saved_fc_player_bridge_encoder_url()

    @classmethod
    def env_fc_player_bridge_ah4c_url(cls) -> str | None:
        return cls._env_str('FC_PLAYER_BRIDGE_AH4C_URL')

    def effective_fc_player_bridge_ah4c_url(self) -> str | None:
        """None unless ah4c support is actually turned on — every caller (the M3U
        URL variant, the DVR-push option) should treat that as "ah4c isn't set up"
        rather than checking the enabled flag separately everywhere."""
        if not self.fc_player_bridge_ah4c_enabled:
            return None
        value = (self.fc_player_bridge_ah4c_url or '').strip().rstrip('/')
        return value or self.env_fc_player_bridge_ah4c_url()

    def effective_adbtuner_url(self) -> str | None:
        """ADBTuner's base URL, None unless the ADBTuner method is on (same
        contract as effective_fc_player_bridge_ah4c_url)."""
        if not self.adbtuner_enabled:
            return None
        return (self.adbtuner_url or '').strip().rstrip('/') or None

    _DEFAULT_GRACENOTE_MAP_URL = (
        'https://gist.githubusercontent.com/kineticman/'
        '87765d469610233f894c9c225cb4f2ca/raw/gistfile1.txt'
    )
    _DEFAULT_GRACENOTE_EXCLUSIONS_URL = (
        'https://gist.githubusercontent.com/kineticman/'
        'd15d0d96ef09b0c159f016f8d4b881d7/raw/gistfile1.txt'
    )
    _DEFAULT_CONTRIBUTION_URL = (
        'https://hook.us2.make.com/op063u88o0mx9noggvv9wgx4gass96iv'
    )

    def effective_gracenote_map_url(self) -> str:
        return (self.gracenote_map_url or '').strip() or self._DEFAULT_GRACENOTE_MAP_URL

    def effective_gracenote_exclusions_url(self) -> str:
        return (self.gracenote_exclusions_url or '').strip() or self._DEFAULT_GRACENOTE_EXCLUSIONS_URL

    def effective_gracenote_contribution_url(self) -> str:
        return (self.gracenote_contribution_url or '').strip() or self._DEFAULT_CONTRIBUTION_URL

    def effective_timezone_name(self) -> str:
        from .timezone_utils import current_timezone_name
        return current_timezone_name(self.timezone_name)

    @classmethod
    def get(cls):
        """Return the single settings row, creating it if absent."""
        row = cls.query.get(1)
        if row is None:
            row = cls(id=1)
            db.session.add(row)
            db.session.commit()
        return row


class TvtvProgramCache(db.Model):
    """
    Airings per Gracenote station, whichever guide provider supplied them
    (Gracenote's listings site or tvtv.us; see app/guide_cache.py, the only
    writer and the read API). The table keeps its historical name. `subtitle`
    is the episode title; a program's other details live in TmsProgram,
    joined on program_id.
    """
    __tablename__ = 'tvtv_program_cache'

    id          = db.Column(db.Integer, primary_key=True)
    station_id  = db.Column(db.String(32),  nullable=False)
    lineup      = db.Column(db.String(64),  nullable=False)
    program_id  = db.Column(db.String(32),  nullable=True)
    title       = db.Column(db.String(512), nullable=False)
    subtitle    = db.Column(db.String(512), nullable=True)
    start_time  = db.Column(db.DateTime(timezone=True), nullable=False)
    end_time    = db.Column(db.DateTime(timezone=True), nullable=False)
    fetched_at  = db.Column(db.DateTime(timezone=True), nullable=False,
                            default=lambda: datetime.now(timezone.utc))
    source      = db.Column(db.String(16), nullable=True)   # 'gracenote' | 'tvtv'

    __table_args__ = (
        db.UniqueConstraint('station_id', 'start_time', name='uq_tvtv_station_start'),
        db.Index('idx_tvtv_station_start', 'station_id', 'start_time'),
        db.Index('idx_tvtv_end_time',      'end_time'),
    )


class TmsProgram(db.Model):
    """
    What we know about a TMS program id (EP…/SH…/MV…), from any guide provider.
    Written by app/guide_cache.py, which merges: a provider's empty field never
    blanks a stored one. detail_checked_at stamps a by-id detail lookup so a
    miss isn't retried every scrape.
    """
    __tablename__ = 'tms_programs'

    program_id    = db.Column(db.String(32), primary_key=True)
    title         = db.Column(db.String(512), nullable=True)
    episode_title = db.Column(db.String(512), nullable=True)
    season        = db.Column(db.Integer, nullable=True)
    episode       = db.Column(db.Integer, nullable=True)
    description   = db.Column(db.Text, nullable=True)
    rating        = db.Column(db.String(32), nullable=True)
    release_year  = db.Column(db.Integer, nullable=True)
    series_id     = db.Column(db.String(32), nullable=True)
    image         = db.Column(db.String(256), nullable=True)
    source        = db.Column(db.String(16), nullable=True)
    last_seen     = db.Column(db.DateTime(timezone=True), nullable=True)
    detail_checked_at = db.Column(db.DateTime(timezone=True), nullable=True)

    __table_args__ = (
        db.Index('idx_tms_programs_last_seen', 'last_seen'),
    )


class GuideStation(db.Model):
    """
    A Gracenote station whose guide FastChannels caches (app/guide_cache.py).
    pinned rows come from app/data/guide_stations.json and are always cached;
    the rest are recorded as scrapers read them (via Redis, flushed here by
    each refresh) and kept while read within guide_cache._NEED_WINDOW_DAYS.
    """
    __tablename__ = 'guide_stations'

    station_id   = db.Column(db.String(32), primary_key=True)
    source       = db.Column(db.String(64), nullable=True)
    name         = db.Column(db.String(128), nullable=True)
    pinned       = db.Column(db.Boolean, nullable=False, default=False)
    first_needed = db.Column(db.DateTime(timezone=True), nullable=True)
    last_needed  = db.Column(db.DateTime(timezone=True), nullable=True)
