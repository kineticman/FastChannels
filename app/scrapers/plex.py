# app/scrapers/plex.py
#
# Plex — FAST live TV scraper
#
# Auth flow (fully anonymous, no credentials):
#   1. GET https://watch.plex.tv/                         → session cookies
#   2. POST https://plex.tv/api/v2/users/anonymous        → authToken (anon JWT)
#   3. GET https://watch.plex.tv/live-tv?_rsc=<rand>      → RSC text blob
#      contains all channel metadata + current/next EPG airings
#   4. resolve(): GET epg.provider.plex.tv/library/parts/{id}.m3u8?X-Plex-Token=…
#                 → the master playlist (once a 302 to AWS MediaTailor)
#
# stream_url stored as: plex://{channel_id}
# UUID identifiers generated once and persisted in source.config for consistency.

from __future__ import annotations

import json
import logging
import random
import re as _re
import subprocess
import string
import time
import xml.etree.ElementTree as ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote_plus
from uuid import uuid4

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .base import BaseScraper, ChannelData, ProgramData, StreamDeadError, format_http_reason, infer_language_from_metadata, null_placeholder_season_episode
from .category_utils import infer_category_from_name, category_for_channel as _category_for_channel
from ..gracenote_map import resolve_gracenote

logger = logging.getLogger(__name__)

_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36"
)
_PRODUCT  = "Plex Mediaverse"
_EPG_HOST = "https://epg.provider.plex.tv"
# Pause before asking a channel that answered 500 a second time (audit only).
_AUDIT_500_RETRY_SECS = 3
_PLEX_EXTRA_DAYS = 4
_PLEX_GUIDE_WORKERS = 6
_PLEX_LUMA_WORKERS = 4

# Plex channel IDs arrive as "{server_id}-{channel_id}" (both 24-char hex).
# The server prefix rotates when Plex migrates infrastructure; the channel
# part (same as gridKey) is stable.  Always normalise to the channel part.
_PLEX_COMPOUND_ID_RE = _re.compile(r'^[0-9a-f]{24}-([0-9a-f]{24})$')

# Encoded Next.js router state expected by watch.plex.tv RSC endpoint
_NEXT_ROUTER_STATE_TREE = (
    "%5B%22%22%2C%7B%22children%22%3A%5B%5B%22locale%22%2C%22en%22%2C%22d%22%5D%2C"
    "%7B%22children%22%3A%5B%22(shell)%22%2C%7B%22children%22%3A%5B%22(home)%22%2C"
    "%7B%22children%22%3A%5B%22__PAGE__%22%2C%7B%7D%2Cnull%2Cnull%5D%7D%2Cnull%2Cnull%5D%7D"
    "%2Cnull%2Cnull%5D%2C%22modal%22%3A%5B%22(slot)%22%2C%7B%22children%22%3A%5B%22__PAGE__"
    "%22%2C%7B%7D%2Cnull%2Cnull%5D%7D%2Cnull%2Cnull%5D%7D%2Cnull%2Cnull%5D%7D%2Cnull%2Cnull%2Ctrue%5D"
)

# JSON anchor strings that appear before channel-list objects in the RSC blob
_RSC_ANCHORS = ('{"categories":[', '{"channel":{', '{"channels":[')
_CHANNEL_KEYS = {"id", "slug", "title", "thumb"}

# Map Plex category slugs → normalized category labels.
# "featured" is an editorial pick list, not a genre — excluded.
# "en-espanol" / "international" indicate language; handled separately.
_PLEX_CATEGORY_MAP = {
    "entertainment":    "Entertainment",
    "drama":            "Drama",
    "movies":           "Movies",
    "crime":            "True Crime",
    "news":             "News",
    "sports":           "Sports",
    "reality":          "Reality TV",
    "classic-tv":       "Classics",
    "action":           "Action",
    "thriller":         "Thriller",
    "comedy":           "Comedy",
    "daytime-tv":       "Entertainment",
    "game-show":        "Game Shows",
    "nature-travel":    "Nature",
    "history-science":  "History",
    "food-home":        "Food",
    "lifestyle":        "Lifestyle",
    "kids-family":      "Kids",
    "en-espanol":       "En Español",
    "international":    "International",
    "gaming-anime":     "Anime",
    "music":            "Music",
}

# Plex's broader genre groups (renamed late 2026). Each mixes several of our
# categories (explore holds Nature, History, Horror, Sci-Fi, ...), so they are
# only a last resort: used when no mapped genre and no name rule gives one.
_PLEX_FALLBACK_MAP = {
    "explore":           "Nature",
    "food-home-culture": "Lifestyle",
    "bingeworthy":       "Drama",
    "adrenaline-sci-fi": "Action & Adventure",
    "daytime-tv-games":  "Entertainment",
    "global":            "International",
}


# ── RSC parsing helpers ────────────────────────────────────────────────────────

def _find_json_end(text: str, start: int) -> int | None:
    """Return index just past the closing `}` for the JSON object at `start`."""
    depth = 0
    in_str = False
    escape = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return None


def _extract_rsc_objects(text: str) -> list[dict]:
    """Pull all balanced JSON objects that begin with one of _RSC_ANCHORS."""
    results = []
    for anchor in _RSC_ANCHORS:
        pos = 0
        while True:
            start = text.find(anchor, pos)
            if start == -1:
                break
            end = _find_json_end(text, start)
            pos = start + len(anchor)
            if end is None:
                continue
            try:
                obj = json.loads(text[start:end])
                if isinstance(obj, dict):
                    results.append(obj)
            except json.JSONDecodeError:
                pass
    return results


def _walk(node: Any):
    """Depth-first walk over nested dicts/lists."""
    stack = [node]
    while stack:
        cur = stack.pop()
        yield cur
        if isinstance(cur, dict):
            stack.extend(cur.values())
        elif isinstance(cur, list):
            stack.extend(cur)


def _parse_ts(value) -> datetime | None:
    """Parse epoch int, float, or ISO-8601 string to a UTC datetime."""
    if value is None:
        return None
    try:
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, tz=timezone.utc)
        raw = str(value).strip()
        if raw.isdigit():
            return datetime.fromtimestamp(int(raw), tz=timezone.utc)
        if raw.replace(".", "", 1).isdigit() and raw.count(".") <= 1:
            return datetime.fromtimestamp(float(raw), tz=timezone.utc)
        return datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


_PLEX_EP_ONLY  = _re.compile(r'^Episode\s+\d+$', _re.IGNORECASE)
_PLEX_EP_COLON = _re.compile(r'^Episode\s+\d+\s*:\s*(.+)$', _re.IGNORECASE)


def _clean_ep_title(raw: str | None) -> str | None:
    """Drop or fix generic Plex episode titles like 'Episode 3' or 'Episode 1 : Real Name'."""
    if not raw:
        return None
    t = raw.strip()
    if not t or t in ('.', '-', '_'):
        return None
    m = _PLEX_EP_COLON.match(t)
    if m:
        return m.group(1).strip() or None
    if _PLEX_EP_ONLY.match(t):
        return None
    return t


def _parse_date(value: str | None) -> date | None:
    if not value:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    try:
        if "T" in raw:
            raw = raw.split("T", 1)[0]
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        return None


def _parse_year(value: str | None) -> date | None:
    """Plex movie airings carry ``year`` but rarely ``originalAvailableAt``;
    turn it into Jan 1 of that year, the same fallback Pluto uses."""
    raw = str(value or "").strip()
    if not raw.isdigit():
        return None
    year = int(raw)
    if not 1900 <= year <= datetime.now(timezone.utc).year + 1:
        return None
    return datetime(year, 1, 1).date()


def _normalize_plex_id(raw: str | None) -> str | None:
    """Strip the rotating server prefix from a compound Plex channel ID."""
    if not raw:
        return None
    m = _PLEX_COMPOUND_ID_RE.match(raw)
    return m.group(1) if m else raw


def _rand_rsc() -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=5))


# ── Playback identity ─────────────────────────────────────────────────────────
# epg.provider.plex.tv rate-limits per anonymous token, not per IP (probe
# 2026-12-16): a burst of /grid requests on one token left that token's
# manifests answering 429 with Retry-After: 60, while a second token from the
# same IP kept working. So playback (resolve, tune, the playlist proxy) runs on
# its own anonymous identity, apart from the scrape/audit one, and a 429 there
# is answered by minting a new identity rather than waiting out the minute.
#
# The identity lives in Redis so every gunicorn worker and the play path share
# one, and a rotation by one request is adopted by the others instead of each
# minting its own. Source.config keeps a copy for restarts (Redis has no
# persistence).
_PLAYBACK_IDENTITY_KEY = "plex:playback-identity"
_PLAYBACK_ROTATE_LOCK = "plex:playback-identity:lock"
# Longer than the slowest mint (~45 s), so the lock never lapses mid-mint and the
# requests waiting on it see the result.
_PLAYBACK_ROTATE_LOCK_TTL = 60
_PLAYBACK_ROTATE_WAIT = 50
# A refused identity is replaced at most once per this many seconds. If the new
# one is refused as well, Plex is limiting more than one token (the IP, say),
# and minting an anonymous user on every playlist reload would only add load.
_PLAYBACK_MINT_COOLDOWN = 30
_PLAYBACK_MINTED_KEY = "plex:playback-identity:minted"
_PLAYBACK_COOLDOWN_WARNED_KEY = "plex:playback-identity:cooldown-warned"
_redis_client = None


def _redis():
    """Shared Redis handle, or None when it can't be reached (callers fall back
    to the copy in Source.config)."""
    global _redis_client
    if _redis_client is None:
        try:
            import os
            import redis
            _redis_client = redis.from_url(
                os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
                decode_responses=True, socket_timeout=2, socket_connect_timeout=2,
            )
        except Exception as exc:
            logger.warning("[plex] Redis unavailable for playback identity: %s", type(exc).__name__)
            return None
    return _redis_client


def _shared_playback_identity() -> dict | None:
    r = _redis()
    if r is None:
        return None
    try:
        raw = r.get(_PLAYBACK_IDENTITY_KEY)
        data = json.loads(raw) if raw else None
    except Exception:
        return None
    if isinstance(data, dict) and data.get("client_id") and data.get("token"):
        return data
    return None


def token_from_url(url: str) -> str | None:
    """The X-Plex-Token carried in a Plex playlist URL (either case)."""
    from urllib.parse import parse_qs, urlsplit
    query = parse_qs(urlsplit(url).query)
    for name in ("X-Plex-Token", "x-plex-token"):
        if query.get(name):
            return query[name][0]
    return None


def _build_category_map(rsc_objects: list[dict]) -> tuple[dict[str, str], set[str], dict[str, list[str]]]:
    """
    Parse the categories list from RSC objects.
    Returns:
      cat_map   — channel_id → primary category label
      spanish   — set of channel_ids in the en-espanol category (language hint)
      tags_map  — channel_id → list of all category labels (for display)
    """
    cat_map: dict[str, str] = {}
    spanish: set[str] = set()
    tags_map: dict[str, list[str]] = {}

    for obj in rsc_objects:
        cats = obj.get("categories")
        if not isinstance(cats, list) or not cats:
            continue
        for cat in cats:
            slug = cat.get("slug", "")
            for ch in (cat.get("channels") or []):
                cid = ch.get("id")
                if not cid:
                    continue
                if slug == "en-espanol":
                    spanish.add(cid)
                    label = "En Español"
                    if cid not in cat_map:
                        cat_map[cid] = label
                elif slug != "featured":
                    label = _PLEX_CATEGORY_MAP.get(slug)
                    if label:
                        if cid not in cat_map:
                            cat_map[cid] = label
                        if label not in tags_map.get(cid, []):
                            tags_map.setdefault(cid, []).append(label)
        break  # categories list only appears once

    return cat_map, spanish, tags_map


def _parse_luma_fragment(content: str, source_channel_id: str) -> list[ProgramData]:
    """Parse a luma.plex.tv RSC text/x-component payload into ProgramData objects.

    Response format (as of May 2026):
      [{"id":"<24-hex>","title":"...","subtitle":"7:00 PM - 8:00 PM",
        ["badge":{...},] "data":{"guid":"plex://...","beginsAt":...,"endsAt":...},
        "previewData":{...}}, ...]
    The top-level "subtitle" is a time-range display string, not the episode title.
    Episode title lives in previewData.subtitle as before.
    """
    programs: list[ProgramData] = []
    # Match airing objects by their 24-char hex id — robust to new fields inserted
    # between "title" and "data" (subtitle, badge, etc.).
    for m in _re.finditer(r'\{"id":"[a-f0-9]{24}","title":', content):
        pos = m.start()
        depth = 0
        for i in range(pos, min(pos + 8000, len(content))):
            c = content[i]
            if c == '{':
                depth += 1
            elif c == '}':
                depth -= 1
                if depth == 0:
                    try:
                        obj = json.loads(content[pos:i + 1])
                    except json.JSONDecodeError:
                        break
                    data    = obj.get("data", {})
                    preview = obj.get("previewData", {})
                    begins_at = data.get("beginsAt")
                    ends_at   = data.get("endsAt")
                    if not begins_at or not ends_at:
                        break
                    start_dt = _parse_ts(begins_at)
                    end_dt   = _parse_ts(ends_at)
                    if not start_dt or not end_dt:
                        break
                    title    = preview.get("title") or obj.get("title") or "Unknown"
                    # previewData.subtitle is the episode title;
                    # obj["subtitle"] is a time-range string ("7:00 PM - 8:00 PM") — skip it
                    ep_title = preview.get("subtitle") or None
                    if ep_title and _re.match(r'^\d+:\d+ [AP]M', ep_title):
                        ep_title = None
                    summary = preview.get("summary") or None
                    poster  = (preview.get("poster") or {}).get("image", {}).get("url") or None
                    rating  = None
                    for badge in (preview.get("badges") or []):
                        if badge.get("_component") == "Badge":
                            rating = badge.get("label")
                            break
                    season = episode = None
                    for fact in (preview.get("facts") or []):
                        fact_m = _re.match(r'S(\d+)\s*[·•]\s*E(\d+)', fact.get("content", ""))
                        if fact_m:
                            season  = int(fact_m.group(1))
                            episode = int(fact_m.group(2))
                            break
                    # guid encodes media type: plex://episode/... or plex://movie/...
                    # Only trust it when there's real program-specific metadata; gap-fill
                    # filler slots (title == channel name, no ep_title, no S/E) use a
                    # generic guid that misidentifies stand-up specials etc. as movies.
                    guid = data.get("guid") or ""
                    guid_type = guid.split("://")[1].split("/")[0] if "://" in guid else None
                    if guid_type in ("movie", "episode") and (ep_title or season or episode):
                        program_type = guid_type
                    else:
                        program_type = None
                    programs.append(ProgramData(
                        source_channel_id = source_channel_id,
                        title             = title,
                        episode_title     = ep_title,
                        description       = summary,
                        start_time        = start_dt,
                        end_time          = end_dt,
                        poster_url        = poster,
                        rating            = rating,
                        season            = season,
                        episode           = episode,
                        program_type      = program_type,
                    ))
                    break
    return programs


def _find_gaps(
    programs: list[ProgramData],
    horizon_hours: int = 24,
) -> list[tuple[datetime, datetime]]:
    """Return (start, end) gap windows > 30 min within the next horizon_hours."""
    now     = datetime.now(tz=timezone.utc)
    horizon = now + timedelta(hours=horizon_hours)
    windows = sorted(
        (max(p.start_time, now), min(p.end_time, horizon))
        for p in programs
        if p.end_time > now and p.start_time < horizon
    )
    gaps: list[tuple[datetime, datetime]] = []
    cursor = now
    for s, e in windows:
        if s - cursor > timedelta(minutes=30):
            gaps.append((cursor, s))
        cursor = max(cursor, e)
    if horizon - cursor > timedelta(minutes=30):
        gaps.append((cursor, horizon))
    return gaps


def _merge_luma_into_gaps(
    existing: list[ProgramData],
    luma_programs: list[ProgramData],
) -> list[ProgramData]:
    """Return luma airings that don't overlap any existing program."""
    covered = [(p.start_time, p.end_time) for p in existing]
    return [
        lp for lp in luma_programs
        if not any(lp.start_time < e and lp.end_time > s for s, e in covered)
    ]


# ── Scraper ────────────────────────────────────────────────────────────────────

_RESCRAPE_INTERVAL = 3600


class PlexScraper(BaseScraper):

    source_name           = "plex"
    added_in = '1.9.0'
    display_name          = "Plex"
    scrape_interval       = 180  # Multi-day guide horizon; 3h cadence is sufficient
    channel_refresh_hours = 0    # fetch channel list every run — cheap (one grid call + genre maps); avoids channel-list staleness between refreshes
    stream_audit_enabled  = True
    # The guide scrape sends a few thousand /grid requests in ~30 s; hold it
    # while someone is watching so it never competes with playback for Plex's
    # rate limit (see _PLAYBACK_IDENTITY_KEY). plex_proxy notes the playback.
    hold_scrape_while_watching_minutes = 10

    # Fully anonymous — no user credentials required
    config_schema = []

    def __init__(self, config: dict = None):
        super().__init__(config)

        # Stable UUIDs — generated once and persisted so Plex recognises the
        # same "client" across runs (helps with token caching on their end).
        self._client_id = self.config.get("client_id") or str(uuid4())
        self._session_id = self.config.get("session_id") or str(uuid4())
        self._psid = self.config.get("playback_session_id") or str(uuid4())
        self._auth_token: str | None = self.config.get("auth_token")
        # Playback identity (see _PLAYBACK_IDENTITY_KEY), loaded lazily.
        self._pb_client_id: str | None = None
        self._pb_token: str | None = None
        # Set once any channel passes audit_resolve() on this instance (one
        # instance per audit): proof Plex is up, so a lasting 500 is one channel.
        self._audit_ok_seen = False

        if not self.config.get("client_id"):
            self._update_config("client_id",            self._client_id)
            self._update_config("session_id",           self._session_id)
            self._update_config("playback_session_id",  self._psid)

        self.session.headers.update({
            "User-Agent":                 _UA,
            "Accept-Encoding":            "gzip, deflate",
            "Origin":                     "https://watch.plex.tv",
            "Referer":                    "https://watch.plex.tv/",
            "X-Plex-Client-Identifier":   self._client_id,
            "X-Plex-Device":              "Linux",
            "X-Plex-Language":            "en",
            "X-Plex-Platform":            "Chrome",
            "X-Plex-Platform-Version":    "145.0.0.0",
            "X-Plex-Playback-Session-Id": self._psid,
            "X-Plex-Product":             _PRODUCT,
            "X-Plex-Provider-Version":    "6.5.0",
            "X-Plex-Session-Id":          self._session_id,
        })

        self._rsc_cache: str | None = None  # reused within a single scrape run

    # ── Auth ───────────────────────────────────────────────────────────────────

    def pre_run_setup(self) -> None:
        """Acquire anonymous token early so it can be persisted before EPG."""
        self._ensure_auth()

    def _ensure_auth(self, force: bool = False) -> bool:
        if self._auth_token and not force:
            return True
        t0 = time.monotonic()
        try:
            # Seed watch.plex.tv session cookies — required for anonymous auth to succeed
            self.session.get("https://watch.plex.tv/", timeout=15)
        except Exception as exc:
            logger.warning("[plex] watch.plex.tv cookie seed failed: %s", exc)
        try:
            r = self.session.post(
                "https://plex.tv/api/v2/users/anonymous",
                headers={"Accept": "application/json", "Content-Type": "application/json"},
                data=b"",
                timeout=15,
            )
            r.raise_for_status()
            self._auth_token = r.json()["authToken"]
            self._update_config("auth_token", self._auth_token)
            logger.debug("[plex] anonymous auth OK in %.1fs", time.monotonic() - t0)
            return True
        except Exception as exc:
            logger.warning("[plex] anonymous auth failed (%s) — provider API calls may fail", exc)
            return False

    # ── RSC fetch (shared by channels + EPG) ───────────────────────────────────

    def _fetch_rsc(self) -> str:
        if self._rsc_cache:
            return self._rsc_cache
        # Seed watch.plex.tv session cookies — required for RSC endpoint.
        # Do NOT call _ensure_auth() here: the anonymous auth POST to plex.tv
        # sets cross-domain cookies that cause the RSC endpoint to return 500.
        try:
            self.session.get("https://watch.plex.tv/", timeout=15)
        except Exception as exc:
            logger.warning("[plex] watch.plex.tv cookie seed failed: %s", exc)
        t0 = time.monotonic()
        # Only luma gap-fill uses this, so a timeout here must not sink the
        # programs the targeted guide fetch already collected.
        try:
            r = self.session.get(
                f"https://watch.plex.tv/live-tv?_rsc={_rand_rsc()}",
                headers={
                    "Accept":    "*/*",
                    "RSC":       "1",
                    "Next-Url":  "/en",
                },
                timeout=30,
            )
        except requests.RequestException as exc:
            logger.warning(
                "[plex] live-tv RSC fetch failed after %.1fs (%s) — skipping luma gap-fill",
                time.monotonic() - t0,
                exc,
            )
            return ""
        if r.status_code != 200:
            logger.error("[plex] live-tv RSC returned %d", r.status_code)
            return ""
        self._rsc_cache = r.text
        logger.debug(
            "[plex] live-tv RSC fetched in %.1fs (%d bytes)",
            time.monotonic() - t0,
            len(self._rsc_cache),
        )
        return self._rsc_cache

    def _adopt_playback_identity(self, data: dict) -> None:
        self._pb_client_id = data["client_id"]
        self._pb_token = data["token"]

    def _mint_playback_identity(self, reason: str) -> bool:
        """New anonymous user under a new client id, shared via Redis and config."""
        client_id = str(uuid4())
        headers = {"Accept": "application/json", "Content-Type": "application/json",
                   "X-Plex-Client-Identifier": client_id}
        token = None
        for attempt in (1, 2):
            try:
                if attempt == 2:
                    # Same cookie seed _ensure_auth does, only when the plain POST failed.
                    self.session.get("https://watch.plex.tv/", timeout=15)
                r = self.session.post("https://plex.tv/api/v2/users/anonymous",
                                      headers=headers, data=b"", timeout=15)
                r.raise_for_status()
                token = r.json()["authToken"]
                break
            except Exception as exc:
                logger.warning("[plex] playback identity request failed (attempt %d): %s",
                               attempt, type(exc).__name__)
        if not token:
            return False
        data = {"client_id": client_id, "token": token, "minted_at": int(time.time())}
        r = _redis()
        if r is not None:
            try:
                r.set(_PLAYBACK_IDENTITY_KEY, json.dumps(data))
            except Exception:
                pass
        self._update_config("playback_client_id", client_id)
        self._update_config("playback_auth_token", token)
        self._adopt_playback_identity(data)
        logger.info("[plex] new playback identity %s (%s)", client_id[:8], reason)
        return True

    def _ensure_playback_auth(self, *, rejected: str | None = None, reason: str = "first use") -> bool:
        """Make the playback identity usable.

        rejected — a token Plex just refused (401/403/429). Another request may
        have rotated already; its identity is adopted if it differs. Otherwise one
        request takes a short Redis lock and mints a new identity while the rest
        wait for it, so a burst of 429s across streams costs one anonymous user.
        """
        if rejected is None and self._pb_token:
            return True
        shared = _shared_playback_identity()
        if shared and shared["token"] != rejected:
            self._adopt_playback_identity(shared)
            return True
        if rejected is None and not shared:
            # Redis empty (restart) or down: fall back to the persisted copy.
            cid, tok = self.config.get("playback_client_id"), self.config.get("playback_auth_token")
            if cid and tok:
                data = {"client_id": cid, "token": tok}
                r = _redis()
                if r is not None:
                    try:
                        r.set(_PLAYBACK_IDENTITY_KEY, json.dumps(data), nx=True)
                    except Exception:
                        pass
                self._adopt_playback_identity(_shared_playback_identity() or data)
                return True
        r = _redis()
        have_lock = True
        lock_owner = str(uuid4())
        if r is not None:
            try:
                have_lock = bool(r.set(_PLAYBACK_ROTATE_LOCK, lock_owner, nx=True,
                                       ex=_PLAYBACK_ROTATE_LOCK_TTL))
            except Exception:
                have_lock = True
        if not have_lock:
            # Someone else is minting; wait for their result. A mint can take
            # up to ~45 s (cookie seed plus two POSTs at 15 s each).
            deadline = time.monotonic() + _PLAYBACK_ROTATE_WAIT
            while time.monotonic() < deadline:
                time.sleep(0.25)
                shared = _shared_playback_identity()
                if shared and shared["token"] != rejected:
                    self._adopt_playback_identity(shared)
                    return True
                try:
                    if not r.exists(_PLAYBACK_ROTATE_LOCK):
                        break   # the minter gave up without a new identity
                except Exception:
                    pass
            return False
        try:
            # Another request may have replaced the refused token while this
            # one waited for the lock; use its identity rather than mint again.
            shared = _shared_playback_identity()
            if shared and shared["token"] != rejected:
                self._adopt_playback_identity(shared)
                return True
            if rejected is not None and r is not None:
                try:
                    recent = not r.set(_PLAYBACK_MINTED_KEY, "1", nx=True, ex=_PLAYBACK_MINT_COOLDOWN)
                except Exception:
                    recent = False
                if recent:
                    # One warning a minute, not one per reload.
                    try:
                        warn = r.set(_PLAYBACK_COOLDOWN_WARNED_KEY, "1", nx=True, ex=60)
                    except Exception:
                        warn = False
                    if warn:
                        logger.warning(
                            "[plex] new playback identity was refused too (%s) within %ds; not replacing it "
                            "again yet — Plex may be limiting this IP rather than the token",
                            reason, _PLAYBACK_MINT_COOLDOWN,
                        )
                    return False
            return self._mint_playback_identity(reason)
        finally:
            if r is not None:
                try:
                    # Only our own lock: if it expired, another request may hold it now.
                    if r.get(_PLAYBACK_ROTATE_LOCK) == lock_owner:
                        r.delete(_PLAYBACK_ROTATE_LOCK)
                except Exception:
                    pass

    def rotate_playback_identity(self, rejected: str | None, reason: str) -> bool:
        """Public hook for the playlist proxy: replace a refused playback token."""
        rejected = rejected or self._pb_token
        if not rejected:
            # The refused URL carried no token (MediaTailor, relative variant)
            # and this scraper hasn't loaded one: the refused one is whatever
            # is current.
            shared = _shared_playback_identity()
            rejected = (shared or {}).get("token") or self.config.get("playback_auth_token") or ""
        return self._ensure_playback_auth(rejected=rejected, reason=reason)

    @property
    def playback_identity_label(self) -> str:
        """Short client-id prefix for logs (never the token)."""
        return (self._pb_client_id or "-")[:8]

    def _playback_manifest_url(self, channel_id: str) -> str:
        return (
            f"{_EPG_HOST}/library/parts/{channel_id}.m3u8"
            f"?includeAllStreams=1"
            f"&X-Plex-Product={quote_plus(_PRODUCT)}"
            f"&X-Plex-Token={quote_plus(self._pb_token)}"
        )

    def _playback_get(self, channel_id: str) -> requests.Response:
        return self.session.get(
            self._playback_manifest_url(channel_id),
            headers={"X-Plex-Client-Identifier": self._pb_client_id},
            timeout=15, allow_redirects=True,
        )

    def _provider_headers(self, *, accept: str = "application/json", provider_version: str | None = None) -> dict[str, str]:
        headers = {
            "Accept":                   accept,
            "X-Plex-Token":             self._auth_token,
            "X-Plex-Client-Identifier": self._client_id,
            "X-Plex-Product":           _PRODUCT,
            "X-Plex-Platform":          "Chrome",
            "X-Plex-Platform-Version":  "145.0.0.0",
        }
        if provider_version:
            headers["X-Plex-Provider-Version"] = provider_version
            headers["X-Plex-Version"] = "4.145.1"
        return headers

    def _fetch_genre_maps(self) -> tuple[dict[str, str], dict[str, list[str]], set[str], dict[str, str]]:
        """
        Fetch per-genre channel lists to build category/tag/language metadata.
        Returns:
          cat_map      — channel_id → primary category label
          tags_map     — channel_id → list of all category labels
          spanish_ids  — channel_ids in the 'en-espanol' genre bucket
          fallback_map — channel_id → last-resort label from a broad genre group
        Returns empty collections if the genre endpoint is unavailable.
        """
        cat_map:      dict[str, str]       = {}
        tags_map:     dict[str, list[str]] = {}
        spanish_ids:  set[str]             = set()
        fallback_map: dict[str, str]       = {}

        try:
            root = self.session.get(
                f"{_EPG_HOST}/",
                params={"X-Plex-Token": self._auth_token},
                headers=self._provider_headers(),
                timeout=30,
            )
            root.raise_for_status()
        except Exception as exc:
            logger.warning("[plex] genre root fetch failed: %s", exc)
            return cat_map, tags_map, spanish_ids, fallback_map

        genre_slugs: list[str] = []
        for elem in root.json().get("MediaProvider", {}).get("Feature", []):
            if "GridChannelFilter" in elem:
                genre_slugs = [
                    g.get("identifier")
                    for g in elem.get("GridChannelFilter") or []
                    if g.get("identifier")
                ]
                break

        if not genre_slugs:
            return cat_map, tags_map, spanish_ids, fallback_map

        # A genre in neither map is dropped; say so, so the next Plex rename shows.
        unknown = [g for g in genre_slugs
                   if g not in _PLEX_CATEGORY_MAP and g not in _PLEX_FALLBACK_MAP and g != "featured"]
        if unknown:
            logger.info("[plex] genre group(s) with no category mapping: %s", ", ".join(unknown))

        headers = self._provider_headers()
        for genre_slug in genre_slugs:
            label = _PLEX_CATEGORY_MAP.get(genre_slug)
            fallback = _PLEX_FALLBACK_MAP.get(genre_slug)
            try:
                r = self.session.get(
                    f"{_EPG_HOST}/lineups/plex/channels",
                    params={"genre": genre_slug, "X-Plex-Token": self._auth_token},
                    headers=headers,
                    timeout=30,
                )
                r.raise_for_status()
            except Exception as exc:
                logger.warning("[plex] genre fetch failed for %s: %s", genre_slug, exc)
                continue

            for channel in r.json().get("MediaContainer", {}).get("Channel", []):
                cid = channel.get("id")
                if not cid:
                    continue
                if genre_slug == "en-espanol":
                    spanish_ids.add(cid)
                if fallback:
                    fallback_map.setdefault(cid, fallback)
                if label:
                    if cid not in cat_map:
                        cat_map[cid] = label
                    if label not in tags_map.get(cid, []):
                        tags_map.setdefault(cid, []).append(label)

        logger.debug(
            "[plex] genre map: %d categorised, %d with tags, %d Spanish",
            len(cat_map), len(tags_map), len(spanish_ids),
        )
        # Normalize keys to the stable channel part so lookups work regardless
        # of which server prefix the genre endpoint happens to return.
        cat_map     = {_normalize_plex_id(k) or k: v for k, v in cat_map.items()}
        tags_map    = {_normalize_plex_id(k) or k: v for k, v in tags_map.items()}
        spanish_ids = {_normalize_plex_id(k) or k for k in spanish_ids}
        fallback_map = {_normalize_plex_id(k) or k: v for k, v in fallback_map.items()}
        return cat_map, tags_map, spanish_ids, fallback_map

    # ── fetch_channels ─────────────────────────────────────────────────────────

    def fetch_channels(self) -> list[ChannelData]:
        t0 = time.monotonic()
        if not self._ensure_auth():
            return []

        def _do_channel_fetch():
            return self.session.get(
                f"{_EPG_HOST}/lineups/plex/channels",
                params={"X-Plex-Token": self._auth_token},
                headers=self._provider_headers(accept="application/xml"),
                timeout=30,
            )

        try:
            r = _do_channel_fetch()
            if r.status_code in (401, 403):
                logger.info("[plex] channel list %d — refreshing token and retrying", r.status_code)
                self._auth_token = None
                if not self._ensure_auth(force=True):
                    return []
                r = _do_channel_fetch()
            r.raise_for_status()
            root = ET.fromstring(r.text)
        except Exception as exc:
            logger.error("[plex] channel list fetch failed: %s", exc)
            return []

        cat_map, tags_map, spanish_ids, fallback_map = self._fetch_genre_maps()

        channels: dict[str, ChannelData] = {}
        for ch in root.findall(".//Channel"):
            raw_id   = ch.get("id") or ""
            grid_key = ch.get("gridKey") or ""
            # gridKey is the stable 24-hex channel identifier (no server prefix).
            # Fall back to stripping the prefix from id if gridKey is absent.
            channel_id = grid_key or _normalize_plex_id(raw_id) or raw_id
            if not channel_id or channel_id in channels:
                continue

            name    = ch.get("title") or ch.get("callSign") or channel_id
            slug    = ch.get("slug") or channel_id
            logo    = ch.get("thumb")
            summary = (ch.get("summary") or "").strip() or None

            lang = "es" if channel_id in spanish_ids else infer_language_from_metadata(name, cat_map.get(channel_id))

            channels[channel_id] = ChannelData(
                source_channel_id = channel_id,
                name              = name,
                # stream_url keeps the full compound ID (server-prefix + channel_id) so
                # that resolve() can pass it unchanged to the Plex play API, which requires
                # the compound form.  source_channel_id uses only the stable channel part.
                stream_url        = f"plex://{raw_id or channel_id}",
                logo_url          = logo,
                slug              = slug,
                category          = (cat_map.get(channel_id) or _category_for_channel(name, None)
                                     or fallback_map.get(channel_id)),
                language          = lang,
                country           = "US",
                stream_type       = "hls",
                gracenote_id      = resolve_gracenote("plex", lookup_key=channel_id),
                guide_key         = grid_key or channel_id,
                tags              = tags_map.get(channel_id, []),
                description       = summary,
            )

        result = sorted(channels.values(), key=lambda c: (c.name or "").lower())
        logger.debug(
            "[plex] %d channels fetched in %.1fs",
            len(result),
            time.monotonic() - t0,
        )
        return result

    def _parse_grid_xml_programs(
        self,
        source_channel_id: str,
        xml_text: str,
        seen: set[str] | None = None,
    ) -> list[ProgramData]:
        programs: list[ProgramData] = []
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError:
            return programs

        _NON_MOVIE_GENRES = {"music", "sports", "news", "food + home + culture"}
        for video in root.findall(".//Video"):
            media = video.find("Media")
            if media is None:
                continue

            airing_id = media.attrib.get("id")
            if airing_id and seen is not None and airing_id in seen:
                continue
            if airing_id and seen is not None:
                seen.add(airing_id)

            start = _parse_ts(media.attrib.get("beginsAt"))
            end = _parse_ts(media.attrib.get("endsAt"))
            if not start or not end:
                continue

            raw_title = video.attrib.get("title") or "Unknown"
            gp_title = video.attrib.get("grandparentTitle") or ""
            if gp_title and gp_title.lower() != raw_title.lower():
                title = gp_title
                ep_title = _clean_ep_title(raw_title)
            else:
                title = raw_title
                ep_title = None

            # For TV episodes prefer show art (grandparentThumb) over the 16:9
            # episode still (thumb). For movies thumb is already portrait.
            if gp_title:
                poster = (
                    video.attrib.get("grandparentThumb")
                    or video.attrib.get("thumb")
                    or next(
                        (img.attrib.get("url") for img in video.findall("Image")
                         if img.attrib.get("type") == "coverArt"),
                        None,
                    )
                )
            else:
                poster = (
                    video.attrib.get("thumb")
                    or next(
                        (img.attrib.get("url") for img in video.findall("Image")
                         if img.attrib.get("type") == "coverArt"),
                        None,
                    )
                )
            genres = [g.attrib.get("tag") for g in video.findall("Genre") if g.attrib.get("tag")]
            category = genres[0] if genres else None

            # Plex sets type="movie" on any standalone airing (no season/episode
            # grouping), not just actual films — it also fires for one-off news
            # segments, sports events and lifestyle content (see GitHub issue
            # #38), which otherwise leaks a bogus <category>Movie</category>
            # into the guide. Real films — even on a genre-misclassified channel
            # like a "Non-Stop '90s" movie loop — never carry these genres (their
            # genres are Action, Comedy, Movies, …). Keying off genre rather than
            # channel category avoids demoting real movies (some movie channels
            # have no genre metadata at all and rely on type="movie" alone) and
            # works on both the full and EPG-only scrape paths. This blocklist is
            # deliberately narrow — buckets like "Global" and "Adrenaline + Sci-Fi"
            # mix real movie channels with non-movie ones and can't be blanket
            # excluded.
            program_type = video.attrib.get("type") or None
            if program_type == "movie" and any((g or "").casefold() in _NON_MOVIE_GENRES for g in genres):
                program_type = None

            programs.append(ProgramData(
                source_channel_id = source_channel_id,
                title             = title,
                description       = video.attrib.get("summary") or None,
                start_time        = start,
                end_time          = end,
                poster_url        = poster,
                rating            = video.attrib.get("contentRating") or None,
                category          = category,
                season            = int(video.attrib["parentIndex"]) if video.attrib.get("parentIndex", "").isdigit() else None,
                episode           = int(video.attrib["index"]) if video.attrib.get("index", "").isdigit() else None,
                episode_title     = ep_title,
                original_air_date = (
                    _parse_date(video.attrib.get("originalAvailableAt"))
                    or (_parse_year(video.attrib.get("year")) if program_type == "movie" else None)
                ),
                program_type      = program_type,
            ))

        return programs

    def _fetch_extra_day_programs(self, channels: list[ChannelData], enabled_ids: set[str] | None) -> list[ProgramData]:
        if not channels or not enabled_ids:
            return []

        guide_channels = [
            ch for ch in channels
            if ch.source_channel_id in enabled_ids and getattr(ch, "guide_key", None)
        ]
        if not guide_channels:
            return []

        headers = self._provider_headers(accept="application/xml", provider_version="7.2")
        today = datetime.now(timezone.utc).date()
        results: list[ProgramData] = []
        logger.debug(
            "[plex] targeted guide fetch starting: channels=%d days=%d workers=%d",
            len(guide_channels),
            _PLEX_EXTRA_DAYS + 1,
            _PLEX_GUIDE_WORKERS,
        )

        def _fetch_one(ch: ChannelData, day_offset: int) -> tuple[list[ProgramData], float, str]:
            target_date = (today + timedelta(days=day_offset)).strftime("%Y-%m-%d")
            t0 = time.monotonic()
            try:
                r = requests.get(
                    f"{_EPG_HOST}/grid",
                    params={"channelGridKey": ch.guide_key, "date": target_date},
                    headers=headers,
                    timeout=10,
                )
                r.raise_for_status()
            except requests.exceptions.Timeout:
                return [], time.monotonic() - t0, "timeout"
            except Exception as exc:
                logger.debug("[plex] targeted grid fetch failed for %s day+%d: %s", ch.name, day_offset, exc)
                return [], time.monotonic() - t0, "error"
            return self._parse_grid_xml_programs(ch.source_channel_id, r.text), time.monotonic() - t0, "ok"

        start_t = time.monotonic()
        futures = []
        n_days = _PLEX_EXTRA_DAYS + 1  # today (0) + extra days
        total_tasks = len(guide_channels) * n_days
        done_tasks = 0
        ok_count = timeout_count = error_count = 0
        durations: list[float] = []
        last_heartbeat = start_t
        heartbeat_interval = 30.0  # log progress periodically so a phase-timeout abort still leaves a trail
        with ThreadPoolExecutor(max_workers=_PLEX_GUIDE_WORKERS) as pool:
            for day_offset in range(0, _PLEX_EXTRA_DAYS + 1):
                for ch in guide_channels:
                    futures.append(pool.submit(_fetch_one, ch, day_offset))
            for future in as_completed(futures):
                try:
                    progs, elapsed, outcome = future.result()
                    durations.append(elapsed)
                    if outcome == "timeout":
                        timeout_count += 1
                    elif outcome == "error":
                        error_count += 1
                    else:
                        ok_count += 1
                    results.extend(progs)
                except Exception:
                    logger.debug("[plex] targeted guide future failed", exc_info=True)
                    error_count += 1
                done_tasks += 1
                if self._progress_cb:
                    self._progress_cb('epg', done_tasks, total_tasks)

                now = time.monotonic()
                if now - last_heartbeat >= heartbeat_interval:
                    logger.info(
                        "[plex] targeted guide fetch progress: %d/%d done (ok=%d timeout=%d error=%d) elapsed=%.0fs",
                        done_tasks, total_tasks, ok_count, timeout_count, error_count, now - start_t,
                    )
                    last_heartbeat = now

        if durations:
            sorted_d = sorted(durations)
            n = len(sorted_d)
            avg_d = sum(sorted_d) / n
            # Nearest-rank percentile: ceil(n * 0.95) as a 1-based rank, -1 for
            # the 0-based index. A plain int() truncates instead of rounding
            # up, silently underestimating p95 for most n (e.g. n=3 would
            # index the median instead of the max).
            p95_rank = -(-n * 95 // 100)  # ceil(n * 0.95) using integer math
            p95_d = sorted_d[min(n, max(1, p95_rank)) - 1]
            max_d = sorted_d[-1]
        else:
            avg_d = p95_d = max_d = 0.0

        # Routine numbers unless something timed out or failed.
        logger.log(
            logging.INFO if timeout_count or error_count else logging.DEBUG,
            "[plex] targeted guide fetch complete: channels=%d days=%d programs=%d ok=%d timeouts=%d errors=%d "
            "latency avg=%.2fs p95=%.2fs max=%.2fs in %.1fs",
            len(guide_channels),
            n_days,
            len(results),
            ok_count, timeout_count, error_count,
            avg_d, p95_d, max_d,
            time.monotonic() - start_t,
        )
        return results

    # ── Luma gap-fill helpers ──────────────────────────────────────────────────

    def _build_luma_map(self, rsc_text: str) -> dict[str, str]:
        """Extract guide_key → luma URL map from the RSC blob (no extra HTTP call)."""
        luma_map: dict[str, str] = {}
        for m in _re.finditer(
            r'luma\.plex\.tv/api/fragment/live-tv/airings/([a-f0-9]+)(\?[^"]+)?',
            rsc_text,
        ):
            gk = m.group(1)
            if gk not in luma_map:
                luma_map[gk] = "https://" + m.group(0)
        return luma_map

    def _fetch_luma_programs(
        self,
        guide_key: str,
        url: str,
        source_channel_id: str,
        session: requests.Session | None = None,
    ) -> list[ProgramData]:
        """Fetch and parse one channel's schedule from the luma fragment endpoint."""
        sess = session or self.session
        try:
            r = sess.get(
                url,
                headers={
                    "Accept":                 "text/x-component, */*",
                    "RSC":                    "1",
                    "Next-Url":               "/en/live-tv",
                    "Next-Router-State-Tree": "%5B%22%22%2C%7B%7D%5D",
                    "X-Plex-Token":           self._auth_token,
                },
                timeout=15,
            )
        except Exception as exc:
            logger.warning("[plex] luma fetch failed for %s: %s", guide_key, exc)
            return []
        if r.status_code == 401:
            logger.warning("[plex] luma 401 for %s — RSC token may be stale", guide_key)
            return []
        if r.status_code != 200:
            logger.debug("[plex] luma HTTP %d for %s", r.status_code, guide_key)
            return []
        return _parse_luma_fragment(r.text, source_channel_id)

    def _new_luma_session(self) -> requests.Session:
        """Best-effort session for luma gap-fill.

        Disable read retries so slow upstream fragments fail once instead of
        emitting urllib3 retry warnings and stretching a single miss across
        multiple 15s timeout windows.
        """
        session = requests.Session()
        adapter = HTTPAdapter(max_retries=Retry(
            total=3,
            connect=3,
            read=0,
            status=2,
            backoff_factor=1.0,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=None,
            raise_on_status=False,
        ))
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update(self.session.headers)
        session.cookies.update(self.session.cookies.get_dict())
        return session

    def _luma_gap_fill(
        self,
        channels: list[ChannelData],
        enabled_ids: set[str],
        programs: list[ProgramData],
    ) -> list[ProgramData]:
        """
        For channels whose grid/targeted schedules have gaps > 30 min, fetch
        from luma.plex.tv and merge in only the airings that fill those holes.
        """
        rsc_text = self._fetch_rsc()
        if not rsc_text:
            return []
        luma_map = self._build_luma_map(rsc_text)
        if not luma_map:
            logger.warning("[plex] luma gap-fill: no luma URLs found in RSC")
            return []

        by_channel: dict[str, list[ProgramData]] = defaultdict(list)
        for p in programs:
            by_channel[p.source_channel_id].append(p)

        gapped: list[tuple[ChannelData, list]] = []
        for ch in channels:
            if ch.source_channel_id not in enabled_ids:
                continue
            guide_key = getattr(ch, "guide_key", None)
            if not guide_key or guide_key not in luma_map:
                continue
            gaps = _find_gaps(by_channel.get(ch.source_channel_id, []))
            if gaps:
                gapped.append((ch, gaps))

        if not gapped:
            return []

        logger.debug("[plex] luma gap-fill: %d channels have schedule gaps", len(gapped))

        import threading
        extras: list[ProgramData] = []
        lock = threading.Lock()
        thread_local = threading.local()

        def _fetch_one(ch: ChannelData, gaps: list) -> None:
            sess = getattr(thread_local, "session", None)
            if sess is None:
                sess = self._new_luma_session()
                thread_local.session = sess
            sess.cookies.update(self.session.cookies.get_dict())
            luma_progs = self._fetch_luma_programs(
                ch.guide_key,
                luma_map[ch.guide_key],
                ch.source_channel_id,
                session=sess,
            )
            if not luma_progs:
                return
            filled = _merge_luma_into_gaps(by_channel.get(ch.source_channel_id, []), luma_progs)
            if filled:
                with lock:
                    extras.extend(filled)

        with ThreadPoolExecutor(max_workers=_PLEX_LUMA_WORKERS) as pool:
            futs = [pool.submit(_fetch_one, ch, gaps) for ch, gaps in gapped]
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception:
                    logger.debug("[plex] luma gap-fill future failed", exc_info=True)

        if extras:
            logger.debug("[plex] luma gap-fill total: +%d programs", len(extras))
        return extras

    # ── fetch_epg ──────────────────────────────────────────────────────────────

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        """
        Fetch EPG using per-channel targeted grid API (channelGridKey + date).

        The bulk beginningAt/endingAt grid endpoint was retired by Plex (May 2026)
        and now returns 400.  The per-channel channelGridKey endpoint is the sole
        EPG source; it covers today through _PLEX_EXTRA_DAYS forward.
        Luma fragment fetches fill any remaining gaps.
        """
        if not self._ensure_auth():
            return []

        enabled_ids = set(kwargs.get("enabled_ids") or [])
        if not enabled_ids:
            # Outside the worker context (e.g., BaseScraper.run()) no enabled_ids
            # kwarg is passed; treat all channels as enabled.
            enabled_ids = {ch.source_channel_id for ch in channels if ch.source_channel_id}

        programs = self._fetch_extra_day_programs(channels, enabled_ids)

        luma_extras = self._luma_gap_fill(channels, enabled_ids, programs)
        if luma_extras:
            programs.extend(luma_extras)
            logger.debug("[plex] %d total EPG entries after luma gap-fill", len(programs))

        null_placeholder_season_episode(programs)
        return programs

    # ── resolve ────────────────────────────────────────────────────────────────

    def resolve(self, raw_url: str) -> str:
        """
        raw_url format: plex://{channel_id}
        Returns a live HLS URL (short-lived, fetched fresh each time). Plex used
        to redirect to MediaTailor; since 2026-12-08 the URL can stay on
        epg.provider.plex.tv, which 403s some User-Agents (see plex_proxy).
        """
        if not raw_url.startswith("plex://"):
            return raw_url

        channel_id = raw_url[len("plex://"):]


        if not self._ensure_playback_auth():
            raise RuntimeError("[plex] cannot resolve — playback auth failed")

        # No POST /channels/<id>/tune first. It was best-effort and playback never
        # depended on it, and each one spent a request from the playback token's
        # rate limit (see _PLAYBACK_IDENTITY_KEY); the web client's tune is not
        # needed for the manifest. Dropped 2026-12-16 after a playback test.

        # Manifest request — Plex may redirect to MediaTailor or answer itself
        r = self._playback_get(channel_id)

        if r.status_code == 200:
            final = r.url
            logger.debug("[plex] resolved %s → %s…", channel_id, final[:60])
            return final

        # 401/403: token expired. 429: this token is rate-limited, for about a
        # minute (Retry-After: 60); the limit is per token, so a new anonymous
        # identity plays at once. Either way, switch identity and retry once.
        if r.status_code in (401, 403, 429):
            logger.info("[plex] manifest HTTP %d for %s on playback identity %s — switching",
                        r.status_code, channel_id, (self._pb_client_id or "-")[:8])
            if self._ensure_playback_auth(rejected=self._pb_token, reason=f"manifest HTTP {r.status_code}"):
                r2 = self._playback_get(channel_id)
                if r2.status_code == 200:
                    logger.debug("[plex] resolved %s → %s… (new identity)", channel_id, r2.url[:60])
                    return r2.url
                r = r2

        # A 404 here can mean our stored ID is stale rather than the channel
        # gone: Plex has changed the server prefix in it before. Disabling on
        # that would hide each channel someone tunes, so ask for a rescrape and
        # leave the channel alone; the stream audit still catches dead ones.
        if r.status_code == 404:
            self._request_rescrape()
            raise RuntimeError(f"[plex] manifest HTTP 404 for {channel_id}")
        if r.status_code in (400, 410, 422, 504):
            raise StreamDeadError(format_http_reason("[plex] channel not playable", r.status_code, channel_id))
        raise RuntimeError(f"[plex] manifest HTTP {r.status_code} for {channel_id}")

    def badge_resolve(self, raw_url: str) -> str:
        """resolve() for the stream audit's resolution-badge backfill. Uses the
        scrape identity, never the playback one: an audit over hundreds of
        channels would rate-limit (429) the token live streams are reloading on."""
        if not raw_url.startswith("plex://"):
            return raw_url
        if not self._ensure_auth():
            raise RuntimeError("[plex] cannot resolve for badge — auth failed")
        channel_id = raw_url[len("plex://"):]
        r = self.session.get(
            f"{_EPG_HOST}/library/parts/{channel_id}.m3u8"
            f"?includeAllStreams=1"
            f"&X-Plex-Product={quote_plus(_PRODUCT)}"
            f"&X-Plex-Token={quote_plus(self._auth_token)}",
            timeout=15, allow_redirects=True,
        )
        if r.status_code != 200:
            raise RuntimeError(f"[plex] badge manifest HTTP {r.status_code} for {channel_id}")
        return r.url

    def _request_rescrape(self) -> None:
        """Have the play route queue a scrape, at most once an hour."""
        now = time.time()
        if now - float(self.config.get("rescrape_requested_at") or 0) < _RESCRAPE_INTERVAL:
            return
        self._update_config("rescrape_requested_at", now)
        self._requested_rescrape = True

    def _audit_manifest_status(self, manifest_url: str) -> int:
        try:
            proc = subprocess.run(
                [
                    "curl", "-skI", "--max-time", "8",
                    "-o", "/dev/null", "-w", "%{http_code}",
                    manifest_url,
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            code_text = (proc.stdout or "").strip()
            if len(code_text) >= 3 and code_text[-3:].isdigit():
                return int(code_text[-3:])
            logger.debug("[plex] audit curl status failed: rc=%s stderr=%s", proc.returncode, (proc.stderr or "").strip()[:200])
        except Exception as exc:
            logger.debug("[plex] audit curl status failed: %s", exc)

        r = self.session.get(manifest_url, timeout=(3, 7), allow_redirects=False)
        return r.status_code

    def audit_resolve(self, raw_url: str) -> str:
        """
        Lightweight health check for stream audits.
        Skips the tune POST and does not follow the MediaTailor redirect.
        Plex may either redirect to MediaTailor or return the playlist directly;
        either response confirms the channel is live.
        Returns raw_url on success so the audit knows the channel is alive.
        """
        if not raw_url.startswith("plex://"):
            return raw_url

        channel_id = raw_url[len("plex://"):]

        if not self._ensure_auth():
            raise RuntimeError("[plex] cannot audit_resolve — auth failed")

        manifest_url = (
            f"{_EPG_HOST}/library/parts/{channel_id}.m3u8"
            f"?includeAllStreams=1"
            f"&X-Plex-Product={quote_plus(_PRODUCT)}"
            f"&X-Plex-Token={quote_plus(self._auth_token)}"
        )
        status_code = self._audit_manifest_status(manifest_url)

        if status_code == 200 or status_code in (301, 302, 303, 307, 308):
            self._audit_ok_seen = True
            return raw_url

        # A 500 is usually a hiccup, but Plex also answers 500 for good on a
        # channel it still lists and can no longer play (GH #135: True Crime
        # Now, while its neighbours answered 200). Ask once more after a pause;
        # a channel still answering 500 is dead, but only once another channel
        # in this audit has answered 200, so a Plex-wide outage can't disable
        # every channel. The whole call must fit the audit's 20s per-channel
        # budget: curl gives up after 8s each try.
        if status_code == 500:
            time.sleep(_AUDIT_500_RETRY_SECS)
            status_code = self._audit_manifest_status(manifest_url)
            if status_code == 200 or status_code in (301, 302, 303, 307, 308):
                self._audit_ok_seen = True
                return raw_url
            if status_code == 500 and self._audit_ok_seen:
                raise StreamDeadError(format_http_reason("[plex] channel not playable", 500, channel_id))

        if status_code in (401, 403):
            self._auth_token = None
            if self._ensure_auth(force=True):
                manifest_url = (
                    f"{_EPG_HOST}/library/parts/{channel_id}.m3u8"
                    f"?includeAllStreams=1"
                    f"&X-Plex-Product={quote_plus(_PRODUCT)}"
                    f"&X-Plex-Token={quote_plus(self._auth_token)}"
                )
                status_code = self._audit_manifest_status(manifest_url)
                if status_code == 200 or status_code in (301, 302, 303, 307, 308):
                    self._audit_ok_seen = True
                    return raw_url

        if status_code in (400, 404, 410, 422, 504):
            raise StreamDeadError(format_http_reason("[plex] channel not playable", status_code, channel_id))
        raise RuntimeError(f"[plex] audit manifest HTTP {status_code} for {channel_id}")
