# app/scrapers/stirr.py
from __future__ import annotations

import json
import logging
import os
import re
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from html import unescape
from urllib.parse import parse_qsl, urlencode, urlparse

import requests
from requests.adapters import HTTPAdapter

from .base import BaseScraper, ChannelData, ConfigField, ProgramData, StreamDeadError, format_http_reason

logger = logging.getLogger(__name__)


def _epg_fail_reason(exc: Exception) -> str:
    """Short, groupable label for an EPG fetch failure."""
    if isinstance(exc, requests.Timeout):
        return "timeout"
    if isinstance(exc, requests.HTTPError):
        code = getattr(exc.response, "status_code", None)
        return f"http{code}" if code else "http"
    if isinstance(exc, requests.ConnectionError):
        text = str(exc)
        if "NameResolution" in text or "No address associated" in text or "Name or service" in text:
            return "dns"
        if "refused" in text:
            return "refused"
        return "connect"
    if isinstance(exc, ValueError):
        return "bad-body"
    return type(exc).__name__

# STIRR's channel-list API ships descriptions pre-truncated with a trailing
# "...". The full text lives only in the per-channel watch page (JSON-LD
# VideoObject / og:description). Fetching that is one HTTP round-trip per
# channel, so results are cached on disk and only refreshed occasionally.
_DESC_CACHE_PATH = Path(
    os.environ.get("FASTCHANNELS_STIRR_DESC_CACHE", "/data/cache/stirr_descriptions.json")
)
_DESC_HIT_TTL = timedelta(days=30)   # complete descriptions rarely change
_DESC_MISS_TTL = timedelta(days=3)   # retry pages that yielded nothing sooner


def _read_desc_cache() -> dict:
    try:
        if _DESC_CACHE_PATH.exists():
            data = json.loads(_DESC_CACHE_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception:
        logger.exception("[stirr] failed reading description cache")
    return {}


def _write_desc_cache(payload: dict) -> None:
    try:
        _DESC_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = Path(str(_DESC_CACHE_PATH) + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
        tmp.replace(_DESC_CACHE_PATH)
    except Exception:
        logger.exception("[stirr] failed writing description cache")


class StirrScraper(BaseScraper):
    source_name = "stirr"
    added_in = '1.9.0'
    display_name = "STIRR"
    scrape_interval = 360

    CHANNELS_URL = (
        "https://stirr.com/api/videos/list/"
        "?categories=all_categories&content_type=4&no_limit=true"
    )
    PLAYABLE_URL_TEMPLATE = "https://stirr.com/api/v2/videos/{videoid}/playable"
    EPG_FALLBACK_URL = "https://stirr.com/api/epg"

    config_schema = []
    stream_audit_enabled = True

    CATEGORY_MAP = {
        "News Flash Live":              "News",
        "Sports Live":                  "Sports",
        "Entertainment Live":           "Entertainment",
        "Music Live":                   "Music",
        "Food and Fitness Live":        "Lifestyle",
        "Comedy Live":                  "Comedy",
        "Shopping Live":                "Shopping",
        "Default Category":             "General",
        "Crime Files":                  "Crime",
        "Documentary Series":           "Documentary",
        "STIRR Kids":                   "Kids",
        "Finance and Business":         "Business",
        "Paranormal Series":            "Entertainment",
        "Science to Space, Amplified":  "Science",
        "Pack your Bag Travel":         "Travel",
    }

    def __init__(self, config: dict = None):
        super().__init__(config)
        self.session.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/145.0.0.0 Safari/537.36"
                ),
                "Accept": "application/json, text/plain, */*",
                "Origin": "https://stirr.com",
                "Referer": "https://stirr.com/",
            }
        )
        # No-retry session for EPG fetches — dead EPG hosts shouldn't burn 3 attempts each
        self._epg_session = requests.Session()
        self._epg_session.headers.update(self.session.headers)
        _no_retry = HTTPAdapter(max_retries=0)
        self._epg_session.mount("https://", _no_retry)
        self._epg_session.mount("http://", _no_retry)

        # Lax-TLS session for probing Stirr CDN URLs (ssai.aniview.com,
        # weathernationtv.com, etc.) that have non-standard cert chains or
        # require SECLEVEL=1 ciphers. No retries — one probe is enough.
        self._cdn_session = self._make_cdn_session()

    # ── Required ─────────────────────────────────────────────

    def fetch_channels(self) -> list[ChannelData]:
        r = self.get(self.CHANNELS_URL)
        if not r:
            return []

        try:
            payload = r.json()
        except Exception as exc:
            logger.error("[%s] Invalid channel JSON: %s", self.source_name, exc)
            return []

        rows = self._extract_channel_rows(payload)
        # Recover full descriptions for rows the API truncated (cached, parallel)
        enriched = self._enrich_truncated_descriptions(rows)
        channels: list[ChannelData] = []

        for row in rows:
            source_channel_id = self._pick_source_channel_id(row)
            if not source_channel_id:
                continue

            name = self._normalize_name(
                row.get("title")
                or row.get("name")
                or row.get("channel_name")
                or f"STIRR {source_channel_id}"
            )

            # Bundle metadata into a custom stirr:// URI for the resolve phase
            stream_url = self._build_stirr_uri(
                source_channel_id=source_channel_id,
                epg_url=self._sanitize_url(row.get("epg_url") or ""),
                epg_channel_id=row.get("epg_channel_id") or "",
            )

            description = self._extract_description(row)
            if description and self._looks_truncated(description):
                full = enriched.get(source_channel_id)
                if full:
                    description = full

            channels.append(
                ChannelData(
                    source_channel_id=source_channel_id,
                    name=name,
                    stream_url=stream_url,
                    logo_url=self._pick_logo(row),
                    category=self._pick_category(row),
                    number=self._coerce_int(row.get("channel_number")),
                    country="US",
                    language="en",
                    stream_type="hls",
                    description=description,
                )
            )

        logger.debug("[%s] %d channels fetched", self.source_name, len(channels))
        return channels

    # ── Optional ─────────────────────────────────────────────

    def fetch_epg(self, channels: list[ChannelData], **kwargs) -> list[ProgramData]:
        def _fetch_one(ch: ChannelData) -> tuple[list[ProgramData], str, str]:
            """Return (programs, source, note). source is 'provider', 'fallback'
            or 'none'; note describes any provider/fallback problem."""
            notes: list[str] = []
            meta = self._parse_stirr_uri(ch.stream_url)
            epg_url = self._sanitize_url(meta.get("epg_url") or "")
            epg_channel_id = meta.get("epg_channel_id") or ""
            result: list[ProgramData] = []

            # 1. Try Provider EPG URL (no-retry, short timeout — dead hosts fail fast)
            if epg_url:
                try:
                    r = self._epg_session.get(epg_url, timeout=8)
                    r.raise_for_status()
                    if r:
                        text = r.text.strip()
                        if text.startswith("<"):
                            try:
                                root = ET.fromstring(text)
                            except ET.ParseError as exc:
                                notes.append("provider=bad-xml")
                                root = None
                            if root is not None:
                                # ctvcraft feeds use <item> nodes with a <startTime>
                                # child. This covers both the <xml>-rooted variant and
                                # the <channels>-rooted /program/export?format=xml variant.
                                # XMLTV uses <programme>, never <item>, so this won't misfire.
                                ctv_item = root.find('.//item')
                                if ctv_item is not None and ctv_item.find('startTime') is not None:
                                    result.extend(self._extract_programs_from_ctvcraft(
                                        ch.source_channel_id, root
                                    ))
                                else:
                                    result.extend(self._extract_programs_from_xmltv(
                                        ch.source_channel_id, text, epg_channel_id
                                    ))
                        else:
                            payload = r.json()
                            if isinstance(payload, dict) and "schedules" in payload:
                                result.extend(self._extract_programs_from_wurl(
                                    ch.source_channel_id, payload
                                ))
                            else:
                                for entry in self._extract_generic_json_programs(payload):
                                    prog = self._program_from_entry(ch.source_channel_id, entry)
                                    if prog:
                                        result.append(prog)
                except Exception as exc:
                    notes.append(f"provider={_epg_fail_reason(exc)}")
                if epg_url and not result and not any(n.startswith("provider=") for n in notes):
                    notes.append("provider=empty")
            provider_rows = len(result)

            # 2. Fallback to STIRR EPG endpoint (use session directly — 400s are
            #    expected for unsupported video IDs and shouldn't log as ERROR)
            # Diagnosed 2026-10-13: STIRR and several provider EPG URLs served
            # genuinely stale schedules (some months old). About 1.4k parsed
            # rows then triggered the worker's "out-of-range start/end" warning.
            # The fallback's bogus year-8387/8390 strings are recovered from
            # start_time/end_time by _entry_time(), but those recovered dates can
            # still be stale. Check raw feed dates before changing time parsing.
            if not result:
                try:
                    fallback_url = f"{self.EPG_FALLBACK_URL}?channel_id={ch.source_channel_id}&tz=UTC"
                    r = self._epg_session.get(fallback_url, timeout=10)
                    if r.status_code == 200:
                        for entry in self._extract_generic_json_programs(r.json()):
                            prog = self._program_from_entry(ch.source_channel_id, entry)
                            if prog:
                                result.append(prog)
                        if not result:
                            notes.append("fallback=empty")
                    else:
                        notes.append(f"fallback=http{r.status_code}")
                except Exception as exc:
                    notes.append(f"fallback={_epg_fail_reason(exc)}")

            source = "provider" if provider_rows else ("fallback" if result else "none")
            return result, source, ", ".join(notes)

        total = len(channels)
        done = 0
        programs: list[ProgramData] = []
        label = {ch.source_channel_id: f"{ch.name} ({ch.source_channel_id})" for ch in channels}
        by_source = {"provider": 0, "fallback": 0, "none": 0}
        failures: dict[str, int] = {}
        empty: list[str] = []
        # No `with`: its exit waits for every worker, which would defeat the 300s
        # deadline. On timeout, cancel queued work and abandon running requests
        # (each is bounded by its own 8s/10s HTTP timeout).
        pool = ThreadPoolExecutor(max_workers=8)
        try:
            futures = {pool.submit(_fetch_one, ch): ch for ch in channels}
            try:
                for future in as_completed(futures, timeout=300):
                    try:
                        rows, source, note = future.result()
                        programs.extend(rows)
                        ch = futures[future]
                        by_source[source] += 1
                        for n in note.split(", "):
                            if n:
                                failures[n] = failures.get(n, 0) + 1
                        if source == "none":
                            empty.append(label[ch.source_channel_id])
                        logger.debug("[%s] EPG %s: %d rows via %s%s", self.source_name,
                                     label[ch.source_channel_id], len(rows), source,
                                     f" [{note}]" if note else "")
                    except Exception as exc:
                        ch = futures[future]
                        logger.warning("[%s] EPG worker error for %s: %s", self.source_name,
                                       label[ch.source_channel_id], exc)
                    done += 1
                    if self._progress_cb:
                        self._progress_cb('epg', done, total)
            except FuturesTimeoutError:
                incomplete = sum(1 for f in futures if not f.done())
                logger.warning("[%s] EPG fetch timed out after 300s; %d channel(s) incomplete", self.source_name, incomplete)
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

        logger.info("[%s] EPG: %d channels — %d provider, %d fallback, %d empty%s",
                    self.source_name, total, by_source["provider"], by_source["fallback"],
                    by_source["none"],
                    ("; issues: " + ", ".join(f"{k} {v}" for k, v in sorted(failures.items()))) if failures else "")
        if empty:
            logger.debug("[%s] channels with no EPG: %s", self.source_name, ", ".join(sorted(empty)))

        # Several STIRR channels' upstream schedules stopped updating months ago
        # (see the 2026-10-13 note above), and a few multi-week feeds carry
        # entries older than the worker keeps. Drop anything that started over
        # a week ago here, matching the worker's past bound, so its
        # out-of-range warning stays for genuinely corrupt timestamps.
        stale_before = datetime.now(timezone.utc) - timedelta(days=7)
        names = {ch.source_channel_id: ch.name for ch in channels}
        kept: list[ProgramData] = []
        stale: dict[str, int] = {}
        for prog in programs:
            start = prog.start_time
            if start is not None and start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            if start is not None and start < stale_before:
                name = names.get(prog.source_channel_id, prog.source_channel_id)
                stale[name] = stale.get(name, 0) + 1
                continue
            kept.append(prog)

        logger.debug("[%s] %d programs kept (before week-old filter: %d)", self.source_name, len(kept), len(programs))
        if stale:
            logger.info("[%s] dropped %d program(s) more than a week old from %d channel(s)",
                        self.source_name, sum(stale.values()), len(stale))
            logger.debug("[%s] week-old programs by channel: %s", self.source_name,
                        ", ".join(f"{name} ({count})" for name, count in sorted(stale.items())))
        return kept

    def resolve(self, raw_url: str) -> str:
        if not raw_url.startswith("stirr://"):
            return raw_url

        meta = self._parse_stirr_uri(raw_url)
        videoid = meta.get("source_channel_id")
        if not videoid:
            return raw_url

        playable_url = self.PLAYABLE_URL_TEMPLATE.format(videoid=videoid)
        
        # STIRR playable endpoint requires POST
        try:
            r = self.session.post(playable_url, timeout=10)
            r.raise_for_status()
            payload = r.json()
        except Exception as exc:
            logger.error("[%s] Resolution failed for %s: %s", self.source_name, videoid, exc)
            return raw_url

        media_url = self._extract_media_url_from_payload(payload)
        if not media_url:
            return raw_url

        # Return the master playlist URL directly — SSAI variant URLs contain
        # short-lived session tokens that expire before the client plays them.
        # Let the client handle variant selection.
        return media_url

    def audit_resolve(self, raw_url: str) -> str:
        """
        Audit check: confirm the channel exists in Stirr's catalogue AND that
        the upstream SSAI/CDN URL is still live.

        Two-stage probe:
          1. POST /playable — raises StreamDeadError on 404/410 (removed from catalogue).
          2. GET the resolved stream URL — raises StreamDeadError on aniview 422 with
             error=CON ("can not get a content"), which means the aniview channel config
             has been deleted even though Stirr still lists the channel.  Other non-200
             responses (5xx, transient network errors) are treated as transient.
        """
        import secrets

        if not raw_url.startswith("stirr://"):
            return raw_url

        meta = self._parse_stirr_uri(raw_url)
        videoid = meta.get("source_channel_id")
        if not videoid:
            return raw_url

        logger.debug("[stirr] audit_resolve start for %s", videoid)
        playable_url = self.PLAYABLE_URL_TEMPLATE.format(videoid=videoid)
        try:
            # Use the no-retry session so a RemoteDisconnected/timeout doesn't
            # burn multiple attempts and stall the audit on a single channel.
            r = self._epg_session.post(playable_url, timeout=10)
        except Exception as exc:
            logger.warning("[stirr] audit_resolve network error for %s: %s", videoid, exc)
            return raw_url  # treat as transient; don't mark dead

        logger.debug("[stirr] audit_resolve playable status for %s: %s", videoid, r.status_code)
        if r.status_code in (404, 410):
            logger.debug("[stirr] audit_resolve dead for %s at stage=playable status=%s", videoid, r.status_code)
            raise StreamDeadError(format_http_reason(f"Stirr channel {videoid} returned", r.status_code, "removed from catalogue"))

        if r.status_code != 200:
            logger.debug("[stirr] audit_resolve transient playable failure for %s: status=%s", videoid, r.status_code)
            return raw_url  # 5xx or other transient — leave alone

        # Probe the SSAI/CDN URL to catch channels whose aniview config has been
        # deleted. The nonce template must be filled in or aniview returns 422 for
        # a different reason (bad params). Use verify=False — Stirr CDN hosts have
        # non-standard cert chains that fail Python's default verification.
        media_url = self._extract_media_url_from_payload(r.json())
        if not media_url or not media_url.startswith('http'):
            logger.debug("[stirr] audit_resolve no probeable media URL for %s", videoid)
            return raw_url

        media_url = media_url.replace('[vx_nonce]', secrets.token_hex(16))
        try:
            probe = self._cdn_session.get(media_url, timeout=10)
        except Exception as exc:
            logger.debug("[stirr] audit SSAI probe network error for %s: %s", videoid, exc)
            return raw_url  # transient network issue — don't mark dead

        logger.debug("[stirr] audit_resolve ssai probe status for %s: %s", videoid, probe.status_code)
        if probe.status_code == 422:
            try:
                body = probe.json()
                if body.get('error') == 'CON':
                    logger.debug("[stirr] audit_resolve dead for %s at stage=ssai status=422 error=CON", videoid)
                    raise StreamDeadError(format_http_reason(f"Stirr channel {videoid} aniview config deleted", 422, "CON"))
                logger.debug("[stirr] audit_resolve transient 422 for %s: error=%s", videoid, body.get('error'))
            except StreamDeadError:
                raise
            except Exception:
                logger.debug("[stirr] audit_resolve transient 422 for %s: unparseable body", videoid)
                pass  # unparseable 422 body — treat as transient

        logger.debug("[stirr] audit_resolve pass for %s", videoid)
        return raw_url

    # ── CDN session ──────────────────────────────────────────

    @staticmethod
    def _make_cdn_session() -> requests.Session:
        """
        Requests session for fetching Stirr CDN URLs (aniview, weathernationtv, etc.).
        - SECLEVEL=1 ciphers: some hosts reject the default SECLEVEL=2 handshake.
        - verify=False: CDN hosts have self-signed intermediates not in the system bundle.
        - No retries: one probe attempt is enough for audit/resolve purposes.
        """
        import ssl
        import urllib3
        from urllib3.util.ssl_ import create_urllib3_context

        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

        class _LaxTLSAdapter(HTTPAdapter):
            def init_poolmanager(self, *args, **kwargs):
                ctx = create_urllib3_context()
                ctx.set_ciphers('DEFAULT@SECLEVEL=1')
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
                kwargs['ssl_context'] = ctx
                super().init_poolmanager(*args, **kwargs)

        s = requests.Session()
        s.verify = False
        adapter = _LaxTLSAdapter(max_retries=0)
        s.mount('https://', adapter)
        s.mount('http://', adapter)
        s.headers.update({
            'User-Agent': (
                'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                'AppleWebKit/537.36 (KHTML, like Gecko) '
                'Chrome/145.0.0.0 Safari/537.36'
            ),
        })
        return s

    # ── Internal Helpers ─────────────────────────────────────

    def _extract_channel_rows(self, payload: Any) -> list[dict]:
        rows: list[dict] = []
        def walk(obj: Any):
            if isinstance(obj, dict):
                if "videoid" in obj and "title" in obj:
                    rows.append(obj)
                    return
                for v in obj.values(): walk(v)
            elif isinstance(obj, list):
                for item in obj: walk(item)
        walk(payload)
        
        # Dedup by videoid
        deduped = []
        seen = set()
        for row in rows:
            vid = str(row.get("videoid", ""))
            if vid and vid not in seen:
                seen.add(vid)
                deduped.append(row)
        return deduped

    def _pick_source_channel_id(self, row: dict) -> str | None:
        for key in ("videoid", "id", "channel_id"):
            val = row.get(key)
            if val: return str(val).strip()
        return None

    # ── Description enrichment ───────────────────────────────

    def _extract_description(self, row: dict) -> str | None:
        """Clean description as shipped in the channel-list API row."""
        raw = row.get("description")
        desc = None
        if isinstance(raw, dict):
            desc = raw.get("value") or raw.get("text")
        elif isinstance(raw, str):
            desc = raw or None
        if desc:
            desc = re.sub(r'<[^>]+>', ' ', desc)
            desc = re.sub(r'\s+', ' ', desc).strip() or None
        return desc

    @staticmethod
    def _looks_truncated(text: str) -> bool:
        return text.rstrip().endswith(("...", "…"))

    def _watch_url(self, row: dict) -> str | None:
        path = row.get("watch_url") or row.get("url")
        if not path:
            return None
        path = str(path).strip()
        if not path:
            return None
        if path.startswith("http"):
            return path
        return "https://stirr.com" + (path if path.startswith("/") else "/" + path)

    @staticmethod
    def _parse_full_description(html: str) -> str | None:
        """Pull the untruncated description from a watch page.

        Prefers the JSON-LD VideoObject (structured, reliable); falls back to
        the og:description meta tag.
        """
        if not html:
            return None
        for block in re.findall(
            r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
            html, re.S | re.I,
        ):
            try:
                data = json.loads(block.strip())
            except Exception:
                continue
            for obj in (data if isinstance(data, list) else [data]):
                if isinstance(obj, dict) and obj.get("@type") == "VideoObject":
                    desc = obj.get("description")
                    if isinstance(desc, str) and desc.strip():
                        return unescape(desc.strip())
        m = re.search(
            r'<meta[^>]+(?:property|name)=["\']og:description["\'][^>]+content=["\'](.*?)["\']',
            html, re.S | re.I,
        )
        if m and m.group(1).strip():
            return unescape(m.group(1).strip())
        return None

    def _cache_entry_fresh(self, entry: dict, now: datetime) -> bool:
        try:
            fetched = datetime.fromisoformat(entry.get("fetched_at"))
        except Exception:
            return False
        if fetched.tzinfo is None:
            fetched = fetched.replace(tzinfo=timezone.utc)
        ttl = _DESC_HIT_TTL if entry.get("description") else _DESC_MISS_TTL
        return (now - fetched) < ttl

    def _enrich_truncated_descriptions(self, rows: list[dict]) -> dict[str, str]:
        """Return {videoid: full_description} for rows the API truncated.

        Only channels whose list-API description ends in an ellipsis are
        fetched, results are cached on disk, and cold misses run in parallel.
        Never raises — enrichment is best-effort and must not break scraping.
        """
        try:
            cache = _read_desc_cache()
            now = datetime.now(timezone.utc)
            enriched: dict[str, str] = {}
            misses: list[tuple[str, str]] = []
            live_vids: set[str] = set()

            for row in rows:
                vid = self._pick_source_channel_id(row)
                if not vid:
                    continue
                live_vids.add(vid)
                desc = self._extract_description(row)
                if not desc or not self._looks_truncated(desc):
                    continue
                entry = cache.get(vid)
                if entry and self._cache_entry_fresh(entry, now):
                    full = entry.get("description")
                    if full:
                        enriched[vid] = full
                    continue
                url = self._watch_url(row)
                if url:
                    misses.append((vid, url))

            if misses:
                def _one(item: tuple[str, str]) -> tuple[str, Optional[str]]:
                    vid, url = item
                    try:
                        r = self.get(url)
                        full = self._parse_full_description(r.text) if r else None
                    except Exception:
                        full = None
                    # Some channels are truncated even on the watch page — STIRR
                    # simply has no full copy. Treat that as a miss so we keep the
                    # API text and retry later rather than caching a dead end.
                    if full and self._looks_truncated(full):
                        full = None
                    return vid, full

                with ThreadPoolExecutor(max_workers=8) as pool:
                    for vid, full in pool.map(_one, misses):
                        cache[vid] = {"description": full, "fetched_at": now.isoformat()}
                        if full:
                            enriched[vid] = full

            # Drop cached entries for channels no longer in the feed
            stale = [vid for vid in cache if vid not in live_vids]
            for vid in stale:
                cache.pop(vid, None)

            if misses or stale:
                _write_desc_cache(cache)

            if enriched:
                logger.debug(
                    "[%s] enriched %d truncated descriptions (%d fetched)",
                    self.source_name, len(enriched), len(misses),
                )
            return enriched
        except Exception:
            logger.exception("[%s] description enrichment failed", self.source_name)
            return {}

    def _pick_logo(self, row: dict) -> str | None:
        if str(row.get("logo", "")).startswith("http"):
            return row["logo"]
        for b in ("thumbs", "square_thumbs"):
            bucket = row.get(b)
            if isinstance(bucket, dict):
                for v in bucket.values():
                    if str(v).startswith("http"): return v
        return None

    def _pick_category(self, row: dict) -> str | None:
        cats = row.get("categories")
        if isinstance(cats, list) and cats:
            first = cats[0]
            if isinstance(first, dict):
                raw = first.get("category_name") or first.get("name")
            else:
                raw = str(first)
        else:
            raw = row.get("category") or row.get("genre")
        return self.CATEGORY_MAP.get(raw, raw) if raw else None

    def _normalize_name(self, name: str) -> str:
        """Clean up messy local-news style channel names from Stirr's API."""
        # Strip outer whitespace including tabs and non-breaking spaces
        name = name.strip().strip("\t\u00a0")
        # Remove trailing asterisks used on state abbreviations
        name = name.replace("*", "")
        # Collapse runs of spaces
        name = re.sub(r"  +", " ", name)
        # Normalize dash spacing: ensure " - " around dashes between words
        name = re.sub(r"\s*-\s*\(", " - (", name)
        name = re.sub(r"(\w)-\s{2,}", r"\1 - ", name)
        name = self._normalize_local_news_name(name)
        return name.strip()

    def _normalize_local_news_name(self, name: str) -> str:
        """
        Simplify local-news channel names:
          'FOX 9 - WTOV - (Steubenville, OH)'  →  'FOX 9 Steubenville OH'
          'ABC 5 - KSTP - (Minneapolis-St. Paul, MN)'  →  'ABC 5 Minneapolis-St. Paul MN'
        Only applied when the name contains the '- (Location)' pattern.
        """
        if ' - (' not in name:
            return name

        m = re.search(r'\(([^)]+)\)\s*(?:#(\d+))?\s*$', name)
        if not m:
            return name

        location_raw = m.group(1)
        number_suffix = m.group(2)

        # Only transform geographic locations: comma (City, ST), ampersand, or trailing 2-letter code
        if ',' not in location_raw and '&' not in location_raw \
                and not re.search(r'\b[A-Z]{2}$', location_raw):
            return name

        # Clean location: strip commas, collapse spaces
        location = re.sub(r'\s+', ' ', location_raw.replace(',', '')).strip()

        # Prefix = everything before '(', strip trailing dashes/spaces
        prefix = name[:m.start()].rstrip(' -').strip()

        # Remove trailing standalone callsign: last ' - WXYZ' segment (2–5 all-caps)
        parts = re.split(r'\s+-\s+', prefix)
        if len(parts) > 1 and re.fullmatch(r'[A-Z]{2,5}', parts[-1]):
            parts = parts[:-1]
        prefix = ' - '.join(parts).strip()

        result = f"{prefix} {location}"
        if number_suffix:
            result += f" {number_suffix}"
        return result.strip()

    def _coerce_int(self, val: Any) -> int | None:
        try: return int(val)
        except (TypeError, ValueError): return None

    # File extensions that indicate a value is a filename, not a URL hostname
    _FILE_EXTS = frozenset(("xml", "json", "m3u8", "m3u", "csv", "txt", "zip"))

    def _sanitize_url(self, url: str) -> str:
        """Strip whitespace, decode HTML entities, add https:// if scheme missing.
        Returns empty string if the URL doesn't look like a real HTTP URL."""
        url = unescape(url.strip().rstrip("\u00a0").strip())
        if not url:
            return url
        parsed = urlparse(url)
        if not parsed.scheme:
            url = "https://" + url
            parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return ""
        netloc = parsed.netloc.lower().split(":")[0]  # strip port
        if not netloc or "." not in netloc:
            return ""
        # Reject if the netloc looks like a filename (e.g. "Foo_Bar_2024.xml")
        tld = netloc.rsplit(".", 1)[-1]
        if tld in self._FILE_EXTS:
            return ""
        return url

    def _build_stirr_uri(self, **kwargs) -> str:
        return f"stirr://channel?{urlencode(kwargs)}"

    def _parse_stirr_uri(self, uri: str) -> dict:
        parsed = urlparse(uri)
        return dict(parse_qsl(parsed.query))

    def _extract_media_url_from_payload(self, payload: Any) -> str | None:
        # Expected structure: data[0].media[0]
        if isinstance(payload, dict):
            data = payload.get("data")
            if isinstance(data, list) and data:
                media = data[0].get("media")
                if isinstance(media, list) and media:
                    return media[0]
                elif isinstance(media, str):
                    return media
        return None


    def _extract_programs_from_wurl(self, channel_id: str, payload: dict) -> list[ProgramData]:
        movies   = {str(m["id"]): m for m in (payload.get("movies") or []) if "id" in m}
        shorts   = {str(s["id"]): s for s in (payload.get("shortFormVideos") or []) if "id" in s}
        specials = {str(t["id"]): t for t in (payload.get("tvSpecials") or []) if "id" in t}
        # Episode IDs live inside series[].seasons[].episodes[] — index them flat
        episodes: dict[str, dict] = {}
        for show in (payload.get("series") or []):
            for season in (show.get("seasons") or []):
                for ep in (season.get("episodes") or []):
                    if "id" in ep:
                        episodes[str(ep["id"])] = ep

        def _title(item: dict) -> str | None:
            t = item.get("title")
            if isinstance(t, dict):
                return t.get("value") or t.get("text")
            return t or item.get("name") or None

        results = []
        for sched in (payload.get("schedules") or []):
            sid = str(sched.get("id", ""))
            start = self._parse_dt(sched.get("startDateTime"))
            dur = sched.get("durSecs")
            if not sid or not start or not dur: continue

            if sid in movies:
                item = movies[sid]
                program_type = "movie"
            elif sid in episodes:
                item = episodes[sid]
                program_type = "episode"
            elif sid in shorts:
                item = shorts[sid]
                program_type = None
            elif sid in specials:
                item = specials[sid]
                program_type = None
            else:
                continue

            title = _title(item)
            if not title: continue

            desc_raw = item.get("description")
            description = (
                desc_raw.get("value") if isinstance(desc_raw, dict) else desc_raw
            ) or None

            results.append(ProgramData(
                source_channel_id = channel_id,
                title             = title,
                start_time        = start,
                end_time          = start + timedelta(seconds=int(dur)),
                description       = description,
                poster_url        = (item.get("thumbnails") or [{}])[0].get("url"),
                category          = (item.get("genres") or [{}])[0].get("description"),
                program_type      = program_type,
            ))
        return results

    def _extract_programs_from_ctvcraft(self, channel_id: str, root: ET.Element) -> list[ProgramData]:
        results = []
        for item in root.findall('.//item'):
            title = item.findtext('title')
            start_str = item.findtext('startTime')
            dur_str = item.findtext('duration')
            if not title or not start_str or not dur_str:
                continue
            start = self._parse_dt(start_str)
            try:
                dur = int(dur_str)
            except (ValueError, TypeError):
                continue
            if not start or dur <= 0:
                continue
            # Pick highest-resolution thumbnail
            poster_url = None
            best_width = -1
            for thumb in item.findall('.//thumbnail'):
                try:
                    w = int(thumb.attrib.get('width', 0) or 0)
                except (ValueError, TypeError):
                    w = 0
                if w > best_width:
                    best_width = w
                    poster_url = thumb.attrib.get('url')
            results.append(ProgramData(
                source_channel_id = channel_id,
                title             = title,
                start_time        = start,
                end_time          = start + timedelta(seconds=dur),
                description       = item.findtext('description'),
                poster_url        = poster_url,
                category          = item.findtext('genre'),
            ))
        return results

    def _extract_programs_from_xmltv(self, channel_id: str, xml_text: str, epg_id: str) -> list[ProgramData]:
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError as exc:
            logger.debug("[%s] XMLTV parse error for %s: %s", self.source_name, channel_id, exc)
            return []

        programmes = root.findall(".//programme")
        if not programmes:
            return []

        # Build case-insensitive target set
        targets = {channel_id.lower(), epg_id.lower()} if epg_id else {channel_id.lower()}

        def _matches(p):
            return p.attrib.get("channel", "").lower() in targets

        matched = [p for p in programmes if _matches(p)]

        # Fallback: if feed has exactly one channel and nothing matched by ID,
        # assume it's a single-channel feed and take all programmes
        if not matched:
            xml_channels = root.findall(".//channel")
            if len(xml_channels) <= 1:
                matched = programmes

        results = []
        for p in matched:
            start = self._parse_xmltv_dt(p.attrib.get("start"))
            stop  = self._parse_xmltv_dt(p.attrib.get("stop"))
            title_elem = p.find("title")
            if not start or not stop or title_elem is None: continue

            results.append(ProgramData(
                source_channel_id = channel_id,
                title             = title_elem.text or "Unknown",
                start_time        = start,
                end_time          = stop,
                description       = (p.find("desc").text if p.find("desc") is not None else None),
                poster_url        = (p.find("icon").attrib.get("src") if p.find("icon") is not None else None),
                category          = (p.find("category").text if p.find("category") is not None else None),
            ))
        return results

    def _extract_generic_json_programs(self, payload: Any) -> list[dict]:
        rows = []
        def walk(obj: Any):
            if isinstance(obj, dict):
                if any(k in obj for k in ("start", "start_time", "starts_at")):
                    rows.append(obj)
                    return  # don't recurse into matched entry
                for v in obj.values(): walk(v)
            elif isinstance(obj, list):
                for item in obj: walk(item)
        walk(payload)
        return rows

    def _entry_time(self, entry: dict, primary_key: str, numeric_key: str, fallback_key: str) -> datetime | None:
        dt = self._parse_dt(entry.get(primary_key))
        if dt is not None and 2000 <= dt.year <= 2100:
            return dt
        # STIRR's own /api/epg fallback endpoint occasionally ships a corrupted
        # human-readable start/end string alongside a correct compact
        # YYYYMMDDHHMM(SS) integer in start_time/end_time (its backend appears
        # to run that integer through an epoch-seconds conversion it shouldn't,
        # landing dates thousands of years out — e.g. year 8387). Recover from
        # the compact field instead of silently dropping the program.
        raw = entry.get(numeric_key)
        if raw is not None:
            s = str(int(raw)) if isinstance(raw, (int, float)) else str(raw).strip()
            if s.isdigit() and len(s) in (12, 14):
                recovered = self._parse_xmltv_dt(s)
                if recovered is not None:
                    return recovered
            recovered = self._parse_dt(raw)
            if recovered is not None and 2000 <= recovered.year <= 2100:
                return recovered
        return dt if dt is not None else self._parse_dt(entry.get(fallback_key))

    def _program_from_entry(self, channel_id: str, entry: dict) -> ProgramData | None:
        title = entry.get("title") or entry.get("program_title") or entry.get("name")
        start = self._entry_time(entry, "start", "start_time", "airing_start_time")
        end   = self._entry_time(entry, "end", "end_time", "airing_end_time")
        if not title or not start or not end: return None
        
        return ProgramData(
            source_channel_id = channel_id,
            title             = title,
            start_time        = start,
            end_time          = end,
            description       = entry.get("description") or entry.get("summary"),
            poster_url        = entry.get("poster") or entry.get("image"),
            category          = entry.get("category") or entry.get("genre"),
            rating            = entry.get("rating"),
            episode_title     = entry.get("episode_title") or entry.get("subtitle"),
            season            = self._coerce_int(entry.get("season")),
            episode           = self._coerce_int(entry.get("episode")),
        )

    def _parse_dt(self, val: Any) -> datetime | None:
        if not val: return None
        if isinstance(val, (int, float)):
            # A valid seconds-since-epoch value doesn't reach 1e11 until the
            # year ~5138, so anything above that can only be milliseconds.
            # The previous threshold (2e12) missed this: today's ms-epoch
            # ("now" is ~1.75e12) already sits under it, so real millisecond
            # timestamps were left un-divided and parsed as seconds —
            # landing thousands of years in the future.
            if val > 1e11: val /= 1000
            try:
                return datetime.fromtimestamp(val, tz=timezone.utc)
            except (ValueError, OverflowError, OSError):
                return None
        if isinstance(val, str):
            try:
                dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
                return dt.replace(tzinfo=timezone.utc) if not dt.tzinfo else dt.astimezone(timezone.utc)
            except ValueError:
                pass
        return None

    def _parse_xmltv_dt(self, val: str | None) -> datetime | None:
        if not val: return None
        s = val.strip()
        # Some providers (e.g. OTTera/imagicomm) violate the XMLTV spec and put
        # a raw Unix epoch-seconds value in start/stop instead of the standard
        # YYYYMMDDHHMMSS stamp. A bare digit string that short can't be a real
        # YYYYMMDDHHMM(SS) timestamp (those need 12-14 digits), but strptime
        # matches the leading digits anyway instead of raising — e.g.
        # "1783129645" silently parses as year 1783 rather than failing.
        # Lower-bounded at 9 digits (current-era epoch-seconds are always
        # 9-10 digits) so a spec-legal 8-digit YYYYMMDD-only date isn't
        # misread as an epoch value landing in the early 1970s.
        if s.isdigit() and 9 <= len(s) <= 10:
            try:
                dt = datetime.fromtimestamp(int(s), tz=timezone.utc)
            except (ValueError, OverflowError, OSError):
                return None
            # EPG program times are always close to "now" — a value that
            # decodes to a date far outside that window is more likely some
            # other 9-10-digit non-epoch string (e.g. a YYMMDDHHMM-style
            # feed) that happened to pass the digit-length check, so don't
            # trust it as an epoch timestamp.
            if abs((dt - datetime.now(timezone.utc)).days) > 730:
                return None
            return dt
        # Standard XMLTV: YYYYMMDDHHMMSS (14 digits). Gated on length before
        # attempting the parse — strptime's %M/%S fields match 1-2 digits via
        # backtracking, so feeding a 12-digit (no-seconds) string into the
        # 14-digit format doesn't raise, it silently misassigns digits (e.g.
        # "202511030459" == 04:59 comes out as 04:05:09 instead of failing
        # over to the correct 12-digit branch below).
        if len(s) >= 14:
            try:
                return datetime.strptime(s[:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
            except ValueError:
                pass
        # Some feeds omit seconds: YYYYMMDDHHMM (12 digits)
        if len(s) >= 12:
            try:
                return datetime.strptime(s[:12], "%Y%m%d%H%M").replace(tzinfo=timezone.utc)
            except ValueError:
                return None
        return None
